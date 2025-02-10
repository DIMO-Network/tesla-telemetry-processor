package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"tesla-telemetry/internal/config"
	"tesla-telemetry/internal/services"
	"time"

	"github.com/DIMO-Network/shared"
	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/credentials/insecure"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"google.golang.org/grpc"
)

func main() {
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)

	logger := zerolog.New(os.Stdout).With().
		Timestamp().
		Str("app", "tesla-telemetry-processor").
		Logger()

	settings, err := shared.LoadConfig[config.Settings]("settings.yaml")
	if err != nil {
		logger.Fatal().Err(err).Msg("Error loading settings.")
	}

	logLevel, err := zerolog.ParseLevel(settings.LogLevel)
	if err != nil {
		logger.Fatal().Err(err).Msgf("Couldn't parse log level %q, terminating.", settings.LogLevel)
	}
	zerolog.SetGlobalLevel(logLevel)

	conn, err := grpc.NewClient(settings.UserDevicesGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Fatal().Err(err).Msgf("Failed to connect to user devices grpc endpoint %s.", settings.LogLevel)
	}

	udClient := pb_devices.NewUserDeviceServiceClient(conn)

	disClient, err := services.NewDISClient(settings.TeslaDISClientTLSCert, settings.TeslaDISClientTLSKey, settings.DISCACert, settings.DISHost, &logger)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to create DIS client")
	}

	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	brokers := strings.Split(settings.KafkaBrokers, ",")
	kClient, err := sarama.NewClient(brokers, config)
	if err != nil {
		log.Panicf("error creating kafka client: %v", err)
	}

	consumer, err := sarama.NewConsumerGroupFromClient(settings.TeslaTelemetryGroup, kClient)
	if err != nil {
		log.Panicf("error creating consumer from client: %v", err)
	}

	pipe := make(chan services.VehicleData, 1)

	proc := services.NewProcessor(
		udClient,
		nil,
		disClient,
		pipe,

		settings.TeslaTelemetryTopic,
		settings.VehicleContract,
		settings.SyntheticDeviceContract,
		settings.TeslaConnectionAddr,
		settings.ChainID,
		&logger)

	go func() {
		if err := proc.Batcher(ctx, time.Duration(settings.BatcherDuration)*time.Second); err != nil {
			logger.Fatal().Err(err).Msg("batcher session ended with error")
			return
		}
	}()

	go func() {
		if err := consumer.Consume(ctx, strings.Split(settings.TeslaTelemetryTopic, ","), proc); err != nil {
			logger.Fatal().Err(err).Msg("consumer session ended with error")
			return
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	cancel()

}
