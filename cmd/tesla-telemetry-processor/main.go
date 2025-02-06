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

	client := pb_devices.NewUserDeviceServiceClient(conn)

	config := sarama.NewConfig()
	config.Version = sarama.V2_8_1_0 // TODO(ae) check version
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	brokers := strings.Split(settings.KafkaBrokers, ",")
	kClient, err := sarama.NewClient(brokers, config)
	if err != nil {
		log.Panicf("error creating kafka client: %v", err)
	}

	consumer, err := sarama.NewConsumerFromClient(kClient)
	if err != nil {
		log.Panicf("error creating consumer from client: %v", err)
	}

	partitions, err := kClient.Partitions(settings.TeslaTelemetryTopic)
	if err != nil {
		log.Panicf("failed to fetch partitions from %s: %v", settings.TeslaTelemetryTopic, err)
	}

	for _, p := range partitions {
		pipe := make(chan services.TelemetryStore, 1)
		proc := services.NewProcessor(consumer, client, pipe, settings.TeslaTelemetryTopic, &logger)
		go proc.Batcher(ctx, 5*time.Second)
		go proc.Consume(ctx, p)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	cancel()

}
