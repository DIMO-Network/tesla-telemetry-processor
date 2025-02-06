package main

import (
	"context"
	"log"
	"os"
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

const miToKmFactor = 1.609344

const integrationCreateEventType = "com.dimo.zone.device.integration.create"
const integrationDeleteEventType = "com.dimo.zone.device.integration.delete"

func main() {
	ctx := context.Background()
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
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	brokers := strings.Split(settings.KafkaBrokers, ",")
	consumerGroup, err := sarama.NewConsumerGroup(brokers, settings.TeslaTelemetryGroup, config)
	if err != nil {
		log.Panicf("error creating consumer group client: %v", err)
	}

	pipe := make(chan services.TelemetryStore, 1000) // how big? settings var

	proc := services.NewProcessor(client, pipe, &logger)
	go proc.Batcher(ctx, 10*time.Second)

	for {
		err := consumerGroup.Consume(ctx, []string{settings.TeslaTelemetryTopic}, proc)
		if err != nil {
			log.Panicf("Error from consumer: %v", err)
		}
	}

	// listen for killed context

}
