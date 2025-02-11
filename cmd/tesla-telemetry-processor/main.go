package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/DIMO-Network/shared"
	"github.com/DIMO-Network/tesla-telemetry-processor/internal/config"
	"github.com/DIMO-Network/tesla-telemetry-processor/internal/services"
	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/credentials/insecure"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"google.golang.org/grpc"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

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

	brokers := strings.Split(settings.KafkaBrokers, ",")
	kClient, err := sarama.NewClient(brokers, config)
	if err != nil {
		logger.Fatal().Err(err).Msg("error creating kafka client")
	}

	consumer, err := sarama.NewConsumerGroupFromClient(settings.TeslaTelemetryGroup, kClient)
	if err != nil {
		logger.Fatal().Err(err).Msg("error creating consumer from client")
	}

	pipe := make(chan services.VehicleData, 1)
	batch := services.NewBatcher(disClient, settings.VehicleContract, settings.SyntheticDeviceContract, settings.TeslaConnectionAddr, settings.ChainID)
	vinMap := services.NewVinMap(udClient, &logger)
	proc := services.NewProcessor(pipe, batch, vinMap, &logger)

	group, gCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		if err := proc.Batcher(gCtx, time.Duration(settings.BatcherDurationSeconds)*time.Second); err != nil {
			return fmt.Errorf("batcher ended with error: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		if err := consumer.Consume(gCtx, strings.Split(settings.TeslaTelemetryTopic, ","), proc); err != nil {
			return fmt.Errorf("consumer session ended with error: %w", err)
		}
		return nil
	})
	if err := group.Wait(); err != nil {
		logger.Fatal().Err(err).Msg("Server failed.")
	}
}
