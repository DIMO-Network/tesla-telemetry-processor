package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/DIMO-Network/shared"
	pb_swallet "github.com/DIMO-Network/synthetic-wallet-instance/pkg/grpc"
	"github.com/DIMO-Network/tesla-telemetry-processor/internal/config"
	"github.com/DIMO-Network/tesla-telemetry-processor/internal/services"
	"github.com/IBM/sarama"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

	udConn, err := grpc.NewClient(settings.DevicesGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Fatal().Err(err).Msgf("Failed to connect to user devices grpc endpoint %s.", settings.LogLevel)
	}

	udClient := pb_devices.NewUserDeviceServiceClient(udConn)

	sdConn, err := grpc.NewClient(settings.SyntheticDevicesGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		logger.Fatal().Err(err).Msgf("Failed to connect to user devices grpc endpoint %s.", settings.LogLevel)
	}

	sdClient := pb_swallet.NewSyntheticWalletClient(sdConn)

	disClient, err := services.NewDISClient(settings.TeslaDISClientTLSCert, settings.TeslaDISClientTLSKey, settings.DISCACert, settings.DISHost, settings.RetryBackoffSeconds, settings.DISRetryLimit, &logger)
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

	pipe := make(chan services.VehMetaData, 1)
	batch := services.NewBatcher(disClient, sdClient, settings.VehicleContract, settings.SyntheticContract, settings.TeslaConnectionAddr, settings.ChainID, &logger)
	vinMap := services.NewVinMap(udClient, &logger)
	proc := services.NewProcessor(pipe, batch, vinMap, &logger)

	group, gCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		logger.Info().Msgf("starting batcher: batch duration %d seconds", settings.BatcherDurationSeconds)
		logger.Info().Msgf("dis retry attempts: %d", settings.DISRetryLimit)
		if err := proc.Batcher(gCtx, time.Duration(settings.BatcherDurationSeconds)*time.Second); err != nil {
			return fmt.Errorf("batcher ended with error: %w", err)
		}
		return nil
	})

	group.Go(func() error {
		for {
			logger.Info().Msgf("starting consumer: %s", settings.TeslaTelemetryTopic)
			if err := consumer.Consume(gCtx, strings.Split(settings.TeslaTelemetryTopic, ","), proc); err != nil {
				if errors.Is(err, sarama.ErrClosedConsumerGroup) {
					return nil
				}
				logger.Err(err).Msg("consumer failure")
				return err
			}
			if gCtx.Err() != nil { // returning nil since this can only be context cancelled
				return nil
			}
		}
	})

	go serveMonitoring(settings.MonPort, &logger)

	if err := group.Wait(); err != nil {
		logger.Fatal().Err(err).Msg("Server error on shutdown.")
	}

	logger.Info().Msg("graceful shutdown complete")
}

func serveMonitoring(port string, logger *zerolog.Logger) {
	logger.Info().Str("port", port).Msg("Starting monitoring web server.")

	monApp := fiber.New(fiber.Config{DisableStartupMessage: true})

	monApp.Get("/", func(c *fiber.Ctx) error { return nil })
	monApp.Get("/metrics", adaptor.HTTPHandler(promhttp.Handler()))

	if err := monApp.Listen(":" + port); err != nil {
		logger.Fatal().Err(err).Str("port", port).Msg("Failed to start monitoring web server.")
	}
}
