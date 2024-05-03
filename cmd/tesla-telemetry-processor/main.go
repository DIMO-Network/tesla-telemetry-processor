package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/DIMO-Network/shared"
	"github.com/DIMO-Network/tesla-telemetry-processor/internal/config"
	"github.com/burdiyan/kafkautil"
	"github.com/gofiber/adaptor/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/lovoo/goka"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"
)

func main() {
	ctx := context.Background()
	logger := zerolog.New(os.Stdout).With().
		Timestamp().
		Str("app", "streamr-status-processor").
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

	group := goka.DefineGroup(
		goka.Group(settings.TeslaTelemetryGroup),
		goka.Input(
			goka.Stream(settings.TeslaTelemetryTopic),
			&TeslaTelemetryCodec{},
			func(ctx goka.Context, msg any) {
				payload := msg.(*protos.Payload)
				fmt.Printf("VIN %s, Time %s", payload.Vin, payload.CreatedAt.AsTime())
				for _, d := range payload.Data {
					switch d.Key {
					case protos.Field_Location:
						loc := d.Value.GetLocationValue()
						fmt.Printf("Got location (%f, %f).", loc.Latitude, loc.Longitude)
					case protos.Field_Odometer:
						odomStr := d.Value.GetStringValue()
						odom, _ := strconv.ParseFloat(odomStr, 64)
						fmt.Printf("Got odometer %f.", odom)
					default:
						fmt.Printf("Got another signal %#+v", d.Value)
					}
				}
			},
		),
	)

	go serveMonitoring(settings.MonPort, &logger)

	processor, err := goka.NewProcessor(strings.Split(settings.KafkaBrokers, ","), group, goka.WithHasher(kafkautil.MurmurHasher))
	if err != nil {
		logger.Fatal().Err(err).Msg("Couldn't create Goka processor.")
	}

	if err := processor.Run(ctx); err != nil {
		logger.Fatal().Err(err).Msg("Error running processor.")
	}
}

type TeslaTelemetryCodec struct{}

func (TeslaTelemetryCodec) Encode(value any) ([]byte, error) {
	return nil, errors.New("encoding is not supported")
}

func (TeslaTelemetryCodec) Decode(data []byte) (any, error) {
	var value protos.Payload
	return &value, proto.Unmarshal(data, &value)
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
