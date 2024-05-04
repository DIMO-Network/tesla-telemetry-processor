package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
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

const integrationCreateEventType = "com.dimo.zone.device.integration.create"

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

	type IntegrationEvent struct {
		Device struct {
			ID  string `json:"id"`
			VIN string `json:"vin"`
		}
		Integration struct {
			ID string `json:"id"`
		}
	}

	type userDeviceIDData struct {
		UserDeviceID string `json:"userDeviceId"`
	}

	type userDeviceIDsData struct {
		UserDeviceIDs []string `json:"userDeviceIds"`
	}

	// No useful key.
	eventGroup := goka.DefineGroup(
		goka.Group(settings.EventGroup),
		goka.Input(
			goka.Stream(settings.EventTopic),
			&shared.JSONCodec[shared.CloudEvent[json.RawMessage]]{},
			func(ctx goka.Context, msg any) {
				event := msg.(*shared.CloudEvent[json.RawMessage])

				if event.Type != integrationCreateEventType {
					return
				}

				var ie IntegrationEvent
				err := json.Unmarshal(event.Data, &ie)
				if err != nil {
					return
				}

				if ie.Integration.ID != settings.TeslaIntegrationID {
					return
				}

				ctx.Emit(goka.Stream(settings.TeslaMappingTopic), ie.Device.VIN, &shared.CloudEvent[userDeviceIDData]{
					Data: userDeviceIDData{
						UserDeviceID: ie.Device.ID,
					},
				})
			},
		),
		goka.Output(goka.Stream(settings.TeslaMappingTopic), &shared.JSONCodec[shared.CloudEvent[userDeviceIDData]]{}),
	)

	logger.Info().Msgf("Group %s reading cluster events from topic %s.", settings.EventGroup, settings.TeslaMappingTopic)

	mappingGroup := goka.DefineGroup(
		goka.Group(settings.TeslaMappingGroup),
		goka.Persist(&shared.JSONCodec[shared.CloudEvent[userDeviceIDsData]]{}),
		goka.Input(
			goka.Stream(settings.TeslaMappingTopic),
			&shared.JSONCodec[shared.CloudEvent[userDeviceIDData]]{},
			func(ctx goka.Context, msg any) {
				event := msg.(*shared.CloudEvent[userDeviceIDData])

				v := ctx.Value()
				var tableEvent *shared.CloudEvent[userDeviceIDsData]
				if v == nil {
					tableEvent = &shared.CloudEvent[userDeviceIDsData]{
						Data: userDeviceIDsData{
							UserDeviceIDs: []string{},
						},
					}
				} else {
					tableEvent = v.(*shared.CloudEvent[userDeviceIDsData])
				}

				if !slices.Contains(tableEvent.Data.UserDeviceIDs, event.Data.UserDeviceID) {
					tableEvent.Data.UserDeviceIDs = append(tableEvent.Data.UserDeviceIDs, event.Data.UserDeviceID)
					logger.Info().Str("userDeviceId", event.Data.UserDeviceID).Msgf("Mapping VIN %s to user device.", ctx.Key())
					ctx.SetValue(tableEvent)
				}
			},
		),
	)

	logger.Info().Msgf("Group %s reading new VIN-to-userDeviceId mappings from topic %s.", settings.TeslaMappingGroup, settings.TeslaMappingTopic)

	// Keyed by VIN.
	telemetryGroup := goka.DefineGroup(
		goka.Group(settings.TeslaTelemetryGroup),
		goka.Join(goka.GroupTable(mappingGroup.Group()), &shared.JSONCodec[shared.CloudEvent[userDeviceIDsData]]{}),
		goka.Input(
			goka.Stream(settings.TeslaTelemetryTopic),
			&TeslaTelemetryCodec{},
			func(ctx goka.Context, msg any) {
				payload := msg.(*protos.Payload)
				fmt.Printf("VIN %s, Time %s, Key %q\n", payload.Vin, payload.CreatedAt.AsTime(), ctx.Key())

				v := ctx.Join(goka.GroupTable(mappingGroup.Group()))
				if v == nil {
					fmt.Printf("VIN unknown to us")
					return
				}

				event := v.(*shared.CloudEvent[userDeviceIDsData])
				fmt.Printf("VIN known to us. Maps to devices %s\n", event.Data.UserDeviceIDs)

				for _, d := range payload.Data {
					switch d.Key {
					case protos.Field_Location:
						loc := d.Value.GetLocationValue()
						fmt.Printf("Got location (%f, %f).\n", loc.Latitude, loc.Longitude)
					case protos.Field_Odometer:
						odomStr := d.Value.GetStringValue()
						odom, _ := strconv.ParseFloat(odomStr, 64)
						fmt.Printf("Got odometer %f.\n", odom)
					default:
						fmt.Printf("Got another signal %s.\n", d.Key)
					}
				}
			},
		),
	)

	logger.Info().Msgf("Group %s reading telemetry payloads from topic %s.", settings.TeslaTelemetryGroup, settings.TeslaTelemetryTopic)

	eventProcessor, err := goka.NewProcessor(strings.Split(settings.KafkaBrokers, ","), eventGroup, goka.WithHasher(kafkautil.MurmurHasher))
	if err != nil {
		logger.Fatal().Err(err).Msg("Couldn't create Goka processor.")
	}

	mappingProcessor, err := goka.NewProcessor(strings.Split(settings.KafkaBrokers, ","), mappingGroup, goka.WithHasher(kafkautil.MurmurHasher))
	if err != nil {
		logger.Fatal().Err(err).Msg("Couldn't create Goka processor.")
	}

	telemetryProcessor, err := goka.NewProcessor(strings.Split(settings.KafkaBrokers, ","), telemetryGroup, goka.WithHasher(kafkautil.MurmurHasher))
	if err != nil {
		logger.Fatal().Err(err).Msg("Couldn't create Goka processor.")
	}

	go func() {
		if err := eventProcessor.Run(ctx); err != nil {
			logger.Fatal().Err(err).Msg("Error running processor.")
		}
	}()

	go func() {
		if err := mappingProcessor.Run(ctx); err != nil {
			logger.Fatal().Err(err).Msg("Error running processor.")
		}
	}()

	go func() {
		if err := telemetryProcessor.Run(ctx); err != nil {
			logger.Fatal().Err(err).Msg("Error running processor.")
		}
	}()

	serveMonitoring(settings.MonPort, &logger)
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
