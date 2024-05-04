package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/DIMO-Network/shared"
	"github.com/DIMO-Network/tesla-telemetry-processor/internal/config"
	"github.com/burdiyan/kafkautil"
	"github.com/gofiber/adaptor/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/lovoo/goka"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
	"github.com/segmentio/ksuid"
	"github.com/teslamotors/fleet-telemetry/protos"
	"google.golang.org/protobuf/proto"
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
		Type         string `json:"type"`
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

				if event.Type != integrationCreateEventType && event.Type != integrationDeleteEventType {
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

				modifyType := "Add"
				if event.Type == integrationDeleteEventType {
					modifyType = "Remove"
				}

				ctx.Emit(goka.Stream(settings.TeslaMappingTopic), ie.Device.VIN, &shared.CloudEvent[userDeviceIDData]{
					Data: userDeviceIDData{
						UserDeviceID: ie.Device.ID,
						Type:         modifyType,
					},
				})
			},
		),
		goka.Output(goka.Stream(settings.TeslaMappingTopic), &shared.JSONCodec[shared.CloudEvent[userDeviceIDData]]{}),
	)

	logger.Info().Msgf("Group %s reading cluster events from topic %s.", settings.EventGroup, settings.EventTopic)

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

				if event.Data.Type == "Remove" {
					if slices.Contains(tableEvent.Data.UserDeviceIDs, event.Data.UserDeviceID) {
						logger.Info().Str("userDeviceId", event.Data.UserDeviceID).Msgf("Un-mapping VIN %s from user device.", ctx.Key())

						tableEvent.Data.UserDeviceIDs = slices.DeleteFunc(tableEvent.Data.UserDeviceIDs, func(s string) bool {
							return s == event.Data.UserDeviceID
						})

						if len(tableEvent.Data.UserDeviceIDs) == 0 {
							ctx.Delete()
						} else {
							ctx.SetValue(tableEvent)
						}
					}
				} else {
					if !slices.Contains(tableEvent.Data.UserDeviceIDs, event.Data.UserDeviceID) {
						tableEvent.Data.UserDeviceIDs = append(tableEvent.Data.UserDeviceIDs, event.Data.UserDeviceID)
						logger.Info().Str("userDeviceId", event.Data.UserDeviceID).Msgf("Mapping VIN %s to user device.", ctx.Key())
						ctx.SetValue(tableEvent)
					}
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

				v := ctx.Join(goka.GroupTable(mappingGroup.Group()))
				if v == nil {
					logger.Warn().Msgf("No mapping found for VIN %s.", payload.Vin)
					return
				}

				event := v.(*shared.CloudEvent[userDeviceIDsData])

				out := &shared.CloudEvent[Status]{
					ID:          ksuid.New().String(),
					Source:      "dimo/integration/" + settings.TeslaIntegrationID,
					SpecVersion: "1.0",
					Subject:     "",
					Time:        time.Now(),
					Type:        "zone.dimo.device.status.update",
					Data: Status{
						Timestamp: payload.CreatedAt.AsTime(),
					},
				}

				processed := 0

				for _, d := range payload.Data {
					switch d.Key {
					case protos.Field_Location:
						loc := d.Value.GetLocationValue()
						out.Data.Latitude = &loc.Latitude
						out.Data.Longitude = &loc.Longitude
						processed++
					case protos.Field_Odometer:
						odomStr := d.Value.GetStringValue()
						odom, err := strconv.ParseFloat(odomStr, 64)
						if err != nil {
							logger.Err(err).Msgf("Error parsing odometer value %q.", odomStr)
							continue
						}
						out.Data.Odometer = &odom
						processed++
					case protos.Field_Soc:
						socStr := d.Value.GetStringValue()
						soc, err := strconv.ParseFloat(socStr, 64)
						if err != nil {
							logger.Err(err).Msgf("Error parsing state of charge value %q.", socStr)
							continue
						}
						out.Data.SOC = Ref(soc / 100)
						processed++
					case protos.Field_EstBatteryRange:
						rangeMiStr := d.Value.GetStringValue()
						rangeMi, err := strconv.ParseFloat(rangeMiStr, 64)
						if err != nil {
							logger.Err(err).Msgf("Error parsing estimated battery range value %q.", rangeMiStr)
							continue
						}
						out.Data.Range = Ref(miToKmFactor * rangeMi)
						processed++
					case protos.Field_VehicleSpeed:
						speedMPHStr := d.Value.GetStringValue()
						speedMPH, err := strconv.ParseFloat(speedMPHStr, 64)
						if err != nil {
							logger.Err(err).Msgf("Error parsing speed value %q.", speedMPHStr)
							continue
						}
						out.Data.Speed = Ref(miToKmFactor * speedMPH)
						processed++
					default:
						logger.Warn().Msgf("Got an unexpected field %s.", d.Key)
					}
				}

				if processed == 0 {
					// We didn't translate anything.
					return
				}

				for _, userDeviceID := range event.Data.UserDeviceIDs {
					out.Subject = userDeviceID
					ctx.Emit(goka.Stream(settings.DeviceStatusTopic), userDeviceID, out)
				}
			},
		),
		goka.Output(goka.Stream(settings.DeviceStatusTopic), &shared.JSONCodec[shared.CloudEvent[Status]]{}),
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

type Status struct {
	VehicleID            *string       `json:"vehicleId"`
	Charging             *bool         `json:"charging,omitempty"`
	Latitude             *float64      `json:"latitude,omitempty"`
	Longitude            *float64      `json:"longitude,omitempty"`
	Odometer             *float64      `json:"odometer,omitempty"`
	Range                *float64      `json:"range,omitempty"`
	FuelPercentRemaining *float64      `json:"fuelPercentRemaining,omitempty"`
	BatteryCapacity      *float64      `json:"batteryCapacity,omitempty"`
	SOC                  *float64      `json:"soc,omitempty"`
	ChargeLimit          *float64      `json:"chargeLimit,omitempty"`
	Timestamp            time.Time     `json:"timestamp"`
	Oil                  *float64      `json:"oil,omitempty"`
	Make                 *string       `json:"make,omitempty"`
	Model                *string       `json:"model,omitempty"`
	Tires                *TirePressure `json:"tires,omitempty"`
	Year                 *int          `json:"year,omitempty"`
	Errors               []*Error      `json:"errors,omitempty"`
	VIN                  *string       `json:"vin,omitempty"`
	Speed                *float64      `json:"speed,omitempty"`
	AmbientTemp          *float64      `json:"ambientTemp,omitempty"`
	Charger              *Charger      `json:"charger,omitempty"`
}

type Charger struct {
	Power float64 `json:"power"`
}

type TirePressure struct {
	FrontLeft  float64 `json:"frontLeft"`
	FrontRight float64 `json:"frontRight"`
	BackLeft   float64 `json:"backLeft"`
	BackRight  float64 `json:"backRight"`
}

func Ref[A any](a A) *A {
	return &a
}

// DIMOError is a slight modification of the Smartcar error type. We
// given an indication of the mapping.
// https://smartcar.com/docs/api/#errors
type Error struct {
	// ErrorCode is "statusCode".
	ErrorCode int `json:"errorCode"`
	// Type is the batch request "path" with the leading "/" removed.
	Type string `json:"type"`
	// Resolution is "resolution", which is an object.
	Resolution json.RawMessage `json:"resolution"`
	// ErrorType is "type".
	ErrorType string `json:"errorType"`
	// Description is Description.
	Description string `json:"description"`
}
