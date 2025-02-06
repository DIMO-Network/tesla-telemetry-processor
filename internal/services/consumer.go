package services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/DIMO-Network/shared"

	// pb_swallet "github.com/DIMO-Network/synthetic-wallet-instance/pkg/grpc"
	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

type Processor struct {
	vinToTokenID  map[string][]uint64 // add prod check to make sure this is always length 1
	pipe          chan TelemetryStore
	devicesClient pb_devices.UserDeviceServiceClient
	// swalletClient pb_swallet.SyntheticWalletClient
	logger *zerolog.Logger
}

func NewProcessor(devicesClient pb_devices.UserDeviceServiceClient, pipe chan TelemetryStore, logger *zerolog.Logger) *Processor {
	return &Processor{
		vinToTokenID:  map[string][]uint64{},
		devicesClient: devicesClient,
		// swalletClient: swalletClient,
		pipe:   pipe,
		logger: logger,
	}
}

type TelemetryStore struct {
	VehID []uint64
	Data  json.RawMessage
}

func (p *Processor) Batcher(ctx context.Context, waitFor time.Duration) error {
	ticker := time.NewTicker(waitFor)
	data := make(map[uint64][]shared.CloudEvent[json.RawMessage])
	for {
		select {
		case <-ctx.Done():
			fmt.Println("send final batch")
			return p.sendBatch(data)
		case <-ticker.C:

			// could send this in the background but that might get weird
			if err := p.sendBatch(data); err != nil {
				// error state? retry? anything?
				p.logger.Err(err).Msg("failed to send batch")
			}

			data = map[uint64][]shared.CloudEvent[json.RawMessage]{}
		case telemetryPayload := <-p.pipe:
			for _, tokenID := range telemetryPayload.VehID {
				vals, ok := data[tokenID]
				if !ok {
					vals = []shared.CloudEvent[json.RawMessage]{}
					data[tokenID] = vals
				}

				// TODO(ae): confirm metadata to include
				data[tokenID] = append(vals, shared.CloudEvent[json.RawMessage]{
					Time:        time.Now(),
					Type:        "zone.dimo.tesla.telemetry.ingest",
					Subject:     fmt.Sprintf("%d", tokenID),
					Source:      "tesla",
					SpecVersion: "1",
					Data:        telemetryPayload.Data,
				})
			}
		}
	}
}

func (c Processor) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (c Processor) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// TODO(ae): retry logic; where do we send things after failing X num of times?
func (c Processor) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		vin := string(msg.Key)
		vehTknID, ok := c.vinToTokenID[vin]
		if !ok {
			if len(vin) != 17 {
				c.logger.Warn().Str("vin", vin).Msg("invalid vin length. skipping.")
				// failure state? do something?
				continue
			}

			userDevice, err := c.devicesClient.GetUserDeviceByVIN(
				sess.Context(), &pb_devices.GetUserDeviceByVINRequest{
					Vin: vin,
				},
			)
			if err != nil {
				// retry loop? failure state?
				return err
			}

			// if userDevice.VinConfirmed == false {
			// 	//  do something?
			// }

			if userDevice.TokenId == nil {
				// not minted! do something?
			}

			vehTknID = append(vehTknID, *userDevice.TokenId)
			// go get vehicle token id based on vin
		}

		var data json.RawMessage
		if err := json.Unmarshal(msg.Value, &data); err != nil {
			// do something?
		}

		c.pipe <- TelemetryStore{
			VehID: vehTknID,
			Data:  data,
		}

		sess.MarkMessage(msg, "")
	}
	return nil
}

func (p *Processor) sendBatch(data map[uint64][]shared.CloudEvent[json.RawMessage]) error {
	fmt.Println("\nSending in batch: ")
	b, _ := json.MarshalIndent(data, "", " ")
	fmt.Println(string(b), "\n\n")
	return nil
}

// TODO(ae): sign payload
// func (p *Processor) signPayload(ctx context.Context, vehID uint64, data map[string]any) error {
// 	return nil
// }
