package services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/DIMO-Network/model-garage/pkg/cloudevent"
	"github.com/ethereum/go-ethereum/common"
	"github.com/segmentio/ksuid"

	// pb_swallet "github.com/DIMO-Network/synthetic-wallet-instance/pkg/grpc"
	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

type Processor struct {
	consumer      sarama.Consumer
	vinToTokenID  map[string][]uint64 // add prod check to make sure this is always length 1
	pipe          chan TelemetryStore
	devicesClient pb_devices.UserDeviceServiceClient
	topic         string
	// swalletClient pb_swallet.SyntheticWalletClient
	logger *zerolog.Logger
}

func NewProcessor(consumer sarama.Consumer, devicesClient pb_devices.UserDeviceServiceClient, pipe chan TelemetryStore, topic string, logger *zerolog.Logger) *Processor {
	return &Processor{
		consumer:     consumer,
		vinToTokenID: map[string][]uint64{
			// "7SAYGAEE0NF506500": {1, 2, 3},
		},
		devicesClient: devicesClient,
		// swalletClient: swalletClient,
		pipe:   pipe,
		logger: logger,
		topic:  topic,
	}
}

type TelemetryStore struct {
	VehID []uint64
	Data  []byte
}

func (p *Processor) Batcher(ctx context.Context, waitFor time.Duration) error {
	ticker := time.NewTicker(waitFor)
	data := make(map[uint64][]cloudevent.CloudEvent[[]byte])
	for {
		select {
		case <-ctx.Done():
			fmt.Println("send final batch")
			return p.sendBatch(data)
		case <-ticker.C:
			// do we want a max num of batches that we're sending at once?
			// send in background, pass cancellable ctx
			// handle timeout/ retry inside it
			if err := p.sendBatch(data); err != nil {
				// error state? retry? anything?
				p.logger.Err(err).Msg("failed to send batch")
			}

			data = map[uint64][]cloudevent.CloudEvent[[]byte]{}
		case telemetryPayload := <-p.pipe:
			for _, tokenID := range telemetryPayload.VehID {
				vals, ok := data[tokenID]
				if !ok {
					vals = []cloudevent.CloudEvent[[]byte]{}
					data[tokenID] = vals
				}
				subject := cloudevent.NFTDID{
					ChainID:         1,                          // TODO(ae) make this real value
					ContractAddress: common.HexToAddress("0x1"), // TODO(ae) make this real value
					TokenID:         uint32(tokenID),
				}.String()

				out := cloudevent.CloudEvent[[]byte]{
					CloudEventHeader: cloudevent.CloudEventHeader{
						ID:          ksuid.New().String(),
						Source:      "topic.device.integration.ingest.tesla_V",
						SpecVersion: "1.0",
						Subject:     subject,
						Time:        time.Now(),
						Type:        "dimo.status",
					},
					Data: telemetryPayload.Data,
				}

				// TODO(ae): confirm metadata to include
				data[tokenID] = append(vals, out)
			}
		}
	}
}

func (c Processor) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (c Processor) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// TODO(ae): retry logic; where do we send things after failing X num of times?
func (c Processor) Consume(ctx context.Context, partition int32) error {
	claim, err := c.consumer.ConsumePartition(c.topic, partition, sarama.OffsetNewest)
	if err != nil {
		c.logger.Err(err).Msgf("error consumer partition: %s, %d", c.topic, partition)
		return err
	}

	for msg := range claim.Messages() {
		vin := string(msg.Key)
		vehTknID, ok := c.vinToTokenID[vin]
		if !ok {
			if len(vin) != 17 {
				c.logger.Warn().Str("vin", vin).Msg("invalid vin length. skipping.")
				// failure state? do something?
				continue
			}

			// vin <-> tknID relationship might change if someone burns/ remints, etc.
			userDevice, err := c.devicesClient.GetUserDeviceByVIN(
				ctx, &pb_devices.GetUserDeviceByVINRequest{
					Vin: vin,
				},
			)
			if err != nil {
				// retry loop? failure state?
				return err
			}

			if userDevice.TokenId == nil {
				// not minted! do something?
			}

			vehTknID = append(vehTknID, *userDevice.TokenId)
			// go get vehicle token id based on vin
		}

		select {
		case c.pipe <- TelemetryStore{
			VehID: vehTknID,
			Data:  msg.Value,
		}:
		default:
			fmt.Println("channel is backed up!")
			// empty old stuff!?

		}
		// dont mark until batch goes out
	}
	return nil
}

func (p *Processor) sendBatch(data map[uint64][]cloudevent.CloudEvent[[]byte]) error {
	fmt.Println("\nSending in batch: ")
	b, _ := json.MarshalIndent(data, "", " ")
	fmt.Println(string(b), "\n\n")
	return nil
}

// TODO(ae): sign payload
// func (p *Processor) signPayload(ctx context.Context, vehID uint64, data map[string]any) error {
// 	return nil
// }
