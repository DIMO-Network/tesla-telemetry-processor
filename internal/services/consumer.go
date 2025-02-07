package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/DIMO-Network/model-garage/pkg/cloudevent"
	"github.com/ethereum/go-ethereum/common"
	"github.com/segmentio/ksuid"

	pb_swallet "github.com/DIMO-Network/synthetic-wallet-instance/pkg/grpc"
	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

const (
	jsonMIME                  = "application/json"
	DIMOCloudEventType        = "dimo.status"
	DIMOCloudEventSpecVersion = "1.0"
)

type Processor struct {
	consumer            sarama.Consumer
	vinToTokenID        map[string][]uint64 // add prod check to make sure this is always length 1
	pipe                chan TelemetryStore
	devicesClient       pb_devices.UserDeviceServiceClient
	topic               string
	disHost             string
	teslaConnectionAddr string
	chainID             int
	vehicleContract     string
	swalletClient       pb_swallet.SyntheticWalletClient
	teslaDISClient      *http.Client
	logger              *zerolog.Logger
}

func NewProcessor(
	consumer sarama.Consumer,
	devicesClient pb_devices.UserDeviceServiceClient,
	swalletClient pb_swallet.SyntheticWalletClient,
	teslaDISClient *http.Client,
	pipe chan TelemetryStore,
	topic,
	disHost,
	vehicleContract string,
	chainID int,
	logger *zerolog.Logger) *Processor {
	return &Processor{
		consumer:       consumer,
		vinToTokenID:   map[string][]uint64{},
		devicesClient:  devicesClient,
		teslaDISClient: teslaDISClient,
		disHost:        disHost,
		swalletClient:  swalletClient,
		pipe:           pipe,
		logger:         logger,
		topic:          topic,
	}
}

type TelemetryStore struct {
	VehID []uint64
	Data  []byte
}

func (p *Processor) Batcher(ctx context.Context, waitFor time.Duration) error {
	ticker := time.NewTicker(waitFor)
	data := make(map[uint64]cloudevent.CloudEvent[[][]byte])
	for {
		select {
		case <-ctx.Done():
			p.logger.Warn().Msg("send final batch!")
			p.sendBatchedData(ctx, data)
		case <-ticker.C:
			// do we want a max num of batches that we're sending at once?
			// TODO(ae) handle timeout/ retry inside it
			go p.sendBatchedData(ctx, data)
			data = map[uint64]cloudevent.CloudEvent[[][]byte]{}
		case telemetryPayload := <-p.pipe:
			for _, tokenID := range telemetryPayload.VehID {
				vals, ok := data[tokenID]
				if !ok {
					vDID := cloudevent.NFTDID{
						ChainID:         uint64(p.chainID),
						ContractAddress: common.HexToAddress(p.vehicleContract),
						TokenID:         uint32(tokenID),
					}
					// TODO(ae): update devices api w grpc that gets all infos needed
					sdDID := cloudevent.NFTDID{
						// ChainID:         s.ChainID,
						// ContractAddress: common.HexToAddress(s.Settings.SyntheticContract),
						// TokenID:         uint32(token.SyntheticDevice.TokenID),
					}

					vals = cloudevent.CloudEvent[[][]byte]{
						CloudEventHeader: cloudevent.CloudEventHeader{
							ID:          ksuid.New().String(),
							Source:      p.teslaConnectionAddr,
							Producer:    sdDID.String(),
							SpecVersion: DIMOCloudEventSpecVersion,
							Subject:     vDID.String(),
							Time:        time.Now(),
							Type:        DIMOCloudEventType,
						},
					}

					data[tokenID] = vals
				}

				vals.Data = append(vals.Data, telemetryPayload.Data)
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
				continue
			}

			// vin <-> tknID relationship might change if someone burns/ remints, etc.
			userDevice, err := c.devicesClient.GetUserDeviceByVIN(
				ctx, &pb_devices.GetUserDeviceByVINRequest{
					Vin: vin,
				},
			)
			if err != nil {
				c.logger.Err(err).Str("vin", vin).Msg("failed to fetch user device by vin")
				continue
			}

			if userDevice.TokenId == nil {
				err := fmt.Errorf("vehicle not minted")
				c.logger.Err(err).Str("vin", vin).Msg("failed to fetch vehicle token by vin")
				continue
			}

			vehTknID = append(vehTknID, *userDevice.TokenId)
		}

		select {
		case c.pipe <- TelemetryStore{
			VehID: vehTknID,
			Data:  msg.Value,
		}:
		default:
			// TODO(ae): empty out old stuff in channel if we get to this point
			c.logger.Warn().Msg("channel is backed up! ")

		}
		// TODO(ae): mark messages once batches have gone out
	}
	return nil
}

func (p *Processor) sendBatchedData(ctx context.Context, data map[uint64]cloudevent.CloudEvent[[][]byte]) {
	for k, v := range data {
		go p.signAndSendStatus(ctx, k, 0, v) // not using synthetic device wallet child num for now
	}
}

func (p *Processor) signAndSendStatus(ctx context.Context, vehTknID uint64, synDevWalletChildNum int, data cloudevent.CloudEvent[[][]byte]) {
	p.logger.Info().Uint64("vehicleTokenID", vehTknID).Msg("sending status to dis")
	// keccak256Hash := crypto.Keccak256(data.Data...)
	// signedResp, err := p.swalletClient.SignHash(ctx, &pb_swallet.SignHashRequest{
	// 	ChildNumber: uint32(synDevWalletChildNum),
	// 	Hash:        keccak256Hash,
	// })
	// if err != nil {
	// 	return fmt.Errorf("failed to sign the batched status update for syntheticDevice: %s: %w", synDevWalletChildNum, err)
	// }

	// data.Extras = map[string]any{
	// 	"signature": signedResp,
	// }
	b, err := json.Marshal(data)
	if err != nil {
		p.logger.Err(err).Uint64("vehicleTokenID", vehTknID).Msg("failed to marshal cloud event data")
	}

	resp, err := p.teslaDISClient.Post(p.disHost, jsonMIME, bytes.NewBuffer(b))
	if err != nil {
		p.logger.Err(err).Uint64("vehicleTokenID", vehTknID).Msg("failed to send data to DIS")
	}

	defer resp.Body.Close()
	if _, err := io.ReadAll(resp.Body); err != nil {
		p.logger.Err(err).Uint64("vehicleTokenID", vehTknID).Msg("failed to response body")
	}

	if resp.StatusCode != http.StatusOK {
		p.logger.Warn().Uint64("vehicleTokenID", vehTknID).Msgf("got status code %d from DIS", resp.StatusCode)
	}
}

// TODO(ae): sign payload
// func (p *Processor) signPayload(ctx context.Context, vehID uint64, data map[string]any) error {
// 	return nil
// }
