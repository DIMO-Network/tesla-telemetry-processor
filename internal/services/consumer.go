package services

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/DIMO-Network/model-garage/pkg/cloudevent"
	pb_swallet "github.com/DIMO-Network/synthetic-wallet-instance/pkg/grpc"
	"github.com/IBM/sarama"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/rs/zerolog"
	"github.com/segmentio/ksuid"
)

type Processor struct {
	devicesClient pb_devices.UserDeviceServiceClient
	swalletClient pb_swallet.SyntheticWalletClient
	disClient     *DISClient
	pipe          chan VehicleData

	topic               string
	vehicleContract     common.Address
	synthDeviceContract common.Address
	teslaConnectionAddr string
	chainID             int

	vinToTokenID map[string][]vehicleInfos // add prod check to make sure this is always length 1

	logger *zerolog.Logger
}

func NewProcessor(
	devicesClient pb_devices.UserDeviceServiceClient,
	swalletClient pb_swallet.SyntheticWalletClient,
	disClient *DISClient,
	pipe chan VehicleData,

	topic string,
	vehicleContract common.Address,
	synthDeviceContract common.Address,
	teslaConnectionAddr string,
	chainID int,

	logger *zerolog.Logger) *Processor {
	return &Processor{
		devicesClient: devicesClient,
		swalletClient: swalletClient,
		disClient:     disClient,
		pipe:          pipe,

		topic:               topic,
		vehicleContract:     vehicleContract,
		synthDeviceContract: synthDeviceContract,
		teslaConnectionAddr: teslaConnectionAddr,
		chainID:             chainID,

		vinToTokenID: map[string][]vehicleInfos{},
		logger:       logger,
	}
}

type vehicleInfos struct {
	vehicleTknID   uint64
	walletChildNum uint64
	synDevTknID    uint64
}

type VehicleData struct {
	vehicleTknID   uint64
	walletChildNum uint64
	synDevTknID    uint64
	data           []byte
}

type teslaData struct {
	payloads [][]byte
}

func (p *Processor) Batcher(ctx context.Context, waitFor time.Duration) error {
	ticker := time.NewTicker(waitFor)
	data := make(map[uint64]cloudevent.CloudEvent[teslaData])
	for {
		select {
		case <-ctx.Done():
			p.logger.Warn().Msg("context cancelled")
			return nil
		case <-ticker.C:
			go p.sendBatchedData(ctx, data)
			data = map[uint64]cloudevent.CloudEvent[teslaData]{}
		case payload := <-p.pipe:
			for tokenID := range payload.vehicleTknID {
				vals, ok := data[tokenID]
				if !ok {
					vDID := cloudevent.NFTDID{
						ChainID:         uint64(p.chainID),
						ContractAddress: p.vehicleContract,
						TokenID:         uint32(tokenID),
					}

					sdDID := cloudevent.NFTDID{
						ChainID:         uint64(p.chainID),
						ContractAddress: p.synthDeviceContract,
						TokenID:         uint32(payload.synDevTknID),
					}

					vals = cloudevent.CloudEvent[teslaData]{
						CloudEventHeader: cloudevent.CloudEventHeader{
							ID:       ksuid.New().String(),
							Source:   p.teslaConnectionAddr,
							Producer: sdDID.String(),
							Subject:  vDID.String(),
							Time:     time.Now(),
							Type:     cloudevent.TypeStatus,
							Extras: map[string]any{
								"walletChildNum": payload.walletChildNum,
							},
						},
					}

					data[tokenID] = vals
				}

				vals.Data.payloads = append(vals.Data.payloads, payload.data)
				data[tokenID] = vals
			}
		}
	}
}

func (p Processor) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (p Processor) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// TODO(ae): retry logic; where do we send things after failing X num of times?
func (p Processor) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {

	for {
		select {
		case msg := <-claim.Messages():
			vin := string(msg.Key)
			vehInfos, ok := p.vinToTokenID[vin]
			if !ok {
				if len(vin) != 17 {
					p.logger.Warn().Str("vin", vin).Msg("invalid vin length. skipping.")
					continue
				}

				// vin <-> tknID relationship might change if someone burns/ remints, etc.
				userDevice, err := p.devicesClient.GetUserDeviceByVIN(
					session.Context(), &pb_devices.GetUserDeviceByVINRequest{
						Vin: vin,
					},
				)
				if err != nil {
					p.logger.Err(err).Str("vin", vin).Msg("failed to fetch user device by vin")
					continue
				}

				if userDevice.TokenId == nil {
					err := fmt.Errorf("vehicle not minted")
					p.logger.Err(err).Str("vin", vin).Msg("failed to fetch vehicle token by vin")
					continue
				}

				if userDevice.SyntheticDevice == nil {
					err := errors.New("synthetic device not minted")
					p.logger.Err(err).Str("vin", vin).Uint64("token_id", *userDevice.TokenId).Msg("failed to fetch vehicle infos")
				}

				vehInfos = append(vehInfos, vehicleInfos{
					vehicleTknID:   *userDevice.TokenId,
					walletChildNum: userDevice.SyntheticDevice.WalletChildNumberId,
					synDevTknID:    userDevice.SyntheticDevice.TokenId,
				})
			}

			for _, veh := range vehInfos {
				p.pipe <- VehicleData{
					vehicleTknID:   veh.vehicleTknID,
					walletChildNum: veh.walletChildNum,
					synDevTknID:    veh.synDevTknID,
					data:           msg.Value,
				}
			}

			session.MarkMessage(msg, "") // need to change this to happen after sent to dis

		default:
			p.logger.Warn().Msg("channel is backed up! ")

			// TODO(ae): mark messages once batches have gone out
		}
	}
}

func (p *Processor) sendBatchedData(ctx context.Context, data map[uint64]cloudevent.CloudEvent[teslaData]) {
	for _, cloudEventPayload := range data {
		go p.signAndSendStatus(ctx, cloudEventPayload)
	}
}

func (p *Processor) signAndSendStatus(ctx context.Context, data cloudevent.CloudEvent[teslaData]) {
	p.logger.Info().Msg("sending status to dis")

	b, err := p.signPayload(ctx, data)
	if err != nil {
		p.logger.Err(err).Msg("failed to marshal cloud event data")
	}

	success, err := p.disClient.Send(ctx, b)
	if err != nil {
		p.logger.Err(err).Msg("error sending data to DIS")
	}

	if !success {
		p.logger.Info().Msg("failed to send data to DIS")
	}

	// retry

}

func (p *Processor) signPayload(ctx context.Context, data cloudevent.CloudEvent[teslaData]) ([]byte, error) {
	walletNum, ok := data.Extras["walletChildNum"].(uint64)
	if !ok {
		return nil, errors.New("failed to extract wallet child number for synthetic device from payload")
	}
	keccak256Hash := crypto.Keccak256(data.Data.payloads...)
	signedResp, err := p.swalletClient.SignHash(ctx, &pb_swallet.SignHashRequest{
		ChildNumber: uint32(walletNum),
		Hash:        keccak256Hash,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to sign the batched status update for syntheticDevice: %s: %w", walletNum, err)
	}

	data.Extras = map[string]any{
		"signature": signedResp,
	}

	out, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}

	return out, nil
}
