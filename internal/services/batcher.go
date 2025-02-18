package services

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/DIMO-Network/model-garage/pkg/cloudevent"
	pb_swallet "github.com/DIMO-Network/synthetic-wallet-instance/pkg/grpc"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/rs/zerolog"
	"github.com/segmentio/ksuid"
)

const (
	FleetTelemetryDataVersion = "fleet_telemetry/v1.0.0"
)

type BatchStore struct {
	data                map[uint64]cloudevent.CloudEvent[teslaData]
	disClient           *DISClient
	swalletClient       pb_swallet.SyntheticWalletClient
	vehicleContract     common.Address
	synthDeviceContract common.Address
	teslaConnectionAddr string
	chainID             int
	logger              *zerolog.Logger
	mu                  sync.RWMutex
}

func NewBatcher(
	disClient *DISClient,
	swalletClient pb_swallet.SyntheticWalletClient,
	vehicleContract common.Address,
	synthDeviceContract common.Address,
	teslaConnectionAddr string,
	chainID int,
	logger *zerolog.Logger,
) *BatchStore {
	return &BatchStore{
		data:                map[uint64]cloudevent.CloudEvent[teslaData]{},
		disClient:           disClient,
		swalletClient:       swalletClient,
		vehicleContract:     vehicleContract,
		synthDeviceContract: synthDeviceContract,
		teslaConnectionAddr: teslaConnectionAddr,
		chainID:             chainID,
		logger:              logger,
	}
}

func (b *BatchStore) Reset() {
	b.mu.RLock()
	defer b.mu.RUnlock()

	b.data = map[uint64]cloudevent.CloudEvent[teslaData]{}
}

func (b *BatchStore) Add(vehTknID uint64, payload VehicleData) {
	b.mu.Lock()
	defer b.mu.Unlock()

	vals, ok := b.data[vehTknID]
	if !ok {
		vDID := cloudevent.NFTDID{
			ChainID:         uint64(b.chainID),
			ContractAddress: b.vehicleContract,
			TokenID:         uint32(payload.vehicleTknID),
		}

		sdDID := cloudevent.NFTDID{
			ChainID:         uint64(b.chainID),
			ContractAddress: b.synthDeviceContract,
			TokenID:         uint32(payload.synDevTknID),
		}

		vals = cloudevent.CloudEvent[teslaData]{
			CloudEventHeader: cloudevent.CloudEventHeader{
				ID:          ksuid.New().String(),
				Source:      b.teslaConnectionAddr,
				Producer:    sdDID.String(),
				Subject:     vDID.String(),
				Time:        time.Now(),
				Type:        cloudevent.TypeStatus,
				DataVersion: FleetTelemetryDataVersion,
			},
		}

		vals.Data.walletChildNum = payload.walletChildNum
	}

	vals.Data.Payloads = append(vals.Data.Payloads, payload.data)
	b.data[vehTknID] = vals
}

func (b *BatchStore) SendData(ctx context.Context) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var wg sync.WaitGroup
	for vehTkn, cloudEventPayload := range b.data {
		b.logger.Debug().Msgf("sending %d payloads from token id %d", len(cloudEventPayload.Data.Payloads), vehTkn)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := b.signAndSendStatus(ctx, cloudEventPayload); err != nil {
				b.logger.Err(err).Msgf("failed signing and sending status: %s", cloudEventPayload.Subject)
			}
		}()
	}

	wg.Wait()
}

func (b *BatchStore) signAndSendStatus(ctx context.Context, data cloudevent.CloudEvent[teslaData]) error {
	b.logger.Info().Msg("sending status to dis")

	bts, err := b.signPayload(ctx, data)
	if err != nil {
		return err
	}

	if err := b.disClient.Send(ctx, bts); err != nil {
		return err
	}

	return nil
}

func (b *BatchStore) signPayload(ctx context.Context, data cloudevent.CloudEvent[teslaData]) ([]byte, error) {
	dataBytes, err := json.Marshal(data.Data)
	if err != nil {
		return nil, err
	}

	keccak256Hash := crypto.Keccak256(dataBytes)
	signedResp, err := b.swalletClient.SignHash(ctx, &pb_swallet.SignHashRequest{
		ChildNumber: uint32(data.Data.walletChildNum),
		Hash:        keccak256Hash,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to sign the batched status update for syntheticDevice: %d: %w", data.Data.walletChildNum, err)
	}

	header := data.CloudEventHeader
	header.Extras = map[string]any{
		"signature": hexutil.Encode(signedResp.Signature),
	}

	event := cloudevent.CloudEvent[json.RawMessage]{
		CloudEventHeader: header,
		Data:             dataBytes,
	}

	return json.Marshal(event)
}
