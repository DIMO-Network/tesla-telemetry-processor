package services

import (
	"context"
	"encoding/json"
	"errors"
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

type VehMetaData struct {
	vehicleTknID   uint64
	walletChildNum uint64
	synDevTknID    uint64
	data           []byte
	updateOffset   func()
}

type Batcher struct {
	data                   map[uint64]batch
	disClient              *DISClient
	swalletClient          pb_swallet.SyntheticWalletClient
	vehicleContract        common.Address
	synthDeviceContract    common.Address
	teslaConnectionAddr    string
	chainID                int
	batcherDurationSeconds int
	logger                 *zerolog.Logger
	mu                     sync.RWMutex
}

type batch struct {
	cloudEvent     cloudevent.CloudEvent[ceData]
	batchTimer     *time.Timer
	walletChildNum uint64
	UpdateOffset   func()
}

type ceData struct {
	Payloads [][]byte `json:"payloads"`
}

func NewBatcher(
	disClient *DISClient,
	swalletClient pb_swallet.SyntheticWalletClient,
	vehicleContract common.Address,
	synthDeviceContract common.Address,
	teslaConnectionAddr string,
	chainID int,
	batcherDurationSeconds int,
	logger *zerolog.Logger,
) *Batcher {
	return &Batcher{
		data:                   map[uint64]batch{},
		disClient:              disClient,
		swalletClient:          swalletClient,
		vehicleContract:        vehicleContract,
		synthDeviceContract:    synthDeviceContract,
		teslaConnectionAddr:    teslaConnectionAddr,
		chainID:                chainID,
		batcherDurationSeconds: batcherDurationSeconds,
		logger:                 logger,
	}
}

func (b *Batcher) generateCloudEvent(payload VehMetaData) batch {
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

	return batch{
		cloudEvent: cloudevent.CloudEvent[ceData]{
			CloudEventHeader: cloudevent.CloudEventHeader{
				ID:          ksuid.New().String(),
				Source:      b.teslaConnectionAddr,
				Producer:    sdDID.String(),
				Subject:     vDID.String(),
				Time:        time.Now(),
				Type:        cloudevent.TypeStatus,
				DataVersion: FleetTelemetryDataVersion,
			},
		},
	}

}

func (b *Batcher) Add(ctx context.Context, vehTknID uint64, payload VehMetaData) {
	b.mu.Lock()
	defer b.mu.Unlock()

	event, ok := b.data[vehTknID]
	if !ok {
		event = b.generateCloudEvent(payload)
		event.walletChildNum = payload.walletChildNum
		event.batchTimer = time.AfterFunc(time.Duration(b.batcherDurationSeconds)*time.Second, func() {
			b.SendVehicleData(ctx, vehTknID)
		})
	}

	event.cloudEvent.Data.Payloads = append(event.cloudEvent.Data.Payloads, payload.data)
	event.UpdateOffset = payload.updateOffset
	b.data[vehTknID] = event
}

func (b *Batcher) SendVehicleData(ctx context.Context, vehTknID uint64) {
	b.mu.Lock()

	batchedCloudEvent, ok := b.data[vehTknID]
	if !ok {
		b.logger.Err(errors.New("no stored payloads")).Uint64("vehicleTokenID", vehTknID).Msg("failed to send vehicle data")
		b.mu.Unlock() // unlocking here so we don't leave this in a locked state!
		return
	}

	delete(b.data, vehTknID)
	b.mu.Unlock() // unlocking here so we can keep batching new statuses while signing/ sending

	b.logger.Debug().Msgf("sending %d payloads from token id %d", len(batchedCloudEvent.cloudEvent.Data.Payloads), vehTknID)
	err := b.signAndSendStatus(ctx, batchedCloudEvent)
	if err != nil {
		b.logger.Err(err).Msgf("failed signing and sending status: %s", batchedCloudEvent.cloudEvent.Subject)
		return // messages are not marked; will be redelivered
	}

	batchedCloudEvent.UpdateOffset()
}

func (b *Batcher) signAndSendStatus(ctx context.Context, batch batch) error {
	b.logger.Info().Msg("sending status to dis")

	bts, err := b.signPayload(ctx, batch)
	if err != nil {
		return err
	}

	if err := b.disClient.Send(ctx, bts); err != nil {
		return err
	}

	return nil
}

func (b *Batcher) signPayload(ctx context.Context, batch batch) ([]byte, error) {
	dataBytes, err := json.Marshal(batch.cloudEvent.Data)
	if err != nil {
		return nil, err
	}

	keccak256Hash := crypto.Keccak256(dataBytes)
	signedResp, err := b.swalletClient.SignHash(ctx, &pb_swallet.SignHashRequest{
		ChildNumber: uint32(batch.walletChildNum),
		Hash:        keccak256Hash,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to sign the batched status update for syntheticDevice: %d: %w", batch.walletChildNum, err)
	}

	header := batch.cloudEvent.CloudEventHeader
	header.Extras = map[string]any{
		"signature": hexutil.Encode(signedResp.Signature),
	}

	event := cloudevent.CloudEvent[json.RawMessage]{
		CloudEventHeader: header,
		Data:             dataBytes,
	}

	return json.Marshal(event)
}

func (b *Batcher) StopAllTimers() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, batcher := range b.data {
		batcher.batchTimer.Stop()
	}
}
