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

type VehMetaData struct {
	vehicleTknID   uint64
	walletChildNum uint64
	synDevTknID    uint64
	data           []byte
	markMessage    func()
}

type Batcher struct {
	data                   map[uint64]cloudevent.CloudEvent[ceData]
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
		data:                   map[uint64]cloudevent.CloudEvent[ceData]{},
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

func (b *Batcher) generateCEData(ctx context.Context, vehTknID uint64, payload VehMetaData) cloudevent.CloudEvent[ceData] {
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

	return cloudevent.CloudEvent[ceData]{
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

}

func (b *Batcher) Add(ctx context.Context, vehTknID uint64, payload VehMetaData) {
	b.mu.Lock()
	defer b.mu.Unlock()

	vals, ok := b.data[vehTknID]
	if !ok {
		vals = b.generateCEData(ctx, vehTknID, payload)
		vals.Data.walletChildNum = payload.walletChildNum
		vals.Data.batchTimer = time.AfterFunc(time.Duration(b.batcherDurationSeconds)*time.Second, func() {
			b.SendVehicleData(ctx, vehTknID)
		})
	}

	vals.Data.Payloads = append(vals.Data.Payloads, payload.data)
	vals.Data.MarkMessages = append(vals.Data.MarkMessages, payload.markMessage)
	b.data[vehTknID] = vals
}

func (b *Batcher) SendVehicleData(ctx context.Context, vehTknID uint64) {
	b.mu.Lock()

	batchedData, ok := b.data[vehTknID]
	if !ok {
		b.logger.Info().Msgf("no data to send for vehicle %d", vehTknID)
		b.mu.Unlock() // unlocking here so we don't leave this in a locked state!
		return
	}

	delete(b.data, vehTknID)
	b.mu.Unlock() // unlocking here so we can keep batching new statuses while signing/ sending

	b.logger.Debug().Msgf("sending %d payloads from token id %d", len(batchedData.Data.Payloads), vehTknID)
	err := b.signAndSendStatus(ctx, batchedData)
	if err != nil {
		b.logger.Err(err).Msgf("failed signing and sending status: %s", batchedData.Subject)
		return // messages are not marked; will be redelivered
	}

	for _, markMsg := range batchedData.Data.MarkMessages {
		markMsg()
	}
}

func (b *Batcher) signAndSendStatus(ctx context.Context, data cloudevent.CloudEvent[ceData]) error {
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

func (b *Batcher) signPayload(ctx context.Context, data cloudevent.CloudEvent[ceData]) ([]byte, error) {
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

func (b *Batcher) StopAllTimers() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, batcher := range b.data {
		batcher.Data.batchTimer.Stop()
	}
}
