package services

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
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
	offset         int64
	partition      int32
}

type Batcher struct {
	batchByTokenID      map[uint64]batch
	disClient           *DISClient
	swalletClient       pb_swallet.SyntheticWalletClient
	vehicleContract     common.Address
	synthDeviceContract common.Address
	teslaConnectionAddr string
	chainID             int
	logger              *zerolog.Logger
	mu                  sync.RWMutex
}

type batch struct {
	cloudEvent     cloudevent.CloudEvent[ceData]
	batchTimer     *time.Timer
	walletChildNum uint64
	offset         []int64
	partition      int32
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
	logger *zerolog.Logger,
) *Batcher {
	return &Batcher{
		batchByTokenID:      map[uint64]batch{},
		disClient:           disClient,
		swalletClient:       swalletClient,
		vehicleContract:     vehicleContract,
		synthDeviceContract: synthDeviceContract,
		teslaConnectionAddr: teslaConnectionAddr,
		chainID:             chainID,
		logger:              logger,
	}
}

func (b *Batcher) Reset() {
	b.mu.RLock()
	defer b.mu.RUnlock()

	b.batchByTokenID = map[uint64]batch{}
}

func (b *Batcher) Add(ctx context.Context, vehTknID uint64, payload VehMetaData) {
	b.mu.Lock()
	defer b.mu.Unlock()

	event, ok := b.batchByTokenID[vehTknID]
	if !ok {
		event = b.generateCloudEvent(payload)
		event.walletChildNum = payload.walletChildNum
	}

	event.cloudEvent.Data.Payloads = append(event.cloudEvent.Data.Payloads, payload.data)
	event.offset = append(event.offset, payload.offset)
	event.partition = payload.partition
	b.batchByTokenID[vehTknID] = event
}

func (b *Batcher) SendData(ctx context.Context) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.batchByTokenID) == 0 {
		b.logger.Debug().Msg("no data to send")
		return -1, nil
	}

	lowestOffset := math.MaxInt64
	for vehTknID, batchedCloudEvent := range b.batchByTokenID {
		err := b.signAndSendStatus(ctx, batchedCloudEvent)
		if err != nil {
			b.logger.Err(err).Msgf("failed signing and sending status: %s", batchedCloudEvent.cloudEvent.Subject)
			return lowestOffset, err // messages are not marked; will be redelivered
		}

		min := int(slices.Min(batchedCloudEvent.offset))
		if min < int(lowestOffset) {
			lowestOffset = min
		}

		delete(b.batchByTokenID, vehTknID)
	}

	return lowestOffset, nil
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
