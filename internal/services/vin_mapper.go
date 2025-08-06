package services

import (
	"context"
	"fmt"
	"sync"
	"time"

	pb_oracle "github.com/DIMO-Network/tesla-oracle/pkg/grpc"
	"github.com/rs/zerolog"
)

type VinMap struct {
	data            map[string]*VehMetaData
	teslaOracle     pb_oracle.TeslaOracleClient
	logger          *zerolog.Logger
	mu              sync.RWMutex
	refreshInterval time.Duration
}

func NewVinMap(teslaOracle pb_oracle.TeslaOracleClient, mappingExpiration time.Duration, logger *zerolog.Logger) *VinMap {
	return &VinMap{
		teslaOracle:     teslaOracle,
		logger:          logger,
		refreshInterval: mappingExpiration,
		data:            map[string]*VehMetaData{},
	}
}

func (v *VinMap) AddOrFetch(ctx context.Context, vin string) (*VehMetaData, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	veh, ok := v.data[vin]
	if !ok || v.refreshInterval != 0 && time.Since(veh.lastRefresh) > v.refreshInterval {
		v.logger.Debug().Msgf("vin %s not in mapping, fetching from tesla oracle", vin)

		resp, err := v.teslaOracle.GetSyntheticDevicesByVIN(
			ctx, &pb_oracle.GetSyntheticDevicesByVINRequest{
				Vin: vin,
			},
		)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch vin from tesla oracle: %w", err)
		}

		md := VehMetaData{
			lastRefresh: time.Now(),
		}
		for _, sd := range resp.SyntheticDevices {
			md.synthDevices = append(md.synthDevices, sdInfos{
				vehicleTokenID: sd.VehicleTokenId,
				walletChildNum: sd.WalletChildNum,
				tokenID:        sd.TokenId,
			})
		}

		v.data[vin] = &md
		return &md, nil
	}

	return veh, nil
}
