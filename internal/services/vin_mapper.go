package services

import (
	"context"
	"errors"
	"fmt"
	"sync"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/rs/zerolog"
)

type VinMap struct {
	data          map[string][]VehicleInfos
	devicesClient pb_devices.UserDeviceServiceClient
	logger        *zerolog.Logger
	mu            sync.RWMutex
}

func NewVinMap(devicesClient pb_devices.UserDeviceServiceClient, logger *zerolog.Logger) *VinMap {
	return &VinMap{
		devicesClient: devicesClient,
		logger:        logger,
		data:          map[string][]VehicleInfos{},
	}
}

func (v *VinMap) AddOrFetch(ctx context.Context, vin string) ([]VehicleInfos, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	vehInfos, ok := v.data[vin]
	if !ok {
		// vin <-> tknID relationship might change if someone burns/ remints, etc.
		userDevice, err := v.devicesClient.GetUserDeviceByVIN(
			ctx, &pb_devices.GetUserDeviceByVINRequest{
				Vin: vin,
			},
		)
		if err != nil {
			v.logger.Err(err).Str("vin", vin).Msg("failed to fetch user device by vin")
			return nil, err
		}

		if userDevice.TokenId == nil {
			err := fmt.Errorf("vehicle not minted")
			v.logger.Err(err).Str("vin", vin).Msg("failed to fetch vehicle token by vin")
			return nil, err
		}

		if userDevice.SyntheticDevice == nil {
			err := errors.New("synthetic device not minted")
			v.logger.Err(err).Str("vin", vin).Uint64("token_id", *userDevice.TokenId).Msg("failed to fetch vehicle infos")
			return nil, err
		}

		vehInfos = append(vehInfos, VehicleInfos{
			vehicleTknID:   *userDevice.TokenId,
			walletChildNum: userDevice.SyntheticDevice.WalletChildNumberId,
			synDevTknID:    userDevice.SyntheticDevice.TokenId,
		})
		v.data[vin] = vehInfos
	}

	return vehInfos, nil
}
