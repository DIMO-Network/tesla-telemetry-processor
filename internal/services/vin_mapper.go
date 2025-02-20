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
	data          map[string]*VehMetaData
	devicesClient pb_devices.UserDeviceServiceClient
	logger        *zerolog.Logger
	mu            sync.RWMutex
}

func NewVinMap(devicesClient pb_devices.UserDeviceServiceClient, logger *zerolog.Logger) *VinMap {
	return &VinMap{
		devicesClient: devicesClient,
		logger:        logger,
		data:          map[string]*VehMetaData{},
	}
}

func (v *VinMap) AddOrFetch(ctx context.Context, vin string) (*VehMetaData, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	veh, ok := v.data[vin]
	if !ok {
		v.logger.Debug().Msgf("vin %s not in mapping, fetching from user devices", vin)

		// todo(ae): revisit this logic
		// vin <-> tknID relationship might change if someone burns/ remints, etc.
		userDevice, err := v.devicesClient.GetUserDeviceByVIN(
			ctx, &pb_devices.GetUserDeviceByVINRequest{
				Vin: vin,
			},
		)
		if err != nil {
			return nil, err
		}

		if userDevice.TokenId == nil {
			err := fmt.Errorf("vehicle not minted")
			return nil, err
		}

		if userDevice.SyntheticDevice == nil {
			err := errors.New("synthetic device not minted")
			return nil, err
		}

		veh = &VehMetaData{
			vehicleTknID:   *userDevice.TokenId,
			walletChildNum: userDevice.SyntheticDevice.WalletChildNumberId,
			synDevTknID:    userDevice.SyntheticDevice.TokenId,
		}
		v.data[vin] = veh
	}

	return veh, nil
}
