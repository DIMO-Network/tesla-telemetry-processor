package services

import (
	"context"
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

		// todo(ae): update to call tesla oracle
		userDevice, err := v.devicesClient.GetUserDeviceByVIN(
			ctx, &pb_devices.GetUserDeviceByVINRequest{
				Vin: vin,
			},
		)
		if err != nil {
			return nil, err
		}

		if !userDevice.VinConfirmed {
			return nil, fmt.Errorf("unconfirmed vin: %s", vin)
		}

		if userDevice.TokenId == nil {
			return nil, fmt.Errorf("vehicle not minted for vin: %s", vin)
		}

		if userDevice.SyntheticDevice == nil {
			return nil, fmt.Errorf("synthetic device not minted for vin: %s", vin)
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
