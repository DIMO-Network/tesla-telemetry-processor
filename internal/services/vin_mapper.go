package services

import (
	"context"
	"errors"
	"fmt"

	pb_devices "github.com/DIMO-Network/devices-api/pkg/grpc"
	"github.com/rs/zerolog"
)

type vinMap struct {
	data          map[string][]vehicleInfos
	devicesClient pb_devices.UserDeviceServiceClient
	logger        *zerolog.Logger
}

func NewVinMap(devicesClient pb_devices.UserDeviceServiceClient, logger *zerolog.Logger) *vinMap {
	return &vinMap{
		devicesClient: devicesClient,
		logger:        logger,
		data:          map[string][]vehicleInfos{},
	}
}

func (v *vinMap) AddOrFetch(ctx context.Context, vin string) ([]vehicleInfos, error) {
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

		vehInfos = append(vehInfos, vehicleInfos{
			vehicleTknID:   *userDevice.TokenId,
			walletChildNum: userDevice.SyntheticDevice.WalletChildNumberId,
			synDevTknID:    userDevice.SyntheticDevice.TokenId,
		})
		v.data[vin] = vehInfos
	}

	return vehInfos, nil
}
