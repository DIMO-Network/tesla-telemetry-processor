package config

import "github.com/ethereum/go-ethereum/common"

type Settings struct {
	MonPort      string `yaml:"MON_PORT"`
	LogLevel     string `yaml:"LOG_LEVEL"`
	KafkaBrokers string `yaml:"KAFKA_BROKERS"`

	TeslaTelemetryGroup string `yaml:"TESLA_TELEMETRY_GROUP"`
	TeslaTelemetryTopic string `yaml:"TESLA_TELEMETRY_TOPIC"`

	TeslaOracleGRPCAddr      string `yaml:"TESLA_ORACLE_GRPC_ADDR"`
	SyntheticDevicesGRPCAddr string `yaml:"SYNTHETIC_DEVICES_GRPC_ADDR"`

	TeslaConnectionAddr   string `yaml:"TESLA_CONNECTION_ADDR"`
	TeslaDISClientTLSCert string `yaml:"TESLA_DIS_CLIENT_TLS_CERT"`
	TeslaDISClientTLSKey  string `yaml:"TESLA_DIS_CLIENT_TLS_KEY"`
	DISCACert             string `yaml:"DIS_CA_CERT"`

	BatcherDurationSeconds int `yaml:"BATCHER_DURATION_SECONDS"`
	RetryBackoffSeconds    int `yaml:"RETRY_BACKOFF_SECONDS"`
	DISRetryLimit          int `yaml:"DIS_RETRY_LIMIT"`

	DISHost           string         `yaml:"DIS_HOST"`
	ChainID           int            `yaml:"CHAIN_ID"`
	VehicleContract   common.Address `yaml:"VEHICLE_CONTRACT"`
	SyntheticContract common.Address `yaml:"SYNTHETIC_CONTRACT"`

	MappingRefreshInterval string `yaml:"MAPPING_REFRESH_INTERVAL"`
	SDWalletsSeed          string `yaml:"SD_WALLETS_SEED"`
}
