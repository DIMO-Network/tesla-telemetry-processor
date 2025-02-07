package config

type Settings struct {
	Environment  string `yaml:"ENVIRONMENT"`
	MonPort      string `yaml:"MON_PORT"`
	LogLevel     string `yaml:"LOG_LEVEL"`
	KafkaBrokers string `yaml:"KAFKA_BROKERS"`

	EventGroup string `yaml:"EVENT_GROUP"`
	EventTopic string `yaml:"EVENT_TOPIC"`

	TeslaMappingGroup string `yaml:"TESLA_MAPPING_GROUP"`
	TeslaMappingTopic string `yaml:"TESLA_MAPPING_TOPIC"`

	TeslaIntegrationID  string `yaml:"TESLA_INTEGRATION_ID"`
	TeslaTelemetryGroup string `yaml:"TESLA_TELEMETRY_GROUP"`
	TeslaTelemetryTopic string `yaml:"TESLA_TELEMETRY_TOPIC"`

	DeviceStatusTopic string `yaml:"DEVICE_STATUS_TOPIC"`

	UserDevicesGRPCAddr string `yaml:"USER_DEVICES_GRPC_ADDR"`

	TeslaConnectionAddr   string `yaml:"TESLA_CONNECTION_ADDR"`
	TeslaDISClientTLSCert string `yaml:"TESLA_DIS_CLIENT_TLS_CERT"`
	TeslaDISClientTLSKey  string `yaml:"TESLA_DIS_CLIENT_TLS_KEY"`
	DISCACert             string `yaml:"DIS_CA_CERT"`

	BatcherTimer int `yaml:"BATCHER_TIMER"`

	DISHost         string `yaml:"DIS_HOST"`
	ChainID         int    `yaml:"CHAIN_ID"`
	VehicleContract string `yaml:"VEHICLE_CONTRACT"`
}
