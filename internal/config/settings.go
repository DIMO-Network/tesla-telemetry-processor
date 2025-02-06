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
}
