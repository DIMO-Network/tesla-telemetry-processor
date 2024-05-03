package config

type Settings struct {
	Environment  string `yaml:"ENVIRONMENT"`
	MonPort      string `yaml:"MON_PORT"`
	LogLevel     string `yaml:"LOG_LEVEL"`
	KafkaBrokers string `yaml:"KAFKA_BROKERS"`

	TeslaIntegrationID  string `yaml:"TESLA_INTEGRATION_ID"`
	TeslaTelemetryGroup string `yaml:"TESLA_TELEMETRY_GROUP"`
	TeslaTelemetryTopic string `yaml:"TESLA_TELEMETRY_TOPIC"`
}
