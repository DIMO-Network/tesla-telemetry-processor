package config

type Settings struct {
	Environment  string `yaml:"ENVIRONMENT"`
	MonPort      string `yaml:"MON_PORT"`
	LogLevel     string `yaml:"LOG_LEVEL"`
	KafkaBrokers string `yaml:"KAFKA_BROKERS"`

	TeslaTelemetryGroup string `yaml:"TESLA_TELEMETRY_TOPIC"`
	TeslaTelemetryTopic string `yaml:"TESLA_TELEMETRY_TOPIC"`
}
