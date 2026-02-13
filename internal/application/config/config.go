package config

import (
	"errors"

	env "github.com/caarlos0/env/v11"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Config struct {
	BootstrapServers      string `env:"BOOTSTRAP_SERVER" envDefault:"localhost:9094,localhost:9095,localhost:9096"`
	Topic                 string `env:"TOPIC" envDefault:"test_topic"`
	Acks                  string `env:"ACKS" envDefault:"all"`
	CompressionType       string `env:"COMPRASSION_TYPE" envDefault:"zstd"`
	GroupId               string `env:"GROUP_ID" envDefault:"test-group"`
	AutoOffsetReset       string `env:"AUTO_OFFSET_RESET" envDefault:"earliest"`
	EnableAutoCommit      bool   `env:"ENABLE_AUTO_COMMIT" envDefault:"false"`
	LingerMS              int    `env:"LINGER_MS" envDefault:"5"`
	BatchNumMessage       int    `env:"BATCH_NUM_MESSAGE" envDefault:"10000"`
	DeliveryTimeoutMS     int    `env:"DELIVERY_TIMEOUT_MS" envDefault:"120000"`
	FetchWaitMaxMS        int    `env:"FETCH_WAIT_MAX_MS" envDefault:"100"`
	FetchMinByres         int    `env:"FETCH_MIN_BYRES" envDefault:"1"`
	Retries               int    `env:"RETRIES" envDefault:"100"`
	MaxPollIntervalMS     int    `env:"MAX_POLL_INTERVAL_MS" envDefault:"300000"`
	SingleMessageConsumer bool   `env:"ENABLE_SINGLE_MESSAGE_CONSUMER" envDefault:"true"`
	SSLCaLocation         string `env:"SSL_CA_LOCATION" envDefault:"./ca/ca.crt"`
	SASLUsername          string `env:"SASL_USERNAME" envDefault:"client"`
	SASLPassword          string `env:"SASL_PASSWORD" envDefault:"client-secret"`
}

func GetConfig() (*Config, error) {
	cfg := &Config{}
	if err := env.Parse(cfg); err != nil {
		return nil, errors.New("Config: failed to parse config")
	}
	return cfg, nil
}

func (c *Config) GetProducerConfig() *kafka.ConfigMap {
	return &kafka.ConfigMap{
		"bootstrap.servers":                     c.BootstrapServers,
		"compression.type":                      c.CompressionType,
		"acks":                                  c.Acks,
		"linger.ms":                             c.LingerMS,
		"batch.num.messages":                    c.BatchNumMessage,
		"delivery.timeout.ms":                   c.DeliveryTimeoutMS,
		"retries":                               c.Retries,
		"security.protocol":                     "SASL_SSL",
		"sasl.mechanism":                        "PLAIN",
		"sasl.username":                         c.SASLUsername,
		"sasl.password":                         c.SASLPassword,
		"ssl.ca.location":                       c.SSLCaLocation,
		"ssl.endpoint.identification.algorithm": "none",
	}
}

func (c *Config) GetConsumerConfig() *kafka.ConfigMap {
	enableAutoCommit := false
	if c.SingleMessageConsumer {
		enableAutoCommit = true
	}

	return &kafka.ConfigMap{
		"bootstrap.servers":                     c.BootstrapServers,
		"group.id":                              c.GroupId,
		"auto.offset.reset":                     c.AutoOffsetReset,
		"enable.auto.commit":                    enableAutoCommit,
		"fetch.wait.max.ms":                     c.FetchWaitMaxMS,
		"fetch.min.bytes":                       c.FetchMinByres,
		"max.poll.interval.ms":                  c.MaxPollIntervalMS,
		"security.protocol":                     "SASL_SSL",
		"sasl.mechanism":                        "PLAIN",
		"sasl.username":                         c.SASLUsername,
		"sasl.password":                         c.SASLPassword,
		"ssl.ca.location":                       c.SSLCaLocation,
		"ssl.endpoint.identification.algorithm": "none",
	}
}
