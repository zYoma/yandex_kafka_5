package main

import (
	"context"
	"errors"
	"os/signal"
	"syscall"

	"github.com/zYoma/yandex_kafka/internal/application"
	"github.com/zYoma/yandex_kafka/internal/application/config"
	"github.com/zYoma/yandex_kafka/internal/infra/clients/kafka"
	"github.com/zYoma/yandex_kafka/internal/logger"
)

func main() {
	config, err := config.GetConfig()
	if err != nil {
		panic(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	producerClient, err := kafka.NewKafkaProducer(config)
	if err != nil {
		panic(err)
	}
	defer producerClient.Stop()

	producer := application.NewProducer(config, producerClient)

	if err := producer.Run(ctx); err != nil {
		if errors.Is(err, application.ErrAppStopped) {
			logger.Get().Info("producer stopped")
			return
		}
		panic(err)
	}
}
