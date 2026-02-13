package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/zYoma/yandex_kafka/internal/application"
	"github.com/zYoma/yandex_kafka/internal/application/config"
	"github.com/zYoma/yandex_kafka/internal/logger"
)

// KafkaProducer структура клиента
type KafkaProducer struct {
	Producer     *kafka.Producer
	DeliveryChan chan kafka.Event
	Topic        string
}

// NewKafkaProducer создает новый экземпляр KafkaProducer
func NewKafkaProducer(cfg *config.Config) (*KafkaProducer, error) {
	producer, err := kafka.NewProducer(cfg.GetProducerConfig())
	if err != nil {
		return nil, fmt.Errorf("ошибка при создании продюсера: %w", err)
	}
	deliveryChan := make(chan kafka.Event)
	return &KafkaProducer{Producer: producer, DeliveryChan: deliveryChan, Topic: cfg.Topic}, nil
}

// Stop останавливает продюсер.
func (p *KafkaProducer) Stop() {
	p.Producer.Close()
	close(p.DeliveryChan)
}

// SendMessages отправляет пачку сообщений.
func (p *KafkaProducer) SendMessages(ctx context.Context, messages []interface{}) error {
	var kafkaMessages []*kafka.Message
	for _, msg := range messages {
		payload, err := json.Marshal(msg)
		if err != nil {
			return fmt.Errorf("ошибка при сериализации сообщения: %w", err)
		}

		kafkaMessage := &kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &p.Topic, Partition: kafka.PartitionAny},
			Value:          payload,
		}
		kafkaMessages = append(kafkaMessages, kafkaMessage)
	}

	for _, kafkaMsg := range kafkaMessages {
		for {
			err := p.Producer.Produce(kafkaMsg, p.DeliveryChan)
			if err != nil {
				if kafkaErr, ok := err.(kafka.Error); ok {
					if kafkaErr.Code() == kafka.ErrQueueFull {
						time.Sleep(time.Second)
						continue
					}
				}
				return fmt.Errorf("ошибка при отправке сообщения: %w", err)
			}
			break
		}
	}

	flushTimeout := time.After(30 * time.Second)
	sentCount := len(kafkaMessages)
	deliveredCount := 0

	for deliveredCount < sentCount {
		select {
		case <-flushTimeout:
			return fmt.Errorf("таймаут ожидания отправки сообщений")
		case <-ctx.Done():
			return application.ErrAppStopped
		case ev := <-p.DeliveryChan:
			switch e := ev.(type) {
			case *kafka.Message:
				if e.TopicPartition.Error != nil {
					logger.Get().Sugar().Errorf("Delivery failed: %v", e.TopicPartition.Error)
				} else {
					deliveredCount++
					logger.Get().Sugar().Infof("Сообщение доставлено в топик %s [%d] at offset %v",
						*e.TopicPartition.Topic, e.TopicPartition.Partition, e.TopicPartition.Offset)
				}
			case kafka.Error:
				if e.IsFatal() {
					return fmt.Errorf("FATAL ERROR: %v", e)
				}
				logger.Get().Sugar().Errorf("Ошибка доставки: %v", e)
			default:
				logger.Get().Sugar().Warnf("Непредвиденное событие доставки: %v", e)
			}
		}
	}

	logger.Get().Info("Все сообщения отправлены!")
	return nil
}
