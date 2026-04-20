package broker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"orders/internal/domain"
	"orders/internal/service"

	"github.com/IBM/sarama"
)

type KafkaBroker struct {
	producer sarama.SyncProducer
	consumer sarama.Consumer
	svc      service.OrderService
}

func NewKafkaBroker(broker []string, svc service.OrderService) (*KafkaBroker, error) {

	cfg := sarama.NewConfig()

	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll

	producer, err := sarama.NewSyncProducer(broker, cfg)
	if err != nil {
		return nil, err
	}

	consumer, err := sarama.NewConsumer(broker, cfg)
	if err != nil {
		producer.Close()
		return nil, err
	}

	return &KafkaBroker{
		producer: producer,
		consumer: consumer,
		svc:      svc,
	}, nil

}

// Сериализация запроса и отправление в указанный топик
func (k *KafkaBroker) PublishOrder(topic string, order domain.Order) error {

	payload, err := json.Marshal(order)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.ByteEncoder(payload),
	}

	partition, offset, err := k.producer.SendMessage(msg)
	if err != nil {
		return err
	}

	log.Printf("(kafka) Новое сообщение: topic=%s, partition=%d, offset=%d", topic, partition, offset)
	return nil
}

// Запуск горутины, которая читает 	сообщения из топика и передает их в Service.ProccesOrder
func (k *KafkaBroker) StartConsumer(topic string) error {

	pc, err := k.consumer.ConsumePartition(topic, 0, sarama.OffsetNewest)
	if err != nil {
		return err
	}

	go func() {
		log.Printf("(kafka) consumer запущен: topic=%s", topic)

		for msg := range pc.Messages() {
			log.Printf("(kafka) получено сообщение: offset=%d size=%d bytes", msg.Offset, len(msg.Value))

			var order domain.Order

			if err := json.Unmarshal(msg.Value, &order); err != nil {
				log.Printf("(kafka) offset=%d: %v", msg.Offset, err)
				continue
			}

			if err := k.svc.ProcessOrder(context.Background(), order); err != nil {
				if errors.Is(err, service.ErrInvalidOrder) {
					log.Printf("(kafka) невалидный запрос (offset=%d): %v", msg.Offset, err)
				} else {
					log.Printf("(kafka) offset=%d: %v", msg.Offset, err)
				}
				continue
			}
		}
	}()

	return nil
}

func (k *KafkaBroker) Close() error {

	errP := k.producer.Close()
	errC := k.consumer.Close()

	if errP != nil && errC != nil {
		log.Printf("(kafka) producer err: %v; consumer err: %v", errP, errC)
	}

	if errP != nil {
		return errP
	}
	return errC

}
