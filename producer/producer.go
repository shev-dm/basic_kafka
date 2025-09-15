package producer

import (
	"basic_kafka/model"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func StartProducer(ctx context.Context) {
	topic := "my-topic"
	bootstrap := "kafka1:9092,kafka2:9092,kafka3:9092"

	// acks=all, retries>0.
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":   bootstrap,
		"acks":                "all",
		"retries":             3,
		"delivery.timeout.ms": 120000,
		"linger.ms":           5,
		"batch.size":          65536,
		"enable.idempotence":  false,
	})
	if err != nil {
		log.Fatalf("Невозможно создать продюсера: %v", err)
	}
	log.Printf("Продюсер создан %v", p)

	deliveryChan := make(chan kafka.Event, 1000)
	defer close(deliveryChan)

	// канал отчётов о доставке
	go func() {
		for e := range deliveryChan {
			m := e.(*kafka.Message)
			if m.TopicPartition.Error != nil {
				log.Printf("Ошибка доставки: %v", m.TopicPartition.Error)
			} else {
				log.Printf("Отправлено в %s[%d] офсет %v", *m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
			}
		}
	}()

	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()

run:
	for {
		select {
		case <-ctx.Done():
			log.Printf("Остановка продюсера\n")
			break run
		case <-tick.C:
			value := &model.Order{
				OrderID: fmt.Sprintf("%d", rand.Int()),
				UserID:  fmt.Sprintf("%d", rand.Int()),
				Items: []model.Item{
					{ProductID: "555", Quantity: rand.Intn(10), Price: rand.Float64()},
					{ProductID: "666", Quantity: rand.Intn(10), Price: rand.Float64()},
				},
				TotalPrice: rand.Float64(),
			}
			payload, err := json.Marshal(value)
			if err != nil {
				log.Printf("Ошибка сериализации: %v", err)
				continue
			}
			fmt.Printf("PRODUCE -> %s\n", string(payload))
			err = p.Produce(&kafka.Message{
				TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
				Value:          payload,
				Headers:        []kafka.Header{{Key: "content-type", Value: []byte("application/json")}},
			}, deliveryChan)
			if err != nil {
				log.Printf("Ошибка Produce: %v", err)
			}
		}
	}

	p.Flush(15000)
	p.Close()
}
