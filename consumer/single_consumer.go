package consumer

import (
	"basic_kafka/model"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func StartSingleConsumer(ctx context.Context) {
	topic := "my-topic"
	bootstrap := "kafka1:9092,kafka2:9092,kafka3:9092"
	group := "single-consumer-group"

	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  bootstrap,
		"group.id":           group,
		"session.timeout.ms": 6000,
		"enable.auto.commit": true,
		"auto.offset.reset":  "earliest",
	})
	if err != nil {
		log.Fatalf("Невозможно создать консьюмера: %v", err)
	}
	fmt.Printf("Консьюмер создан %v\n", c)

	if err := c.SubscribeTopics([]string{topic}, nil); err != nil {
		log.Fatalf("Невозможно подписаться: %v", err)
	}

	run := true
	for run {
		select {
		case <-ctx.Done():
			fmt.Printf("Оставновка консюмера\n")
			run = false
		default:
			ev := c.Poll(200)
			if ev == nil {
				continue
			}
			switch e := ev.(type) {
			case *kafka.Message:
				var order model.Order
				if err := json.Unmarshal(e.Value, &order); err != nil {
					fmt.Printf("Ошибка десериализации: %v\n", err)
				} else {
					fmt.Printf("SINGLE <- [%s] %+v\n", e.TopicPartition, order)
				}
				if e.Headers != nil {
					fmt.Printf("Заголовки: %v\n", e.Headers)
				}
			case kafka.Error:
				fmt.Fprintf(os.Stderr, "Ошибка брокера: %v: %v\n", e.Code(), e)
			default:
				fmt.Printf("Другие события %v\n", e)
			}
		}
	}
	c.Close()
}
