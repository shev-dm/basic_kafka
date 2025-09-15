package consumer

import (
	"basic_kafka/model"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func StartBatchConsumer(ctx context.Context) {
	topic := "my-topic"
	bootstrap := "kafka1:9092,kafka2:9092,kafka3:9092"
	group := "batch-consumer-group"

	minCount := 10
	fetchMinBytes := 65536
	fetchMaxWait := 500

	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":    bootstrap,
		"group.id":             group,
		"enable.auto.commit":   false,
		"auto.offset.reset":    "earliest",
		"fetch.min.bytes":      fetchMinBytes,
		"fetch.wait.max.ms":    fetchMaxWait,
		"max.poll.interval.ms": 300000,
	})
	if err != nil {
		log.Fatalf("Невозможно создать консьюмера: %v", err)
	}
	fmt.Printf("Консьюмер создан %v\n", c)

	if err := c.SubscribeTopics([]string{topic}, nil); err != nil {
		log.Fatalf("Невозможно подписаться: %v", err)
	}

	batch := make([]*kafka.Message, 0, minCount)
	lastFlush := time.Now()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		for _, msg := range batch {
			var order model.Order
			if err := json.Unmarshal(msg.Value, &order); err != nil {
				fmt.Printf("Ошибка десериализации: %v\n", err)
				continue
			}
			fmt.Printf("BATCH <- %s\n", string(msg.Value))
		}
		if _, err := c.Commit(); err != nil {
			fmt.Printf("Ошибка Commit: %v\n", err)
		}
		batch = batch[:0]
		lastFlush = time.Now()
	}

	run := true
	for run {
		select {
		case <-ctx.Done():
			fmt.Printf("Остановка консьюмера\n")
			flush()
			run = false
		default:
			ev := c.Poll(200)
			if ev == nil {
				if len(batch) > 0 && time.Since(lastFlush) > 2*time.Second {
					flush()
				}
				continue
			}
			switch e := ev.(type) {
			case *kafka.Message:
				batch = append(batch, e)
				if len(batch) >= minCount {
					flush()
				}
			case kafka.Error:
				fmt.Fprintf(os.Stderr, "Ошибка брокера: %v: %v\n", e.Code(), e)
			default:
			}
		}
	}
	c.Close()
}
