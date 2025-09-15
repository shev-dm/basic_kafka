package main

import (
	"basic_kafka/consumer"
	"basic_kafka/producer"
	"context"
	"os/signal"
	"sync"
	"syscall"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		producer.StartProducer(ctx)
	}()

	go func() {
		defer wg.Done()
		consumer.StartBatchConsumer(ctx)
	}()

	go func() {
		defer wg.Done()
		consumer.StartSingleConsumer(ctx)
	}()
	wg.Wait()
}
