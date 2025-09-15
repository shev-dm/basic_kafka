# Kafka 3-брокера + Go producer/consumer (confluent-kafka-go)

## Стек
- Kafka 3 брокера + Zookeeper.
- Go 1.23, github.com/confluentinc/confluent-kafka-go/v2.
- Формат сообщений: JSON.

## Сборка и запуск
```bash
docker compose up -d --build
```

## Проверка. Создать топик (3 партиции, RF=2):
```bash
docker exec -it kafka1 kafka-topics --create \
  --topic my-topic --partitions 3 --replication-factor 2 --if-not-exists \
  --zookeeper zookeeper:2181
```
## Проверка. Список топиков:
```bash
docker exec -it kafka1 kafka-topics --describe --topic my-topic --bootstrap-server kafka1:9092
```