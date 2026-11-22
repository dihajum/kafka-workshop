# Basic Kafka Operations with Kafka Scripts

These examples use Kafka's command-line tools inside the Docker Compose cluster.
Run the commands from the project root (the directory containing
`docker-compose.yaml`).

## Start the cluster

```bash
docker compose up -d
docker compose ps
```

Wait until all three Kafka containers are running before using the commands
below. The examples connect to the brokers over Docker's internal network.

## Create and inspect a topic

Each example invokes the Kafka command-line script directly in the `kafka-1`
container. The brokers are addressed by their Compose service names.

Create a topic with three partitions and three replicas:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --create --if-not-exists \
  --topic demo-events \
  --partitions 3 \
  --replication-factor 3
```

List topics:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --list
```

Inspect the topic's partitions and replica assignments:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --describe --topic demo-events
```

## Produce and consume records

Start a producer:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --topic demo-events \
  --property parse.key=true \
  --property key.separator=:
```

Enter one record per line, for example:

```text
order-1001:{"status":"created","total":49.99}
order-1002:{"status":"created","total":25.00}
```

Press `Ctrl+C` to stop the producer. In another terminal, consume records from
the beginning and print their keys:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --topic demo-events \
  --from-beginning \
  --property print.key=true \
  --group demo-consumers
```

The consumer continues waiting for new records; press `Ctrl+C` to stop it.
Consumer groups let multiple consumers share work across a topic's partitions.

## Inspect consumer groups

![Consumer Group](/assets/images/5-consumer-group.png)

List known consumer groups:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --list
```

Inspect the offsets and lag for the group created above:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --describe --group demo-consumers
```

The group appears after the consumer has started and committed offsets.

## Delete a topic

Delete the example topic when you no longer need its records:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 \
  --delete --topic demo-events
```

Deleting a topic removes its data. To stop the cluster but keep its data
volumes, run:

```bash
docker compose down
```

To delete the cluster's stored data as well, run:

```bash
docker compose down -v
```