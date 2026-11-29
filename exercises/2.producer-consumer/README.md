# Kafka Producer and Consumer with Python

This exercise contains a Python producer and consumer built with
[`confluent-kafka`](https://pypi.org/project/confluent-kafka/). The producer
reads JSON events from standard input and publishes them to Kafka. The consumer
subscribes to a topic and prints received records.

Run the commands below from the project root (the directory containing
`docker-compose.yaml`).

## Start Kafka

```bash
docker compose up -d
docker compose ps
```

The Python scripts run on the host and connect through `localhost:9092`.
Create the `orders` topic with three partitions and three replicas:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create --if-not-exists \
  --topic orders \
  --partitions 3 \
  --replication-factor 3
```

## Install the dependency

Create and activate a virtual environment, then install the requirements:

```bash
python3 -m venv .venv
source .venv/bin/activate
cd exercises/2.producer-consumer
python -m pip install -r requirements.txt
```

## Run the consumer

Open a terminal and start the consumer:

```bash
cd exercises/2.producer-consumer
python consumer.py \
  --topic orders \
  --group orders-consumer
```

The consumer starts from the earliest available record if the group has no
committed offset. It continues running until stopped with `Ctrl+C`.

## Run the producer

In another terminal, activate the same virtual environment and start the
producer:

```bash
source .venv/bin/activate
cd exercises/2.producer-consumer
python producer.py --topic orders
```

Enter one JSON object per line. The producer uses the `order_id` field as the
Kafka record key when present:

```json
{"order_id":"order-1001","status":"created","total":49.99}
{"order_id":"order-1002","status":"created","total":25.0}
```

Each event is published as the record value. Press `Ctrl+D` to finish input;
the producer flushes pending records before exiting. Press `Ctrl+C` to stop it
interactively.

## Configuration

The scripts accept command-line options and environment variable defaults:

| Setting | Producer option | Consumer option | Environment variable | Default |
| --- | --- | --- | --- | --- |
| Kafka brokers | `--bootstrap-servers` | `--bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| Topic | `--topic` | `--topic` | `KAFKA_TOPIC` | `orders` |
| Consumer group | — | `--group` | `KAFKA_GROUP_ID` | `orders-consumer` |

For example, to use another broker endpoint:

```bash
cd exercises/2.producer-consumer
KAFKA_BOOTSTRAP_SERVERS=localhost:9094 \
  python consumer.py --topic orders
```

## Stop Kafka

Stop the containers while preserving their data:

```bash
docker compose down
```

To delete the Kafka data volumes as well:

```bash
docker compose down -v
```
