# Kafka - Streaming Platform

A practical introduction to Kafka, its core concepts and use cases, with a
local three-broker cluster and Redpanda Console UI.

As LinkedIn's systems grew, they generated increasingly large volumes of activity
data that needed to move reliably between many independent applications and
data stores. Point-to-point integrations were difficult to scale and maintain,
while traditional messaging and batch pipelines made it challenging to deliver
data quickly, handle high throughput, and recover or replay events after a
consumer fell behind.

![Why](/assets/images/1-problem-stmt.jpg)

Kafka was created at LinkedIn to provide a distributed, durable, high-throughput
event pipeline. It lets producers publish streams of events once and allows
multiple independent consumers to process those events at their own pace. This
decouples systems, supports real-time data flows, and makes retained events
available for replay and downstream processing.


## What is Apache Kafka?

Apache Kafka is a distributed event streaming platform. Applications publish
records (events) to named topics, and other applications consume them. Kafka
stores records durably and in order within topic partitions, allowing producers
and consumers to operate independently.

Typical Kafka workloads include event-driven microservices, activity tracking,
log aggregation, change data capture (CDC), metrics, and real-time data pipelines.

## Features

![Kafka System](/assets/images/2-kafka-system.jpg)

- **High throughput**: Efficiently handles large numbers of events.
- **Durability**: Persists records to disk and optionally replicates them.
- **Scalability**: Adds partitions and brokers as data volume grows.
- **Fault tolerance**: Replicated partitions remain available when a broker fails.
- **Ordering**: Preserves record order within a partition.
- **Decoupling**: Producers and consumers do not need to call each other directly.
- **Replay**: Consumers can re-read events by resetting offsets.
- **Many consumers**: Independent consumer groups can process the same events
  for different purposes.
- **Retention**: Topics retain records by time or size instead of deleting them
  after a single consumer read.
- **Stream processing**: Tools such as Kafka Streams and Apache Flink can
  transform, join, and aggregate event streams.

## Key concepts

![Kafka Concepts](/assets/images/3-kafka-jargon.jpg)

- **Record**: A key/value event with optional headers and a timestamp.
- **Topic**: A named stream of records, such as `orders`, `payments`, or `clicks`.
- **Partition**: An ordered, append-only subdivision of a topic. Records with the
  same key are written to the same partition.
- **Broker**: A Kafka server that stores topic partitions and serves client
  requests. This setup contains three brokers.
- **Producer**: An application that publishes records to topics.
- **Consumer**: An application that reads records from topics.
- **Consumer group**: A group of consumers that divide topic partitions between
  them. A partition is processed by only one consumer in a group at a time.
- **Offset**: A record's position in a partition. Kafka tracks offsets to let
  consumers resume processing.
- **Replication**: Copies of partitions across brokers for fault tolerance.
- **Leader**: The broker responsible for reads and writes for a partition.
  Followers replicate that partition.
- **Controller**: KRaft-mode cluster nodes that manage broker metadata and
  partition leadership.

### Kafka Messages

![Messages](/assets/images/6-kafka-msg.gif)

## Prerequisites
- **Linux**, preferably Ubuntu
- **git** to clone repository
  ```bash
  git clone https://github.com/dihajum/kafka-workshop
  ```
- **Docker**, compose must support the `docker compose` command.
  For Ubuntu, follow instructions from below [this](https://docs.docker.com/engine/install/ubuntu/) page.
- **Python 3.9+**, with `venv` and `pip`, for the Python exercises.
  Use OS package manager to install python.
  ```bash
  # Verify python is installed
  python --version

  # Install if missing
  apt install python3
  ```
- Available local ports: `9092`, `9094`, `9096`, `8080`, and `5000`.
- Internet access for the initial download of the Docker images and Python
  packages.

Verify the required tools:

```bash
docker --version
docker compose version
python3 --version
python3 -m pip --version
```

The Python exercises use separate exercise directories and a shared virtual
environment. Start Kafka and verify that the containers are running:

```bash
docker compose up -d
docker compose ps
```

All three Kafka containers and the Redpanda Console should be running before
you proceed. Open [http://localhost:8080](http://localhost:8080) to confirm
that the Console is available.

Exercise-specific requirements:

| Exercise | Additional requirements |
| --- | --- |
| [Basic Kafka operations](/exercises/1.kafka-scripts/README.md) | Docker Compose and access to the Kafka CLI scripts in the containers |
| [Producer and consumer](/exercises/2.producer-consumer/README.md) | Python virtual environment and `confluent-kafka` |
| [Web activity tracking](/exercises/3.web-tracking/README.md) | Python virtual environment, Flask, `confluent-kafka`, and internet access for Unsplash images |
| [Database replication](/exercises/4.db-replication/README.md) | Python virtual environment, Flask, `confluent-kafka`, and SQLite support included with Python |

## Cluster setup

![Kafka Cluster](/assets/images/4-kafka-ecosystem.jpg)

The `docker-compose.yaml` file starts three Kafka nodes:

| Node | External address | Container address |
| --- | --- | --- |
| kafka-1 | `localhost:9092` | `kafka-1:19092` |
| kafka-2 | `localhost:9094` | `kafka-2:19092` |
| kafka-3 | `localhost:9096` | `kafka-3:19092` |

Redpanda Console is also included as a web UI for browsing topics, records,
consumer groups, and broker information. Open [http://localhost:8080](http://localhost:8080)
after starting the stack. The Console connects to the Kafka brokers using their
internal Docker network addresses.

Persistent Docker volumes preserve Kafka data across container restarts:

- `kafka_1_data`
- `kafka_2_data`
- `kafka_3_data`

Start the cluster:

```bash
docker compose up -d
```

Check container status:

```bash
docker compose ps
```

Stop the cluster while preserving stored data:

```bash
docker compose down
```

To remove the cluster and its data volumes:

```bash
docker compose down -v
```

## Working with topics

Use `kafka-1` as a bootstrap server for commands executed inside the Docker
network:

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --list
```

Create a topic with three partitions and a replication factor of three:

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create --topic orders \
  --partitions 3 --replication-factor 3
```

Inspect its configuration and partition assignment:

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --describe --topic orders
```

Publish records:

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:19092 \
  --topic orders \
  --property key.separator=: \
  --property parse.key=true
```

Enter records such as `order-1001:{"status":"created","total":49.99}` and press
`Ctrl+C` when finished.

Read records from the beginning in another terminal:

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:19092 \
  --topic orders --from-beginning \
  --property print.key=true
```

To use an external application on the host, connect to one or more advertised
addresses: `localhost:9092`, `localhost:9094`, or `localhost:9096`.

## Real-world use cases

### Event-driven e-commerce

An order service publishes an `OrderCreated` event. Inventory, payment,
notification, analytics, and fulfillment services consume the event
independently. Kafka prevents one consumer failure from blocking unrelated
services and allows each service to maintain or replay its own progress.

### Activity and click tracking

A web or mobile application sends click, view, and purchase events to Kafka.
Real-time analytics consumes the events for dashboards and personalization,
while a separate batch pipeline stores them for historical reporting.

### Log and metric aggregation

Services publish application logs or metrics to central topics. Search,
monitoring, alerting, and long-term storage systems consume the same data
without each service writing to every destination.

### Change data capture

A database connector publishes insert, update, and delete events as source
records change. Downstream services and data warehouses consume those events
to maintain caches or synchronize data.

### IoT telemetry

Vehicles or sensors publish measurements to Kafka at high volume. Stream
processing detects anomalies, transforms readings, and triggers alerts while
the raw events remain retained for later analysis.

### Payment and fraud processing

A payment gateway publishes transaction events. Fraud detection and notification
services consume and evaluate them in near real time, while an audit system
retains an immutable stream for compliance.

## Kafka delivery and failure considerations

- Kafka provides at-least-once or exactly-once semantics depending on
  producer, transaction, consumer, and application configuration.
- Consumers should make processing and offset commits transactional when
  duplicate processing is unacceptable.
- Event consumers should handle duplicate events and out-of-order records.
- Define replication and retention settings based on recovery and compliance needs.
- Events should use stable, backward-compatible schemas. A schema registry can
  enforce schema compatibility in production.
- Use the minimum required TLS, authentication, and authorization for deployed clusters.

## Cleanup

Stop containers and retain named volumes:

```bash
docker compose down
```

Stop containers and delete all Kafka data:

```bash
docker compose down -v
```
