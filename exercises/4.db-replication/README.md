# Database Replication with Kafka

This exercise has a small Flask web app for writing records to a primary
SQLite database, plus Kafka consumers that replicate changes to independent
SQLite databases. Each replica has a unique consumer group so every replica
receives every change.

The app writes each change to the primary database and a transactional outbox
in one transaction, then publishes the event to Kafka. If Kafka is unavailable,
the change remains in the outbox and can be retried from the web page. The
single-partition topic preserves change order, and replicas deduplicate replayed
events. Replication is asynchronous, so a replica may take a moment to catch up.

## Architecture

```mermaid
flowchart LR
    Browser[Browser] <-->|HTTP| App[Flask web app<br/>app.py]

    subgraph Primary["Primary write path"]
        App -->|Read and write| DB[(Primary SQLite)]
        App -->|Atomic with record change| Outbox[(Transactional outbox)]
    end

    Outbox -->|Publish pending events| Kafka[(Kafka topic<br/>db-changes)]

    Kafka -->|Consumer group: db-replica-1| Worker1[replica.py]
    Worker1 --> Replica1[(Replica SQLite 1)]

    Kafka -->|Consumer group: db-replica-2| Worker2[replica.py]
    Worker2 --> Replica2[(Replica SQLite 2)]

    DB -->|Display records| App
    Replica1 -->|Display replica state| App
    Replica2 -->|Display replica state| App
```

## Start Kafka

Run these commands from the repository root:

```bash
docker compose up -d
docker compose ps
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create --if-not-exists \
  --topic db-changes \
  --partitions 1 \
  --replication-factor 3
```

## Install dependencies

From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
cd exercises/4.db-replication
python -m pip install -r requirements.txt
```

## Start replicas

Open a terminal from the repository root, activate the virtual environment,
and start a uniquely named replica:

```bash
python replica.py --name replica-1
```

Start another one in a separate terminal:

```bash
python replica.py --name replica-2
```

The replicas use different consumer groups and databases:
`data/replica-1.db` and `replica-2.db`. Start more
consumers with unique `--name` values to add database replicas.

## Start the web app

In another terminal:

```bash
python app.py
```

Open [http://127.0.0.1:5000](http://127.0.0.1:5000). Add or update a key/value
record with the form, or delete a record from the primary table. The page shows
the current primary and discovered replica records. Changes are published to
Kafka, then appear in each replica after its consumer processes them. If
publishing fails, the page displays the error and offers a retry button.

## Configuration and cleanup

- `KAFKA_BOOTSTRAP_SERVERS` defaults to `localhost:9092`.
- `KAFKA_TOPIC` defaults to `db-changes`.
- `PRIMARY_DB_PATH` overrides the primary SQLite file.
- `WEB_HOST` and `PORT` configure the web server (defaults: `127.0.0.1:5000`).
- `FLASK_SECRET_KEY` optionally sets the flash-message session key.
- Stop the web app and replica consumers with `Ctrl+C`; stop Kafka with
  `docker compose down`.
