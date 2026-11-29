# Web Product Activity Tracking

A small Flask app displays ten sample products. Page views, product views, and
add-to-cart clicks are sent to a Flask API, which publishes each validated
activity event to the `product-activity` Kafka topic using `confluent-kafka`.
Selecting **View product** opens a details dialog with a product photo and
description. When the dialog closes, its `product_view` event includes
`dialog_duration_ms`, the elapsed time the dialog was open.

The demo assigns each browser tab a random session ID in `sessionStorage`; it
does not collect names, email addresses, or other identifying information.
Product photos are loaded from Unsplash and require an internet connection in
the browser.

## Architecture

```mermaid
flowchart LR
    Browser["Browser"]
    App["Flask app"]
    Kafka[("Kafka topic<br/>product-activity")]
    Consumer["Standalone consumer process"]
    SQLite[("SQLite<br/>activity.db")]

    Browser -->|"Activity events"| App
    App -->|"Publish events"| Kafka
    Kafka -->|"Consume events"| Consumer
    Consumer -->|"Update product counts"| SQLite
    SQLite -->|"Read counts"| App
    App -->|"Popularity API<br/>(polled every 5 seconds)"| Browser
```

## Start Kafka

Run these commands from the project root (the directory containing
`docker-compose.yaml`):

```bash
docker compose up -d
docker compose ps
```

Create the activity topic:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create --if-not-exists \
  --topic product-activity \
  --partitions 3 \
  --replication-factor 3
```

## Install and run the app

Create a virtual environment and install this exercise's dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
cd exercises/3.web-tracking
python -m pip install -r requirements.txt
```

In one terminal, start the activity consumer as its own process:

```bash
python consumer.py
```

In another terminal, from this same exercise directory, start the Flask app:

```bash
python app.py
```

Open [http://127.0.0.1:5000](http://127.0.0.1:5000). Use **View product** and
**Add to cart** to generate activity events. The status message on the page
shows whether the API accepted each event.

The consumer reads activity from the `product-activity` topic and stores
product counts in the local SQLite database `activity.db`. The app displays
the top five products in descending score order in a single row with product
images, refreshing the ranking every five seconds. Add-to-cart actions count
as three points and product views count as one point; page views do not affect
the ranking.

## Inspect Kafka events

In another terminal, read events from the beginning:

```bash
docker compose exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:19092 \
  --topic product-activity \
  --from-beginning
```

Each message is a JSON object containing an `event_id`, `activity_type`,
`session_id`, optional product details, an ISO-8601 `occurred_at` timestamp,
and `dialog_duration_ms` for `product_view` events. The duration is measured
from opening the product dialog until it is dismissed. Press `Ctrl+C` in each
terminal to stop its process.

## Configuration

The app reads the following optional environment variables:

- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `KAFKA_TOPIC` (default: `product-activity`)
- `KAFKA_GROUP_ID` (default: `web-tracking-popularity`)
- `ACTIVITY_DB_PATH` (default: `activity.db` beside the app files)
- `WEB_HOST` (default: `127.0.0.1`)
- `PORT` (default: `5000`)

This Flask development server is intended for local learning, not production
deployment.
