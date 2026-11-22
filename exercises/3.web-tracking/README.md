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
python -m pip install -r exercises/3.web-tracking/requirements.txt
```

Start the Flask app:

```bash
python exercises/3.web-tracking/app.py
```

Open [http://127.0.0.1:5000](http://127.0.0.1:5000). Use **View product** and
**Add to cart** to generate activity events. The status message on the page
shows whether the API accepted each event.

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
from opening the product dialog until it is dismissed. Press `Ctrl+C` to stop
the consumer or web app.

## Configuration

The app reads the following optional environment variables:

- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `KAFKA_TOPIC` (default: `product-activity`)
- `WEB_HOST` (default: `127.0.0.1`)
- `PORT` (default: `5000`)

This Flask development server is intended for local learning, not production
deployment.
