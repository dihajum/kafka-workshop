import json
import logging
import os

from confluent_kafka import Consumer, KafkaException

from activity_store import ensure_activity_store, increment_activity_count


def consume_activity(bootstrap_servers, topic, group_id):
    ensure_activity_store()
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topic])

    logging.info(
        "Popularity analyzer listening to Kafka topic '%s' as group '%s'",
        topic,
        group_id,
    )

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            try:
                event = json.loads(message.value())
            except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
                logging.warning("Ignoring malformed activity event")
                continue
            if not isinstance(event, dict):
                logging.warning("Ignoring malformed activity event")
                continue

            product_id = event.get("product_id")
            activity_type = event.get("activity_type")
            if not isinstance(product_id, str):
                continue
            if activity_type not in {"product_view", "add_to_cart"}:
                continue

            increment_activity_count(product_id, activity_type)
    finally:
        consumer.close()


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    topic = os.getenv("KAFKA_TOPIC", "product-activity")
    group_id = os.getenv("KAFKA_GROUP_ID", "web-tracking-popularity")
    try:
        consume_activity(bootstrap_servers, topic, group_id)
    except KeyboardInterrupt:
        logging.info("Stopping popularity analyzer")
    except Exception:
        logging.exception("Popularity analyzer failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
