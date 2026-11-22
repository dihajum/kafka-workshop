import argparse
import os
import sys

from confluent_kafka import Consumer, KafkaException


def main():
    parser = argparse.ArgumentParser(description="Consume Kafka events.")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "orders"),
        help="Topic to consume from (default: orders)",
    )
    parser.add_argument(
        "--group",
        default=os.getenv("KAFKA_GROUP_ID", "orders-consumer"),
        help="Consumer group ID (default: orders-consumer)",
    )
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
        }
    )

    try:
        consumer.subscribe([args.topic])
        print(
            f"Consuming topic '{args.topic}' as group '{args.group}'. "
            "Press Ctrl+C to stop."
        )

        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is not None:
                raise KafkaException(message.error())

            key = message.key()
            value = message.value()
            decoded_key = key.decode("utf-8") if key is not None else None
            decoded_value = value.decode("utf-8") if value is not None else ""
            print(
                f"topic={message.topic()} partition={message.partition()} "
                f"offset={message.offset()} key={decoded_key} "
                f"value={decoded_value}",
                flush=True,
            )
    except KeyboardInterrupt:
        print("\nStopping consumer...", file=sys.stderr)
    except KafkaException as error:
        print(f"Consumer error: {error}", file=sys.stderr)
        return 1
    finally:
        consumer.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
