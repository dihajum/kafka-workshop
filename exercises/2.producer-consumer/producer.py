import argparse
import json
import os
import sys

from confluent_kafka import KafkaException, Producer


def delivery_report(error, message):
    if error is not None:
        print(f"Delivery failed: {error}", file=sys.stderr)
        return

    print(
        f"Delivered to {message.topic()} [{message.partition()}] "
        f"at offset {message.offset()}"
    )


def main():
    parser = argparse.ArgumentParser(
        description="Publish JSON events read one per line from standard input."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "orders"),
        help="Topic to publish to (default: orders)",
    )
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap_servers})
    exit_code = 0

    try:
        for line_number, line in enumerate(sys.stdin, start=1):
            if not line.strip():
                continue

            try:
                event = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"Input line {line_number} is not valid JSON: {error.msg}"
                ) from error

            if not isinstance(event, dict):
                raise ValueError(f"Input line {line_number} must be a JSON object")

            order_id = event.get("order_id")
            key = str(order_id) if order_id is not None else None
            value = json.dumps(event)

            while True:
                try:
                    producer.produce(
                        args.topic,
                        key=key,
                        value=value,
                        callback=delivery_report,
                    )
                    break
                except BufferError:
                    producer.poll(1)

            producer.poll(0)
    except KeyboardInterrupt:
        print("\nStopping producer...", file=sys.stderr)
    except (KafkaException, ValueError) as error:
        print(f"Producer error: {error}", file=sys.stderr)
        exit_code = 1
    finally:
        remaining = producer.flush(10)
        if remaining:
            print(
                f"Producer shutdown timed out with {remaining} message(s) pending",
                file=sys.stderr,
            )
            exit_code = 1

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
