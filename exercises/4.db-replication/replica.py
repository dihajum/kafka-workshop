import argparse
import json
import logging

from confluent_kafka import Consumer, KafkaException

from database import (
    BOOTSTRAP_SERVERS,
    DEFAULT_DATA_DIR,
    TOPIC,
    apply_event,
    connect_database,
)


logger = logging.getLogger("db-replication")


def run_replica(name, database_path):
    connection = connect_database(database_path)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS applied_events (
            event_id TEXT PRIMARY KEY
        )
        """
    )
    connection.commit()

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"db-replica-{name}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    logger.info(
        "Replica %r listening to topic %r; database: %s",
        name,
        TOPIC,
        database_path,
    )

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            event = json.loads(message.value())
            apply_event(connection, event)
            consumer.commit(message=message, asynchronous=False)
            logger.info(
                "Replica %r applied %s event for key %r",
                name,
                event["operation"],
                event["key"],
            )
    finally:
        consumer.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(
        description="Consume Kafka database changes into a SQLite replica."
    )
    parser.add_argument("--name", required=True, help="Unique replica name")
    parser.add_argument(
        "--db",
        help="Replica SQLite file (default: data/replica-<name>.db)",
    )
    args = parser.parse_args()

    database_path = args.db or str(DEFAULT_DATA_DIR / f"replica-{args.name}.db")
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    run_replica(args.name, database_path)


if __name__ == "__main__":
    main()
