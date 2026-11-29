import json
import logging
import os
import secrets
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from flask import Flask, flash, redirect, render_template, request, url_for

from database import (
    BOOTSTRAP_SERVERS,
    DEFAULT_DATA_DIR,
    TOPIC,
    connect_database,
)

PRIMARY_DB_PATH = os.getenv(
    "PRIMARY_DB_PATH", str(DEFAULT_DATA_DIR / "primary.db")
)
logger = logging.getLogger("db-replication")

app = Flask(
    __name__,
    template_folder=str(Path(__file__).resolve().parent / "templates"),
)
app.secret_key = os.getenv("FLASK_SECRET_KEY") or secrets.token_hex(32)


def connect_primary(path):
    connection = connect_database(path)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            published_at TEXT
        )
        """
    )
    connection.commit()
    return connection


def write_change(connection, operation, key, value=None):
    event = {
        "event_id": str(uuid.uuid4()),
        "operation": operation,
        "key": key,
        "value": value,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }

    with connection:
        if operation == "put":
            connection.execute(
                """
                INSERT INTO records (record_key, value) VALUES (?, ?)
                ON CONFLICT(record_key) DO UPDATE SET value = excluded.value
                """,
                (key, value),
            )
        else:
            connection.execute("DELETE FROM records WHERE record_key = ?", (key,))
        connection.execute(
            "INSERT INTO outbox (event_id, payload) VALUES (?, ?)",
            (event["event_id"], json.dumps(event)),
        )

    return event["event_id"]


def publish_outbox(connection):
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    rows = connection.execute(
        "SELECT id, payload FROM outbox WHERE published_at IS NULL ORDER BY id"
    ).fetchall()

    for row_id, payload in rows:
        event = json.loads(payload)
        delivery_errors = []

        def on_delivery(error, _):
            if error is not None:
                delivery_errors.append(error)

        try:
            producer.produce(
                TOPIC,
                key=event["key"],
                value=payload,
                callback=on_delivery,
            )
            pending = producer.flush(10)
        except (BufferError, KafkaException) as error:
            raise RuntimeError(f"Could not publish event {event['event_id']}") from error

        if pending or delivery_errors:
            raise RuntimeError(
                f"Kafka did not confirm event {event['event_id']}: "
                f"pending={pending}, errors={delivery_errors}"
            )

        with connection:
            connection.execute(
                "UPDATE outbox SET published_at = ? WHERE id = ?",
                (datetime.now(timezone.utc).isoformat(), row_id),
            )

        logger.info("Published %s event for key %r", event["operation"], event["key"])

    if not rows:
        logger.info("No unpublished changes")


def read_records(database_path):
    connection = connect_database(database_path)
    try:
        return connection.execute(
            "SELECT record_key, value FROM records ORDER BY record_key"
        ).fetchall()
    finally:
        connection.close()


def get_replica_databases():
    return sorted(DEFAULT_DATA_DIR.glob("replica-*.db"))


@app.get("/")
def home():
    primary_records = read_records(PRIMARY_DB_PATH)
    replicas = [
        {"name": path.stem.removeprefix("replica-"), "records": read_records(path)}
        for path in get_replica_databases()
    ]
    connection = connect_primary(PRIMARY_DB_PATH)
    try:
        pending_count = connection.execute(
            "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL"
        ).fetchone()[0]
    finally:
        connection.close()

    return render_template(
        "index.html",
        primary_records=primary_records,
        replicas=replicas,
        pending_count=pending_count,
        topic=TOPIC,
    )


@app.post("/records")
def put_record():
    key = request.form.get("key", "").strip()
    value = request.form.get("value")
    if not key or len(key) > 128 or value is None:
        flash("Enter a key (up to 128 characters) and a value.", "error")
        return redirect(url_for("home"))

    connection = connect_primary(PRIMARY_DB_PATH)
    try:
        event_id = write_change(connection, "put", key, value)
        try:
            publish_outbox(connection)
            flash(f"Saved {key!r} and published its change to Kafka.", "success")
        except (KafkaException, RuntimeError) as error:
            logger.exception("Could not publish database change %s", event_id)
            flash(
                f"Saved {key!r} to the primary database, but Kafka delivery is "
                f"pending. Use Retry publish when Kafka is available. ({error})",
                "error",
            )
    finally:
        connection.close()

    return redirect(url_for("home"))


@app.post("/records/delete")
def delete_record():
    key = request.form.get("key", "").strip()
    if not key:
        flash("Choose a record to delete.", "error")
        return redirect(url_for("home"))

    connection = connect_primary(PRIMARY_DB_PATH)
    try:
        event_id = write_change(connection, "delete", key)
        try:
            publish_outbox(connection)
            flash(f"Deleted {key!r} and published its change to Kafka.", "success")
        except (KafkaException, RuntimeError) as error:
            logger.exception("Could not publish database change %s", event_id)
            flash(
                f"Deleted {key!r} from the primary database, but Kafka delivery "
                f"is pending. Use Retry publish when Kafka is available. ({error})",
                "error",
            )
    finally:
        connection.close()

    return redirect(url_for("home"))


@app.post("/publish")
def retry_publish():
    connection = connect_primary(PRIMARY_DB_PATH)
    try:
        publish_outbox(connection)
        flash("All pending changes were published to Kafka.", "success")
    except (KafkaException, RuntimeError) as error:
        logger.exception("Could not publish pending database changes")
        flash(f"Kafka delivery is still pending: {error}", "error")
    finally:
        connection.close()

    return redirect(url_for("home"))


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    app.run(
        host=os.getenv("WEB_HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "5000")),
    )


if __name__ == "__main__":
    main()
