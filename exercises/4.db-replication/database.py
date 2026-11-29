import os
import sqlite3
from pathlib import Path


DEFAULT_DATA_DIR = Path(__file__).resolve().parent / "data"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "db-changes")


def connect_database(path):
    database_path = Path(path)
    database_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(database_path)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS records (
            record_key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """
    )
    return connection


def apply_event(connection, event):
    event_id = event.get("event_id")
    operation = event.get("operation")
    key = event.get("key")
    if not isinstance(event_id, str) or not isinstance(key, str):
        raise ValueError("Change event must contain string event_id and key fields")
    if operation not in {"put", "delete"}:
        raise ValueError(f"Unsupported change operation: {operation!r}")
    if operation == "put" and not isinstance(event.get("value"), str):
        raise ValueError("Put events must contain a string value")

    with connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS applied_events (
                event_id TEXT PRIMARY KEY
            )
            """
        )
        already_applied = connection.execute(
            "SELECT 1 FROM applied_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        if already_applied:
            return

        if operation == "put":
            connection.execute(
                """
                INSERT INTO records (record_key, value) VALUES (?, ?)
                ON CONFLICT(record_key) DO UPDATE SET value = excluded.value
                """,
                (key, event["value"]),
            )
        else:
            connection.execute("DELETE FROM records WHERE record_key = ?", (key,))
        connection.execute(
            "INSERT INTO applied_events (event_id) VALUES (?)", (event_id,)
        )
