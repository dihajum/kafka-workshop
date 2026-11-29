from contextlib import contextmanager
import os
import sqlite3
from pathlib import Path


def _database_path():
    return Path(
        os.getenv(
            "ACTIVITY_DB_PATH",
            Path(__file__).resolve().parent / "activity.db",
        )
    )


@contextmanager
def _connect():
    connection = sqlite3.connect(_database_path(), timeout=5)
    connection.execute("PRAGMA busy_timeout = 5000")
    connection.row_factory = sqlite3.Row
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def ensure_activity_store():
    with _connect() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS product_activity (
                product_id TEXT PRIMARY KEY,
                product_views INTEGER NOT NULL DEFAULT 0,
                add_to_cart INTEGER NOT NULL DEFAULT 0
            )
            """
        )


def initialize_activity_store(products):
    ensure_activity_store()
    with _connect() as connection:
        connection.executemany(
            """
            INSERT OR IGNORE INTO product_activity (product_id)
            VALUES (?)
            """,
            ((product["id"],) for product in products),
        )


def increment_activity_count(product_id, activity_type):
    if activity_type == "product_view":
        column = "product_views"
    elif activity_type == "add_to_cart":
        column = "add_to_cart"
    else:
        raise ValueError(f"Unsupported activity type: {activity_type}")

    with _connect() as connection:
        cursor = connection.execute(
            f"""
            UPDATE product_activity
            SET {column} = {column} + 1
            WHERE product_id = ?
            """,
            (product_id,),
        )
        return cursor.rowcount > 0


def get_product_rankings(products):
    with _connect() as connection:
        counts = {
            row["product_id"]: {
                "product_views": row["product_views"],
                "add_to_cart": row["add_to_cart"],
            }
            for row in connection.execute(
                """
                SELECT product_id, product_views, add_to_cart
                FROM product_activity
                """
            ).fetchall()
        }

    ranked = []
    for product in products:
        product_counts = counts.get(
            product["id"], {"product_views": 0, "add_to_cart": 0}
        )
        score = product_counts["product_views"] + (
            product_counts["add_to_cart"] * 3
        )
        ranked.append(
            {
                "product": product,
                "product_views": product_counts["product_views"],
                "add_to_cart": product_counts["add_to_cart"],
                "score": score,
            }
        )

    ranked.sort(
        key=lambda item: (
            -item["score"],
            -item["add_to_cart"],
            -item["product_views"],
            item["product"]["name"],
        )
    )
    return ranked
