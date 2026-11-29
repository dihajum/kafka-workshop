import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from flask import Flask, jsonify, render_template, request

from activity_store import (
    get_product_rankings as get_activity_rankings,
    initialize_activity_store,
)


PRODUCTS = [
    {
        "id": "p-001",
        "name": "Wireless Headphones",
        "category": "Audio",
        "price": 79.99,
        "description": "Comfortable over-ear headphones with clear sound.",
        "details": "Enjoy rich, balanced audio with cushioned over-ear cups designed for longer listening sessions. A foldable frame makes these headphones easy to pack for commuting, studying, or travel.",
        "image_url": "https://images.unsplash.com/photo-1505740420928-5e560c06d30e?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-002",
        "name": "Portable Speaker",
        "category": "Audio",
        "price": 49.50,
        "description": "A compact speaker for music at home or on the go.",
        "details": "This portable speaker provides room-filling sound in a compact design. Take it from your desk to a weekend picnic and enjoy a simple, wireless listening setup.",
        "image_url": "https://images.unsplash.com/photo-1608043152269-423dbba4e7e1?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-003",
        "name": "Everyday Backpack",
        "category": "Bags",
        "price": 64.00,
        "description": "A lightweight backpack with room for daily essentials.",
        "details": "A versatile everyday backpack with a roomy main compartment and practical pockets for keeping small essentials organized. Its lightweight design works well for campus, commuting, and day trips.",
        "image_url": "https://images.unsplash.com/photo-1553062407-98eeb64c6a62?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-004",
        "name": "Ceramic Coffee Mug",
        "category": "Home",
        "price": 18.00,
        "description": "A sturdy stoneware mug for your favorite coffee.",
        "details": "Enjoy your morning coffee or tea in a durable ceramic mug with a comfortable handle. Its simple shape and glazed finish make it an easy fit for everyday use.",
        "image_url": "https://images.unsplash.com/photo-1514228742587-6b1558fcca3d?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-005",
        "name": "Desk Lamp",
        "category": "Home",
        "price": 35.99,
        "description": "An adjustable lamp for a comfortable workspace.",
        "details": "Bring focused light to a desk, reading nook, or bedside table. The adjustable arm lets you direct light where you need it, while the compact base leaves room for other workspace essentials.",
        "image_url": "https://images.unsplash.com/photo-1507473885765-e6ed057f782c?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-006",
        "name": "Fitness Bottle",
        "category": "Fitness",
        "price": 22.50,
        "description": "A reusable bottle with a leak-resistant lid.",
        "details": "Keep water close during workouts, walks, and daily errands with this reusable bottle. Its easy-to-carry shape and secure lid make it a practical alternative to single-use bottles.",
        "image_url": "https://images.unsplash.com/photo-1602143407151-7111542de6e8?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-007",
        "name": "Yoga Mat",
        "category": "Fitness",
        "price": 39.00,
        "description": "A supportive, non-slip mat for stretching and exercise.",
        "details": "Create a comfortable surface for yoga, stretching, and floor exercises. The cushioned mat helps provide grip and support for home workouts or studio sessions.",
        "image_url": "https://images.unsplash.com/photo-1544367567-0f2fcb009e0b?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-008",
        "name": "Classic Sunglasses",
        "category": "Accessories",
        "price": 55.00,
        "description": "Everyday sunglasses with a lightweight frame.",
        "details": "A versatile pair of sunglasses with a lightweight frame and a classic shape. Designed to complement casual everyday outfits and easy to bring along on sunny days.",
        "image_url": "https://images.unsplash.com/photo-1511499767150-a48a237f0083?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-009",
        "name": "Canvas Tote",
        "category": "Bags",
        "price": 16.75,
        "description": "A reusable canvas bag for errands and daily use.",
        "details": "Carry groceries, books, or daily essentials in a simple reusable canvas tote. Its open main compartment makes it easy to pack, while sturdy handles are comfortable to carry.",
        "image_url": "https://images.unsplash.com/photo-1544816155-12df9643f363?auto=format&fit=crop&w=900&q=80",
    },
    {
        "id": "p-010",
        "name": "Wireless Mouse",
        "category": "Electronics",
        "price": 29.99,
        "description": "A compact wireless mouse for work or study.",
        "details": "A compact wireless mouse for a tidy desk and comfortable everyday navigation. Its portable size makes it convenient to keep in a laptop bag for work or study.",
        "image_url": "https://images.unsplash.com/photo-1527814050087-3793815479db?auto=format&fit=crop&w=900&q=80",
    },
]
PRODUCTS_BY_ID = {product["id"]: product for product in PRODUCTS}
ACTIVITY_TYPES = {"page_view", "product_view", "add_to_cart"}

app = Flask(
    __name__,
    template_folder=str(Path(__file__).resolve().parent / "templates"),
)
producer = Producer(
    {
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
    }
)
TOPIC = os.getenv("KAFKA_TOPIC", "product-activity")
POPULAR_PRODUCT_LIMIT = 5
initialize_activity_store(PRODUCTS)


def get_product_rankings():
    return get_activity_rankings(PRODUCTS)


def get_popular_product_rankings():
    return get_product_rankings()[:POPULAR_PRODUCT_LIMIT]


@app.get("/")
def product_page():
    return render_template(
        "index.html",
        products=PRODUCTS,
        rankings=get_popular_product_rankings(),
    )


@app.get("/api/popular-product")
def popular_product():
    return jsonify(
        products=[
            {
                "product": {
                    "id": ranking["product"]["id"],
                    "name": ranking["product"]["name"],
                    "category": ranking["product"]["category"],
                    "price": ranking["product"]["price"],
                    "image_url": ranking["product"]["image_url"],
                },
                "product_views": ranking["product_views"],
                "add_to_cart": ranking["add_to_cart"],
                "score": ranking["score"],
            }
            for ranking in get_popular_product_rankings()
        ]
    )


@app.post("/api/activity")
def track_activity():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify(error="Request body must be a JSON object"), 400

    activity_type = data.get("activity_type")
    if activity_type not in ACTIVITY_TYPES:
        return jsonify(error="Unsupported activity_type"), 400

    session_id = data.get("session_id")
    if not isinstance(session_id, str) or not 1 <= len(session_id) <= 128:
        return jsonify(error="session_id must be a string of 1 to 128 characters"), 400

    product = None
    product_id = data.get("product_id")
    if activity_type != "page_view":
        if not isinstance(product_id, str) or product_id not in PRODUCTS_BY_ID:
            return jsonify(error="A valid product_id is required for this activity"), 400
        product = PRODUCTS_BY_ID[product_id]

    dialog_duration_ms = data.get("dialog_duration_ms")
    if activity_type == "product_view":
        if (
            isinstance(dialog_duration_ms, bool)
            or not isinstance(dialog_duration_ms, int)
            or dialog_duration_ms < 0
        ):
            return jsonify(error="product_view requires a non-negative dialog_duration_ms"), 400
    elif dialog_duration_ms is not None:
        return jsonify(error="dialog_duration_ms is only valid for product_view"), 400

    event = {
        "event_id": str(uuid.uuid4()),
        "activity_type": activity_type,
        "session_id": session_id,
        "product_id": product["id"] if product else None,
        "product_name": product["name"] if product else None,
        "price": product["price"] if product else None,
        "dialog_duration_ms": dialog_duration_ms,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }
    delivery_errors = []

    def on_delivery(error, _message):
        if error is not None:
            delivery_errors.append(error)

    try:
        producer.produce(
            TOPIC,
            key=session_id,
            value=json.dumps(event),
            callback=on_delivery,
        )
        pending = producer.flush(5)
    except (BufferError, KafkaException):
        app.logger.exception("Unable to publish product activity to Kafka")
        return jsonify(error="Activity could not be sent to Kafka"), 503

    if pending or delivery_errors:
        app.logger.error(
            "Kafka did not confirm activity delivery: pending=%s errors=%s",
            pending,
            delivery_errors,
        )
        return jsonify(error="Activity could not be confirmed by Kafka"), 503

    return jsonify(status="published", event_id=event["event_id"]), 202


if __name__ == "__main__":
    app.run(
        host=os.getenv("WEB_HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "5000")),
    )
