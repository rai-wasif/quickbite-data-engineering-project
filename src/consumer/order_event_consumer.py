"""
Read QuickBite order events from Kafka and save them into PostgreSQL.

Before running this file, create the PostgreSQL schema/table yourself:
  - schema: raw
  - table: raw.order_events

Run from the project root:
  python src/consumer/order_event_consumer.py
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.serializer import Deserializer
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError


PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Allow this file to be run directly with:
#   python src/consumer/order_event_consumer.py
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.database.db_connection import engine


# This SQL inserts one Kafka event into the raw.order_events table.
# ON CONFLICT prevents duplicate primary key errors if the same event is read
# again later.
INSERT_ORDER_EVENT_SQL = text(
    """
    INSERT INTO raw.order_events (
        event_id,
        order_id,
        customer_id,
        restaurant_id,
        rider_id,
        city,
        food_category,
        order_status,
        order_amount,
        delivery_fee,
        payment_method,
        order_time,
        accepted_time,
        pickup_time,
        delivered_time,
        rating,
        created_at
    )
    VALUES (
        :event_id,
        :order_id,
        :customer_id,
        :restaurant_id,
        :rider_id,
        :city,
        :food_category,
        :order_status,
        :order_amount,
        :delivery_fee,
        :payment_method,
        :order_time,
        :accepted_time,
        :pickup_time,
        :delivered_time,
        :rating,
        CURRENT_TIMESTAMP
    )
    ON CONFLICT (event_id) DO NOTHING
    """
)


class JsonValueDeserializer(Deserializer):
    """Convert Kafka message bytes into a Python dictionary."""

    def deserialize(
        self,
        topic: str,
        headers: list[tuple[str, bytes]],
        data: bytes,
    ) -> dict:
        return json.loads(data.decode("utf-8"))


def get_required_env(name: str) -> str:
    """Read one required value from .env and show a clear error if missing."""
    value = os.getenv(name)

    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")

    return value


def parse_order_time(value: str) -> datetime:
    """Convert order_time text into a Python datetime object."""
    return datetime.strptime(value, "%Y-%m-%d %H:%M")


def parse_milestone_time(
    order_time: datetime,
    value: str | None,
    previous_time: datetime | None = None,
) -> datetime | None:
    """
    Convert milestone times like '18:25' into full timestamps.

    The producer sends accepted_time, pickup_time, and delivered_time as HH:MM.
    PostgreSQL needs full TIMESTAMP values, so this function adds the order date.
    If the time becomes earlier than the previous step, we treat it as next day.
    """
    if not value:
        return None

    milestone_time = datetime.strptime(value, "%H:%M").time()
    milestone_datetime = datetime.combine(order_time.date(), milestone_time)
    comparison_time = previous_time or order_time

    if milestone_datetime < comparison_time:
        milestone_datetime += timedelta(days=1)

    return milestone_datetime


def clean_rating(value: str | int | None) -> int | None:
    """Convert blank ratings to NULL and valid ratings to integers."""
    if value in ("", None):
        return None

    return int(value)


def prepare_event_for_insert(event: dict) -> dict:
    """Clean and format one Kafka event before inserting it into PostgreSQL."""
    order_time = parse_order_time(event["order_time"])
    accepted_time = parse_milestone_time(order_time, event.get("accepted_time"))
    pickup_time = parse_milestone_time(
        order_time,
        event.get("pickup_time"),
        accepted_time,
    )
    delivered_time = parse_milestone_time(
        order_time,
        event.get("delivered_time"),
        pickup_time,
    )

    return {
        "event_id": event["event_id"],
        "order_id": event["order_id"],
        "customer_id": event["customer_id"],
        "restaurant_id": event["restaurant_id"],
        "rider_id": event["rider_id"],
        "city": event["city"],
        "food_category": event["food_category"],
        "order_status": event["order_status"],
        "order_amount": event["order_amount"],
        "delivery_fee": event["delivery_fee"],
        "payment_method": event["payment_method"],
        "order_time": order_time,
        "accepted_time": accepted_time,
        "pickup_time": pickup_time,
        "delivered_time": delivered_time,
        "rating": clean_rating(event.get("rating")),
    }


def build_consumer(topic: str, bootstrap_servers: str) -> KafkaConsumer:
    """Create a Kafka consumer for the order_events topic."""
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id="quickbite_order_events_consumer",
        # For a new consumer group, start reading old messages from the topic.
        auto_offset_reset="earliest",
        # Kafka will remember the last message this consumer group has read.
        enable_auto_commit=True,
        value_deserializer=JsonValueDeserializer(),
    )


def insert_order_event(event: dict) -> int:
    """Insert one event and return 1 if inserted, or 0 if it was duplicate."""
    prepared_event = prepare_event_for_insert(event)

    with engine.begin() as connection:
        result = connection.execute(INSERT_ORDER_EVENT_SQL, prepared_event)

    return result.rowcount


def main() -> None:
    """Start the consumer and keep reading Kafka messages until Ctrl+C."""
    load_dotenv(PROJECT_ROOT / ".env")

    topic = get_required_env("KAFKA_TOPIC")
    bootstrap_servers = get_required_env("KAFKA_BOOTSTRAP_SERVERS")
    consumer = build_consumer(topic, bootstrap_servers)

    print("Consumer started...")
    print(f"Kafka topic: {topic}")
    print("Waiting for events...")

    try:
        # This loop keeps running while Kafka has messages or receives new ones.
        for message in consumer:
            event = message.value

            try:
                inserted_rows = insert_order_event(event)
            except SQLAlchemyError as exc:
                print(f"Database error for {event.get('order_id')}: {exc}")
                continue
            except (KeyError, TypeError, ValueError) as exc:
                print(f"Invalid event at offset {message.offset}: {exc}")
                continue

            if inserted_rows == 0:
                print(f"Skipped duplicate: {event['order_id']}")
            else:
                print(f"Inserted: {event['order_id']}")

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    except KafkaError as exc:
        print(f"Kafka error: {exc}")
        raise
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
