"""
Send synthetic QuickBite order events to Kafka.

Run from the project root after Docker services are running:
  python src/producer/order_event_producer.py

By default this development producer sends 100,000 events quickly, then exits.
Run it only when you want to add new events to Kafka.

Stop the producer with Ctrl+C.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError
from kafka.serializer import Serializer


PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Allow this file to be run directly with:
#   python src/producer/order_event_producer.py
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_generation.generator import generate_order_event


DEFAULT_EVENT_LIMIT = 100_000


class JsonValueSerializer(Serializer):
    """Convert a Python dictionary into JSON bytes for Kafka."""

    def serialize(
        self,
        topic: str,
        headers: list[tuple[str, bytes]],
        data: object,
    ) -> bytes:
        return json.dumps(data).encode("utf-8")


def parse_args() -> argparse.Namespace:
    """Read optional command-line settings like event count and start number."""
    parser = argparse.ArgumentParser(
        description="Stream synthetic QuickBite order events into Kafka."
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=0.01,
        help="Seconds to wait between events. Default: 0.01",
    )
    parser.add_argument(
        "--start-event",
        type=int,
        default=1,
        help="First event number to generate. Default: 1",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=DEFAULT_EVENT_LIMIT,
        help=f"Number of events to send. Default: {DEFAULT_EVENT_LIMIT}",
    )
    return parser.parse_args()


def get_required_env(name: str) -> str:
    """Read one required value from .env and show a clear error if missing."""
    value = os.getenv(name)

    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")

    return value


def build_producer(bootstrap_servers: str) -> KafkaProducer:
    """Create the Kafka producer used to send order events."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=JsonValueSerializer(),
    )


def run_producer(
    producer: KafkaProducer,
    topic: str,
    start_event: int,
    interval: float,
    max_events: int,
) -> None:
    """Generate and send a fixed number of events to Kafka."""
    events_sent = 0

    print("Producer started...")
    print(f"Kafka topic: {topic}")
    print(f"Events to send: {max_events}")

    # Finite test loop instead of `while True`.
    # With defaults, this sends ORD_000001 through ORD_100000 quickly.
    for event_number in range(start_event, start_event + max_events):
        event = generate_order_event(event_number)

        # Send the event and wait for Kafka to confirm it was saved.
        metadata = producer.send(topic, event).get(timeout=10)

        # Flush immediately so events go to Kafka quickly during test runs.
        producer.flush()

        print(
            f"Sent: {event['order_id']} "
            f"(partition={metadata.partition}, offset={metadata.offset})"
        )

        events_sent += 1

        # Commented for speed: this line creates delay between events.
        # Uncomment it later if you want slow, real-time streaming behavior.
        # time.sleep(interval)


def main() -> None:
    """Load settings, create the producer, and start sending events."""
    args = parse_args()

    if args.interval < 0:
        raise ValueError("--interval must be 0 or greater")
    if args.start_event < 1:
        raise ValueError("--start-event must be greater than 0")
    if args.max_events < 1:
        raise ValueError("--max-events must be greater than 0")

    load_dotenv(PROJECT_ROOT / ".env")

    producer: KafkaProducer | None = None
    try:
        topic = get_required_env("KAFKA_TOPIC")
        bootstrap_servers = get_required_env("KAFKA_BOOTSTRAP_SERVERS")
        producer = build_producer(bootstrap_servers)

        run_producer(
            producer=producer,
            topic=topic,
            start_event=args.start_event,
            interval=args.interval,
            max_events=args.max_events,
        )
    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    except KafkaError as exc:
        print(f"Kafka error: {exc}")
        raise
    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    main()
