"""
Reusable synthetic order event generator for QuickBite.

This file contains the shared fake-order logic used by:
  - src/data_generation/generate_orders.py
  - src/producer/order_event_producer.py

Keeping this logic in one file means CSV/JSONL data and Kafka events use the
same fields and same data rules.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta


# Field order for CSV files and for easy schema reference.
CSV_COLUMNS = [
    "event_id",
    "order_id",
    "customer_id",
    "restaurant_id",
    "rider_id",
    "city",
    "food_category",
    "payment_method",
    "order_amount",
    "delivery_fee",
    "order_status",
    "order_time",
    "accepted_time",
    "pickup_time",
    "delivered_time",
    "rating",
]

CITIES = [
    "Lahore",
    "Karachi",
    "Islamabad",
    "Rawalpindi",
    "Faisalabad",
    "Multan",
    "Peshawar",
]

FOOD_CATEGORIES = [
    "Pizza",
    "Burger",
    "Biryani",
    "Chinese",
    "BBQ",
    "Fast Food",
    "Dessert",
    "Healthy",
    "Traditional",
]

PAYMENT_METHODS = ["Cash", "Card", "Wallet"]
ORDER_STATUSES = ["Delivered", "Cancelled", "Refunded"]

# Weighted choices make the fake data look more realistic.
# Example: most orders should be Delivered, fewer should be Cancelled/Refunded.
PAYMENT_WEIGHTS = [0.45, 0.35, 0.20]
STATUS_WEIGHTS = [0.88, 0.09, 0.03]
RATING_WEIGHTS = [2, 4, 10, 34, 50]


def format_time(value: datetime | None) -> str:
    """Return time as HH:MM, or blank if that step did not happen."""
    if value is None:
        return ""

    return value.strftime("%H:%M")


def generate_order_event(event_number: int) -> dict[str, str | int]:
    """
    Create one synthetic order event.

    Args:
        event_number: Number used to create event_id and order_id.

    Returns:
        One order event as a dictionary.
    """
    # Pick a random order time during July 2026.
    order_time = datetime(2026, 7, 1) + timedelta(
        minutes=random.randint(0, 30 * 24 * 60)
    )
    order_status = random.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS, k=1)[0]

    accepted_time: datetime | None = None
    pickup_time: datetime | None = None
    delivered_time: datetime | None = None
    rating: int | str = ""

    # Delivered orders have all delivery times and a customer rating.
    if order_status == "Delivered":
        accepted_time = order_time + timedelta(minutes=random.randint(1, 8))
        pickup_time = accepted_time + timedelta(minutes=random.randint(8, 25))
        delivered_time = pickup_time + timedelta(minutes=random.randint(10, 40))
        rating = random.choices([1, 2, 3, 4, 5], weights=RATING_WEIGHTS, k=1)[0]

    # Refunded orders reached pickup, but were not delivered successfully.
    elif order_status == "Refunded":
        accepted_time = order_time + timedelta(minutes=random.randint(1, 8))
        pickup_time = accepted_time + timedelta(minutes=random.randint(8, 25))

    return {
        "event_id": f"EVT_{event_number:06d}",
        "order_id": f"ORD_{event_number:06d}",
        "customer_id": f"CUS_{random.randint(1, 8000):04d}",
        "restaurant_id": f"RES_{random.randint(1, 500):03d}",
        "rider_id": f"RID_{random.randint(1, 1200):03d}",
        "city": random.choice(CITIES),
        "food_category": random.choice(FOOD_CATEGORIES),
        "payment_method": random.choices(
            PAYMENT_METHODS,
            weights=PAYMENT_WEIGHTS,
            k=1,
        )[0],
        "order_amount": random.randrange(350, 5001, 50),
        "delivery_fee": random.choice([80, 100, 120, 150, 180, 200]),
        "order_status": order_status,
        "order_time": order_time.strftime("%Y-%m-%d %H:%M"),
        "accepted_time": format_time(accepted_time),
        "pickup_time": format_time(pickup_time),
        "delivered_time": format_time(delivered_time),
        "rating": rating,
    }
