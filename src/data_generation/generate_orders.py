"""
Generate fake QuickBite food delivery order files.

Default output:
  - data/sample_events/orders.csv
  - data/sample_events/orders.jsonl

Run from the project root:
  python src/data_generation/generate_orders.py

Generate a larger stress-test file:
  python src/data_generation/generate_orders.py --rows 1000000
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from pathlib import Path


DEFAULT_ROW_COUNT = 100_000
DEFAULT_SEED = 42

PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = PROJECT_ROOT / "data" / "sample_events"
CSV_OUTPUT_PATH = OUTPUT_DIR / "orders.csv"
JSONL_OUTPUT_PATH = OUTPUT_DIR / "orders.jsonl"

# Allow this file to be run directly from the project root:
#   python src/data_generation/generate_orders.py
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_generation.generator import CSV_COLUMNS, generate_order_event


def parse_args() -> argparse.Namespace:
    """Read command-line settings for row count and random seed."""
    parser = argparse.ArgumentParser(
        description="Generate synthetic QuickBite order event files."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=DEFAULT_ROW_COUNT,
        help=f"Number of orders to generate. Default: {DEFAULT_ROW_COUNT}",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"Random seed for repeatable output. Default: {DEFAULT_SEED}",
    )
    return parser.parse_args()


def write_orders(row_count: int) -> None:
    """Create fake orders and write them to CSV and JSONL files."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    with CSV_OUTPUT_PATH.open("w", newline="", encoding="utf-8") as csv_file:
        with JSONL_OUTPUT_PATH.open("w", encoding="utf-8") as jsonl_file:
            writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
            writer.writeheader()

            for event_number in range(1, row_count + 1):
                order = generate_order_event(event_number)
                writer.writerow(order)
                # JSONL means one JSON object per line. This is useful for
                # streaming-style testing.
                jsonl_file.write(json.dumps(order, ensure_ascii=False) + "\n")


def main() -> None:
    """Run the file generator."""
    args = parse_args()

    if args.rows < 1:
        raise ValueError("--rows must be greater than 0")

    random.seed(args.seed)
    write_orders(args.rows)

    print(f"{args.rows} synthetic orders generated.")
    print(CSV_OUTPUT_PATH)
    print(JSONL_OUTPUT_PATH)


if __name__ == "__main__":
    main()
