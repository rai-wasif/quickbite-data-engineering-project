"""
Create the PostgreSQL database connection for QuickBite.

Other files import `engine` from here when they need to use PostgreSQL.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL


PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load database username, password, host, port, and database name from .env.
load_dotenv(PROJECT_ROOT / ".env")


def get_required_env(name: str) -> str:
    """Read one required value from .env and show a clear error if missing."""
    value = os.getenv(name)

    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")

    return value


# Build the PostgreSQL connection URL safely from .env values.
DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=get_required_env("POSTGRES_USER"),
    password=get_required_env("POSTGRES_PASSWORD"),
    host=get_required_env("POSTGRES_HOST"),
    port=int(get_required_env("POSTGRES_PORT")),
    database=get_required_env("POSTGRES_DB"),
)

# pool_pre_ping checks the database connection before using it.
# This helps when Docker containers restart during local development.
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
