"""Warehouse connection helper."""
import psycopg2

from ingestion.config import WAREHOUSE


def connect():
    """Open a new connection to the Postgres warehouse."""
    return psycopg2.connect(**WAREHOUSE)
