"""Snapshot the GBFS station_information feed into raw.station_information_snapshots.

Each run appends one JSON snapshot. Keeping history (instead of overwriting)
means station renames or capacity changes can be tracked later (SCD type 2).

Usage:
    python -m ingestion.station_info
"""
import json
import logging

import requests

from ingestion.config import GBFS_BASE_URL

log = logging.getLogger(__name__)


def fetch_station_information() -> dict:
    resp = requests.get(f"{GBFS_BASE_URL}/station_information.json", timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("data", {}).get("stations"):
        raise ValueError("station_information feed has no stations")
    return payload


def snapshot_station_information() -> int:
    from ingestion.db import connect

    payload = fetch_station_information()
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO raw.station_information_snapshots (payload, feed_last_updated) "
                "VALUES (%s::jsonb, to_timestamp(%s))",
                (json.dumps(payload), payload.get("last_updated")),
            )
    finally:
        conn.close()
    count = len(payload["data"]["stations"])
    log.info("Stored snapshot with %s stations", count)
    return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    snapshot_station_information()
