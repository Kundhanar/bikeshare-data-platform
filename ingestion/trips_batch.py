"""Batch ingestion of monthly Citi Bike trip files into raw.trips.

Design points worth talking about:
- Idempotent: each month lives in its own Postgres partition, which is
  truncated and reloaded inside one transaction. Re-running a month never
  duplicates rows, and a failed run leaves the old data untouched.
- Schema check: the CSV header is validated before loading, so a change in
  the upstream file format fails loudly instead of loading garbage.
- Raw stays raw: every column is loaded as text; typing happens in dbt.

Usage:
    python -m ingestion.trips_batch --month 2024-01
"""
import argparse
import io
import logging
import zipfile
from datetime import date
from pathlib import Path

from ingestion.config import DATA_DIR, TRIPDATA_BASE_URL

log = logging.getLogger(__name__)

EXPECTED_COLUMNS = (
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
)


class SchemaMismatch(ValueError):
    """The source file's columns don't match what the pipeline expects."""


def parse_month(value: str) -> date:
    year, month = value.split("-")
    return date(int(year), int(month), 1)


def next_month(month: date) -> date:
    return date(month.year + (month.month == 12), month.month % 12 + 1, 1)


def partition_name(month: date) -> str:
    return f"trips_{month:%Y%m}"


def candidate_urls(month: date) -> list[str]:
    """Citi Bike has used both naming styles over the years."""
    ym = f"{month:%Y%m}"
    return [
        f"{TRIPDATA_BASE_URL}/{ym}-citibike-tripdata.zip",
        f"{TRIPDATA_BASE_URL}/{ym}-citibike-tripdata.csv.zip",
    ]


def parse_header(line: str) -> list[str]:
    cols = [c.strip().strip('"') for c in line.strip().lstrip("﻿").split(",")]
    missing = set(EXPECTED_COLUMNS) - set(cols)
    unknown = set(cols) - set(EXPECTED_COLUMNS)
    if missing or unknown:
        raise SchemaMismatch(f"missing={sorted(missing)} unknown={sorted(unknown)}")
    return cols


def csv_members(zf: zipfile.ZipFile) -> list[str]:
    return sorted(
        n for n in zf.namelist()
        if n.lower().endswith(".csv") and not n.startswith("__MACOSX")
    )


def download_month(month: date, data_dir: Path = DATA_DIR) -> Path:
    """Download the month's zip once; later runs reuse the local copy."""
    import requests

    dest = data_dir / "raw" / f"{month:%Y%m}-citibike-tripdata.zip"
    if dest.exists() and zipfile.is_zipfile(dest):
        log.info("Using cached %s", dest)
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)

    for url in candidate_urls(month):
        resp = requests.get(url, stream=True, timeout=120)
        if resp.status_code in (403, 404):
            continue
        resp.raise_for_status()
        tmp = dest.with_suffix(".part")
        with open(tmp, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                fh.write(chunk)
        tmp.rename(dest)  # atomic: no half-written zips left behind
        log.info("Downloaded %s", url)
        return dest
    raise FileNotFoundError(f"No trip file found for {month:%Y-%m}")


def load_month(conn, month: date, zip_path: Path) -> int:
    """Replace the month's partition with the contents of zip_path."""
    from psycopg2 import sql

    part = sql.Identifier("raw", partition_name(month))
    cols = sql.SQL(", ").join(map(sql.Identifier, EXPECTED_COLUMNS))
    total = 0

    with conn, conn.cursor() as cur:  # one transaction: all or nothing
        cur.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS {} PARTITION OF raw.trips "
                "FOR VALUES FROM (%s) TO (%s)"
            ).format(part),
            (month, next_month(month)),
        )
        cur.execute(sql.SQL("TRUNCATE {}").format(part))
        cur.execute(
            "CREATE TEMP TABLE tmp_trips (LIKE raw.trips_landing) ON COMMIT DROP"
        )

        with zipfile.ZipFile(zip_path) as zf:
            members = csv_members(zf)
            if not members:
                raise FileNotFoundError(f"No CSV inside {zip_path}")
            for name in members:
                with zf.open(name) as raw:
                    text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
                    file_cols = parse_header(text.readline())
                    copy = sql.SQL("COPY tmp_trips ({}) FROM STDIN WITH (FORMAT csv)").format(
                        sql.SQL(", ").join(map(sql.Identifier, file_cols))
                    )
                    cur.copy_expert(copy.as_string(cur), text)

                cur.execute(
                    sql.SQL(
                        "INSERT INTO raw.trips ({cols}, _source_month, _source_file) "
                        "SELECT {cols}, %s, %s FROM tmp_trips"
                    ).format(cols=cols),
                    (month, name),
                )
                log.info("Loaded %s rows from %s", cur.rowcount, name)
                total += cur.rowcount
                cur.execute("TRUNCATE tmp_trips")
    return total


def run_month(month: date) -> int:
    from ingestion.db import connect

    zip_path = download_month(month)
    conn = connect()
    try:
        rows = load_month(conn, month, zip_path)
    finally:
        conn.close()
    log.info("Month %s: %s rows loaded", f"{month:%Y-%m}", rows)
    return rows


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True, help="YYYY-MM, e.g. 2024-01")
    args = parser.parse_args()
    run_month(parse_month(args.month))


if __name__ == "__main__":
    main()
