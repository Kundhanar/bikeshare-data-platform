"""Consume station-status events, store them and maintain 5-minute aggregates.

Local stand-in for a Dataflow (Apache Beam) streaming job.

Delivery guarantee: at-least-once from Kafka + idempotent writes
(ON CONFLICT on natural keys) = effectively-once results in the warehouse.
Offsets are committed only after the database transaction commits.

Usage:
    python -m ingestion.gbfs_consumer
"""
import logging
import signal
import time
from datetime import timedelta

from confluent_kafka import Consumer, Producer
from psycopg2.extras import execute_values

from ingestion.config import (
    ALLOWED_LATENESS_MINUTES,
    KAFKA_BOOTSTRAP,
    TOPIC_STATION_STATUS,
    TOPIC_STATION_STATUS_DLQ,
    WINDOW_MINUTES,
)
from ingestion.db import connect
from ingestion.events import ValidationError, parse_status_event
from ingestion.windowing import WindowTracker

log = logging.getLogger(__name__)
_running = True

INSERT_EVENTS = """
INSERT INTO raw.station_status_events (
    station_id, observed_at, num_bikes_available, num_ebikes_available,
    num_docks_available, is_renting, is_returning, last_reported
) VALUES %s
ON CONFLICT (station_id, observed_at) DO NOTHING
"""

INSERT_DEAD = """
INSERT INTO raw.dead_letter (topic, partition, "offset", payload, error) VALUES %s
"""

UPSERT_WINDOW = """
INSERT INTO stream.station_status_5min (
    station_id, window_start, window_end, samples,
    avg_bikes, min_bikes, avg_docks, min_docks,
    pct_time_empty, pct_time_full, computed_at
)
SELECT
    station_id, %(ws)s, %(we)s, count(*),
    avg(num_bikes_available), min(num_bikes_available),
    avg(num_docks_available), min(num_docks_available),
    avg((num_bikes_available = 0)::int), avg((num_docks_available = 0)::int),
    now()
FROM raw.station_status_events
WHERE observed_at >= %(ws)s AND observed_at < %(we)s AND is_renting
GROUP BY station_id
ON CONFLICT (station_id, window_start) DO UPDATE SET
    samples = EXCLUDED.samples,
    avg_bikes = EXCLUDED.avg_bikes,
    min_bikes = EXCLUDED.min_bikes,
    avg_docks = EXCLUDED.avg_docks,
    min_docks = EXCLUDED.min_docks,
    pct_time_empty = EXCLUDED.pct_time_empty,
    pct_time_full = EXCLUDED.pct_time_full,
    computed_at = EXCLUDED.computed_at
"""


def _stop(*_):
    global _running
    _running = False


def write_batch(conn, events, dead, windows, size):
    with conn, conn.cursor() as cur:
        if events:
            execute_values(cur, INSERT_EVENTS, [e.as_row() for e in events])
        if dead:
            execute_values(cur, INSERT_DEAD, dead)
        for ws in windows:
            cur.execute(UPSERT_WINDOW, {"ws": ws, "we": ws + size})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    size = timedelta(minutes=WINDOW_MINUTES)
    tracker = WindowTracker(size, timedelta(minutes=ALLOWED_LATENESS_MINUTES))
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "station-status-consumer",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    dlq = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    consumer.subscribe([TOPIC_STATION_STATUS])
    conn = connect()

    try:
        while _running:
            msgs = consumer.consume(num_messages=1000, timeout=1.0)
            events, dead = [], []
            for m in msgs:
                if m.error():
                    log.error("Kafka error: %s", m.error())
                    continue
                try:
                    ev = parse_status_event(m.value())
                except ValidationError as exc:
                    payload = (m.value() or b"").decode("utf-8", "replace")
                    dead.append((m.topic(), m.partition(), m.offset(), payload, str(exc)))
                    dlq.produce(TOPIC_STATION_STATUS_DLQ, value=m.value(), key=m.key())
                    continue
                events.append(ev)
                tracker.observe(ev.observed_at)

            windows = tracker.pop_ready()
            if not (msgs or windows):
                continue

            for attempt in range(1, 4):
                try:
                    write_batch(conn, events, dead, windows, size)
                    break
                except Exception:  # noqa: BLE001 - reconnect and retry on DB errors
                    log.exception("DB write failed (attempt %s)", attempt)
                    time.sleep(2 * attempt)
                    conn.close()
                    conn = connect()
            else:
                raise RuntimeError("Giving up after 3 failed DB writes")

            dlq.flush(10)
            if msgs:
                consumer.commit(asynchronous=False)  # only after the DB commit
            if events or dead or windows:
                log.info(
                    "events=%s dead=%s windows_closed=%s late_total=%s",
                    len(events), len(dead), len(windows), tracker.late_events,
                )
    finally:
        remaining = tracker.pop_all()
        if remaining:
            write_batch(conn, [], [], remaining, size)
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
