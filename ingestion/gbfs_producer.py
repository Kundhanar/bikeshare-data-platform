"""Poll the live GBFS station_status feed and publish one event per station.

Local stand-in for a Pub/Sub publisher. Messages are keyed by station_id, so
all events for a station land in the same partition and stay in order.

Usage:
    python -m ingestion.gbfs_producer
"""
import json
import logging
import signal
import time

import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from ingestion.config import (
    GBFS_BASE_URL,
    KAFKA_BOOTSTRAP,
    TOPIC_STATION_STATUS,
    TOPIC_STATION_STATUS_DLQ,
)
from ingestion.events import events_from_feed

log = logging.getLogger(__name__)
_running = True


def _stop(*_):
    global _running
    _running = False


def ensure_topics() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    existing = set(admin.list_topics(timeout=10).topics)
    new = [
        NewTopic(t, num_partitions=3, replication_factor=1)
        for t in (TOPIC_STATION_STATUS, TOPIC_STATION_STATUS_DLQ)
        if t not in existing
    ]
    for topic, fut in admin.create_topics(new).items() if new else []:
        fut.result()
        log.info("Created topic %s", topic)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    ensure_topics()

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "enable.idempotence": True,  # no duplicates from producer retries
            "linger.ms": 50,
            "compression.type": "zstd",
        }
    )
    url = f"{GBFS_BASE_URL}/station_status.json"
    last_updated = None
    backoff = 5

    while _running:
        try:
            feed = requests.get(url, timeout=15).json()
        except (requests.RequestException, ValueError) as exc:
            log.warning("Feed fetch failed (%s); retrying in %ss", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 120)
            continue
        backoff = 5

        if feed.get("last_updated") != last_updated:
            events = events_from_feed(feed)
            for ev in events:
                producer.produce(
                    TOPIC_STATION_STATUS,
                    key=str(ev["station_id"]),
                    value=json.dumps(ev).encode(),
                )
                producer.poll(0)
            producer.flush(30)
            last_updated = feed.get("last_updated")
            log.info("Published %s events (feed time %s)", len(events), last_updated)

        time.sleep(max(int(feed.get("ttl", 30) or 30), 10))

    producer.flush(30)


if __name__ == "__main__":
    main()
