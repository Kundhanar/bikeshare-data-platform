import json
from datetime import datetime, timezone

import pytest

from ingestion.events import ValidationError, events_from_feed, parse_status_event

GOOD = {
    "station_id": "abc-123",
    "observed_at": 1_700_000_000,
    "num_bikes_available": 4,
    "num_ebikes_available": 1,
    "num_docks_available": 11,
    "is_renting": 1,
    "is_returning": 1,
    "last_reported": 1_699_999_950,
}


def test_parses_valid_event():
    ev = parse_status_event(json.dumps(GOOD))
    assert ev.station_id == "abc-123"
    assert ev.observed_at == datetime.fromtimestamp(1_700_000_000, tz=timezone.utc)
    assert ev.is_renting is True
    assert ev.num_docks_available == 11


def test_optional_fields_may_be_missing():
    d = {k: v for k, v in GOOD.items() if k not in ("num_ebikes_available", "last_reported")}
    ev = parse_status_event(json.dumps(d))
    assert ev.num_ebikes_available is None
    assert ev.last_reported is None


@pytest.mark.parametrize(
    "patch",
    [
        {"station_id": ""},
        {"station_id": 42},
        {"num_bikes_available": -1},
        {"num_bikes_available": "4"},
        {"num_docks_available": None},
        {"observed_at": True},
        {"is_renting": "yes"},
    ],
)
def test_rejects_bad_events(patch):
    with pytest.raises(ValidationError):
        parse_status_event(json.dumps({**GOOD, **patch}))


@pytest.mark.parametrize("raw", [b"not json", b"[1, 2]", b""])
def test_rejects_non_objects(raw):
    with pytest.raises(ValidationError):
        parse_status_event(raw)


def test_events_from_feed_uses_feed_time_as_event_time():
    feed = {
        "last_updated": 1_700_000_000,
        "ttl": 30,
        "data": {"stations": [{"station_id": "a", "num_bikes_available": 1,
                               "num_docks_available": 2}]},
    }
    [ev] = events_from_feed(feed)
    assert ev["observed_at"] == 1_700_000_000
    assert ev["is_renting"] == 1
