"""Schema and validation for station-status stream events.

Kept free of Kafka/DB imports so it can be unit tested in isolation.
"""
import json
from dataclasses import dataclass
from datetime import datetime, timezone


class ValidationError(ValueError):
    """Event failed schema validation; it goes to the dead-letter queue."""


@dataclass(frozen=True)
class StationStatusEvent:
    station_id: str
    observed_at: datetime  # when the feed was published (event time)
    num_bikes_available: int
    num_ebikes_available: int | None
    num_docks_available: int
    is_renting: bool
    is_returning: bool
    last_reported: datetime | None  # when the station itself last checked in

    def as_row(self) -> tuple:
        return (
            self.station_id,
            self.observed_at,
            self.num_bikes_available,
            self.num_ebikes_available,
            self.num_docks_available,
            self.is_renting,
            self.is_returning,
            self.last_reported,
        )


def _int(d: dict, key: str, *, optional: bool = False, minimum: int | None = 0) -> int | None:
    value = d.get(key)
    if value is None:
        if optional:
            return None
        raise ValidationError(f"missing field: {key}")
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError(f"{key} must be an integer, got {value!r}")
    if minimum is not None and value < minimum:
        raise ValidationError(f"{key} must be >= {minimum}, got {value}")
    return value


def _flag(d: dict, key: str) -> bool:
    value = d.get(key, True)
    if value not in (0, 1, True, False):
        raise ValidationError(f"{key} must be a boolean or 0/1, got {value!r}")
    return bool(value)


def _ts(epoch: int | None) -> datetime | None:
    return None if epoch is None else datetime.fromtimestamp(epoch, tz=timezone.utc)


def parse_status_event(raw: bytes | str) -> StationStatusEvent:
    try:
        d = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"invalid JSON: {exc}") from exc
    if not isinstance(d, dict):
        raise ValidationError("event must be a JSON object")

    station_id = d.get("station_id")
    if not isinstance(station_id, str) or not station_id.strip():
        raise ValidationError("station_id must be a non-empty string")

    return StationStatusEvent(
        station_id=station_id,
        observed_at=_ts(_int(d, "observed_at", minimum=1)),
        num_bikes_available=_int(d, "num_bikes_available"),
        num_ebikes_available=_int(d, "num_ebikes_available", optional=True),
        num_docks_available=_int(d, "num_docks_available"),
        is_renting=_flag(d, "is_renting"),
        is_returning=_flag(d, "is_returning"),
        last_reported=_ts(_int(d, "last_reported", optional=True, minimum=1)),
    )


def events_from_feed(feed: dict) -> list[dict]:
    """Flatten one GBFS station_status payload into per-station events."""
    observed_at = feed["last_updated"]
    events = []
    for s in feed["data"]["stations"]:
        events.append(
            {
                "station_id": s.get("station_id"),
                "observed_at": observed_at,
                "num_bikes_available": s.get("num_bikes_available"),
                "num_ebikes_available": s.get("num_ebikes_available"),
                "num_docks_available": s.get("num_docks_available"),
                "is_renting": s.get("is_renting", 1),
                "is_returning": s.get("is_returning", 1),
                "last_reported": s.get("last_reported"),
            }
        )
    return events
