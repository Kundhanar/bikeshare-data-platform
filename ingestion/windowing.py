"""Event-time tumbling windows with a watermark.

The tracker only decides *which* windows are ready. The aggregates are
recomputed in SQL from the deduplicated raw events table, so:
- a crash and replay can't produce a half-counted window, and
- late events trigger a recompute of their window instead of being lost.
"""
from datetime import datetime, timedelta, timezone

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def window_start(ts: datetime, size: timedelta) -> datetime:
    """Floor a timestamp to the start of its tumbling window."""
    offset = (ts - EPOCH) // size
    return EPOCH + offset * size


class WindowTracker:
    def __init__(self, size: timedelta, allowed_lateness: timedelta):
        self.size = size
        self.allowed_lateness = allowed_lateness
        self.watermark: datetime | None = None
        self.late_events = 0
        self._open: set[datetime] = set()
        self._recompute: set[datetime] = set()

    def observe(self, event_time: datetime) -> None:
        ws = window_start(event_time, self.size)
        if self.watermark is not None and ws + self.size <= self.watermark:
            # Window already closed: count it and schedule a recompute.
            self.late_events += 1
            self._recompute.add(ws)
        else:
            self._open.add(ws)

        candidate = event_time - self.allowed_lateness
        if self.watermark is None or candidate > self.watermark:
            self.watermark = candidate

    def pop_ready(self) -> list[datetime]:
        """Window starts that are closed (or need a recompute)."""
        if self.watermark is None:
            return []
        closed = {ws for ws in self._open if ws + self.size <= self.watermark}
        self._open -= closed
        ready = closed | self._recompute
        self._recompute.clear()
        return sorted(ready)

    def pop_all(self) -> list[datetime]:
        """Flush everything, e.g. on shutdown."""
        ready = self._open | self._recompute
        self._open.clear()
        self._recompute.clear()
        return sorted(ready)
