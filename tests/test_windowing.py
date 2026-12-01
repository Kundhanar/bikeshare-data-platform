from datetime import datetime, timedelta, timezone

from ingestion.windowing import WindowTracker, window_start

FIVE = timedelta(minutes=5)
TWO = timedelta(minutes=2)


def t(h, m, s=0):
    return datetime(2024, 6, 1, h, m, s, tzinfo=timezone.utc)


def test_window_start_floors_to_window():
    assert window_start(t(10, 7, 30), FIVE) == t(10, 5)
    assert window_start(t(10, 5), FIVE) == t(10, 5)


def test_window_closes_only_after_watermark_passes():
    tr = WindowTracker(FIVE, TWO)
    tr.observe(t(10, 1))
    tr.observe(t(10, 6))  # watermark 10:04, window 10:00-10:05 still open
    assert tr.pop_ready() == []
    tr.observe(t(10, 7, 1))  # watermark 10:05:01 -> closes 10:00 window
    assert tr.pop_ready() == [t(10, 0)]
    assert tr.pop_ready() == []  # not returned twice


def test_late_event_schedules_recompute_instead_of_dropping():
    tr = WindowTracker(FIVE, TWO)
    tr.observe(t(10, 1))
    tr.observe(t(10, 20))
    assert tr.pop_ready() == [t(10, 0)]
    tr.observe(t(10, 3))  # arrives after its window closed
    assert tr.late_events == 1
    assert tr.pop_ready() == [t(10, 0)]


def test_out_of_order_within_lateness_is_not_late():
    tr = WindowTracker(FIVE, TWO)
    tr.observe(t(10, 6))  # watermark 10:04
    tr.observe(t(10, 4, 30))  # earlier, but window 10:00 not closed yet
    assert tr.late_events == 0


def test_watermark_never_moves_backwards():
    tr = WindowTracker(FIVE, TWO)
    tr.observe(t(10, 10))
    tr.observe(t(10, 1))
    assert tr.watermark == t(10, 8)


def test_pop_all_flushes_open_windows():
    tr = WindowTracker(FIVE, TWO)
    tr.observe(t(10, 1))
    tr.observe(t(10, 6))
    assert tr.pop_all() == [t(10, 0), t(10, 5)]
