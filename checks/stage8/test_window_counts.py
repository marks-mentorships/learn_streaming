from exercises.stage8.window_counts import window_counts
from lab import booking_events

EVENTS = booking_events(duplicates=False)


def by_clock(minutes, field):
    return {f"{start:%H:%M}": n for start, n in sorted(window_counts(EVENTS, minutes, field).items())}


def test_event_time():
    got = by_clock(30, "event_time")
    assert got == {"09:00": 73, "09:30": 91, "10:00": 96, "10:30": 95, "11:00": 18}, f"by event_time, found {got}"


def test_received_at():
    got = by_clock(30, "received_at")
    assert got == {"09:00": 72, "09:30": 90, "10:00": 94, "10:30": 96, "11:00": 21}, f"by received_at, found {got}"


def test_other_window_size():
    got = by_clock(60, "event_time")
    assert got == {"09:00": 164, "10:00": 191, "11:00": 18}, f"with 60-minute windows, found {got}"
