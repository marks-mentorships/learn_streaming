from exercises.stage8.watermark import run_windows
from lab import booking_events


def small(*times):
    return [{"event_id": f"e{i}", "event_time": f"2026-03-02T{t}:00Z"} for i, t in enumerate(times, 1)]


def run(events, minutes, allowed):
    closed, late = run_windows(events, minutes, allowed)
    return {f"{s:%H:%M}": n for s, n in sorted(closed.items())}, late


def test_late_event_is_caught():
    # 09:16 moves the watermark to 09:16 and closes 09:00-09:15, so 09:14 comes too late
    got = run(small("09:01", "09:16", "09:14", "09:20"), 15, 0)
    assert got == ({"09:00": 1, "09:15": 2}, ["e3"]), f"with no allowed lateness, found {got}"


def test_allowed_lateness_waits():
    got = run(small("09:01", "09:16", "09:14", "09:20"), 15, 5)
    assert got == ({"09:00": 2, "09:15": 2}, []), f"with 5 minutes allowed, e3 is in time. Found {got}"


def test_watermark_never_goes_back():
    # 09:31 sets the watermark to 09:31. The late 09:02 must not pull it back, so 09:05 is late as well
    got = run(small("09:31", "09:02", "09:05"), 15, 0)
    assert got == ({"09:30": 1}, ["e2", "e3"]), f"the watermark moved back. Found {got}"


def test_window_closes_exactly_at_its_end():
    got = run(small("09:01", "09:20", "09:14"), 15, 5)
    assert got == ({"09:00": 1, "09:15": 1}, ["e3"]), f"a window whose end equals the watermark is closed. Found {got}"


def test_booking_events():
    late = {allowed: len(run_windows(booking_events(duplicates=False), 15, allowed)[1]) for allowed in (0, 5, 30)}
    assert late == {0: 20, 5: 10, 30: 0}, f"late events per allowed lateness: {late}"
