from datetime import datetime

from lab import booking_events, check


@check.once
def get_got():
    check.run("safe_upsert")
    return check.query("safe_upsert", "SELECT booking_id, status, updated_at FROM booking_status")


def newest():
    return {e["booking_id"]: e for e in sorted(booking_events(), key=lambda e: e["event_time"])}


def test_one_row_per_booking():
    got = get_got()
    assert len(got) == 200, f"booking_status should have 200 rows, it has {len(got)}"


def test_newest_event_wins():
    got = get_got()
    wrong = sorted(b for b, status, _ in got if status != newest()[b]["event_type"])
    assert not wrong, f"{len(wrong)} bookings have an old status: {wrong}"


def test_updated_at_moves_with_the_status():
    got = get_got()
    want = {b: datetime.fromisoformat(e["event_time"]).replace(tzinfo=None) for b, e in newest().items()}
    wrong = sorted(b for b, _, updated_at in got if updated_at != want[b])
    assert not wrong, f"updated_at is not the time of the newest event for {len(wrong)} bookings, for example {wrong[0]}"
