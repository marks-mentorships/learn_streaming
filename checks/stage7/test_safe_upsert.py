from lab import booking_events, check


@check.once
def get_got():
    check.run("safe_upsert")
    return check.query("safe_upsert", "SELECT booking_id, status FROM booking_status")


def test_one_row_per_booking():
    got = get_got()
    assert len(got) == 200, f"booking_status should have 200 rows, it has {len(got)}"


def test_newest_event_wins():
    got = get_got()
    want = {e["booking_id"]: e["event_type"] for e in sorted(booking_events(), key=lambda e: e["event_time"])}
    wrong = sorted(b for b, status in got if status != want[b])
    assert not wrong, f"{len(wrong)} bookings have an old status: {wrong}"
