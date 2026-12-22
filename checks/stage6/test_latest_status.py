from collections import Counter
from datetime import datetime

from lab import booking_events, check

CLEAN = booking_events(duplicates=False)


@check.once
def get_ran():
    check.run("latest_status")


def test_one_row_per_booking():
    get_ran()
    rows, bookings = check.query("latest_status", "SELECT count(*), count(DISTINCT booking_id) FROM booking_status")[0]
    assert (rows, bookings) == (200, 200), f"booking_status has {rows} rows for {bookings} bookings. It should have 200 for 200"


def test_status_is_the_newest():
    get_ran()
    want = {e["booking_id"]: (e["event_type"], datetime.fromisoformat(e["event_time"]).replace(tzinfo=None), e["city"], e["amount"])
            for e in sorted(CLEAN, key=lambda e: e["event_time"])}
    got = {b: rest for b, *rest in check.query("latest_status", "SELECT booking_id, status, updated_at, city, amount FROM booking_status")}
    wrong = sorted(b for b in want if tuple(got.get(b, ())) != want[b])
    assert not wrong, f"booking_status does not hold the newest event for {len(wrong)} bookings, for example {wrong[0]}"


def test_revenue_counts_each_payment_once():
    get_ran()
    want = Counter()
    for e in CLEAN:
        if e["event_type"] == "booking_paid":
            want[e["city"]] += e["amount"]
    got = {c: int(r) for c, r in check.query("latest_status", "SELECT city, revenue FROM city_revenue")}
    wrong = sorted(c for c in want if got.get(c) != want[c])
    assert not wrong, f"the revenue is wrong for {', '.join(wrong)}"
