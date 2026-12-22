from collections import Counter

from lab import booking_events, check


def test_counts():
    want = Counter(e["event_type"] for e in booking_events(duplicates=False)[:100])
    got = check.run("first_consumer").report.get("counts")
    assert got == want, f"the counts are not right yet: {got}"
