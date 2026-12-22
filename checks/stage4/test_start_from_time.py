from lab import booking_events, check


def test_only_messages_since_ten():
    want = sum(e["received_at"] >= "2026-03-02T10:00:00Z" for e in booking_events(duplicates=False))
    ran = check.run("start_from_time")
    got = ran.report.get("total")
    assert got == want, f"you read {got} messages and the oldest is from {ran.report.get('oldest')}. Start at 10:00, not before"
