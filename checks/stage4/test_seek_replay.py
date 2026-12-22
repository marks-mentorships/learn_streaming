from lab import booking_events, check


def test_five_events_from_offset_40():
    partition_1 = booking_events(duplicates=False)[1::3]
    want = [e["event_id"] for e in partition_1[40:45]]
    got = check.run("seek_replay").report.get("event_ids")
    assert got == want, f"these are not the messages at partition 1, offsets 40 to 44: {got}"
