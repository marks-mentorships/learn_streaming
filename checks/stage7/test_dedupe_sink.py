from lab import booking_events, check


@check.once
def get_rows():
    check.run("dedupe_sink", crash="after_write:2")
    check.run("dedupe_sink", fresh=False)
    return check.query("dedupe_sink", "SELECT event_id, booking_id, amount FROM events")


def test_each_event_is_stored_once():
    rows = get_rows()
    ids = {r[0] for r in rows}
    assert len(rows) == len(ids), f"events holds {len(rows)} rows for {len(ids)} different events"


def test_no_event_is_missing():
    rows = get_rows()
    want = {(e["event_id"], e["booking_id"], e["amount"]) for e in booking_events()}
    assert set(rows) == want, f"events should hold 373 events, {len(want - set(rows))} are missing or wrong"
