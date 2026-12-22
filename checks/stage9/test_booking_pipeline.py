from collections import Counter

from lab import booking_events, broker, check
from lab.events import BAD_BYTES

ID = "booking_pipeline"


@check.once
def get_ran():
    check.run(ID, crash="before_commit:3")
    stored = check.query(ID, "SELECT count(*) FROM events")[0][0]
    bookmark = sum(broker.committed("booking-pipeline").values())
    check.run(ID, fresh=False)
    return stored, bookmark


def test_events_are_stored_once():
    get_ran()
    rows = check.query(ID, "SELECT event_id, booking_id, amount FROM events")
    want = {(e["event_id"], e["booking_id"], e["amount"]) for e in booking_events()}
    assert len(rows) == 373, f"events should hold 373 rows, it holds {len(rows)}"
    assert set(rows) == want, "some rows in events do not match their event"


def test_window_revenue():
    get_ran()
    want = Counter()
    for e in booking_events(duplicates=False):
        if e["event_type"] == "booking_paid":
            want[f"{e['event_time'][11:13]}:{int(e['event_time'][14:16]) // 30 * 30:02d}"] += e["amount"]
    got = {f"{w:%H:%M}": r for w, r in check.query(ID, "SELECT window_start, revenue FROM window_revenue")}
    assert got == dict(want), f"the revenue is wrong for {sorted(w for w in set(want) | set(got) if got.get(w) != want.get(w))}"


def test_dead_letter_queue():
    get_ran()
    dlq = broker.records("booking-pipeline.dlq")
    assert {m.value() for m in dlq} == set(BAD_BYTES), f"booking-pipeline.dlq should hold the 3 bad messages, it holds {len(dlq)} (a repeat after the crash is fine)"
    assert all(dict(m.headers() or []).get("error") for m in dlq), "each message in the dlq needs a header called error"


def test_the_bookmark_moves_last():
    stored, bookmark = get_ran()
    assert stored > 100, f"at the crash in the 3rd batch, events held only {stored} rows. Write to DuckDB before crash_point"
    assert bookmark == 100, f"at the crash in the 3rd batch, 2 batches (100 messages) should be committed, found {bookmark}"


def test_offsets_are_committed():
    get_ran()
    got = {p: o for (_, p), o in broker.committed("booking-pipeline").items()}
    want = broker.ends("booking-pipeline")
    assert got == want, f"the group should have committed up to the end {want}, found {got}"
