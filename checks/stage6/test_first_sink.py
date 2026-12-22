from datetime import datetime

from lab import booking_events, check


@check.once
def get_rows():
    check.run("first_sink")
    return check.query("first_sink", "SELECT event_id, event_type, booking_id, city, amount, event_time FROM raw_events")


def test_one_row_per_message():
    rows = get_rows()
    assert len(rows) == 392, f"the topic holds 392 messages, raw_events holds {len(rows)} rows"


def test_values():
    rows = get_rows()
    want = [(e["event_id"], e["event_type"], e["booking_id"], e["city"], e["amount"],
             datetime.fromisoformat(e["event_time"]).replace(tzinfo=None)) for e in booking_events()]
    wrong = set(rows) ^ set(want)
    assert not wrong, f"some rows do not match their event, for example {sorted(wrong)[0]}"
