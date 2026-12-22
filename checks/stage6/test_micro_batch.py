from lab import broker, check


@check.once
def get_rows():
    check.run("micro_batch")
    return check.query("micro_batch", "SELECT kafka_partition, kafka_offset, event_id, booking_id, amount FROM raw_events")


def test_every_message_has_a_row_with_its_address():
    rows = get_rows()
    messages = broker.records("micro-batch")
    want = {(m.partition(), m.offset(), e["event_id"], e["booking_id"], e["amount"])
            for m, e in zip(messages, check.decode(messages))}
    assert len(rows) == 392, f"the topic holds 392 messages, raw_events holds {len(rows)} rows"
    assert set(rows) == want, "some rows do not match the message at their partition and offset"


def test_offsets_are_committed():
    get_rows()
    got = {p: o for (_, p), o in broker.committed("micro-batch").items()}
    want = broker.ends("micro-batch")
    assert got == want, f"the group should have committed up to the end {want}, found {got}"
