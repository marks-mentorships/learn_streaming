from lab import broker, check


@check.once
def get_rows():
    check.run("offsets_in_sink", crash="after_rows:3")
    after_crash = check.query("offsets_in_sink", "SELECT count(*) FROM deliveries")[0][0]
    check.run("offsets_in_sink", fresh=False)
    check.run("offsets_in_sink", fresh=False)
    return check.query("offsets_in_sink", "SELECT kafka_partition, kafka_offset FROM deliveries"), after_crash


def test_every_message_exactly_once():
    rows, _ = get_rows()
    want = {(m.partition(), m.offset()) for m in broker.records("offsets-in-sink")}
    assert not want - set(rows), f"{len(want - set(rows))} messages are missing from deliveries"
    assert len(rows) == 392, f"after a crash and two restarts deliveries has {len(rows)} rows. It should have 392"


def test_crash_undoes_the_open_batch():
    _, after_crash = get_rows()
    assert after_crash == 100, f"a crash in the 3rd batch of 50 should leave 100 rows, found {after_crash}. Keep crash_point between BEGIN and COMMIT"


def test_saved_offsets():
    get_rows()
    got = dict(check.query("offsets_in_sink", "SELECT kafka_partition, next_offset FROM kafka_offsets"))
    want = broker.ends("offsets-in-sink")
    assert got == want, f"kafka_offsets should hold the next offset to read, {want}. It holds {got}"
