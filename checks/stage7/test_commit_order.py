from lab import broker, check


@check.once
def get_ran():
    check.run("commit_order", crash="between:2")
    check.run("commit_order", fresh=False)


def test_no_event_is_lost():
    get_ran()
    events = check.query("commit_order", "SELECT count(DISTINCT event_id) FROM raw_events")[0][0]
    assert events == 373, f"after a crash and a restart, {373 - events} of 373 events are missing from raw_events"


def test_offsets_are_committed():
    get_ran()
    got = broker.committed("commit-order").get(("commit-order", 0))
    assert got == 392, f"after the restart the group should have committed offset 392, found {got}"
