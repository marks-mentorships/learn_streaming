from lab import booking_events, broker, check

WANT = [e["event_id"] for e in booking_events(duplicates=False)]


@check.once
def get_runs():
    first = check.run("manual_commit").report.get("event_ids")
    second = check.run("manual_commit", fresh=False).report.get("event_ids")
    return first, second


def test_first_run_handles_the_first_50():
    runs = get_runs()
    assert runs[0] == WANT[:50], "the first run should handle the first 50 messages"


def test_second_run_carries_on():
    runs = get_runs()
    assert runs[1] == WANT[50:100], f"the second run started at {runs[1][0]}, it should start at {WANT[50]}"


def test_committed_offset():
    runs = get_runs()
    got = broker.committed("manual-commit")
    assert got == {("manual-commit", 0): 100}, f"after two runs the group's committed offset should be 100, found {list(got.values())}"
