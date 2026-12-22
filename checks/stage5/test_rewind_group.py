from lab import broker, check


def test_all_partitions_at_the_start():
    check.run("rewind_group")
    got = {p: o for (_, p), o in broker.committed("rewind-group").items()}
    assert got == {0: 0, 1: 0, 2: 0}, f"every partition of rewind-group should be at offset 0, found {got}"
