from collections import defaultdict

from lab import broker, check


@check.once
def get_ran():
    return check.run("more_partitions")


def test_six_partitions():
    get_ran()
    got = broker.topics().get("more-partitions")
    assert got == 6, f"more-partitions should have 6 partitions, it has {got}"


def test_moved_count():
    ran = get_ran()
    where = defaultdict(set)
    for m in broker.records("more-partitions"):
        where[m.key()].add(m.partition())
    want = sum(len(p) == 2 for p in where.values())
    assert want > 0, "no booking changed partition yet. Did the topic grow before the second round of messages?"
    assert ran.report.get("moved") == want, f"you reported {ran.report.get('moved')}, and that is not the number of bookings that moved"
