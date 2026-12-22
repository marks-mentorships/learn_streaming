from lab import check


@check.once
def get_parts():
    r = check.run("two_consumers").report
    return r.get("a", []), r.get("b", [])


def test_every_partition_has_one_owner():
    parts = get_parts()
    a, b = parts
    assert not set(a) & set(b), f"both consumers have partitions {sorted(set(a) & set(b))}, so they are not in one group"
    assert sorted(a + b) == [0, 1, 2, 3], f"a has {a} and b has {b}. Together they should have 0, 1, 2 and 3"


def test_the_split_is_even():
    parts = get_parts()
    assert len(parts[0]) == len(parts[1]) == 2, f"a has {len(parts[0])} partitions and b has {len(parts[1])}. Expected 2 each"
