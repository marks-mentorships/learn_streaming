from lab import broker, check


def test_lag_per_partition():
    got = check.run("measure_lag").report.get("lag")
    done = {p: o for (_, p), o in broker.committed("measure-lag").items()}
    want = {str(p): high - done.get(p, 0) for p, high in broker.ends("measure-lag").items()}
    wrong = [p for p in want if (got or {}).get(p) != want[p]]
    assert not wrong, f"the lag is wrong for partition {', '.join(wrong)}. You reported {got}"
