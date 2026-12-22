from collections import Counter

from lab import booking_events, check


@check.once
def get_got():
    check.run("window_sink", crash="after_write:3")
    check.run("window_sink", fresh=False)
    return {f"{start:%H:%M}": revenue for start, revenue in
            check.query("window_sink", "SELECT window_start, revenue FROM window_revenue ORDER BY 1")}


def test_revenue_per_window():
    got = get_got()
    want = Counter()
    for e in booking_events(duplicates=False):
        if e["event_type"] == "booking_paid":
            hour, minute = e["event_time"][11:13], int(e["event_time"][14:16])
            want[f"{hour}:{minute // 30 * 30:02d}"] += e["amount"]
    assert set(got) == set(want), f"window_revenue should have the windows {sorted(want)}, found {sorted(got)}"
    wrong = sorted(w for w in want if got[w] != want[w])
    assert not wrong, f"after a crash and a restart, the revenue is wrong for {', '.join(wrong)}"
