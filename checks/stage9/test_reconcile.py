from lab import check


@check.once
def get_rows():
    check.run("reconcile")
    rows = check.query("reconcile", "SELECT window_start, stream_revenue, batch_revenue FROM mismatches")
    assert all(w for w, _, _ in rows), "window_start is NULL in mismatches. It must be filled, whichever side has the window"
    return {f"{w:%H:%M}": (s, b) for w, s, b in rows}


def test_the_wrong_windows():
    rows = get_rows()
    assert sorted(rows) == ["09:30", "11:00", "11:30"], f"three windows do not agree. mismatches holds {sorted(rows)}"


def test_the_numbers():
    rows = get_rows()
    stream, batch = rows.get("09:30", (0, 0))
    assert batch - stream == 1_200_000, "for 09:30 the stream should be 1,200,000 below the batch"
    assert rows.get("11:00", (0, 0))[0] is None, "for 11:00 the stream has no row, so stream_revenue should be NULL"
    assert rows["11:00"][1], "for 11:00 batch_revenue should hold the batch number"
    assert rows.get("11:30", (0, 0)) == (450_000, None), "for 11:30 only the stream has a row, so batch_revenue should be NULL"
