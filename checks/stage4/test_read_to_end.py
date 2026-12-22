from lab import check


def test_total():
    got = check.run("read_to_end").report.get("total")
    assert got == 373, f"you counted {got}, and the topic holds a different number. See: ./rpk topic describe read-to-end -p"
