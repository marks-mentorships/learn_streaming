from lab import broker, check


@check.once
def get_ids():
    check.run("all_or_nothing")
    return {name: [e["booking_id"] for e in check.decode(broker.records(f"all-or-nothing.{name}", "read_committed"))]
            for name in ("bookings", "payments")}


def test_nine_payments():
    ids = get_ids()
    want = [b for b in range(1001, 1011) if b != 1005]
    assert ids["payments"] == want, f"nine bookings should have a payment, found {ids['payments']}"


def test_failed_booking_is_not_visible():
    ids = get_ids()
    assert ids["bookings"] == ids["payments"], f"a reader of committed messages sees {len(ids['bookings'])} bookings and {len(ids['payments'])} payments"


def test_it_was_aborted_not_skipped():
    get_ids()
    everything = len(broker.records("all-or-nothing.bookings", "read_uncommitted"))
    assert everything == 10, f"all 10 bookings should be sent, one inside an aborted transaction. The log holds {everything}"
