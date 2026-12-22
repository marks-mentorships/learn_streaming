from lab import booking_events, broker, check


@check.once
def get_ran():
    return check.run("delivery_reports")


def test_failed_events_are_named():
    ran = get_ran()
    events = booking_events(duplicates=False)
    want = sorted([events[4]["event_id"], events[21]["event_id"]])
    assert ran.report.get("failed") == want, f"failed should list the two refused events, found {ran.report.get('failed')}"


def test_delivered_matches_the_topic():
    ran = get_ran()
    stored = len(broker.records("delivery-reports"))
    assert ran.report.get("delivered") == stored == 28, f"the topic holds {stored} messages, you counted {ran.report.get('delivered')}"
