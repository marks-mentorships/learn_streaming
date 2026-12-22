from lab import broker, check
from lab.events import broken_events

BAD = [7, 19, 23, 41, 52]


@check.once
def get_topics():
    check.run("validate_events")
    return broker.records("validate-events"), broker.records("validate-events.rejected")


def test_good_events():
    topics = get_topics()
    want = [e for i, e in enumerate(broken_events()) if i not in BAD]
    assert check.decode(topics[0]) == want, f"validate-events should hold the 55 good events, it holds {len(topics[0])}"


def test_rejected_events():
    topics = get_topics()
    want = [broken_events()[i] for i in BAD]
    assert check.decode(topics[1]) == want, f"validate-events.rejected should hold the 5 bad events, it holds {len(topics[1])}"


def test_every_rejection_has_a_reason():
    topics = get_topics()
    reasons = [dict(m.headers() or []).get("reason") for m in topics[1]]
    assert reasons and all(reasons), "each rejected message needs a header called reason that is not empty"
