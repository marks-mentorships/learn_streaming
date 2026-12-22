from collections import defaultdict

from lab import booking_events, broker, check


@check.once
def get_messages():
    check.run("keyed_producer")
    return broker.records("keyed-producer")


def test_every_event_is_there():
    messages = get_messages()
    assert len(messages) == 373, f"the topic should hold 373 messages, it holds {len(messages)}"


def test_key_is_the_booking_id():
    messages = get_messages()
    wrong = [m for m, e in zip(messages, check.decode(messages)) if m.key() != str(e["booking_id"]).encode()]
    assert not wrong, f"{len(wrong)} messages do not have their booking_id as the key"


def test_each_booking_in_one_partition_and_in_order():
    messages = get_messages()
    seen = defaultdict(list)
    for m, e in zip(messages, check.decode(messages)):
        seen[e["booking_id"]].append((m.partition(), e["event_id"]))
    sent = defaultdict(list)
    for e in booking_events(duplicates=False):
        sent[e["booking_id"]].append(e["event_id"])
    split = [b for b, got in seen.items() if len({p for p, _ in got}) > 1]
    assert not split, f"{len(split)} bookings are spread over more than one partition"
    assert all([i for _, i in got] == sent[b] for b, got in seen.items()), "a booking's events are out of order"
