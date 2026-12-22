from collections import Counter, defaultdict

from lab import broker, check


@check.once
def get_messages():
    check.run("hot_key")
    return broker.records("hot-key")


def test_every_event_is_there():
    messages = get_messages()
    assert len(messages) == 373, f"the topic should hold 373 messages, it holds {len(messages)}"


def test_no_hot_partition():
    messages = get_messages()
    partition, most = Counter(m.partition() for m in messages).most_common(1)[0]
    share = round(100 * most / len(messages))
    assert share <= 45, f"partition {partition} holds {share}% of the messages"


def test_bookings_stay_together():
    messages = get_messages()
    where = defaultdict(set)
    for m, e in zip(messages, check.decode(messages)):
        where[e["booking_id"]].add(m.partition())
    split = sum(len(p) > 1 for p in where.values())
    assert split == 0, f"{split} bookings are spread over more than one partition"
