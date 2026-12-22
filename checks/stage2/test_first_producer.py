from lab import booking_events, broker, check


@check.once
def get_messages():
    check.run("first_producer")
    return broker.records("first-producer")


def test_fifty_messages():
    messages = get_messages()
    assert len(messages) == 50, f"the topic should hold 50 messages, it holds {len(messages)}. Did you flush?"


def test_values_are_the_events():
    messages = get_messages()
    assert check.decode(messages) == booking_events(duplicates=False)[:50], "the values should be the 50 events, as JSON, in order"
