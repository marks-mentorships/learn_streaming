from lab import broker, check


@check.once
def get_ran():
    return check.run("hello_stream")


def test_topic_exists():
    get_ran()
    assert "hello-stream" in broker.topics(), "there is no topic called hello-stream yet"


def test_one_hello_message():
    get_ran()
    got = [m.value() for m in broker.records("hello-stream")]
    assert got == [b"hello"], f"the topic should hold one message, hello. It holds: {got}"
