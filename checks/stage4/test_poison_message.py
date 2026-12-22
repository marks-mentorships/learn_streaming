from lab import broker, check
from lab.events import BAD_BYTES


@check.once
def get_ran():
    return check.run("poison_message")


def test_good_messages_are_counted():
    ran = get_ran()
    assert ran.report.get("good") == 80, f"there are 80 good messages, you counted {ran.report.get('good')}"


def test_dead_letter_queue():
    get_ran()
    dlq = broker.records("poison-message.dlq")
    assert [m.value() for m in dlq] == BAD_BYTES, f"poison-message.dlq should hold the 3 bad messages, byte for byte. It holds {len(dlq)}"
    assert all(dict(m.headers() or []).get("error") for m in dlq), "each message in the dlq needs a header called error"
