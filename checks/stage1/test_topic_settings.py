from lab import broker, check
from lab.fixtures import SETTINGS_MESSAGES


@check.once
def get_ran():
    return check.run("topic_settings")


def test_retention_is_three_days():
    get_ran()
    got = broker.topic_config("topic-settings")["retention.ms"]
    assert got == "259200000", f"retention.ms on topic-settings should be 259200000, found {got}"


def test_messages_are_still_there():
    get_ran()
    got = len(broker.records("topic-settings"))
    assert got == SETTINGS_MESSAGES, f"topic-settings held {SETTINGS_MESSAGES} messages and now holds {got}. Change the topic, do not make it again"


def test_latest_topic_is_compacted():
    get_ran()
    assert "topic-settings.latest" in broker.topics(), "there is no topic called topic-settings.latest"
    got = broker.topic_config("topic-settings.latest")["cleanup.policy"]
    assert got == "compact", f"cleanup.policy on topic-settings.latest should be compact, found {got}"
