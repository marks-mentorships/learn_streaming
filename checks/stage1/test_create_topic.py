from lab import broker, check


@check.once
def get_ran():
    return check.run("create_topic")


def test_three_partitions():
    get_ran()
    got = broker.topics().get("create-topic")
    assert got == 3, f"create-topic should have 3 partitions, found {got}" if got else "there is no topic called create-topic"


def test_retention_is_one_day():
    get_ran()
    assert "create-topic" in broker.topics(), "there is no topic called create-topic"
    got = broker.topic_config("create-topic")["retention.ms"]
    assert got == "86400000", f"retention.ms should be 86400000 (one day), found {got}"
