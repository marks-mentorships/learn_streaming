"""Admin work on the course broker: reset, seed and read topics. Used by `python -m lab` and the checks."""

import functools
import json
import time
from pathlib import Path

from confluent_kafka import (OFFSET_BEGINNING, Consumer, ConsumerGroupTopicPartitions, KafkaError, KafkaException,
                             Producer, TopicPartition)
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from lab import BOOTSTRAP, sink_path

BROKER_DOWN = "Redpanda is not answering on 127.0.0.1:19092. Start it: docker compose up -d --wait"


def topic_name(exercise_id: str) -> str:
    return exercise_id.replace("_", "-")


def owns(exercise_id: str, name: str) -> bool:
    """An exercise owns the topics and groups named <id-with-dashes> or <id-with-dashes>.<anything>."""
    base = topic_name(exercise_id)
    return name == base or name.startswith(base + ".")


@functools.cache  # one client per process: a client that is garbage-collected cancels its pending calls
def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 0})


def broker_ok(timeout: float = 5) -> bool:
    try:
        return bool(admin().list_topics(timeout=timeout).brokers)
    except KafkaException:
        return False


def wipe(exercise_id: str) -> None:
    """Delete this exercise's topics, groups and DuckDB file. Touches nothing else."""
    a = admin()
    topics = [t for t in a.list_topics(timeout=10).topics if owns(exercise_id, t)]
    for future in (a.delete_topics(topics, operation_timeout=10) if topics else {}).values():
        future.result()
    while any(owns(exercise_id, t) for t in a.list_topics(timeout=10).topics):
        time.sleep(0.1)
    groups = [g.group_id for g in a.list_consumer_groups().result().valid if owns(exercise_id, g.group_id)]
    for group in groups:
        _delete_group(a, group)
    path = Path(sink_path(exercise_id))
    for file in (path, path.with_name(path.name + ".wal")):
        file.unlink(missing_ok=True)


def _delete_group(a: AdminClient, group: str, wait: float = 60) -> None:
    """A killed consumer stays a member until its session times out, so retry while the group is not empty."""
    deadline = time.monotonic() + wait
    while True:
        try:
            a.delete_consumer_groups([group])[group].result()
            return
        except KafkaException as e:
            code = e.args[0].code()
            if code == KafkaError.GROUP_ID_NOT_FOUND:
                return
            if code != KafkaError.NON_EMPTY_GROUP or time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def create(topic: str, partitions: int = 1, **config: str) -> None:
    config = {"retention.ms": "-1", **{k.replace("_", "."): v for k, v in config.items()}}
    admin().create_topics([NewTopic(topic, partitions, 1, config=config)])[topic].result()


def send(topic: str, messages: list[dict]) -> None:
    """Produce in order. Each dict holds the arguments of Producer.produce (value, key, partition, timestamp...)."""
    failed = []
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "partitioner": "murmur2_random",
                         "enable.idempotence": True, "linger.ms": 5})
    for m in messages:
        producer.produce(topic, on_delivery=lambda err, _: err and failed.append(err), **m)
    if producer.flush(30) or failed:
        raise RuntimeError(f"seeding {topic} failed: {failed[:1]}")


def values(events: list[dict]) -> list[dict]:
    return [{"value": json.dumps(e).encode()} for e in events]


def keyed(events: list[dict]) -> list[dict]:
    return [{"key": str(e["booking_id"]).encode(), "value": json.dumps(e).encode()} for e in events]


def topics() -> dict[str, int]:
    """Topic name to partition count."""
    return {name: len(t.partitions) for name, t in admin().list_topics(timeout=10).topics.items()}


def topic_config(topic: str) -> dict[str, str]:
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    return {k: v.value for k, v in admin().describe_configs([resource])[resource].result().items()}


def records(topic: str, isolation: str = "read_uncommitted") -> list:
    """Every message in the topic, partition by partition. Commits nothing."""
    count = topics().get(topic, 0)
    if not count:
        return []
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "lab-reader", "enable.auto.commit": False,
                         "enable.partition.eof": True, "isolation.level": isolation})
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in range(count)])
    out, ended, deadline = [], 0, time.monotonic() + 30
    while ended < count:
        if time.monotonic() > deadline:
            raise TimeoutError(f"could not read {topic} to its end")
        msg = consumer.poll(1)
        if msg is None:
            continue
        if not msg.error():
            out.append(msg)
        elif msg.error().code() == KafkaError._PARTITION_EOF:
            ended += 1
        else:
            raise KafkaException(msg.error())
    consumer.close()
    return sorted(out, key=lambda m: (m.partition(), m.offset()))


def ends(topic: str) -> dict[int, int]:
    """Partition to high watermark (the offset the next message will get)."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "lab-reader"})
    out = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
           for p in range(topics().get(topic, 0))}
    consumer.close()
    return out


def committed(group: str) -> dict[tuple[str, int], int]:
    """(topic, partition) to committed offset, for every commit the group has made."""
    result = admin().list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])[group].result()
    return {(tp.topic, tp.partition): tp.offset for tp in result.topic_partitions if tp.offset >= 0}


def commit(group: str, topic: str, offsets: dict[int, int]) -> None:
    """Give a group committed offsets without running a consumer loop."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False})
    consumer.commit(offsets=[TopicPartition(topic, p, o) for p, o in offsets.items()], asynchronous=False)
    consumer.close()
