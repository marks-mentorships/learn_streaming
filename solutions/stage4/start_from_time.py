"""Exercise: Everything since ten o'clock

Goal: count the messages in start-from-time with a timestamp of 10:00 UTC or later, without reading
the older ones.

Every Kafka message has a timestamp in milliseconds. The broker can find an offset by time:

    consumer.offsets_for_times([TopicPartition(topic, partition, timestamp_ms), ...])

Look closely: the third argument is a timestamp here, not an offset. The answer is a list of
TopicPartition objects with the offset of the first message at or after that time. Pass it to assign().

Try it:  python -m lab run start_from_time
"""

from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from lab import BOOTSTRAP, report

TOPIC = "start-from-time"
ten = datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc)
ten_ms = int(ten.timestamp() * 1000)

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "start-from-time",
                     "enable.auto.commit": False, "enable.partition.eof": True})

# TODO: look up the offsets for ten_ms on partitions 0, 1 and 2, and assign those
start = consumer.offsets_for_times([TopicPartition(TOPIC, p, ten_ms) for p in range(3)])
consumer.assign(start)

total, oldest, ended = 0, None, 0
while ended < 3:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() != KafkaError._PARTITION_EOF:
            raise KafkaException(msg.error())
        ended += 1
        continue
    total += 1
    _, timestamp_ms = msg.timestamp()
    oldest = min(oldest or timestamp_ms, timestamp_ms)

consumer.close()
report(total=total, oldest=datetime.fromtimestamp(oldest / 1000, timezone.utc).isoformat())
