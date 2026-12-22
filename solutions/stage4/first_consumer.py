"""Exercise: Count events with a poll loop

Goal: read the 100 messages in first-consumer and count them per event_type.

The loop of every Kafka consumer:
1. msg = consumer.poll(1.0) waits up to one second for a message.
2. msg is None when nothing came in time. That is normal: go round again.
3. msg.error() is set when something went wrong. Raise it.
4. Otherwise msg.value() holds the bytes that the producer sent.

Try it:  python -m lab run first_consumer
"""

import json
from collections import Counter

from confluent_kafka import Consumer, KafkaException

from lab import BOOTSTRAP, report

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "first-consumer",
    "auto.offset.reset": "earliest",  # a new group starts at the oldest message, not at the end
    "session.timeout.ms": 6000,  # if this program crashes, the group forgets it after 6 seconds, not 45
})
consumer.subscribe(["first-consumer"])

counts = Counter()
while sum(counts.values()) < 100:
    # TODO: poll, handle None and errors, decode the JSON value, and add 1 to counts[event_type]
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        raise KafkaException(msg.error())
    event = json.loads(msg.value())
    counts[event["event_type"]] += 1

consumer.close()
report(counts=counts)
