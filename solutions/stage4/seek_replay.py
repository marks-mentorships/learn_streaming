"""Exercise: Read from an exact place

Goal: read 5 messages from partition 1 of seek-replay, starting at offset 40.

subscribe() lets the group decide which partitions you get. assign() is for when you decide:

    consumer.assign([TopicPartition(topic, partition, offset)])

A support engineer does this to look at the exact message an error log points to.

Try it:  python -m lab run seek_replay
Compare: ./rpk topic consume seek-replay -p 1 -o 40 -n 5
"""

import json

from confluent_kafka import Consumer, KafkaException, TopicPartition

from lab import BOOTSTRAP, report

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "seek-replay", "enable.auto.commit": False})

# TODO 1: assign partition 1, starting at offset 40
consumer.assign([TopicPartition("seek-replay", 1, 40)])

event_ids = []
# TODO 2: stop after 5 messages, not 1
while len(event_ids) < 5:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        raise KafkaException(msg.error())
    event_ids.append(json.loads(msg.value())["event_id"])

consumer.close()
report(event_ids=event_ids)
