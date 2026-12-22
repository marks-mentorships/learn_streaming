"""Exercise: Stop at the end

Goal: count every message in read-to-end, without knowing how many there are, and then stop.

A stream has no end, so a consumer normally runs forever. A script that should stop can ask to be told
when it has caught up: "enable.partition.eof": True. Then poll() also returns a special message when a
partition has nothing more to read. It has error() set, and its code is KafkaError._PARTITION_EOF.

read-to-end has 3 partitions. You get one end message per partition. Stop when you have all three.

Try it:  python -m lab run read_to_end
"""

from confluent_kafka import Consumer, KafkaError, KafkaException

from lab import BOOTSTRAP, report

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "read-to-end",
    "auto.offset.reset": "earliest",
    "enable.partition.eof": True,
    "session.timeout.ms": 6000,
})
consumer.subscribe(["read-to-end"])

total = 0
ended = set()  # partition numbers that have reached their end
while len(ended) < 3:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        # TODO 1: when the code is _PARTITION_EOF, add msg.partition() to ended and continue
        if msg.error().code() == KafkaError._PARTITION_EOF:
            ended.add(msg.partition())
            continue
        raise KafkaException(msg.error())
    # TODO 2: count the message
    total += 1

consumer.close()
report(total=total)
