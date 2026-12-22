"""Exercise: Keep each booking in order

Goal: send every event with its booking_id as the key, so all events of one booking share a partition.

The topic keyed-producer has 3 partitions. Right now the messages have no key, so the events of one
booking can land in different partitions, and nobody can read them back in order.

A key is bytes, like the value: str(event["booking_id"]).encode()

Try it:  python -m lab run keyed_producer
Look:    ./rpk topic consume keyed-producer -o start -n 9 -f '%p %k %v\\n'
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

TOPIC = "keyed-producer"

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "sticky.partitioning.linger.ms": 0,  # messages without a key go to a random partition, one by one
})
for event in booking_events(duplicates=False):
    # TODO: add the key
    producer.produce(TOPIC, key=str(event["booking_id"]).encode(), value=json.dumps(event).encode())
producer.flush()
