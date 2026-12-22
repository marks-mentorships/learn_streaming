"""Exercise: Fix a hot partition

Goal: pick a better key.

This producer uses the city as the key. Most bookings are in Hanoi, so one partition gets most of the
work and the others wait. Run it and look at the HIGH-WATERMARK column:

    python -m lab run hot_key
    ./rpk topic describe hot-key -p

Change KEY_FIELD to another field of the event so that both of these are true:
1. No partition holds more than 45% of the messages.
2. All events of one booking are still in one partition.
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

TOPIC = "hot-key"
KEY_FIELD = "city"  # TODO

producer = Producer({"bootstrap.servers": BOOTSTRAP})
for event in booking_events(duplicates=False):
    producer.produce(TOPIC, key=str(event[KEY_FIELD]).encode(), value=json.dumps(event).encode())
producer.flush()
