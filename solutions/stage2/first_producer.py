"""Exercise: Your first producer

Goal: send the first 50 booking events to the topic first-producer as JSON.

- produce() wants bytes. json.dumps(event) makes a string, .encode() makes it bytes.
- produce() only puts the message in a queue in your program's memory.
  flush() waits until the broker has everything. Without it, the program ends and the queue is lost.

Try it:  python -m lab run first_producer
Look:    ./rpk topic consume first-producer -o start -n 2
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

TOPIC = "first-producer"
events = booking_events(duplicates=False)[:50]

producer = Producer({"bootstrap.servers": BOOTSTRAP})

for event in events:
    # TODO 1: turn the event into JSON bytes and produce it to TOPIC
    producer.produce(TOPIC, value=json.dumps(event).encode())

# TODO 2: wait until every message is delivered
producer.flush()
print(f"done, {len(events)} events")
