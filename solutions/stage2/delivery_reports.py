"""Exercise: Did it arrive?

Goal: find out which messages the broker refused.

produce() never tells you that the broker said no. A delivery report does: a function that the producer
calls once per message, with (err, msg). err is None when the message is safely stored.

The topic delivery-reports refuses messages over 2000 bytes, and two of these 30 events carry a very
long note. The callback runs inside producer.poll() and producer.flush(), not on its own.

Try it:  python -m lab run delivery_reports
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events, report

TOPIC = "delivery-reports"
events = booking_events(duplicates=False)[:30]
events[4]["note"] = "x" * 5000
events[21]["note"] = "x" * 5000

# batch.num.messages=1 sends each message alone, so one refused message does not take others with it
producer = Producer({"bootstrap.servers": BOOTSTRAP, "batch.num.messages": 1})
delivered = []
failed = []


def on_delivery(err, msg):
    event_id = msg.key().decode()
    # TODO 1: append event_id to failed when err is set, and to delivered when it is not
    (failed if err else delivered).append(event_id)


for event in events:
    # TODO 2: pass the callback: on_delivery=on_delivery
    producer.produce(TOPIC, key=event["event_id"], value=json.dumps(event).encode(), on_delivery=on_delivery)
    producer.poll(0)

producer.flush()
report(delivered=len(delivered), failed=sorted(failed))
