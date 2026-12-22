"""Exercise: Check events before you send them

Goal: send good events to validate-events, and bad ones to validate-events.rejected with the reason.

An event is good when all of these are true:
1. It has every field in REQUIRED.
2. Its event_type is one of TYPES.
3. Its amount is an int above 0.

Write problem(event). It returns None for a good event, and a short text for a bad one.
Any wording works. The checks look at which topic each event went to and that the reason is not empty.

Try it:  python -m lab run validate_events
Look:    ./rpk topic consume validate-events.rejected -o start -n 1
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP
from lab.events import broken_events

REQUIRED = ["event_id", "event_type", "booking_id", "city", "amount", "event_time"]
TYPES = {"booking_created", "booking_paid", "booking_cancelled"}


def problem(event):
    # TODO 1: return a reason for each of the three rules
    for field in REQUIRED:
        if field not in event:
            return f"missing {field}"
    if event["event_type"] not in TYPES:
        return f"unknown event_type {event['event_type']}"
    if not isinstance(event["amount"], int) or event["amount"] <= 0:
        return f"bad amount {event['amount']!r}"
    return None


producer = Producer({"bootstrap.servers": BOOTSTRAP})
for event in broken_events():
    value = json.dumps(event).encode()
    reason = problem(event)
    # TODO 2: when there is a reason, send to validate-events.rejected instead,
    #         with headers=[("reason", reason)]
    if reason:
        producer.produce("validate-events.rejected", value=value, headers=[("reason", reason)])
        continue
    producer.produce("validate-events", value=value)
producer.flush()
