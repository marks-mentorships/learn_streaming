"""Exercise: Save your place

Goal: handle 50 messages per run, and let the next run carry on where this one stopped.

A committed offset is the group's bookmark, stored on the broker. By default the client commits in the
background every 5 seconds, whether or not your work is done. This file turns that off, so nothing is
saved until you call:

    consumer.commit(asynchronous=False)

It saves the position after the last message you got from poll() or consume(), for every partition.

Try it twice:  python -m lab run manual_commit
               python -m lab again manual_commit      (again = run without a reset)
Look:          ./rpk group describe manual-commit
"""

import json

from confluent_kafka import Consumer

from lab import BOOTSTRAP, report

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "manual-commit",
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "session.timeout.ms": 6000})
consumer.subscribe(["manual-commit"])

messages = consumer.consume(num_messages=50, timeout=20)  # returns early once it has 50
event_ids = [json.loads(m.value())["event_id"] for m in messages]
print("handled", event_ids[0], "to", event_ids[-1])

# TODO: commit, and wait for the answer
consumer.commit(asynchronous=False)

consumer.close()
report(event_ids=event_ids)
