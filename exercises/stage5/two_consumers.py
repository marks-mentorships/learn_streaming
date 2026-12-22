"""Exercise: Share the work

Goal: two consumers that split the 4 partitions of two-consumers between them.

Consumers with the same group.id form a group. The group gives each partition to one member.
Right now the two consumers below are in different groups, so each one gets all 4 partitions
and every message is handled twice.

(Normally each consumer is its own process, often on its own machine. Two in one file is enough to see it.)

Try it:  python -m lab run two_consumers
"""

import time

from confluent_kafka import Consumer

from lab import BOOTSTRAP, report


def new_consumer(group_id):
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group_id, "session.timeout.ms": 6000})
    consumer.subscribe(["two-consumers"])
    return consumer


# TODO: put both consumers in the group called two-consumers
a = new_consumer("two-consumers.a")
b = new_consumer("two-consumers.b")

# Joining a group happens inside poll(), so keep polling both for a while.
stop = time.time() + 10
while time.time() < stop:
    a.poll(0.1)
    b.poll(0.1)

parts_a = sorted(tp.partition for tp in a.assignment())
parts_b = sorted(tp.partition for tp in b.assignment())
print("a has", parts_a)
print("b has", parts_b)
a.close()
b.close()
report(a=parts_a, b=parts_b)
