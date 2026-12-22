"""Exercise: What happens when a topic grows

Goal: grow more-partitions from 3 to 6 partitions, then count the bookings whose key now points to a
different partition.

- admin.create_partitions([NewPartitions(topic, new_total)]) returns a dict: topic name to future.
  future.result() waits until it is done, and raises an error if it failed.
- new_total is the total you want, not how many to add.

Try it:  python -m lab run more_partitions
"""

import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewPartitions

from lab import BOOTSTRAP, report

TOPIC = "more-partitions"
BOOKINGS = range(1001, 1201)


def send_one_message_per_booking():
    """Returns {booking_id: the partition its message landed in}."""
    landed = {}
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    for booking_id in BOOKINGS:
        producer.produce(TOPIC, key=str(booking_id).encode(), value=b"{}",
                         on_delivery=lambda err, msg: landed.update({int(msg.key()): msg.partition()}))
    producer.flush()
    return landed


admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
before = send_one_message_per_booking()

# TODO 1: grow TOPIC to 6 partitions and wait for the result
admin.create_partitions([NewPartitions(TOPIC, 6)])[TOPIC].result()
time.sleep(1)  # give the broker a moment to share the news

after = send_one_message_per_booking()

# TODO 2: count the bookings whose partition is different in `after`
moved = sum(before[b] != after[b] for b in BOOKINGS)
report(partitions_used=len(set(after.values())), moved=moved)
