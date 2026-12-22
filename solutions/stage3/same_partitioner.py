"""Exercise: Two teams, one partitioner

Goal: put each booking's review in the same partition number as the booking itself.

Another team fills same-partitioner.bookings from a Java service, keyed by booking_id.
This program fills same-partitioner.reviews, with the same key and the same number of partitions.
A consumer that reads partition 2 of both topics should find matching bookings. It does not.

The key is turned into a partition by a hash. Java clients and rpk use one called murmur2.
confluent-kafka for Python uses another one (CRC32) unless you set the "partitioner" option.

Set "partitioner" to "murmur2_random".

Try it:  python -m lab run same_partitioner
Look:    ./rpk topic consume same-partitioner.bookings -o start -n 5 -f '%p %k\\n'
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

config = {
    "bootstrap.servers": BOOTSTRAP,
    # TODO: add the partitioner
    "partitioner": "murmur2_random",
}
producer = Producer(config)
for event in booking_events(duplicates=False):
    if event["event_type"] == "booking_paid":
        review = {"booking_id": event["booking_id"], "stars": 3 + event["booking_id"] % 3}
        producer.produce("same-partitioner.reviews", key=str(event["booking_id"]).encode(),
                         value=json.dumps(review).encode())
producer.flush()
