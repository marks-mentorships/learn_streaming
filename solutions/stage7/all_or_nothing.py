"""Exercise: Both topics or neither

Goal: send a booking and its payment to two topics as one unit.

The payment of booking 1005 fails after its booking was already sent. Now one topic says the booking
exists and the other never hears of a payment. A Kafka transaction groups messages across topics:

    producer.init_transactions()      once, before the loop
    producer.begin_transaction()      before the first message of a unit
    producer.commit_transaction()     all of them become visible
    producer.abort_transaction()      none of them do

The producer needs a "transactional.id" in its config: any fixed name for this program.
Readers only skip aborted messages when they ask for it: "isolation.level": "read_committed". In this
Python client that is the default.

Try it:  python -m lab run all_or_nothing
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    # TODO 1: add a transactional.id
    "transactional.id": "all-or-nothing",
})


def pay(booking_id):
    if booking_id == 1005:
        raise RuntimeError("card refused")
    return json.dumps({"booking_id": booking_id, "paid": True}).encode()


# TODO 2: initialise transactions, once
producer.init_transactions()

for booking_id in range(1001, 1011):
    # TODO 3: begin a transaction here, commit it after the second produce, and abort it in the except block
    producer.begin_transaction()
    try:
        producer.produce("all-or-nothing.bookings", value=json.dumps({"booking_id": booking_id}).encode())
        producer.flush()  # the booking is on the broker before the payment is tried
        producer.produce("all-or-nothing.payments", value=pay(booking_id))
        producer.commit_transaction()
    except RuntimeError as e:
        print(f"booking {booking_id}: {e}")
        producer.abort_transaction()

producer.flush()
