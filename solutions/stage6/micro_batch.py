"""Exercise: Load in batches, and keep the address

Goal: write each batch in one transaction, store where every row came from, and commit after the write.

One INSERT per message is slow, because each one is its own transaction. Collect the rows of a batch and
write them together:

    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)", rows)
    con.execute("COMMIT")

Add two more columns to every row: the partition and the offset of the message. They are the row's
address in the topic. With them you can find the original message, and see at once if a row is missing.

After the DuckDB COMMIT, save the group's place: consumer.commit(asynchronous=False)

Try it:  python -m lab run micro_batch
"""

import json

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path

con = duckdb.connect(sink_path("micro_batch"))
con.execute("""CREATE TABLE IF NOT EXISTS raw_events (
    event_id VARCHAR, booking_id INTEGER, amount BIGINT, kafka_partition INTEGER, kafka_offset BIGINT)""")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "micro-batch", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["micro-batch"])

for batch in batches(consumer, 100):
    rows = []
    for msg in batch:
        event = json.loads(msg.value())
        # TODO 1: append [event_id, booking_id, amount, partition, offset] to rows
        rows.append([event["event_id"], event["booking_id"], event["amount"], msg.partition(), msg.offset()])
    # TODO 2: write rows in one transaction
    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)", rows)
    con.execute("COMMIT")
    # TODO 3: commit the group's offsets
    consumer.commit(asynchronous=False)
    print(f"loaded {len(rows)} rows")

consumer.close()
con.close()
