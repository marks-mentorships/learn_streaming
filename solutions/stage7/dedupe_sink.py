"""Exercise: Write twice, store once

Goal: make this sink idempotent: handling a message again must not add a second row.

The order is right now (write, then commit), so nothing gets lost. But a crash between the two steps means
that a batch is written again after the restart. And the app itself sent 19 events twice.
Both kinds of duplicate have the same event_id.

1. Make event_id the PRIMARY KEY of the table.
2. Tell the INSERT what to do when the key is already there: ON CONFLICT DO NOTHING

Try it:  python -m lab run dedupe_sink --crash after_write:2
         python -m lab again dedupe_sink
"""

import json

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, crash_point, sink_path

con = duckdb.connect(sink_path("dedupe_sink"))
# TODO 1: event_id is the primary key
con.execute("CREATE TABLE IF NOT EXISTS events (event_id VARCHAR PRIMARY KEY, booking_id INTEGER, amount BIGINT)")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "dedupe-sink", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["dedupe-sink"])

for batch in batches(consumer, 100):
    events = [json.loads(m.value()) for m in batch]
    rows = [[e["event_id"], e["booking_id"], e["amount"]] for e in events]
    con.execute("BEGIN")
    # TODO 2: skip rows whose event_id is already there
    con.executemany("INSERT INTO events VALUES (?, ?, ?) ON CONFLICT DO NOTHING", rows)
    con.execute("COMMIT")
    crash_point("after_write")
    consumer.commit(asynchronous=False)

print(con.execute("SELECT count(*) AS rows, count(DISTINCT event_id) AS events FROM events").fetchone())
consumer.close()
con.close()
