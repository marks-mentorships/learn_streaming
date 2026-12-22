"""Exercise: Lose nothing

Goal: change the order of two steps so that a crash cannot lose events.

This sink commits its offsets first and writes the rows after. That is "at most once": when the program
dies between the two steps, the group's bookmark is already past messages that were never written.

lab.crash_point("between") stands for the power cut. It does nothing in a normal run. See the loss:

    python -m lab run commit_order --crash between:2     (dies in the 2nd batch)
    python -m lab again commit_order                     (restart, no reset: carries on)

The restarted program prints how many different events the table holds. There should be 373.

Move the lines so that a crash repeats work instead of losing it. Keep crash_point between the two steps.
"""

import json

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, crash_point, sink_path

con = duckdb.connect(sink_path("commit_order"))
con.execute("CREATE TABLE IF NOT EXISTS raw_events (event_id VARCHAR, booking_id INTEGER, kafka_offset BIGINT)")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "commit-order", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["commit-order"])

for batch in batches(consumer, 100):
    events = [(json.loads(m.value()), m.offset()) for m in batch]
    rows = [[e["event_id"], e["booking_id"], offset] for e, offset in events]

    # TODO: these steps are in the wrong order
    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?)", rows)
    con.execute("COMMIT")
    crash_point("between")
    consumer.commit(asynchronous=False)

print(con.execute("SELECT count(*) AS rows, count(DISTINCT event_id) AS events FROM raw_events").fetchone())
consumer.close()
con.close()
