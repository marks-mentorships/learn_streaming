"""Exercise: Old news must not win

Goal: keep one row per booking with its newest status, even when events arrive out of order.

INSERT OR REPLACE lets the last event to ARRIVE win. For six bookings an older event arrives after a newer
one, because a phone was offline. Those six end up with the wrong status.

Use an upsert with a condition, so that a row only changes when the incoming event is newer:

    INSERT INTO t VALUES (?, ?, ?)
    ON CONFLICT (key_column) DO UPDATE SET col = excluded.col, ...
    WHERE excluded.time_column > t.time_column

"excluded" is the row that wanted to come in.

Try it:  python -m lab run safe_upsert
"""

import json
from datetime import datetime

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


con = duckdb.connect(sink_path("safe_upsert"))
con.execute("""CREATE TABLE IF NOT EXISTS booking_status (
    booking_id INTEGER PRIMARY KEY, status VARCHAR, updated_at TIMESTAMP)""")

# TODO: replace this with an upsert that ignores older events
UPSERT = """INSERT INTO booking_status VALUES (?, ?, ?)
    ON CONFLICT (booking_id) DO UPDATE SET status = excluded.status, updated_at = excluded.updated_at
    WHERE excluded.updated_at > booking_status.updated_at"""

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "safe-upsert", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["safe-upsert"])

for batch in batches(consumer, 100):
    con.execute("BEGIN")
    for msg in batch:
        event = json.loads(msg.value())
        con.execute(UPSERT, [event["booking_id"], event["event_type"], utc(event["event_time"])])
    con.execute("COMMIT")
    consumer.commit(asynchronous=False)

consumer.close()
con.close()
