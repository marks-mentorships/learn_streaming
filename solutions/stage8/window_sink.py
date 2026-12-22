"""Exercise: Windows that correct themselves

Goal: keep a table of paid revenue per 30-minute window that is right even after late and repeated events.

Adding each event to a running total breaks twice: a repeated event is counted again, and a restart counts
a whole batch again. The safer pattern has two steps, in one transaction per batch:

1. Store the events, each event_id once (given).
2. For every window the batch touched, compute the total again from the stored events, and replace the row.

A late event then simply updates an old window.

DuckDB can find the window for you: time_bucket(INTERVAL 30 MINUTE, event_time)

Try it:  python -m lab run window_sink
"""

import json
from datetime import datetime, timedelta

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, crash_point, sink_path


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


con = duckdb.connect(sink_path("window_sink"))
con.execute("""CREATE TABLE IF NOT EXISTS events (
    event_id VARCHAR PRIMARY KEY, event_type VARCHAR, amount BIGINT, event_time TIMESTAMP)""")
con.execute("CREATE TABLE IF NOT EXISTS window_revenue (window_start TIMESTAMP PRIMARY KEY, revenue BIGINT)")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "window-sink", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["window-sink"])

for batch in batches(consumer, 50):
    events = [json.loads(m.value()) for m in batch]
    rows = [[e["event_id"], e["event_type"], e["amount"], utc(e["event_time"])] for e in events]
    touched = {window_start(row[3], 30) for row in rows if row[1] == "booking_paid"}

    con.execute("BEGIN")
    con.executemany("INSERT INTO events VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING", rows)
    for start in touched:
        # TODO: compute the paid revenue of this window from events, and INSERT OR REPLACE its row
        con.execute("""INSERT OR REPLACE INTO window_revenue
            SELECT time_bucket(INTERVAL 30 MINUTE, event_time), sum(amount) FROM events
            WHERE event_type = 'booking_paid' AND time_bucket(INTERVAL 30 MINUTE, event_time) = ?
            GROUP BY 1""", [start])
    con.execute("COMMIT")
    crash_point("after_write")
    consumer.commit(asynchronous=False)

for start, revenue in con.execute("FROM window_revenue ORDER BY 1").fetchall():
    print(f"{start:%H:%M}  {revenue:>12,}")
consumer.close()
con.close()
