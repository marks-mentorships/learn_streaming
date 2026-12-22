"""Exercise: One row per message

Goal: write every message of first-sink into the DuckDB table raw_events.

lab.batches(consumer, 50) runs the poll loop from Stage 4 for you: it gives you lists of up to 50
messages and stops at the end of the topic.

- con.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)", [...]) inserts one row.
- event_time is a text such as 2026-03-02T09:01:08Z. The column is a TIMESTAMP in UTC, so use utc(...) below.

Try it:  python -m lab run first_sink
Look:    python -c "import duckdb; print(duckdb.connect('data/first_sink.duckdb').sql('FROM raw_events LIMIT 5'))"
"""

import json
from datetime import datetime

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


con = duckdb.connect(sink_path("first_sink"))
con.execute("""CREATE TABLE IF NOT EXISTS raw_events (
    event_id VARCHAR, event_type VARCHAR, booking_id INTEGER, city VARCHAR, amount BIGINT, event_time TIMESTAMP)""")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "first-sink",
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["first-sink"])

for batch in batches(consumer, 50):
    for msg in batch:
        event = json.loads(msg.value())
        # TODO: insert the six columns of this event
        con.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)",
                    [event["event_id"], event["event_type"], event["booking_id"], event["city"],
                     event["amount"], utc(event["event_time"])])

consumer.close()
con.close()
