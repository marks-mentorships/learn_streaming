"""Exercise: The whole pipeline

Goal: build a sink that survives everything this course has thrown at you.

The topic booking-pipeline has 3 partitions and 395 messages. Some are repeated, some are late,
and three cannot be decoded. For each batch:

1. Decode the messages. Send the raw bytes of a bad one to booking-pipeline.dlq, with a header called
   error, and flush the producer.
2. In one DuckDB transaction: store each event once in events, and compute window_revenue again for
   every 30-minute window that got a booking_paid event.
3. Commit the group's offsets last.

The verifier runs your file, kills it in the middle at crash_point("before_commit"), and runs it again.
Each part has its own exercise: poison_message (stage 4), dedupe_sink (stage 7) and window_sink (stage 8).
If you skipped one of them, do it first.

Try it:  python -m lab run booking_pipeline --crash before_commit:3
         python -m lab again booking_pipeline
"""

import json
from datetime import datetime, timedelta

import duckdb
from confluent_kafka import Consumer, Producer

from lab import BOOTSTRAP, batches, crash_point, sink_path

TOPIC = "booking-pipeline"


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


con = duckdb.connect(sink_path("booking_pipeline"))
con.execute("""CREATE TABLE IF NOT EXISTS events (
    event_id VARCHAR PRIMARY KEY, event_type VARCHAR, booking_id INTEGER, city VARCHAR, amount BIGINT,
    event_time TIMESTAMP)""")
con.execute("CREATE TABLE IF NOT EXISTS window_revenue (window_start TIMESTAMP PRIMARY KEY, revenue BIGINT)")

producer = Producer({"bootstrap.servers": BOOTSTRAP})
consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": TOPIC, "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe([TOPIC])

for batch in batches(consumer, 50):
    # TODO: steps 1 and 2
    rows = []
    for msg in batch:
        try:
            e = json.loads(msg.value())
        except ValueError as error:
            producer.produce(TOPIC + ".dlq", value=msg.value(), headers=[("error", str(error))])
            continue
        rows.append([e["event_id"], e["event_type"], e["booking_id"], e["city"], e["amount"], utc(e["event_time"])])
    producer.flush()

    con.execute("BEGIN")
    if rows:  # executemany raises on an empty list
        con.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", rows)
    for start in {window_start(row[5], 30) for row in rows if row[1] == "booking_paid"}:
        con.execute("""INSERT OR REPLACE INTO window_revenue
            SELECT time_bucket(INTERVAL 30 MINUTE, event_time), sum(amount) FROM events
            WHERE event_type = 'booking_paid' AND time_bucket(INTERVAL 30 MINUTE, event_time) = ?
            GROUP BY 1""", [start])
    con.execute("COMMIT")
    crash_point("before_commit")
    # TODO: step 3
    consumer.commit(asynchronous=False)

consumer.close()
con.close()
