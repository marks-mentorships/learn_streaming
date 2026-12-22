"""Exercise: One transaction for rows and offsets

Goal: store the rows and the position in the same DuckDB transaction, so they can never disagree.

This works when the table has no natural key. The bookmark lives in the table kafka_offsets, not in the
consumer group. When the program starts, it reads kafka_offsets and assigns itself to those positions.
A crash undoes both the rows and the bookmark, or neither. Keep crash_point between BEGIN and COMMIT.

What is given: the tables, and the loop that inserts the rows.
Right now every start reads from offset 0, and every row is inserted again.

The offset to store is the NEXT one to read: the last message's offset + 1.

Try it:  python -m lab run offsets_in_sink --crash after_rows:3
         python -m lab again offsets_in_sink
"""

import json

import duckdb
from confluent_kafka import Consumer, TopicPartition

from lab import BOOTSTRAP, batches, crash_point, sink_path

TOPIC = "offsets-in-sink"
con = duckdb.connect(sink_path("offsets_in_sink"))
con.execute("CREATE TABLE IF NOT EXISTS deliveries (event_id VARCHAR, kafka_partition INTEGER, kafka_offset BIGINT)")
con.execute("CREATE TABLE IF NOT EXISTS kafka_offsets (kafka_partition INTEGER PRIMARY KEY, next_offset BIGINT)")

# TODO 1: read {partition: next_offset} from kafka_offsets
saved = dict(con.execute("SELECT kafka_partition, next_offset FROM kafka_offsets").fetchall())

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "offsets-in-sink", "enable.auto.commit": False,
                     "enable.partition.eof": True})
consumer.assign([TopicPartition(TOPIC, p, saved.get(p, 0)) for p in range(3)])

for batch in batches(consumer, 50):
    rows = [[json.loads(m.value())["event_id"], m.partition(), m.offset()] for m in batch]
    next_offsets = {m.partition(): m.offset() + 1 for m in batch}  # the last message of each partition wins

    # TODO 2: put the rows and the offsets in one transaction (BEGIN ... COMMIT).
    #         INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?) saves one partition's position.
    con.execute("BEGIN")
    con.executemany("INSERT INTO deliveries VALUES (?, ?, ?)", rows)
    crash_point("after_rows")
    con.executemany("INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?)", list(next_offsets.items()))
    con.execute("COMMIT")

print(con.execute("SELECT count(*) FROM deliveries").fetchone())
consumer.close()
con.close()
