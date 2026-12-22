# From topic to table

A topic is good for moving events. It is bad for asking questions. An cannot run SQL on it. So a program reads the topic and writes a table.

That program, and the place it writes to, is called a **sink**. Here the sink is DuckDB, a database in one file.

## Two layers

- **Raw table.** It holds what arrived, unchanged, one row per message. Repeated events stay in it.
- **Views on top.** A **view** is a saved query. People use the views, not the raw table.

If a view is wrong, you fix the query and nothing is lost. The raw rows are still there. This is the same split as raw tables and models in dbt.

![Three partitions of the topic micro-batch go through a batch of 100 into the table raw_events. Each row has event_id, amount, kafka_partition and kafka_offset. The event evt-0005 has two rows, at offsets 1 and 2 of partition 2. Two views, booking_status and city_revenue, sit on the table.](../../images/stage6/duckdb_sink/topic_to_table.png)

## One row or one batch

Outside a transaction, each `INSERT` is its own transaction. DuckDB must save every one of them. That is slow.

So collect a **batch** of rows and write it in one transaction: `BEGIN`, the inserts, `COMMIT`. Save this as `data/demo_speed.py`:

```python
import time

import duckdb

rows = [[i] for i in range(2000)]
con = duckdb.connect("data/demo_speed.duckdb")

con.execute("CREATE OR REPLACE TABLE t (n INTEGER)")
start = time.perf_counter()
for row in rows:
    con.execute("INSERT INTO t VALUES (?)", row)
print(f"one transaction per row: {time.perf_counter() - start:.2f} s")

con.execute("CREATE OR REPLACE TABLE t (n INTEGER)")
start = time.perf_counter()
con.execute("BEGIN")
for row in rows:
    con.execute("INSERT INTO t VALUES (?)", row)
con.execute("COMMIT")
print(f"one transaction:         {time.perf_counter() - start:.2f} s")

con.execute("CREATE OR REPLACE TABLE t (n INTEGER)")
start = time.perf_counter()
con.execute("BEGIN")
con.executemany("INSERT INTO t VALUES (?)", rows)
con.execute("COMMIT")
print(f"and executemany:         {time.perf_counter() - start:.2f} s")
```

```bash
mkdir -p data
python data/demo_speed.py
```

```text
one transaction per row: 0.66 s
one transaction:         0.44 s
and executemany:         0.21 s
```

Your times will differ from run to run. If your computer is busy, the first two can even swap places. Then run it again.

- The second way commits once, not 2000 times.
- The third way also replaces 2000 `execute` calls with one `executemany` call. In this test that saves the most.

- Each `?` is a place for one value. `execute` takes one list of values.
- `executemany` takes a list of lists and inserts them all.

A sink usually writes when a batch is full, or when it has waited long enough. Bigger batches mean less work and a longer delay before a row appears.

## The loop: lab.batches

`lab.batches(consumer, 100)` is the poll loop from Stage 4. It gives you lists of up to 100 messages. It stops at the end of the topic. It needs `"enable.partition.eof": True` in the consumer's settings.

## Keep the address

Put `msg.partition()` and `msg.offset()` in every raw row, as `kafka_partition` and `kafka_offset`. Together with the topic they are the address of the message.

- You can find the original message of any row.
- You can check that no message is missing.

## The order of saving

1. Write the rows.
2. `COMMIT` in DuckDB.
3. Commit the offsets: `consumer.commit(asynchronous=False)`.

Set `"enable.auto.commit": False`, so that only your line moves the bookmark. Stage 7 shows why the order matters.

## Try it: a small sink

Tuan's app charges cleaning fees. Make a topic with 2 partitions and send 5 messages. One fee is sent twice.

```bash
./rpk topic create demo-sink -p 2
printf '%s\n' \
 '{"fee_id": "fee-1", "listing_id": 7, "fee": 150000, "charged_at": "2026-03-02T09:00:00Z"}' \
 '{"fee_id": "fee-2", "listing_id": 9, "fee": 200000, "charged_at": "2026-03-02T09:05:00Z"}' \
 '{"fee_id": "fee-2", "listing_id": 9, "fee": 200000, "charged_at": "2026-03-02T09:05:00Z"}' \
 | ./rpk topic produce demo-sink -p 0
printf '%s\n' \
 '{"fee_id": "fee-3", "listing_id": 7, "fee": 150000, "charged_at": "2026-03-02T10:00:00Z"}' \
 '{"fee_id": "fee-4", "listing_id": 9, "fee": 250000, "charged_at": "2026-03-02T08:30:00Z"}' \
 | ./rpk topic produce demo-sink -p 1
```

Now load it. Paste this whole block in the course folder:

```bash
python - <<'EOF'
import json
from datetime import datetime

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path

con = duckdb.connect(sink_path("demo_sink"))
con.execute("""CREATE TABLE IF NOT EXISTS raw_fees (
    fee_id VARCHAR, listing_id INTEGER, fee BIGINT, charged_at TIMESTAMP,
    kafka_partition INTEGER, kafka_offset BIGINT)""")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "demo-sink", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["demo-sink"])

for batch in batches(consumer, 100):
    rows = []
    for msg in batch:
        fee = json.loads(msg.value())
        charged_at = datetime.fromisoformat(fee["charged_at"]).replace(tzinfo=None)
        rows.append([fee["fee_id"], fee["listing_id"], fee["fee"], charged_at, msg.partition(), msg.offset()])
    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_fees VALUES (?, ?, ?, ?, ?, ?)", rows)
    con.execute("COMMIT")                  # 1. the rows are saved
    consumer.commit(asynchronous=False)    # 2. then the group's place
    print(f"loaded {len(rows)} rows")

consumer.close()
con.close()
EOF
```

```text
loaded 5 rows
```

- `sink_path("demo_sink")` is the file `data/demo_sink.duckdb`.
- The loop builds one list per batch, then writes it in one transaction.
- Run it again and it loads nothing. The group has already read to the end.

## Times: store UTC

Every time in this course ends in `Z`, which means **UTC**. The columns are `TIMESTAMP`, which has no time zone. So parse the text, then drop the zone with `.replace(tzinfo=None)`.

Do not skip that step. This is a computer in Vietnam (UTC+7) that inserts `2026-03-02T09:01:08Z`, once with the zone kept and once with it dropped:

```text
┌─────────────────────┬─────────────────────┐
│        kept         │       dropped       │
│      timestamp      │      timestamp      │
├─────────────────────┼─────────────────────┤
│ 2026-03-02 16:01:08 │ 2026-03-02 09:01:08 │
└─────────────────────┴─────────────────────┘
```

With the zone kept, DuckDB changed the time to local time before it stored it.

## Look for gaps

In an ordinary topic, offsets in a partition count up by one. So the number of rows should equal the number of offsets from the first to the last.

```bash
python - <<'EOF'
import duckdb
con = duckdb.connect("data/demo_sink.duckdb")
con.sql("FROM raw_fees ORDER BY kafka_partition, kafka_offset").show()
con.sql("""
SELECT kafka_partition, count(*) AS rows, max(kafka_offset) - min(kafka_offset) + 1 AS offsets
FROM raw_fees GROUP BY kafka_partition ORDER BY kafka_partition""").show()
EOF
```

```text
┌─────────┬────────────┬────────┬─────────────────────┬─────────────────┬──────────────┐
│ fee_id  │ listing_id │  fee   │     charged_at      │ kafka_partition │ kafka_offset │
│ varchar │   int32    │ int64  │      timestamp      │      int32      │    int64     │
├─────────┼────────────┼────────┼─────────────────────┼─────────────────┼──────────────┤
│ fee-1   │          7 │ 150000 │ 2026-03-02 09:00:00 │               0 │            0 │
│ fee-2   │          9 │ 200000 │ 2026-03-02 09:05:00 │               0 │            1 │
│ fee-2   │          9 │ 200000 │ 2026-03-02 09:05:00 │               0 │            2 │
│ fee-3   │          7 │ 150000 │ 2026-03-02 10:00:00 │               1 │            0 │
│ fee-4   │          9 │ 250000 │ 2026-03-02 08:30:00 │               1 │            1 │
└─────────┴────────────┴────────┴─────────────────────┴─────────────────┴──────────────┘

┌─────────────────┬───────┬─────────┐
│ kafka_partition │ rows  │ offsets │
│      int32      │ int64 │  int64  │
├─────────────────┼───────┼─────────┤
│               0 │     3 │       3 │
│               1 │     2 │       2 │
└─────────────────┴───────┴─────────┘
```

`rows` equals `offsets` in both partitions, so nothing is missing in between. Know the limits of this check:

- It cannot see rows missing before the first or after the last offset in the table.
- It only works while the raw table has no row loaded twice.
- It does not work for transactional or compacted topics. Those have gaps of their own.

The course data gives rows of the same shape. In the topic `micro-batch`, partition 0 starts with these two messages:

```bash
python -m lab reset micro_batch
./rpk topic consume micro-batch -p 0 -o 0 -n 2 -f '%o %v\n'
```

```text
0 {"event_id": "evt-0002", "event_type": "booking_created", "booking_id": 1105, "user_id": 76, "listing_id": 26, "city": "Hanoi", "amount": 3600000, "event_time": "2026-03-02T09:01:08Z", "received_at": "2026-03-02T09:01:10Z"}
1 {"event_id": "evt-0007", "event_type": "booking_created", "booking_id": 1110, "user_id": 32, "listing_id": 3, "city": "Hanoi", "amount": 1050000, "event_time": "2026-03-02T09:06:12Z", "received_at": "2026-03-02T09:06:13Z"}
```

After the second exercise of this stage, their raw rows are:

```text
┌──────────┬────────────┬─────────┬─────────────────┬──────────────┐
│ event_id │ booking_id │ amount  │ kafka_partition │ kafka_offset │
│ varchar  │   int32    │  int64  │      int32      │    int64     │
├──────────┼────────────┼─────────┼─────────────────┼──────────────┤
│ evt-0002 │       1105 │ 3600000 │               0 │            0 │
│ evt-0007 │       1110 │ 1050000 │               0 │            1 │
└──────────┴────────────┴─────────┴─────────────────┴──────────────┘
```

## On top: tables people can use

Linh asks two things: what was the last fee of each listing, and how much did each listing charge in total?

The raw table cannot answer either one as it is. It has several rows per listing, and `fee-2` is in it twice.

```bash
python - <<'EOF'
import duckdb
con = duckdb.connect("data/demo_sink.duckdb")
con.execute("""CREATE OR REPLACE VIEW last_fee AS
SELECT listing_id, fee_id, fee, charged_at
FROM raw_fees
QUALIFY row_number() OVER (PARTITION BY listing_id ORDER BY charged_at DESC) = 1""")
con.sql("FROM last_fee ORDER BY listing_id").show()
con.sql("SELECT listing_id, sum(fee) AS total FROM raw_fees GROUP BY listing_id ORDER BY listing_id").show()
con.sql("""SELECT listing_id, sum(fee) AS total
FROM (SELECT DISTINCT fee_id, listing_id, fee FROM raw_fees)
GROUP BY listing_id ORDER BY listing_id""").show()
EOF
```

```text
┌────────────┬─────────┬────────┬─────────────────────┐
│ listing_id │ fee_id  │  fee   │     charged_at      │
│   int32    │ varchar │ int64  │      timestamp      │
├────────────┼─────────┼────────┼─────────────────────┤
│          7 │ fee-3   │ 150000 │ 2026-03-02 10:00:00 │
│          9 │ fee-2   │ 200000 │ 2026-03-02 09:05:00 │
└────────────┴─────────┴────────┴─────────────────────┘

┌────────────┬────────┐
│ listing_id │ total  │
│   int32    │ int128 │
├────────────┼────────┤
│          7 │ 300000 │
│          9 │ 650000 │
└────────────┴────────┘

┌────────────┬────────┐
│ listing_id │ total  │
│   int32    │ int128 │
├────────────┼────────┤
│          7 │ 300000 │
│          9 │ 450000 │
└────────────┴────────┘
```

**Newest row per thing.** `row_number()` numbers the rows of each `PARTITION BY` group, in the `ORDER BY` order. `QUALIFY ... = 1` keeps row number 1 of each group. With `DESC`, that is the newest. (This `PARTITION BY` is SQL. It has nothing to do with topic partitions.)

Newest means by the event's time, not by offset. `fee-4` of listing 9 was sent after `fee-2`, but it was charged earlier. Events can arrive out of order.

**Sum without repeats.** The first total counts `fee-2` twice: 650000. The second one reads from a subquery that keeps each event once: 450000. In that subquery, list the event's id and the columns you need. Leave out the address, because two copies of an event have two addresses.

## One file, one writer

While one program has a DuckDB file open for writing, a second program cannot open it, not even read-only:

```bash
python - <<'EOF'
import subprocess, sys, duckdb
con = duckdb.connect("data/demo_speed.duckdb")   # this program holds the file
subprocess.run([sys.executable, "-c", "import duckdb; duckdb.connect('data/demo_speed.duckdb')"])
EOF
```

The last line is this. Your path and process number differ, and `...` stands for parts cut here:

```text
_duckdb.IOException: IO Error: Could not set lock on file ".../data/demo_speed.duckdb": Conflicting lock is held in .../python3.12 (PID 93539) by user ... See also https://duckdb.org/docs/current/connect/concurrency
```

So close the file when you are done: `con.close()`. In a warehouse, the loading service handles this part for you. The raw table and the views work the same way there.

Delete the demo:

```bash
./rpk group delete demo-sink
./rpk topic delete demo-sink
rm data/demo_sink.duckdb data/demo_speed.duckdb data/demo_speed.py
```

## Common mistakes

- **One transaction per row.** It works, but it is slow.
- **Committing the offsets before the rows.** Write, `COMMIT`, then commit the offsets.
- **`SELECT DISTINCT *` to remove repeats.** The offsets differ, so every row is already distinct.
- **`sum(DISTINCT fee)`.** It drops equal amounts of different events. Listing 7 charged 150000 twice, and this gives 150000 instead of 300000.
- **Picking the newest row by offset.** Order by the event time.
- **`Could not set lock on file`.** Another program has the file open. Close it, or wait until it ends.

Press `n` and do the exercise.
