# Idempotent consumers

With at least once, a message can reach your sink twice. This page shows three ways to get the same result anyway.

## Idempotent

An operation is **idempotent** when doing it twice gives the same result as doing it once.

| Operation | Twice gives | Idempotent? |
| --- | --- | --- |
| set booking 1116 to paid | paid | yes |
| add 100,000 to revenue | 200,000 | no |
| insert a row into a table with no key | two rows | no |

![The same message arrives twice at three doors. Door 1 checks a list of ids and skips the second copy. Door 2 compares two times and changes nothing. Door 3 keeps the bookmark in the same box as the rows.](../../images/stage7/idempotent_consumers/three_doors.png)

The examples below use a list of extras and prices, in DuckDB in memory. To run them, put these two lines at the top of a file such as `demo.py`, add the blocks below in order, and run `python demo.py`:

```python
import duckdb

con = duckdb.connect()  # in memory, gone when the program ends
```

## Pattern 1: a key for each event

Give the table a **primary key**: a column that cannot hold the same value twice. An event id is a good one. Then tell the INSERT to skip a row whose key is there.

```python
rows = [["p-1", "clean", 100_000], ["p-2", "breakfast", 80_000], ["p-3", "pickup", 150_000]]

con.execute("CREATE TABLE plain (id VARCHAR, item VARCHAR, price BIGINT)")
con.execute("CREATE TABLE keyed (id VARCHAR PRIMARY KEY, item VARCHAR, price BIGINT)")
for attempt in (1, 2):
    con.executemany("INSERT INTO plain VALUES (?, ?, ?)", rows)
    con.executemany("INSERT INTO keyed VALUES (?, ?, ?) ON CONFLICT DO NOTHING", rows)
    print("insert", attempt,
          "plain:", con.execute("SELECT count(*) FROM plain").fetchone()[0],
          "keyed:", con.execute("SELECT count(*) FROM keyed").fetchone()[0])
```

```text
insert 1 plain: 3 keyed: 3
insert 2 plain: 6 keyed: 3
```

- `PRIMARY KEY` makes a second row with the same id an error.
- `ON CONFLICT DO NOTHING` turns that error into a skip.

`ON CONFLICT` needs the key. Using it on the table `plain` raises this error:

```text
_duckdb.BinderException: Binder Error: There are no UNIQUE/PRIMARY KEY constraints that refer to this table, specify ON CONFLICT columns manually
```

This also removes repeats that the app sent itself, because both copies carry the same event id.

## Pattern 2: an upsert that checks the time

A current-state table has one row per thing. A new event changes the row. This is an **upsert**: insert, or update if the key is there.

Events do not always arrive in the order they happened. So change the row only when the incoming event is newer.

```python
con.execute("CREATE TABLE price (listing_id INTEGER PRIMARY KEY, price BIGINT, changed VARCHAR)")
upsert = """INSERT INTO price VALUES (?, ?, ?)
    ON CONFLICT (listing_id) DO UPDATE SET price = excluded.price, changed = excluded.changed
    WHERE excluded.changed > price.changed"""
for row in ([7, 450_000, "10:00"], [7, 600_000, "10:30"], [7, 500_000, "10:15"]):
    con.execute(upsert, row)
    print("in", row, "-> table", con.execute("SELECT * FROM price").fetchone())
```

```text
in [7, 450000, '10:00'] -> table (7, 450000, '10:00')
in [7, 600000, '10:30'] -> table (7, 600000, '10:30')
in [7, 500000, '10:15'] -> table (7, 600000, '10:30')
```

- `ON CONFLICT (listing_id) DO UPDATE SET` says what to change when the key is there.
- `excluded` is the row that wanted to come in. `price.` is the row already in the table.
- `WHERE` decides. The 10:15 price arrived last, but it is older, so nothing changed.

## Pattern 3: offsets inside the sink

Sometimes messages have no id. Then save the rows **and** the position in the same database, in one **transaction**: a group of changes that all happen or none do.

```python
con.execute("BEGIN")
con.execute("INSERT INTO plain VALUES ('p-4', 'late checkout', 200000)")
print("inside the transaction:", con.execute("SELECT count(*) FROM plain").fetchone()[0])
con.execute("ROLLBACK")
print("after ROLLBACK:", con.execute("SELECT count(*) FROM plain").fetchone()[0])
```

```text
inside the transaction: 7
after ROLLBACK: 6
```

`COMMIT` keeps the changes. `ROLLBACK`, or a crash before `COMMIT`, undoes all of them.

![One DuckDB transaction holds two tables, deliveries and kafka_offsets. A crash before COMMIT undoes both. At start the consumer reads kafka_offsets and assigns itself to those positions.](../../images/stage7/idempotent_consumers/one_box.png)

`fetchall()` returns a list of pairs, and `dict()` turns pairs into a dict:

```python
print(dict(con.execute("SELECT * FROM (VALUES (0, 12), (1, 9))").fetchall()))
```

```text
{0: 12, 1: 9}
```

The sink then works like this:

1. At the start, read the saved positions from your offsets table into a dict `{partition: next_offset}`.
2. Tell the consumer where to start, with `assign()` in place of `subscribe()`. Each `TopicPartition(topic, partition, offset)` is one start position.
3. For each batch: `BEGIN`, write the rows, write the positions, `COMMIT`.

The position to save is the **next** offset to read: the last message's offset + 1.

The consumer group is no longer the bookmark. Your table is.

Delete your file: `rm demo.py`.

## Which one when

| Pattern | Use it for | Rewind (read old messages again) | Repeats that are already in the topic |
| --- | --- | --- | --- |
| 1: event key | tables of events | safe | stored once |
| 2: upsert with a time check | current-state tables | safe | change nothing |
| 3: offsets in the sink | messages with no id | rewinding the group does nothing, the table holds the position | kept |

Pattern 3 writes nothing twice after a crash. It cannot tell that two messages in the topic are the same event.

In a data warehouse the same ideas are called `MERGE`, and incremental models with a unique key.

## Common mistakes

- **Adding `PRIMARY KEY` and running `again`.** `CREATE TABLE IF NOT EXISTS` does not change a table that exists. Use `python -m lab run`, which starts fresh.
- **Letting the last arrival win.** `INSERT OR REPLACE` does that. An old event can overwrite a newer one.
- **Saving the last offset read.** Save that offset + 1, or the last message is read again.
- **Writing the rows and the offsets in two transactions.** A crash can fall between them again.

Press `n` and do the exercise.
