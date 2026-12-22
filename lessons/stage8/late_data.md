# Watermarks and late data

The 9:00 window covers 9:00 to 9:15. When can you publish it?

- At 9:15: it is fast, but events that are still on the way are missing.
- An hour later: it is almost complete, but Linh waits an hour.

A stream never ends, so you cannot wait for "all the data". You need a rule.

## The watermark

The **watermark** is the program's guess: "I have probably seen everything up to this time."

```text
watermark = newest event time seen - allowed lateness
```

- **Allowed lateness** is how long you are willing to wait for stragglers.
- A window **closes** when its end is at or before the watermark.
- The watermark never goes back. An old event does not pull it down.

This is not the **high watermark** from the first stages. The high watermark is the offset of the next message in a partition. This watermark is a time.

## Which events are late

An event is **late** when its window has already closed. Being older than the watermark is not enough: if its window is still open, the event is counted.

![A chart with event time going up and order of arrival going right. A staircase shows the watermark. The event 09:14 is below the staircase after window 09:00 closed, so it is circled as late. The event 09:17 is also below the staircase, but its window is still open, so it is counted.](../../images/stage8/late_data/watermark_staircase.png)

The picture uses 0 minutes of allowed lateness. It adds a fifth event, 09:17, after the four in the tables below.

## Four events, step by step

15-minute windows. Events arrive in this order: 09:01, 09:16, 09:14, 09:20.

For each event: first decide whether it is late, using the watermark from **before** this event. Then move the watermark. Then close the windows that ended.

With **0 minutes** of allowed lateness:

| Event | Watermark before | Late or counted | Watermark after | Windows closed |
| --- | --- | --- | --- | --- |
| 09:01 | none | counted in 09:00 | 09:01 | |
| 09:16 | 09:01 | counted in 09:15 | 09:16 | 09:00 |
| 09:14 | 09:16 | **late** | 09:16 | |
| 09:20 | 09:16 | counted in 09:15 | 09:20 | |

With **5 minutes**:

| Event | Watermark before | Late or counted | Watermark after | Windows closed |
| --- | --- | --- | --- | --- |
| 09:01 | none | counted in 09:00 | 08:56 | |
| 09:16 | 08:56 | counted in 09:15 | 09:11 | |
| 09:14 | 09:11 | counted in 09:00 | 09:11 | |
| 09:20 | 09:11 | counted in 09:15 | 09:15 | 09:00 |

In the last row the watermark equals the end of the 09:00 window, so the window closes. In both tables, window 09:15 is still open when the events run out. The exercise closes it then, because its list has an end. A real stream has no end. A watermark needs new events to move, so when a topic goes quiet, the last window stays open.

## The price of waiting

The course data, 373 events, 15-minute windows:

| Allowed lateness | Late events |
| --- | --- |
| 0 minutes | 20 |
| 5 minutes | 10 |
| 30 minutes | 0 |

More allowed lateness means fewer late events, and results that come later.

## What to do with a late event

- **Drop it and count it.** Simple. Watch the count.
- **Put it in a side topic.** Somebody can look at it later.
- **Correct the window.** Publish a new number for a window you already published.

## Correct a window: compute it again

To correct a window, store the events and compute the window again from them. Do not add to the old total.

This program sends the same batch of two events twice. One table adds to its total. The other computes the window again and replaces the row:

```python
import duckdb

con = duckdb.connect()
con.execute("CREATE TABLE demo_events (event_id VARCHAR PRIMARY KEY, event_time TIMESTAMP)")
con.execute("CREATE TABLE added (window_start TIMESTAMP PRIMARY KEY, events BIGINT)")
con.execute("CREATE TABLE recomputed (window_start TIMESTAMP PRIMARY KEY, events BIGINT)")
batch = [["a", "2026-03-02 14:02:00"], ["b", "2026-03-02 14:07:00"]]

for delivery in (1, 2):  # the same batch arrives twice
    con.executemany("INSERT INTO demo_events VALUES (?, ?) ON CONFLICT DO NOTHING", batch)
    con.execute("""INSERT INTO added VALUES ('2026-03-02 14:00:00', 2)
        ON CONFLICT DO UPDATE SET events = events + excluded.events""")
    con.execute("""INSERT OR REPLACE INTO recomputed
        SELECT time_bucket(INTERVAL 10 MINUTE, event_time), count(*) FROM demo_events GROUP BY 1""")
    print("delivery", delivery,
          "added:", con.execute("SELECT events FROM added").fetchone()[0],
          "recomputed:", con.execute("SELECT events FROM recomputed").fetchone()[0])

after = "2026-03-02 14:05:00"
print(con.execute("SELECT event_id FROM demo_events WHERE event_time > ?", [after]).fetchall())
```

```text
delivery 1 added: 2 recomputed: 2
delivery 2 added: 4 recomputed: 2
[('b',)]
```

- `ON CONFLICT DO NOTHING` stores each `event_id` once.
- `added` counted the repeat. It is wrong.
- `INSERT OR REPLACE` writes the row, or replaces the row with the same primary key. Run it as often as you like: the result is the same. It is **idempotent**.
- A `?` in the SQL is filled from the list that you pass to `execute`.

A late event is handled the same way. It is stored, and its window is computed again.

In the `window_sink` exercise, `lab.crash_point("after_write")` can kill your program after the database write and before the offset commit. The next run then reads that batch again. To try it yourself:

```bash
python -m lab run window_sink --crash after_write:3
python -m lab again window_sink
```

`run` resets the exercise and runs your file. `--crash after_write:3` kills it on the third batch. `again` runs it once more without a reset.

## Stream engines

Stream engines such as Flink and Spark close windows with a watermark for you. The idea is the same, the names differ. What this page calls allowed lateness is the "out-of-orderness" bound in Flink and the watermark "threshold" in Spark. Flink also has a setting called "allowed lateness", which is something else: extra time for late events after the watermark has passed a window's end.

## Common mistakes

- **Mixing up the two watermarks.** The high watermark is an offset. This watermark is a time.
- **Letting the watermark go back.** Keep the larger of the old and the new value.
- **Calling an event late because it is old.** Late means its window has closed.
- **Adding a late or repeated event to a total.** Compute the window again instead.
- **Waiting for the last window on a quiet topic.** It does not close by itself.

Press `n` and do the exercise.
