# When batch is the better answer

Somebody asks An for a "real-time" number. An can now build a stream. That does not mean An should.

A **batch** job runs at a set time, reads the data that is there, writes the result and stops. A **stream** job runs all the time and handles each message as it arrives.

## The question that decides

**Does a person or a program act on the result within minutes?**

If yes, stream. If no, use batch.

![A line from "once a month" to "within a second" with six requests on it. A violet line at "minutes" splits it. Left, batch: owner newsletter list, cleaning plan, city occupancy table. Right, stream: server error alert, booked room hidden in the app, spam message blocked.](../../images/stage9/batch_or_stream/minutes_line.png)

## What a stream costs

You have now met all of these:

- A program that runs day and night.
- Somebody who wakes up when it stops.
- Repeated messages, so the sink must be idempotent.
- Late data, so you need event time, windows and a rule for stragglers.
- Replays after a bug, so you plan offsets and retention.

## What batch gives you

- The whole data at once. A late event is in the table by the next run or the one after.
- A simple rerun. Something broke? Run the job again.
- A query you can read.

A job every hour, or every 15 minutes, is still batch. It answers most "real-time" requests.

## Good reasons to stream

- Fraud checks: the decision must come before the money moves.
- Alerts: somebody has to react now.
- Live availability: a booked room must not stay on sale.
- One source that feeds many systems. Each reads the topic with its own consumer group.

## Both together

Many teams do this:

1. Collect events in a topic all the time.
2. Load them into the warehouse in small batches.
3. Model them there, in SQL.

## Ask back

"What will you do differently if you know it five minutes earlier?"

**Worked example.** Linh says: "The cleaning dashboard should be real time."

| An asks | Linh answers |
| --- | --- |
| Who looks at it? | The cleaning team lead. |
| When? | At 16:00, to plan tomorrow. |
| What changes if it is five minutes fresher? | Nothing. |

A batch job at 15:30 is enough. No program has to run all day.

## Check the stream with a batch

A stream can be wrong without any error. So recompute yesterday from the raw events in one batch query, and compare. This finds bugs that no alert will.

The raw events hold every delivery, repeats included. Remove the repeats first. If you do not, the batch counts an event twice and reports a difference that is not real.

To compare two results in SQL you need two things:

- `FULL JOIN ... USING (key)` keeps the rows that only one side has. The missing side is `NULL`. A plain `JOIN` drops them.
- `a IS DISTINCT FROM b` is like `a <> b`, but it also answers true or false when a side is `NULL`.

Save this as `demo_join.py` in the course folder. It compares bookings per city from an app with a recount:

```python
import duckdb

con = duckdb.connect()
con.sql("CREATE TABLE app AS FROM (VALUES ('Da Nang', 12), ('Hoi An', 7), ('Hue', 4)) t(city, bookings)")
con.sql("CREATE TABLE recount AS FROM (VALUES ('Da Nang', 12), ('Hoi An', 9), ('Hanoi', 20)) t(city, bookings)")
con.sql("""
SELECT city, a.bookings AS app, r.bookings AS recount,
       a.bookings <> r.bookings AS not_equal,
       a.bookings IS DISTINCT FROM r.bookings AS is_distinct
FROM app a FULL JOIN recount r USING (city)
ORDER BY city
""").show()
```

```bash
python demo_join.py
```

```text
┌─────────┬───────┬─────────┬───────────┬─────────────┐
│  city   │  app  │ recount │ not_equal │ is_distinct │
│ varchar │ int32 │  int32  │  boolean  │   boolean   │
├─────────┼───────┼─────────┼───────────┼─────────────┤
│ Da Nang │    12 │      12 │ false     │ false       │
│ Hanoi   │  NULL │      20 │ NULL      │ true        │
│ Hoi An  │     7 │       9 │ true      │ true        │
│ Hue     │     4 │    NULL │ NULL      │ true        │
└─────────┴───────┴─────────┴───────────┴─────────────┘
```

Look at `Hanoi` and `Hue`. Each is on one side only, and `not_equal` is `NULL`. `WHERE` keeps only rows that are true, so `WHERE a.bookings <> r.bookings` would hide both. `IS DISTINCT FROM` keeps them.

Delete the file:

```bash
rm demo_join.py
```

## Common mistakes

- **Taking "real time" as a deadline.** Ask who acts, and how soon.
- **Streaming because you can.** Then somebody has to keep it running.
- **Comparing with `<>`.** Rows that are missing on one side disappear from the result.
- **Recomputing from raw events with the repeats still in.**

Press `n` and do the exercise.
