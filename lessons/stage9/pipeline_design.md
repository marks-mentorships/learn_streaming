# A pipeline that survives

You have built each part. Now put them in an order that survives a crash at any line.

## Five questions for any streaming sink

| Question | Answer in this course |
| --- | --- |
| What if a message cannot be read? | Send it to the dead letter queue (DLQ) with the error. |
| What if it comes twice? | A primary key, and `ON CONFLICT DO NOTHING`. |
| What if it comes late? | Window by `event_time`, and compute the touched windows again. |
| What if the program dies here? | Commit offsets last, so the batch is read again. |
| How do I notice that it stopped? | Watch lag, the DLQ and the newest event. |

## The order in one batch

1. Decode the messages.
2. Send the bad ones to the DLQ and call `flush()`.
3. In one transaction, write the events and the windows.
4. Commit the offsets.

![The pipeline: a topic with 3 partitions, decode, a branch down to the DLQ, a DuckDB file holding events and window_revenue, and last the committed offsets. Three lightning marks show places where a crash leads to a repeat that does no harm.](../../images/stage9/pipeline_design/whole_pipeline.png)

`flush()` returning does not prove that the broker stored the DLQ message. In a real job, pass `on_delivery` and do not commit offsets if a DLQ message failed.

DuckDB has one trap here. `executemany` with an empty list raises `InvalidInputException`. A batch of only bad messages has no rows, so guard the call:

```python
if rows:
    con.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", rows)
```

## Crash it in each gap

This was run on a demo topic with one partition and 7 messages: 5 different events, 1 repeat and 1 bad message. The program was killed in one place, then run again.

| The program dies | After the crash | After the next run |
| --- | --- | --- |
| Before the DLQ `flush()` | 0 events, DLQ 0, nothing committed | 5 events, DLQ 1, committed 7 |
| After `flush()`, before `COMMIT` | 0 events, DLQ 1, nothing committed | 5 events, DLQ 2, committed 7 |
| After `COMMIT`, before the offset commit | 5 events, DLQ 1, nothing committed | 5 events, DLQ 2, committed 7 |
| After the offset commit | 5 events, DLQ 1, committed 7 | 5 events, DLQ 1, committed 7 |

The events are right every time. The DLQ can get a message twice. That is fine: it is **at least once**, and people read it.

## What to watch

**Lag per partition.** This output comes from the demo above. 3 more messages arrived while no consumer was running. After the exercise, run the same command on your own group: `./rpk group describe booking-pipeline`.

```bash
./rpk group describe demo-pipeline
```

```text
GROUP                  demo-pipeline
COORDINATOR-NODE       0
COORDINATOR-PARTITION  __consumer_offsets/0
STATE                  Empty
BALANCER               
MEMBERS                0
TOTAL-LAG              3

TOPIC          PARTITION  CURRENT-OFFSET  LOG-START-OFFSET  LOG-END-OFFSET  LAG   MEMBER-ID  CLIENT-ID  HOST
demo-pipeline  0          7               0                 10              3                           
```

Lag that keeps growing means the consumer is stuck, stopped or too slow.

**Messages in the DLQ.** A sudden jump often means that the producer changed.

**The newest event in the table:** `SELECT max(event_time) FROM events`. If it stops moving while bookings still happen, something is broken. This also catches a producer that stopped, where lag stays 0.

## Fix a bug after the fact

1. Stop the consumer.
2. Deploy the fixed code.
3. Check that the topic still has the messages. In `./rpk group describe`, `LOG-START-OFFSET` must not be past the first one you need.
4. Remove the wrong rows.
5. Rewind the group: `./rpk group seek demo-pipeline --to start`
6. Start the consumer and let it run.

**Step 4 matters.** The sink uses `ON CONFLICT DO NOTHING`. A replay adds rows that are missing, but it does not change a row that is already there. In the demo, a bug stored every amount 1000 times too small. After a rewind the total was still `1500`. After deleting the rows and rewinding again it was `1500000`. Delete the wrong rows in `events` and the windows built from them, or write the insert as an upsert.

The rewind needs two things:

- **No running member in the group.** Otherwise rpk refuses:

```text
TOPIC          PARTITION  PRIOR-OFFSET  CURRENT-OFFSET  ERROR
demo-pipeline  0          10            0               INVALID_OPERATION: seeking a non-empty group is not allowed.
```

- **The topic still has the data.** Retention must be longer than the time it takes you to find the bug.

## What this course left out

- **Flink:** an engine that runs windows and joins on streams across many machines.
- **Kafka Connect:** ready-made connectors that move data in and out of Kafka.
- **Debezium and change data capture:** turns the changes in a database into events.
- **Schema Registry:** stores the shape of each event and refuses ones that break it.
- **Kafka operations:** running a cluster of brokers, with copies, upgrades and monitoring.

Next after this course: the capstone project. You build one small analytics stack, from an app's booking API to a dashboard.

## Common mistakes

- **Committing offsets before the write.** A crash in between loses the batch.
- **Forgetting `flush()` for the DLQ.** A crash can lose a bad message that you already committed past.
- **Expecting a replay to repair wrong rows.** With `DO NOTHING` it does not.
- **Watching only whether the process runs.** A running consumer can be stuck.

Press `n` and do the exercise.
