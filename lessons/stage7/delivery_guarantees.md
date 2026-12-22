# At most once, at least once

A program can die at any line. This page shows what that does to a sink, and which order of steps you can repair.

## Two steps, two systems

Every sink does two things with a batch:

1. **Write the result**, here rows in DuckDB.
2. **Save the offset**: commit it to the consumer group, on the broker.

The two go to two different systems. Neither knows about the other. So a crash can fall between them, and then one step is done and the other is not.

![Two timelines. Top, at most once: commit the offset, then a crash, and write rows never happens, so the batch is lost. Bottom, at least once: write rows, then a crash before the commit, so after the restart the rows are written again.](../../images/stage7/delivery_guarantees/two_orders.png)

## The order decides what a crash does

| Order | Name | A crash between the steps |
| --- | --- | --- |
| commit offset, then write | **at most once** | loses the batch |
| write, then commit offset | **at least once** | repeats the batch |

At most once: the bookmark is already past the batch. The restarted program starts after messages that were never written.

At least once: the bookmark is still before the batch. The restarted program reads it again and writes it again.

## Automatic commit can do either

The Python client commits by itself unless you turn it off: `enable.auto.commit` is `True`, every 5 seconds. It commits the position of the messages it has handed to your program. It does not ask whether you have written them.

- It commits, then you crash before the write: the messages are lost.
- You write, then crash before the next commit: the messages come again.

Which one you get depends on the moment. That is why the sinks in this course set `"enable.auto.commit": False` and call `consumer.commit()` themselves.

## Choose repeats, not losses

A repeated row can be found and removed, or never stored twice. A lost row leaves no trace. You can only repair it if somebody notices and rewinds the group while the messages are still in the topic.

So choose at least once, and make repeats harmless. The next page does the second part.

## The producer has the same problem

A producer sends a message and the answer from the broker gets lost. It sends again. Now the topic can hold the message twice.

`"enable.idempotence": True` in the producer's config stops that for the client's own retries. It does not know that your app called `produce()` twice. Those are two messages, and both are stored.

## See a loss happen

`lab.crash_point("name")` marks a line in a program. It does nothing in a normal run. With `--crash name:2` the lab kills the program there on the 2nd pass, like a power cut.

The next exercise, `commit_order`, is a sink that commits first. Run it before you change it:

```bash
python -m lab run commit_order --crash between:2
```

```text
commit_order: fresh topics, groups and sink
CRASH at between, pass 2
```

It died in the 2nd batch, after the commit and before the write. Now start it again. `again` does not reset anything:

```bash
python -m lab again commit_order
```

It waits about 6 seconds, until the broker gives up on the dead consumer. Then it prints:

```text
(292, 277)
```

The table has 292 rows and 277 different events. There are 373 events, so 96 are gone. The program ended normally. Ask the broker about the group:

```bash
./rpk group describe commit-order
```

```text
GROUP                  commit-order
COORDINATOR-NODE       0
COORDINATOR-PARTITION  __consumer_offsets/0
STATE                  Empty
BALANCER               
MEMBERS                0
TOTAL-LAG              0

TOPIC         PARTITION  CURRENT-OFFSET  LOG-START-OFFSET  LOG-END-OFFSET  LAG   MEMBER-ID  CLIENT-ID  HOST
commit-order  0          392             0                 392             0                           
```

Lag 0: the group says everything was handled. Nothing reported an error.

## Common mistakes

- **Trusting lag 0.** Lag compares offsets. It does not look at your table.
- **Leaving automatic commit on in a sink.** Then you do not choose the order.
- **Thinking `enable.idempotence` removes all duplicates.** It only covers the client's own retries.
- **Removing `crash_point` in the exercise.** The check needs it between the two steps.

Press `n` and do the exercise.
