# Committed offsets and lag

An's consumer stops at night. In the morning it must carry on where it was. It can, because its group saves its place on the broker.

## The bookmark

A **committed offset** is the group's bookmark. There is one per partition. The broker stores it in a topic called `__consumer_offsets`.

It is the offset of the **next** message to read. If you handled offset 7 last, you commit 8.

![One partition with offsets 0 to 12. The committed offset is 8, the next message to read. The high watermark is 13. Offsets 8 to 12 are shaded as lag: 13 minus 8 is 5.](../../images/stage5/committed_offsets/bookmark_and_lag.png)

## Where a consumer starts

1. The group has a committed offset for the partition: start there.
2. It has none: use `auto.offset.reset`.

So `"auto.offset.reset": "earliest"` seems to be ignored on the second run. It is for a partition with no bookmark. It also applies when the bookmark points at an offset that is gone, for example after retention deleted it.

## Automatic commit

`enable.auto.commit` is on by default. The client commits in the background every 5 seconds, and again on `close()`.

It saves what `poll()` or `consume()` **handed to you**, not what you finished. Try it. Make a topic with 10 messages:

```bash
./rpk topic create demo-letters
printf 'a\nb\nc\nd\ne\nf\ng\nh\ni\nj\n' | ./rpk topic produce demo-letters
```

Save this as `demo_auto.py` in the course folder. It takes 10 messages but finishes only 3:

```python
from confluent_kafka import Consumer

from lab import BOOTSTRAP

# enable.auto.commit is not set, so it is on
consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "demo-auto",
                     "auto.offset.reset": "earliest", "session.timeout.ms": 6000})
consumer.subscribe(["demo-letters"])
messages = consumer.consume(num_messages=10, timeout=20)
for message in messages[:3]:
    print("finished", message.value().decode())
print("poll handed out", len(messages), "and the program stops here")
consumer.close()
```

`python demo_auto.py` prints:

```text
finished a
finished b
finished c
poll handed out 10 and the program stops here
```

Now ask for the bookmark:

```bash
./rpk group describe demo-auto
```

```text
TOPIC         PARTITION  CURRENT-OFFSET  LOG-START-OFFSET  LOG-END-OFFSET  LAG   MEMBER-ID  CLIENT-ID  HOST
demo-letters  0          10              0                 10              0
```

The group says it is done with all 10. Messages `d` to `j` will not come again to this group. A crash after a background commit loses messages the same way.

## Manual commit

Turn automatic commit off, do the work, then commit. Save this as `demo_manual.py`:

```python
from confluent_kafka import Consumer

from lab import BOOTSTRAP

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "demo-manual",
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "session.timeout.ms": 6000})
consumer.subscribe(["demo-letters"])
for message in consumer.consume(num_messages=4, timeout=20):
    print(message.offset(), message.value().decode())
consumer.commit(asynchronous=False)
consumer.close()
```

- `enable.auto.commit: False`: nothing is saved unless you ask.
- `commit(asynchronous=False)`: save the position and wait for the broker's answer.

Run `python demo_manual.py` twice. The first run prints offsets 0 to 3:

```text
0 a
1 b
2 c
3 d
```

The second run carries on:

```text
4 e
5 f
6 g
7 h
```

## Lag

**Lag** is how far a group is behind, per partition:

```text
lag = high watermark - committed offset
```

The **high watermark** is the offset the next new message will get.

- Lag that jumps and shrinks again is normal.
- Lag that keeps growing means the consumer is too slow or stuck.

The group of the lag exercise is a good example. `reset` puts its topic and bookmarks in place:

```bash
python -m lab reset measure_lag
./rpk group describe measure-lag
```

```text
GROUP                  measure-lag
COORDINATOR-NODE       0
COORDINATOR-PARTITION  __consumer_offsets/2
STATE                  Empty
BALANCER
MEMBERS                0
TOTAL-LAG              206

TOPIC        PARTITION  CURRENT-OFFSET  LOG-START-OFFSET  LOG-END-OFFSET  LAG   MEMBER-ID  CLIENT-ID  HOST
measure-lag  0          94              0                 94              0
measure-lag  1          60              0                 93              33
measure-lag  2          13              0                 93              80
measure-lag  3          -               0                 93              93
```

- `CURRENT-OFFSET` is the committed offset.
- `LOG-END-OFFSET` is the high watermark.
- `LAG` is the difference.
- `-` means the group never committed this partition. Nothing there is handled, so rpk counts from `LOG-START-OFFSET`.
- `STATE Empty` means no member is running. The bookmarks stay.

In Python you ask for both numbers:

- `consumer.committed([TopicPartition(topic, partition)])` returns the committed offset in `.offset`. It is negative when there is none.
- `consumer.get_watermark_offsets(TopicPartition(topic, partition))` returns `(low, high)`.

## Rewind

You fixed a bug and want to handle old messages again. The messages are still in the topic, so move the bookmark:

```bash
./rpk group seek GROUP --to start
./rpk group seek GROUP --to end
./rpk group seek GROUP --to 1772442000
```

- `start`: read everything the topic still holds.
- `end`: skip what is waiting.
- A number: a unix time in seconds (milliseconds work too).

The group must have **no running members**. See what happens when it has one. Save this as `demo_member.py`. It joins `demo-auto` and stays until you press Enter:

```python
from confluent_kafka import Consumer

from lab import BOOTSTRAP

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "demo-auto", "session.timeout.ms": 6000})
consumer.subscribe(["demo-letters"])
while not consumer.assignment():  # joining a group happens inside poll()
    consumer.poll(0.1)
input("In the group. Press Enter to leave.")
consumer.close()
```

Run `python demo_member.py`. When it prints `In the group. Press Enter to leave.`, open another tab and try to move the bookmark:

```bash
./rpk group seek demo-auto --to start
```

The broker refuses:

```text
TOPIC         PARTITION  PRIOR-OFFSET  CURRENT-OFFSET  ERROR
demo-letters  0          10            0               INVALID_OPERATION: seeking a non-empty group is not allowed.
```

Read the `ERROR` column: nothing moved, and the command still exits with code 0. Go back to the program and press Enter. Then run the same `seek` again:

```text
TOPIC         PARTITION  PRIOR-OFFSET  CURRENT-OFFSET
demo-letters  0          10            0
```

A rewind means handling messages twice. Your sink must cope with that. Stage 7 shows how.

## Clean up

```bash
rm demo_auto.py demo_manual.py demo_member.py
./rpk group delete demo-auto demo-manual
./rpk topic delete demo-letters
```

## Common mistakes

- **Committing the last offset you handled.** The committed offset is the next one to read. `commit()` with no offsets gets this right for you.
- **Committing before the work.** A crash then skips messages.
- **Trusting automatic commit with work that can fail.** It saves what was handed out.
- **Expecting `auto.offset.reset` to rewind.** It does not rewind a group that has a valid bookmark. Use `./rpk group seek`.
- **Seeking while the consumer runs.** Stop it first.

Press `n` and do the exercise.
