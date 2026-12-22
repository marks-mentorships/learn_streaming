# Read from any place or time

Sometimes you do not want to go on where you stopped. You want one exact message, or everything since an incident began.

## subscribe or assign

| | `subscribe()` | `assign()` |
| --- | --- | --- |
| You name | topics | partitions, and where to start in each |
| Who picks the partitions | the group | you |
| Use it for | a service that runs all the time | looking at or replaying a known range |

Use one of them in a consumer, not both.

## An address: TopicPartition

`TopicPartition(topic, partition, offset)` names a place in a topic:

```python
from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, TopicPartition

consumer.assign([TopicPartition("demo-orders", 2, 100)])             # partition 2, from offset 100
consumer.assign([TopicPartition("demo-orders", 0, OFFSET_BEGINNING)])  # from the oldest message
consumer.assign([TopicPartition("demo-orders", 0, OFFSET_END)])        # only new messages
```

`assign()` takes a list, so one call can name several partitions. Each call replaces the list of the call before. The config still needs a `group.id`. `auto.offset.reset` does not choose your start when you name an offset yourself.

rpk can do the same. `-p` picks the partition and `-o` the offset. The examples on this page use the topic `start-from-time`, which holds 373 booking events in 3 partitions. Fill it first:

```bash
python -m lab reset start_from_time
```

Then read two messages from partition 2:

```bash
./rpk topic consume start-from-time -p 2 -o 100 -n 2 -f '%p %o %v\n'
```

```text
2 100 {"event_id": "evt-0306", "event_type": "booking_created", "booking_id": 1182, "user_id": 71, "listing_id": 31, "city": "Hanoi", "amount": 1200000, "event_time": "2026-03-02T10:42:41Z", "received_at": "2026-03-02T10:44:01Z"}
2 101 {"event_id": "evt-0310", "event_type": "booking_paid", "booking_id": 1157, "user_id": 49, "listing_id": 33, "city": "Da Nang", "amount": 3200000, "event_time": "2026-03-02T10:44:35Z", "received_at": "2026-03-02T10:44:36Z"}
```

## The message timestamp

Every Kafka message has a **timestamp**: milliseconds since 1 January 1970 UTC. The producer sets it when it sends, unless it passes its own, or the topic is set to `LogAppendTime` (then the broker sets it).

It is not the `event_time` inside your JSON. The broker never reads your JSON. In this topic the lab set each timestamp to the event's `received_at`.

## Find an offset by time

`offsets_for_times()` answers one question per partition: what is the first offset with a timestamp at or after this moment?

You ask with `TopicPartition` objects, and you put the **timestamp in milliseconds where the offset goes**. The answer is a list of `TopicPartition` objects with real offsets.

![Three partitions of start-from-time drawn as rows of offset boxes. A dashed line marked 11:00 UTC crosses all three. The first offset after the line is 118 in partition 0, 117 in partition 1 and 117 in partition 2.](../../images/stage4/offsets_and_time/eleven_oclock.png)

## A worked example

Where does 11:00 UTC start in each partition? And 12:00, after the last message? Save this as `demo_time.py` in the course folder:

```python
from datetime import datetime, timezone

from confluent_kafka import Consumer, TopicPartition

from lab import BOOTSTRAP

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "demo-by-time", "enable.auto.commit": False})

for hour in (11, 12):
    moment = datetime(2026, 3, 2, hour, 0, tzinfo=timezone.utc)
    ms = int(moment.timestamp() * 1000)
    asked = [TopicPartition("start-from-time", p, ms) for p in range(3)]
    found = consumer.offsets_for_times(asked)
    print(hour, ms, [tp.offset for tp in found])

consumer.close()
```

`enable.auto.commit: False` means: do not save a place for this group. Run it with `python demo_time.py`:

```text
11 1772449200000 [118, 117, 117]
12 1772452800000 [-1, -1, -1]
```

- At 11:00 the first message is at offset 118 in partition 0, and at offset 117 in the others. One moment is a different place in each partition.
- At 12:00 there is no such message, so each offset is `-1`. That is the value of `OFFSET_END`: assigning it gives you only new messages.

Always give the time a time zone (`tzinfo=timezone.utc`). Without it, Python uses the clock of your computer.

To read from there, pass the answer to `assign()` and poll. `msg.timestamp()` returns two values: the kind of timestamp, and the milliseconds.

rpk takes a time directly, with `@` and the milliseconds:

```bash
./rpk topic consume start-from-time -p 0 -o @1772449200000 -n 1 -f '%p %o %d %v\n'
```

```text
0 118 1772449252000 {"event_id": "evt-0357", "event_type": "booking_paid", "booking_id": 1164, "user_id": 25, "listing_id": 18, "city": "Hanoi", "amount": 1800000, "event_time": "2026-03-02T11:00:52Z", "received_at": "2026-03-02T11:00:52Z"}
```

`%d` is the message timestamp.

Delete the file:

```bash
rm demo_time.py
```

## When to use it

- Looking at the one message an error log points to.
- Reading again everything since an incident started.
- Running two versions of a job over the same messages and comparing the results.

## Old timestamps and retention

A topic with a time limit deletes old messages by their timestamp. If you send messages stamped with March 2026 to such a topic, they can be removed soon after. The lab creates its topics with `retention.ms=-1` (keep forever) for this reason.

## Common mistakes

- **Putting arguments in the wrong order.** It is topic, partition, then offset.
- **Using `subscribe()` when you need an exact place.** Use `assign()`.
- **Giving seconds instead of milliseconds** to `offsets_for_times()`. Multiply by 1000.
- **Expecting the timestamp to be the event time.** It is what the producer put on the message.

Press `n` and do the exercise.
