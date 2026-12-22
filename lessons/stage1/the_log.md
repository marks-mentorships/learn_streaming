# Topics, offsets and the log

This page shows how a broker stores messages: in logs. Everything later in the course builds on it.

## A topic is a named log

A **topic** is a named log of messages. A **log** is a list that only grows at the end:

- A new message goes at the end.
- Nothing in the middle changes.

This is why a topic can be fast: the broker only adds to the end and reads forward. It is also why many programs can read the same topic at once. Nobody edits what the others are reading.

## Partitions and offsets

A topic is cut into **partitions**. Each partition is its own log.

The **offset** is the position of a message inside its partition. Offsets start at 0 in every partition and are never used twice.

So one message has one address: **topic, partition, offset**. "Offset 3" alone is not an address, because every partition has its own offset 3.

![Three logs: partition 0, 1 and 2 of the topic seek-replay, each with offsets counting from 0. An arrow points past the last message of partition 0: next message, offset 125, the high watermark. Two readers stand under partition 1 at different offsets.](../../images/stage1/the_log/three_logs.png)

## The high watermark

The **high watermark** is the offset that the next message in a partition will get.

Fill a topic with 373 booking events and look at it. (`seek_replay` is an exercise of Stage 4. Its topic is a good example.)

```bash
python -m lab reset seek_replay
./rpk topic describe seek-replay -p
```

```text
PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK
0          0       1      [0]       0                 125
1          0       1      [0]       0                 124
2          0       1      [0]       0                 124
```

Read one row at a time:

- `PARTITION` is the partition number.
- `LOG-START-OFFSET` is the oldest offset that is still there.
- `HIGH-WATERMARK` is the offset of the next message. It is in the last column.
- `LEADER`, `EPOCH` and `REPLICAS` are about copies on several brokers. You run one broker, so ignore them.

Partition 0 holds offsets 0 to 124. Its next message gets offset 125. The topic holds 125 + 124 + 124 = 373 messages. (Subtract `LOG-START-OFFSET` when it is not 0.)

## Reading moves the reader, not the log

Read the message at partition 0, offset 3:

```bash
./rpk topic consume seek-replay -p 0 -o 3 -n 1
```

```text
{
  "topic": "seek-replay",
  "value": "{\"event_id\": \"evt-0011\", \"event_type\": \"booking_paid\", \"booking_id\": 1116, \"user_id\": 3, \"listing_id\": 40, \"city\": \"Hanoi\", \"amount\": 1050000, \"event_time\": \"2026-03-02T09:08:33Z\", \"received_at\": \"2026-03-02T09:08:33Z\"}",
  "timestamp": 1797945474364,
  "partition": 0,
  "offset": 3
}
```

`-p` picks the partition, `-o` the offset to start at, and `-n` how many messages to read. Your `timestamp` will differ.

Run the same command again. You get the same message, and the high watermarks do not move.

In a **queue**, a message is gone once somebody takes it. In a log it stays. Each reader only keeps its own place. In the picture, a revenue table is at offset 2 while an alert program is at offset 122.

## What is in a message

| Part | What it is |
| --- | --- |
| **key** | Optional. Often names the thing the message is about, such as a booking. |
| **value** | The content. Here, the JSON of one event. |
| **headers** | Optional extra name and value pairs. |
| **timestamp** | A time in milliseconds. By default the client sets it when it sends. |

The key and the value are **bytes**. The broker does not know what JSON is. It stores what you send and gives it back.

## Make your own topic

Create a topic with 2 partitions that keeps messages for one hour:

```bash
./rpk topic create demo-orders -p 2 -c retention.ms=3600000
```

```text
TOPIC        STATUS
demo-orders  OK
```

- `-p` sets the number of partitions.
- `-c name=value` sets a topic setting. `retention.ms` is how long messages are kept, in milliseconds.

`./rpk topic describe demo-orders` shows the partition count and all settings. `./rpk topic create --help` lists the flags.

Send two messages to partition 0. The second one has a key (`-k`) and a header (`-H`):

```bash
echo 'first order' | ./rpk topic produce demo-orders -p 0
echo 'second order' | ./rpk topic produce demo-orders -p 0 -k A -H source=app
./rpk topic consume demo-orders -p 0 -o start -n 2
```

```text
Produced to partition 0 at offset 0 with timestamp 1797945478040.
Produced to partition 0 at offset 1 with timestamp 1797945478214.
{
  "topic": "demo-orders",
  "value": "first order",
  "timestamp": 1797945478040,
  "partition": 0,
  "offset": 0
}
{
  "topic": "demo-orders",
  "key": "A",
  "value": "second order",
  "headers": [
    {
      "key": "source",
      "value": "app"
    }
  ],
  "timestamp": 1797945478214,
  "partition": 0,
  "offset": 1
}
```

`-o start` begins at the oldest message. Now delete the demo topic:

```bash
./rpk topic delete demo-orders
```

## Shorter output, and when consume stops

`-f` sets your own output format: `%p` is the partition, `%o` the offset, `%v` the value, and `\n` starts a new line.

```bash
./rpk topic consume seek-replay -p 0 -o 3 -n 2 -f '%p %o %v\n'
```

```text
0 3 {"event_id": "evt-0011", "event_type": "booking_paid", "booking_id": 1116, "user_id": 3, "listing_id": 40, "city": "Hanoi", "amount": 1050000, "event_time": "2026-03-02T09:08:33Z", "received_at": "2026-03-02T09:08:33Z"}
0 4 {"event_id": "evt-0016", "event_type": "booking_created", "booking_id": 1075, "user_id": 72, "listing_id": 25, "city": "Hoi An", "amount": 1600000, "event_time": "2026-03-02T09:10:59Z", "received_at": "2026-03-02T09:10:59Z"}
```

`consume` waits for new messages unless you give it an end:

- `-n 2` stops after 2 messages.
- `-o :end` reads up to the messages that are there now, then stops.
- Without either, press Ctrl + C to stop it.

## Common mistakes

- **Running `consume` with no end and thinking it hangs.** It is waiting for the next message. Press Ctrl + C.
- **Giving an offset without a partition.** Offset 3 exists in every partition. Use `-p` too.
- **Thinking a read removes the message.** It does not. The next reader gets it too.
- **Reading the high watermark as the last offset.** A high watermark of 125 means the last offset is 124.

Press `n` and do the exercise.
