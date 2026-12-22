# Partitions, keys and order

A topic is split into **partitions**. Each partition is a log of its own, with its own offsets. This page is about which message goes to which partition.

## Why partitions

One consumer can be too slow for a busy topic. With several partitions, several consumers can read the topic at the same time. In a consumer group, each partition goes to one consumer (Stage 5).

## Where order holds

Kafka keeps order **inside one partition**. Messages come out in the order they went in. Between partitions there is no order.

Kafka keeps the order in which messages were **sent**, not the order of `event_time`. A late event stays late.

A producer that has to send a message again can change the order. The setting `"enable.idempotence": True` prevents that.

## The key decides the partition

A message can have a **key**. The producer turns the key into a partition number. The same key always gives the same partition, as long as the number of partitions and the producer's settings stay the same.

So if the key is the booking id, all events of one booking are in one partition, in the order they were sent.

![Six events of bookings 1006, 1005 and 1007 go into three partitions. Booking 1006 is in partition 0, 1007 in partition 1 and 1005 in partition 2, each in the order sent. A second panel shows key = city: partition 0 holds 88 messages, partition 1 none, partition 2 holds 285.](../../images/stage3/partitions_and_keys/keys_and_partitions.png)

In Python the key is an argument of `produce()`, next to the value:

```python
producer.produce(topic, key=event["city"].encode(), value=json.dumps(event).encode())
```

- A key is **bytes**, like a value.
- `.encode()` turns text into bytes. A number has no `.encode()`, so turn it into text with `str()` first.

## No key

Without a key, this client picks a random partition and keeps using it for a few milliseconds. This is called **sticky** partitioning: messages travel in fuller batches. Which partition gets what differs from run to run. Do not rely on any pattern.

## Worked example: city as the key

Make a demo topic with 4 partitions:

```bash
./rpk topic create demo-city-key -p 4
```

Send ten events with the city as the key. This runs a short Python program straight from the terminal, in the course folder with the venv active:

```bash
python - <<'EOF'
import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

producer = Producer({"bootstrap.servers": BOOTSTRAP})
for event in booking_events(duplicates=False)[6:16]:
    producer.produce("demo-city-key", key=event["city"].encode(), value=json.dumps(event).encode())
producer.flush()
EOF
```

Print the partition and key of each message:

```bash
./rpk topic consume demo-city-key -o :end -f '%p %k\n'
```

```
0 Hoi An
0 Hoi An
1 Hanoi
1 Hanoi
1 Hanoi
1 Hanoi
1 Hanoi
1 Hanoi
1 Hanoi
2 Hue
```

- `-f` sets what is printed: `%p` is the partition, `%k` the key, `\n` ends the line.
- `-o :end` stops at the end of the topic.
- The order between partitions can differ on your screen.

Every Hanoi message is in partition 1. These partition numbers come from the Python client. `rpk` turns a key into a partition in another way, so sending the same cities with `rpk` can give other numbers. The next lesson explains why.

## A hot partition

Delete the topic, make it again, and send all 373 events with the city as the key:

```bash
./rpk topic delete demo-city-key
./rpk topic create demo-city-key -p 4
python - <<'EOF'
import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

producer = Producer({"bootstrap.servers": BOOTSTRAP})
for event in booking_events(duplicates=False):
    producer.produce("demo-city-key", key=event["city"].encode(), value=json.dumps(event).encode())
producer.flush()
EOF
./rpk topic describe demo-city-key -p
```

The last command prints one line per partition:

```
PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK
0          0       1      [0]       0                 102
1          0       1      [0]       0                 243
2          0       1      [0]       0                 28
3          0       1      [0]       0                 0
```

`HIGH-WATERMARK` is the offset the next message will get. In a new topic it is also the number of messages in the partition.

Partition 1 has 243 of 373 messages, which is 65%. Partition 3 has nothing. This is a **hot partition**: one consumer does most of the work and the others wait.

More partitions do not fix it. One key always goes to one partition, so all Hanoi events stay together whatever the number. The problem is the key: there are only 4 cities, and most events are in one.

## How to choose a key

1. Which events must stay in order together? The id they share is the candidate.
2. Check that it has many different values, and that no value is far more common than the rest.

`city` and `event_type` have only a few values. They are poor keys.

Delete the demo topic:

```bash
./rpk topic delete demo-city-key
```

## Common mistakes

- **Expecting order across the whole topic.** It holds only inside one partition.
- **A number as the key.** `produce()` needs bytes or text, so convert the number first.
- **A key with few values.** One partition fills up.
- **A different key for each event.** It spreads well, but the events of one thing no longer stay together.

Press `n` and do the exercise.
