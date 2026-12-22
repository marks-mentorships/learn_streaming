# What exactly once means

You will hear "exactly once". This page shows what a Kafka transaction covers, and where it stops.

## The effect, not the delivery

A message may travel twice. **Exactly once** means its result counts once. You already did that with an idempotent sink.

Kafka adds one tool for programs that write to Kafka: the **transaction**.

## A transactional producer

A transaction groups messages, also across topics. A reader that asks for committed messages sees all of them or none.

| Call | What it does |
| --- | --- |
| `producer.init_transactions()` | once, at the start |
| `producer.begin_transaction()` | before the first message of a group |
| `producer.commit_transaction()` | all of them become visible |
| `producer.abort_transaction()` | none of them do |

The producer needs a `transactional.id` in its config: a fixed name for this program.

![A box labelled Kafka transaction around two topics, with a commit stamp. Outside the box, a DuckDB table and an email, labelled not covered.](../../images/stage7/exactly_once/transaction_edge.png)

## Commit one, abort one

Make two demo topics:

```bash
./rpk topic create demo-tx-a demo-tx-b
```

```text
TOPIC      STATUS
demo-tx-a  OK
demo-tx-b  OK
```

The first transaction is committed, the second aborted. Then two readers read `demo-tx-a`. Run this from the course folder:

```bash
python <<'EOF'
from confluent_kafka import Consumer, Producer, TopicPartition
from lab import BOOTSTRAP, batches

producer = Producer({"bootstrap.servers": BOOTSTRAP, "transactional.id": "demo-tx"})
producer.init_transactions()

producer.begin_transaction()
producer.produce("demo-tx-a", value=b"room 1 booked")
producer.produce("demo-tx-b", value=b"room 1 paid")
producer.commit_transaction()

producer.begin_transaction()
producer.produce("demo-tx-a", value=b"room 2 booked")
producer.flush()  # the message is on the broker now
producer.abort_transaction()

for level in ("read_committed", "read_uncommitted"):
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "demo-tx-reader",
                         "enable.partition.eof": True, "isolation.level": level})
    consumer.assign([TopicPartition("demo-tx-a", 0, 0)])
    values = [m.value().decode() for batch in batches(consumer) for m in batch]
    print(level, values)
    consumer.close()
EOF
```

```text
read_committed ['room 1 booked']
read_uncommitted ['room 1 booked', 'room 2 booked']
```

**An aborted message is still in the log.** A reader with `isolation.level` set to `read_committed` skips it. That is the default of this Python client.

`rpk` shows aborted messages unless you ask it not to:

```bash
./rpk topic consume demo-tx-a -o :end -f '%o %v\n'
```

```text
1 room 1 booked
4 room 2 booked
```

```bash
./rpk topic consume demo-tx-a -o :end --read-committed -f '%o %v\n'
```

```text
1 room 1 booked
```

The offsets have gaps. The broker also writes its own marker records into the log, to track the transaction. They take offsets, and readers do not show them. So on a topic with transactions, the high watermark is not a message count:

```bash
./rpk topic describe demo-tx-a -p
```

```text
PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK
0          0       1      [0]       0                 6
```

Two messages, high watermark 6. Delete the demo topics:

```bash
./rpk topic delete demo-tx-a demo-tx-b
```

## The fixed name

`transactional.id` must stay the same when the program restarts. When a program with the same name starts, the broker shuts out the old one. If the old copy is still alive, its commit fails with this error:

```text
This instance has been fenced by a newer instance
```

So a half-dead program cannot finish its work next to the new one.

## Offsets can be part of it

A program that reads one topic and writes another can put its consumer offsets in the same transaction, with `producer.send_offsets_to_transaction()`. Then the output and the bookmark change together. This is what "exactly once" means inside Kafka. The exercise does not need it.

## Where it stops

A Kafka transaction ends at the edge of Kafka. A row in DuckDB, an email or a card payment is not part of it. If the transaction aborts, a sent email stays sent. For a table outside Kafka you need an idempotent sink.

So a common recipe for analytics pipelines is **at-least-once delivery plus an idempotent sink**.

## Common mistakes

- **Calling `init_transactions()` in the loop.** Call it once, before the loop.
- **Catching an error and not aborting.** The transaction stays open, and the next `begin_transaction()` fails.
- **Expecting `abort_transaction()` to delete messages.** They stay in the log. Readers with `read_committed` skip them.
- **Thinking the transaction protects your database.** It only covers Kafka.

Press `n` and do the exercise.
