# Glossary

Words used in this course. The words every course shares (stage, item, lesson, exercise) are in the [engine glossary](https://github.com/marks-mentorships/learn_engine/blob/main/GLOSSARY.md).

## The log

**Event**:
A fact with a time: something that happened, such as "booking 1105 was created at 09:01:08". It never changes.

**Message**:
What Kafka carries: a key, a value, headers and a timestamp. In this course the value is the JSON of one event.
_Avoid_: Record

**Stream**:
Events that keep arriving, with no last one.

**Kafka**:
The protocol and its ideas: topics, partitions, offsets, consumer groups. Apache Kafka is also the first program that speaks it.

**Redpanda**:
The broker this course runs. It is a separate program that speaks the Kafka protocol.

**Broker**:
The program that stores messages and serves them to clients.
_Avoid_: Server

**rpk**:
Redpanda's command-line tool. In this course `./rpk` runs it inside the container.

**Topic**:
A named log of messages. New messages go at the end.
_Avoid_: Queue

**Partition**:
One part of a topic, and a log of its own. Order is only guaranteed inside one partition.

**Offset**:
The position of a message in its partition. The first message of a new partition has offset 0.

**High watermark**:
The offset that the next message in a partition will get, as `./rpk topic describe -p` shows it. It has nothing to do with the watermark of event time.

**Retention**:
How long, or how much, a topic keeps before the broker deletes old messages.

**Compaction**:
Cleaning a topic by key: the broker keeps at least the newest message of each key and removes older ones later.

**Tombstone**:
A message with a key and no value. In a compacted topic it says that the key is deleted.

## Producers

**Producer**:
A program that sends messages to a topic.

**Delivery report**:
The answer for one message: it was stored at this partition and offset, or it failed with this error.

**Key**:
Bytes that travel with a message. Messages with the same key go to the same partition, as long as the partitioner and the number of partitions stay the same.

**Partitioner**:
The function that picks the partition, usually from a hash of the key.

**Hot partition**:
A partition that gets far more messages than the others, because one key is far more common.

## Consumers

**Consumer**:
A program that reads messages from a topic. Reading does not remove them.

**Poll loop**:
The loop at the heart of a consumer: ask for the next message, handle it, ask again.

**Poison message**:
A message that the consumer cannot handle. Without care it stops the program each time it is read.

**Dead letter queue (DLQ)**:
A topic for messages that could not be handled, kept so that somebody can look at them.

**Consumer group**:
Consumers with the same `group.id` that share the partitions of a topic. Each partition goes to one consumer of the group.

**Rebalance**:
The moment a group shares its partitions again, because a consumer joined or left.

**Committed offset**:
The bookmark of a group in one partition: the offset of the next message to read.

**Lag**:
How far a group is behind: the high watermark minus the committed offset, per partition.

**Replay**:
Reading messages again from an earlier offset.

## Delivery and sinks

**Sink**:
The place a consumer writes to. In this course it is a DuckDB file.

**Micro-batch**:
A small group of messages that is loaded together, in one transaction.

**At most once**:
Each message is handled once or not at all. A crash can lose messages. It happens when you commit the offset before the work.

**At least once**:
Each message is handled once or more. A crash can repeat messages. It happens when you commit the offset after the work.

**Idempotent**:
Doing it twice gives the same result as doing it once.

**Upsert**:
Insert a row, or update it when its key is already there.

**Kafka transaction**:
Several messages, and also offsets, that become visible together or not at all to consumers that read only committed messages.

**Exactly once**:
The result is as if each message was handled once. Kafka transactions give it from topic to topic. For a database you need an idempotent sink, or offsets stored in the same transaction as the rows.

## Time

**Event time**:
When something happened in the real world. In the data it is `event_time`.

**Processing time**:
When the system handled the event. In the data `received_at` stands for it.

**Window**:
A stretch of time over which you count or sum.

**Tumbling window**:
A window of fixed length that starts where the last one ends, so each event belongs to exactly one.

**Late event**:
An event that arrives after the watermark has already closed its window. You can drop and count it, put it in a side topic, or correct the window.

**Watermark**:
A moving limit in event time: "I expect no more events from before this moment". It decides when a window is finished. It is not the high watermark of a partition.

**Reconciliation**:
Comparing the result of a stream with a batch over the same data, to find what is missing or different.
