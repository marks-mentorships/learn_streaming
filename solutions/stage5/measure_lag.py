"""Exercise: How far behind are we?

Goal: work out the lag of the group measure-lag, per partition.

Lag is the number of messages that are in the partition but not yet handled by the group:

    lag = high watermark - committed offset

- consumer.committed([TopicPartition(topic, p), ...]) gives the committed offsets of this group.id.
- consumer.get_watermark_offsets(TopicPartition(topic, p)) gives (low, high).
- A partition the group never committed comes back with a negative offset. Nothing there is handled yet,
  so count from low instead.

Try it:  python -m lab run measure_lag
Compare: ./rpk group describe measure-lag
"""

from confluent_kafka import Consumer, TopicPartition

from lab import BOOTSTRAP, report

TOPIC = "measure-lag"
consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "measure-lag", "enable.auto.commit": False})

partitions = [TopicPartition(TOPIC, p) for p in range(4)]
lag = {}
for tp in consumer.committed(partitions, timeout=10):
    low, high = consumer.get_watermark_offsets(tp, timeout=10)
    # TODO: lag for this partition. tp.offset is the committed offset
    done = tp.offset if tp.offset >= 0 else low
    lag[tp.partition] = high - done

consumer.close()
print("total lag:", sum(lag.values()))
report(lag=lag)
