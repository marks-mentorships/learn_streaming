## Hint 1

Two numbers in the `assign` line are wrong, and one in the `while` line.

## Hint 2

The arguments are `TopicPartition(topic, partition, offset)`.

## Hint 3

```python
consumer.assign([TopicPartition("seek-replay", 1, 40)])
```

and `while len(event_ids) < 5:`
