## Hint 1

`start` is a list of three `TopicPartition` objects with offset 0. You want the same list with better offsets, and the consumer can look them up.

## Hint 2

Give `consumer.offsets_for_times` a list with `ten_ms` in the place of the offset. What it returns can go straight into `assign`.

## Hint 3

```python
start = consumer.offsets_for_times([TopicPartition(TOPIC, p, ten_ms) for p in range(3)])
```
