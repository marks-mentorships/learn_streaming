## Hint 1

The end notice comes back as an "error". Look at its code before you raise.

## Hint 2

Compare `msg.error().code()` with `KafkaError._PARTITION_EOF`. When they are equal, remember which partition ended and go round again.

## Hint 3

```python
if msg.error().code() == KafkaError._PARTITION_EOF:
    ended.add(msg.partition())
    continue
```

At the end of the loop: `total += 1`.
