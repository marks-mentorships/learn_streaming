## Hint 1

Remove the `break`. The text at the top of the file lists the four steps of the loop in order. Two of them end with going round again or raising.

## Hint 2

`msg = consumer.poll(1.0)`. If it is `None`, `continue`. If `msg.error()` is set, `raise KafkaException(msg.error())`. After that, `json.loads(msg.value())` is the event.

## Hint 3

These are the last two lines of the loop:

```python
event = json.loads(msg.value())
counts[event["event_type"]] += 1
```
