## Hint 1

The loop does nothing with `event` yet. Something also has to happen after the loop, before the program ends.

## Hint 2

`producer.produce(topic, value=...)` takes bytes. `json.dumps(event)` gives you a string, and strings have `.encode()`. After the loop, `producer.flush()` waits for delivery.

## Hint 3

In the loop:

```python
producer.produce(TOPIC, value=json.dumps(event).encode())
```

After the loop: `producer.flush()`.
