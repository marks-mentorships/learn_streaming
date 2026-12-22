## Hint 1

Put a `try` around the line that fails, and decide what happens in the `except`.

## Hint 2

Catch `ValueError`. In the `except` block, produce `msg.value()` (the original bytes, not a decoded text) to the dead letter topic with a header, then `continue` so that `good` does not grow.

## Hint 3

```python
except ValueError as e:
    producer.produce("poison-message.dlq", value=msg.value(), headers=[("error", str(e))])
    continue
```
