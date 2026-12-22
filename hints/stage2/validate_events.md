## Hint 1

Write the three rules in the order of the docstring. Check that the fields exist first, or `event["amount"]` raises a `KeyError`.

## Hint 2

Loop over `REQUIRED` with `if field not in event`. Check the type with `not in TYPES`. For the amount, `isinstance(event["amount"], int)` must be true before you compare it with 0. In the main loop, `reason` decides the topic, and `headers=` takes a list of pairs.

## Hint 3

Rule 3 in `problem()`:

```python
if not isinstance(event["amount"], int) or event["amount"] <= 0:
    return "bad amount"
```

In the main loop, before the line that sends to `validate-events`:

```python
if reason:
    producer.produce("validate-events.rejected", value=value, headers=[("reason", reason)])
    continue
```
