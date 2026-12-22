## Hint 1

Two things are missing: the body of the function, and telling the producer to call it.

## Hint 2

`err` is `None` when the message was stored. Use that to choose the list. `produce()` has a parameter called `on_delivery` that takes the function itself, without brackets.

## Hint 3

In the callback:

```python
if err:
    failed.append(event_id)
else:
    delivered.append(event_id)
```

In the loop, add `on_delivery=on_delivery` to `produce(...)`.
