## Hint 1

Run it twice (`python -m lab run manual_commit`, then `python -m lab again manual_commit`) and compare the "handled" lines. What does the second run not know?

## Hint 2

The docstring shows the call. It belongs after the work is done and before the consumer closes.

## Hint 3

```python
consumer.commit(asynchronous=False)
```
