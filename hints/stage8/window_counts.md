## Hint 1

One line in the loop. Read the time as text from the event, turn it into a datetime, find its window, add 1.

## Hint 2

`event[time_field]` is the text, `datetime.fromisoformat` parses it, `window_start(..., minutes)` finds the window. `counts` is a Counter, so a new key starts at 0.

## Hint 3

```python
counts[window_start(datetime.fromisoformat(event[time_field]), minutes)] += 1
```
