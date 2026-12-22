## Hint 1

Do the three steps in the order of the docstring, for one event at a time. Step 1 uses the watermark from before this event.

## Hint 2

Step 1: late means `start + size <= watermark`, and only when there is a watermark. Step 2: `max` of the old watermark and `moment - allowed`. Step 3: collect the finished windows in a list first, then pop them, because you cannot change a dict while you loop over it.

## Hint 3

Step 1:

```python
if watermark is not None and start + size <= watermark:
    late.append(event["event_id"])
else:
    open_windows[start] = open_windows.get(start, 0) + 1
```

Step 2:

```python
watermark = max(watermark or moment - allowed, moment - allowed)
```

Step 3:

```python
for done in [s for s in open_windows if s + size <= watermark]:
    closed[done] = open_windows.pop(done)
```
