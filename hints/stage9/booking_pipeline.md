## Hint 1

Build it in steps and run it after each one: first decode and count, then the DLQ, then the events, then the windows, then the commit. Your files from `poison_message`, `dedupe_sink` and `window_sink` hold every part.

## Hint 2

Collect `rows` in an inner loop with `try` and `except`. After it: `producer.flush()`, `BEGIN`, the insert with `ON CONFLICT DO NOTHING`, one `INSERT OR REPLACE` per touched window, `COMMIT`. The offsets are committed after `crash_point`.

## Hint 3

The touched windows:

```python
{window_start(row[5], 30) for row in rows if row[1] == "booking_paid"}
```

For each one, run the same `INSERT OR REPLACE` as in `window_sink`. The last line of the loop is `consumer.commit(asynchronous=False)`.
