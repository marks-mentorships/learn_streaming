## Hint 1

You need one INSERT per message, inside the inner loop.

## Hint 2

The table has six columns in the order of `CREATE TABLE`. Give `execute()` the SQL with six `?` and a list with six values. The last one is `utc(event["event_time"])`.

## Hint 3

```python
con.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)",
            [event["event_id"], event["event_type"], event["booking_id"], event["city"],
             event["amount"], utc(event["event_time"])])
```
