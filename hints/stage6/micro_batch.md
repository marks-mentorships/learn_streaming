## Hint 1

There are three gaps: build the rows, write them, save the group's place. Do them in that order.

## Hint 2

`msg.partition()` and `msg.offset()` give the address. The docstring shows the three statements for the write. The last step is the commit from Stage 5.

## Hint 3

```python
rows.append([event["event_id"], event["booking_id"], event["amount"], msg.partition(), msg.offset()])
```

After the inner loop:

```python
con.execute("BEGIN")
con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)", rows)
con.execute("COMMIT")
consumer.commit(asynchronous=False)
```
