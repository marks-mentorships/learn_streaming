## Hint 1

Look at the lines under the TODO. Which step can be repeated without losing anything? That one goes first.

## Hint 2

Move the three DuckDB lines above the commit (`BEGIN`, the insert and `COMMIT`). Leave `crash_point("between")` between the two steps: the check needs it.

## Hint 3

```python
    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?)", rows)
    con.execute("COMMIT")
    crash_point("between")
    consumer.commit(asynchronous=False)
```
