## Hint 1

There are two gaps. At the start, load the saved positions. In the loop, make the insert and the saving of the positions one unit.

## Hint 2

`con.execute("SELECT ...").fetchall()` gives a list of pairs, and `dict()` turns pairs into a dict. In the loop, `BEGIN` goes before the rows. After `crash_point`, write `next_offsets` to `kafka_offsets` and then `COMMIT`.

## Hint 3

At the start:

```python
saved = dict(con.execute("SELECT kafka_partition, next_offset FROM kafka_offsets").fetchall())
```

In the loop:

```python
    con.execute("BEGIN")
    con.executemany("INSERT INTO deliveries VALUES (?, ?, ?)", rows)
    crash_point("after_rows")
    con.executemany("INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?)", list(next_offsets.items()))
    con.execute("COMMIT")
```
