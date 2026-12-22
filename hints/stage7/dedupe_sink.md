## Hint 1

Two lines change: the `CREATE TABLE` and the `INSERT`. Both only need a few more words.

## Hint 2

A `PRIMARY KEY` on `event_id` makes a second row with the same id an error. `ON CONFLICT DO NOTHING` at the end of the INSERT turns the error into a skip.

## Hint 3

```sql
CREATE TABLE IF NOT EXISTS events (event_id VARCHAR PRIMARY KEY, booking_id INTEGER, amount BIGINT)

INSERT INTO events VALUES (?, ?, ?) ON CONFLICT DO NOTHING
```
