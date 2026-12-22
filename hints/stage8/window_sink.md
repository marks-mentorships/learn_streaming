## Hint 1

Do not add anything to an old total. For one window, ask the events table for the whole sum again.

## Hint 2

The query filters on two things: the event type, and the window that the event falls in. `INSERT OR REPLACE INTO window_revenue SELECT ...` replaces the row with the same window_start.

## Hint 3

```python
con.execute("""INSERT OR REPLACE INTO window_revenue
    SELECT time_bucket(INTERVAL 30 MINUTE, event_time), sum(amount) FROM events
    WHERE event_type = 'booking_paid' AND time_bucket(INTERVAL 30 MINUTE, event_time) = ?
    GROUP BY 1""", [start])
```
