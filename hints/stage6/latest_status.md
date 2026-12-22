## Hint 1

Both views run already, and both count too much. For the first, you want one row per booking. For the second, look at what `raw_events` holds twice.

## Hint 2

`QUALIFY row_number() OVER (PARTITION BY ... ORDER BY ...) = 1` keeps one row per group. For the revenue, select DISTINCT events in a subquery first, then keep only the paid ones.

## Hint 3

View 1: add this line after `FROM raw_events`.

```sql
QUALIFY row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC) = 1
```

View 2: replace `FROM raw_events` with these two lines.

```sql
FROM (SELECT DISTINCT event_id, event_type, city, amount FROM raw_events)
WHERE event_type = 'booking_paid'
```
