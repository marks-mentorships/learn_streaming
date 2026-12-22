## Hint 1

Join the two results on `window_start`, then keep the rows that do not agree. Think about which join keeps a window that only one side has.

## Hint 2

`FULL JOIN ... USING (window_start)` keeps both sides. `<>` with a `NULL` gives `NULL`, and `WHERE` drops it. `IS DISTINCT FROM` does not have that problem.

## Hint 3

```sql
CREATE OR REPLACE VIEW mismatches AS
SELECT window_start, s.revenue AS stream_revenue, b.revenue AS batch_revenue
FROM stream_revenue s
FULL JOIN batch_revenue b USING (window_start)
WHERE s.revenue IS DISTINCT FROM b.revenue;
```
