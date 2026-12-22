## Hint 1

The primary key is there already. What is missing is a condition on the update: which of the two rows is newer?

## Hint 2

Write an INSERT with `ON CONFLICT (booking_id) DO UPDATE SET ...`. Set both `status` and `updated_at` from `excluded`, and add a `WHERE` that compares the two times.

## Hint 3

```sql
INSERT INTO booking_status VALUES (?, ?, ?)
ON CONFLICT (booking_id) DO UPDATE SET status = excluded.status, updated_at = excluded.updated_at
WHERE excluded.updated_at > booking_status.updated_at
```
