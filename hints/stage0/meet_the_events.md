## Hint 1

Print a few lines and read the field names. The file is in order of arrival, so the first line is the first event that reached the server.

## Hint 2

`wc -l` counts lines. For different event ids, cut the id out of each line with `grep -o '"event_id": "[^"]*"'`, then `sort -u`, then count. Two fields hold a time: one is about the world, one is about the server.

## Hint 3

`python -m lab events | wc -l` gives 392. `python -m lab events | grep -o '"event_id": "[^"]*"' | sort -u | wc -l` gives 373. The other two answers are `"event_time"` and the event_id on the first line, `"evt-0002"`.
