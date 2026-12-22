## Hint 1

TODO 1 is one line with `admin.create_partitions`. TODO 2 compares two dicts that have the same keys.

## Hint 2

`create_partitions` takes a list of `NewPartitions(topic, total)` and returns a dict of futures. Wait for the one named `TOPIC` with `.result()`. For the count, compare `before[b]` and `after[b]` for each booking.

## Hint 3

TODO 1: `admin.create_partitions([NewPartitions(TOPIC, 6)])[TOPIC].result()`. TODO 2: `moved = sum(before[b] != after[b] for b in BOOKINGS)`.
