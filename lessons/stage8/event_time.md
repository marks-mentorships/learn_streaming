# Event time and tumbling windows

Linh asks: "How busy were we between 9:30 and 10:00?" To answer, you group events into fixed stretches of time. First you must choose which time.

## Two clocks

An event has two times:

- **Event time** is when it happened. In our data it is `event_time`.
- **Processing time** is when your program sees it.

The two are close, but not equal. Count the 373 events of this course, each one once:

| Arrived after | Events |
| --- | --- |
| 0 to 3 seconds | 320 |
| 30 seconds to 4 minutes | 39 |
| 10 to 23 minutes | 14 |

The last group is large delays: for example, a phone that was offline and sent its events later.

![A time line from 9:00 to 10:00 cut into four 15-minute windows. One event happened at 9:14, in the first window, and was received at 9:31, in the third window.](../../images/stage8/event_time/two_clocks.png)

## Which clock gives a stable answer

Processing time is the clock of the computer that runs the job. Run the job again tomorrow over the same messages, and every message gets a new processing time. The windows come out differently.

Event time is written inside the event. It never changes, so every run gives the same answer.

The course cannot use the real clock, because you and I would get different numbers. So the data has `received_at`: the time the server got the event, **recorded** once. It stands for processing time. Because it is recorded, it gives you the same numbers on every run. A real processing time would not.

## Tumbling windows

A **window** is a stretch of time over which you count or sum. A **tumbling window** has a fixed size and no overlap. A new one starts where the last one ends, so each event is in exactly one.

The start belongs to the window. The end does not. A 30-minute window `14:00` holds everything from `14:00:00` up to, but not including, `14:30:00`. So `14:30:00` is the first moment of the next window.

## Find the window: round the time down

A window's start is the event's time, rounded down. With 20-minute windows, `14:47:12` is in the window that starts at `14:40:00`. To get there, take away the 7 minutes and 12 seconds that have passed since the window began.

Python has the tools:

```python
from collections import Counter
from datetime import datetime, timedelta

moment = datetime.fromisoformat("2026-03-02T14:47:12Z")
print(moment)
print(moment.hour, moment.minute, moment.second)
print(moment.minute % 20)
print(moment - timedelta(minutes=2, seconds=5))

counts = Counter()
for city in ["Hue", "Hanoi", "Hue"]:
    counts[city] += 1
print(dict(counts))
```

```text
2026-03-02 14:47:12+00:00
14 47 12
7
2026-03-02 14:45:07+00:00
{'Hue': 2, 'Hanoi': 1}
```

- `datetime.fromisoformat` turns the text from the event into a datetime. The `Z` means UTC.
- `moment.minute`, `moment.second` and `moment.microsecond` are its parts.
- `%` gives the remainder of a division. `47 % 20` is 7: the minutes since a 20-minute window began. This works for sizes that divide an hour evenly, such as 5, 10, 15, 30 and 60.
- `timedelta` is a length of time. Take it away from a datetime to move back.
- `Counter` is a dict where a new key starts at 0.

In DuckDB, `time_bucket` rounds down for you:

```sql
SELECT time_bucket(INTERVAL 30 MINUTE, TIMESTAMP '2026-03-02 14:47:12') AS window_start;
```

```text
┌─────────────────────┐
│    window_start     │
│      timestamp      │
├─────────────────────┤
│ 2026-03-02 14:30:00 │
└─────────────────────┘
```

## Work in UTC

Store and group times in **UTC**, the shared reference time. Convert to local time only in the report. Vietnam is 7 hours ahead of UTC:

```sql
SELECT TIMESTAMP '2026-03-02 09:30:00' + INTERVAL 7 HOUR AS vietnam_time;
```

```text
┌─────────────────────┐
│    vietnam_time     │
│      timestamp      │
├─────────────────────┤
│ 2026-03-02 16:30:00 │
└─────────────────────┘
```

## Same events, two answers

This is the table you will print in the second exercise: 30-minute windows over the 373 events.

```text
window   happened  received
09:00          73        72
09:30          91        90
10:00          96        94
10:30          95        96
11:00          18        21
```

`happened` groups by `event_time`. `received` groups by `received_at`. Both add up to 373, but late events moved into later windows. Only `happened` answers Linh's question.

## Other windows

- A **hopping** window overlaps the next one: 30 minutes long, a new one every 10 minutes.
- A **session** window ends after a quiet period, such as 5 minutes with no click from a user.

This course uses only tumbling windows.

## Common mistakes

- **Grouping by processing time because it is easy.** A rerun gives other numbers.
- **Counting the end in the window.** `14:30:00` belongs to the window that starts at `14:30`.
- **Taking away only the minutes.** The seconds and microseconds stay, and every event gets its own "window".
- **Mixing UTC and local time.** Group in UTC. Convert at the end.

Press `n` and do the exercise.
