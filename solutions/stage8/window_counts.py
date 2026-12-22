"""Exercise: Two clocks, two answers

Goal: count events per 30-minute window, by a time field that the caller chooses.

window_counts(events, minutes, time_field) returns {window start: number of events}.
Call it with "event_time" (when it happened) and with "received_at" (when the server got it).
The numbers differ, and only one of them answers "how busy were we between 9:30 and 10:00?".

window_start is given. It is the function from the previous exercise.

No Kafka in this one. Try it:  python exercises/stage8/window_counts.py
"""

from collections import Counter
from datetime import datetime, timedelta

from lab import booking_events


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


def window_counts(events, minutes, time_field):
    counts = Counter()
    for event in events:
        # TODO: read the time from event[time_field] with datetime.fromisoformat, and count its window
        counts[window_start(datetime.fromisoformat(event[time_field]), minutes)] += 1
    return dict(counts)


if __name__ == "__main__":
    events = booking_events(duplicates=False)
    happened = window_counts(events, 30, "event_time")
    received = window_counts(events, 30, "received_at")
    print("window   happened  received")
    for start in sorted(set(happened) | set(received)):
        print(f"{start:%H:%M}    {happened.get(start, 0):>8}  {received.get(start, 0):>8}")
