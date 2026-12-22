"""Exercise: Which window does it belong to?

Goal: write the function that every tumbling window needs.

Tumbling windows have a fixed size and do not overlap. A 15-minute window starts at 9:00, 9:15, 9:30, 9:45.
An event at 9:29:59 belongs to the window that starts at 9:15. An event at exactly 9:30:00 belongs to 9:30:
the start is inside the window, the end is not.

window_start(moment, minutes) returns the start of the window as a datetime.
You can assume that minutes divides an hour evenly (5, 10, 15, 30, 60).

No Kafka in this one. Try it:  python exercises/stage8/window_start.py
"""

from datetime import datetime, timedelta


def window_start(moment: datetime, minutes: int) -> datetime:
    # TODO: take away the minutes since the window began, and the seconds and microseconds
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


if __name__ == "__main__":
    print(window_start(datetime(2026, 3, 2, 9, 29, 59), 15))  # expected: 2026-03-02 09:15:00
