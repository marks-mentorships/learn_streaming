"""Exercise: When is a window finished?

Goal: close windows with a watermark, and catch the events that come too late.

The watermark is the program's guess: "I have probably seen everything up to this time".

    watermark = newest event_time seen so far - allowed lateness

Handle each event in the order it arrived, with these three steps:
1. If its window has already closed (window end <= watermark), it is late: add its event_id to late.
   Otherwise add 1 to its window in open_windows.
2. Move the watermark. It never goes back.
3. Close every open window whose end is <= watermark: move its count from open_windows to closed.

When the events run out, everything still open is closed. That part is given.

No Kafka in this one. Try it:  python exercises/stage8/watermark.py
"""

from datetime import datetime, timedelta

from lab import booking_events


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


def run_windows(events, minutes, allowed_lateness_minutes):
    """Returns (closed, late): {window start: count} and the event_ids that came too late."""
    size = timedelta(minutes=minutes)
    allowed = timedelta(minutes=allowed_lateness_minutes)
    watermark = None
    open_windows, closed, late = {}, {}, []

    for event in events:
        moment = datetime.fromisoformat(event["event_time"])
        start = window_start(moment, minutes)

        # TODO step 1: late, or counted in open_windows. The watermark is None before the first event.
        if watermark is not None and start + size <= watermark:
            late.append(event["event_id"])
        else:
            open_windows[start] = open_windows.get(start, 0) + 1

        # TODO step 2: move the watermark, never back
        watermark = max(watermark or moment - allowed, moment - allowed)

        # TODO step 3: close the windows that ended at or before the watermark
        for done in [s for s in open_windows if s + size <= watermark]:
            closed[done] = open_windows.pop(done)

    closed.update(open_windows)
    return closed, late


if __name__ == "__main__":
    for allowed_minutes in (0, 5, 30):
        closed, late = run_windows(booking_events(duplicates=False), 15, allowed_minutes)
        print(f"allowed lateness {allowed_minutes:>2} min: {sum(closed.values())} counted, {len(late)} late")
