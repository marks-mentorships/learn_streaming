"""The course dataset: booking events from a homestay app in Hanoi, always the same.

Only rng.random() is used: Python guarantees its sequence for a given seed in every version.
"""

import json
import random
from datetime import datetime, timedelta, timezone

SEED = 20260302
BOOKINGS = 200
START = datetime(2026, 3, 2, 9, 0, 0, tzinfo=timezone.utc)
CITIES = [("Hanoi", 0.55), ("Hoi An", 0.75), ("Da Nang", 0.90), ("Hue", 1.0)]  # cumulative shares
PRICES = [350_000, 450_000, 600_000, 800_000, 1_200_000]  # VND


def _iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def booking_events(duplicates: bool = True) -> list[dict]:
    """All events in the order they reached the server (received_at), oldest first."""
    rng = random.Random(SEED)

    def between(low: int, high: int) -> int:
        return low + int(rng.random() * (high - low + 1))

    events = []
    for n in range(BOOKINGS):
        roll = rng.random()
        city = next(name for name, limit in CITIES if roll < limit)
        base = {
            "booking_id": 1001 + n,
            "user_id": between(1, 80),
            "listing_id": between(1, 40),
            "city": city,
            "amount": PRICES[between(0, len(PRICES) - 1)] * between(1, 4),
        }
        created = START + timedelta(seconds=between(0, 7199))
        steps = [("booking_created", created)]
        roll = rng.random()
        if roll < 0.75:
            steps.append(("booking_paid", created + timedelta(seconds=between(60, 1200))))
        elif roll < 0.90:
            steps.append(("booking_cancelled", created + timedelta(seconds=between(300, 1800))))
        for event_type, happened in steps:
            roll = rng.random()
            if roll < 0.85:
                delay = between(0, 3)          # normal network
            elif roll < 0.95:
                delay = between(30, 240)       # slow network
            else:
                delay = between(600, 1500)     # phone was offline
            events.append({"event_type": event_type, **base, "_happened": happened, "_delay": delay})

    events.sort(key=lambda e: (e["_happened"], e["booking_id"]))
    out = []
    for n, e in enumerate(events, 1):
        happened, delay = e.pop("_happened"), e.pop("_delay")
        event = {"event_id": f"evt-{n:04d}", **e, "event_time": _iso(happened)}
        out.append({**event, "received_at": _iso(happened + timedelta(seconds=delay))})
        if rng.random() < 0.05 and duplicates:  # the app retried: same event, received twice
            out.append({**event, "received_at": _iso(happened + timedelta(seconds=delay + between(1, 30)))})
    out.sort(key=lambda e: (e["received_at"], e["event_id"]))
    return out


def broken_events() -> list[dict]:
    """The first 60 clean events, with five of them damaged: the input for validate_events."""
    events = booking_events(duplicates=False)[:60]
    del events[7]["booking_id"]
    events[19]["amount"] = -450_000
    events[23]["event_type"] = "booking_payed"
    del events[41]["event_time"]
    events[52]["amount"] = "600000"
    return events


BAD_BYTES = [b"not json at all", b'{"event_id": "evt-9001", "event_type":', b"\xff\xfe\x00bad"]


def raw_booking_messages() -> list[bytes]:
    """Every delivery as raw bytes, duplicates included, with three unreadable messages mixed in."""
    values = [json.dumps(e).encode() for e in booking_events()]
    for position, bad in zip((50, 151, 300), BAD_BYTES):
        values.insert(position, bad)
    return values
