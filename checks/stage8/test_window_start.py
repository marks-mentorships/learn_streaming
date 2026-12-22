from datetime import datetime, timezone

from exercises.stage8.window_start import window_start


def at(h, m, s=0, us=0):
    return datetime(2026, 3, 2, h, m, s, us, tzinfo=timezone.utc)


def test_inside_a_window():
    assert window_start(at(9, 29, 59), 15) == at(9, 15), "9:29:59 belongs to the 15-minute window that starts at 9:15"


def test_the_start_belongs_to_the_window():
    assert window_start(at(9, 30), 15) == at(9, 30), "9:30:00 is the first moment of the 9:30 window"


def test_other_sizes():
    assert window_start(at(10, 59, 59, 999999), 60) == at(10, 0), "with 60 minutes, 10:59:59 belongs to 10:00"
    assert window_start(at(10, 7, 30), 5) == at(10, 5), "with 5 minutes, 10:07:30 belongs to 10:05"
