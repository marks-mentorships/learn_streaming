from exercises.stage0 import meet_the_events as answers


def test_lines():
    assert answers.LINES == 392, "count every line: python -m lab events | wc -l"


def test_unique_events():
    assert answers.UNIQUE_EVENTS == 373, "count each event_id once, however many lines it has"


def test_happened_field():
    assert answers.HAPPENED_FIELD == "event_time", "one time field is about the world, the other about the server"


def test_first_to_arrive():
    assert answers.FIRST_TO_ARRIVE == "evt-0002", "read the first line of the output"
