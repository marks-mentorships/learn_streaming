from exercises.stage0 import meet_the_events as answers


def test_lines():
    assert answers.LINES == 392, "LINES is not the number of lines the command prints. Repeated events count too"


def test_unique_events():
    assert answers.UNIQUE_EVENTS == 373, "count each event_id once, however many lines it has"


def test_happened_field():
    assert answers.HAPPENED_FIELD == "event_time", "one time field is about the world, the other about the server"


def test_first_to_arrive():
    assert answers.FIRST_TO_ARRIVE == "evt-0002", "FIRST_TO_ARRIVE is not the event_id with the earliest received_at"
