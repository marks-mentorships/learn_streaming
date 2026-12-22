from exercises.stage9.pick_the_tool import ANSWERS

STREAM = {"cancellation_alert", "stolen_card_check"}


def test_every_request_has_an_answer():
    empty = [name for name, answer in ANSWERS.items() if answer not in ("batch", "stream")]
    assert len(ANSWERS) == 6 and not empty, f"write batch or stream for: {', '.join(empty)}"


def test_answers():
    wrong = sum(answer != ("stream" if name in STREAM else "batch") for name, answer in ANSWERS.items())
    assert wrong == 0, f"{wrong} of 6 need another look. Who acts on the result, and how soon?"
