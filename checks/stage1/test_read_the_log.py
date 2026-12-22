from exercises.stage1 import read_the_log as answers


def test_messages():
    assert answers.MESSAGES == 100, "add up HIGH-WATERMARK minus LOG-START-OFFSET over the three partitions"


def test_next_offset():
    assert answers.NEXT_OFFSET_P0 == 34, "the high watermark of a partition is the offset of its next message"


def test_event_at_offset():
    assert answers.EVENT_AT_P2_O7 == "evt-0018", "read one message: partition 2, start at offset 7"


def test_reading_removes_nothing():
    assert answers.MESSAGES_AFTER_READING == 100, "run describe -p again after reading. Did the numbers change?"
