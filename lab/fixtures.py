"""What each exercise finds on the broker (or in its DuckDB file) when it starts. No entry: nothing."""

import json
from datetime import datetime

import duckdb

from lab import sink_path
from lab.broker import BROKER_DOWN, broker_ok, commit, create, keyed, send, topic_name, values, wipe
from lab.events import BAD_BYTES, booking_events, raw_booking_messages

CLEAN = booking_events(duplicates=False)
ALL = booking_events()
SETTINGS_MESSAGES = 10


def _ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).timestamp() * 1000)


def _spread(events: list[dict], partitions: int) -> list[dict]:
    """Message i goes to partition i % n: offsets are then the same on every machine."""
    return [{**m, "partition": i % partitions} for i, m in enumerate(values(events))]


def _read_the_log(t):
    create(t, 3)
    send(t, _spread(CLEAN[:100], 3))


def _topic_settings(t):
    create(t, 1)
    send(t, values(CLEAN[:SETTINGS_MESSAGES]))  # gone if the learner deletes the topic to change it


def _first_producer(t):
    create(t, 1)


def _delivery_reports(t):
    create(t, 1, max_message_bytes="2000")


def _validate_events(t):
    create(t, 1)
    create(t + ".rejected", 1)


def _keyed_producer(t):
    create(t, 3)


def _hot_key(t):
    create(t, 4)


def _same_partitioner(t):
    create(t + ".bookings", 6)
    create(t + ".reviews", 6)
    send(t + ".bookings", keyed([e for e in CLEAN if e["event_type"] == "booking_created"]))


def _more_partitions(t):
    create(t, 3)


def _first_consumer(t):
    create(t, 1)
    send(t, values(CLEAN[:100]))


def _read_to_end(t):
    create(t, 3)
    send(t, _spread(CLEAN, 3))


def _poison_message(t):
    create(t, 1)
    create(t + ".dlq", 1)
    messages = values(CLEAN[:80])
    for position, bad in zip((10, 41, 77), BAD_BYTES):
        messages.insert(position, {"value": bad})
    send(t, messages)


def _seek_replay(t):
    create(t, 3)
    send(t, _spread(CLEAN, 3))


def _start_from_time(t):
    create(t, 3)
    send(t, [{**m, "timestamp": _ms(e["received_at"])} for m, e in zip(_spread(CLEAN, 3), CLEAN)])


def _two_consumers(t):
    create(t, 4)
    send(t, _spread(CLEAN, 4))


def _manual_commit(t):
    create(t, 1)
    send(t, values(CLEAN))


def _measure_lag(t):
    create(t, 4)
    send(t, _spread(CLEAN, 4))
    commit(t, t, {0: 94, 1: 60, 2: 13})


def _rewind_group(t):
    create(t, 3)
    send(t, _spread(CLEAN, 3))
    commit(t, t, {0: 125, 1: 124, 2: 124})


def _one_partition_all(t):
    create(t, 1)
    send(t, values(ALL))


def _three_partitions_all(t):
    create(t, 3)
    send(t, keyed(ALL))


def _all_or_nothing(t):
    create(t + ".bookings", 1)
    create(t + ".payments", 1)


RAW_EVENTS = """CREATE TABLE raw_events (event_id VARCHAR, event_type VARCHAR, booking_id INTEGER, city VARCHAR,
    amount BIGINT, event_time TIMESTAMP, kafka_partition INTEGER, kafka_offset BIGINT)"""


def _raw_table(exercise_id: str):
    con = duckdb.connect(sink_path(exercise_id))
    con.execute(RAW_EVENTS)
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?, 0, ?)",
                    [[e["event_id"], e["event_type"], e["booking_id"], e["city"], e["amount"],
                      datetime.fromisoformat(e["event_time"]).replace(tzinfo=None), i] for i, e in enumerate(ALL)])
    return con


def _latest_status(t):
    _raw_table("latest_status").close()


def _reconcile(t):
    con = _raw_table("reconcile")
    con.execute("""CREATE TABLE stream_revenue AS
        SELECT time_bucket(INTERVAL 30 MINUTE, event_time) AS window_start, sum(amount)::BIGINT AS revenue
        FROM (SELECT DISTINCT event_id, event_type, amount, event_time FROM raw_events)
        WHERE event_type = 'booking_paid' GROUP BY 1""")
    con.execute("UPDATE stream_revenue SET revenue = revenue - 1200000 WHERE window_start = '2026-03-02 09:30:00'")
    con.execute("DELETE FROM stream_revenue WHERE window_start = '2026-03-02 11:00:00'")
    con.execute("INSERT INTO stream_revenue VALUES ('2026-03-02 11:30:00', 450000)")
    con.close()


def _booking_pipeline(t):
    create(t, 3)
    create(t + ".dlq", 1)
    messages = []
    for value in raw_booking_messages():
        try:
            messages.append({"key": str(json.loads(value)["booking_id"]).encode(), "value": value})
        except ValueError:
            messages.append({"key": b"unknown", "value": value})
    send(t, messages)


SETUP = {
    "read_the_log": _read_the_log,
    "topic_settings": _topic_settings,
    "first_producer": _first_producer,
    "delivery_reports": _delivery_reports,
    "validate_events": _validate_events,
    "keyed_producer": _keyed_producer,
    "hot_key": _hot_key,
    "same_partitioner": _same_partitioner,
    "more_partitions": _more_partitions,
    "first_consumer": _first_consumer,
    "read_to_end": _read_to_end,
    "poison_message": _poison_message,
    "seek_replay": _seek_replay,
    "start_from_time": _start_from_time,
    "two_consumers": _two_consumers,
    "manual_commit": _manual_commit,
    "measure_lag": _measure_lag,
    "rewind_group": _rewind_group,
    "first_sink": _one_partition_all,
    "micro_batch": _three_partitions_all,
    "latest_status": _latest_status,
    "commit_order": _one_partition_all,
    "dedupe_sink": _three_partitions_all,
    "safe_upsert": _one_partition_all,
    "offsets_in_sink": _three_partitions_all,
    "all_or_nothing": _all_or_nothing,
    "window_sink": _one_partition_all,
    "reconcile": _reconcile,
    "booking_pipeline": _booking_pipeline,
}


def reset(exercise_id: str) -> None:
    """Wipe what the exercise owns, then put its starting data back."""
    wipe(exercise_id)
    if exercise_id in SETUP:
        SETUP[exercise_id](topic_name(exercise_id))


def wipe_everything(exercise_ids: list[str]) -> None:
    """The course's `reset` command: delete what every exercise owns."""
    if not broker_ok():
        raise RuntimeError(BROKER_DOWN)
    for exercise_id in exercise_ids:
        wipe(exercise_id)
