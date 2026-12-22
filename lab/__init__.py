"""Small helpers that exercises import. Kafka calls stay in the exercises; this only holds the lab equipment."""

import json
import os
import time
from collections.abc import Iterator
from pathlib import Path

from lab.events import booking_events, raw_booking_messages

__all__ = ["BOOTSTRAP", "batches", "booking_events", "crash_point", "raw_booking_messages", "report", "sink_path"]

ROOT = Path(os.environ.get("COURSE_ROOT", Path(__file__).resolve().parent.parent))
BOOTSTRAP = "127.0.0.1:19092"
IDLE_LIMIT = 20  # seconds without a message or an end-of-partition event

_crash_counts: dict[str, int] = {}


def report(**values) -> None:
    """Print the exercise's result as one line. The verifier reads the last one."""
    print("REPORT " + json.dumps(values, sort_keys=True), flush=True)


def sink_path(exercise_id: str) -> str:
    """The DuckDB file that belongs to one exercise."""
    folder = ROOT / "data"
    folder.mkdir(exist_ok=True)
    return str(folder / f"{exercise_id}.duckdb")


def crash_point(name: str) -> None:
    """Kill the program here, as a power cut would, when LAB_CRASH=name:N asks for it on the Nth pass."""
    _crash_counts[name] = _crash_counts.get(name, 0) + 1
    if os.environ.get("LAB_CRASH") == f"{name}:{_crash_counts[name]}":
        print(f"CRASH at {name}, pass {_crash_counts[name]}", flush=True)
        os._exit(42)


def batches(consumer, size: int = 50) -> Iterator[list]:
    """Yield lists of messages until every assigned partition is read to its end.

    Needs "enable.partition.eof": True in the consumer's config.
    """
    from confluent_kafka import KafkaError, KafkaException

    batch, ended, last_event = [], set(), time.monotonic()
    while True:
        msg = consumer.poll(0.2)
        if msg is None:
            if time.monotonic() - last_event > IDLE_LIMIT:
                raise TimeoutError(
                    f"no message for {IDLE_LIMIT}s: is the topic name right, and is enable.partition.eof True?")
        elif msg.error() and msg.error().code() == KafkaError._PARTITION_EOF:
            ended.add(msg.partition())
            last_event = time.monotonic()
        elif msg.error():
            raise KafkaException(msg.error())
        else:
            ended.discard(msg.partition())
            last_event = time.monotonic()
            batch.append(msg)
        assigned = {tp.partition for tp in consumer.assignment()}
        at_end = bool(assigned) and assigned <= ended
        if len(batch) >= size or (at_end and batch):
            yield batch
            batch = []
        if at_end:
            return
