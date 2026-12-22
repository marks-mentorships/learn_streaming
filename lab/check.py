"""Helpers for checks/stageN/test_<id>.py. Every helper fails with a sentence the learner can act on."""

import functools
import json
import re

import duckdb
import pytest

from lab import sink_path
from lab.fixtures import reset
from lab.runner import Run, run_file


def once(load):
    """Run `load` the first time a test calls it and remember the result, or the failure, for the others.

    Not a pytest fixture: with a failed fixture the learner sees pytest's wording around the message.
    """
    memo = {}

    @functools.wraps(load)
    def wrapper():
        if not memo:
            try:
                memo["value"] = load()
            except BaseException as e:
                memo["error"] = e
        if "error" in memo:
            raise memo["error"]
        return memo["value"]

    return wrapper


def run(exercise_id: str, crash: str = "", fresh: bool = True) -> Run:
    """Reset the exercise (unless fresh=False), run the learner's file, and fail if it did not finish."""
    if fresh:
        reset(exercise_id)
    result = run_file(exercise_id, crash)
    if crash:
        if result.returncode != 42:
            pytest.fail(f"the crash test expected your program to reach lab.crash_point({crash.split(':')[0]!r}) "
                        f"{crash.split(':')[1]} times. Keep that line. {_error_line(result)}")
    elif result.returncode != 0:
        pytest.fail(f"your file stopped with an error: {_error_line(result)}")
    return result


def _error_line(result: Run) -> str:
    """The line that names the error. DuckDB prints more lines after it, so the last line is not always the one."""
    lines = [ln.strip() for ln in result.output.splitlines() if ln.strip()]
    errors = [ln for ln in lines if re.match(r"[\w.]*(Error|Exception)\b", ln)]
    return (errors or lines or ["(no output)"])[-1]


def query(exercise_id: str, sql: str) -> list[tuple]:
    """Query the exercise's DuckDB file, read-only."""
    try:
        with duckdb.connect(sink_path(exercise_id), read_only=True) as con:
            return con.execute(sql).fetchall()
    except duckdb.IOException:
        pytest.fail(f"could not open data/{exercise_id}.duckdb. Did your file create it? "
                    "Close any other program that has it open.")
    except duckdb.Error as e:
        pytest.fail(str(e).splitlines()[0])


def decode(messages) -> list[dict]:
    """The JSON value of each Kafka message."""
    try:
        return [json.loads(m.value()) for m in messages]
    except (ValueError, TypeError):
        pytest.fail("a message value is not JSON. Send json.dumps(event).encode()")
