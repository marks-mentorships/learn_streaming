"""Run a learner's exercise file (.py, .sh or .sql) the same way for `python -m lab run` and for the checks."""

import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb
import yaml

from lab import ROOT, sink_path

TIMEOUT = 90  # seconds


@dataclass
class Run:
    returncode: int
    output: str

    @property
    def report(self) -> dict:
        lines = [ln for ln in self.output.splitlines() if ln.startswith("REPORT ")]
        return json.loads(lines[-1].removeprefix("REPORT ")) if lines else {}


def exercise_file(exercise_id: str) -> Path:
    stages = yaml.safe_load((ROOT / "curriculum.yaml").read_text())["stages"]
    for item in (i for s in stages for i in s["items"]):
        if item["id"] == exercise_id and item["type"] == "exercise":
            return ROOT / item["exercise"]
    raise SystemExit(f"No exercise called {exercise_id!r}. See: streaming-learn list")


def run_file(exercise_id: str, crash: str = "") -> Run:
    """Run the file once. `crash` is "name:N": lab.crash_point(name) kills the program on pass N."""
    path = exercise_file(exercise_id)
    if path.suffix == ".sql":
        return _run_sql(exercise_id, path)
    command = ["bash", str(path)] if path.suffix == ".sh" else [sys.executable, str(path)]
    env = {**os.environ, "PYTHONPATH": str(ROOT), "PYTHONUNBUFFERED": "1", "LAB_CRASH": crash}
    try:
        done = subprocess.run(command, cwd=ROOT, env=env, text=True, errors="replace", timeout=TIMEOUT,
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    except subprocess.TimeoutExpired as e:
        out = e.stdout.decode(errors="replace") if isinstance(e.stdout, bytes) else e.stdout or ""
        return Run(124, f"{out}\nstopped after {TIMEOUT}s: does your loop ever end?")
    return Run(done.returncode, done.stdout)


def _run_sql(exercise_id: str, path: Path) -> Run:
    try:
        with duckdb.connect(sink_path(exercise_id)) as con:
            con.execute(path.read_text())
    except duckdb.Error as e:
        return Run(1, f"{type(e).__name__}: {e}")
    return Run(0, "")
