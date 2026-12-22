"""KafkaVerifier: check that the broker answers, then run the exercise's pytest file from checks/.

The pytest file resets the exercise, runs the learner's file, and reads the broker or the DuckDB sink.
"""

import subprocess
from pathlib import Path

from learn_engine import BaseVerifier, TestResult, VerifyResult, find_item_spec
from learn_engine.verifiers.local import check_syntax, collection_error, parse_pytest_output, run_pytest

from lab import ROOT
from lab.broker import BROKER_DOWN, broker_ok


def _syntax(path: str) -> tuple[bool, str]:
    if path.endswith(".py"):
        return check_syntax(path)
    if path.endswith(".sh"):
        parsed = subprocess.run(["bash", "-n", path], capture_output=True, text=True)
        return parsed.returncode == 0, parsed.stderr.strip()
    return True, ""  # .sql: DuckDB reports mistakes when the check runs the file


class KafkaVerifier(BaseVerifier):
    def verify(self, exercise_path: str) -> VerifyResult:
        ok, error = _syntax(str(exercise_path))
        if not ok:
            return VerifyResult(exercise_path, False, error)
        if not broker_ok():
            return VerifyResult(exercise_path, True, tests=[TestResult("broker", False, BROKER_DOWN)])
        test = find_item_spec(ROOT, exercise_path)["test"]
        try:
            output, code = run_pytest(Path(ROOT), test)
        except subprocess.TimeoutExpired:
            return VerifyResult(exercise_path, True, tests=[TestResult("check", False, "the check took over 5 minutes")])
        tests, extra = parse_pytest_output(output)
        if not tests or (code and all(t.passed for t in tests)):
            tests.append(TestResult("check", False, f"{test} stopped early: {collection_error(output)}"))
        return VerifyResult(exercise_path, True, tests=tests, extra=extra)
