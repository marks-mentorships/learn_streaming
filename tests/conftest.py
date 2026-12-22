"""The tests need the course broker, on a laptop and in CI. Starting it again does nothing."""

from pathlib import Path

import pytest
from learn_engine import run_command


@pytest.fixture(scope="session", autouse=True)
def broker():
    run_command(["docker", "compose", "up", "-d", "--wait"], cwd=Path(__file__).resolve().parent.parent)
