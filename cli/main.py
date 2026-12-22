"""streaming-learn: Learn streaming."""

from pathlib import Path

from learn_engine import Course, Hooks, run

from lab.fixtures import wipe_everything
from verifier.kafka import KafkaVerifier

ROOT = Path(__file__).resolve().parent.parent


def clear_lab(course: Course, yes: bool) -> None:
    wipe_everything([item.id for item in course.items if item.type == "exercise"])


app = run(
    ROOT,
    name="streaming-learn",
    verifiers={"kafka": KafkaVerifier},
    hooks=Hooks(reset_steps=[clear_lab]),
    reset_warning="It also deletes the course's topics and consumer groups, and the DuckDB files in data/.",
)

if __name__ == "__main__":
    app()
