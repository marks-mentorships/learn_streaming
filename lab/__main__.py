"""python -m lab events | reset <exercise> | run <exercise>"""

import argparse
import json
import signal
import sys

from lab.events import booking_events


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m lab", description="The course's lab bench.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("events", help="print the booking events, one JSON object per line, in arrival order")
    for name, text in (("reset", "put an exercise's topics, groups and DuckDB file back to the start"),
                       ("run", "reset an exercise, then run your file and show its output"),
                       ("again", "run your file once more without a reset")):
        sub = commands.add_parser(name, help=text)
        sub.add_argument("exercise")
        if name != "reset":
            sub.add_argument("--crash", default="", metavar="NAME:N", help="kill the program at crash point NAME, pass N")
    args = parser.parse_args()

    if args.command == "events":
        signal.signal(signal.SIGPIPE, signal.SIG_DFL)  # so `| head` ends quietly
        for event in booking_events():
            print(json.dumps(event))
        return

    from lab.broker import BROKER_DOWN, broker_ok
    from lab.fixtures import reset
    from lab.runner import exercise_file, run_file

    exercise_file(args.exercise)  # stops here on an unknown id
    if not broker_ok():
        sys.exit(BROKER_DOWN)
    if args.command != "again":
        reset(args.exercise)
        print(f"{args.exercise}: fresh topics, groups and sink")
    if args.command != "reset":
        result = run_file(args.exercise, args.crash)
        print(result.output, end="")
        sys.exit(result.returncode)


if __name__ == "__main__":
    main()
