#!/usr/bin/env bash
# Exercise: Rewind a group
#
# Goal: make the group rewind-group read its topic again from the first message.
#
# The group has handled everything. Yesterday's version of the code had a bug, and the fix is out.
# The messages are still in the topic, so you can move the bookmark back and read them again.
#
# The command is `./rpk group seek`. See `./rpk group seek --help`.
# It only works while no consumer of the group is running.
#
# Look first:  python -m lab reset rewind_group
#              ./rpk group describe rewind-group
set -euo pipefail

# TODO: move the group's offsets to the start
./rpk group seek rewind-group --to start
