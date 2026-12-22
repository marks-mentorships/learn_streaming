#!/usr/bin/env bash
# Exercise: Your first topic
#
# Goal: create a topic called hello-stream and put one message in it.
#
# ./rpk is the command-line tool of Redpanda. It runs inside the container.
#
# 1. Start the broker once, in your second terminal:  docker compose up -d --wait
# 2. Replace the two TODO lines below with commands.
# 3. Try it:  python -m lab run hello_stream
# 4. Go back to the course window and press v.
set -euo pipefail

# TODO 1: create the topic hello-stream (./rpk topic create ...)
./rpk topic create hello-stream

# TODO 2: send the text  hello  to it. rpk topic produce reads messages from standard input,
#         one per line, so pipe an echo into it.
echo "hello" | ./rpk topic produce hello-stream
