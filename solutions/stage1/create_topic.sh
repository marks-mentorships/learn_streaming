#!/usr/bin/env bash
# Exercise: Create a topic with settings
#
# Goal: create a topic called create-topic with 3 partitions that keeps messages for one day.
#
# - The number of partitions is a flag of `./rpk topic create`. See `./rpk topic create --help`.
# - How long messages are kept is a topic setting called retention.ms, in milliseconds.
#   One day is 86400000 ms. Settings go in with -c name=value.
#
# Look at the result with:  ./rpk topic describe create-topic
set -euo pipefail

# TODO: one command that creates the topic with both settings
./rpk topic create create-topic -p 3 -c retention.ms=86400000
