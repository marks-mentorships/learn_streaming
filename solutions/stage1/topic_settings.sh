#!/usr/bin/env bash
# Exercise: Change how long a topic remembers
#
# Goal: two topics with two different memories.
#
# 1. topic-settings already exists. Change its retention.ms to 3 days (259200000)
#    without deleting it: it holds messages. The command is `./rpk topic alter-config`.
# 2. Create a second topic called topic-settings.latest that keeps the newest message per key.
#    That is the setting cleanup.policy=compact.
#
# Look at the result with:  ./rpk topic describe topic-settings
set -euo pipefail

# TODO 1: change retention.ms on topic-settings
./rpk topic alter-config topic-settings --set retention.ms=259200000

# TODO 2: create topic-settings.latest with cleanup.policy=compact
./rpk topic create topic-settings.latest -c cleanup.policy=compact
