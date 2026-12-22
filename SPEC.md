# Learn streaming: course design

The design record for `streaming-learn`. Builders write the lesson pages, hints, quizzes and drawings from this file. `CLAUDE.md` says how to write them. `curriculum.yaml` is the course order that the engine reads.

The exercises are already built. Every scaffold, solution and check in this repo was run against Redpanda v26.3.2: each scaffold fails, each solution passes. Every number in this file comes from such a run. If you change the generator, a fixture or an exercise, run the tests again and update this file.

## The course

- **For:** students and early-career people who want to be a data analyst, analytics engineer or data engineer. They know basic SQL and Python (functions, dicts, loops, try), and can start a container with Docker Compose.
- **After it:** the learner can read and write a Kafka topic from Python, load it into a table without losing or doubling data, compute windows by event time, and say when a nightly batch is the better answer.
- **Story:** the homestay booking app from the analytics-stack comic. An, the analyst, now gets booking events as they happen instead of a copy of the table each night. Linh, the founder, asks for "real-time" numbers. Tuan, the engineer, owns the app that sends the events.
- **Teaching idea:** streaming code looks right until something goes wrong. So most exercises contain the thing that goes wrong: a repeated event, a late one, a broken one, a crash in the middle. The check causes it on purpose.

| Stage | Lessons | Exercises |
| --- | --- | --- |
| 0 Setup | 2 | 2 |
| 1 Topics are logs | 2 | 3 |
| 2 Producers | 2 | 3 |
| 3 Partitions and keys | 2 | 4 |
| 4 Consumers | 2 | 5 |
| 5 Consumer groups and offsets | 2 | 4 |
| 6 Sink to DuckDB | 1 | 3 |
| 7 Delivery guarantees | 3 | 5 |
| 8 Event time and windows | 2 | 4 |
| 9 Batch or stream | 2 | 3 |
| **Total (56 items)** | **20** | **36** |

Left out on purpose: Flink, Spark Streaming, Kafka Connect, Debezium, Schema Registry, Avro, security, replication and running a cluster, sliding and session windows. The last lesson names the most important ones.

## Pinned versions

| What | Version | Why |
| --- | --- | --- |
| `docker.redpanda.com/redpandadata/redpanda` | `v26.3.2` | The newest stable tag on 2026-12-22. It brings rpk v26.3.2. |
| `confluent-kafka` | `==2.16.2` | The Python client, built on librdkafka 2.16.0. It has wheels for Python 3.11 to 3.15 on Mac (arm64 and x86_64) and on Linux with glibc 2.28 or newer (Ubuntu 20.04 and later). |
| `duckdb` | `==2.0.1` | The sink. The same version as learn_sql. |
| Python | `>=3.11` | The exercises use `datetime.fromisoformat` with a trailing `Z`, which needs 3.11. |

The versions were looked up on Docker Hub and PyPI on 2026-12-22, then installed and run on macOS arm64. The exercise tests ran on Python 3.12 and 3.14. The generator gave identical data on Python 3.11, 3.12, 3.13, 3.14 and 3.15. They also passed on Python 3.11 in a Linux arm64 container (Debian 12) against the same broker. **Not tried:** Windows with WSL, and the x86_64 image.

The client's defaults that the lessons quote come from the CONFIGURATION.md of librdkafka v2.16.0: `linger.ms` 5, `acks` -1 (all), `enable.idempotence` false, `partitioner` consistent_random, `auto.offset.reset` largest, `enable.auto.commit` true every 5000 ms, `session.timeout.ms` 45000, `max.poll.interval.ms` 300000, `isolation.level` read_committed, `queue.buffering.max.messages` 100000, `partition.assignment.strategy` range,roundrobin. Other Kafka clients have other defaults, so do not write "Kafka's default" for these.

## What the learner needs

`requires:` in `curriculum.yaml` holds this for the engine's `doctor` command:

- Python 3.11 or newer, `uv`, `git`.
- Docker, running. The broker used about 220 MB of memory after a full test run, and may take up to 1 GB. The image is a 134 MB download and 578 MB on disk.
- Port 19092 free on 127.0.0.1. `doctor` reports the port as taken while the course's own broker runs. The engine's message says that this is expected.

No account and no cloud. After the image and the packages are downloaded, the course works offline.

## Files

| Path | What it holds | State |
| --- | --- | --- |
| `docker-compose.yml` | The broker: one node, 1 core, 1 GB, port 19092, topic auto-creation off, data in a volume | done |
| `rpk` | A two-line script that runs rpk inside the container | done |
| `lab/__init__.py` | What exercises import: `BOOTSTRAP`, `booking_events`, `batches`, `crash_point`, `report`, `sink_path` | done |
| `lab/events.py` | The generator | done |
| `lab/fixtures.py` | What each exercise finds on the broker or in its DuckDB file at the start | done |
| `lab/broker.py` | Reset, seed and read topics and groups | done |
| `lab/runner.py`, `lab/__main__.py` | `python -m lab events, reset, run, again` | done |
| `lab/check.py` | Helpers for the checks | done |
| `verifier/kafka.py`, `cli/main.py` | The course verifier, and the short CLI on top of `learn_engine` | done |
| `exercises/`, `originals/` | The scaffolds, two identical copies | done |
| `solutions/`, `checks/` | Reference solutions and the pytest file of each exercise | done |
| `tests/test_engine_smoke.py` | The engine template's test: every scaffold fails, every solution passes | done |
| `lessons/stageN/<id>.md`, `.html` | Lesson pages, only for items of type lesson | to build |
| `hints/stageN/<id>.md` | Three hints per exercise, from this file | to build |
| `quiz/stageN.yaml`, `drawings/src/`, `images/` | Quizzes and drawings, from this file | to build |
| `GLOSSARY.md`, `LICENSE`, `uv.lock`, `build_lessons.py`, `drawings/render.mjs`, CI | From the `new-course` template of learn_engine and from learn_snowflake | done |

CI: `tests/` needs the broker. The shared workflow does not start one, so `tests/conftest.py` runs `docker compose up -d --wait` before the first test.

## The data

`lab/events.py` makes the events of 200 bookings, all from the morning of 2026-03-02 (UTC). It uses one seed and only `random.Random(seed).random()`, whose sequence does not change between Python versions. Nothing is stored: `booking_events()` makes the list each time.

One event:

```json
{"event_id": "evt-0002", "event_type": "booking_created", "booking_id": 1105, "user_id": 76, "listing_id": 26, "city": "Hanoi", "amount": 3600000, "event_time": "2026-03-02T09:01:08Z", "received_at": "2026-03-02T09:01:10Z"}
```

| Field | Meaning |
| --- | --- |
| `event_id` | Unique per event, `evt-0001` to `evt-0373`, numbered by event time. A repeated delivery has the same id. |
| `event_type` | `booking_created` (200), `booking_paid` (148), `booking_cancelled` (25) |
| `booking_id` | 1001 to 1200. One created event, then at most one paid or cancelled event |
| `user_id`, `listing_id` | 1 to 80, 1 to 40. The same in every event of a booking |
| `city` | Hanoi (243 events), Hoi An (60), Da Nang (42), Hue (28) |
| `amount` | The price in Vietnamese dong, an int. The same in every event of a booking |
| `event_time` | When it happened, UTC. From 09:01:00 to 11:18:36 |
| `received_at` | When the server got it, UTC: a recorded processing time. The last one of the clean events is 11:25:06 |

`booking_events()` returns 392 deliveries in order of `received_at`. `booking_events(duplicates=False)` returns the 373 events once each ("clean events" below).

What is planted, and the exercises that need it:

| In the data | Used by |
| --- | --- |
| 19 events delivered twice, 1 to 30 seconds apart | `meet_the_events`, `latest_status`, `dedupe_sink`, `window_sink`, `booking_pipeline` |
| 39 events 30 to 240 seconds late, 14 events 10 to 23 minutes late | `window_counts`, `watermark`, `window_sink` |
| 6 bookings whose older event arrives last (1020, 1021, 1024, 1159, 1172, 1184) | `latest_status`, `safe_upsert` |
| 65% of the events are in Hanoi | `hot_key` |
| 5 damaged events among the first 60 (`broken_events()`) | `validate_events` |
| 3 values that are not JSON (`BAD_BYTES`) | `poison_message`, `booking_pipeline` |

**Names.** An exercise owns the topics and groups that are called `<id with dashes>` or start with that name and a dot (`poison-message`, `poison-message.dlq`), and the file `data/<id>.duckdb`. A reset deletes exactly those. No exercise needs what another one made, so `s` (skip) is always safe.

**Settings of the lab's topics.** They are created with `retention.ms=-1`. One fixture (`start_from_time`) writes message timestamps from March 2026, and a time limit would delete them.

## The verifiers

`local` is the engine's `LocalVerifier`: a syntax check, then the item's pytest file. It needs no broker. Used by `meet_the_events`, `read_the_log`, `window_start`, `window_counts`, `watermark` and `pick_the_tool`.

`kafka` is `KafkaVerifier` in `verifier/kafka.py`, used by the other 30 exercises. What happens when the learner presses `v`:

1. Syntax: Python is parsed, `.sh` files go through `bash -n`, `.sql` files are not checked here.
2. Is the broker there? If it does not answer within 5 seconds, one failed check says how to start it.
3. The item's file in `checks/` runs with pytest. It calls `check.run(id)`, which resets the exercise (delete its topics, groups and DuckDB file, then seed again) and runs the learner's file as its own process, with a limit of 90 seconds.
4. The checks read the result: topics through the Kafka API, committed offsets through the admin API, tables through DuckDB (read-only), or the last `REPORT` line that the file printed with `lab.report(...)`.

Rules that keep it fair:

- Checks look at the end state, never at the source text. Any correct way passes.
- Every run starts from a reset, so leftovers from `python -m lab run` or from rpk cannot pass or break a check.
- Expected values come from the generator or from the broker where possible, not from a typed number.
- For delivery guarantees, `check.run(id, crash="between:2")` kills the program with `os._exit(42)` on the 2nd pass of `lab.crash_point("between")`. Then `check.run(id, fresh=False)` starts it again. If the learner removed the line, the message says so.
- `check.once` runs the learner's file once per check file, and gives every test the same result or the same error.

Good to know:

- After a crash, the broker keeps the dead consumer in its group until `session.timeout.ms` has passed. The scaffolds set 6000 instead of the default 45000, so a check with a crash takes 8 to 11 seconds. `two_consumers` takes 11. The others take 1 to 4. The first check after a learner's program died with an error can take 6 seconds longer.
- The container name and the port are fixed. Two copies of the course on one machine share one broker, so do not run the tests of two copies at the same time.
- `lab.broker.admin()` is cached for a reason: a client object that Python throws away cancels its unfinished calls. The same happens with `AdminClient(...).create_topics(...)` in one line. Lessons must give the client a name first.

## Items

Each exercise below shows the scaffold (with the task as the learner reads it) and the lines that the solution adds or changes. "Checks" says how the verifier decides.

### Stage 0: Setup

#### `welcome`: What a stream is

**Type:** lesson. **Goal:** Say what an event and a stream are, and how a stream differs from a table that is loaded once a night.

**Sections:**

- An event is a fact with a time: "booking 1105 was created at 09:01:08". Show the real JSON of evt-0002.
- A table keeps the latest state. A stream keeps every change, in order of arrival. A table can be rebuilt from its stream, not the other way round.
- Who writes and who reads: the app is the producer, the broker keeps the messages, the analytics job is a consumer. They do not wait for each other.
- What this course builds: booking events, a Redpanda topic, Python consumers, a DuckDB table. What it leaves out: Flink, Kafka Connect, Schema Registry, running a real cluster.
- How the course works: the course tab, the second tab, the keys l, v, h, n, x. The lab: `python -m lab run <exercise>` does what `v` does, minus the checks, and shows your program's output.

**Diagram:** Left: the booking app sends three events (created, paid, cancelled). Middle: a long log with numbered boxes. Right: two readers at different boxes, one labelled "alerts", one labelled "revenue table".

**Worked example:** Follow booking 1020 through `python -m lab events | grep '"booking_id": 1020'`. It has two events, and the paid event (09:11:22) reached the server before the created one. Ask: what would a table show?

#### `start_redpanda`: Start Redpanda and meet the lab

**Type:** lesson. **Goal:** Start and stop the broker, and know the three tools of the course: docker compose, ./rpk and python -m lab.

**Sections:**

- Redpanda is one program that speaks the Kafka protocol. Everything here works the same with Apache Kafka, except the rpk tool. No Java, no ZooKeeper, one container.
- `docker compose up -d --wait` starts it, and returns when the broker is healthy. `docker compose stop` stops it and keeps the data. `docker compose down -v` deletes the container and its data. The first start downloads about 134 MB (578 MB on disk).
- Two addresses: programs on your computer use 127.0.0.1:19092, programs inside the container use redpanda:9092. A Kafka client connects to the first address, and the broker then tells it which address to use. A wrong advertised address is the classic "it connects, then hangs" problem.
- `./rpk` runs rpk inside the container. Show `./rpk cluster info` and `./rpk topic list`.
- A first look at topics, because the next exercise needs it: a topic is a named list of messages. Create demo-hello, send it two lines with `printf "one\ntwo\n" | ./rpk topic produce demo-hello`, read them with `./rpk topic consume demo-hello -n 2`, then delete it with `./rpk topic delete demo-hello`.
- The lab: `python -m lab reset <exercise>` (fresh topics and data), `run` (reset, then run your file), `again` (run without a reset). Pressing v always starts with a reset, so nothing you try by hand can break a check.
- Not running? `v` says: Redpanda is not answering on 127.0.0.1:19092. Start it: docker compose up -d --wait.

**Diagram:** Your computer as a big box. Inside it: a terminal with Python (arrow to 127.0.0.1:19092) and a container box "streaming-redpanda" with rpk inside (arrow to redpanda:9092). Both arrows end at the same broker.

**Worked example:** The real output of `docker compose up -d --wait` (last line: Container streaming-redpanda Healthy) and of `./rpk cluster info`.

**Note:** Mac needs Docker Desktop or OrbStack running. WSL needs Docker Desktop with the WSL integration turned on for Ubuntu.

#### `hello_stream`: Your first topic

**Type:** exercise, verifier `kafka`, lesson `start_redpanda`. **Goal:** Create a topic and produce a message with rpk.

Scaffold, `exercises/stage0/hello_stream.sh`:

```bash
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

# TODO 2: send the text  hello  to it. rpk topic produce reads messages from standard input,
#         one per line, so pipe an echo into it.
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO 1: create the topic hello-stream (./rpk topic create ...)
+./rpk topic create hello-stream
 
@@
 #         one per line, so pipe an echo into it.
+echo "hello" | ./rpk topic produce hello-stream
```

**Checks:** Runs the file after a reset. (1) A topic named hello-stream exists. (2) Its messages, read from the start, are exactly one: the bytes `hello`.

**The untouched scaffold fails because:** Both commands are missing, so the topic does not exist.

**Hints:**

1. You need two commands. The first makes the topic, the second sends a message to it. `./rpk topic --help` lists what rpk can do with topics.
2. `./rpk topic create NAME` makes a topic. `./rpk topic produce NAME` sends every line of its standard input as one message. Use a pipe to give it a line.
3. First `./rpk topic create hello-stream`, then `echo "hello" | ./rpk topic produce hello-stream`.

#### `meet_the_events`: Meet the booking events

**Type:** exercise, verifier `local`, lesson `welcome`. **Goal:** Read the dataset closely enough to see that events are repeated and arrive out of order.

Scaffold, `exercises/stage0/meet_the_events.py`:

```python
"""Exercise: Meet the booking events

Goal: look at the data you will stream in this course, and fill in four answers.

The course has a small generator. It makes the same events on every computer.
This command prints them, one JSON object per line, in the order the server received them:

    python -m lab events | head -3

Useful tools: wc -l, grep, sort -u, and python itself.

Write your answers below, save the file, and press v in the course window.
"""

# 1. How many lines does `python -m lab events` print?
LINES = None

# 2. Some events were sent twice: same event_id, two lines. How many different event_id values are there?
UNIQUE_EVENTS = None

# 3. Which field says when the thing happened in the real world? (a string: the field's name)
HAPPENED_FIELD = None

# 4. Which event_id was the first to reach the server? It is not evt-0001. Look at received_at.
FIRST_TO_ARRIVE = None
```

Solution, as a change to the scaffold:

```diff
@@
 # 1. How many lines does `python -m lab events` print?
-LINES = None
+LINES = 392
 
 # 2. Some events were sent twice: same event_id, two lines. How many different event_id values are there?
-UNIQUE_EVENTS = None
+UNIQUE_EVENTS = 373
 
 # 3. Which field says when the thing happened in the real world? (a string: the field's name)
-HAPPENED_FIELD = None
+HAPPENED_FIELD = "event_time"
 
 # 4. Which event_id was the first to reach the server? It is not evt-0001. Look at received_at.
-FIRST_TO_ARRIVE = None
+FIRST_TO_ARRIVE = "evt-0002"
```

**Checks:** Imports the file. LINES is 392, UNIQUE_EVENTS is 373, HAPPENED_FIELD is "event_time", FIRST_TO_ARRIVE is "evt-0002".

**The untouched scaffold fails because:** Every answer is None.

**Hints:**

1. Print a few lines and read the field names. The file is in order of arrival, so the first line is the first event that reached the server.
2. `wc -l` counts lines. For different event ids, cut the id out of each line with `grep -o '"event_id": "[^"]*"'`, then `sort -u`, then count. Two fields hold a time: one is about the world, one is about the server.
3. `python -m lab events | wc -l` gives 392. `python -m lab events | grep -o '"event_id": "[^"]*"' | sort -u | wc -l` gives 373. The other two answers are `"event_time"` and the event_id on the first line, `"evt-0002"`.

**Quiz topics, stage 0** (`quiz/stage0.yaml`, on `meet_the_events`):

- what an event is, compared with the current row in a table
- what the broker does, and that producer and consumer do not wait for each other
- which address a program on your computer uses, and which one a program inside the container uses
- what `docker compose stop` keeps and `docker compose down -v` deletes
- what `python -m lab run` resets, and what `again` does not
- why one event_id can appear on two lines
- why the first event to arrive is not the first that happened


### Stage 1: Topics are logs

#### `the_log`: Topics, offsets and the log

**Type:** lesson. **Goal:** Explain topic, partition, offset and high watermark, and why reading a message does not remove it.

**Sections:**

- A topic is a named log: new messages go at the end, nothing in the middle changes. That is why it can be fast and why many programs can read it at once.
- A topic is cut into partitions. Each partition is its own log. A message's address is topic, partition, offset. Offsets start at 0 in every partition and never repeat.
- The high watermark is the offset the next message will get. Read the table of `./rpk topic describe -p`.
- Reading moves the reader, not the log. Compare with a queue, where a message is gone once somebody takes it.
- What is in a message: key, value, headers, timestamp. Key and value are bytes: the broker does not know JSON.
- rpk to look around: `topic create`, `topic describe -p`, `topic consume -p -o -n -f`. Without -n or an end offset, consume keeps waiting. Stop it with Ctrl + C, or read up to now with `-o :end`.

**Diagram:** Three horizontal logs, partition 0, 1 and 2, with numbered boxes. An arrow labelled "next message: offset 34, the high watermark" after the last box of partition 0. Two readers under partition 1 at different offsets.

**Worked example:** `python -m lab reset seek_replay`, then `./rpk topic describe seek-replay -p`. Real output: partitions 0, 1, 2 with high watermarks 125, 124, 124. Add them up: 373. Do not use the topic of read_the_log: its output holds the exercise's answers. Use partition 0, offset 3 as the example.

#### `create_topic`: Create a topic with settings

**Type:** exercise, verifier `kafka`, lesson `the_log`. **Goal:** Set the partition count and the retention of a new topic.

Scaffold, `exercises/stage1/create_topic.sh`:

```bash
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
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO: one command that creates the topic with both settings
+./rpk topic create create-topic -p 3 -c retention.ms=86400000
```

**Checks:** Runs the file after a reset. (1) create-topic has 3 partitions. (2) Its retention.ms is 86400000.

**The untouched scaffold fails because:** No command creates the topic.

**Hints:**

1. One command does both. Open `./rpk topic create --help` and find the flag for partitions and the flag for topic settings.
2. `-p` takes the number of partitions. `-c name=value` sets a topic setting, and the setting here is `retention.ms`.
3. `./rpk topic create create-topic -p 3 -c retention.ms=86400000`

#### `read_the_log`: Read the log with rpk

**Type:** exercise, verifier `local`, lesson `the_log`. **Goal:** Find a message by its address, and prove to yourself that reading removes nothing.

**Given:** 100 clean events in 3 partitions. Event i went to partition i % 3, so every offset is the same on every computer.

Scaffold, `exercises/stage1/read_the_log.py`:

```python
r"""Exercise: Read the log with rpk

Goal: explore a topic that already has messages, and fill in four answers.

Fill the topic first:  python -m lab reset read_the_log

Then use these, and change the numbers to find what you need:

    ./rpk topic describe read-the-log -p                      one line per partition
    ./rpk topic consume read-the-log -p 1 -o 5 -n 1           partition 1, start at offset 5, 1 message
    ./rpk topic consume read-the-log -o start -n 5 -f '%p %o %v\n'   partition, offset, value

Write your answers below, save the file, and press v in the course window.
"""

# 1. How many messages are in the whole topic? (add up the partitions)
MESSAGES = None

# 2. What offset will the next message in partition 0 get?
NEXT_OFFSET_P0 = None

# 3. What is the event_id of the message at partition 2, offset 7?
EVENT_AT_P2_O7 = None

# 4. Read partition 1 from the start twice. How many messages does the topic hold after that?
MESSAGES_AFTER_READING = None
```

Solution, as a change to the scaffold:

```diff
@@
 # 1. How many messages are in the whole topic? (add up the partitions)
-MESSAGES = None
+MESSAGES = 100
 
 # 2. What offset will the next message in partition 0 get?
-NEXT_OFFSET_P0 = None
+NEXT_OFFSET_P0 = 34
 
 # 3. What is the event_id of the message at partition 2, offset 7?
-EVENT_AT_P2_O7 = None
+EVENT_AT_P2_O7 = "evt-0018"
 
 # 4. Read partition 1 from the start twice. How many messages does the topic hold after that?
-MESSAGES_AFTER_READING = None
+MESSAGES_AFTER_READING = 100
```

**Checks:** Imports the file. MESSAGES is 100, NEXT_OFFSET_P0 is 34, EVENT_AT_P2_O7 is "evt-0018", MESSAGES_AFTER_READING is 100.

**The untouched scaffold fails because:** Every answer is None.

**Hints:**

1. `./rpk topic describe read-the-log -p` answers the first two questions. The last column is the high watermark.
2. To read one message, give consume a partition (`-p`), a start offset (`-o`) and a count (`-n 1`). For the last question, read partition 1 twice and run describe again.
3. The watermarks are 34, 33 and 33, so there are 100 messages and the next offset in partition 0 is 34. `./rpk topic consume read-the-log -p 2 -o 7 -n 1` shows the event: `"evt-0018"`. Reading changes nothing, so the last answer is 100 again.

#### `retention`: Retention and compaction

**Type:** lesson. **Goal:** Choose between deleting old messages and keeping the newest message per key.

**Sections:**

- A log cannot grow forever. cleanup.policy=delete drops old data by age (retention.ms) or by size per partition (retention.bytes). Redpanda's default is 7 days (604800000 ms) and no size limit. -1 means keep forever.
- Deletion works on whole segments (files), and never on the newest one, so a message can live longer than retention.ms. Offsets do not start again at 0: the log start offset moves up.
- What it means for you: a consumer that is down for longer than the retention can lose data. Retention is your time to fix a bug and read again.
- cleanup.policy=compact keeps at least the newest message of each key. Good for "current state" topics, such as the latest price per listing. It needs keys. It runs in the background, so for a while you still see older values.
- A message with a key and no value (null, `value=None` in Python) is a tombstone: it tells compaction to forget the key. An empty value, `b""`, is an ordinary message.
- Change a setting on a live topic with `./rpk topic alter-config`. The number of partitions is not a setting (Stage 3).

**Diagram:** One log drawn twice. Top, "delete": the oldest boxes crossed out, offsets 5, 6, 7 remain. Bottom, "compact": keys A B A C A, with the first two A boxes crossed out.

**Worked example:** `./rpk topic describe topic-settings` read as a table. The SOURCE column says whether a value is the default (DEFAULT_CONFIG) or was set on this topic (DYNAMIC_TOPIC_CONFIG). retention.ms shows -1 and DYNAMIC_TOPIC_CONFIG, because the lab set it.

**Note:** Do not show a compacted topic shrinking. The moment when compaction runs is not predictable, so no exercise checks it.

#### `topic_settings`: Change how long a topic remembers

**Type:** exercise, verifier `kafka`, lesson `retention`. **Goal:** Change a live topic, and create a compacted one.

**Given:** topic-settings exists, with retention.ms=-1 and 10 messages, so that a check can see when it was deleted and made again. (The lab creates its topics that way, so that old fixtures are never deleted.)

Scaffold, `exercises/stage1/topic_settings.sh`:

```bash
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

# TODO 2: create topic-settings.latest with cleanup.policy=compact
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO 1: change retention.ms on topic-settings
+./rpk topic alter-config topic-settings --set retention.ms=259200000
 
 # TODO 2: create topic-settings.latest with cleanup.policy=compact
+./rpk topic create topic-settings.latest -c cleanup.policy=compact
```

**Checks:** Runs the file after a reset. (1) retention.ms of topic-settings is 259200000. (2) topic-settings.latest exists and its cleanup.policy is compact. (3) topic-settings still holds its 10 messages.

**The untouched scaffold fails because:** retention.ms is still -1 and the second topic does not exist.

**Hints:**

1. The first topic already exists, so `topic create` cannot help. rpk has another command for changing a topic: look at `./rpk topic --help`.
2. `./rpk topic alter-config TOPIC --set name=value` changes a setting. For the second topic, `./rpk topic create` takes the same kind of setting with `-c`.
3. `./rpk topic alter-config topic-settings --set retention.ms=259200000`, then `./rpk topic create topic-settings.latest -c cleanup.policy=compact`.

**Quiz topics, stage 1** (`quiz/stage1.yaml`, on `topic_settings`):

- what an offset is, and that every partition starts at 0
- what the high watermark means
- what happens to a message after somebody reads it
- the address of a message: topic, partition, offset
- what retention.ms does, and what 7 days by default means for a consumer that was down
- delete or compact: which one fits "latest price per listing"
- what key and value are to the broker: bytes
- how to change a setting on a topic that exists


### Stage 2: Producers

#### `producer`: How a producer sends

**Type:** lesson. **Goal:** Explain what happens between produce() and the broker, and why flush() and delivery reports exist.

**Sections:**

- produce() is asynchronous: it puts the message in a queue in memory and returns at once. A background thread sends the queue in batches.
- flush() waits for the queue to empty. A program that ends without it can lose what is still in the queue (usually lost, but sometimes the background thread wins the race). The client prints a warning ("Producer terminating with 50 messages ... still in queue"), but the exit code is 0.
- Values are bytes: json.dumps(event).encode().
- acks: the broker answers when the message is stored. The default of this client is acks=all. acks=0 does not wait for an answer.
- Batches: linger.ms (default 5) is how long a message waits for company. compression.type (default none; lz4 and zstd are common) works per batch.
- Delivery reports: on_delivery(err, msg) runs once per message, during poll() or flush(). Without it you do not see refusals. In a loop, call producer.poll(0) after each produce.
- When the queue is full (100,000 messages by default) produce() raises BufferError: call poll() and try again.

**Diagram:** Python program with produce() arrows into a box "queue in memory", a background thread carrying a batch to the broker, and a dashed arrow back: "delivery report: ok / refused".

**Worked example:** Send three small messages to a demo topic with and without flush(). Without it, `./rpk topic consume` shows nothing. Use a topic name that no exercise uses.

**Note:** Common mistake to include: a wrong topic name. flush() waits 30 seconds, the delivery report says "Unknown topic or partition", and without a callback the program ends as if all was well (measured on the pinned versions; the course broker does not create topics by itself).

#### `first_producer`: Your first producer

**Type:** exercise, verifier `kafka`, lesson `producer`. **Goal:** Produce JSON events and make sure they arrive.

Scaffold, `exercises/stage2/first_producer.py`:

```python
"""Exercise: Your first producer

Goal: send the first 50 booking events to the topic first-producer as JSON.

- produce() wants bytes. json.dumps(event) makes a string, .encode() makes it bytes.
- produce() only puts the message in a queue in your program's memory.
  flush() waits until the broker has everything. Without it, the program ends and the queue is lost.

Try it:  python -m lab run first_producer
Look:    ./rpk topic consume first-producer -o start -n 2
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

TOPIC = "first-producer"
events = booking_events(duplicates=False)[:50]

producer = Producer({"bootstrap.servers": BOOTSTRAP})

for event in events:
    # TODO 1: turn the event into JSON bytes and produce it to TOPIC
    pass

# TODO 2: wait until every message is delivered
print(f"done, {len(events)} events")
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO 1: turn the event into JSON bytes and produce it to TOPIC
-    pass
+    producer.produce(TOPIC, value=json.dumps(event).encode())
 
 # TODO 2: wait until every message is delivered
+producer.flush()
 print(f"done, {len(events)} events")
```

**Checks:** Runs the file after a reset, then reads the topic. (1) It holds 50 messages. (2) Their JSON values equal the first 50 clean events, in order.

**The untouched scaffold fails because:** Nothing is produced, so the topic is empty.

**Hints:**

1. The loop does nothing with `event` yet. Something also has to happen after the loop, before the program ends.
2. `producer.produce(topic, value=...)` takes bytes. `json.dumps(event)` gives you a string, and strings have `.encode()`. After the loop, `producer.flush()` waits for delivery.
3. In the loop: `producer.produce(TOPIC, value=json.dumps(event).encode())`. After it: `producer.flush()`.

#### `delivery_reports`: Did it arrive?

**Type:** exercise, verifier `kafka`, lesson `producer`. **Goal:** Use a delivery callback to find the messages that the broker refused.

**Given:** The topic accepts batches up to 2000 bytes (max.message.bytes). Two events carry a 5000-byte note. batch.num.messages=1 sends each message alone.

Scaffold, `exercises/stage2/delivery_reports.py`:

```python
"""Exercise: Did it arrive?

Goal: find out which messages the broker refused.

produce() never tells you that the broker said no. A delivery report does: a function that the producer
calls once per message, with (err, msg). err is None when the message is safely stored.

The topic delivery-reports refuses messages over 2000 bytes, and two of these 30 events carry a very
long note. The callback runs inside producer.poll() and producer.flush(), not on its own.

Try it:  python -m lab run delivery_reports
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events, report

TOPIC = "delivery-reports"
events = booking_events(duplicates=False)[:30]
events[4]["note"] = "x" * 5000
events[21]["note"] = "x" * 5000

# batch.num.messages=1 sends each message alone, so one refused message does not take others with it
producer = Producer({"bootstrap.servers": BOOTSTRAP, "batch.num.messages": 1})
delivered = []
failed = []


def on_delivery(err, msg):
    event_id = msg.key().decode()
    # TODO 1: append event_id to failed when err is set, and to delivered when it is not
    pass


for event in events:
    # TODO 2: pass the callback: on_delivery=on_delivery
    producer.produce(TOPIC, key=event["event_id"], value=json.dumps(event).encode())
    producer.poll(0)

producer.flush()
report(delivered=len(delivered), failed=sorted(failed))
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO 1: append event_id to failed when err is set, and to delivered when it is not
-    pass
+    (failed if err else delivered).append(event_id)
 
@@
     # TODO 2: pass the callback: on_delivery=on_delivery
-    producer.produce(TOPIC, key=event["event_id"], value=json.dumps(event).encode())
+    producer.produce(TOPIC, key=event["event_id"], value=json.dumps(event).encode(), on_delivery=on_delivery)
     producer.poll(0)
```

**Checks:** Runs the file after a reset. (1) The reported failed list is exactly the two oversized event ids. (2) delivered equals the number of messages in the topic, 28.

**The untouched scaffold fails because:** The callback does nothing and is not passed to produce(), so both lists stay empty.

**Hints:**

1. Two things are missing: the body of the function, and telling the producer to call it.
2. `err` is None when the message was stored. Use that to choose the list. `produce()` has a parameter called `on_delivery` that takes the function itself, without brackets.
3. In the callback: `failed.append(event_id) if err else delivered.append(event_id)`. In the loop, add `on_delivery=on_delivery` to `produce(...)`.

#### `event_design`: What goes in an event

**Type:** lesson. **Goal:** Design an event that other teams can use without asking you.

**Sections:**

- Name facts, not commands: booking_paid, not pay_booking. An event has already happened.
- Fields every event needs: a unique event_id (to recognise repeats), event_type, event_time (when it happened, in UTC, ISO 8601), the business id (booking_id), and the data itself.
- Two times: event_time comes from the source. received_at comes from the server. Keep both. Stage 8 needs them.
- Data contract: which fields are required, their types, allowed values. Adding an optional field is safe. Renaming or removing one breaks readers you do not know about.
- Check at the producer, where the mistake is made and can be fixed. Put bad events in a separate topic with the reason, so nothing disappears silently.
- Headers hold data about the message (a reason, a trace id), not the event itself. In Python they arrive as a list of (name, bytes) pairs.
- Schema Registry in one paragraph: a service that stores the contract and refuses events that break it. Not used in this course.

**Diagram:** One JSON event with labels pointing at the fields: "recognise repeats", "when it happened", "which booking", "the facts".

**Worked example:** Take `{"type": "update", "id": 44, "time": "3pm"}` and improve it step by step until it looks like a course event.

#### `validate_events`: Check events before you send them

**Type:** exercise, verifier `kafka`, lesson `event_design`. **Goal:** Send valid events to one topic and invalid ones to another, with a reason.

**Given:** The first 60 clean events, five of them damaged: a missing booking_id (index 7), a negative amount (19), an unknown type booking_payed (23), a missing event_time (41), an amount that is a string (52).

Scaffold, `exercises/stage2/validate_events.py`:

```python
"""Exercise: Check events before you send them

Goal: send good events to validate-events, and bad ones to validate-events.rejected with the reason.

An event is good when all of these are true:
1. It has every field in REQUIRED.
2. Its event_type is one of TYPES.
3. Its amount is an int above 0.

Write problem(event). It returns None for a good event, and a short text for a bad one.
Any wording works. The checks look at which topic each event went to and that the reason is not empty.

Try it:  python -m lab run validate_events
Look:    ./rpk topic consume validate-events.rejected -o start -n 1
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP
from lab.events import broken_events

REQUIRED = ["event_id", "event_type", "booking_id", "city", "amount", "event_time"]
TYPES = {"booking_created", "booking_paid", "booking_cancelled"}


def problem(event):
    # TODO 1: return a reason for each of the three rules
    return None


producer = Producer({"bootstrap.servers": BOOTSTRAP})
for event in broken_events():
    value = json.dumps(event).encode()
    reason = problem(event)
    # TODO 2: when there is a reason, send to validate-events.rejected instead,
    #         with headers=[("reason", reason)]
    producer.produce("validate-events", value=value)
producer.flush()
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO 1: return a reason for each of the three rules
+    for field in REQUIRED:
+        if field not in event:
+            return f"missing {field}"
+    if event["event_type"] not in TYPES:
+        return f"unknown event_type {event['event_type']}"
+    if not isinstance(event["amount"], int) or event["amount"] <= 0:
+        return f"bad amount {event['amount']!r}"
     return None
@@
     #         with headers=[("reason", reason)]
+    if reason:
+        producer.produce("validate-events.rejected", value=value, headers=[("reason", reason)])
+        continue
     producer.produce("validate-events", value=value)
```

**Checks:** Runs the file after a reset. (1) validate-events holds exactly the 55 good events, in order. (2) validate-events.rejected holds exactly the 5 bad ones, in order. (3) Each rejected message has a header `reason` that is not empty.

**The untouched scaffold fails because:** problem() always returns None, so all 60 go to validate-events.

**Hints:**

1. Write the three rules in the order of the docstring. Check that the fields exist first, or `event["amount"]` raises a KeyError.
2. Loop over REQUIRED with `if field not in event`. Check the type with `not in TYPES`. For the amount, `isinstance(event["amount"], int)` must be true before you compare it with 0. In the main loop, `reason` decides the topic, and `headers=` takes a list of pairs.
3. Rule 3 is `if not isinstance(event["amount"], int) or event["amount"] <= 0: return "bad amount"`. In the loop: `if reason:` then `producer.produce("validate-events.rejected", value=value, headers=[("reason", reason)])` and `continue`.

**Quiz topics, stage 2** (`quiz/stage2.yaml`, on `validate_events`):

- what produce() has done when it returns
- what a program without flush() risks
- when a delivery callback runs
- what err is None means in the callback
- what a wrong topic name looks like to the program
- good event names: facts in the past tense
- the difference between event_time and received_at
- where a bad event goes, and why with a reason


### Stage 3: Partitions and keys

#### `partitions_and_keys`: Partitions, keys and order

**Type:** lesson. **Goal:** Choose a key that keeps related events in order and spreads the work.

**Sections:**

- Why partitions: several consumers can read one topic at the same time, one partition each.
- Kafka promises order inside one partition. Between partitions there is no order.
- The key decides the partition: same key, same partition. So one booking's events stay in order when booking_id is the key.
- No key: this client picks a random partition and stays with it for a few milliseconds ("sticky"), so batches are fuller. Do not rely on any pattern.
- Hot partition: a key with few or uneven values (city, event_type) fills one partition. More partitions do not help, because one key always goes to one partition.
- How to choose: which events must stay in order together? That id is the key. Then check that there are many different values.

**Diagram:** Events with coloured booking ids falling into three partitions. All events of one booking (1006) land in one partition, in order. A second small panel, "key = city": the partitions get 88, 0 and 285 messages.

**Worked example:** Ten messages with the key city, then `./rpk topic consume ... -f '%p %k\n'`. Real numbers from the exercise data: with the city as key, one of 4 partitions gets 243 of 373 messages (65%).

#### `keyed_producer`: Keep each booking in order

**Type:** exercise, verifier `kafka`, lesson `partitions_and_keys`. **Goal:** Add a key, so that each booking's events share a partition.

**Given:** The producer has sticky.partitioning.linger.ms=0, so that messages without a key are visibly scattered.

Scaffold, `exercises/stage3/keyed_producer.py`:

```python
r"""Exercise: Keep each booking in order

Goal: send every event with its booking_id as the key, so all events of one booking share a partition.

The topic keyed-producer has 3 partitions. Right now the messages have no key, so the events of one
booking can land in different partitions, and nobody can read them back in order.

A key is bytes, like the value: str(event["booking_id"]).encode()

Try it:  python -m lab run keyed_producer
Look:    ./rpk topic consume keyed-producer -o start -n 9 -f '%p %k %v\n'
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

TOPIC = "keyed-producer"

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "sticky.partitioning.linger.ms": 0,  # messages without a key go to a random partition, one by one
})
for event in booking_events(duplicates=False):
    # TODO: add the key
    producer.produce(TOPIC, value=json.dumps(event).encode())
producer.flush()
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: add the key
-    producer.produce(TOPIC, value=json.dumps(event).encode())
+    producer.produce(TOPIC, key=str(event["booking_id"]).encode(), value=json.dumps(event).encode())
 producer.flush()
```

**Checks:** Runs the file after a reset. (1) The topic holds 373 messages. (2) Every message's key is its booking_id as text bytes. (3) No booking is in two partitions, and each booking's events are in the order they were sent.

**The untouched scaffold fails because:** No message has a key, so test 2 fails for all 373.

**Hints:**

1. `produce()` has a parameter for the key, next to `value`.
2. The key must be bytes, and booking_id is a number. Go from number to text to bytes.
3. Add `key=str(event["booking_id"]).encode()` to the `produce(...)` call.

#### `hot_key`: Fix a hot partition

**Type:** exercise, verifier `kafka`, lesson `partitions_and_keys`. **Goal:** Replace a skewed key with one that spreads the load and keeps the order.

Scaffold, `exercises/stage3/hot_key.py`:

```python
"""Exercise: Fix a hot partition

Goal: pick a better key.

This producer uses the city as the key. Most bookings are in Hanoi, so one partition gets most of the
work and the others wait. Run it and look at the HIGH-WATERMARK column:

    python -m lab run hot_key
    ./rpk topic describe hot-key -p

Change KEY_FIELD to another field of the event so that both of these are true:
1. No partition holds more than 45% of the messages.
2. All events of one booking are still in one partition.
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

TOPIC = "hot-key"
KEY_FIELD = "city"  # TODO

producer = Producer({"bootstrap.servers": BOOTSTRAP})
for event in booking_events(duplicates=False):
    producer.produce(TOPIC, key=str(event[KEY_FIELD]).encode(), value=json.dumps(event).encode())
producer.flush()
```

Solution, as a change to the scaffold:

```diff
@@
 TOPIC = "hot-key"
-KEY_FIELD = "city"  # TODO
+KEY_FIELD = "booking_id"
 
```

**Checks:** Runs the file after a reset. (1) The topic holds 373 messages. (2) No partition holds more than 45% of them. (3) No booking is in two partitions. booking_id, user_id and listing_id all pass (tested), because a booking has one user and one listing.

**The untouched scaffold fails because:** With city as the key, one partition holds 65%.

**Hints:**

1. Count how many different values each field has: `city` has 4. You want a field with many.
2. `event_id` has many values, but each event of a booking has a different one. Pick a field with many values that stays the same for a whole booking.
3. `KEY_FIELD = "booking_id"`

#### `partitioners`: How a key finds its partition

**Type:** lesson. **Goal:** Predict which partition a key goes to, and say what breaks when the partition count or the hash changes.

**Sections:**

- The rule: hash(key) % number of partitions. Two parts, so two ways to break it.
- Different hashes: confluent-kafka (librdkafka) uses CRC32 by default (consistent_random). Java clients and rpk use murmur2. The same key can land in different partitions. Set partitioner=murmur2_random when others write or join the same data.
- Co-partitioning: two topics with the same keys, the same partition count and the same hash can be joined partition by partition.
- Growing a topic: 3 to 6 partitions changes the % part. Old messages stay where they are, new ones may go somewhere else. For those keys the order across the change is lost.
- You can add partitions but never remove them. Start with room to grow. A new topic plus a copy is the clean way to change a keyed topic.
- How many: enough for the consumers you want to run at the same time. Every partition costs the broker memory and files.

**Diagram:** key 1006 goes through a box "murmur2 % 3" to partition 2 and through a box "murmur2 % 6" to partition 5. Next to it, for 6 partitions: murmur2 gives 5, CRC32 gives 0. (All four numbers were computed; do not change them by hand.)

**Worked example:** Produce keys 1001 to 1008 with rpk to a 6-partition demo topic. Real result (murmur2): 1001 to 0, 1002 to 3, 1003 to 1, 1004 to 4, 1005 to 2, 1006 to 5, 1007 to 3, 1008 to 3. The lab's murmur2_random producer puts them in the same places.

#### `same_partitioner`: Two teams, one partitioner

**Type:** exercise, verifier `kafka`, lesson `partitioners`. **Goal:** Make a Python producer agree with producers that use the Java hash.

**Given:** same-partitioner.bookings already holds 200 bookings, keyed by booking_id with murmur2. Both topics have 6 partitions.

Scaffold, `exercises/stage3/same_partitioner.py`:

```python
r"""Exercise: Two teams, one partitioner

Goal: put each booking's review in the same partition number as the booking itself.

Another team fills same-partitioner.bookings from a Java service, keyed by booking_id.
This program fills same-partitioner.reviews, with the same key and the same number of partitions.
A consumer that reads partition 2 of both topics should find matching bookings. It does not.

The key is turned into a partition by a hash. Java clients and rpk use one called murmur2.
confluent-kafka for Python uses another one (CRC32) unless you set the "partitioner" option.

Set "partitioner" to "murmur2_random".

Try it:  python -m lab run same_partitioner
Look:    ./rpk topic consume same-partitioner.bookings -o start -n 5 -f '%p %k\n'
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP, booking_events

config = {
    "bootstrap.servers": BOOTSTRAP,
    # TODO: add the partitioner
}
producer = Producer(config)
for event in booking_events(duplicates=False):
    if event["event_type"] == "booking_paid":
        review = {"booking_id": event["booking_id"], "stars": 3 + event["booking_id"] % 3}
        producer.produce("same-partitioner.reviews", key=str(event["booking_id"]).encode(),
                         value=json.dumps(review).encode())
producer.flush()
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: add the partitioner
+    "partitioner": "murmur2_random",
 }
```

**Checks:** Runs the file after a reset. (1) same-partitioner.reviews holds 148 messages. (2) Each review is in the same partition number as its booking.

**The untouched scaffold fails because:** With the default CRC32 hash, 128 of the 148 reviews are in another partition.

**Hints:**

1. Nothing is wrong with the keys. The producer's config needs one more line.
2. The option is called `partitioner`, and the docstring names the value.
3. Add `"partitioner": "murmur2_random",` to `config`.

#### `more_partitions`: What happens when a topic grows

**Type:** exercise, verifier `kafka`, lesson `partitioners`. **Goal:** Grow a topic from Python and measure how many keys move.

Scaffold, `exercises/stage3/more_partitions.py`:

```python
"""Exercise: What happens when a topic grows

Goal: grow more-partitions from 3 to 6 partitions, then count the bookings whose key now points to a
different partition.

- admin.create_partitions([NewPartitions(topic, new_total)]) returns a dict: topic name to future.
  future.result() waits until it is done, and raises an error if it failed.
- new_total is the total you want, not how many to add.

Try it:  python -m lab run more_partitions
"""

import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewPartitions

from lab import BOOTSTRAP, report

TOPIC = "more-partitions"
BOOKINGS = range(1001, 1201)


def send_one_message_per_booking():
    """Returns {booking_id: the partition its message landed in}."""
    landed = {}
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    for booking_id in BOOKINGS:
        producer.produce(TOPIC, key=str(booking_id).encode(), value=b"{}",
                         on_delivery=lambda err, msg: landed.update({int(msg.key()): msg.partition()}))
    producer.flush()
    return landed


admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
before = send_one_message_per_booking()

# TODO 1: grow TOPIC to 6 partitions and wait for the result
time.sleep(1)  # give the broker a moment to share the news

after = send_one_message_per_booking()

# TODO 2: count the bookings whose partition is different in `after`
moved = 0
report(partitions_used=len(set(after.values())), moved=moved)
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO 1: grow TOPIC to 6 partitions and wait for the result
+admin.create_partitions([NewPartitions(TOPIC, 6)])[TOPIC].result()
 time.sleep(1)  # give the broker a moment to share the news
@@
 # TODO 2: count the bookings whose partition is different in `after`
-moved = 0
+moved = sum(before[b] != after[b] for b in BOOKINGS)
 report(partitions_used=len(set(after.values())), moved=moved)
```

**Checks:** Runs the file after a reset. (1) The topic has 6 partitions. (2) The reported moved count equals the number of keys found in two partitions of the topic. With the course data that is 105 of 200.

**The untouched scaffold fails because:** The topic still has 3 partitions and no key moved.

**Hints:**

1. Step 1 is one line with `admin.create_partitions`. Step 2 compares two dicts that have the same keys.
2. `create_partitions` takes a list of `NewPartitions(topic, total)` and returns a dict of futures. Wait for the one named TOPIC with `.result()`. For the count, look at `before[b]` and `after[b]` for each booking.
3. `admin.create_partitions([NewPartitions(TOPIC, 6)])[TOPIC].result()` and `moved = sum(before[b] != after[b] for b in BOOKINGS)`.

**Quiz topics, stage 3** (`quiz/stage3.yaml`, on `more_partitions`):

- where Kafka promises order, and where it does not
- which key keeps one booking's events in order
- why city is a poor key
- why more partitions do not fix a hot key
- why the same key lands in different partitions from Python and from Java
- what co-partitioning needs: same key, same count, same hash
- what happens to old and new messages of a key when a topic grows
- that the partition count can go up and never down


### Stage 4: Consumers

#### `poll_loop`: The poll loop

**Type:** lesson. **Goal:** Write a consumer loop that handles "nothing yet", errors and bad messages.

**Sections:**

- The config: bootstrap.servers, group.id (required), auto.offset.reset. A new group starts at the end by default (largest), so set earliest to read what is already there.
- subscribe() asks for a topic. Joining the group happens inside poll(), so the first calls often return None.
- The three results of poll(timeout): None, a message with error(), a real message. Handle them in that order.
- value() gives bytes. Decode them yourself.
- close() leaves the group cleanly. A program that dies without it stays a member until session.timeout.ms passes (45 seconds by default). The course sets 6 seconds, so a crash costs you 6 seconds, not 45.
- Reading to the end: enable.partition.eof and the _PARTITION_EOF event, one per partition. Real services do not stop.
- Poison messages: one bad message must not stop the stream. Put it in a dead letter queue (DLQ) with the reason and go on. Look at the DLQ regularly.

**Diagram:** A loop: poll, then a fork with three ways: "None: go round", "error: raise", "message: decode, work", all leading back to poll. A side exit from "decode" to a small topic labelled DLQ.

**Worked example:** A consumer that prints 5 messages and stops, with real output. The learner sees where a `while True` loop would go.

**Note:** Common mistakes: calling value() before checking error(); no group.id; forgetting auto.offset.reset and seeing nothing; a second run that reads nothing, because the group saved its place (that is Stage 5; `python -m lab run` resets it).

#### `first_consumer`: Count events with a poll loop

**Type:** exercise, verifier `kafka`, lesson `poll_loop`. **Goal:** Write the poll loop once by hand.

**Given:** 100 clean events in one partition.

Scaffold, `exercises/stage4/first_consumer.py`:

```python
"""Exercise: Count events with a poll loop

Goal: read the 100 messages in first-consumer and count them per event_type.

The loop of every Kafka consumer:
1. msg = consumer.poll(1.0) waits up to one second for a message.
2. msg is None when nothing came in time. That is normal: go round again.
3. msg.error() is set when something went wrong. Raise it.
4. Otherwise msg.value() holds the bytes that the producer sent.

Try it:  python -m lab run first_consumer
"""

import json
from collections import Counter

from confluent_kafka import Consumer, KafkaException

from lab import BOOTSTRAP, report

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "first-consumer",
    "auto.offset.reset": "earliest",  # a new group starts at the oldest message, not at the end
    "session.timeout.ms": 6000,  # if this program crashes, the group forgets it after 6 seconds, not 45
})
consumer.subscribe(["first-consumer"])

counts = Counter()
while sum(counts.values()) < 100:
    # TODO: poll, handle None and errors, decode the JSON value, and add 1 to counts[event_type]
    break

consumer.close()
report(counts=counts)
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: poll, handle None and errors, decode the JSON value, and add 1 to counts[event_type]
-    break
+    msg = consumer.poll(1.0)
+    if msg is None:
+        continue
+    if msg.error():
+        raise KafkaException(msg.error())
+    event = json.loads(msg.value())
+    counts[event["event_type"]] += 1
 
```

**Checks:** Runs the file after a reset. The reported counts equal the counts per event_type of the first 100 clean events: 65 created, 33 paid, 2 cancelled.

**The untouched scaffold fails because:** The loop breaks at once, so the counts are empty.

**Hints:**

1. Remove the `break`. The docstring lists the four steps in order. Two of them end with going round again or raising.
2. `msg = consumer.poll(1.0)`. If it is None, `continue`. If `msg.error()` is set, `raise KafkaException(msg.error())`. After that, `json.loads(msg.value())` is the event.
3. The last two lines of the loop are `event = json.loads(msg.value())` and `counts[event["event_type"]] += 1`.

#### `read_to_end`: Stop at the end

**Type:** exercise, verifier `kafka`, lesson `poll_loop`. **Goal:** Stop a consumer when it has read everything.

**Given:** 373 events in 3 partitions, and a loop that raises on every error.

Scaffold, `exercises/stage4/read_to_end.py`:

```python
"""Exercise: Stop at the end

Goal: count every message in read-to-end, without knowing how many there are, and then stop.

A stream has no end, so a consumer normally runs forever. A script that should stop can ask to be told
when it has caught up: "enable.partition.eof": True. Then poll() also returns a special message when a
partition has nothing more to read. It has error() set, and its code is KafkaError._PARTITION_EOF.

read-to-end has 3 partitions. You get one end message per partition. Stop when you have all three.

Try it:  python -m lab run read_to_end
"""

from confluent_kafka import Consumer, KafkaError, KafkaException

from lab import BOOTSTRAP, report

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "read-to-end",
    "auto.offset.reset": "earliest",
    "enable.partition.eof": True,
    "session.timeout.ms": 6000,
})
consumer.subscribe(["read-to-end"])

total = 0
ended = set()  # partition numbers that have reached their end
while len(ended) < 3:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        # TODO 1: when the code is _PARTITION_EOF, add msg.partition() to ended and continue
        raise KafkaException(msg.error())
    # TODO 2: count the message

consumer.close()
report(total=total)
```

Solution, as a change to the scaffold:

```diff
@@
         # TODO 1: when the code is _PARTITION_EOF, add msg.partition() to ended and continue
+        if msg.error().code() == KafkaError._PARTITION_EOF:
+            ended.add(msg.partition())
+            continue
         raise KafkaException(msg.error())
     # TODO 2: count the message
+    total += 1
 
```

**Checks:** Runs the file after a reset. The reported total is 373.

**The untouched scaffold fails because:** The first end-of-partition event is raised as an error, so the file stops with a KafkaException.

**Hints:**

1. The end message comes back as an "error". Look at its code before you raise.
2. Compare `msg.error().code()` with `KafkaError._PARTITION_EOF`. When they are equal, remember which partition ended and go round again.
3. `if msg.error().code() == KafkaError._PARTITION_EOF:` then `ended.add(msg.partition())` and `continue`. At the end of the loop: `total += 1`.

#### `poison_message`: The message that breaks everything

**Type:** exercise, verifier `kafka`, lesson `poll_loop`. **Goal:** Survive messages that cannot be decoded, and keep them for later.

**Given:** 80 good events and 3 broken ones (plain text, cut-off JSON, random bytes) at offsets 10, 41 and 77.

Scaffold, `exercises/stage4/poison_message.py`:

```python
"""Exercise: The message that breaks everything

Goal: keep reading when a message cannot be decoded, and put the bad ones aside.

Three messages in poison-message are not valid JSON. Run the file as it is: it stops at the first one.
If it ran in production, it would restart, read the same message, and stop again, forever.
That is called a poison message.

Send each bad message to poison-message.dlq (a dead letter queue): the same bytes, untouched, with a
header called error that says what went wrong. Then carry on.

json.loads raises ValueError for broken JSON and for bytes that are not text (both are kinds of ValueError).

Try it:  python -m lab run poison_message
"""

import json

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from lab import BOOTSTRAP, report

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "poison-message",
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
producer = Producer({"bootstrap.servers": BOOTSTRAP})
consumer.subscribe(["poison-message"])

good = 0
while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            break
        raise KafkaException(msg.error())
    # TODO: catch ValueError here, send the message to poison-message.dlq, and continue
    event = json.loads(msg.value())
    good += 1

producer.flush()
consumer.close()
report(good=good)
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: catch ValueError here, send the message to poison-message.dlq, and continue
-    event = json.loads(msg.value())
+    try:
+        event = json.loads(msg.value())
+    except ValueError as e:
+        producer.produce("poison-message.dlq", value=msg.value(), headers=[("error", str(e))])
+        continue
     good += 1
```

**Checks:** Runs the file after a reset. (1) good is 80. (2) poison-message.dlq holds the three bad values, byte for byte and in order, each with a header `error` that is not empty.

**The untouched scaffold fails because:** json.loads raises at offset 10 and the file stops.

**Hints:**

1. Put a `try` around the line that fails, and decide what happens in the `except`.
2. Catch `ValueError`. In the except block, produce `msg.value()` (the original bytes, not a decoded text) to the dlq topic, with a header, and `continue` so that `good` does not grow.
3. `except ValueError as e:` then `producer.produce("poison-message.dlq", value=msg.value(), headers=[("error", str(e))])` and `continue`.

#### `offsets_and_time`: Read from any place or time

**Type:** lesson. **Goal:** Start reading at an exact offset or at a moment in time.

**Sections:**

- subscribe() or assign(): with subscribe the group gives you partitions, with assign you name them yourself. Use one of them, not both.
- TopicPartition(topic, partition, offset) is an address. Special offsets: OFFSET_BEGINNING, OFFSET_END.
- By time: offsets_for_times() returns the first offset at or after a timestamp, per partition. When there is none, the offset is -1 (OFFSET_END).
- The message timestamp: milliseconds since 1970, set by the producer unless the topic uses LogAppendTime. It is not the event_time in your JSON.
- rpk does the same: `-o 40`, `-o @1772445600000` (milliseconds), `-p 1`.
- When to use it: debugging one message, replaying since an incident, comparing two versions of a job.

**Diagram:** Three partitions with boxes, a vertical dashed line "10:00" through all three, at a different offset in each.

**Worked example:** Find the first message after 11:00 UTC in start-from-time (the exercise asks for 10:00). The offsets that come back are 118, 117 and 117. For a time after the last message, all three are -1.

**Note:** Old timestamps and retention: a topic with a time limit deletes messages by their timestamp. The lab creates its topics with retention.ms=-1, because the data is from March 2026.

#### `seek_replay`: Read from an exact place

**Type:** exercise, verifier `kafka`, lesson `offsets_and_time`. **Goal:** Read a few messages from a known partition and offset.

**Given:** 373 events, event i in partition i % 3.

Scaffold, `exercises/stage4/seek_replay.py`:

```python
"""Exercise: Read from an exact place

Goal: read 5 messages from partition 1 of seek-replay, starting at offset 40.

subscribe() lets the group decide which partitions you get. assign() is for when you decide:

    consumer.assign([TopicPartition(topic, partition, offset)])

A support engineer does this to look at the exact message an error log points to.

Try it:  python -m lab run seek_replay
Compare: ./rpk topic consume seek-replay -p 1 -o 40 -n 5
"""

import json

from confluent_kafka import Consumer, KafkaException, TopicPartition

from lab import BOOTSTRAP, report

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "seek-replay", "enable.auto.commit": False})

# TODO 1: assign partition 1, starting at offset 40
consumer.assign([TopicPartition("seek-replay", 0, 0)])

event_ids = []
# TODO 2: stop after 5 messages, not 1
while len(event_ids) < 1:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        raise KafkaException(msg.error())
    event_ids.append(json.loads(msg.value())["event_id"])

consumer.close()
report(event_ids=event_ids)
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO 1: assign partition 1, starting at offset 40
-consumer.assign([TopicPartition("seek-replay", 0, 0)])
+consumer.assign([TopicPartition("seek-replay", 1, 40)])
 
@@
 # TODO 2: stop after 5 messages, not 1
-while len(event_ids) < 1:
+while len(event_ids) < 5:
     msg = consumer.poll(1.0)
```

**Checks:** Runs the file after a reset. The reported event_ids are those at partition 1, offsets 40 to 44: evt-0128, evt-0129, evt-0131, evt-0118, evt-0135.

**The untouched scaffold fails because:** It reads one message from partition 0, offset 0.

**Hints:**

1. Two numbers in the assign line are wrong, and one in the while line.
2. The arguments are `TopicPartition(topic, partition, offset)`.
3. `consumer.assign([TopicPartition("seek-replay", 1, 40)])` and `while len(event_ids) < 5:`

#### `start_from_time`: Everything since ten o'clock

**Type:** exercise, verifier `kafka`, lesson `offsets_and_time`. **Goal:** Turn a time into offsets and start there.

**Given:** 373 events in 3 partitions. The lab set each Kafka timestamp to the event's received_at.

Scaffold, `exercises/stage4/start_from_time.py`:

```python
"""Exercise: Everything since ten o'clock

Goal: count the messages in start-from-time with a timestamp of 10:00 UTC or later, without reading
the older ones.

Every Kafka message has a timestamp in milliseconds. The broker can find an offset by time:

    consumer.offsets_for_times([TopicPartition(topic, partition, timestamp_ms), ...])

Look closely: the third argument is a timestamp here, not an offset. The answer is a list of
TopicPartition objects with the offset of the first message at or after that time. Pass it to assign().

Try it:  python -m lab run start_from_time
"""

from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from lab import BOOTSTRAP, report

TOPIC = "start-from-time"
ten = datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc)
ten_ms = int(ten.timestamp() * 1000)

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "start-from-time",
                     "enable.auto.commit": False, "enable.partition.eof": True})

# TODO: look up the offsets for ten_ms on partitions 0, 1 and 2, and assign those
start = [TopicPartition(TOPIC, p, 0) for p in range(3)]
consumer.assign(start)

total, oldest, ended = 0, None, 0
while ended < 3:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() != KafkaError._PARTITION_EOF:
            raise KafkaException(msg.error())
        ended += 1
        continue
    total += 1
    _, timestamp_ms = msg.timestamp()
    oldest = min(oldest or timestamp_ms, timestamp_ms)

consumer.close()
report(total=total, oldest=datetime.fromtimestamp(oldest / 1000, timezone.utc).isoformat())
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO: look up the offsets for ten_ms on partitions 0, 1 and 2, and assign those
-start = [TopicPartition(TOPIC, p, 0) for p in range(3)]
+start = consumer.offsets_for_times([TopicPartition(TOPIC, p, ten_ms) for p in range(3)])
 consumer.assign(start)
```

**Checks:** Runs the file after a reset. The reported total is 211, the number of events received at or after 10:00 UTC. The message shows the oldest one that was read.

**The untouched scaffold fails because:** It starts at offset 0 everywhere and reads all 373.

**Hints:**

1. `start` is a list of three TopicPartition objects with offset 0. You want the same list with better offsets, and the consumer can look them up.
2. Give `consumer.offsets_for_times` a list with `ten_ms` in the place of the offset. What it returns can go straight into `assign`.
3. `start = consumer.offsets_for_times([TopicPartition(TOPIC, p, ten_ms) for p in range(3)])`

**Quiz topics, stage 4** (`quiz/stage4.yaml`, on `start_from_time`):

- what None from poll() means
- the order of the checks: None, error, message
- what auto.offset.reset does, and when it is used
- what the end-of-partition event tells you, and how many you get
- what a poison message does to a consumer without a try
- what to store in a dead letter queue
- subscribe() or assign()
- what offsets_for_times returns


### Stage 5: Consumer groups and offsets

#### `consumer_groups`: Consumer groups

**Type:** lesson. **Goal:** Explain how a group shares partitions and what happens when a member joins or leaves.

**Sections:**

- Same group.id: the members share the partitions. Each partition has exactly one member at a time.
- Different group.id: every group gets every message. The alerts job and the revenue job each have their own group.
- More members than partitions: the extra ones get nothing. The partition count is the limit of how far you can scale.
- Rebalance: when a member joins, leaves or goes silent, the partitions are dealt again. Reading pauses for a moment.
- How the broker notices: heartbeats in the background (session.timeout.ms) and the time between your poll() calls (max.poll.interval.ms, 5 minutes). Slow work between polls gets you thrown out.
- See it: `./rpk group list` and `./rpk group describe GROUP`.

**Diagram:** A topic with 4 partitions. Group "revenue" with two members, two partitions each. Group "alerts" with one member that has all four. A fifth member in a third group, sitting idle.

**Worked example:** Three consumers in one group on a topic with 2 partitions. Measured assignment: [1], [0], []. The third one waits.

#### `two_consumers`: Share the work

**Type:** exercise, verifier `kafka`, lesson `consumer_groups`. **Goal:** Put two consumers in one group and see the partitions split.

Scaffold, `exercises/stage5/two_consumers.py`:

```python
"""Exercise: Share the work

Goal: two consumers that split the 4 partitions of two-consumers between them.

Consumers with the same group.id form a group. The group gives each partition to one member.
Right now the two consumers below are in different groups, so each one gets all 4 partitions
and every message is handled twice.

(Normally each consumer is its own process, often on its own machine. Two in one file is enough to see it.)

Try it:  python -m lab run two_consumers
"""

import time

from confluent_kafka import Consumer

from lab import BOOTSTRAP, report


def new_consumer(group_id):
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group_id, "session.timeout.ms": 6000})
    consumer.subscribe(["two-consumers"])
    return consumer


# TODO: put both consumers in the group called two-consumers
a = new_consumer("two-consumers.a")
b = new_consumer("two-consumers.b")

# Joining a group happens inside poll(), so keep polling both for a while.
stop = time.time() + 10
while time.time() < stop:
    a.poll(0.1)
    b.poll(0.1)

parts_a = sorted(tp.partition for tp in a.assignment())
parts_b = sorted(tp.partition for tp in b.assignment())
print("a has", parts_a)
print("b has", parts_b)
a.close()
b.close()
report(a=parts_a, b=parts_b)
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO: put both consumers in the group called two-consumers
-a = new_consumer("two-consumers.a")
-b = new_consumer("two-consumers.b")
+a = new_consumer("two-consumers")
+b = new_consumer("two-consumers")
 
```

**Checks:** Runs the file after a reset. (1) No partition belongs to both consumers, and together they have 0, 1, 2 and 3. (2) Each has two.

**The untouched scaffold fails because:** The group ids differ, so both consumers have all four partitions.

**Hints:**

1. What makes two consumers members of the same group? Look at what `new_consumer` takes.
2. Both calls need the same group.id.
3. `a = new_consumer("two-consumers")` and `b = new_consumer("two-consumers")`

#### `committed_offsets`: Committed offsets and lag

**Type:** lesson. **Goal:** Read and change a group's saved position, and say what lag means.

**Sections:**

- The committed offset is the group's bookmark per partition, stored on the broker in a topic called __consumer_offsets. It is the offset of the NEXT message to read, so the last handled offset + 1.
- When a consumer starts: committed offset if there is one, otherwise auto.offset.reset. This is why auto.offset.reset seems to be ignored the second time.
- Automatic commit is on by default: every 5 seconds, and on close(). It saves what poll() handed out, not what you finished. That can lose messages after a crash.
- Manual commit: enable.auto.commit=False, then commit(asynchronous=False) after the work.
- Lag = high watermark - committed offset. A lag that keeps growing means the consumer is too slow or stuck. A lag that jumps and shrinks again is normal.
- Rewind: `./rpk group seek GROUP --to start`, `--to end` or `--to <unix time>`. The group must have no running members; a refused seek still exits 0 and shows the error only in the ERROR column. Rewinding means handling messages twice, so the sink must cope (Stage 7).

**Diagram:** One partition as a row of boxes 0 to 12. A bookmark at 8, labelled "committed: next to read". The high watermark after box 12. The boxes between them shaded, labelled "lag 5".

**Worked example:** `./rpk group describe measure-lag` after `python -m lab reset measure_lag`. Read the columns CURRENT-OFFSET, LOG-END-OFFSET and LAG. Total lag 206. CURRENT-OFFSET is `-` for a partition the group never committed.

#### `manual_commit`: Save your place

**Type:** exercise, verifier `kafka`, lesson `committed_offsets`. **Goal:** Commit after the work, so that the next run continues.

**Given:** 373 events in one partition. The file reads 50 per run and never commits.

Scaffold, `exercises/stage5/manual_commit.py`:

```python
"""Exercise: Save your place

Goal: handle 50 messages per run, and let the next run carry on where this one stopped.

A committed offset is the group's bookmark, stored on the broker. By default the client commits in the
background every 5 seconds, whether or not your work is done. This file turns that off, so nothing is
saved until you call:

    consumer.commit(asynchronous=False)

It saves the position after the last message you got from poll() or consume(), for every partition.

Try it twice:  python -m lab run manual_commit
               python -m lab again manual_commit      (again = run without a reset)
Look:          ./rpk group describe manual-commit
"""

import json

from confluent_kafka import Consumer

from lab import BOOTSTRAP, report

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "manual-commit",
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "session.timeout.ms": 6000})
consumer.subscribe(["manual-commit"])

messages = consumer.consume(num_messages=50, timeout=20)  # returns early once it has 50
event_ids = [json.loads(m.value())["event_id"] for m in messages]
print("handled", event_ids[0], "to", event_ids[-1])

# TODO: commit, and wait for the answer

consumer.close()
report(event_ids=event_ids)
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO: commit, and wait for the answer
+consumer.commit(asynchronous=False)
 
```

**Checks:** Runs the file after a reset, then once more without one. (1) The first run handled the first 50 events. (2) The second run handled events 51 to 100. (3) The group's committed offset is 100.

**The untouched scaffold fails because:** Nothing is committed, so the second run handles the first 50 again.

**Hints:**

1. Run it twice (`run`, then `again`) and compare the "handled" lines. What does the second run not know?
2. The docstring shows the call. It belongs after the work is done and before the consumer closes.
3. `consumer.commit(asynchronous=False)`

#### `measure_lag`: How far behind are we?

**Type:** exercise, verifier `kafka`, lesson `committed_offsets`. **Goal:** Compute consumer lag per partition from committed offsets and watermarks.

**Given:** 373 events in 4 partitions (94, 93, 93, 93). The group has committed 94, 60 and 13 on partitions 0, 1 and 2, and nothing on partition 3.

Scaffold, `exercises/stage5/measure_lag.py`:

```python
"""Exercise: How far behind are we?

Goal: work out the lag of the group measure-lag, per partition.

Lag is the number of messages that are in the partition but not yet handled by the group:

    lag = high watermark - committed offset

- consumer.committed([TopicPartition(topic, p), ...]) gives the committed offsets of this group.id.
- consumer.get_watermark_offsets(TopicPartition(topic, p)) gives (low, high).
- A partition the group never committed comes back with a negative offset. Nothing there is handled yet,
  so count from low instead.

Try it:  python -m lab run measure_lag
Compare: ./rpk group describe measure-lag
"""

from confluent_kafka import Consumer, TopicPartition

from lab import BOOTSTRAP, report

TOPIC = "measure-lag"
consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "measure-lag", "enable.auto.commit": False})

partitions = [TopicPartition(TOPIC, p) for p in range(4)]
lag = {}
for tp in consumer.committed(partitions, timeout=10):
    low, high = consumer.get_watermark_offsets(tp, timeout=10)
    # TODO: lag for this partition. tp.offset is the committed offset
    lag[tp.partition] = high

consumer.close()
print("total lag:", sum(lag.values()))
report(lag=lag)
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: lag for this partition. tp.offset is the committed offset
-    lag[tp.partition] = high
+    done = tp.offset if tp.offset >= 0 else low
+    lag[tp.partition] = high - done
 
```

**Checks:** Runs the file after a reset. The reported lag equals high watermark minus committed offset for each partition: 0, 33, 80 and 93. The expected numbers come from the broker.

**The untouched scaffold fails because:** The scaffold reports the high watermark as the lag.

**Hints:**

1. The formula is in the docstring. Compare your numbers with the LAG column of `./rpk group describe measure-lag`.
2. `tp.offset` is the committed offset. For partition 3 it is negative, because nothing was ever committed there. Use `low` in that case.
3. `done = tp.offset if tp.offset >= 0 else low`, then `lag[tp.partition] = high - done`

#### `rewind_group`: Rewind a group

**Type:** exercise, verifier `kafka`, lesson `committed_offsets`. **Goal:** Move a group back so that it reads its topic again.

**Given:** The group rewind-group has committed the end of all 3 partitions (125, 124, 124). No member is running.

Scaffold, `exercises/stage5/rewind_group.sh`:

```bash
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
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO: move the group's offsets to the start
+./rpk group seek rewind-group --to start
```

**Checks:** Runs the file after a reset. The committed offset is 0 on partitions 0, 1 and 2.

**The untouched scaffold fails because:** The offsets are still 125, 124 and 124.

**Hints:**

1. The command is a subcommand of `./rpk group`. You move a position, you do not delete the group.
2. `./rpk group seek GROUP --to ...` accepts `start`, `end` or a unix time.
3. `./rpk group seek rewind-group --to start`

**Quiz topics, stage 5** (`quiz/stage5.yaml`, on `rewind_group`):

- what two consumers with the same group.id do
- what two different groups do
- what the third consumer gets on a topic with 2 partitions
- that the committed offset is the next one to read
- what automatic commit saves, and the risk
- how to compute lag
- what a growing lag means
- what rewinding a group does, and what it needs first


### Stage 6: Sink to DuckDB

#### `duckdb_sink`: From topic to table

**Type:** lesson. **Goal:** Load a topic into a table in batches, with the address of every message, and build a model on top.

**Sections:**

- A sink is where a stream becomes a table. Two layers: raw_events holds what arrived, unchanged, one row per message. Views or models on top hold what people use.
- Row by row is slow: each INSERT is its own transaction. Collect a batch, write it in one transaction. Batch size and waiting time decide the delay.
- Keep the address: kafka_partition and kafka_offset in every raw row. You can find the original, and you can prove that no message is missing.
- The order of saving: write the rows, COMMIT in DuckDB, then commit the offsets. Stage 7 shows why.
- DuckDB is one file and one writer. A second program that opens the file while your sink has it open gets an error, so close it. In a warehouse the loader does this part, and the idea is the same.
- Times: store UTC. The course uses TIMESTAMP columns and drops the time zone after parsing, because every event_time ends in Z.
- On top: newest row per booking with QUALIFY row_number(), and DISTINCT on event_id before a sum, because the raw table has repeats.
- lab.batches(consumer, size) is the poll loop from Stage 4. It gives lists and stops at the end of the topic. It needs enable.partition.eof.

**Diagram:** A topic with 3 partitions, an arrow through a box "batch of 100", into a table raw_events with the columns event_id, amount, kafka_partition, kafka_offset. Above the table two small views, booking_status and city_revenue.

**Worked example:** Two messages from micro-batch and the two raw rows they become. Then the query that finds gaps: `count(*)` against `max(kafka_offset) - min(kafka_offset) + 1` per partition. Say that it only works while the raw table has no repeats, and not for transactional or compacted topics, because those have gaps of their own. It also cannot see rows missing before the first or after the last stored offset.

#### `first_sink`: One row per message

**Type:** exercise, verifier `kafka`, lesson `duckdb_sink`. **Goal:** Write each message as a row.

**Given:** All 392 deliveries, repeats included, in one partition. The table exists.

Scaffold, `exercises/stage6/first_sink.py`:

```python
"""Exercise: One row per message

Goal: write every message of first-sink into the DuckDB table raw_events.

lab.batches(consumer, 50) runs the poll loop from Stage 4 for you: it gives you lists of up to 50
messages and stops at the end of the topic.

- con.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)", [...]) inserts one row.
- event_time is a text such as 2026-03-02T09:01:08Z. The column is a TIMESTAMP in UTC, so use utc(...) below.

Try it:  python -m lab run first_sink
Look:    python -c "import duckdb; print(duckdb.connect('data/first_sink.duckdb').sql('FROM raw_events LIMIT 5'))"
"""

import json
from datetime import datetime

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


con = duckdb.connect(sink_path("first_sink"))
con.execute("""CREATE TABLE IF NOT EXISTS raw_events (
    event_id VARCHAR, event_type VARCHAR, booking_id INTEGER, city VARCHAR, amount BIGINT, event_time TIMESTAMP)""")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "first-sink",
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["first-sink"])

for batch in batches(consumer, 50):
    for msg in batch:
        event = json.loads(msg.value())
        # TODO: insert the six columns of this event

consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
         # TODO: insert the six columns of this event
+        con.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)",
+                    [event["event_id"], event["event_type"], event["booking_id"], event["city"],
+                     event["amount"], utc(event["event_time"])])
 
```

**Checks:** Runs the file after a reset. (1) raw_events has 392 rows. (2) The set of rows equals the events, column by column, with event_time as a UTC timestamp.

**The untouched scaffold fails because:** Nothing is inserted.

**Hints:**

1. You need one INSERT per message, inside the inner loop.
2. The table has six columns in the order of CREATE TABLE. Give execute() the SQL with six `?` and a list with six values. The last one is `utc(event["event_time"])`.
3. `con.execute("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?, ?)", [event["event_id"], event["event_type"], event["booking_id"], event["city"], event["amount"], utc(event["event_time"])])`

#### `micro_batch`: Load in batches, and keep the address

**Type:** exercise, verifier `kafka`, lesson `duckdb_sink`. **Goal:** Load batches in one transaction, with partition and offset, and commit offsets after the write.

**Given:** All 392 deliveries, keyed by booking_id, in 3 partitions (142, 130 and 120 messages).

Scaffold, `exercises/stage6/micro_batch.py`:

```python
"""Exercise: Load in batches, and keep the address

Goal: write each batch in one transaction, store where every row came from, and commit after the write.

One INSERT per message is slow, because each one is its own transaction. Collect the rows of a batch and
write them together:

    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)", rows)
    con.execute("COMMIT")

Add two more columns to every row: the partition and the offset of the message. They are the row's
address in the topic. With them you can find the original message, and see at once if a row is missing.

After the DuckDB COMMIT, save the group's place: consumer.commit(asynchronous=False)

Try it:  python -m lab run micro_batch
"""

import json

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path

con = duckdb.connect(sink_path("micro_batch"))
con.execute("""CREATE TABLE IF NOT EXISTS raw_events (
    event_id VARCHAR, booking_id INTEGER, amount BIGINT, kafka_partition INTEGER, kafka_offset BIGINT)""")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "micro-batch", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["micro-batch"])

for batch in batches(consumer, 100):
    rows = []
    for msg in batch:
        event = json.loads(msg.value())
        # TODO 1: append [event_id, booking_id, amount, partition, offset] to rows
    # TODO 2: write rows in one transaction
    # TODO 3: commit the group's offsets
    print(f"loaded {len(rows)} rows")

consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
         # TODO 1: append [event_id, booking_id, amount, partition, offset] to rows
+        rows.append([event["event_id"], event["booking_id"], event["amount"], msg.partition(), msg.offset()])
     # TODO 2: write rows in one transaction
+    con.execute("BEGIN")
+    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)", rows)
+    con.execute("COMMIT")
     # TODO 3: commit the group's offsets
+    consumer.commit(asynchronous=False)
     print(f"loaded {len(rows)} rows")
```

**Checks:** Runs the file after a reset. (1) raw_events has 392 rows, and each one matches the message at its partition and offset. (2) The group's committed offsets equal the ends of the partitions.

**The untouched scaffold fails because:** The table is empty and nothing is committed.

**Hints:**

1. Three gaps: build the rows, write them, save the group's place. Do them in that order.
2. `msg.partition()` and `msg.offset()` give the address. The docstring shows the three statements for the write. The last step is the commit from Stage 5.
3. `rows.append([event["event_id"], event["booking_id"], event["amount"], msg.partition(), msg.offset()])`, then BEGIN, `con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)", rows)`, COMMIT, then `consumer.commit(asynchronous=False)`.

**Note:** The check does not measure that one transaction was used. It checks the result.

#### `latest_status`: From events to a table people can use

**Type:** exercise, verifier `kafka`, lesson `duckdb_sink`. **Goal:** Turn raw events into a current-state view and a revenue view that repeats cannot inflate.

**Given:** A DuckDB file with raw_events filled (392 rows). No consumer is involved, but the lab still needs the broker for its reset.

Scaffold, `exercises/stage6/latest_status.sql`:

```sql
-- Exercise: From events to a table people can use
--
-- Goal: build two views on top of raw_events, the way an analytics engineer would in dbt.
--
-- raw_events is already filled with all 392 rows, duplicates included. Its columns:
--   event_id, event_type, booking_id, city, amount, event_time, kafka_partition, kafka_offset
--
-- 1. booking_status: one row per booking, with the newest event by event_time.
--    Columns: booking_id, city, amount, status (the event_type), updated_at (the event_time)
-- 2. city_revenue: the paid revenue per city: the sum of amount over the booking_paid events.
--    Count each event once, although some were stored twice.
--    Columns: city, revenue
--    (No booking in this data is both paid and cancelled. In real data, ask if a refund must be taken off.)
--
-- Try it:  python -m lab run latest_status
-- Look:    python -c "import duckdb; print(duckdb.connect('data/latest_status.duckdb').sql('FROM city_revenue'))"

-- TODO 1: keep only the newest row of each booking (hint: QUALIFY row_number() OVER ...)
CREATE OR REPLACE VIEW booking_status AS
SELECT booking_id, city, amount, event_type AS status, event_time AS updated_at
FROM raw_events
;

-- TODO 2: count each booking_paid event once
CREATE OR REPLACE VIEW city_revenue AS
SELECT city, sum(amount) AS revenue
FROM raw_events
GROUP BY city;
```

Solution, as a change to the scaffold:

```diff
@@
 FROM raw_events
+QUALIFY row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC) = 1
 ;
@@
 SELECT city, sum(amount) AS revenue
-FROM raw_events
+FROM (SELECT DISTINCT event_id, event_type, city, amount FROM raw_events)
+WHERE event_type = 'booking_paid'
 GROUP BY city;
```

**Checks:** Runs the SQL file after a reset. (1) booking_status has 200 rows for 200 bookings. (2) Each row is the newest event of the booking: status, updated_at, city and amount. (3) city_revenue equals the paid amount per city, each event once.

**The untouched scaffold fails because:** booking_status has 392 rows, and city_revenue adds up every event type, repeats included.

**Hints:**

1. Both views run already, and both count too much. For the first, you want one row per booking. For the second, look at what `raw_events` holds twice.
2. `QUALIFY row_number() OVER (PARTITION BY ... ORDER BY ...) = 1` keeps one row per group. For the revenue, select DISTINCT events in a subquery first, then keep only the paid ones.
3. View 1: add `QUALIFY row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC) = 1`. View 2: read `FROM (SELECT DISTINCT event_id, event_type, city, amount FROM raw_events)` and add `WHERE event_type = 'booking_paid'`.

**Quiz topics, stage 6** (`quiz/stage6.yaml`, on `latest_status`):

- why one transaction per batch beats one per row
- what kafka_partition and kafka_offset in a row are for
- what the raw table holds, and what the view on top is for
- which commit comes first, DuckDB or the offsets
- what QUALIFY row_number() ... = 1 keeps
- how a repeated event changes a sum
- what happens when two programs open one DuckDB file for writing


### Stage 7: Delivery guarantees

#### `delivery_guarantees`: At most once, at least once

**Type:** lesson. **Goal:** Tell from the order of two steps whether a crash loses messages or repeats them.

**Sections:**

- Every sink does two things: write the result and save the offset. They go to two different systems, so a crash can fall between them.
- Offset first, then write: at most once. A crash loses the batch.
- Write first, then offset: at least once. A crash repeats the batch.
- Automatic commit can do either, depending on the moment. That is why the course turns it off.
- Repeats can be repaired, losses cannot (unless you notice and rewind). Choose at least once and make repeats harmless.
- The producer side has the same problem: a retry after a lost answer can store a message twice. enable.idempotence=true stops that for the client's own retries. It does not know that your app called produce() twice.
- How the course shows it: lab.crash_point("name") kills the program at that line when the check asks for it.

**Diagram:** Two timelines. Top: "commit offset", lightning, "write rows" crossed out: lost. Bottom: "write rows", lightning, "commit offset" crossed out, then "write rows" again: twice.

**Worked example:** Run the scaffold of commit_order with a crash. Real output after the restart: (292, 277), so 96 of 373 events are gone and nothing reported an error.

#### `commit_order`: Lose nothing

**Type:** exercise, verifier `kafka`, lesson `delivery_guarantees`. **Goal:** Turn an at-most-once sink into an at-least-once sink.

**Given:** All 392 deliveries in one partition. A sink that commits before it writes.

Scaffold, `exercises/stage7/commit_order.py`:

```python
"""Exercise: Lose nothing

Goal: change the order of two steps so that a crash cannot lose events.

This sink commits its offsets first and writes the rows after. That is "at most once": when the program
dies between the two steps, the group's bookmark is already past messages that were never written.

lab.crash_point("between") stands for the power cut. It does nothing in a normal run. See the loss:

    python -m lab run commit_order --crash between:2     (dies in the 2nd batch)
    python -m lab again commit_order                     (restart, no reset: carries on)

The restarted program prints how many different events the table holds. There should be 373.

Move the lines so that a crash repeats work instead of losing it. Keep crash_point between the two steps.
"""

import json

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, crash_point, sink_path

con = duckdb.connect(sink_path("commit_order"))
con.execute("CREATE TABLE IF NOT EXISTS raw_events (event_id VARCHAR, booking_id INTEGER, kafka_offset BIGINT)")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "commit-order", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["commit-order"])

for batch in batches(consumer, 100):
    events = [(json.loads(m.value()), m.offset()) for m in batch]
    rows = [[e["event_id"], e["booking_id"], offset] for e, offset in events]

    # TODO: these steps are in the wrong order
    consumer.commit(asynchronous=False)
    crash_point("between")
    con.execute("BEGIN")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?)", rows)
    con.execute("COMMIT")

print(con.execute("SELECT count(*) AS rows, count(DISTINCT event_id) AS events FROM raw_events").fetchone())
consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: these steps are in the wrong order
-    consumer.commit(asynchronous=False)
-    crash_point("between")
     con.execute("BEGIN")
@@
     con.execute("COMMIT")
+    crash_point("between")
+    consumer.commit(asynchronous=False)
 
```

**Checks:** Runs the file after a reset with a crash at the 2nd pass of crash_point("between"), then again without a reset. (1) raw_events holds all 373 different events (repeats are allowed). (2) At the crash, more messages were written than committed. (3) The committed offset is 392.

**The untouched scaffold fails because:** The second batch is committed but never written, so 96 events are missing.

**Hints:**

1. Which step can be repeated without losing anything? That one goes first.
2. Move the three DuckDB lines above the commit. Leave `crash_point("between")` between the two steps: the check needs it.
3. The order is BEGIN, executemany, COMMIT, then `crash_point("between")`, then `consumer.commit(asynchronous=False)`.

**Note:** After the restart the check waits about 6 seconds, until the broker forgets the crashed member. The same goes for dedupe_sink, window_sink and booking_pipeline.

#### `idempotent_consumers`: Idempotent consumers

**Type:** lesson. **Goal:** Make a sink give the same result when a message is handled twice or in the wrong order.

**Sections:**

- Idempotent: doing it twice gives the same result as doing it once. "Set status to paid" is, "add 100 to revenue" is not.
- Pattern 1, a natural key: event_id as primary key and ON CONFLICT DO NOTHING. It also removes the repeats that the app itself sent, because they have the same event_id.
- Pattern 2, an upsert with a guard: one row per booking, changed only when the incoming event is newer. Arrival order is not event order.
- Pattern 3, offsets in the sink: save rows and offsets in one transaction of the same database. No key is needed. The consumer uses assign(), and the consumer group is no longer the bookmark.
- Which one when: pattern 1 for event tables, 2 for current-state tables, 3 when messages have no id. Patterns 1 and 2 also survive a rewind, and pattern 3 does not repeat after a crash but keeps the repeats that are in the topic.
- In a warehouse the same ideas are called MERGE and incremental models with a unique key.

**Diagram:** The same message arrives twice at three doors. Door 1 checks a list of ids. Door 2 compares two clocks. Door 3 has the bookmark locked in the same box as the rows.

**Worked example:** A table with 3 rows, and the same batch of 3 inserted again: 6 rows with INSERT, 3 rows with ON CONFLICT DO NOTHING.

#### `dedupe_sink`: Write twice, store once

**Type:** exercise, verifier `kafka`, lesson `idempotent_consumers`. **Goal:** Use a primary key to make repeated writes harmless.

**Given:** All 392 deliveries in 3 partitions, 19 of them repeats, and a sink in the right order (write, then commit).

Scaffold, `exercises/stage7/dedupe_sink.py`:

```python
"""Exercise: Write twice, store once

Goal: make this sink idempotent: handling a message again must not add a second row.

The order is right now (write, then commit), so nothing gets lost. But a crash between the two steps means
that a batch is written again after the restart. And the app itself sent 19 events twice.
Both kinds of duplicate have the same event_id.

1. Make event_id the PRIMARY KEY of the table.
2. Tell the INSERT what to do when the key is already there: ON CONFLICT DO NOTHING

Try it:  python -m lab run dedupe_sink --crash after_write:2
         python -m lab again dedupe_sink
"""

import json

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, crash_point, sink_path

con = duckdb.connect(sink_path("dedupe_sink"))
# TODO 1: event_id is the primary key
con.execute("CREATE TABLE IF NOT EXISTS events (event_id VARCHAR, booking_id INTEGER, amount BIGINT)")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "dedupe-sink", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["dedupe-sink"])

for batch in batches(consumer, 100):
    events = [json.loads(m.value()) for m in batch]
    rows = [[e["event_id"], e["booking_id"], e["amount"]] for e in events]
    con.execute("BEGIN")
    # TODO 2: skip rows whose event_id is already there
    con.executemany("INSERT INTO events VALUES (?, ?, ?)", rows)
    con.execute("COMMIT")
    crash_point("after_write")
    consumer.commit(asynchronous=False)

print(con.execute("SELECT count(*) AS rows, count(DISTINCT event_id) AS events FROM events").fetchone())
consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO 1: event_id is the primary key
-con.execute("CREATE TABLE IF NOT EXISTS events (event_id VARCHAR, booking_id INTEGER, amount BIGINT)")
+con.execute("CREATE TABLE IF NOT EXISTS events (event_id VARCHAR PRIMARY KEY, booking_id INTEGER, amount BIGINT)")
 
@@
     # TODO 2: skip rows whose event_id is already there
-    con.executemany("INSERT INTO events VALUES (?, ?, ?)", rows)
+    con.executemany("INSERT INTO events VALUES (?, ?, ?) ON CONFLICT DO NOTHING", rows)
     con.execute("COMMIT")
```

**Checks:** Runs the file after a reset with a crash at the 2nd pass of crash_point("after_write"), then again without a reset. (1) No event_id appears twice. (2) The rows equal the 373 different events.

**The untouched scaffold fails because:** The table has 492 rows for 373 events: 19 repeats from the app and 100 from the crash.

**Hints:**

1. Two lines change: the CREATE TABLE and the INSERT. Both only need a few more words.
2. `event_id VARCHAR PRIMARY KEY` makes a second row with the same id an error. `ON CONFLICT DO NOTHING` at the end of the INSERT turns the error into a skip.
3. `CREATE TABLE IF NOT EXISTS events (event_id VARCHAR PRIMARY KEY, booking_id INTEGER, amount BIGINT)` and `INSERT INTO events VALUES (?, ?, ?) ON CONFLICT DO NOTHING`

#### `safe_upsert`: Old news must not win

**Type:** exercise, verifier `kafka`, lesson `idempotent_consumers`. **Goal:** Keep the newest status although events arrive out of order.

**Given:** All 392 deliveries in one partition, in arrival order. For bookings 1020, 1021, 1024, 1159, 1172 and 1184 an older event arrives last.

Scaffold, `exercises/stage7/safe_upsert.py`:

```python
"""Exercise: Old news must not win

Goal: keep one row per booking with its newest status, even when events arrive out of order.

INSERT OR REPLACE lets the last event to ARRIVE win. For six bookings an older event arrives after a newer
one, because a phone was offline. Those six end up with the wrong status.

Use an upsert with a condition, so that a row only changes when the incoming event is newer:

    INSERT INTO t VALUES (?, ?, ?)
    ON CONFLICT (key_column) DO UPDATE SET col = excluded.col, ...
    WHERE excluded.time_column > t.time_column

"excluded" is the row that wanted to come in.

Try it:  python -m lab run safe_upsert
"""

import json
from datetime import datetime

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, sink_path


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


con = duckdb.connect(sink_path("safe_upsert"))
con.execute("""CREATE TABLE IF NOT EXISTS booking_status (
    booking_id INTEGER PRIMARY KEY, status VARCHAR, updated_at TIMESTAMP)""")

# TODO: replace this with an upsert that ignores older events
UPSERT = "INSERT OR REPLACE INTO booking_status VALUES (?, ?, ?)"

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "safe-upsert", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["safe-upsert"])

for batch in batches(consumer, 100):
    con.execute("BEGIN")
    for msg in batch:
        event = json.loads(msg.value())
        con.execute(UPSERT, [event["booking_id"], event["event_type"], utc(event["event_time"])])
    con.execute("COMMIT")
    consumer.commit(asynchronous=False)

consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO: replace this with an upsert that ignores older events
-UPSERT = "INSERT OR REPLACE INTO booking_status VALUES (?, ?, ?)"
+UPSERT = """INSERT INTO booking_status VALUES (?, ?, ?)
+    ON CONFLICT (booking_id) DO UPDATE SET status = excluded.status, updated_at = excluded.updated_at
+    WHERE excluded.updated_at > booking_status.updated_at"""
 
```

**Checks:** Runs the file after a reset. (1) booking_status has 200 rows. (2) Each status is the event_type with the newest event_time. (3) Each updated_at is that event_time.

**The untouched scaffold fails because:** INSERT OR REPLACE keeps the last arrival, so those 6 bookings are wrong.

**Hints:**

1. The primary key is there already. What is missing is a condition on the update: which of the two rows is newer?
2. Write an INSERT with `ON CONFLICT (booking_id) DO UPDATE SET ...`. Set both `status` and `updated_at` from `excluded`, and add a WHERE that compares the two times.
3. `INSERT INTO booking_status VALUES (?, ?, ?) ON CONFLICT (booking_id) DO UPDATE SET status = excluded.status, updated_at = excluded.updated_at WHERE excluded.updated_at > booking_status.updated_at`

#### `offsets_in_sink`: One transaction for rows and offsets

**Type:** exercise, verifier `kafka`, lesson `idempotent_consumers`. **Goal:** Save rows and offsets in one transaction, and start from the saved offsets.

**Given:** All 392 deliveries in 3 partitions. The loop that inserts rows, and an empty table kafka_offsets.

Scaffold, `exercises/stage7/offsets_in_sink.py`:

```python
"""Exercise: One transaction for rows and offsets

Goal: store the rows and the position in the same DuckDB transaction, so they can never disagree.

This works when the table has no natural key. The bookmark lives in the table kafka_offsets, not in the
consumer group. When the program starts, it reads kafka_offsets and assigns itself to those positions.
A crash undoes both the rows and the bookmark, or neither. Keep crash_point between BEGIN and COMMIT.

What is given: the tables, and the loop that inserts the rows.
Right now every start reads from offset 0, and every row is inserted again.

The offset to store is the NEXT one to read: the last message's offset + 1.

Try it:  python -m lab run offsets_in_sink --crash after_rows:3
         python -m lab again offsets_in_sink
"""

import json

import duckdb
from confluent_kafka import Consumer, TopicPartition

from lab import BOOTSTRAP, batches, crash_point, sink_path

TOPIC = "offsets-in-sink"
con = duckdb.connect(sink_path("offsets_in_sink"))
con.execute("CREATE TABLE IF NOT EXISTS deliveries (event_id VARCHAR, kafka_partition INTEGER, kafka_offset BIGINT)")
con.execute("CREATE TABLE IF NOT EXISTS kafka_offsets (kafka_partition INTEGER PRIMARY KEY, next_offset BIGINT)")

# TODO 1: read {partition: next_offset} from kafka_offsets
saved = {}

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "offsets-in-sink", "enable.auto.commit": False,
                     "enable.partition.eof": True})
consumer.assign([TopicPartition(TOPIC, p, saved.get(p, 0)) for p in range(3)])

for batch in batches(consumer, 50):
    rows = [[json.loads(m.value())["event_id"], m.partition(), m.offset()] for m in batch]
    next_offsets = {m.partition(): m.offset() + 1 for m in batch}  # the last message of each partition wins

    # TODO 2: put the rows and the offsets in one transaction (BEGIN ... COMMIT).
    #         INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?) saves one partition's position.
    con.executemany("INSERT INTO deliveries VALUES (?, ?, ?)", rows)
    crash_point("after_rows")

print(con.execute("SELECT count(*) FROM deliveries").fetchone())
consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
 # TODO 1: read {partition: next_offset} from kafka_offsets
-saved = {}
+saved = dict(con.execute("SELECT kafka_partition, next_offset FROM kafka_offsets").fetchall())
 
@@
     #         INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?) saves one partition's position.
+    con.execute("BEGIN")
     con.executemany("INSERT INTO deliveries VALUES (?, ?, ?)", rows)
     crash_point("after_rows")
+    con.executemany("INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?)", list(next_offsets.items()))
+    con.execute("COMMIT")
 
```

**Checks:** Runs the file after a reset with a crash at the 3rd pass of crash_point("after_rows"), then twice more without a reset. (1) Every message is in deliveries exactly once: 392 rows, all (partition, offset) pairs. (2) Right after the crash deliveries has 100 rows: the open batch was undone. (3) kafka_offsets holds the end of each partition.

**The untouched scaffold fails because:** Every start reads from offset 0 and inserts everything again.

**Hints:**

1. Two gaps. At the start, load the saved positions. In the loop, make the insert and the saving of the positions one transaction.
2. `con.execute("SELECT ...").fetchall()` gives a list of pairs, and `dict()` turns pairs into a dict. In the loop, BEGIN goes before the rows. After crash_point, write `next_offsets` to kafka_offsets and then COMMIT.
3. `saved = dict(con.execute("SELECT kafka_partition, next_offset FROM kafka_offsets").fetchall())`. In the loop: `con.execute("BEGIN")`, the rows, crash_point, `con.executemany("INSERT OR REPLACE INTO kafka_offsets VALUES (?, ?)", list(next_offsets.items()))`, `con.execute("COMMIT")`.

#### `exactly_once`: What exactly once means

**Type:** lesson. **Goal:** Say what a Kafka transaction covers, and where it stops.

**Sections:**

- "Exactly once" is about the effect, not about the delivery. A message may travel twice, and its result must count once.
- A transactional producer writes to several partitions and topics as one unit: init, begin, produce, commit or abort.
- An aborted message is still in the log. Readers with isolation.level=read_committed skip it (the default of this client). `./rpk topic consume` shows it unless you add --read-committed.
- transactional.id: a fixed name. When a program with the same name starts, the broker shuts out the old one.
- Where it stops: at the edge of Kafka. A row in DuckDB, an email or a card payment is not part of the transaction. There you need an idempotent sink.
- So the usual recipe is: at-least-once delivery plus an idempotent sink. That is what most analytics pipelines do.

**Diagram:** A box "Kafka transaction" around two topics and a "commit" stamp. Outside the box: a DuckDB cylinder and an envelope, with the text "not covered".

**Worked example:** Two messages, commit, then one message, abort. Read the topic with both isolation levels: 2 messages, then 3.

#### `all_or_nothing`: Both topics or neither

**Type:** exercise, verifier `kafka`, lesson `exactly_once`. **Goal:** Send two related messages in one transaction, and abort when the second one fails.

**Given:** Two empty topics. The payment of booking 1005 raises an error after its booking was sent.

Scaffold, `exercises/stage7/all_or_nothing.py`:

```python
"""Exercise: Both topics or neither

Goal: send a booking and its payment to two topics as one unit.

The payment of booking 1005 fails after its booking was already sent. Now one topic says the booking
exists and the other never hears of a payment. A Kafka transaction groups messages across topics:

    producer.init_transactions()      once, before the loop
    producer.begin_transaction()      before the first message of a unit
    producer.commit_transaction()     all of them become visible
    producer.abort_transaction()      none of them do

The producer needs a "transactional.id" in its config: any fixed name for this program.
Readers only skip aborted messages when they ask for it: "isolation.level": "read_committed". In this
Python client that is the default.

Try it:  python -m lab run all_or_nothing
"""

import json

from confluent_kafka import Producer

from lab import BOOTSTRAP

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    # TODO 1: add a transactional.id
})


def pay(booking_id):
    if booking_id == 1005:
        raise RuntimeError("card refused")
    return json.dumps({"booking_id": booking_id, "paid": True}).encode()


# TODO 2: initialise transactions, once

for booking_id in range(1001, 1011):
    # TODO 3: begin a transaction here, commit it after the second produce, and abort it in the except block
    try:
        producer.produce("all-or-nothing.bookings", value=json.dumps({"booking_id": booking_id}).encode())
        producer.flush()  # the booking is on the broker before the payment is tried
        producer.produce("all-or-nothing.payments", value=pay(booking_id))
    except RuntimeError as e:
        print(f"booking {booking_id}: {e}")

producer.flush()
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO 1: add a transactional.id
+    "transactional.id": "all-or-nothing",
 })
@@
 # TODO 2: initialise transactions, once
+producer.init_transactions()
 
@@
     # TODO 3: begin a transaction here, commit it after the second produce, and abort it in the except block
+    producer.begin_transaction()
     try:
@@
         producer.produce("all-or-nothing.payments", value=pay(booking_id))
+        producer.commit_transaction()
     except RuntimeError as e:
         print(f"booking {booking_id}: {e}")
+        producer.abort_transaction()
 
```

**Checks:** Runs the file after a reset. A read_committed reader sees (1) payments for the nine bookings other than 1005 and (2) the same nine bookings. (3) A read_uncommitted reader sees 10 bookings, so the booking was sent and aborted, not skipped.

**The untouched scaffold fails because:** Without a transaction, a reader sees 10 bookings and 9 payments.

**Hints:**

1. The docstring lists four calls. One goes before the loop, one at the start of each round, and two at the ends of the try and except blocks.
2. The producer first needs a `transactional.id` in its config. Commit is the last line of the `try`. Abort is in the `except`.
3. `"transactional.id": "all-or-nothing"`, then `producer.init_transactions()` before the loop, `producer.begin_transaction()` first in the loop, `producer.commit_transaction()` after the second produce, `producer.abort_transaction()` after the print.

**Quiz topics, stage 7** (`quiz/stage7.yaml`, on `all_or_nothing`):

- offsets first, crash, restart: what is lost
- write first, crash, restart: what happens twice
- which operation is idempotent: set a status, or add an amount
- what ON CONFLICT DO NOTHING needs to work
- why "last arrival wins" gives a wrong status
- why offsets in the sink's own transaction cannot disagree with the rows
- what a read_committed reader does with an aborted message
- where a Kafka transaction stops


### Stage 8: Event time and windows

#### `event_time`: Event time and tumbling windows

**Type:** lesson. **Goal:** Group events into fixed windows by the time they happened.

**Sections:**

- Two clocks: event time (when it happened) and processing time (when your program sees it). In this data most events arrive within 3 seconds, some take up to 4 minutes, and a few come 10 to 23 minutes late, because the phone was offline.
- Processing time gives a different answer each time you run the job again. Event time gives the same answer. The course uses received_at as a recorded processing time, so that everybody gets the same numbers.
- A tumbling window has a fixed size and no overlap. The start belongs to the window, the end does not.
- Finding the window: round the time down. In DuckDB: time_bucket(INTERVAL 30 MINUTE, event_time).
- Work in UTC. Convert to local time in the report.
- Other windows, one line each: hopping (overlapping) and session (ends after a quiet period). Not used here.

**Diagram:** A time line from 9:00 to 10:00 cut into 15-minute windows. One event drawn twice: a dot at 9:14 (happened) and, joined by a dashed arrow, a dot at 9:31 (received), in different windows.

**Worked example:** The table that window_counts prints, 30-minute windows, happened against received: 09:00 73/72, 09:30 91/90, 10:00 96/94, 10:30 95/96, 11:00 18/21.

#### `window_start`: Which window does it belong to?

**Type:** exercise, verifier `local`, lesson `event_time`. **Goal:** Round a time down to the start of its window.

Scaffold, `exercises/stage8/window_start.py`:

```python
"""Exercise: Which window does it belong to?

Goal: write the function that every tumbling window needs.

Tumbling windows have a fixed size and do not overlap. A 15-minute window starts at 9:00, 9:15, 9:30, 9:45.
An event at 9:29:59 belongs to the window that starts at 9:15. An event at exactly 9:30:00 belongs to 9:30:
the start is inside the window, the end is not.

window_start(moment, minutes) returns the start of the window as a datetime.
You can assume that minutes divides an hour evenly (5, 10, 15, 30, 60).

No Kafka in this one. Try it:  python exercises/stage8/window_start.py
"""

from datetime import datetime, timedelta


def window_start(moment: datetime, minutes: int) -> datetime:
    # TODO: take away the minutes since the window began, and the seconds and microseconds
    return moment


if __name__ == "__main__":
    print(window_start(datetime(2026, 3, 2, 9, 29, 59), 15))  # expected: 2026-03-02 09:15:00
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: take away the minutes since the window began, and the seconds and microseconds
-    return moment
+    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)
 
```

**Checks:** Imports the function. 9:29:59 with 15 minutes gives 9:15. 9:30:00 gives 9:30. 10:59:59.999999 with 60 gives 10:00. 10:07:30 with 5 gives 10:05. The time zone is kept.

**The untouched scaffold fails because:** It returns the moment unchanged. The 9:30:00 test already passes, the others fail.

**Hints:**

1. How many minutes past the window's start is 9:29? With 15-minute windows it is 14. Which operator gives you 14 from 29 and 15?
2. `moment.minute % minutes` is the part to take away. Take away the seconds and the microseconds as well. `timedelta` holds all three.
3. `return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)`

#### `window_counts`: Two clocks, two answers

**Type:** exercise, verifier `local`, lesson `event_time`. **Goal:** Count per window, and see that the choice of clock changes the answer.

Scaffold, `exercises/stage8/window_counts.py`:

```python
"""Exercise: Two clocks, two answers

Goal: count events per 30-minute window, by a time field that the caller chooses.

window_counts(events, minutes, time_field) returns {window start: number of events}.
Call it with "event_time" (when it happened) and with "received_at" (when the server got it).
The numbers differ, and only one of them answers "how busy were we between 9:30 and 10:00?".

window_start is given. It is the function from the previous exercise.

No Kafka in this one. Try it:  python exercises/stage8/window_counts.py
"""

from collections import Counter
from datetime import datetime, timedelta

from lab import booking_events


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


def window_counts(events, minutes, time_field):
    counts = Counter()
    for event in events:
        # TODO: read the time from event[time_field] with datetime.fromisoformat, and count its window
        pass
    return dict(counts)


if __name__ == "__main__":
    events = booking_events(duplicates=False)
    happened = window_counts(events, 30, "event_time")
    received = window_counts(events, 30, "received_at")
    print("window   happened  received")
    for start in sorted(set(happened) | set(received)):
        print(f"{start:%H:%M}    {happened.get(start, 0):>8}  {received.get(start, 0):>8}")
```

Solution, as a change to the scaffold:

```diff
@@
         # TODO: read the time from event[time_field] with datetime.fromisoformat, and count its window
-        pass
+        counts[window_start(datetime.fromisoformat(event[time_field]), minutes)] += 1
     return dict(counts)
```

**Checks:** Imports the function and calls it with the clean events. By event_time with 30 minutes: 73, 91, 96, 95, 18. By received_at: 72, 90, 94, 96, 21. By event_time with 60 minutes: 164, 191, 18.

**The untouched scaffold fails because:** It returns an empty dict.

**Hints:**

1. One line in the loop. Read the time as text from the event, turn it into a datetime, find its window, add 1.
2. `event[time_field]` is the text, `datetime.fromisoformat` parses it, `window_start(..., minutes)` finds the window. `counts` is a Counter, so a new key starts at 0.
3. `counts[window_start(datetime.fromisoformat(event[time_field]), minutes)] += 1`

#### `late_data`: Watermarks and late data

**Type:** lesson. **Goal:** Decide when a window is finished and what to do with events that come after that.

**Sections:**

- The dilemma: publish the 9:00 window at 9:15 and miss late events, or wait and be slow.
- Watermark = newest event time seen - allowed lateness. A window closes when its end <= watermark. The watermark never goes back.
- Walk through four events (09:01, 09:16, 09:14, 09:20) with 0 and with 5 minutes of allowed lateness.
- The price of waiting, on the course data with 15-minute windows: 0 minutes: 20 late events, 5 minutes: 10, 30 minutes: 0.
- What to do with late events: drop and count them, put them in a side topic, or correct the window.
- Correcting: recompute the window from the stored events and replace the row. It is idempotent. Adding to a total is not.
- Stream engines such as Flink and Spark do this for you. Their settings have other names. A watermark needs new events to move: when the topic goes quiet, the last window stays open.

**Diagram:** Event time on one axis, order of arrival on the other. Dots for the events, a staircase line for the watermark, and one dot below the staircase circled as "late".

**Worked example:** The table of the four events: event, watermark before, late or counted, watermark after, windows closed.

#### `watermark`: When is a window finished?

**Type:** exercise, verifier `local`, lesson `late_data`. **Goal:** Implement a watermark that closes windows and catches late events.

**Given:** The function's frame and the final close. Events come from a list, so the arrival order is fixed.

Scaffold, `exercises/stage8/watermark.py`:

```python
"""Exercise: When is a window finished?

Goal: close windows with a watermark, and catch the events that come too late.

The watermark is the program's guess: "I have probably seen everything up to this time".

    watermark = newest event_time seen so far - allowed lateness

Handle each event in the order it arrived, with these three steps:
1. If its window has already closed (window end <= watermark), it is late: add its event_id to late.
   Otherwise add 1 to its window in open_windows.
2. Move the watermark. It never goes back.
3. Close every open window whose end is <= watermark: move its count from open_windows to closed.

When the events run out, everything still open is closed. That part is given.

No Kafka in this one. Try it:  python exercises/stage8/watermark.py
"""

from datetime import datetime, timedelta

from lab import booking_events


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


def run_windows(events, minutes, allowed_lateness_minutes):
    """Returns (closed, late): {window start: count} and the event_ids that came too late."""
    size = timedelta(minutes=minutes)
    allowed = timedelta(minutes=allowed_lateness_minutes)
    watermark = None
    open_windows, closed, late = {}, {}, []

    for event in events:
        moment = datetime.fromisoformat(event["event_time"])
        start = window_start(moment, minutes)

        # TODO step 1: late, or counted in open_windows. The watermark is None before the first event.
        open_windows[start] = open_windows.get(start, 0) + 1

        # TODO step 2: move the watermark, never back

        # TODO step 3: close the windows that ended at or before the watermark

    closed.update(open_windows)
    return closed, late


if __name__ == "__main__":
    for allowed_minutes in (0, 5, 30):
        closed, late = run_windows(booking_events(duplicates=False), 15, allowed_minutes)
        print(f"allowed lateness {allowed_minutes:>2} min: {sum(closed.values())} counted, {len(late)} late")
```

Solution, as a change to the scaffold:

```diff
@@
         # TODO step 1: late, or counted in open_windows. The watermark is None before the first event.
-        open_windows[start] = open_windows.get(start, 0) + 1
+        if watermark is not None and start + size <= watermark:
+            late.append(event["event_id"])
+        else:
+            open_windows[start] = open_windows.get(start, 0) + 1
 
         # TODO step 2: move the watermark, never back
+        watermark = max(watermark or moment - allowed, moment - allowed)
 
         # TODO step 3: close the windows that ended at or before the watermark
+        for done in [s for s in open_windows if s + size <= watermark]:
+            closed[done] = open_windows.pop(done)
 
```

**Checks:** Imports the function. Four small lists test: a late event is caught, allowed lateness keeps the window open, the watermark never goes back, a window whose end equals the watermark is closed. Then the course data with 15-minute windows: 20, 10 and 0 late events for 0, 5 and 30 minutes.

**The untouched scaffold fails because:** Every event is counted and none is late. The test for allowed lateness already passes, the other four fail.

**Hints:**

1. Do the three steps in the order of the docstring, for one event at a time. Step 1 uses the watermark from before this event.
2. Step 1: late means `start + size <= watermark`, and only when there is a watermark. Step 2: `max` of the old watermark and `moment - allowed`. Step 3: collect the finished windows in a list first, then pop them, because you cannot change a dict while you loop over it.
3. Step 1: `if watermark is not None and start + size <= watermark: late.append(event["event_id"])`, else count it. Step 2: `watermark = max(watermark or moment - allowed, moment - allowed)`. Step 3: `for done in [s for s in open_windows if s + size <= watermark]: closed[done] = open_windows.pop(done)`

#### `window_sink`: Windows that correct themselves

**Type:** exercise, verifier `kafka`, lesson `late_data`. **Goal:** Keep a window table correct under repeats, late events and a crash.

**Given:** All 392 deliveries in one partition. The events table with a primary key, the set of touched windows, the transaction and the commit.

Scaffold, `exercises/stage8/window_sink.py`:

```python
"""Exercise: Windows that correct themselves

Goal: keep a table of paid revenue per 30-minute window that is right even after late and repeated events.

Adding each event to a running total breaks twice: a repeated event is counted again, and a restart counts
a whole batch again. The safer pattern has two steps, in one transaction per batch:

1. Store the events, each event_id once (given).
2. For every window the batch touched, compute the total again from the stored events, and replace the row.

A late event then simply updates an old window.

DuckDB can find the window for you: time_bucket(INTERVAL 30 MINUTE, event_time)

Try it:  python -m lab run window_sink
"""

import json
from datetime import datetime, timedelta

import duckdb
from confluent_kafka import Consumer

from lab import BOOTSTRAP, batches, crash_point, sink_path


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


con = duckdb.connect(sink_path("window_sink"))
con.execute("""CREATE TABLE IF NOT EXISTS events (
    event_id VARCHAR PRIMARY KEY, event_type VARCHAR, amount BIGINT, event_time TIMESTAMP)""")
con.execute("CREATE TABLE IF NOT EXISTS window_revenue (window_start TIMESTAMP PRIMARY KEY, revenue BIGINT)")

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "window-sink", "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe(["window-sink"])

for batch in batches(consumer, 50):
    events = [json.loads(m.value()) for m in batch]
    rows = [[e["event_id"], e["event_type"], e["amount"], utc(e["event_time"])] for e in events]
    touched = {window_start(row[3], 30) for row in rows if row[1] == "booking_paid"}

    con.execute("BEGIN")
    con.executemany("INSERT INTO events VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING", rows)
    for start in touched:
        # TODO: compute the paid revenue of this window from events, and INSERT OR REPLACE its row
        pass
    con.execute("COMMIT")
    crash_point("after_write")
    consumer.commit(asynchronous=False)

for start, revenue in con.execute("FROM window_revenue ORDER BY 1").fetchall():
    print(f"{start:%H:%M}  {revenue:>12,}")
consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
         # TODO: compute the paid revenue of this window from events, and INSERT OR REPLACE its row
-        pass
+        con.execute("""INSERT OR REPLACE INTO window_revenue
+            SELECT time_bucket(INTERVAL 30 MINUTE, event_time), sum(amount) FROM events
+            WHERE event_type = 'booking_paid' AND time_bucket(INTERVAL 30 MINUTE, event_time) = ?
+            GROUP BY 1""", [start])
     con.execute("COMMIT")
```

**Checks:** Runs the file after a reset with a crash at the 3rd pass of crash_point("after_write"), then again without a reset. window_revenue has the five windows from 09:00 to 11:00, each with the paid revenue of the clean events: 30,000,000, 42,650,000, 59,700,000, 61,950,000 and 33,100,000 VND. The check computes them from the generator.

**The untouched scaffold fails because:** window_revenue is empty.

**Hints:**

1. Do not add anything to an old total. For one window, ask the events table for the whole sum again.
2. The query filters on two things: the event type, and the window that the event falls in. `INSERT OR REPLACE INTO window_revenue SELECT ...` replaces the row with the same window_start.
3. `INSERT OR REPLACE INTO window_revenue SELECT time_bucket(INTERVAL 30 MINUTE, event_time), sum(amount) FROM events WHERE event_type = 'booking_paid' AND time_bucket(INTERVAL 30 MINUTE, event_time) = ? GROUP BY 1`, with `[start]` as the parameter.

**Quiz topics, stage 8** (`quiz/stage8.yaml`, on `window_sink`):

- event time or processing time: which one gives the same answer on a rerun
- which 15-minute window holds 9:30:00
- what a tumbling window is
- how the watermark is computed
- when a window closes
- the price of more allowed lateness
- why recomputing a window is safer than adding to it
- what happens to the last window when no new events come


### Stage 9: Batch or stream

#### `batch_or_stream`: When batch is the better answer

**Type:** lesson. **Goal:** Pick batch or stream for a request, and defend the choice.

**Sections:**

- The question that decides: does a person or a program act on the result within minutes? If not, use batch.
- What a stream costs: a program that runs day and night, someone who wakes up when it stops, repeats, late data, replays. You have now met all of them.
- What batch gives you: the whole data at once, a simple rerun, a query you can read. A job every hour or every 15 minutes is still batch and answers most "real-time" requests.
- Good reasons to stream: fraud checks, alerts, live availability, feeding many systems from one source.
- Both together: collect events in a topic all the time, load them into the warehouse in small batches, and model them there. Many teams do this.
- Ask back: "What will you do differently if you know it five minutes earlier?"
- Check the stream with a batch: recompute yesterday from the raw events and compare. This finds bugs that no alert will.

**Diagram:** A line from "once a month" to "within a second" with six requests on it, and one vertical violet line at "minutes". Left of it: batch. Right of it: stream.

**Worked example:** "The dashboard should be real time." Ask who looks at it and when. Answer: at 9 in the morning. A batch at 6 is enough. Do not use a request from the exercise.

#### `pick_the_tool`: Batch or stream?

**Type:** exercise, verifier `local`, lesson `batch_or_stream`. **Goal:** Apply the question to six requests.

Scaffold, `exercises/stage9/pick_the_tool.py`:

```python
"""Exercise: Batch or stream?

Goal: decide for six real requests. Write "batch" or "stream" for each.

Use the question from the lesson: does a person or a program act on the result within minutes?
If yes, stream. If no, batch, because it is cheaper to build, to run and to repair.

Write your answers below, save the file, and press v in the course window.
"""

ANSWERS = {
    # The founder reads yesterday's revenue on a dashboard at 8:00 every morning.
    "morning_dashboard": None,
    # A host must get a message within a minute when a guest cancels on the day of arrival.
    "cancellation_alert": None,
    # Finance needs a report of all payments, once a month.
    "finance_report": None,
    # A payment with a stolen card must be stopped before the booking is confirmed.
    "stolen_card_check": None,
    # Two years of old bookings must be loaded into a new table, once.
    "history_load": None,
    # Marketing asks for "real-time" numbers. They look at them in a meeting every Monday.
    "monday_meeting": None,
}
```

Solution, as a change to the scaffold:

```diff
@@
     # The founder reads yesterday's revenue on a dashboard at 8:00 every morning.
-    "morning_dashboard": None,
+    "morning_dashboard": "batch",
     # A host must get a message within a minute when a guest cancels on the day of arrival.
-    "cancellation_alert": None,
+    "cancellation_alert": "stream",
     # Finance needs a report of all payments, once a month.
-    "finance_report": None,
+    "finance_report": "batch",
     # A payment with a stolen card must be stopped before the booking is confirmed.
-    "stolen_card_check": None,
+    "stolen_card_check": "stream",
     # Two years of old bookings must be loaded into a new table, once.
-    "history_load": None,
+    "history_load": "batch",
     # Marketing asks for "real-time" numbers. They look at them in a meeting every Monday.
-    "monday_meeting": None,
+    "monday_meeting": "batch",
 }
```

**Checks:** Imports ANSWERS. (1) All six are "batch" or "stream". (2) cancellation_alert and stolen_card_check are "stream", the other four are "batch". The message says how many are wrong, not which.

**The untouched scaffold fails because:** Every answer is None.

**Hints:**

1. For each request, name the person or the program that acts on it, and by when.
2. Two of the six need an answer within a minute. "Real-time" in a request is a wish, not a deadline.
3. `cancellation_alert` and `stolen_card_check` are `"stream"`. The other four are `"batch"`.

#### `reconcile`: Check the stream with a batch

**Type:** exercise, verifier `kafka`, lesson `batch_or_stream`. **Goal:** Compare a streaming result with a batch recomputation in SQL.

**Given:** A DuckDB file with raw_events (392 rows) and stream_revenue. Three faults are planted: the 09:30 window is 1,200,000 too low, the 11:00 window is missing, and there is a window 11:30 with 450,000 that the raw events do not have. The view batch_revenue is given.

Scaffold, `exercises/stage9/reconcile.sql`:

```sql
-- Exercise: Check the stream with a batch
--
-- Goal: find the windows where the streaming table is wrong.
--
-- Many teams run a stream for speed and a nightly batch for truth, and compare the two.
-- The DuckDB file holds two tables:
--   raw_events       every delivery, duplicates included: event_id, event_type, booking_id, city, amount,
--                    event_time, kafka_partition, kafka_offset
--   stream_revenue   window_start, revenue: the paid revenue per 30-minute window from the streaming job
--
-- Create a view called mismatches with the columns window_start, stream_revenue, batch_revenue.
-- It holds one row for each window where the two do not agree. A window that is missing on one side
-- counts as a mismatch, with NULL on that side.
--
-- Two tools:
--   FULL JOIN ... USING (window_start)   keeps windows that exist on one side only
--   a IS DISTINCT FROM b                 is like a <> b, but it also works when one side is NULL
--
-- Try it:  python -m lab run reconcile
-- Look:    python -c "import duckdb; print(duckdb.connect('data/reconcile.duckdb').sql('FROM mismatches'))"

-- The batch answer, computed from the raw events
CREATE OR REPLACE VIEW batch_revenue AS
SELECT time_bucket(INTERVAL 30 MINUTE, event_time) AS window_start, sum(amount) AS revenue
FROM (SELECT DISTINCT event_id, event_type, amount, event_time FROM raw_events)
WHERE event_type = 'booking_paid'
GROUP BY 1;

-- TODO: create the view mismatches
```

Solution, as a change to the scaffold:

```diff
@@
 -- TODO: create the view mismatches
+CREATE OR REPLACE VIEW mismatches AS
+SELECT window_start, s.revenue AS stream_revenue, b.revenue AS batch_revenue
+FROM stream_revenue s
+FULL JOIN batch_revenue b USING (window_start)
+WHERE s.revenue IS DISTINCT FROM b.revenue;
```

**Checks:** Runs the SQL file after a reset. (1) mismatches holds exactly the windows 09:30, 11:00 and 11:30. (2) For 09:30 the batch is 1,200,000 above the stream. For 11:00 stream_revenue is NULL and batch_revenue is filled. For 11:30 batch_revenue is NULL.

**The untouched scaffold fails because:** The view mismatches does not exist.

**Hints:**

1. Join the two results on window_start, then keep the rows that do not agree. Think about which join keeps a window that only one side has.
2. `FULL JOIN ... USING (window_start)` keeps both sides. `<>` with a NULL gives NULL, and WHERE drops it. `IS DISTINCT FROM` does not have that problem.
3. `CREATE OR REPLACE VIEW mismatches AS SELECT window_start, s.revenue AS stream_revenue, b.revenue AS batch_revenue FROM stream_revenue s FULL JOIN batch_revenue b USING (window_start) WHERE s.revenue IS DISTINCT FROM b.revenue;`

#### `pipeline_design`: A pipeline that survives

**Type:** lesson. **Goal:** Put the parts together in an order that survives a crash at any line.

**Sections:**

- The five questions for any streaming sink: What if a message cannot be read? What if it comes twice? What if it comes late? What if the program dies here? How do I notice that it stopped?
- The order in one batch: decode, send bad messages to the DLQ and flush, write events and windows in one transaction, commit the offsets last.
- Walk the crash through each gap. The DLQ may get a message twice. That is fine: it is at least once, and people read it.
- What to watch: lag per partition, messages in the DLQ, the time of the newest event in the table.
- How to fix a bug after the fact: stop the consumer, deploy, rewind the group, let it run. The topic must still have the data. Remove wrong rows first: `ON CONFLICT DO NOTHING` does not change a row that is already there.
- After this course: what was left out (Flink, Kafka Connect, Debezium and change data capture, Schema Registry, Kafka operations) and a sentence on each. Next: the capstone project.

**Diagram:** The whole pipeline on one line: topic with 3 partitions, decode, a branch to the DLQ, a DuckDB box that holds events and window_revenue, and last a bookmark. Small lightning marks at the gaps, each with "repeat, harmless".

**Worked example:** A table of the four places where the program can die, and what the next run does.

#### `booking_pipeline`: The whole pipeline

**Type:** exercise, verifier `kafka`, lesson `pipeline_design`. **Goal:** Build a complete sink from the parts of earlier stages.

**Given:** 395 messages in 3 partitions: the 392 deliveries and 3 that cannot be decoded (key `unknown`). The tables, the clients and the empty loop.

Scaffold, `exercises/stage9/booking_pipeline.py`:

```python
"""Exercise: The whole pipeline

Goal: build a sink that survives everything this course has thrown at you.

The topic booking-pipeline has 3 partitions and 395 messages. Some are repeated, some are late,
and three cannot be decoded. For each batch:

1. Decode the messages. Send the raw bytes of a bad one to booking-pipeline.dlq, with a header called
   error, and flush the producer.
2. In one DuckDB transaction: store each event once in events, and compute window_revenue again for
   every 30-minute window that got a booking_paid event.
3. Commit the group's offsets last.

The verifier runs your file, kills it in the middle at crash_point("before_commit"), and runs it again.
Each part has its own exercise: poison_message (stage 4), dedupe_sink (stage 7) and window_sink (stage 8).
If you skipped one of them, do it first.

Try it:  python -m lab run booking_pipeline --crash before_commit:3
         python -m lab again booking_pipeline
"""

import json
from datetime import datetime, timedelta

import duckdb
from confluent_kafka import Consumer, Producer

from lab import BOOTSTRAP, batches, crash_point, sink_path

TOPIC = "booking-pipeline"


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=None)


def window_start(moment, minutes):
    return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)


con = duckdb.connect(sink_path("booking_pipeline"))
con.execute("""CREATE TABLE IF NOT EXISTS events (
    event_id VARCHAR PRIMARY KEY, event_type VARCHAR, booking_id INTEGER, city VARCHAR, amount BIGINT,
    event_time TIMESTAMP)""")
con.execute("CREATE TABLE IF NOT EXISTS window_revenue (window_start TIMESTAMP PRIMARY KEY, revenue BIGINT)")

producer = Producer({"bootstrap.servers": BOOTSTRAP})
consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": TOPIC, "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
consumer.subscribe([TOPIC])

for batch in batches(consumer, 50):
    # TODO: steps 1 and 2
    crash_point("before_commit")
    # TODO: step 3

consumer.close()
con.close()
```

Solution, as a change to the scaffold:

```diff
@@
     # TODO: steps 1 and 2
+    rows = []
+    for msg in batch:
+        try:
+            e = json.loads(msg.value())
+        except ValueError as error:
+            producer.produce(TOPIC + ".dlq", value=msg.value(), headers=[("error", str(error))])
+            continue
+        rows.append([e["event_id"], e["event_type"], e["booking_id"], e["city"], e["amount"], utc(e["event_time"])])
+    producer.flush()
+
+    con.execute("BEGIN")
+    if rows:  # executemany raises on an empty list
+        con.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING", rows)
+    for start in {window_start(row[5], 30) for row in rows if row[1] == "booking_paid"}:
+        con.execute("""INSERT OR REPLACE INTO window_revenue
+            SELECT time_bucket(INTERVAL 30 MINUTE, event_time), sum(amount) FROM events
+            WHERE event_type = 'booking_paid' AND time_bucket(INTERVAL 30 MINUTE, event_time) = ?
+            GROUP BY 1""", [start])
+    con.execute("COMMIT")
     crash_point("before_commit")
     # TODO: step 3
+    consumer.commit(asynchronous=False)
 
```

**Checks:** Runs the file after a reset with a crash at the 3rd pass of crash_point("before_commit"), then again without a reset. (1) events holds the 373 different events. (2) window_revenue equals the paid revenue per window. (3) The dlq holds the three bad values, each with an `error` header; repeats are allowed. (4) At the crash, events held more rows than the group had committed. (5) The committed offsets equal the ends of the partitions.

**The untouched scaffold fails because:** The loop writes nothing and commits nothing.

**Hints:**

1. Build it in steps and run it after each one: first decode and count, then the DLQ, then the events, then the windows, then the commit. Your files from poison_message, dedupe_sink and window_sink hold every part.
2. Collect `rows` in an inner loop with try and except. After it: `producer.flush()`, BEGIN, the insert with ON CONFLICT DO NOTHING, one INSERT OR REPLACE per touched window, COMMIT. The offsets are committed after crash_point.
3. Touched windows: `{window_start(row[5], 30) for row in rows if row[1] == "booking_paid"}`. For each one, run the same INSERT OR REPLACE as in window_sink. The last line of the loop is `consumer.commit(asynchronous=False)`.

**Quiz topics, stage 9** (`quiz/stage9.yaml`, on `booking_pipeline`):

- the question that decides between batch and stream
- what running a stream costs
- "real time" for a weekly meeting
- why a job every 15 minutes is often enough
- what a reconciliation between stream and batch finds
- why IS DISTINCT FROM and not <> when a side can be NULL
- the order of the steps in one batch of the final pipeline
- which number to watch to see that a consumer is stuck
