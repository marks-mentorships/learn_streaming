# Start Redpanda and meet the lab

**Redpanda** is one program that speaks the Kafka protocol. It runs in one Docker container, with no Java and no ZooKeeper. The Python code you write in this course also talks to Apache Kafka. The `rpk` command-line tool belongs to Redpanda.

You use three tools: `docker compose`, `./rpk` and `python -m lab`. Run them in your second tab, in the course folder:

```bash
cd ~/learn_streaming
source .venv/bin/activate
```

**Mac:** start Docker Desktop or OrbStack first.

**WSL:** start Docker Desktop, and turn on the WSL integration for Ubuntu in its settings.

## Start and stop the broker

```bash
docker compose up -d --wait
```

The command returns when the broker is healthy. The first start also downloads the image: about 134 MB, 578 MB on disk. On an existing broker that was stopped, the output looks like this:

```
 Container streaming-redpanda Starting
 Container streaming-redpanda Started
 Container streaming-redpanda Waiting
 Container streaming-redpanda Healthy
```

Your screen may look a bit different. Look for `Healthy`.

| Command | What it does |
| --- | --- |
| `docker compose up -d --wait` | Starts the broker |
| `docker compose stop` | Stops it and keeps the data |
| `docker compose down -v` | Deletes the container and its data |

## Talk to it with rpk

`./rpk` is a two-line script in the course folder. It runs `rpk` inside the container.

```bash
./rpk cluster info
```

On a new broker:

```
CLUSTER
=======
redpanda.16e4ac8c-1310-4758-8272-87b8057f193d

BROKERS
=======
ID    HOST      PORT
0*    redpanda  9092
```

Your cluster id is different. `./rpk topic list` prints the topics. A new broker has none:

```
NAME  PARTITIONS  REPLICAS
```

## Two addresses

![Your computer holds a terminal with Python and the container streaming-redpanda with rpk inside. Python connects to 127.0.0.1:19092. rpk uses redpanda:9092. Both reach the same broker.](../../images/stage0/start_redpanda/two_addresses.png)

- A program on your computer uses `127.0.0.1:19092`.
- A program inside a container uses `redpanda:9092`.

A Kafka client connects in two steps. First it connects to the address you give it. Then the broker tells it which address to use from now on. That is called the **advertised address**. The course's broker advertises a different one on each side:

```python
from confluent_kafka.admin import AdminClient

admin = AdminClient({"bootstrap.servers": "127.0.0.1:19092"})
print(admin.list_topics(timeout=10).brokers)
```

```
{0: BrokerMetadata(0, 127.0.0.1:19092)}
```

From your computer the broker answers `127.0.0.1:19092`. Inside the container, `./rpk cluster info` shows `redpanda:9092`. When a broker advertises an address your program cannot reach, the first connection works and then everything hangs.

Write `127.0.0.1`, not `localhost`. `localhost` can mean the IPv6 address, and the port is open only on IPv4.

## A first look at topics

A **topic** is a named list of messages. Make one, send it two messages, and read them back:

```bash
./rpk topic create demo-hello
printf "one\ntwo\n" | ./rpk topic produce demo-hello
./rpk topic consume demo-hello -n 2
```

```
TOPIC       STATUS
demo-hello  OK
Produced to partition 0 at offset 0 with timestamp 1797945404103.
Produced to partition 0 at offset 1 with timestamp 1797945404103.
{
  "topic": "demo-hello",
  "value": "one",
  "timestamp": 1797945404103,
  "partition": 0,
  "offset": 0
}
{
  "topic": "demo-hello",
  "value": "two",
  "timestamp": 1797945404103,
  "partition": 0,
  "offset": 1
}
```

- `create` makes the topic.
- `produce` sends each line of its input as one message. The `|` passes the output of `printf` to it.
- `consume` reads the messages. `-n 2` stops after two. Without it, the command waits for more until you press **Ctrl + C**.
- The **offset** is the message's number in the topic. It starts at 0. Stage 1 explains partitions and offsets. Your timestamps are different.

Delete the topic when you finish:

```bash
./rpk topic delete demo-hello
```

```
TOPIC       STATUS
demo-hello  OK
```

## The lab

Every exercise has its own topics and data. The lab manages them.

| Command | What it does |
| --- | --- |
| `python -m lab reset <exercise>` | Puts the exercise's topics, consumer groups and DuckDB file back to the start |
| `python -m lab run <exercise>` | Resets, then runs your file |
| `python -m lab again <exercise>` | Runs your file without a reset |

None of them changes your file. Pressing `v` also starts with a reset when the exercise uses the broker, so nothing you try by hand can break a check. A **consumer group** is a set of consumers that share the work. You meet it in Stage 5.

## Common mistakes

- **The broker is not running.** `v` says: `Redpanda is not answering on 127.0.0.1:19092. Start it: docker compose up -d --wait`.
- **Creating a topic twice.** `./rpk topic create` says `TOPIC_ALREADY_EXISTS`. A script with `set -e` stops there. `python -m lab run` resets first, so use it instead of `again`.
- **A wrong topic name.** The broker does not create topics by itself. `rpk topic produce` says `UNKNOWN_TOPIC_OR_PARTITION`.
- **Input without a line end.** `printf hello | ./rpk topic produce ...` sends nothing. It prints `record read error: unexpected EOF` and still exits with code 0. `echo` adds the line end for you.
- **The terminal says it cannot find `./rpk`.** You are not in the course folder.

Press `n` and do the exercise.
