# The poll loop

A **consumer** is a program that reads messages from a topic. Almost every consumer is one loop: ask for a message, handle what comes back, ask again.

![The poll loop. poll() leads to three results. None goes straight back to poll. A message with an error is checked and raised. A real message is decoded and worked on, then the loop goes back to poll. A message that cannot be decoded leaves to a dead letter queue.](../../images/stage4/poll_loop/poll_loop.png)

## The config

```python
consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "demo-reader",
    "auto.offset.reset": "earliest",
    "session.timeout.ms": 6000,
})
```

- `bootstrap.servers` is the address of the broker.
- `group.id` is the name of the **consumer group** this program belongs to. The broker saves the group's place in the topic under this name. It is required: without it you get `ValueError: Failed to create consumer: group.id must be set`.
- `auto.offset.reset` says where to start when the group has no saved place. This client's default is `largest`: start at the end and see only new messages. Set `earliest` to read what is already there.
- `session.timeout.ms` is explained under "Always close".

Stage 5 is all about groups. For now, one program is one group.

## subscribe and poll

```python
consumer.subscribe(["demo-payments"])
```

`subscribe()` takes a list of topics. It only records what you want. The consumer joins the group inside `poll()`, so the first calls can return nothing.

`consumer.poll(1.0)` waits up to 1 second and returns one of three things. Check them in this order:

| Result | Meaning | What to do |
| --- | --- | --- |
| `None` | Nothing came in time. | Go round again. |
| a message where `msg.error()` is set | Something went wrong, or a notice from the client. | Look at it first. Usually raise it. |
| any other message | A real message. | Decode it and work on it. |

Never call `value()` before you check `error()`. On an error message, `value()` holds the text of the error, not your data.

`value()` returns **bytes**, the same bytes the producer sent. Decoding is your job: `.decode()` for text, `json.loads()` for JSON.

## A worked example

Make a demo topic with 12 messages:

```bash
./rpk topic create demo-payments
for i in 1 2 3 4 5 6 7 8 9 10 11 12; do echo "payment $i"; done | ./rpk topic produce demo-payments
```

Save this as `demo_poll.py` in the course folder:

```python
from confluent_kafka import Consumer, KafkaException

from lab import BOOTSTRAP

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "demo-reader",
    "auto.offset.reset": "earliest",
    "session.timeout.ms": 6000,
})
consumer.subscribe(["demo-payments"])

seen = 0
while seen < 5:
    msg = consumer.poll(0.1)
    if msg is None:
        print("nothing yet")
        continue
    if msg.error():
        raise KafkaException(msg.error())
    print(msg.partition(), msg.offset(), msg.value().decode())
    seen += 1

consumer.close()
```

Run it with `python demo_poll.py`:

```text
nothing yet
0 0 payment 1
0 1 payment 2
0 2 payment 3
0 3 payment 4
0 4 payment 5
```

The columns are partition, offset and value. The number of `nothing yet` lines changes from run to run.

This loop stops after 5 messages. A real service has `while True:` in that place and runs until somebody stops it.

Now run it again:

```text
0 5 payment 6
0 6 payment 7
0 7 payment 8
0 8 payment 9
0 9 payment 10
```

It did not start over. `close()` saved the group's place, and the next run went on from there. Only 2 messages are left, so a third run would print them and then `nothing yet` until you press Ctrl + C. Stage 5 explains the saved place. In the exercises, `python -m lab run` resets it for you.

## Always close

`consumer.close()` tells the group that you are leaving. A program that dies without it stays a member until `session.timeout.ms` has passed. The default is 45000, which is 45 seconds. The course sets 6000, so a crash costs you 6 seconds.

## Reading to the end

A topic has no end: new messages can always arrive. A script that should stop can ask to be told when it has caught up:

```python
"enable.partition.eof": True,
```

With this in the config, `poll()` also returns a special message when a partition has nothing more to read. It has `error()` set, and `msg.error().code()` equals `KafkaError._PARTITION_EOF` (EOF means "end of file"). `msg.partition()` says which partition ended.

After the 12 messages of `demo-payments`, printing that message's `msg.partition()` and `msg.error()` shows:

```text
0 KafkaError{code=_PARTITION_EOF,val=-191,str="Fetch from broker 0 reached end of partition at offset 12 (HighwaterMark 12)"}
```

It is not a failure. You get **one end notice per partition**. A topic with 1 partition gives one. A topic with 4 partitions gives four, at different moments, so having one of them does not mean the other partitions are done.

Because it arrives as an error, your error check must compare the code before it raises:

```python
from confluent_kafka import KafkaError

if msg.error().code() == KafkaError._PARTITION_EOF:
    ...  # not a problem: note it, and decide if you are done
```

## The message that breaks everything

Sooner or later a message arrives that your code cannot read: plain text where you expect JSON, or half a document. `json.loads` raises `ValueError` for it:

```python
try:
    json.loads(b"payment 1")
except ValueError as e:
    print(e)
```

```text
Expecting value: line 1 column 1 (char 0)
```

Without a `try`, the program stops. When it restarts, it reads from its saved place, meets the same message and stops again. This is a **poison message**.

One bad message must not stop the stream. Put it aside in a **dead letter queue** (DLQ): a second topic for messages you could not handle. Then go on. Store two things:

- the **original bytes**, untouched, so someone can inspect them or send them again,
- the **reason**, in a header.

A producer takes headers as a list of name and value pairs:

```python
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": BOOTSTRAP})
producer.produce("demo-payments.dlq", value=b"payment 1", headers=[("error", "not JSON")])
producer.flush()
```

After `./rpk topic create demo-payments.dlq` and running those lines (with `from lab import BOOTSTRAP` at the top), `./rpk topic consume demo-payments.dlq -n 1` shows:

```text
{
  "topic": "demo-payments.dlq",
  "value": "payment 1",
  "headers": [
    {
      "key": "error",
      "value": "not JSON"
    }
  ],
  "timestamp": 1797945873529,
  "partition": 0,
  "offset": 0
}
```

Somebody has to look at the DLQ. A queue that nobody reads only hides lost data.

Delete the demo topics and the file:

```bash
./rpk topic delete demo-payments
./rpk topic delete demo-payments.dlq
rm demo_poll.py
```

## Common mistakes

- **Calling `value()` before checking `error()`.** You decode an error text as if it were data.
- **No `group.id`.** The consumer cannot be created.
- **No `auto.offset.reset`, and then seeing nothing.** A new group starts at the end.
- **A second run that reads nothing.** The group saved its place.
- **Raising the end-of-partition notice as an error.** Check its code first.

Press `n` and do the exercise.
