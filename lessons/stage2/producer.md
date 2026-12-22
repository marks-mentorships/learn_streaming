# How a producer sends

A **producer** is a program that sends messages to a topic. Until now rpk did that for you. Now you write it in Python.

This page shows what happens between your code and the broker, and how to find out that a message arrived.

## produce() only fills a queue

```python
producer.produce("demo-send", value=data)
```

`produce()` is **asynchronous**. It puts the message in a queue in your program's memory and returns at once. The broker may not have seen it yet.

A background thread takes messages from the queue and sends them to the broker in groups, called **batches**.

![A Python program calls produce() three times and puts messages into a queue in memory. A background thread carries them as one batch to the broker. A dashed arrow goes back to the program: delivery report, ok or refused.](../../images/stage2/producer/queue_and_report.png)

## Values are bytes

Kafka carries bytes. Turn an event (a dict) into a JSON string, then into bytes:

```python
value = json.dumps(event).encode()
```

- `json.dumps(event)` makes a string.
- `.encode()` makes that string bytes.

If you pass the dict itself, you get `TypeError: a bytes-like object is required, not 'dict'`.

## Without flush() you can lose messages

Create a demo topic:

```bash
./rpk topic create demo-send
```

```text
TOPIC      STATUS
demo-send  OK
```

Save this as `demo_send.py` in the course folder:

```python
import json
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "127.0.0.1:19092"})
for booking_id in (1105, 1106, 1107):
    producer.produce("demo-send", value=json.dumps({"booking_id": booking_id}).encode())
print("done")
```

```bash
python demo_send.py
```

```text
done
%4|1797945604.066|TERMINATE|rdkafka#producer-1| [thrd:app]: Producer terminating with 3 messages (60 bytes) still in queue or transit: use flush() to wait for outstanding message delivery
```

The program ended while the messages were still in its queue. The client prints a warning, but the exit code is 0, so a script that runs this sees success. Look at the topic:

```bash
./rpk topic describe demo-send -p
```

```text
PARTITION  LEADER  EPOCH  REPLICAS  LOG-START-OFFSET  HIGH-WATERMARK
0          0       1      [0]       0                 0
```

A high watermark of 0 means the topic is empty.

This is a race. Run the program again and the background thread may be quick enough to send some or all of the messages, although the warning still appears. So the bug can hide for weeks. Never rely on it.

Now add one line before `print("done")`:

```python
producer.flush()
```

`flush()` waits until the queue is empty: every message is stored, or has failed. Start with an empty topic, run the program, then read the topic:

```bash
./rpk topic delete demo-send
./rpk topic create demo-send
python demo_send.py
./rpk topic consume demo-send -o :end
```

The last two commands print:

```text
done
{
  "topic": "demo-send",
  "value": "{\"booking_id\": 1105}",
  "timestamp": 1797945604988,
  "partition": 0,
  "offset": 0
}
{
  "topic": "demo-send",
  "value": "{\"booking_id\": 1106}",
  "timestamp": 1797945604988,
  "partition": 0,
  "offset": 1
}
{
  "topic": "demo-send",
  "value": "{\"booking_id\": 1107}",
  "timestamp": 1797945604988,
  "partition": 0,
  "offset": 2
}
```

Call `flush()` once, after your loop. Calling it after every message works, but it waits each time, and nothing gets batched.

## Delivery reports: did it arrive?

`flush()` waits, but it does not tell you whether the broker said yes. For that you write a **callback**: a function that the producer calls for you. It runs once per message and gets two arguments:

- `err` is `None` when the message is stored. Otherwise it holds the error.
- `msg` is the message. `msg.partition()` and `msg.offset()` say where it landed. `msg.key()` and `msg.value()` give back what you sent, as bytes.

What the callback receives for one message is its **delivery report**: stored at this partition and offset, or failed with this error. Change `demo_send.py` to this:

```python
import json
from confluent_kafka import Producer


def on_delivery(err, msg):
    if err:
        print(f"refused: {err}")
    else:
        print(f"ok: partition {msg.partition()}, offset {msg.offset()}")


producer = Producer({"bootstrap.servers": "127.0.0.1:19092"})
for booking_id in (1105, 1106, 1107):
    producer.produce("demo-send", value=json.dumps({"booking_id": booking_id}).encode(), on_delivery=on_delivery)
    producer.poll(0)
print("before flush")
producer.flush()
print("done")
```

```text
before flush
ok: partition 0, offset 3
ok: partition 0, offset 4
ok: partition 0, offset 5
done
```

- `on_delivery=on_delivery` passes the function itself. There are no brackets: you do not call it, the producer does.
- The callback runs only inside `producer.poll()` or `producer.flush()`. That is why all three lines appear after `before flush`.
- `producer.poll(0)` runs the callbacks that are ready and does not wait. Put it in the loop, so reports do not pile up in a long run.

You can also give a message a **key**: `produce(topic, key="A", value=...)`. In the callback, `msg.key()` returns bytes, so `msg.key().decode()` gives you the string back. Stage 3 explains what else a key does.

## When the broker refuses

A broker can refuse a message. For example, a topic has a size limit (`max.message.bytes`). A wrong topic name fails too. In `demo_send.py`, change `"demo-send"` to `"demo-sendd"` and run it:

```text
before flush
refused: KafkaError{code=UNKNOWN_TOPIC_OR_PART,val=3,str="Broker: Unknown topic or partition"}
refused: KafkaError{code=UNKNOWN_TOPIC_OR_PART,val=3,str="Broker: Unknown topic or partition"}
refused: KafkaError{code=UNKNOWN_TOPIC_OR_PART,val=3,str="Broker: Unknown topic or partition"}
done
```

`flush()` waited about 30 seconds before it gave up. The course broker does not create topics by itself, so the messages are gone. Without the callback, the same program prints `before flush` and `done`, exits with code 0 and says nothing.

## Settings worth knowing

You add these to the dict you give to `Producer`. The defaults are those of this Python client. Other Kafka clients can differ.

| Setting | Default | What it does |
| --- | --- | --- |
| `acks` | `all` | The broker answers when the message is stored. With `0` the producer does not wait for an answer. |
| `linger.ms` | `5` | How long a message waits for others, to fill a batch. |
| `compression.type` | `none` | Compresses each batch. `lz4` and `zstd` are common. |

The queue has a limit too: 100,000 messages by default. When it is full, `produce()` raises `BufferError`. Call `producer.poll(1)`, which waits up to one second and makes room, then try the same message again.

Now clean up:

```bash
./rpk topic delete demo-send
rm demo_send.py
```

## Common mistakes

- **No `flush()` at the end.** The program exits 0 and messages can be lost.
- **No delivery callback.** A refused message disappears without a word.
- **Writing `on_delivery=on_delivery()`.** That calls the function right away. Pass the name only.
- **Passing a dict as the value.** Use `json.dumps(event).encode()`.

Press `n` and do the exercise.
