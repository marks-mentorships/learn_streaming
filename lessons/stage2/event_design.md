# What goes in an event

Tuan's app sends the events. An reads them. Other teams will read them later, and nobody will tell Tuan. A good event can be understood without asking him.

## Name facts, not commands

An event is something that already happened. Name it in the past tense.

| Good: a fact | Bad: a command or a vague word |
| --- | --- |
| `booking_paid` | `pay_booking` |
| `booking_cancelled` | `update` |

A command asks somebody to do something. A fact can be read by anyone, for any purpose.

## The fields every event needs

![One JSON event, booking_created for booking 1105, with labels pointing at its fields: event_id to recognise repeats, event_type for what happened, booking_id for which booking, city and amount for the facts, event_time for when it happened, received_at for when the server got it.](../../images/stage2/event_design/anatomy_of_an_event.png)

- `event_id`: unique for each event. If the same event arrives twice, the id shows it.
- `event_type`: what happened.
- `booking_id`: the **business id**, the thing the event is about.
- The data itself: here `user_id`, `listing_id`, `city` and `amount`.
- `event_time`: when it happened, in UTC, written as ISO 8601 (`2026-03-02T09:01:08Z`). The `Z` means UTC.

## Two times

- **`event_time`** comes from the source. It is when the thing happened.
- **`received_at`** comes from the server. It is when the event got there.

A phone without network can send an event many minutes after it happened. Keep both times. Stage 8 needs them.

## Make a bad event good

Tuan's first draft:

```json
{"type": "update", "id": 44, "time": "5pm"}
```

1. **What happened?** "update" says nothing. Use a fact: `"event_type": "booking_paid"`.
2. **Which thing is 44?** A user or a booking? Tuan meant booking 1044. Name it: `"booking_id": 1044`.
3. **When is 5pm?** Which day, which time zone? Use UTC: `"event_time": "2026-03-02T10:09:19Z"` (17:09:19 in Hanoi, which is UTC+7).
4. **Is this a repeat?** Add `"event_id": "evt-0193"`.
5. **What are the facts?** Add the city and the amount.

The result:

```json
{"event_id": "evt-0193", "event_type": "booking_paid", "booking_id": 1044, "city": "Hoi An", "amount": 1400000, "event_time": "2026-03-02T10:09:19Z"}
```

## The data contract

A **data contract** is the promise about what an event holds: which fields are required, their types and their allowed values.

- Adding an optional field is safe. Readers ignore what they do not use.
- Renaming or removing a field breaks readers, including ones you do not know about.
- So does changing a type: `600000` is a number, `"600000"` is text. Adding the text to a total fails.

A **Schema Registry** is a service that stores the contract and refuses events that break it. This course does not use one. You write the checks yourself.

## Check at the producer

Check an event before you send it. The mistake is made there, so it can be fixed there.

One way is a function that returns a reason for a bad event, and `None` for a good one. This example checks a made-up `guests` field:

```python
def guests_problem(event):
    if "guests" not in event:
        return "missing guests"
    if not isinstance(event["guests"], int):
        return f"guests is not a whole number: {event['guests']!r}"
    return None
```

The order matters. Check that a field exists before you read it, and check its type before you compare it.

Do not drop a bad event. Send it to a second topic, such as `bookings.rejected`, with the reason. Then nothing disappears silently, and somebody can fix the cause.

## Headers carry the reason

**Headers** hold data about the message, such as a reason or a trace id. The event itself stays in the value, unchanged.

In Python you pass a list of `(name, value)` pairs:

```python
producer.produce("demo-headers", value=b'{"booking_id": 1105}', headers=[("trace_id", "abc-1"), ("source", "app")])
```

A consumer gets them back from `msg.headers()` as `(name, bytes)` pairs:

```text
[('trace_id', b'abc-1'), ('source', b'app')]
```

To try it, create the topic and save this as `demo_headers.py` in the course folder:

```bash
./rpk topic create demo-headers
```

```python
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "127.0.0.1:19092"})
producer.produce("demo-headers", value=b'{"booking_id": 1105}', headers=[("trace_id", "abc-1"), ("source", "app")])
producer.flush()
```

```bash
python demo_headers.py
./rpk topic consume demo-headers -o start -n 1
```

```text
{
  "topic": "demo-headers",
  "value": "{\"booking_id\": 1105}",
  "headers": [
    {
      "key": "trace_id",
      "value": "abc-1"
    },
    {
      "key": "source",
      "value": "app"
    }
  ],
  "timestamp": 1797945666394,
  "partition": 0,
  "offset": 0
}
```

Then clean up:

```bash
./rpk topic delete demo-headers
rm demo_headers.py
```

## Common mistakes

- **Naming an event like a command.** Write `booking_paid`, not `pay_booking`.
- **Local times without a zone.** Send UTC with a `Z`.
- **Comparing before checking the type.** `"600000" > 0` raises a `TypeError` in Python.
- **Dropping bad events.** Put them in a rejected topic with the reason.
- **Writing the reason into the value.** Put it in a header, so the event stays as it arrived.

Press `n` and do the exercise.
