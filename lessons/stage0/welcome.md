# What a stream is

This course teaches **event streaming**. You are An, the analyst at a small homestay booking app. Until now you got a copy of the bookings table every night. Now the app sends you every booking as it happens. Linh, the founder, asks for numbers in real time. Tuan, the engineer, owns the app.

## An event is a fact with a time

An **event** is something that happened, plus when it happened. "Booking 1105 was created at 09:01:08" is an event. The app sends it as JSON:

```json
{"event_id": "evt-0002", "event_type": "booking_created", "booking_id": 1105, "user_id": 76, "listing_id": 26, "city": "Hanoi", "amount": 3600000, "event_time": "2026-03-02T09:01:08Z", "received_at": "2026-03-02T09:01:10Z"}
```

- `event_id` names this one event.
- `event_type` is `booking_created`, `booking_paid` or `booking_cancelled`.
- `amount` is the price in Vietnamese dong.
- There are two times. One is when it happened. The other is when the server got it. Both are in UTC.

A **stream** is a list of events that never ends. New events go at the end.

## A table and a stream

A table keeps the latest state: one row per booking, and a new status replaces the old one. A stream keeps every change, in the order the changes arrived. You can rebuild the table from the stream. You cannot rebuild the stream from the table, because the old values are gone.

## Who writes and who reads

- The **producer** is the program that writes events. Here it is the booking app.
- The **broker** is the program that keeps them. You run one in the next lesson.
- A **consumer** is a program that reads them, such as the analytics job.

A **message** is what the broker carries. The JSON inside it describes the event. Producers and consumers do not wait for each other. The app keeps writing while a report is stopped. Each consumer keeps its own place.

![Part of a log: seven booking events, numbered 36 to 42 in the order they arrived. Event evt-0034 arrived late, after evt-0040. The booking app adds events at the end. Two readers, a revenue table and alerts, each point at a different event.](../../images/stage0/welcome/one_log_two_readers.png)

## Worked example: one booking

The course makes its own booking events. Every computer gets the same ones. You can print them before you start the broker. Open a second terminal tab for your commands (Mac: **Cmd + T**, Windows Terminal: **Ctrl + Shift + D**) and run:

```bash
cd ~/learn_streaming
source .venv/bin/activate
python -m lab events | grep '"booking_id": 1020'
```

```
{"event_id": "evt-0018", "event_type": "booking_paid", "booking_id": 1020, "user_id": 9, "listing_id": 36, "city": "Hanoi", "amount": 1350000, "event_time": "2026-03-02T09:11:22Z", "received_at": "2026-03-02T09:13:58Z"}
{"event_id": "evt-0014", "event_type": "booking_created", "booking_id": 1020, "user_id": 9, "listing_id": 36, "city": "Hanoi", "amount": 1350000, "event_time": "2026-03-02T09:10:20Z", "received_at": "2026-03-02T09:26:49Z"}
```

The lines are in the order the server received them. The booking was created at 09:10:20 and paid at 09:11:22. But the "paid" event reached the server first, at 09:13:58. The "created" event came at 09:26:49.

What would a table show if it kept whatever arrived last? It would say "created" for a booking that is paid. Real streams do this. They also deliver some events twice: two lines with the same `event_id`.

Three tools help you look at the data:

```bash
python -m lab events | grep -c '"city": "Hue"'
python -m lab events | grep -o '"city": "[^"]*"' | sort -u
python -m lab events | grep '"booking_id": 1020' | wc -l
```

```
30
"city": "Da Nang"
"city": "Hanoi"
"city": "Hoi An"
"city": "Hue"
       2
```

- `grep -c` counts the matching lines.
- `grep -o` prints only the matching part, and `sort -u` keeps each value once.
- `wc -l` counts lines. On WSL it prints `2` without the leading spaces.

## What this course builds

Booking events go into a topic on **Redpanda**, a broker that speaks the Kafka protocol. Your Python consumers read them and load them into a DuckDB table.

Not in this course: Flink, Kafka Connect, Schema Registry, and running a real cluster.

## How the course works

You use two terminal tabs. The course runs in the first tab. You work in the second.

In the course tab, type a key and then press **Enter**. When a lesson says "press `n`", it means `n` and then **Enter**.

| Key in the course tab | What it does |
| --- | --- |
| `l` | Open the lesson in your browser |
| `v` | Check your work |
| `h` | Show the hints |
| `n` | Next item |
| `x` | Reset the exercise file |

Each stage ends with a quiz. Type the letter of your answer, then **Enter**. To skip a question, type `s`, then **Enter**. Skipped questions are not in the score. After an empty or mistyped answer, the question is asked again.

In the second tab, `python -m lab run <exercise>` runs your file the way `v` does, without the checks, and shows what your program prints. It needs the broker, so you use it after the next lesson.

## Common mistakes

- **Typing commands in the course tab.** The course tab takes only single keys, each followed by **Enter**. Type commands in the second tab.
- **Forgetting the venv.** If `python -m lab` is not found, run the `cd` and `source` lines above.
- **Reading the two times as one.** When something happened and when the server got it can be far apart.

Press `n` to move on.
