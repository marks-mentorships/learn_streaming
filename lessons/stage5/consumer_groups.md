# Consumer groups

Linh wants two things from the booking events: a revenue number and an alert for every cancellation. Tuan says the revenue job is too slow for one process. A **consumer group** covers both.

A consumer group is a set of consumers with the same `group.id`. The members share the work of reading a topic.

![A topic with 4 partitions read by three groups. Group revenue has two members with two partitions each. Group alerts has one member with all four. A third group has five members: four have one partition each and the fifth waits.](../../images/stage5/consumer_groups/groups_share_partitions.png)

## Same group.id: share the partitions

The broker gives each partition to exactly one member of the group at a time. Two members on 4 partitions get 2 each. Each message is handled by one of them.

## Different group.id: everybody gets everything

Groups do not see each other. The `revenue` group gets every message. The `alerts` group gets every message too. Each group keeps its own place in the topic.

So give each job its own `group.id`, and give copies of the same job the same one.

## More members than partitions

A partition is never split. With 5 members on 4 partitions, one member gets nothing. It waits until another member leaves.

The partition count is the limit: you cannot have more busy members in a group than the topic has partitions.

## See it

Make a topic with 2 partitions:

```bash
./rpk topic create demo-orders -p 2
```

Save this as `demo_group.py` in the course folder. It starts three consumers in one group. Normally each consumer is its own process. Three in one file is enough to see the split.

```python
import time

from confluent_kafka import Consumer

from lab import BOOTSTRAP

config = {"bootstrap.servers": BOOTSTRAP, "group.id": "demo-team", "session.timeout.ms": 6000}
members = {name: Consumer(config) for name in ("one", "two", "three")}
for consumer in members.values():
    consumer.subscribe(["demo-orders"])


def show():
    stop = time.time() + 10
    while time.time() < stop:  # joining a group happens inside poll()
        for consumer in members.values():
            consumer.poll(0.1)
    for name, consumer in members.items():
        print(name, "has", sorted(tp.partition for tp in consumer.assignment()))


show()
input("Look at the group in another tab, then press Enter.")

gone = next(name for name, consumer in members.items() if consumer.assignment())
print(gone, "leaves")
members.pop(gone).close()
show()

for consumer in members.values():
    consumer.close()
```

- `subscribe()` joins the group. The broker then hands out partitions.
- `assignment()` returns the partitions this consumer has now.
- `close()` leaves the group.

Run it with `python demo_group.py`. After about 10 seconds it prints:

```text
one has [1]
two has []
three has [0]
Look at the group in another tab, then press Enter.
```

Two partitions, three members: one waits. Which one waits can differ on your computer.

While it waits for Enter, open another tab and ask the broker:

```bash
./rpk group list
./rpk group describe demo-team
```

`group list` shows every group on the broker. These are the lines for our group:

```text
BROKER  GROUP             STATE   TYPE
0       demo-team         Stable  classic
```

`group describe` shows one group:

```text
GROUP                  demo-team
COORDINATOR-NODE       0
COORDINATOR-PARTITION  __consumer_offsets/1
STATE                  Stable
BALANCER               range
MEMBERS                3
TOTAL-LAG              0

TOPIC        PARTITION  CURRENT-OFFSET  LOG-START-OFFSET  LOG-END-OFFSET  LAG   MEMBER-ID                                     CLIENT-ID  HOST
demo-orders  0          -               0                 0               -     rdkafka-0bcef893-b4cc-46e7-b50a-ce07782376b5  rdkafka    /192.168.163.1
demo-orders  1          -               0                 0               -     rdkafka-390485cd-be99-4b08-a924-83ca09ec4c3a  rdkafka    /192.168.163.1
```

- `MEMBERS` is 3, but only two member ids have a partition.
- `MEMBER-ID` and `HOST` differ on every computer.
- The offset and lag columns are the subject of the next lesson.

## Rebalance

Press Enter. One member with a partition leaves:

```text
one leaves
two has [1]
three has [0]
```

The member that waited now has work. Dealing the partitions again is called a **rebalance**. It happens when a member joins, leaves or goes silent. Reading pauses for a moment while it happens.

## How the broker notices a dead member

A member that calls `close()` says goodbye. A member that crashes says nothing. Two timers catch that:

| Setting | What it watches | Default in this client |
|---|---|---|
| `session.timeout.ms` | heartbeats, sent in the background: is the process alive? | 45000 (45 seconds) |
| `max.poll.interval.ms` | the time between your `poll()` calls: is it still working? | 300000 (5 minutes) |

The course sets `session.timeout.ms` to 6000, so a crashed run does not block the next one for 45 seconds.

The second timer matters for slow work. If you handle one batch for more than 5 minutes, you lose your partitions, even though the process is alive. With the timer set to 6 seconds and a 9 second `time.sleep()`, the client logs:

```text
%4|1797945843.108|MAXPOLL|rdkafka#consumer-1| [thrd:main]: Application maximum poll interval (6000ms) exceeded by 454ms (adjust max.poll.interval.ms for long-running message processing): leaving group
```

and the next `poll()` returns a message with the error `_MAX_POLL_EXCEEDED`.

## Clean up

```bash
rm demo_group.py
./rpk group delete demo-team
./rpk topic delete demo-orders
```

A group can only be deleted when it has no members.

## Common mistakes

- **One `group.id` for two different jobs.** They share the messages, so each job sees only a part.
- **A different `group.id` for two copies of one job.** Both get every message, so everything is handled twice.
- **Adding members beyond the partition count.** The extra ones wait and do nothing.
- **Reading `assignment()` before any `poll()`.** The list is empty: the consumer has not joined yet.
- **Slow work between two polls.** Past `max.poll.interval.ms` the consumer is removed from the group.

Press `n` and do the exercise.
