# How a key finds its partition

The producer picks the partition of a keyed message with one rule:

```
partition = hash(key) % number of partitions
```

A **hash** is a function that turns bytes into a number. `%` is the remainder after a division. The part of the producer that applies the rule is the **partitioner**.

The rule has two parts, so there are two ways to get another partition: another hash, or another number of partitions.

![Key 1006 goes through murmur2 % 3 to partition 2 and through murmur2 % 6 to partition 5. With 6 partitions, murmur2 gives partition 5 and CRC32 gives partition 0.](../../images/stage3/partitioners/hash_and_count.png)

## Different hashes

| Client | Hash it uses by default |
| --- | --- |
| Java clients, `rpk` | murmur2 |
| `confluent-kafka` for Python | CRC32 (the setting `consistent_random`) |

So the same key can land in different partitions, depending on who sends it. When others write the same data, or you join with their data, make your producer use their hash:

```python
producer = Producer({"bootstrap.servers": BOOTSTRAP, "partitioner": "murmur2_random"})
```

`murmur2_random` means: murmur2 for messages with a key, a random partition for messages without one.

## Co-partitioning

Two topics are **co-partitioned** when they have:

- the same keys,
- the same number of partitions,
- the same hash.

Then a key that is in partition 2 of one topic is in partition 2 of the other. A consumer can join the two partition by partition.

## Worked example: eight keys

```bash
./rpk topic create demo-hash -p 6
for id in $(seq 1001 1008); do echo "$id booked"; done | ./rpk topic produce demo-hash -f '%k %v\n'
./rpk topic consume demo-hash -o :end -f '%k %p\n' | sort
```

- The loop prints eight lines, from `1001 booked` to `1008 booked`.
- `-f '%k %v\n'` tells `produce` to read each line as a key, a space and a value.
- `sort` puts the output in key order.

The last command prints each key and its partition:

```
1001 0
1002 3
1003 1
1004 4
1005 2
1006 5
1007 3
1008 3
```

A Python producer with `murmur2_random` puts all eight keys in the same partitions. With its default, CRC32, the same Python producer puts them here:

```
1001 5
1002 3
1003 5
1004 4
1005 2
1006 0
1007 4
1008 5
```

Only 1002, 1004 and 1005 match. Delete the topic:

```bash
./rpk topic delete demo-hash
```

## When a topic grows

You can add partitions to a topic. Watch one key while that happens:

```bash
./rpk topic create demo-grow -p 3
echo "1006 created" | ./rpk topic produce demo-grow -f '%k %v\n'
./rpk topic add-partitions demo-grow --num 3
```

`--num` is the number of partitions to **add**. This topic now has 6. Wait a second, then send the next event of the same booking:

```bash
echo "1006 paid" | ./rpk topic produce demo-grow -f '%k %v\n'
./rpk topic consume demo-grow -o :end -f '%p %k %v\n'
```

```
2 1006 created
5 1006 paid
```

The old message stayed in partition 2. The new one went to partition 5. For this key, the order across the change is lost: a consumer can read "paid" before "created".

In Python the admin client grows a topic with `create_partitions` and `NewPartitions(topic, new_total)`. There you give the **total** you want, not how many to add.

## How many partitions

- You can add partitions, but **never remove** them.
- Start with room to grow: at least as many as the consumers you expect to run at the same time.
- Do not take thousands to be safe. Each partition costs the broker memory and files.
- The clean way to change a keyed topic is to make a new topic and copy the messages into it.

Delete the demo topic:

```bash
./rpk topic delete demo-grow
```

## Common mistakes

- **Mixing producers with different hashes.** Nothing fails. The same key is just in two places.
- **Growing a keyed topic without thinking.** Some keys move.
- **Confusing "add" and "total".** `rpk` takes how many to add. `NewPartitions` takes the total.

Press `n` and do the exercise.
