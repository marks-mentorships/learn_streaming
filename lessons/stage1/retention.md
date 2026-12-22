# Retention and compaction

A log cannot grow forever. Each topic has a rule for what to throw away. The rule is the setting `cleanup.policy`.

![The same kind of log twice. Top, delete: offsets 0 to 4 are crossed out by age, offsets 5, 6 and 7 remain. Bottom, compact: messages with keys A, B, A, C, A, where the two older A messages are crossed out and B, C and the newest A remain.](../../images/stage1/retention/delete_or_compact.png)

## Delete: drop the old

`cleanup.policy=delete` drops old data:

- by age: `retention.ms`, in milliseconds.
- by size: `retention.bytes`, counted per partition.

In Redpanda the default is delete, with 7 days (`604800000` ms) and no size limit. `-1` means no limit: keep forever.

See the defaults on a new topic. `grep` only keeps the lines we want:

```bash
./rpk topic create demo-history
./rpk topic describe demo-history -c | grep -E 'KEY|cleanup.policy|^retention'
```

```text
KEY                                   VALUE          SOURCE
cleanup.policy                        delete         DEFAULT_CONFIG
retention.bytes                       -1             DEFAULT_CONFIG
retention.local.target.bytes          -1             DEFAULT_CONFIG
retention.local.target.ms             86400000       DEFAULT_CONFIG
retention.ms                          604800000      DEFAULT_CONFIG
```

`-c` shows only the settings. Ignore the two `local` lines: they are for a storage feature that this course does not use.

Deletion is not exact. The broker stores a partition in files called **segments**. It deletes whole segments only, and never the one it is still writing to. So a message can live longer than `retention.ms`.

Offsets do not start again at 0 after a delete. `LOG-START-OFFSET` moves up, and new messages keep counting from the high watermark.

## What this means for you

A consumer that is down for longer than the retention can lose data. The broker may delete messages before the consumer reads them.

So retention is your time limit to notice a bug, fix it and read the data again.

## Compact: keep the newest per key

`cleanup.policy=compact` keeps at least the newest message of each **key**, and removes older ones later. It fits "current state" topics, such as the latest price of each listing.

- It needs keys.
- It runs in the background. For a while you still see the older values.

```bash
./rpk topic create demo-prices -c cleanup.policy=compact
printf 'A 900000\nB 1600000\nA 950000\n' | ./rpk topic produce demo-prices -f '%k %v\n'
./rpk topic consume demo-prices -o :end -f '%o %k %v\n'
```

Here `-f '%k %v\n'` tells `produce` to read each line as a key, a space and a value. The last command prints:

```text
0 A 900000
1 B 1600000
2 A 950000
```

The old price of `A` is still there. Compaction has not run. Your program must not expect only one message per key.

### Tombstones

A message with a key and no value (null, `value=None` in Python) is a **tombstone**. It tells compaction to forget that key. An empty value, `b""`, is an ordinary message.

## Change a setting on a live topic

You do not need to delete a topic to change a setting. Use `alter-config` with `--set name=value`. Here `demo-history` gets 14 days:

```bash
./rpk topic alter-config demo-history --set retention.ms=1209600000
./rpk topic describe demo-history -c | grep -E 'KEY|^retention.ms'
```

```text
TOPIC         STATUS
demo-history  OK
KEY                                   VALUE          SOURCE
retention.ms                          1209600000     DYNAMIC_TOPIC_CONFIG
```

The `SOURCE` column says where a value comes from:

- `DEFAULT_CONFIG`: nobody set it on this topic.
- `DYNAMIC_TOPIC_CONFIG`: it was set on this topic.

The number of partitions is not a setting. You will change it another way in Stage 3.

The lab sets retention on its own topics. Look at one:

```bash
python -m lab reset topic_settings
./rpk topic describe topic-settings -c | grep -E 'KEY|^retention.ms'
```

```text
KEY                                   VALUE          SOURCE
retention.ms                          -1             DYNAMIC_TOPIC_CONFIG
```

`-1` and `DYNAMIC_TOPIC_CONFIG`: the lab told this topic to keep everything.

Delete the demo topics:

```bash
./rpk topic delete demo-history demo-prices
```

## Common mistakes

- **Expecting a message to vanish exactly at `retention.ms`.** Whole segments are deleted, so it can stay longer.
- **Expecting a compacted topic to hold one message per key right away.** Compaction runs later.
- **Compacting a topic whose messages have no key.** Compaction works by key.
- **Deleting and creating a topic to change a setting.** That loses the messages. Use `alter-config`.

Press `n` and do the exercise.
