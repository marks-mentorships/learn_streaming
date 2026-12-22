## Hint 1

The first topic already exists, so `topic create` cannot help with it. rpk has another command for changing a topic: look at `./rpk topic --help`.

## Hint 2

`./rpk topic alter-config TOPIC --set name=value` changes a setting. For the second topic, `./rpk topic create` takes the same kind of setting with `-c`.

## Hint 3

```bash
./rpk topic alter-config topic-settings --set retention.ms=259200000
./rpk topic create topic-settings.latest -c cleanup.policy=compact
```
