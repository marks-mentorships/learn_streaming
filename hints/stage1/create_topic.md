## Hint 1

One command does both. Open `./rpk topic create --help` and find the flag for partitions and the flag for topic settings.

## Hint 2

`-p` takes the number of partitions. `-c name=value` sets a topic setting, and the setting here is `retention.ms`.

## Hint 3

```bash
./rpk topic create create-topic -p 3 -c retention.ms=86400000
```
