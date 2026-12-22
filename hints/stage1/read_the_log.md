## Hint 1

`./rpk topic describe read-the-log -p` answers the first two questions. The last column is the high watermark.

## Hint 2

To read one message, give `consume` a partition (`-p`), a start offset (`-o`) and a count (`-n 1`). For the last question, read partition 1 twice and run `describe` again.

## Hint 3

The watermarks are 34, 33 and 33, so there are 100 messages and the next offset in partition 0 is 34. This command shows the event at partition 2, offset 7:

```bash
./rpk topic consume read-the-log -p 2 -o 7 -n 1
```

Its `event_id` is `"evt-0018"`. Reading changes nothing, so the last answer is 100 again.
