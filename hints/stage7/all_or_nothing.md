## Hint 1

The comment at the top of the file lists four calls. One goes before the loop, one at the start of each round, and two at the ends of the `try` and `except` blocks.

## Hint 2

The producer first needs a `transactional.id` in its config. Commit is the last line of the `try`. Abort is in the `except`.

## Hint 3

- In the config: `"transactional.id": "all-or-nothing"`
- Before the loop: `producer.init_transactions()`
- In the loop, before the `try`: `producer.begin_transaction()`
- After the second `produce`: `producer.commit_transaction()`
- After the `print` in `except`: `producer.abort_transaction()`
