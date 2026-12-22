## Hint 1

Nothing is wrong with the keys. The producer's config needs one more line.

## Hint 2

The option is called `partitioner`, and the text at the top of the file names the value.

## Hint 3

Add `"partitioner": "murmur2_random",` to `config`.
