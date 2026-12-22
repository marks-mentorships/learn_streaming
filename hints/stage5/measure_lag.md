## Hint 1

The formula is in the docstring. Compare your numbers with the `LAG` column of `./rpk group describe measure-lag`.

## Hint 2

`tp.offset` is the committed offset. For partition 3 it is negative, because nothing was ever committed there. Use `low` in that case.

## Hint 3

```python
done = tp.offset if tp.offset >= 0 else low
lag[tp.partition] = high - done
```
