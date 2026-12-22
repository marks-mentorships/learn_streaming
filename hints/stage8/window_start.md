## Hint 1

How many minutes past the window's start is 9:29? With 15-minute windows it is 14. Which operator gives you 14 from 29 and 15?

## Hint 2

`moment.minute % minutes` is the part to take away. Take away the seconds and the microseconds as well. `timedelta` holds all three.

## Hint 3

```python
return moment - timedelta(minutes=moment.minute % minutes, seconds=moment.second, microseconds=moment.microsecond)
```
