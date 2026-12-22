## Hint 1

`produce()` has a parameter for the key, next to `value`.

## Hint 2

The key must be bytes, and `booking_id` is a number. Go from number to text to bytes.

## Hint 3

Add `key=str(event["booking_id"]).encode()` to the `produce(...)` call.
