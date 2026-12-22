"""Exercise: Meet the booking events

Goal: look at the data you will stream in this course, and fill in four answers.

The course has a small generator. It makes the same events on every computer.
This command prints them, one JSON object per line, in the order the server received them:

    python -m lab events | head -3

Useful tools: wc -l, grep, sort -u, and python itself.

Write your answers below, save the file, and press v in the course window.
"""

# 1. How many lines does `python -m lab events` print?
LINES = 392

# 2. Some events were sent twice: same event_id, two lines. How many different event_id values are there?
UNIQUE_EVENTS = 373

# 3. Which field says when the thing happened in the real world? (a string: the field's name)
HAPPENED_FIELD = "event_time"

# 4. Which event_id was the first to reach the server? It is not evt-0001. Look at received_at.
FIRST_TO_ARRIVE = "evt-0002"
