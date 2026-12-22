r"""Exercise: Read the log with rpk

Goal: explore a topic that already has messages, and fill in four answers.

Fill the topic first:  python -m lab reset read_the_log

Then use these, and change the numbers to find what you need:

    ./rpk topic describe read-the-log -p                      one line per partition
    ./rpk topic consume read-the-log -p 1 -o 5 -n 1           partition 1, start at offset 5, 1 message
    ./rpk topic consume read-the-log -o start -n 5 -f '%p %o %v\n'   partition, offset, value

Write your answers below, save the file, and press v in the course window.
"""

# 1. How many messages are in the whole topic? (add up the partitions)
MESSAGES = 100

# 2. What offset will the next message in partition 0 get?
NEXT_OFFSET_P0 = 34

# 3. What is the event_id of the message at partition 2, offset 7?
EVENT_AT_P2_O7 = "evt-0018"

# 4. Read partition 1 from the start twice. How many messages does the topic hold after that?
MESSAGES_AFTER_READING = 100
