"""Exercise: The message that breaks everything

Goal: keep reading when a message cannot be decoded, and put the bad ones aside.

Three messages in poison-message are not valid JSON. Run the file as it is: it stops at the first one.
If it ran in production, it would restart, read the same message, and stop again, forever.
That is called a poison message.

Send each bad message to poison-message.dlq (a dead letter queue): the same bytes, untouched, with a
header called error that says what went wrong. Then carry on.

json.loads raises ValueError for broken JSON and for bytes that are not text (both are kinds of ValueError).

Try it:  python -m lab run poison_message
"""

import json

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from lab import BOOTSTRAP, report

consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "poison-message",
                     "auto.offset.reset": "earliest", "enable.partition.eof": True, "session.timeout.ms": 6000})
producer = Producer({"bootstrap.servers": BOOTSTRAP})
consumer.subscribe(["poison-message"])

good = 0
while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            break
        raise KafkaException(msg.error())
    # TODO: catch ValueError here, send the message to poison-message.dlq, and continue
    try:
        event = json.loads(msg.value())
    except ValueError as e:
        producer.produce("poison-message.dlq", value=msg.value(), headers=[("error", str(e))])
        continue
    good += 1

producer.flush()
consumer.close()
report(good=good)
