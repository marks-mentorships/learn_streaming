"""Exercise: Batch or stream?

Goal: decide for six real requests. Write "batch" or "stream" for each.

Use the question from the lesson: does a person or a program act on the result within minutes?
If yes, stream. If no, batch, because it is cheaper to build, to run and to repair.

Write your answers below, save the file, and press v in the course window.
"""

ANSWERS = {
    # The founder reads yesterday's revenue on a dashboard at 8:00 every morning.
    "morning_dashboard": "batch",
    # A host must get a message within a minute when a guest cancels on the day of arrival.
    "cancellation_alert": "stream",
    # Finance needs a report of all payments, once a month.
    "finance_report": "batch",
    # A payment with a stolen card must be stopped before the booking is confirmed.
    "stolen_card_check": "stream",
    # Two years of old bookings must be loaded into a new table, once.
    "history_load": "batch",
    # Marketing asks for "real-time" numbers. They look at them in a meeting every Monday.
    "monday_meeting": "batch",
}
