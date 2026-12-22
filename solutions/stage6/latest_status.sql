-- Exercise: From events to a table people can use
--
-- Goal: build two views on top of raw_events, the way an analytics engineer would in dbt.
--
-- raw_events is already filled with all 392 rows, duplicates included. Its columns:
--   event_id, event_type, booking_id, city, amount, event_time, kafka_partition, kafka_offset
--
-- 1. booking_status: one row per booking, with the newest event by event_time.
--    Columns: booking_id, city, amount, status (the event_type), updated_at (the event_time)
-- 2. city_revenue: the paid revenue per city: the sum of amount over the booking_paid events.
--    Count each event once, although some were stored twice.
--    Columns: city, revenue
--    (No booking in this data is both paid and cancelled. In real data, ask if a refund must be taken off.)
--
-- Try it:  python -m lab run latest_status
-- Look:    python -c "import duckdb; print(duckdb.connect('data/latest_status.duckdb').sql('FROM city_revenue'))"

-- TODO 1: keep only the newest row of each booking (hint: QUALIFY row_number() OVER ...)
CREATE OR REPLACE VIEW booking_status AS
SELECT booking_id, city, amount, event_type AS status, event_time AS updated_at
FROM raw_events
QUALIFY row_number() OVER (PARTITION BY booking_id ORDER BY event_time DESC) = 1
;

-- TODO 2: count each booking_paid event once
CREATE OR REPLACE VIEW city_revenue AS
SELECT city, sum(amount) AS revenue
FROM (SELECT DISTINCT event_id, event_type, city, amount FROM raw_events)
WHERE event_type = 'booking_paid'
GROUP BY city;
