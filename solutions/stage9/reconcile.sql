-- Exercise: Check the stream with a batch
--
-- Goal: find the windows where the streaming table is wrong.
--
-- Many teams run a stream for speed and a nightly batch for truth, and compare the two.
-- The DuckDB file holds two tables:
--   raw_events       every delivery, duplicates included: event_id, event_type, booking_id, city, amount,
--                    event_time, kafka_partition, kafka_offset
--   stream_revenue   window_start, revenue: the paid revenue per 30-minute window from the streaming job
--
-- Create a view called mismatches with the columns window_start, stream_revenue, batch_revenue.
-- It holds one row for each window where the two do not agree. A window that is missing on one side
-- counts as a mismatch, with NULL on that side.
--
-- Two tools:
--   FULL JOIN ... USING (window_start)   keeps windows that exist on one side only
--   a IS DISTINCT FROM b                 is like a <> b, but it also works when one side is NULL
--
-- Try it:  python -m lab run reconcile
-- Look:    python -c "import duckdb; print(duckdb.connect('data/reconcile.duckdb').sql('FROM mismatches'))"

-- The batch answer, computed from the raw events
CREATE OR REPLACE VIEW batch_revenue AS
SELECT time_bucket(INTERVAL 30 MINUTE, event_time) AS window_start, sum(amount) AS revenue
FROM (SELECT DISTINCT event_id, event_type, amount, event_time FROM raw_events)
WHERE event_type = 'booking_paid'
GROUP BY 1;

-- TODO: create the view mismatches
CREATE OR REPLACE VIEW mismatches AS
SELECT window_start, s.revenue AS stream_revenue, b.revenue AS batch_revenue
FROM stream_revenue s
FULL JOIN batch_revenue b USING (window_start)
WHERE s.revenue IS DISTINCT FROM b.revenue;
