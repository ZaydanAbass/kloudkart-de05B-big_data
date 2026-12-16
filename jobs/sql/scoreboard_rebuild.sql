-- Build (or rebuild) a scoreboard table with a different aggregation, from the
-- events table, which holds every event ever accepted. Used for Drill 2.
--
--   docker compose exec -T db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
--       -v tbl=scoreboard_5m -v mins=5 -f - < jobs/sql/scoreboard_rebuild.sql
--
-- Run it with the streaming job STOPPED (so no event lands between this
-- snapshot and the new job's first batch), then start the job with
--   SCOREBOARD_TABLE=scoreboard_5m SCOREBOARD_WINDOW_MINUTES=5
-- Safe to run twice: it rebuilds the whole table in one transaction.

CREATE TABLE IF NOT EXISTS :"tbl" (
    window_start timestamptz NOT NULL,
    category     text NOT NULL,
    event_type   text NOT NULL,
    event_count  bigint NOT NULL,
    updated_at   timestamptz NOT NULL,
    PRIMARY KEY (window_start, category, event_type)
);

BEGIN;
TRUNCATE :"tbl";
INSERT INTO :"tbl" (window_start, category, event_type, event_count, updated_at)
SELECT date_bin(make_interval(mins => :mins), event_time, timestamptz '2000-01-01'),
       category, event_type, count(*), clock_timestamp()
FROM events
GROUP BY 1, 2, 3;
COMMIT;

-- Proof: the rebuilt table must equal the events, cell by cell (0 rows = exact).
SELECT 'cells_that_differ' AS check, count(*) AS n FROM (
    SELECT date_bin(make_interval(mins => :mins), event_time, timestamptz '2000-01-01') AS w,
           category, event_type, count(*) AS n
    FROM events GROUP BY 1, 2, 3
) e FULL JOIN :"tbl" s
  ON s.window_start = e.w AND s.category = e.category AND s.event_type = e.event_type
WHERE s.event_count IS DISTINCT FROM e.n
UNION ALL
SELECT 'events_total', count(*) FROM events
UNION ALL
SELECT 'scoreboard_total', coalesce(sum(event_count), 0) FROM :"tbl";
