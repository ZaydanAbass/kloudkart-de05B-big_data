-- Read-only proof that a scoreboard table equals the events, cell by cell.
--   docker compose exec -T db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
--       -v tbl=scoreboard_5m -v mins=5 -f - < jobs/sql/scoreboard_check.sql
-- cells_that_differ must be 0 and the two totals must be equal.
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
