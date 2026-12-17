-- Tables and views written or read by the streaming job (jobs/stream_events.py).
-- Safe to run repeatedly: everything is CREATE ... IF NOT EXISTS / CREATE OR REPLACE.
-- No credentials live here.

-- One row per distinct shopper event. event_id is the primary key: this is
-- what makes a re-sent file harmless (INSERT ... ON CONFLICT DO NOTHING).
CREATE TABLE IF NOT EXISTS events (
    event_id      text PRIMARY KEY,
    event_time    timestamptz NOT NULL,          -- when it happened (UTC)
    event_minute  timestamptz NOT NULL,          -- event_time cut to the minute
    session_id    text,
    customer_id   text,                          -- NULL = guest shopper (valid)
    product_id    text,
    category      text NOT NULL CHECK (category IN
                  ('Phones and Accessories', 'Appliances', 'Fashion', 'Groceries')),
    event_type    text NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    quantity      integer,                       -- NULL = missing or not positive (flagged)
    unit_price    numeric(14,2),                 -- cedis; NULL = unusable (flagged)
    device        text,
    city          text,
    quality_flags text NOT NULL DEFAULT '',      -- comma-separated, see data_findings.md
    payload_hash  text NOT NULL,                 -- md5 of the cleaned fields, to compare re-sends
    source_file   text NOT NULL,                 -- first file that carried this event
    line_hash     text NOT NULL,
    occurrence    integer NOT NULL,
    landed_at     timestamptz NOT NULL,          -- when that file landed (file modification time)
    ingested_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS events_minute_idx ON events (event_minute, category, event_type);
CREATE INDEX IF NOT EXISTS events_time_idx   ON events (event_time);

-- Every repeat of an event_id after the first (re-uploads, re-sends, and
-- re-used ids carrying different content). The first row stays in events.
CREATE TABLE IF NOT EXISTS event_duplicates (
    source_file  text NOT NULL,
    line_hash    text NOT NULL,
    occurrence   integer NOT NULL,
    event_id     text NOT NULL,
    same_payload boolean NOT NULL,               -- false = same id, different content
    ingested_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_file, line_hash, occurrence)
);

-- Rows that cannot be trusted as an event. Kept whole, never dropped. Keyed by
-- the row's own content (hash + n-th identical line in its file), not by file,
-- so a re-uploaded file does not store the same bad row twice; source_file is
-- the first file that carried it.
CREATE TABLE IF NOT EXISTS quarantine (
    line_hash   text NOT NULL,
    occurrence  integer NOT NULL,
    source_file text NOT NULL,
    reason      text NOT NULL,
    raw_line    text NOT NULL,
    landed_at   timestamptz NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (line_hash, occurrence)
);

-- One row per file: row accounting and the landed-to-queryable time.
CREATE TABLE IF NOT EXISTS ingest_audit (
    source_file      text PRIMARY KEY,
    batch_id         bigint NOT NULL,
    rows_total       integer NOT NULL,           -- data rows, header lines excluded
    rows_valid       integer NOT NULL,
    rows_quarantined integer NOT NULL,
    header_lines     integer NOT NULL,
    landed_at        timestamptz NOT NULL,
    committed_at     timestamptz NOT NULL        -- set in the transaction that makes the rows visible
);

-- The live scoreboard: one row per minute, category and event type. The count
-- is recomputed from events, never incremented, so a retry cannot add twice.
CREATE TABLE IF NOT EXISTS scoreboard (
    window_start timestamptz NOT NULL,
    category     text NOT NULL,
    event_type   text NOT NULL,
    event_count  bigint NOT NULL,
    updated_at   timestamptz NOT NULL,
    PRIMARY KEY (window_start, category, event_type)
);

-- What Nana's analyst queries ------------------------------------------------

-- Today so far (UTC day), per category.
CREATE OR REPLACE VIEW v_scoreboard_today AS
SELECT category,
       sum(event_count) FILTER (WHERE event_type = 'view')        AS views,
       sum(event_count) FILTER (WHERE event_type = 'add_to_cart') AS cart_adds,
       sum(event_count) FILTER (WHERE event_type = 'purchase')    AS purchases
FROM scoreboard
WHERE window_start >= date_trunc('day', now())
GROUP BY category;

-- The last 15 minutes, per category (what to watch during a flash sale).
CREATE OR REPLACE VIEW v_scoreboard_last_15_min AS
SELECT category,
       coalesce(sum(event_count) FILTER (WHERE event_type = 'view'), 0)        AS views,
       coalesce(sum(event_count) FILTER (WHERE event_type = 'add_to_cart'), 0) AS cart_adds,
       coalesce(sum(event_count) FILTER (WHERE event_type = 'purchase'), 0)    AS purchases
FROM scoreboard
WHERE window_start >= date_trunc('minute', now()) - interval '15 minutes'
GROUP BY category;

-- Landed-to-queryable time per file.
CREATE OR REPLACE VIEW v_file_latency AS
SELECT source_file, landed_at, committed_at,
       round(extract(epoch FROM committed_at - landed_at)::numeric, 2) AS latency_seconds
FROM ingest_audit;

-- Revenue by UTC day. Purchases with unknown price or quantity are counted
-- but cannot add to revenue; they are listed separately.
CREATE OR REPLACE VIEW v_purchases_by_day AS
SELECT (event_time AT TIME ZONE 'UTC')::date AS day,
       count(*)                                                    AS purchases,
       coalesce(sum(quantity * unit_price), 0)                     AS revenue_ghs,
       count(*) FILTER (WHERE quantity IS NULL OR unit_price IS NULL) AS purchases_revenue_unknown
FROM events
WHERE event_type = 'purchase'
GROUP BY 1;

-- Events that landed more than 2 minutes after they happened (ADR-003). They
-- are never dropped; this lists them, and crosses_day marks the ones that
-- changed a UTC day other than the day their file landed.
CREATE OR REPLACE VIEW v_late_events AS
SELECT event_id, event_type, category, event_time, landed_at,
       round(extract(epoch FROM landed_at - event_time)) AS lateness_seconds,
       (event_time AT TIME ZONE 'UTC')::date <> (landed_at AT TIME ZONE 'UTC')::date AS crosses_day
FROM events
WHERE landed_at - event_time > interval '2 minutes';

-- Consistency check: the view below must return zero rows.
CREATE OR REPLACE VIEW v_scoreboard_vs_events AS
SELECT s.event_type, s.n AS scoreboard_total, e.n AS events_total
FROM (SELECT event_type, sum(event_count) AS n FROM scoreboard GROUP BY 1) s
FULL JOIN (SELECT event_type, count(*) AS n FROM events GROUP BY 1) e USING (event_type)
WHERE s.n IS DISTINCT FROM e.n;
