#!/usr/bin/env python3
"""Kloud Kart live shopper events: Spark Structured Streaming into PostgreSQL.

    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py

What it does, per micro-batch of newly landed files:
  1. Spark reads the new lines (text source, so header-less files, extra
     columns and truncated rows cannot break the reader) and cleans them
     with the rules in data_findings.md.
  2. One PostgreSQL transaction (psycopg, connection details from the PG*
     environment variables, never from code):
       - insert new events        (primary key event_id, ON CONFLICT DO NOTHING)
       - log repeated event_ids   (event_duplicates)
       - keep bad rows            (quarantine)
       - recompute the scoreboard minutes the batch touched (absolute counts)
       - write the per-file audit row (row accounting + landed-to-queryable)
Because every write is insert-or-ignore or an absolute recompute inside one
transaction, replaying a batch (crash, restart, re-uploaded files) cannot add
a row or a count twice.
"""

from __future__ import annotations

import json
import os
import re
import time

import psycopg
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CKPT_ROOT = os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
CKPT = os.path.join(CKPT_ROOT, os.environ.get("CHECKPOINT_NAME", "events_v1"))
TRIGGER_SECONDS = os.environ.get("TRIGGER_SECONDS", "5")
MAX_FILES = os.environ.get("MAX_FILES_PER_TRIGGER")
SCHEMA_SQL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "schema.sql")

FIELDS = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
CSV_SCHEMA = ", ".join(f"{n} string" for n in FIELDS + ["ab_variant"])
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
c = F.col


def classify(raw):
    """raw: raw_line, file_path, landed_at -> one cleaned row per non-blank line."""
    parsed = F.from_csv(c("raw_line"), CSV_SCHEMA, {"mode": "PERMISSIVE"})
    d = raw.select("raw_line", "file_path", "landed_at", parsed.alias("_r"))
    d = d.select(
        "raw_line", "file_path", "landed_at", *[F.coalesce(c("_r." + n), F.lit("")).alias("f_" + n) for n in FIELDS]
    )

    kind = (
        F.when(c("raw_line").startswith("event_id,"), "header")
        .when(F.trim(c("raw_line")) == "", "blank")
        .otherwise("data")
    )
    # field count with quoted fields collapsed, so "Tema, Greater Accra" is one field
    nfields = F.size(F.split(F.regexp_replace(c("raw_line"), '"[^"]*"', "Q"), ","))

    t = F.trim(c("f_event_time"))
    ts = (
        F.when(t.rlike(r"^\d{13}$"), F.timestamp_millis(t.cast("bigint")))
        .when(t.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"), F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss")))
        .when(
            t.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00$"),
            F.try_to_timestamp(F.substring(t, 1, 19), F.lit("yyyy-MM-dd'T'HH:mm:ss")),
        )
        .when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"), F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm")))
    )

    et = F.lower(F.trim(c("f_event_type")))
    etype = (
        F.when(et.isin("view", "product_view", "page_view"), "view")
        .when(et.isin("add_to_cart", "cart_add", "addtocart"), "add_to_cart")
        .when(et.isin("purchase", "checkout"), "purchase")
    )

    ck = F.regexp_replace(F.regexp_replace(F.lower(F.trim(c("f_category"))), "&", "and"), r"\s+", " ")
    cat = (
        F.when(ck == "phones and accessories", "Phones and Accessories")
        .when(ck == "appliances", "Appliances")
        .when(ck == "fashion", "Fashion")
        .when(ck == "groceries", "Groceries")
    )

    praw = F.trim(c("f_unit_price"))
    had_ccy = praw.startswith("GHS")
    p1 = F.when(had_ccy, F.trim(F.substring(praw, 4, 1000))).otherwise(praw)
    had_comma = p1.contains(",")
    num = F.regexp_replace(p1, ",", "").try_cast("decimal(18,4)")
    cur = F.trim(c("f_currency"))
    price = (
        F.when(num.isNull(), F.lit(None).cast("decimal(14,2)"))
        .when(cur == "GHp", F.round(num / 100, 2).cast("decimal(14,2)"))
        .when(cur == "GHS", F.round(num, 2).cast("decimal(14,2)"))
    )
    q = F.trim(c("f_quantity")).try_cast("int")
    qty = F.when(q > 0, q)

    def nn(name):
        return F.when(F.trim(c(name)) == "", F.lit(None).cast("string")).otherwise(F.trim(c(name)))

    city = F.trim(F.regexp_replace(c("f_city"), ",.*$", ""))
    flags = F.concat_ws(
        ",",  # alphabetical, same order as the reference implementation
        F.when(cat.isNotNull() & (cat != c("f_category")), "category_respelled"),
        F.when(city != F.trim(c("f_city")), "city_suffix_removed"),
        F.when(price.isNotNull() & (cur == "GHp"), "price_from_pesewas"),
        F.when(price.isNotNull() & had_ccy, "price_had_currency_text"),
        F.when(price.isNotNull() & had_comma, "price_had_thousands_separator"),
        F.when(price.isNull(), "price_unusable"),
        F.when(F.trim(c("f_product_id")) == "", "product_id_missing"),
        F.when(qty.isNull(), "quantity_not_positive"),
        F.when(F.trim(c("f_session_id")) == "", "session_id_missing"),
    )

    reason = (
        F.when(nfields < len(FIELDS), "truncated_row")
        .when(F.trim(c("f_event_id")) == "", "missing_event_id")
        .when(ts.isNull(), "bad_event_time")
        .when(etype.isNull(), "unknown_event_type")
        .when(cat.isNull(), "unknown_category")
    )

    out = d.select(
        F.regexp_extract(c("file_path"), r"[^/]+$", 0).alias("source_file"),
        F.md5(c("raw_line")).alias("line_hash"),
        c("raw_line"),
        kind.alias("kind"),
        reason.alias("reason"),
        F.trim(c("f_event_id")).alias("event_id"),
        F.date_format(ts, TS_FMT).alias("event_time"),
        F.date_format(F.date_trunc("minute", ts), TS_FMT).alias("event_minute"),
        nn("f_session_id").alias("session_id"),
        nn("f_customer_id").alias("customer_id"),
        nn("f_product_id").alias("product_id"),
        cat.alias("category"),
        etype.alias("event_type"),
        qty.alias("quantity"),
        price.cast("string").alias("unit_price"),
        F.trim(c("f_device")).alias("device"),
        city.alias("city"),
        flags.alias("quality_flags"),
        F.md5(
            F.concat_ws(
                "|",
                F.coalesce(F.date_format(ts, TS_FMT), F.lit("")),
                F.coalesce(nn("f_session_id"), F.lit("")),
                F.coalesce(nn("f_customer_id"), F.lit("")),
                F.coalesce(nn("f_product_id"), F.lit("")),
                F.coalesce(cat, F.lit("")),
                F.coalesce(etype, F.lit("")),
                F.coalesce(qty.cast("string"), F.lit("")),
                F.coalesce(price.cast("string"), F.lit("")),
                F.trim(c("f_device")),
                city,
            )
        ).alias("payload_hash"),
        F.date_format(c("landed_at"), TS_FMT).alias("landed_at"),
    )
    out = out.filter(c("kind") != "blank")
    w = Window.partitionBy("source_file", "line_hash").orderBy(F.monotonically_increasing_id())
    return out.withColumn("occurrence", F.row_number().over(w))


EVENT_COLS = [
    "event_id",
    "event_time",
    "event_minute",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "device",
    "city",
    "quality_flags",
    "payload_hash",
    "source_file",
    "line_hash",
    "occurrence",
    "landed_at",
]

SQL_INSERT_EVENTS = f"""
INSERT INTO events ({", ".join(EVENT_COLS)})
SELECT DISTINCT ON (event_id) {", ".join(EVENT_COLS)} FROM stg_events
ORDER BY event_id, source_file, occurrence, line_hash
ON CONFLICT (event_id) DO NOTHING"""

SQL_DUPLICATES = """
INSERT INTO event_duplicates (source_file, line_hash, occurrence, event_id, same_payload)
SELECT s.source_file, s.line_hash, s.occurrence, s.event_id, s.payload_hash = e.payload_hash
FROM stg_events s JOIN events e USING (event_id)
WHERE NOT (s.source_file = e.source_file AND s.line_hash = e.line_hash
           AND s.occurrence = e.occurrence)
ON CONFLICT DO NOTHING"""

SQL_QUARANTINE = """
INSERT INTO quarantine (line_hash, occurrence, source_file, reason, raw_line, landed_at)
SELECT DISTINCT ON (line_hash, occurrence) line_hash, occurrence, source_file, reason, raw_line, landed_at
FROM stg_quarantine ORDER BY line_hash, occurrence, source_file
ON CONFLICT DO NOTHING"""

# absolute recompute of every minute the batch touched; idempotent by construction
# Scoreboard target and window are settings (defaults: table "scoreboard", 1-minute windows),
# so an aggregation change can be shipped as a new table without editing code (runbook, Drill 2).
SB_TABLE = os.environ.get("SCOREBOARD_TABLE", "scoreboard")
SB_MINUTES = int(os.environ.get("SCOREBOARD_WINDOW_MINUTES", "1"))
if not re.fullmatch(r"[a-z_][a-z0-9_]*", SB_TABLE) or SB_MINUTES < 1:
    raise SystemExit("SCOREBOARD_TABLE must be a plain lower-case identifier and the window at least 1 minute")
_BIN = f"date_bin(make_interval(mins => {SB_MINUTES}), %s, timestamptz '2000-01-01')"
# absolute recompute of every window the batch touched; idempotent by construction
SQL_SCOREBOARD = f"""
INSERT INTO {SB_TABLE} (window_start, category, event_type, event_count, updated_at)
SELECT k.w, k.category, k.event_type, count(*), clock_timestamp()
FROM (SELECT DISTINCT {_BIN % "event_time"} AS w, category, event_type FROM stg_events) k
JOIN events e ON e.event_time >= k.w AND e.event_time < k.w + make_interval(mins => {SB_MINUTES})
             AND e.category = k.category AND e.event_type = k.event_type
GROUP BY k.w, k.category, k.event_type
ON CONFLICT (window_start, category, event_type)
DO UPDATE SET event_count = EXCLUDED.event_count, updated_at = EXCLUDED.updated_at"""

SQL_AUDIT = """
INSERT INTO ingest_audit (source_file, batch_id, rows_total, rows_valid, rows_quarantined,
                          header_lines, landed_at, committed_at)
SELECT source_file, batch_id, rows_total, rows_valid, rows_quarantined, header_lines,
       landed_at, clock_timestamp() FROM stg_audit
ON CONFLICT (source_file) DO NOTHING"""


def process_batch(batch_df, batch_id):
    t0 = time.time()
    rows = classify(batch_df).collect()  # one Spark job per batch
    t_spark = time.time() - t0

    events, quarantined, audit = [], [], {}
    for r in rows:
        a = audit.setdefault(r.source_file, {"total": 0, "valid": 0, "quar": 0, "hdr": 0, "landed": r.landed_at})
        a["landed"] = min(a["landed"], r.landed_at)
        if r.kind == "header":
            a["hdr"] += 1
        elif r.reason is None:
            a["total"] += 1
            a["valid"] += 1
            events.append(tuple(getattr(r, k) for k in EVENT_COLS))
        else:
            a["total"] += 1
            a["quar"] += 1
            quarantined.append((r.source_file, r.line_hash, r.occurrence, r.reason, r.raw_line, r.landed_at))

    t1 = time.time()
    with psycopg.connect() as conn:  # PGHOST/PGUSER/PGPASSWORD... from the environment
        with conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE stg_events (LIKE events INCLUDING DEFAULTS) ON COMMIT DROP")
            cur.execute("CREATE TEMP TABLE stg_quarantine (LIKE quarantine INCLUDING DEFAULTS) ON COMMIT DROP")
            cur.execute("""CREATE TEMP TABLE stg_audit (source_file text, batch_id bigint,
                           rows_total int, rows_valid int, rows_quarantined int,
                           header_lines int, landed_at timestamptz) ON COMMIT DROP""")
            with cur.copy(f"COPY stg_events ({', '.join(EVENT_COLS)}) FROM STDIN") as cp:
                for e in events:
                    cp.write_row(e)
            with cur.copy(
                "COPY stg_quarantine (source_file, line_hash, occurrence, reason, raw_line, landed_at) FROM STDIN"
            ) as cp:
                for qrow in quarantined:
                    cp.write_row(qrow)
            with cur.copy("COPY stg_audit FROM STDIN") as cp:
                for f, a in audit.items():
                    cp.write_row((f, batch_id, a["total"], a["valid"], a["quar"], a["hdr"], a["landed"]))
            cur.execute(SQL_INSERT_EVENTS)
            new_events = cur.rowcount
            cur.execute(SQL_DUPLICATES)
            dup_logged = cur.rowcount
            cur.execute(SQL_QUARANTINE)
            cur.execute(SQL_SCOREBOARD)
            cur.execute(SQL_AUDIT)  # last: committed_at = just before COMMIT
    print(
        json.dumps(
            {
                "batch_id": batch_id,
                "files": len(audit),
                "rows": len(events) + len(quarantined),
                "valid": len(events),
                "new_events": new_events,
                "duplicates_logged": dup_logged,
                "quarantined": len(quarantined),
                "spark_s": round(t_spark, 2),
                "postgres_s": round(time.time() - t1, 2),
            }
        ),
        flush=True,
    )


def main():
    with psycopg.connect() as conn:
        conn.execute(open(SCHEMA_SQL, encoding="utf-8").read())
    spark = (
        SparkSession.builder.appName("kloudkart-live-events")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    reader = spark.readStream.format("text").option("pathGlobFilter", "events_*.csv")
    if MAX_FILES:
        reader = reader.option("maxFilesPerTrigger", MAX_FILES)
    raw = reader.load(LANDING).select(
        c("value").alias("raw_line"),
        c("_metadata.file_path").alias("file_path"),
        c("_metadata.file_modification_time").alias("landed_at"),
    )
    query = (
        raw.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CKPT)
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .start()
    )
    print(
        json.dumps({"started": True, "landing": LANDING, "checkpoint": CKPT, "trigger_s": TRIGGER_SECONDS}), flush=True
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
