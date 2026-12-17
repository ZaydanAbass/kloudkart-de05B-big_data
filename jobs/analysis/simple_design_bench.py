"""Benchmark the simpler design: one plain-Python process, no Spark.

    docker compose exec spark python3 /opt/kloudkart/jobs/analysis/simple_design_bench.py \
        /opt/kloudkart/checkpoints/bench_files 4

It reads files that already landed, cleans every row with the same rules as the
Spark job (feed_rules.py), and writes them to PostgreSQL the same idempotent way
(COPY into a staging table, INSERT ... ON CONFLICT DO NOTHING), one transaction
per N files. The target is a TEMPORARY table that disappears when the script
ends, so nothing in the real tables changes. Reports rows per second on ONE core.
Connection details come from the PG* environment variables.
"""

from __future__ import annotations

import glob
import os
import sys
import time

import psycopg

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import feed_rules as fr  # noqa: E402

folder = sys.argv[1]
per_txn = int(sys.argv[2]) if len(sys.argv) > 2 else 1
files = sorted(glob.glob(os.path.join(folder, "events_*.csv")))
COLS = "event_id, event_time, category, event_type, quantity, unit_price, session_id, customer_id, product_id, device, city, quality_flags"

t_clean = t_db = 0.0
rows = new_rows = 0
t_all = time.perf_counter()
with psycopg.connect() as conn:
    conn.execute("""CREATE TEMP TABLE bench_events (event_id text PRIMARY KEY, event_time timestamptz,
        category text, event_type text, quantity int, unit_price numeric(14,2), session_id text,
        customer_id text, product_id text, device text, city text, quality_flags text)""")
    conn.commit()
    for i in range(0, len(files), per_txn):
        t0 = time.perf_counter()
        batch = []
        for f in files[i : i + per_txn]:
            for line in fr.iter_file_rows(f):
                rows += 1
                kind, r = fr.classify(line)
                if kind == "valid":
                    batch.append(
                        (
                            r["event_id"],
                            r["event_time"],
                            r["category"],
                            r["event_type"],
                            r["quantity"],
                            r["unit_price"],
                            r["session_id"],
                            r["customer_id"],
                            r["product_id"],
                            r["device"],
                            r["city"],
                            ",".join(r["flags"]),
                        )
                    )
        t1 = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE stg (LIKE bench_events) ON COMMIT DROP")
            with cur.copy(f"COPY stg ({COLS}) FROM STDIN") as cp:
                for b in batch:
                    cp.write_row(b)
            cur.execute(
                f"INSERT INTO bench_events ({COLS}) SELECT DISTINCT ON (event_id) {COLS} FROM stg ORDER BY event_id ON CONFLICT DO NOTHING"
            )
            new_rows += cur.rowcount
        conn.commit()
        t_clean += t1 - t0
        t_db += time.perf_counter() - t1
total = time.perf_counter() - t_all
print(f"files {len(files)}  rows {rows}  new events {new_rows}  files per transaction {per_txn}")
print(f"clean {t_clean:.2f}s  database {t_db:.2f}s  total {total:.2f}s")
print(f"single process, one core: {rows / total:,.0f} rows/s overall ({rows / t_clean:,.0f} rows/s cleaning only)")
try:
    import resource

    # Linux reports ru_maxrss in kilobytes: the most memory the process held at any moment.
    print(f"peak memory of this process: {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:,.0f} MiB")
except ImportError:
    pass
