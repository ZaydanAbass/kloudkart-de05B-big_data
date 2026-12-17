"""Reconcile the database against the raw feed files, row by row.

    docker compose exec spark python3 /opt/kloudkart/jobs/analysis/reconcile.py /opt/kloudkart/landing

Independent of the Spark job: the expected result is computed here from the
files with the plain-Python rules in feed_rules.py. Only files the job has
already committed (rows in ingest_audit) are checked. Connection details come
from the PG* environment variables. Exit code 1 if anything differs.
"""

from __future__ import annotations

import collections
import datetime as dt
import hashlib
import os
import sys

import psycopg

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import feed_rules as fr  # noqa: E402

SB_TABLE = os.environ.get("SCOREBOARD_TABLE", "scoreboard")  # which scoreboard to check
SB_MINUTES = int(os.environ.get("SCOREBOARD_WINDOW_MINUTES", "1"))
folders = sys.argv[1:]  # the landing folder, plus any archive folders processed files were moved to
fails = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""))
    if not ok:
        fails.append(name)


with psycopg.connect() as conn:
    batch_of = dict(conn.execute("SELECT source_file, batch_id FROM ingest_audit").fetchall())
    audit = {
        r[0]: r[1:]
        for r in conn.execute(
            "SELECT source_file, rows_total, rows_valid, rows_quarantined, header_lines FROM ingest_audit"
        )
    }
    db_events = {
        r[0]: r
        for r in conn.execute(
            "SELECT event_id, event_time, category, event_type, quantity, unit_price, session_id, "
            "customer_id, product_id, device, city, quality_flags, source_file FROM events"
        )
    }
    db_quar = {(r[0], r[1]): r[2] for r in conn.execute("SELECT line_hash, occurrence, reason FROM quarantine")}
    db_dups = conn.execute("SELECT count(*), count(*) FILTER (WHERE NOT same_payload) FROM event_duplicates").fetchone()
    db_score = {
        (r[0], r[1], r[2]): r[3]
        for r in conn.execute(f"SELECT window_start, category, event_type, event_count FROM {SB_TABLE}")
    }
    mismatch_view = (
        conn.execute("SELECT count(*) FROM v_scoreboard_vs_events").fetchone()[0] if SB_TABLE == "scoreboard" else 0
    )

on_disk = {n for d in folders for n in os.listdir(d) if n.startswith("events_") and n.endswith(".csv")}
missing = sorted(on_disk - set(audit))
check(
    "every file on disk was ingested (none skipped, or removed before it was read)",
    not missing,
    f"{len(missing)} not in ingest_audit, e.g. {missing[:3]}" if missing else f"{len(on_disk)} files",
)

exp_audit, exp_quar, valid = {}, {}, []
for name in sorted(audit):
    path = next((p for p in (os.path.join(d, name) for d in folders) if os.path.exists(p)), None)
    if path is None:
        raise SystemExit(f"file {name} is in ingest_audit but not in any of {folders}")
    seen = collections.Counter()
    tot = val = qn = 0
    hdr = 0
    for line in open(path, newline="", encoding="utf-8", errors="replace").read().splitlines():
        if line.startswith("event_id,"):
            hdr += 1
            continue
        if not line.strip():
            continue
        h = hashlib.md5(line.encode("utf-8")).hexdigest()
        seen[h] += 1
        kind, res = fr.classify(line)
        tot += 1
        if kind == "valid":
            val += 1
            valid.append((name, seen[h], h, res))
        else:
            qn += 1
            exp_quar[(h, seen[h])] = res  # keyed by row content: a re-sent bad row is one row
    exp_audit[name] = (tot, val, qn, hdr)

check(
    "per-file row accounting (total, valid, quarantined, headers)",
    exp_audit == audit,
    f"{len(audit)} files, {sum(v[0] for v in exp_audit.values())} data rows",
)
check("rows_total = valid + quarantined for every file", all(t == v + q for t, v, q, _ in audit.values()))

check(
    "quarantine rows identical (row content, reason)",
    exp_quar == db_quar,
    f"expected {len(exp_quar)}, database {len(db_quar)}",
)

first = {}
# first-seen = arrival order: the batch that committed the file first, then file name
for name, occ, h, res in sorted(valid, key=lambda x: (batch_of[x[0]], x[0], x[1], x[2])):
    first.setdefault(res["event_id"], (name, res))
check("same set of event_ids", set(first) == set(db_events), f"expected {len(first)}, database {len(db_events)}")

bad = []
for eid, (name, e) in first.items():
    d = db_events.get(eid)
    if d is None:
        continue
    exp = (
        e["event_time"],
        e["category"],
        e["event_type"],
        e["quantity"],
        e["unit_price"],
        e["session_id"],
        e["customer_id"],
        e["product_id"],
        e["device"],
        e["city"],
        ",".join(e["flags"]),
        name,
    )
    if tuple(d[1:]) != exp:
        bad.append(eid)
check(
    "every event identical field by field (first-seen row wins)",
    not bad,
    f"{len(bad)} differ, e.g. {bad[:3]}" if bad else f"{len(first)} events",
)

dup_rows = len(valid) - len(first)
exp_conflict = 0
by_id = collections.defaultdict(list)
for name, occ, h, res in valid:
    by_id[res["event_id"]].append(res)
for rs in by_id.values():
    for other in rs[1:]:
        k = (
            "event_time",
            "session_id",
            "customer_id",
            "product_id",
            "category",
            "event_type",
            "quantity",
            "unit_price",
            "device",
            "city",
        )
        if any(other[x] != rs[0][x] for x in k):
            exp_conflict += 1
check(
    "duplicate rows logged = valid rows - distinct events",
    db_dups[0] == dup_rows,
    f"expected {dup_rows}, database {db_dups[0]}",
)
print(
    f"INFO  re-used ids with different content: database {db_dups[1]}, reference {exp_conflict}"
    " (reference compares to the first row in file order, the database to the stored row)"
)

exp_score = collections.Counter()
for eid, (name, e) in first.items():
    step = SB_MINUTES * 60  # same bins as PostgreSQL date_bin with origin 2000-01-01 00:00 UTC
    secs = int(e["event_time"].timestamp()) - 946684800
    m = dt.datetime.fromtimestamp(946684800 + (secs // step) * step, dt.timezone.utc)  # noqa: UP017
    exp_score[(m, e["category"], e["event_type"])] += 1
check(
    "scoreboard identical to counts recomputed from the files",
    dict(exp_score) == db_score,
    f"{len(exp_score)} minute/category/type cells, {sum(exp_score.values())} events",
)
check("scoreboard totals = events totals per type (v_scoreboard_vs_events empty)", mismatch_view == 0)

exp_rev = sum(
    (
        e["quantity"] * e["unit_price"]
        for _, e in first.values()
        if e["event_type"] == "purchase" and e["quantity"] and e["unit_price"] is not None
    ),
    0,
)
with psycopg.connect() as conn:
    db_rev, db_p = conn.execute(
        "SELECT coalesce(sum(quantity*unit_price),0), count(*) FROM events WHERE event_type='purchase'"
    ).fetchone()
exp_p = sum(1 for _, e in first.values() if e["event_type"] == "purchase")
check(
    "purchase count and revenue match",
    db_p == exp_p and db_rev == exp_rev,
    f"purchases {db_p} vs {exp_p}; revenue GHS {db_rev} vs {exp_rev}",
)

print("RESULT: " + ("ALL CHECKS PASSED" if not fails else f"{len(fails)} CHECK(S) FAILED"))
sys.exit(1 if fails else 0)
