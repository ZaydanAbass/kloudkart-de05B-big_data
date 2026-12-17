#!/usr/bin/env python3
"""One-screen health check for the on-call person.

    docker compose exec spark python3 /opt/kloudkart/jobs/status.py

Prints whether the job and the alert watcher are running, how fresh the data
is, and whether the numbers agree with each other. Read-only. Connection
details come from the PG* environment variables.
"""

from __future__ import annotations

import os
import re
import subprocess
import time

import psycopg

LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
BAR_S = 30


def scoreboard_table() -> str:
    """The scoreboard table the running job writes to (its SCOREBOARD_TABLE setting), else the default."""
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as fh:
                if b"stream_events.py" not in fh.read():
                    continue
            with open(f"/proc/{pid}/environ", "rb") as fh:
                for item in fh.read().split(b"\0"):
                    if item.startswith(b"SCOREBOARD_TABLE="):
                        name = item.split(b"=", 1)[1].decode()
                        if re.fullmatch(r"[a-z_][a-z0-9_]*", name):
                            return name
        except OSError:
            continue
    return "scoreboard"


SB_TABLE = scoreboard_table()


def running(pattern: str) -> bool:
    out = subprocess.run(["ps", "-eo", "args"], capture_output=True, text=True).stdout
    return any(pattern in line and "ps -eo" not in line for line in out.splitlines())


def main():
    now = time.time()
    files = {}
    with os.scandir(LANDING) as it:
        for e in it:
            if e.name.startswith("events_") and e.name.endswith(".csv"):
                files[e.name] = e.stat().st_mtime
    with psycopg.connect(connect_timeout=5) as conn:
        done = {r[0] for r in conn.execute("SELECT source_file FROM ingest_audit")}
        last = conn.execute(
            "SELECT source_file, latency_seconds, committed_at, now() - committed_at FROM v_file_latency ORDER BY committed_at DESC LIMIT 1"
        ).fetchone()
        stats = conn.execute(
            "SELECT count(*), coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_seconds), 0), coalesce(max(latency_seconds), 0) "
            "FROM (SELECT latency_seconds FROM v_file_latency ORDER BY committed_at DESC LIMIT 50) t"
        ).fetchone()
        totals = conn.execute(
            "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM quarantine), "
            f"(SELECT count(*) FROM events) - (SELECT coalesce(sum(event_count), 0) FROM {SB_TABLE})"
        ).fetchone()
    pending = {n: t for n, t in files.items() if n not in done}
    oldest = now - min(pending.values()) if pending else 0.0
    newest = now - max(files.values()) if files else None

    job = running("stream_events.py")
    alert = running("freshness_alert.py")
    print(f"streaming job running : {'YES' if job else 'NO  <-- start it (runbook, Start)'}")
    print(f"alert watcher running : {'YES' if alert else 'NO  <-- start it (runbook, Start)'}")
    print(
        f"files in landing      : {len(files)}   waiting to be processed: {len(pending)}   oldest waiting: {oldest:.0f}s"
    )
    print(f"newest file landed    : {'none' if newest is None else f'{newest:.0f}s ago'}")
    if last:
        print(f"last commit           : {last[0]} latency {last[1]}s, {last[3].total_seconds():.0f}s ago")
    print(f"last 50 files latency : p95 {stats[1]:.1f}s, max {stats[2]:.1f}s (bar {BAR_S}s)")
    print(
        f"events {totals[0]}   quarantined rows {totals[1]}   scoreboard-vs-events mismatches {totals[2]} (must be 0)"
    )
    if not job:
        verdict = "DOWN: the job is not running"
    elif oldest > BAR_S:
        verdict = "STUCK OR SLOW: a file has waited over 30 s (see runbook, 'Freshness alert fired')"
    elif totals[2] != 0:
        verdict = "INCONSISTENT: scoreboard and events disagree (see runbook)"
    else:
        verdict = "HEALTHY"
    print(f"VERDICT               : {verdict}")


if __name__ == "__main__":
    main()
