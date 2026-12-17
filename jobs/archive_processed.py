#!/usr/bin/env python3
"""Landing-folder housekeeping: move files the database has already committed
out of the folder the streaming job watches. Nothing is ever deleted.

    docker compose exec -d spark python3 /opt/kloudkart/jobs/archive_processed.py
    python3 archive_processed.py --once        # one pass, then exit

Why: Spark lists the whole landing folder on every trigger, so latency grows
with the number of files in it (ADR-004: median 4.7 s with under 280 files,
11.7 s with 765). A normal day is about 29,000 files.

A file is moved only when ALL of these hold:
  - it is in ingest_audit (its rows are committed), so it can never be lost;
  - it is older than MIN_AGE_S (default 120 s), clear of any in-progress listing;
  - it is not one of the newest KEEP_NEWEST files (default 100). The generator
    numbers new files from the highest number it finds in the folder, so the
    newest files must stay, and they are also the files a short --replay re-sends.
Archived files go to ARCHIVE_DIR (default <checkpoints>/archive). To re-send an
older afternoon, replay from the archive:
    python event_generator.py --replay ./checkpoints/archive --out ./landing
Connection details for PostgreSQL come from the PG* environment variables.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import time

import psycopg

LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
ARCHIVE = os.environ.get(
    "ARCHIVE_DIR", os.path.join(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"), "archive")
)
MIN_AGE_S = float(os.environ.get("ARCHIVE_MIN_AGE_S", "120"))
KEEP_NEWEST = int(os.environ.get("ARCHIVE_KEEP_NEWEST", "100"))
EVERY_S = float(os.environ.get("ARCHIVE_EVERY_S", "60"))


def one_pass() -> dict:
    files = []
    with os.scandir(LANDING) as it:
        for e in it:
            if e.name.startswith("events_") and e.name.endswith(".csv"):
                files.append((e.stat().st_mtime, e.name))
    files.sort()
    candidates = files[: max(0, len(files) - KEEP_NEWEST)]
    now = time.time()
    candidates = [(t, n) for t, n in candidates if now - t >= MIN_AGE_S]
    if not candidates:
        return {"in_folder": len(files), "moved": 0, "kept_uncommitted": 0}
    with psycopg.connect(connect_timeout=5) as conn:
        done = {r[0] for r in conn.execute("SELECT source_file FROM ingest_audit")}
    os.makedirs(ARCHIVE, exist_ok=True)
    moved = skipped = failed = 0
    for _, name in candidates:
        if name not in done:
            skipped += 1
            continue
        try:
            shutil.move(os.path.join(LANDING, name), os.path.join(ARCHIVE, name))
            moved += 1
        except OSError:
            # One file that cannot be moved (for example, a file of the same name is
            # already in the archive) must not stop the rest of the pass. It stays
            # in the landing folder and is counted so someone can look.
            failed += 1
    return {"in_folder": len(files) - moved, "moved": moved, "kept_uncommitted": skipped, "failed": failed}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()
    while True:
        try:
            res = one_pass()
        except Exception as exc:  # never stop the loop for a transient error
            res = {"error": str(exc)[:120]}
        print(json.dumps({"t": time.strftime("%H:%M:%S"), **res}), flush=True)
        if args.once:
            return
        time.sleep(EVERY_S)


if __name__ == "__main__":
    main()
