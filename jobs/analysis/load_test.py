"""Load test: step the generator's --rate up and record, per step, the rate asked
for, the rate achieved, and landed-to-queryable time. Run from the project root
on the host, with the stack and the streaming job already running:

    python jobs/analysis/load_test.py --tag a --rates 30,60,100,200,400,800 --minutes 1

Each step uses a new cohort name (load_<rate>_<tag>) so every step brings NEW
event_ids; reusing a cohort re-sends old ids (see evidence/generator_rerun_same_ids.txt).
A step passes only if its slowest file is under the bar (not just the 95th percentile).
The default --tag is the clock time, so each run uses new cohort names and therefore new
event ids: two runs are never byte-identical, and the competing load on the machine
(for example another container) is only spot-sampled by hand, not recorded per run (see README).
Only the standard library is used; the database is read through
`docker compose exec db psql`, no password is handled here.
Stops early when freshness breaks (slowest file over the bar) or the job cannot drain.
"""

from __future__ import annotations

import argparse
import collections
import glob
import os
import re
import shutil
import subprocess
import sys
import time

ap = argparse.ArgumentParser()
ap.add_argument("--rates", default="30,60,100,200,400,800")
ap.add_argument("--minutes", type=float, default=1.0)
ap.add_argument("--tag", default=time.strftime("%H%M%S"))
ap.add_argument("--landing", default="landing")
ap.add_argument("--bar", type=float, default=30.0)
ap.add_argument("--drain-timeout", type=float, default=180.0)
ap.add_argument(
    "--out",
    default=None,
    help="result file (default evidence/load_test_<tag>.md, so a run never overwrites committed evidence)",
)
ap.add_argument(
    "--archive-dir",
    default="loadtest_archive",
    help="processed files of each step are moved here so the folder the job watches stays small",
)
ap.add_argument(
    "--flash-sale",
    action="store_true",
    help="pass the generator's own --flash-sale flag (it roughly doubles the traffic) on top of --rates",
)
a = ap.parse_args()
if a.out is None:
    a.out = f"evidence/load_test_{a.tag}.md"

# one row of the per-step statistics query below
Stats = collections.namedtuple("Stats", "files rows p50 p95 mx")


def psql(sql, attempts=3):
    """Run SQL in the db container; retry a transient failure instead of aborting the whole ladder."""
    for attempt in range(1, attempts + 1):
        try:
            r = subprocess.run(
                [
                    "docker",
                    "compose",
                    "exec",
                    "-T",
                    "db",
                    "sh",
                    "-c",
                    'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F "|"',
                ],
                input=sql,
                capture_output=True,
                text=True,
                check=True,
            )
            return [line.split("|") for line in r.stdout.strip().splitlines() if line]
        except subprocess.CalledProcessError:
            if attempt == attempts:
                raise
            time.sleep(2)


def seq_of(path):
    """Sequence number of events_<seq>_<time>.csv, or None for any other file (a stray file is skipped, not a crash)."""
    m = re.match(r"events_(\d+)_", os.path.basename(path))
    return int(m.group(1)) if m else None


def max_seq():
    seqs = [s for s in (seq_of(f) for f in glob.glob(os.path.join(a.landing, "events_*.csv"))) if s is not None]
    return max(seqs) if seqs else 0


def step_files(first):
    """Files of this step: sequence number >= first (the generator may skip a number)."""
    return [
        f for f in glob.glob(os.path.join(a.landing, "events_*.csv")) if seq_of(f) is not None and seq_of(f) >= first
    ]


def fmt_cell(x):
    """One table cell: floats to one decimal (so every file formats the same), everything else as text."""
    return f"{x:.1f}" if isinstance(x, float) and x == x else str(x)


rows_out = []
print(f"tag {a.tag}, {a.minutes:g} min per step, bar {a.bar:g}s", flush=True)
for rate in [float(x) for x in a.rates.split(",")]:
    first = max_seq() + 1
    in_folder = len(glob.glob(os.path.join(a.landing, "events_*.csv")))
    t0 = time.time()
    p = subprocess.run(
        [
            sys.executable,
            "event_generator.py",
            "--cohort",
            f"load_{int(rate)}_{a.tag}",
            "--out",
            a.landing,
            "--minutes",
            str(a.minutes),
            "--rate",
            str(rate),
        ]
        + (["--flash-sale"] if a.flash_sale else []),
        capture_output=True,
        text=True,
    )
    gen_s = time.time() - t0
    m = re.search(r"achieved ([\d,]+) events/s", p.stdout)
    achieved = float(m.group(1).replace(",", "")) if m else float("nan")
    n_files = len(step_files(first))
    # select this step's files by landing time (sequence numbers restart when the folder is emptied)
    since = f"to_timestamp({t0 - 1})"
    # wait for the job to commit every file of this step
    drained, waited = False, 0.0
    while waited <= a.drain_timeout:
        done = int(psql(f"SELECT count(*) FROM ingest_audit WHERE landed_at >= {since}")[0][0])
        if done >= n_files:
            drained = True
            break
        time.sleep(5)
        waited = time.time() - t0 - gen_s
    stats = psql(f"""SELECT count(*), coalesce(sum(rows_total),0),
        round(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_seconds)::numeric,1),
        round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_seconds)::numeric,1),
        max(latency_seconds)
        FROM ingest_audit a JOIN v_file_latency l USING (source_file) WHERE a.landed_at >= {since}""")[0]
    # stats follows the SELECT list above: count, sum(rows_total), p50, p95, max
    st = Stats(*stats)
    files, rows, p50, p95, mx = st.files, st.rows, st.p50, st.p95, st.mx
    # rows committed over the whole step window: generation time plus the wait for the job to drain
    window_s = gen_s + waited
    processed_rate = float(rows or 0) / window_s if window_s else float("nan")
    # the bar is held only if the slowest file is under it (not just the 95th percentile)
    ok = drained and mx not in ("", None) and float(mx) <= a.bar
    if drained:
        os.makedirs(a.archive_dir, exist_ok=True)
        for f in step_files(first):
            shutil.move(f, os.path.join(a.archive_dir, os.path.basename(f)))
    rows_out.append(
        (rate, achieved, in_folder, n_files, rows, processed_rate, p50, p95, mx, round(waited), drained, ok)
    )
    print(
        f"asked {rate:g}/s  achieved {achieved:g}/s  files {n_files}  rows {rows}  "
        f"p50 {p50}s p95 {p95}s max {mx}s  drain wait {waited:.0f}s  drained={drained}  within bar={ok}",
        flush=True,
    )
    if not ok or achieved < 0.9 * rate:
        print("stopping: freshness bar broken, job did not drain, or generator below 90% of target", flush=True)
        break

with open(a.out, "w", encoding="utf-8") as fh:
    fh.write(f"# Load test results (tag {a.tag}, {a.minutes:g} min per step, bar {a.bar:g} s)\n\n")
    fh.write(
        "| asked/s | achieved/s | files already in folder | step files | rows | rows per s over generation plus drain | p50 s | p95 s | max s | drain wait s | drained | within bar |\n"
    )
    fh.write("|---|---|---|---|---|---|---|---|---|---|---|---|\n")
    for r in rows_out:
        fh.write("| " + " | ".join(fmt_cell(x) for x in r) + " |\n")
print("written", a.out)
