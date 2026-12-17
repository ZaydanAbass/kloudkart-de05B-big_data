# Kloud Kart live shopper activity (Lab 5B)

A streaming job that reads the web team's event files as they land, cleans them, and keeps a database table and a live scoreboard up to date within 30 seconds. Built for Nana Adjei.

## Where to start

| Question | File |
|---|---|
| What is wrong with the feed? | [data_findings.md](data_findings.md) |
| Why was it built this way? | [decisions/](decisions/) (ADR-001 to ADR-004) |
| How fast is it? | [latency_report.md](latency_report.md) |
| How do I know when it is stale? | [freshness_alert.md](freshness_alert.md) |
| How do I run, check, recover it? | [runbook.md](runbook.md) |
| What went wrong in the drill? | [postmortem.md](postmortem.md) |
| Improvement beyond the brief | [improvement.md](improvement.md) |
| Summary for the client | [memo_to_nana.md](memo_to_nana.md) |
| Proof behind every number | [evidence/](evidence/) |

## Setup

1. Copy `.env.example` to `.env` and fill it in. `.env` is never committed. It needs the database user, password and database name. Passwords are read from the environment only; none appears in code or docs.
2. Build and start the containers: `docker compose up -d --build`.
3. Start the job, the freshness alert and the housekeeping loop: `./run_all.ps1` (order is encoded there; the job creates its own tables from `jobs/sql/schema.sql` on first start).
4. Start the feed. The cohort is passed on the command line (`--cohort cohort_1`); the generator does **not** read it from `.env`.

Container limits are the supplied ones (Spark: 2 CPUs / 4 GB). Every speed number in the reports states them.

## Things that surprised us

- Re-running the generator with the same cohort re-sends the **same event ids** with new timestamps. It is not new data. See `evidence/generator_rerun_same_ids.txt`.
- Emptying `landing/` restarts the generator's file numbers at 1.
- Only run the full check (`jobs/analysis/reconcile.py`) when `jobs/status.py` shows nothing waiting; otherwise it races the job.

## Layout

- `jobs/stream_events.py`: the streaming job.
- `jobs/sql/`: schema, scoreboard rebuild and check scripts.
- `jobs/freshness_alert.py`: the stale-data alert.
- `jobs/status.py`, `jobs/archive_processed.py`: one-screen health check and folder housekeeping.
- `jobs/analysis/`: independent plain-Python checks, profiling and the load test.
- `decisions/`: ADRs. `evidence/`: raw outputs kept as proof.

Supplied files (`docker-compose.yml`, `event_generator.py`, `.env.example`, `spark/Dockerfile`) are unchanged.

## Tested on

Container Python 3.10, Spark 4.1.3, psycopg 3.3.6 (pinned in `requirements.txt` and `spark/Dockerfile`), ruff 0.17.7. Last full run: clean rebuild from the feed on 2026-12-17, reconcile ALL CHECKS PASSED (`evidence/clean_rebuild.txt`). Results commit: see `git log -1` of the branch merged to main (SHA to be filled in after the merge).

