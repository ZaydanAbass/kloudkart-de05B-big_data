# Kloud Kart live shopper activity (Lab 5B)

A streaming job that reads the web team's event files as they land, cleans them, and keeps a database table and a live scoreboard up to date within 30 seconds. Built for Nana Adjei.

## What we found (details and limits in the linked files)

Spark container 2 CPUs / 4 GB, Windows bind mounts, one machine.

- **Main stress case, 3× plus a flash sale on top (150 events/s):** the 30-second bar held in 4 of 4 runs, median 7.5 to 9.3 s, slowest file 13.8 s. It also holds at the normal feed (25/s) and at 3× (75/s): 0 files over 30 s in every one of those runs. At the normal feed the median is about 5 to 9 s and the worst file about 13 s.
- **The generator's own `--flash-sale` flag** (an extra check) does not raise the rate when `--rate` is set; it makes bigger files. Three runs held the bar, one with only 2 s to spare.
- **It holds up to about 300 events/s, is borderline at 600 and fails at 1,200** (three repeats each). One run of the flash-sale flag came within 2 s of the bar.
- **Spark is not justified on volume alone** (ADR-004): a plain Python process on one core handled 3,100 to 8,700 rows/s using about 36 MiB, against Spark's 1.2 to 1.5 GiB.
- **Nothing is counted twice** and nothing is lost: re-sent files, late files, a kill between batches and a kill mid-batch all reconcile exactly.
- **Not proven:** why repeat runs are slower than the first single ladder run; the bind-mount cost end to end; the simple design's freshness as a running service. See `latency_report.md` ("How much to trust these numbers").
- **Skipped:** the optional Kafka stretch task.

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
3. Start the job, the freshness alert and the housekeeping loop: `python run_all.py` (order is encoded there; `./run_all.ps1` just calls it; the job creates its own tables from `jobs/sql/schema.sql` on first start). Run it once: it starts a new copy of the job each time, and only one copy may run (see `runbook.md`).
4. Start the feed. The cohort is passed on the command line (`--cohort cohort_1`); the generator does **not** read it from `.env`.

**Look at the data.** The database is in the `db` container. Open a SQL prompt with `docker compose exec db sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'` (the user and database name come from `.env` inside the container; no password is typed or stored here). The live scoreboard is the `scoreboard` table. The Spark job's own page is on http://localhost:4043 while it runs, and alert emails are in Mailpit at http://localhost:8025.

**Stop.** Stop the job and its helpers with the steps in `runbook.md` ("Stop"); stop everything with `docker compose down`. Never add `-v`: it deletes the database volume.

Container limits are the supplied ones (Spark: 2 CPUs / 4 GB). Every speed number in the reports states them.

## Reproducing the speed tests

Run from the project folder with the stack and the job running. Each run uses a new cohort, so it brings new events.

```powershell
# one step of the load test (rate in events/s, one minute); add --flash-sale for the generator's own flag
python jobs/analysis/load_test.py --tag t1 --rates 300 --minutes 1 --out evidence/load_test_300_repeat_t1.md
python jobs/analysis/load_test.py --tag f1 --rates 75 --minutes 1 --flash-sale --out evidence/load_test_75_flashsale_f1.md
# plain-Python comparison on files already landed (inside the container)
docker compose exec spark python3 /opt/kloudkart/jobs/analysis/simple_design_bench.py /opt/kloudkart/checkpoints/bench_files 10
```

Before each repeat, run one housekeeping pass and wait 2 minutes (`docker compose exec spark python3 /opt/kloudkart/jobs/archive_processed.py --once`), so the folder is the same size each time. Results are summarised in `evidence/load_test_repeats.md`, `evidence/warm_repeats.md` and `evidence/flash_sale_runs.md`. The per-run result files are `evidence/load_test_300_repeat_t1..t3.md`, `load_test_600_repeat_s1..s3.md`, `load_test_1200_repeat_r1..r3.md`, `load_test_150_repeat_h1..h3.md`, `load_test_75_flashsale_f1..f3.md` and `load_test_75_plain_p1..p3.md`. **`evidence/load_test_results.md` is the first, single-run ladder. For 300, 600 and 1,200 events/s the repeats supersede it** (the ladder said 1,200 held; three repeats showed it failing), so quote the repeats. Runs are not byte-reproducible: each uses new cohort names (new event ids).

**Other load on the laptop.** The 5A Spark container (a notebook server, about 630 MiB of its 6 GiB) ran on the same machine throughout. Its CPU was spot-sampled, with these recorded readings: 0.0% during the clean run (`evidence/docker_stats_during_run2.txt`); 30 to 39% at samples during the first load ladder (`decisions/ADR-004-is-spark-justified.md`); 5 to 27% at samples between the repeat runs and 0% at others (`evidence/load_test_repeats.md`); 27% at the end of the warm repeat series (`evidence/warm_repeats.md`). These are spot samples, not a reading for every run, so they show the container was sometimes busy but cannot say how much it affected any single run.

## Things that surprised us

- Re-running the generator with the same cohort re-sends the **same event ids** with new timestamps. It is not new data. See `evidence/generator_rerun_same_ids.txt`.
- Emptying `landing/` restarts the generator's file numbers at 1.
- Only run the full check (`jobs/analysis/reconcile.py`) when `jobs/status.py` shows nothing waiting; otherwise it races the job.
- The housekeeping log may show `"failed": 50`. These are 50 files from the clean-rebuild test whose names already exist in the archive, so they cannot be moved. They are harmless (the archive holds the same files) and are documented in `improvement.md`.
- Run one copy of the job only; two copies race on the same tables (`runbook.md`).

## Layout

- `jobs/stream_events.py`: the streaming job.
- `jobs/sql/`: schema, scoreboard rebuild and check scripts.
- `jobs/freshness_alert.py`: the stale-data alert.
- `jobs/status.py`, `jobs/archive_processed.py`: one-screen health check and folder housekeeping.
- `jobs/analysis/`: independent plain-Python checks, profiling and the load test.
- `decisions/`: ADRs. `evidence/`: raw outputs kept as proof.

Supplied files (`docker-compose.yml`, `event_generator.py`, `.env.example`, `spark/Dockerfile`) are unchanged.

## Tested on

Container Python 3.10, Spark 4.1.3, psycopg 3.3.6 (pinned in `requirements.txt` and `spark/Dockerfile`), ruff 0.17.7. Host side (event generator, `load_test.py`, ruff): Python 3.15.2 on Windows 11 with Docker Desktop. Last full run: clean rebuild from the feed on 2026-12-17, reconcile ALL CHECKS PASSED (`evidence/clean_rebuild.txt`). Results commit: `56e97fe` (main after the third merged pull request).

