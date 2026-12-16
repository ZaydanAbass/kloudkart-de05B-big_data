# Latency report: file landed to rows queryable

**Question:** does a file's data become queryable within 30 seconds of the file landing, on the normal feed?
**Answer: yes, at the normal volume.** 164 of 164 files in the clean window were queryable within 13.1 seconds; the median was 4.7 seconds. The bar was broken only on purpose, during the alert test (below).

## Machine and settings (every number below was measured on this)

| Item | Value |
|---|---|
| Spark container | pinned by compose: 2 CPUs, 4 GB memory limit, driver memory 2 GB, Spark 4.1.3 in local mode with 2 threads |
| PostgreSQL container | postgres:16, no container limit; shared_buffers 256 MB |
| Host | Windows 11 Pro; Docker Desktop (WSL2 VM showing 8 CPUs and 15.6 GB); the landing and checkpoint folders are **Windows bind mounts** |
| Job | `jobs/stream_events.py`, trigger every 5 seconds, one PostgreSQL transaction per batch |
| Feed | `event_generator.py --cohort cohort_1 --minutes 14`, default pace (one file about every 3 s, 40-120 rows, about 25 events per second measured) |
| Run | 2026-12-16, 20:15 to 20:29 UTC |

## How it is measured

`latency = ingest_audit.committed_at - ingest_audit.landed_at`, per file (view `v_file_latency`).
- `landed_at` is the file's modification time as the Spark container sees it (the generator renames a finished file into place, so this is the moment it became visible).
- `committed_at` is set by the last statement of the batch's transaction, a few milliseconds before COMMIT. After the COMMIT every row of the file, the scoreboard cells and the audit row are visible together. The gap between that statement and the commit is not measured separately; it is a single insert's worth of time.
- Host and containers share one clock; the difference was under 1.2 seconds on a spot check (container 20:07:11, host 20:07:12.1), which is small against 4.7 s and 13.1 s but is a limit on the sub-second digits.
- A file's rows all become visible at once, so per-file time is per-row time.

## Results

| Window | Files | Rows | Mean s | p50 s | p95 s | p99 s | Max s | Over 30 s |
|---|---|---|---|---|---|---|---|---|
| **Clean** (landed 20:14:50 to 20:23:20) | 164 | 12,854 | 4.83 | 4.70 | 7.13 | 10.22 | **13.10** | **0** |
| Incident (job frozen 20:23:23 to 20:26:50, on purpose) | 70 | 5,458 | 112.7 | n/a | n/a | n/a | 216.50 | 62 |
| After recovery (landed from 20:26:50) | 18 | 1,369 | 5.55 | n/a | n/a | n/a | 8.75 | 0 |

(`evidence/latency_run2_queries.txt`.) Inside a batch the job spent about 1.2-1.4 s in Spark and 0.03-0.04 s in PostgreSQL (`spark_s`, `postgres_s` in the job log). The rest of the 4.7 s median is the wait for the next 5-second trigger (0-5 s, mean 2.5 s) plus Spark's job start-up. Container use at the normal rate: Spark container 14.6% CPU (of one core) and 1.48 GiB of its 4 GiB, one sample (`evidence/docker_stats_during_run2.txt`).

## Predictions against result (`predictions_latency.md`, written before the run)

| Item | Predicted | Measured | |
|---|---|---|---|
| Median | 3-8 s | 4.70 s | in range |
| p95 | under 12 s | 7.13 s | in range |
| Max | under 20 s | 13.10 s | in range |
| 30 s holds at normal volume | yes | yes | in range |
| Bind mount is the likely cause if slow | risk named | not slow | not tested separately |

## What this does not show

- **Bind mount versus Docker volume:** not compared. The 4.7 s median shows the bind mount is not the problem at this volume; whether a Docker volume would be faster was not measured.
- **Cold start:** the first batch after a start takes longer (16.7 s of Spark time for a 60-file backlog on the first start; 8.6 s for a 14-file batch after a restart). A job that has just started catches up before it is fresh; the alert allows for it (two checks in a row).
- **The first 0-5 seconds** of the median is the trigger interval, a setting, not a cost. A 2-second trigger would cut the median by about 1.5 s; it was not tried.
- The 5A Spark container was also running on the same machine. It was idle (0.0% CPU) at the first sample during this run, and at about 39% CPU at one sample during the load test (`ADR-004`); a possible, unmeasured disturbance for the load-test numbers only.
- **Latency creeps up as files pile up in the folder.** Same feed, same 25 events/s: median 4.7 s with under 280 files in the folder (this report), **11.7 s (p95 15.6 s, max 16.7 s) with 765 files** (`evidence/load_test_first_attempt_large_folder.md`; per-batch work stayed 1.3-1.4 s, the trigger cycle grew from about 5.7 s to 8.1 s). A normal day is about 29,000 files, so without housekeeping the 30 s bar would be lost a few hours into a day (estimate from two points, not measured to the failure). The bar held in this report because the run was short and the folder small. This needs fixing before going live; see ADR-004.
- Higher volumes: ADR-004.
