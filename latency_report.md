# Latency report: file landed to rows queryable

**Question:** does a file's data become queryable within 30 seconds of the file landing, on the normal feed?
**Answer: yes, at the normal volume.** 164 of 164 files in the clean window were queryable within 13.1 seconds; the median was 4.7 seconds. Three repeat runs (below) gave medians of 5.7, 7.5 and 8.6 s and a worst file of 12.8 s, so the honest summary is **a median of about 5 to 9 seconds, worst file about 13 seconds, 0 files over 30 s in 464 files across four runs**. The bar was broken only on purpose, during the alert test (below).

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

(`evidence/latency_run2_queries.txt`.) Inside a batch the job spent about 1.2-1.4 s in Spark and 0.03-0.04 s in PostgreSQL (`spark_s`, `postgres_s` in the job log). **These timers are measured inside the batch function and leave out the file listing and planning that happen before it**; the Spark UI (`evidence/spark_ui_batch23.md`) showed they undercount a large batch (about 36 s whole batch against 21 s logged). For warm batches the UI shows two queries per batch with a median of 1.4 s each (`evidence/warm_repeats.md`). The rest of the median is the wait for the next 5-second trigger (0-5 s, mean 2.5 s) plus listing, planning and job start-up; I did not split those. Container use at the normal rate: Spark container 14.6% CPU (of one core) and 1.48 GiB of its 4 GiB, one sample (`evidence/docker_stats_during_run2.txt`).

### Repeat runs (`evidence/warm_repeats.md`, 2026-12-17)

Same feed pace, a new cohort each time, job already warm, folder cut to 150 files before each run, 100 files per run.

| Run | p50 s | p95 s | Max s | Over 30 s |
|---|---|---|---|---|
| Original (164 files) | 4.70 | 7.13 | 13.10 | 0 |
| Repeat 1 | 5.72 | 8.00 | 8.38 | 0 |
| Repeat 2 | 7.52 | 11.31 | 12.83 | 0 |
| Repeat 3 | 8.56 | 10.85 | 11.62 | 0 |

The median moved between runs by almost a factor of two and rose across the three repeats; I do not know why (the 5A container was running and I did not sample it per run). The 30 s bar held in every run.

## How much to trust these numbers

| Number | Evidence | Trust |
|---|---|---|
| 30 s bar holds at the normal feed | four runs, 464 files, worst 13.1 s | high |
| Median 4.7 s | first run only; repeats gave 5.7-8.6 s | use "about 5 to 9 s" |
| Spark and PostgreSQL time inside a batch | job timers, which exclude listing | a lower bound only |
| Bar holds up to about 300 events/s | three repeats, max 17-19 s | medium (one machine, three runs) |
| **Main stress case: bar holds at 3x with a flash sale on top (150 events/s)** | four runs, slowest file 10.7 to 13.8 s, median 7.5 to 9.3 s (ADR-004, "Headline") | medium-high |
| Bar holds at 3x (75/s) | four runs, slowest 10.4 to 16.0 s; every scenario is in the ADR-004 table | medium-high |
| Bar holds at 3x with the generator's flash-sale flag | three runs, max 13.6, 13.6, 27.9 s (`evidence/flash_sale_runs.md`) | held, but one run had only 2 s to spare |
| 600 events/s borderline, 1,200 fails | three repeats each | medium; the earlier single ladder run said 1,200 held, and was optimistic |
| Folder growth raises latency | 4.7, 11.7, 12.0 s at 280, 765, 850 files | direction yes; the size and "hours until the bar is lost" no |
| Housekeeping 12.0 to 7.7 s | one run each, not identical conditions | direction only |

## Predictions against result (`predictions_latency.md`, written before the run)

| Item | Predicted | Measured | |
|---|---|---|---|
| Median | 3-8 s | 4.70 s | in range |
| p95 | under 12 s | 7.13 s | in range |
| Max | under 20 s | 13.10 s | in range |
| 30 s holds at normal volume | yes | yes | in range |
| Bind mount is the likely cause if slow | risk named | latency not slow at 25/s; the filesystem itself is 100-200 times slower than container disk | micro-benchmark only, not end to end |

## What this does not show

- **Bind mount versus Docker volume, end to end:** not run, because the supplied compose file mounts the landing folder as a bind mount and I did not change it. A filesystem micro-benchmark (`evidence/bind_mount_vs_container_disk.md`) shows stat and read of 1,000 small files about 200 and 100 times slower on the bind mount than on the container's disk (1.5 s against 7 ms; 3.3 s against 33 ms). How much of the 5-9 s median that would remove is not measured.
- **Cold start:** the first batch after a start takes longer (16.7 s of Spark time for a 60-file backlog on the first start; 8.6 s for a 14-file batch after a restart). A job that has just started catches up before it is fresh; the alert allows for it (two checks in a row).
- **The first 0-5 seconds** of the median is the trigger interval, a setting, not a cost. A 2-second trigger would cut the median by about 1.5 s; it was not tried.
- The 5A Spark container was also running on the same machine. It was idle (0.0% CPU) at the first sample during this run, and at about 39% CPU at one sample during the load test (`ADR-004`); a possible, unmeasured disturbance for the load-test numbers only.
- **Latency creeps up as files pile up in the folder.** Same feed, same 25 events/s: median 4.7 s with under 280 files in the folder (this report), **11.7 s (p95 15.6 s, max 16.7 s) with 765 files** (`evidence/load_test_first_attempt_large_folder.md`; per-batch work stayed 1.3-1.4 s, the trigger cycle grew from about 5.7 s to 8.1 s). A normal day is about 29,000 files. The growth was not a straight line (11.7 s at 765 files, 12.0 s at 850), so I cannot say when the 30 s bar would be lost; a straight-line guess of "a few hours" is a guess, not a finding, and the folder was never grown to the failure. The bar held in this report because the run was short and the folder small. This needs fixing before going live; see ADR-004.
- Higher volumes: ADR-004 and `evidence/load_test_repeats.md` (bar holds to about 300 events/s, borderline at 600, fails at 1,200).
