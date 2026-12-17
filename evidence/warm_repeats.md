# Repeat runs of the clean-feed latency test (2026-12-17)

Why: the first report gave one run (p50 4.7 s). The learning path asks for repeats. Same feed pace as before (about 25 events/s, `event_generator.py --minutes 5`), a **new cohort each time** (warm_a1, warm_a2, warm_a3) so every run brings new event ids. Spark container 2 CPUs / 4 GB, job already running for hours (warm), trigger 5 s, Windows bind mounts. Before each run the landing folder was cut to 150 files with the housekeeping pass (100 newest kept, plus 50 stale files that could not be moved; see `improvement.md`).

Latency = `committed_at - landed_at` per file (`v_file_latency`), files landed in each run's window.

| Run | Window (UTC) | Files | p50 s | p95 s | p99 s | Max s | Over 30 s |
|---|---|---|---|---|---|---|---|
| Original (14 min, 20:15 on 16 Dec) | | 164 | 4.70 | 7.13 | 10.22 | 13.10 | 0 |
| warm_a1 | 10:30:40-10:36:10 | 100 | 5.72 | 8.00 | 8.14 | 8.38 | 0 |
| warm_a2 | 10:39:04-10:44:17 | 100 | 7.52 | 11.31 | 12.71 | 12.83 | 0 |
| warm_a3 | 10:46:32-10:51:44 | 100 | 8.56 | 10.85 | 11.51 | 11.62 | 0 |

## What this supports

- The 30 s bar held in all four runs at the normal feed, with at least 17 s to spare (worst file 13.1 s).
- **The median is not a fixed 4.7 s.** Repeats gave 5.7, 7.5 and 8.6 s. The honest statement is "a median of about 5 to 9 s, worst file about 13 s". The original 4.7 s was the best of four runs.
- The medians rose from run to run (5.7, 7.5, 8.6). I do not know why. The folder size at the start was the same (150 files). The 5A Spark container was also running on the machine and showed 27% CPU at the end of the series, 0% at other samples; I did not record it during each run, so I cannot say if it explains the rise.

## Spark UI, warm batches (port 4043, data interface, queries submitted during warm_a1)

- 122 SQL queries between 10:30:40 and 10:36:10, two per micro-batch (for example batch 24: 2.1 s and 0.6 s).
- Query duration: min 0.19 s, median 1.37 s, 90th percentile 1.78 s, max 2.54 s.
- So a warm micro-batch is about 2.5-3 s of Spark work in the UI, against 23 s for the cold 204-file batch in `spark_ui_batch23.md`. This does not include the wait for the next 5 s trigger, which is the rest of the median.
- Container use at the end of the series: Spark container 1.05% CPU (idle sample) and 1.22 GiB of 4 GiB.

## Limits

Three runs of 100 files each. Not a statistical sample; it shows the spread between runs, which a single run could not.
