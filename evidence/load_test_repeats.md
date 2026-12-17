# Load test repeats (2026-12-17)

Why: the ladder in `load_test_results.md` was one run per step. I repeated three steps, three runs each, with `jobs/analysis/load_test.py --rates <n> --minutes 1`, a new cohort per run, the job already running (warm), and the landing folder cut to 150 files by the housekeeping pass before each run (then a 130 s wait). Spark container 2 CPUs / 4 GB, trigger 5 s, Windows bind mounts. The 5A Spark container was also running on the machine; I did not sample it per run (it read 5-27% CPU at samples between runs, 0% at others).

Per-run result lines are in `load_test_300_repeat_t1..t3.md`, `load_test_600_repeat_s1..s3.md`, `load_test_1200_repeat_r1..r3.md`.

| Asked/s | Run | Rows | p50 s | p95 s | Max s | Bar |
|---|---|---|---|---|---|---|
| 300 | t1 | 18,000 | 12.2 | 16.1 | 17.15 | held |
| 300 | t2 | 18,068 | 12.9 | 18.1 | 19.28 | held |
| 300 | t3 | 18,042 | 12.2 | 16.5 | 17.82 | held |
| 600 | s1 | 36,023 | 17.8 | 24.5 | 26.08 | held |
| 600 | s2 | 36,067 | 20.1 | 29.3 | 30.85 | **max over 30 s** (p95 under) |
| 600 | s3 | 36,091 | 19.1 | 28.7 | 31.59 | **max over 30 s** (p95 under) |
| 1,200 | r1 | 72,040 | 29.1 | 41.6 | 44.72 | **broken** |
| 1,200 | r2 | 72,001 | 30.6 | 42.6 | 45.49 | **broken** |
| 1,200 | r3 | 72,067 | 32.9 | 46.0 | 49.21 | **broken** |

The script's own "within bar" column uses p95; for this report a run counts as holding only if the slowest file was also under 30 s.

## Reading

- Ladder run vs repeats: 300/s max 12.0 vs 17-19; 600/s max 17.5 vs 26-32; 1,200/s max 29.1 vs 45-49. The repeats agree with each other and are all slower than the ladder run, by a growing amount with the rate. I do not know why. Candidates (not tested): the ladder ran the steps back to back on a job that was already busy while the repeats started after an idle gap; the 5A container load; the folder state.
- Because three runs agree, the repeats are the better evidence. The ladder's "held, barely" at 1,200/s should not be relied on.
- Conclusion for the report: the 30 s bar holds to about 300 events/s on this machine, is borderline at 600, and fails at 1,200.
- Not repeated: 2,400 events/s. (75 events/s was repeated in `flash_sale_runs.md` and 150 events/s below.)

## Added later the same day: 150 events/s (3x plus a flash sale, doubled by hand)

Three runs, same method (job warm, folder cut to 150 files, 130 s wait, new cohort each). Run by the user from the terminal; results in `load_test_150_repeat_h1..h3.md`.

| Run | Rows | p50 s | p95 s | Max s | Bar |
|---|---|---|---|---|---|
| h1 | 9,058 | 9.3 | 12.8 | 13.75 | held |
| h2 | 9,040 | 9.2 | 12.3 | 13.48 | held |
| h3 | 9,085 | 9.1 | 12.5 | 13.56 | held |

The ladder's single 150/s run gave p50 7.5 s and max 10.7 s. The three repeats agree closely with each other (max 13.5-13.8 s) and sit above it, as with the other repeats. The generator reached the target rate in every run (achieved 150/s).
