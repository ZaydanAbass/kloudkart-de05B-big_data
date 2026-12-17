# Runs with the generator's own `--flash-sale` flag (2026-12-17)

Why: ADR-004 had modelled "3x plus a flash sale" as a plain 150 events/s (`--rate 150`) and never used the generator's `--flash-sale` flag. This runs the flag, at 3x (`--rate 75 --flash-sale`), next to plain `--rate 75`, three runs each, alternating, one minute each, new cohort per run, the job warm, the landing folder cut to 150 files before each run. Spark container 2 CPUs / 4 GB, trigger 5 s, Windows bind mounts. The 5A container (a Jupyter server) was running on the same machine and I did not sample it per run.

Command: `python jobs/analysis/load_test.py --tag f1 --rates 75 --minutes 1 --flash-sale --out evidence/load_test_75_flashsale_f1.md` (plain runs: the same without `--flash-sale`). Per-run files: `load_test_75_flashsale_f1..f3.md`, `load_test_75_plain_p1..p3.md`.

| Run | Achieved/s | Files | Rows | Rows per file | p50 s | p95 s | Max s | Bar |
|---|---|---|---|---|---|---|---|---|
| flash f1 | 75 | 28 | 4,701 | about 168 | 10.0 | 12.9 | 13.73 | held |
| flash f2 | 75 | 26 | 4,520 | about 174 | 9.6 | 12.9 | 13.57 | held |
| flash f3 | 75 | 28 | 4,760 | about 170 | **17.9** | **26.8** | **27.90** | held, by 2 s |
| plain p1 | 75 | 55 | 4,567 | about 83 | 10.2 | 14.3 | 16.04 | held |
| plain p2 | 75 | 60 | 4,537 | about 76 | 9.0 | 12.1 | 13.33 | held |
| plain p3 | 75 | 60 | 4,545 | about 76 | 8.4 | 10.9 | 11.44 | held |

## What this shows

- **With `--rate` set, `--flash-sale` does not raise the event rate.** All six runs achieved 75 events/s. What the flag changed is the file size: about 170 rows per file instead of about 80, so half as many files. So the flag combined with `--rate` is not "double the traffic"; it makes bigger bursts per file at the same rate.
- **The bar held in all six runs**, but flash run 3 finished at 27.9 s for its slowest file, 2.1 s under the bar, with a median of 17.9 s against 9.6-10.0 s for the other two flash runs. I do not know why; it is the same kind of unexplained run-to-run spread as in the other repeats (`load_test_repeats.md`), and nothing else is known to differ.
- **Plain 75/s repeats (max 11.4-16.0 s) are slower than the ladder's single 75/s run (max 10.4 s)**, the same direction as the other repeats.
- **The doubled-traffic case (150 events/s) was not repeated.** It remains the single ladder run (max 10.7 s), plus the 300/s repeats (max 17-19 s) as a heavier case that held 3 of 3.

## Limits

Three runs of one minute each per variant. Flash run 3 shows the spread is large enough that three runs cannot give a precise margin.
