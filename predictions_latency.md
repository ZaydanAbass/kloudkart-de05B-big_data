# Latency prediction (written before the live run)

Setup: Spark container 2 CPUs / 4 GB (compose limits), job `local[2]`, trigger every 5 s, landing and checkpoints on Windows bind mounts, PostgreSQL 16 in a second container. Generator: `--cohort cohort_1 --minutes 5` at its default (one file about every 3 s, about 26 rows/s).

| Item | Prediction | Reasoning |
|---|---|---|
| Median landed-to-queryable | 3-8 s | wait for the next 5 s trigger (0-5 s, mean 2.5 s) plus about 1-3 s of Spark and PostgreSQL work |
| 95th percentile | under 12 s | a file landing just after a trigger waits a full 5 s |
| Maximum | under 20 s | occasional slow batch; first batch after start is slower (JIT warm-up: backlog batch took 16.7 s) |
| 30 s bar holds at normal volume | yes | 10x headroom if the estimate is right |
| Biggest risk to the estimate | bind-mount file listing and checkpoint writes on Windows | compose comments warn these are slow; to be measured, not assumed |

If the median is above 15 s, the first suspect is the Windows bind mount, then the 5 s trigger.
