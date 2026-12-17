# Spark UI evidence: batch 23 (the batch replayed after the mid-batch kill)

Spark container 2 CPUs / 4 GB, Spark 4.1.3, local mode, trigger 5 s. Captured 2026-12-17 from the UI on host port 4043, plus the same figures read from the UI's data interface (stage summaries). Files: `spark_ui_batch23_jobs.png`, `spark_ui_batch23_stages.png`, `spark_ui_batch23_sql.png`.

Batch 23 is the first batch after the restart in `drill1_midbatch_rehearsal.txt`: 204 files, 16,823 rows. It is therefore a **cold run** (fresh JVM, first batch after a start). It is not a warm, repeated measurement.

| Part | Duration | Tasks | What it shows |
|---|---|---|---|
| Whole query (SQL tab) | 23 s | | The job's own log recorded 16.5 s of Spark time and 4.14 s of database time for the same batch. The two measure different spans and I have not reconciled them. |
| Job 0 / stage 0: "Listing leaf files and directories for 204 paths" | 11 s | 204 | One task per file. The tasks themselves are short (median 97 ms, max 776 ms, 4.3 s of task time in total), so most of the 11 s is outside the tasks (driver-side listing and scheduling). I did not separate the two. |
| Job 1 / stage 1: read and clean | 9 s | 7 | Input 1,835.9 KiB, shuffle write 3.87 MiB. Task times: median 1.3 s, **max 6.1 s** (about 4.7 times the median). |
| Job 2 / stage 3: after the shuffle | 2 s | 3 | Shuffle read 3.87 MiB. Task times: median 1.2 s, max 1.3 s (even). |
| Stage 2 | skipped | | Spark reused earlier shuffle output. |

Spill (memory and disk): **0** in every stage.

## What this supports

- **Memory is not the limit** at this batch size: nothing spilled in a 2 CPU / 4 GB container.
- **No Python worker** appears in the stages: the cleaning runs as built-in Spark SQL (consistent with the no-UDF rule).
- **About half of the 23 s (11 s) went on finding the 204 files, not on cleaning them.** This matches the folder-growth finding in `latency_report.md` and ADR-004 (the listing cost rises with the number of files). It also points at the Windows bind mount, but that is **not proved**: the bind-mount-versus-volume comparison has not been run.
- **Stage 1 shows some imbalance** (one task about 4.7 times the median). I have not investigated why. With 7 tasks over 204 files the likely cause is uneven file sizes, but that is a guess.

## What this does not show

- A warm-run median (only one cold batch is shown).
- Anything for the live trickle (about 25 events/s), where batches are small.
- A comparison with a Docker volume.
