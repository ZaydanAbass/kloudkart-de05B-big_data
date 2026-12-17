# Improvement beyond the brief: keep the landing folder small so "30 seconds" stays true all day

## The problem it solves: what Nana would hit

The pipeline met the 30-second freshness bar in every short test. But the streaming engine looks through the whole landing folder on every cycle, and the feed adds one file about every 3 seconds, roughly **29,000 files a day**. Measured at the same feed pace (about 25 events per second):

| Files in the landing folder | Median wait | Slowest 1 in 20 | Slowest |
|---|---|---|---|
| under 280 | 4.7 s | 7.1 s | 13.1 s |
| 765 | 11.7 s | 15.6 s | 16.7 s |
| 850 | 12.0 s | 15.6 s | 16.8 s |

(`latency_report.md`, `evidence/housekeeping_ab.txt`.) Between the first two measured points the delay grew by about 5 ms per file, but a later run flattened (11.7 s at 765 files, 12.0 s at 850), so **the growth is not a straight line and I cannot say when the 30-second promise would be lost.** A straight-line guess gave "3 to 4 hours into a normal day"; treat that as an upper-risk guess, not a finding. It was never run to the failure. A flash sale falls on an afternoon, when the folder is fullest and Nana most needs the numbers.

## What I built

`jobs/archive_processed.py` moves files out of the landing folder into an archive folder (`checkpoints/archive`) once it is safe. It never deletes anything. A file moves only if:

1. the database has already committed it (it is in `ingest_audit`), so a file that has not been read can never be taken away;
2. it is older than 2 minutes;
3. it is not one of the newest 100 files (the feed simulator numbers new files from the highest number in the folder, and the newest files are what a short re-send repeats).

It runs as a small loop (one pass a minute) and logs what it did. A single pass can be run by hand with `--once`.

## What it is worth to Nana (measured, `evidence/housekeeping_ab.txt`)

Same feed, same pace, same machine (2 CPUs, 4 GB), one 2.5-minute run each:

| | Files in folder | Median | Slowest 1 in 20 | Slowest |
|---|---|---|---|---|
| Without housekeeping | 850 | 12.0 s | 15.6 s | 16.8 s |
| With housekeeping | about 100-150 | **7.7 s** | **9.9 s** | **10.2 s** |

A third lower at the median, and, more importantly, flat instead of growing through the day. After the move, the reconciliation of the whole history (landing plus archive: 4,431 files, 356,055 rows) still passes (`evidence/reconcile_after_housekeeping.txt`), and re-sending files from the archive still changes nothing (`evidence/replay_from_archive.txt`: events, revenue and scoreboard checksums identical).

## What it cost

Disk. About 9 KB a file is roughly **250 MB a day** of archive (4,333 files measured at 37.2 MB). Nothing is deleted, so Finance can always trace a number back to the file it came from; a later retention rule (for example, compress after 30 days) is a business choice, not made here.

## What it did not fix, and what it found

- The median is still 7.7 s, not the 4.7 s of the first short run. Part of the cause is probably the engine's own record of every file it has ever seen (about 4,400 by then); I did not separate the causes.
- **Spark silently skips a file that disappears after it was listed and before it was read.** This happened during testing (a test script moved two files too early): the batch reported 0 rows, no error, and those 2 files were never ingested (`evidence/vanished_files_finding.txt`). The alert fired and kept firing for them (the waiting file's age kept growing), and the reconciliation now has a check for it ("every file on disk was ingested"). The archive mover is safe against this because it moves only committed files. Anything else that removes files from the folder is not.
- **The alternative I did not test: Spark's own option to archive or delete a file after reading it** (`cleanSource` with `sourceArchiveDir`). It would need no script. I chose my own mover for these reasons, none of which I measured: (1) I wanted the condition to be "the database has committed this file" (`ingest_audit`), not "Spark finished the batch"; (2) I needed to keep the newest 100 files in the folder because the feed simulator numbers new files from the highest number it sees; (3) I wanted an age rule and a `--once` mode for the on-call person. If Spark's option meets those conditions, it is the simpler choice and worth testing next. Deleting rather than archiving was rejected outright: the raw files are the evidence the reconciliation and any replay depend on.
- **A bug in the mover, found on 2026-12-17.** One file whose name already existed in the archive (50 such stale copies were left by the clean-rebuild test, `evidence/clean_rebuild.txt`) made the move fail with "Operation not permitted". The failure stopped the whole pass, and the loop retried the same file every minute, so no file was archived and the folder grew again, with only the line `{"error": ...}` in the log. It is fixed: each file is moved on its own, a failure is counted (`"failed": 50` in the pass output) and the rest of the pass carries on. The 50 stale files stay in the landing folder until someone decides what to do with them. Lesson: a mover that fails on one file must not stop for all files, and the `failed` count should be part of what the on-call person reads.
- To re-send an older afternoon, replay from the archive: `python event_generator.py --replay ./checkpoints/archive --out ./landing`.

## Who watches it

The same person as the freshness alert (data on-call). A broken mover shows up as the folder growing again; `jobs/status.py` prints the file count. First response: run one pass by hand (`--once`) and read its output.
