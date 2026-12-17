# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted (verdict: **no, not on volume alone**; the job stays Spark for the reasons under "Consequences")
- **Date:** 2026-12-16
- **Decision owner:** Zaydan

## Context

Nana asks whether Kloud Kart has "big data" at all and does not want to pay for what she does not need.

**Measured on:** Spark container pinned by compose to **2 CPUs and 4 GB** (driver 2 GB, local mode, 2 threads), PostgreSQL 16 in its own container, Windows 11 host with Docker Desktop (WSL2), landing and checkpoint folders on Windows bind mounts, trigger 5 s. Run 2026-12-16 between 20:49 and 20:57 UTC. The 5A Spark container was also running on the machine, idle at the start of the day and at 30-39% CPU when sampled during the load test; its effect on these numbers is not measured.

**Volume today:**
- The generator's normal feed delivers **25 events per second** (12,854 rows in 8.4 minutes, `latency_report.md`).
- From the brief, 4,000 orders a day, and from the feed's purchase share (617 of 21,628 events, 2.85%), I estimate a real average of about 140,000 events a day, **about 1.6 events per second**. This is an estimate, not a measurement; the simulator is about 15 times faster than that average.
- Tripling: 75 events/s on the simulator's pace. **A flash sale on top of tripling (the brief: a flash sale doubles traffic): 150/s. This is the lab's main stress case**, "past tripling and past a flash sale on top of it", and the headline result below.

## Headline: tripling with a flash sale on top, 150 events/s

Run with `--rate 150` (the doubling is done in the rate, so the load is exactly known). One minute per run, new cohort each time, Spark container 2 CPUs / 4 GB, trigger 5 s, Windows bind mounts, job warm. The first run is in the load-test ladder; the other three are repeats (`evidence/load_test_150_repeat_h1..h3.md`) from an idle job with the folder cut to 150 files.

| Run | Asked / achieved per s | Files | Rows | p50 s | p95 s | Slowest file s | 30 s bar |
|---|---|---|---|---|---|---|---|
| Ladder run | 150 / 150 | 114 | 9,056 | 7.5 | 10.1 | 10.7 | held |
| Repeat 1 | 150 / 150 | 114 | 9,058 | 9.3 | 12.8 | 13.75 | held |
| Repeat 2 | 150 / 150 | 114 | 9,040 | 9.2 | 12.3 | 13.48 | held |
| Repeat 3 | 150 / 150 | 110 | 9,085 | 9.1 | 12.5 | 13.56 | held |

**Result: the 30-second bar held in 4 of 4 runs at 150 events/s, with a median of 7.5 to 9.3 s and a slowest file of 10.7 to 13.8 s, so at least 16 s to spare.** The three repeats agree closely with each other. That is 6 times today's simulator feed and about 90 times my estimate of the real average. The ladder's single run is the most optimistic of the four, so I quote the repeats' 13.8 s as the worst case. The generator reached the target in every run.

**Secondary check: the generator's own `--flash-sale` flag** is described below, after the ladder. It was an extra test, not the lab's main case, and it behaves differently from what its name suggests.

## The full load ladder (`evidence/load_test_results.md`, one minute per step, new cohort per step)

| Asked/s | Achieved/s | Step files | Rows | p50 s | p95 s | Max s | 30 s bar |
|---|---|---|---|---|---|---|---|
| 25 (today's feed) | 25 | 21 | 1,547 | 6.9 | 8.8 | 9.0 | held |
| 75 (3×) | 75 | 56 | 4,521 | 7.1 | 9.8 | 10.4 | held |
| 150 (3× plus flash sale) | 150 | 114 | 9,056 | 7.5 | 10.1 | 10.7 | held |
| 300 | 300 | 218 | 18,078 | 8.2 | 11.0 | 12.0 | held |
| 600 | 600 | 458 | 36,004 | 11.4 | 16.0 | 17.5 | held |
| 1,200 | 1,200 | 870 | 72,059 | 18.3 | 26.3 | 29.1 | held, barely (**see repeats below: it failed 3 of 3**) |
| **2,400** | 2,400 | 1,790 | 144,045 | 42.5 | 62.8 | 65.8 | **broken** (took 55 s to catch up after the generator stopped) |

**Repeats (2026-12-17, `evidence/load_test_repeats.md`).** I repeated three steps three times each, as separate runs from an idle job with the folder cut to 150 files. They were slower than the ladder run and changed the answer:

| Asked/s | Ladder run max s | Repeat max s (3 runs) | Repeat p50 s | Bar held in |
|---|---|---|---|---|
| 300 | 12.0 | 17.2, 19.3, 17.8 | 12.2-12.9 | 3 of 3 |
| 600 | 17.5 | 26.1, 30.9, 31.6 | 17.8-20.1 | 1 of 3 (the other two missed by under 2 s) |
| 1,200 | 29.1 | 44.7, 45.5, 49.2 | 29.1-32.9 | 0 of 3 |

**Secondary check: the generator's own `--flash-sale` flag** (`evidence/flash_sale_runs.md`). The brief names only `--rate` for load tests, so this is an extra. `--rate 75 --flash-sale` achieved the same 75 events/s as plain 75/s, in files about twice as large (about 170 rows against 80). Three runs each: the bar held in all six; the slowest file was 13.6-13.7 s in two flash runs and **27.9 s in the third** (median 17.9 s), against 11.4-16.0 s for plain 75/s. So the flag does not double the rate when `--rate` is set; it makes bigger files at the same rate. That is why the main flash-sale case above is run with `--rate 150`, where the load is known exactly. The margin on a flash-sale minute with the flag can be as small as 2 s.

**The lab's scenarios in one table** (Spark container 2 CPUs / 4 GB; slowest file against the 30 s bar; every run is one minute except the normal feed, which ran 5 to 14 minutes):

| Scenario | How it was run | Runs | Median s | Slowest file s | Bar |
|---|---|---|---|---|---|
| Normal feed, 25 events/s | the generator's default pace | 4 | 4.7 to 8.6 | 8.4 to 13.1 | held 4 of 4 |
| 3x, 75 events/s | `--rate 75` | 4 (ladder + 3 repeats) | 8.4 to 10.2 | 10.4 to 16.0 | held 4 of 4 |
| **Main stress case: 3x plus a flash sale on top, 150 events/s** | `--rate 150` | 4 (ladder + 3 repeats) | 7.5 to 9.3 | 10.7 to 13.8 | **held 4 of 4** |
| Secondary: 3x with the generator's flash-sale flag | `--rate 75 --flash-sale` (same 75/s, files twice as big) | 3 | 9.6 to 17.9 | 13.6 to 27.9 | held 3 of 3, one run by 2 s |
| Heavier, 300 events/s | `--rate 300` | 4 (ladder + 3 repeats) | 8.2 to 12.9 | 12.0 to 19.3 | held 4 of 4 |
| 600 events/s | `--rate 600` | 4 | 11.4 to 20.1 | 17.5 to 31.6 | held in 2 of 4 |
| 1,200 events/s | `--rate 1200` | 4 | 18.3 to 32.9 | 29.1 to 49.2 | held in 1 of 4 (the ladder run) |

I do not know why the repeats are consistently slower than the ladder run. Differences: the ladder ran the steps back to back on a job already busy, and the repeats started after a quiet period and a housekeeping pass; the 5A container was also running on the machine and I did not record it per run. So the ladder table above is kept as it was measured, but **the repeats are the better evidence, because they agree with each other.**

- **Breaking point: between 300 and 1,200 events/s** on this machine, with 600/s borderline (about 12 to 48 times the simulator's feed of 25/s). Earlier I wrote "between 1,200 and 2,400"; that came from the single ladder run and the repeats do not support it. The generator reached every target, so its ceiling was not the limit; the pipeline was.
- **Where the time goes in the largest batch** (785 files, 63,273 rows): Spark's cleaning and collecting 14.4 s, PostgreSQL 2.4 s (both timed inside the batch function; they leave out the file listing and planning before it, which for a 204-file batch was about 11 s of a 36 s batch in the Spark UI, so Spark's real share is larger than these figures show; see `evidence/spark_ui_batch23.md`) (about 4,400 rows/s in Spark, 26,000 rows/s in PostgreSQL). Spark is doing the work that fails first, and the write is on the driver anyway (ADR-001), so Spark is not scaling anything out here.
- **Latency rises slowly with the number of files:** at 25/s the median was 4.7 s (under 280 files in the folder), 6.9 s (empty folder but about 4,300 files seen by the checkpoint) and **11.7 s with 765 files in the folder** (`evidence/load_test_first_attempt_large_folder.md`; its "drained: False" is a bug in my script's file count, all 22 files were committed). Per-batch work was unchanged (1.3-1.4 s); the whole trigger cycle grew from about 5.7 s to 8.1 s, so the extra time is outside my code: Spark listing the growing folder and tracking seen files. A normal day is about 29,000 files (one every 3 s). The growth was not a straight line (11.7 s at 765 files, 12.0 s at 850), so I cannot say when the folder alone would use up the 30 s bar; a straight-line guess gave about 3-4 hours into a day, which is a guess, not a finding. The folder was never grown to the failure, so **processed files should be moved out**. The load test moves them after each step; production needs the same housekeeping (see Consequences).

## What the simpler design was measured doing (`evidence/simple_design_bench.txt`)

A single plain-Python process, no Spark, using the same cleaning rules and the same idempotent write (staging table, `ON CONFLICT DO NOTHING`), on one core of the same container, over the 4,333 files archived from the load test (348,456 rows):

| Files per transaction | Rows per second (whole path) | Cleaning only |
|---|---|---|
| 1 | 3,435 | 4,791 |
| 10 | 8,750 | 10,965 |

(The first run read the files cold from the Windows bind mount, the second from the cache; the true figure is between.)

- **At today's feed (25/s):** about 0.7% of one core (25 / 3,435). **At 3× (75/s):** 2.2%. **At 3× plus a flash sale (150/s):** 4.4%.
- It needs what the Spark job already needs: the same tables and keys (so duplicates, restarts and late files are handled by the database, not by Spark) and a poll loop that processes files not yet in `ingest_audit`. That table already records every committed file, so the loop needs no checkpoint of its own.
- **Repeat (2026-12-17):** 3,111 and 8,257 rows/s, within about 10% of the first run, and a peak memory of **36 MiB** for the Python process (the Spark job holds about 1.2-1.5 GiB; PostgreSQL's own memory is separate and not counted in either).
- **Not measured:** the simpler design's end-to-end freshness as a running service (a poll every 1-2 s plus processing should land at a few seconds, below Spark's 5-7 s, but I did not run it), and its behaviour on a folder with tens of thousands of files (it would list the folder too).

## Decision

**Is Spark justified at this volume? No.** At today's volume, at 3×, and at 3× plus a flash sale, a single plain process does the work on under 5% of one core, and on this machine Spark with 2 CPUs and 4 GB misses the 30 s bar somewhere between 300 and 1,200 events/s (600 is borderline), **well below** the 3,100-8,700 rows/s one Python core handled (two runs each). Spark here costs about 1.1-1.5 GB of memory, a 5 s trigger floor on latency, a slow first batch after every start (8.6-16.7 s in the logs), and a file-listing cost that grows with the folder, and buys no capacity in return.

**The volume at which the answer flips:** one Python core is exhausted at about **3,100-8,700 events/s sustained**, which is 120 to 350 times today's feed and about 1,900 to 5,400 times my estimate of the real average. Beyond that, the choices are several processes (cheap) or a cluster (Spark's real strength: parallel read, parallel write, more machines). Spark would only pay after two changes the current job does not have: write in parallel instead of collecting on the driver (ADR-001, alternative B), and run on more than 2 CPUs. Neither was tested.

## Alternatives considered

- **Polling the folder every minute (the developer's idea):** rejected on the freshness bar. A minute's wait alone breaks 30 s. A 2-second poll would not (above).
- **A message queue (Kafka):** not needed at this volume. The optional stretch task (swapping the folder for a queue and proving it) was not done, so the claims below about a swap are a design argument, not a test. See "What survives a swap to a queue".
- **Keep Spark (chosen for now, see below).**

## Consequences

- **Why the job stays Spark for now (not because of volume):** it is the lab's requirement; it is built and proved (ADR-002, `evidence/dup_proof.txt`); it already has the Kafka connector Nana may want ("burned by work redone"); and the cost of keeping it at today's volume is memory and 5-7 s of latency, not money. I would say so plainly to Nana: **she is paying for more machinery than today's volume needs.**
- **What it costs the client if I am wrong:** if the real volume were 50 times the estimate, Spark would still be inside the bar, and the simple design too; the verdict does not depend on the estimate. If I am wrong about the simple design's latency or stability (unmeasured), moving to it would cost a rewrite of the job, but not of the tables, keys, scoreboard, alert or reconciliation.
- **What it costs to keep:** the folder needs housekeeping: moving processed files to an archive after they are committed (Spark's `cleanSource` option does this, but then the incident's "re-upload the landing folder" has nothing to re-upload; not adopted, not tested) or the job slows as files pile up (the growth was not measured to the point of failure). This is the first thing to build before going live (also a candidate for deliverable 8).
- **What would make me revisit this:** sustained volume above about 3,000 events/s; Finance needing joins or state Spark handles well; a second consumer of the same stream (then Kafka, and Spark or not).

## What this survives

- **Today, 3×, and 3× with a flash sale on top (150/s, the main stress case):** yes; at 150/s the bar held in 4 of 4 runs, median 7.5 to 9.3 s, slowest file 13.8 s.
- **Beyond about 600 events/s:** no, not on 2 CPUs (600 was borderline in the repeats; 1,200 failed 3 of 3).
- **A growing folder:** no, not without moving files out.
- One minute per step. The 75, 150, 300, 600 and 1,200 steps were repeated three times each; 25 was run four times in different sessions, and 2,400 is a single run. The repeats showed the single ladder run was optimistic.

## What survives a swap to a queue

This is a design argument from how the job is built. **It was not tested**: the optional stretch task (running the job on a topic and replaying the re-upload onto it) was not done, so none of this is proved.

**Would not change** (it lives in the database, not in how rows arrive):
- The tables and their keys: `events` is keyed by `event_id`, so a message delivered twice is a duplicate and is handled by `ON CONFLICT DO NOTHING` exactly as a re-sent file is.
- The scoreboard, which is recomputed from `events` for the touched windows, so it stays right whatever the source delivers twice or late.
- The cleaning rules, the quarantine table and its key, the freshness alert (it reads `ingest_audit`) and the reconcile queries.
- Late data: the design keeps no lateness threshold or Spark state (ADR-003), so out-of-order messages need nothing new.

**Would change:**
- **The source.** The job would read the topic instead of the folder. Each message value is one CSV line, which is the same shape the job already parses, so the cleaning step should need little or no change.
- **Where the job's position is recorded.** Today it is Spark's checkpoint (which files were handled). With a topic it would be the checkpoint's record of topic offsets. If that checkpoint is lost, the job could re-read the messages the broker still holds; that is safe for the same reason a lost folder checkpoint is safe (ADR-002), but only as far back as the broker kept them. How long the broker keeps messages is a setting I did not check.
- **`ingest_audit`.** It is keyed by file name. The generator puts the file name the batch would have had in a message header, so the audit could keep using it, but the job would have to group messages by that header, and "landed at" would become the message's arrival time. The freshness measure needs rewording, not dropping.
- **The housekeeping job** (improvement.md) would no longer be needed, because there is no folder to grow, and the file-listing cost seen in the Spark UI would go away.
- **Partitions.** The topic in the supplied setup has 3 partitions. Order is kept only within one partition (messages with the same session id go to the same one). My design does not depend on order, but one thing would differ: which of two copies of the same event arrives first could vary between partitions, and the first to arrive wins. The duplicate table records whether the two copies had the same payload, so the difference would be visible.
- **Scaling.** More partitions allow more parallel readers, but this job writes to PostgreSQL from one place on the driver (ADR-001), so partitions alone would not raise the write limit.

**Recommendation:** do not make the swap now. Today's volume does not need it, and the files-versus-queue choice does not change any table or guarantee. Revisit it by December 2027, when the brief expects traffic to have tripled, or earlier if a second consumer of the same events appears or the web team can publish to a queue. The cost of doing it later is the source, checkpoint and audit changes above, not a rebuild of the tables, the scoreboard, the alert or the reconcile.
