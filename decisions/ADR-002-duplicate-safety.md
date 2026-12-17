# ADR-002: Make raw events and the scoreboard duplicate-safe by keys and recomputation, and prove it

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Zaydan

## Context

Nana wants a plain yes or no, with a reason, on whether a re-upload or a late file can double-count anything, for raw events and for the scoreboard alike.

Three kinds of repeat exist in the feed (`data_findings.md`, problems 1 and 2):
- the same row twice in one file (26 of 4,696 valid rows in run 1);
- the same file sent again under a new name (the `--replay` incident);
- the same `event_id` sent again with **different content** (11 rows in run 1; 151 across the replayed run). These are not copies; they would corrupt a "latest wins" table.

Spark can run a micro-batch twice after a failure, so the sink has to cope with that as well.

## Decision

1. **Raw events:** `events.event_id` is the primary key; rows are inserted with `ON CONFLICT DO NOTHING`. The **first row to arrive wins** and later rows with the same id are kept only in `event_duplicates` (with `same_payload` true or false), so nothing is lost and nothing overwrites.
2. **Scoreboard:** counts are never added to. After each batch the job **recomputes the absolute count** of every (minute, category, event type) cell the batch touched from `events` and upserts it. A cell can be recomputed any number of times and gives the same number.
3. **Quarantine and audit:** quarantine is keyed by the row's own content (hash plus n-th identical line), so a re-sent bad row is stored once; the audit row is keyed by file name.
4. All of it happens in one transaction per batch (ADR-001).

### What protects against what

| Situation | What stops a double count | Why this one and not the other |
|---|---|---|
| The same batch run twice after a crash | One transaction per batch, plus every step being safe to repeat | New events are already present, so nothing is inserted and the recomputed scoreboard is unchanged |
| The same data re-sent as new files (re-upload, replay) | The primary key on `event_id` | New files get new batch ids, so only the key can recognise the data |
| The same id with different content | First row wins; the other is logged with `same_payload` false | Overwriting would destroy a real event |

## Alternatives considered

### Alternative A: Spark `dropDuplicates` on `event_id` with a watermark
- **Attractive:** the textbook streaming answer; no database key needed.
- **Rejected:** it forgets ids older than the watermark, so a re-upload of an old afternoon (or an event hours late) would be counted again, which is exactly the failure Nana fears. It also keeps state in the checkpoint that a checkpoint change (Drill 2) would lose. The database key remembers every id forever. It is kept as a possible speed-up, not as the guarantee.

### Alternative B: upsert (`ON CONFLICT DO UPDATE`), latest row wins
- **Rejected (measured):** 11 of 4,696 rows in run 1, and 151 across the replayed run, re-use an old id with different content. Latest-wins would overwrite those real events with unrelated rows.

### Alternative C: incremental scoreboard from the batch (`count = count + n`)
- **Attractive:** cheaper per batch.
- **Rejected:** a replayed batch adds its counts again. Safe only if every batch is applied exactly once, which no layer here can promise after a crash. (The raw table still reconciles while the scoreboard doubles, which is the worst kind of failure: nothing errors and the number being watched is wrong.)

### Alternative D: move the scoreboard by only the rows that were really inserted (`INSERT ... ON CONFLICT DO NOTHING RETURNING`, then add those counts)
- **Attractive:** this is the strongest alternative. It is correct under a re-upload and a replay, because duplicates insert nothing and so add nothing. It is cheaper per batch than re-counting.
- **Rejected, narrowly:** both designs are correct; I chose recomputation for two reasons. (1) It **heals itself**: if a scoreboard cell is ever wrong (a bug, a manual edit, a half-applied change), the next batch that touches it corrects it, whereas a running total keeps the error for ever. (2) Drill 2 (a change to the scoreboard's shape) becomes a rebuild with the same SQL (`jobs/sql/scoreboard_rebuild.sql`) instead of a second, separate code path.
- **What I did not measure:** the per-batch speed difference between the two. I only measured the recompute (0.03-0.33 s of PostgreSQL time per batch in normal runs, 2.4 s in the largest batch of 63,273 rows), which was never the bottleneck.

### Alternative E: a batch sentinel (record each Spark batch id and skip a batch already applied)
- **What it protects against:** the same batch handed to the job twice after a crash.
- **Not used, and why that is safe:** every step of a batch is already safe to repeat (the key skips known events, the scoreboard is recomputed to absolute counts, the audit row is keyed by file). A replayed batch therefore changes nothing, which the hard-kill proof below shows. A sentinel would add one more table to keep in step.
- **What it would not have protected against anyway:** a re-upload. That is new files, so Spark gives it new batch ids; only the event key stops it. This is why the key is the guarantee and anything batch-based is not.
- **What it costs not to have one:** there is no record "batch N was applied"; the nearest record is `ingest_audit` (one row per file, `committed_at`). A replayed batch does its work again (a few milliseconds of database time) instead of being skipped at the start.

## Consequences

- **What this buys:** a yes that is checked, not argued (below).
- **What this costs:** each batch re-counts the minutes it touches from `events` (indexed; the PostgreSQL step took 0.03-0.33 s in the runs); the primary key grows with every event ever kept; "first arrival wins" is a rule, not a truth: if the **first** row of a re-used id were the wrong one, the stored event would be wrong, and the other is kept only in the log.
- **What it costs the client if I am wrong:** a purchase double-counted or overwritten would break the Finance match. That is why every proof below compares against the raw files with a second, independent implementation.
- **What would make me revisit this:** a source that legitimately **corrects** an event by re-sending its id (then "latest wins" would be right and the rule must change); two job copies writing at once.

## Proof (not a claim): `evidence/dup_proof.txt`

Measured on the 2 CPU / 4 GB Spark container, trigger 5 s.

| Test | What was sent | Result |
|---|---|---|
| Re-upload ("last month's outage") | 350 replayed files, 27,248 rows, more than the original 280 files (the replay command ran twice by mistake, so the second run also copied first-run copies) | `events` 21,628 before and after; purchases 617 and revenue GHS 1,274,672.31 unchanged; scoreboard and events checksums (md5 of every row) identical; quarantine unchanged (117); 27,111 repeats added to `event_duplicates`; independent reconciliation passes |
| Late, out-of-order file | file `events_000001` landing last, stamped 3 hours back: 12 new events (6 purchases, GHS 600.00) plus 4 copies of existing rows | events +12, purchases +6, revenue +600.00, duplicates +4, 12 new scoreboard cells for the old minutes: exactly the predicted effect; reconciliation passes |
| Hard kill and restart | SIGKILL of the job at 20:35:05 while a fresh feed (135 files) was landing, restart at 20:35:27 | reconciliation over 766 files and 60,104 rows passes: every event identical to the files, scoreboard identical, revenue matches |

Limit of the first crash proof above: the logs do not show whether a batch was in flight at the instant of the kill. A second rehearsal closes that gap (`evidence/drill1_midbatch_rehearsal.txt`): the kill was sent only when the checkpoint showed batch 23 planned but not committed; the database was unchanged by the killed batch, the restart ran batch 23 again (204 files, 16,580 new events), and the reconcile passed over 7,020 files. The case where the database had committed but Spark's own note was missing is covered by the same design (a replayed batch inserts nothing new) but was not captured as evidence.

One reconciliation failure on the way: after the late file, four events showed a different `source_file` because the reference picked the file with the lower name. The database (first to arrive) was right; the reference was changed to follow arrival order. No data differed.

## What this survives

- Re-sending any file, any number of times, under any name: yes.
- A crash at any point in a batch: the batch is applied entirely or not at all, and replays to the same result.
- Events arriving any time late: yes (ADR-003).
- It does not survive two jobs running together, or a deliberate correction feed.
- **At 3× today's volume:** the key and the recompute grow with distinct events and touched minutes; neither was the bottleneck in the load test (ADR-004).
