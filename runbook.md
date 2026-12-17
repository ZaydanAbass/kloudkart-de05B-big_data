# Runbook: Kloud Kart live shopper numbers

For a teammate on call who has never seen the code. Every command runs from the project folder, in PowerShell. (In Git Bash, put `MSYS_NO_PATHCONV=1` in front of any `docker compose exec` that has a `/path` in it.) No password appears here: the containers read them from `.env`.

## What runs where

| Piece | Where | What it does |
|---|---|---|
| Web feed | writes `landing/events_<n>_<time>.csv`, a file every few seconds | the input |
| Streaming job | inside the `spark` container, `jobs/stream_events.py` | reads new files, cleans rows, writes to PostgreSQL |
| PostgreSQL | container `kloudkart_analytics` | tables `events`, `scoreboard`, `quarantine`, `event_duplicates`, `ingest_audit` |
| Freshness alert | `spark` container, `jobs/freshness_alert.py` | emails when the numbers go stale |
| Mail inbox | Mailpit, http://localhost:8025 | where alert emails arrive |
| Housekeeping | `spark` container, `jobs/archive_processed.py` | moves processed files to `checkpoints/archive` |
| Checkpoint | `checkpoints/events_v1` | the job's record of which files it has handled |
| Logs | `checkpoints/logs/` | `stream.log`, `alert.log`, `archive.log` |

Promise to the business: a file's data is queryable **within 30 seconds** of the file landing. Nothing is counted twice, whatever is re-sent.

## Check (first thing, any time)

```
docker compose exec spark python3 /opt/kloudkart/jobs/status.py
```

| `VERDICT` | Meaning | Do |
|---|---|---|
| HEALTHY | job running, nothing waiting over 30 s, scoreboard equals events | nothing |
| DOWN | the job is not running | **Start** (below), then "Recover after a crash" |
| STUCK OR SLOW | a file has waited over 30 s | "Freshness alert fired" |
| INCONSISTENT | scoreboard total differs from events | stop, do not restart, call the data engineer; run the reconcile |

Healthy looks like: `waiting to be processed` 0 to 5, `oldest waiting` under 30 s, the log (`checkpoints/logs/stream.log`) gaining a `{"batch_id": ...}` line every 5 to 10 seconds while files land. **Stuck** looks like: the process is running but no new `batch_id` line for over a minute while files wait.

## Start

```
docker compose up -d --build
docker compose --profile alerts up -d
docker compose exec -d spark sh -c "spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/checkpoints/logs/stream.log 2>&1"
docker compose exec -d spark sh -c "python3 /opt/kloudkart/jobs/freshness_alert.py >> /opt/kloudkart/checkpoints/logs/alert.log 2>&1"
docker compose exec -d spark sh -c "python3 /opt/kloudkart/jobs/archive_processed.py >> /opt/kloudkart/checkpoints/logs/archive.log 2>&1"
```
(Make the folder first if it is missing: `New-Item -ItemType Directory -Force checkpoints\logs`.) The first batch after a start is slow (10 to 30 s). Run **one** copy of the job only: two copies would race on the same tables. Check first: if `status.py` says `streaming job running : YES`, do not start another. (During testing a second copy was started by mistake for about 3 minutes; the reconcile afterwards passed, but that is not a guarantee, and ADR-002 lists two jobs at once as a case the design does not cover.)

## Stop

```
docker compose exec spark sh -c "pkill -TERM -f '[S]parkSubmit'"
```
The brackets in `[S]parkSubmit` matter: without them the command matches itself and freezes. Stopping at any moment is safe: each batch is saved completely or not at all. **Never run `docker compose down -v`**: it deletes the database.

## Freshness alert fired

An email `[FIRING] ... stale` arrived (or `status.py` says STUCK OR SLOW).

1. Run `status.py`. Is the job running?
   - **NO** → Start, then follow "Recover after a crash".
   - **YES** → step 2.
2. Read the end of the log: `Get-Content checkpoints\logs\stream.log -Tail 30`. Look for an error line or for batches that take a long time (`spark_s` over 20).
   - Batches are running but slow, and `waiting` is large: a backlog (burst of files, or a restart). It catches up by itself. Watch `waiting` fall. If it does not fall after 5 minutes, call the data engineer.
   - No new batch lines and the process is alive: it is stuck. Stop, then Start (safe, nothing is lost).
3. Count the files: `status.py` shows `files in landing`. Over about 1,500 and rising means housekeeping is not running: Start it, or run one pass: `docker compose exec spark python3 /opt/kloudkart/jobs/archive_processed.py --once`.
4. `[RESOLVED]` arrives by itself about 30 seconds after the numbers are fresh again. If the alert is `feed_quiet`, nothing is wrong in the pipeline: tell the web team that no files have landed for 2 minutes.

## Recover after a crash (Drill 1: the job died while writing)

1. **Confirm and note the time.** `status.py` says DOWN. Write down the time.
2. **See what was in flight.** The checkpoint records every batch in two places: `offsets` (planned) and `commits` (finished).
   ```
   docker compose exec spark sh -c "ls /opt/kloudkart/checkpoints/events_v1/offsets | sort -n | tail -2; ls /opt/kloudkart/checkpoints/events_v1/commits | sort -n | tail -2"
   ```
   If the highest `offsets` number is **higher** than the highest `commits` number, that batch was in flight. Its files are listed in `checkpoints/events_v1/sources/0/<that number>`. To see whether the database had already committed them: `select count(*) from ingest_audit where source_file in (...)`. Either answer is fine: if they are there, only Spark's note was missing; if not, the batch was rolled back whole. Nothing is half-written.
3. **Start the job** (Start, above). Do not delete the checkpoint. Spark re-runs the in-flight batch from where it left off, and re-running a batch changes nothing (insert-or-ignore on `event_id`; the scoreboard is recomputed, not added to).
4. **Wait until it has caught up:** `status.py` shows `waiting to be processed: 0`. A long outage means one large catch-up batch (a 431-file batch took about 30 seconds to process).
5. **Prove it** (only valid when step 4 is true, otherwise the check races the job):
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/analysis/reconcile.py /opt/kloudkart/landing /opt/kloudkart/checkpoints/archive
   ```
   It re-reads every raw file with a second, independent implementation and compares: every event identical, scoreboard identical, purchase count and revenue equal, and **every file on disk ingested**. `RESULT: ALL CHECKS PASSED` means nothing lost and nothing counted twice. Any `FAIL` line: stop and call the data engineer.
6. Write down the times for the post-mortem (kill, alert, start, caught up).

## Ship a change that the checkpoint cannot absorb (Drill 2)

The scoreboard here is recomputed from the `events` table on every batch, so the checkpoint holds only "which files are done". Changing how the scoreboard is counted therefore does **not** invalidate the checkpoint. Do it in this order (rehearsed: `evidence/drill2_rehearsal.txt`, stand-in change: 5-minute windows):

1. **Stop the job** (Stop). Stopping first matters: it freezes `events`, so the rebuild below cannot miss an event.
2. **Build the new scoreboard from all of today's events** in a new table (the old table stays untouched as a fallback). For a new window size:
   ```
   Get-Content jobs\sql\scoreboard_rebuild.sql | docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v tbl=scoreboard_5m -v mins=5'
   ```
   The last lines must show `cells_that_differ 0` and `events_total` equal to `scoreboard_total`. For a different kind of change (another column, a distinct count), change the `SELECT` in `scoreboard_rebuild.sql` and in `SQL_SCOREBOARD` in `jobs/stream_events.py` in the same way, then rebuild.
3. **Start the job with the new settings and the same checkpoint:**
   ```
   docker compose exec -d -e SCOREBOARD_TABLE=scoreboard_5m -e SCOREBOARD_WINDOW_MINUTES=5 spark sh -c "spark-submit /opt/kloudkart/jobs/stream_events.py >> /opt/kloudkart/checkpoints/logs/stream.log 2>&1"
   ```
   It carries on from the first file not yet handled. History is already correct (step 2) and new files recompute only the windows they touch.
4. **Prove the switch counted nothing twice and skipped nothing.** After it has caught up: `jobs/sql/scoreboard_check.sql` (same `-v tbl= -v mins=`) must show 0 differing cells and equal totals, and the reconcile with `-e SCOREBOARD_TABLE=scoreboard_5m -e SCOREBOARD_WINDOW_MINUTES=5` must pass.
5. **Tell the analyst** to read the new table. The old table stops updating the moment the job is stopped.

If the change alters how **rows are cleaned** (event-type mapping, price rules), the stored events are already cleaned the old way and first-seen rows win, so the events must be rebuilt: stop the job; empty `events`, `event_duplicates`, `quarantine`, `ingest_audit` and the scoreboard tables; **delete the checkpoint** (it would otherwise say "all done" and the tables would stay empty); move every file from `checkpoints/archive` back into `landing`; Start with a new `CHECKPOINT_NAME`; reconcile. This needs the data engineer.

## When is it safe to delete a checkpoint?

| Situation | Safe? |
|---|---|
| Job is running | **No.** Stop it first. |
| Tables are intact, you only want a clean start | **Yes.** The job re-reads every file still in `landing`; the rows already there are ignored, so events and scoreboard do not change (only `event_duplicates` grows). Files already in the archive are not re-read. |
| You emptied the tables and keep the checkpoint | **Never.** The checkpoint says the files are done, so nothing is reloaded and the tables stay empty with no error. Delete the checkpoint whenever you empty the tables. |
| The source files are gone from `landing` and `archive` | The checkpoint cannot bring them back. Deleting it changes nothing. Events already in PostgreSQL stay. |
| To fix a crash (Drill 1) | **No need.** Recovery uses the checkpoint. |

## Quarantine: who looks, and when

Rows the job cannot trust (cut-off lines, missing ids, unreadable times, unknown event types or categories) are kept in `quarantine` with their raw text and a reason. A table nobody reads is only a slower way of dropping rows, so:

- **Who:** the data engineer on duty (the same person who receives the freshness alert).
- **When:** once each working day, and any time the alert emails mention bad rows.
- **What to run** (from the project folder; the password comes from `.env`):
  ```
  "SELECT reason, count(*) FROM quarantine GROUP BY reason ORDER BY 2 DESC;" | docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
  ```
- **What is normal:** about 0.5% of rows (2,090 of 410,031 in the clean rebuild, `evidence/clean_rebuild.txt`). The split by reason is in the query above; compare against it rather than a number from memory.
- **When to act (a starting point I chose, to be confirmed with the client):** a reason that suddenly dominates, or the total passing about 2% of a day's rows. That is a finding about the feed, not something the job fixes. Tell the web team which reason and which `source_file` values, from the same table.
- **Never delete from `quarantine` to make a check pass**; the reconcile script counts these rows.

## Housekeeping and re-sending files

- Processed files move to `checkpoints/archive` (never deleted); the newest 100 stay in `landing`. A file moves only after the database has committed it.
- **Do not** move or delete files from `landing` by hand. If a file disappears after Spark listed it and before it read it, Spark skips it without an error (seen in testing: `evidence/vanished_files_finding.txt`). The reconcile catches it with `every file on disk was ingested`; the fix is to copy the file back in under a **new** name.
- Replay an older afternoon: `python event_generator.py --replay ./checkpoints/archive --out ./landing`. It is safe to repeat (proved: `evidence/dup_proof.txt`).
- Running the simulator again with the **same cohort** re-sends the same event ids with new times; it is not new data. It cannot be used to make fresh events.

## Known limits

- Everything (job, alert, housekeeping) runs in one container: if the container dies, nobody is emailed. Check `status.py` after any machine restart.
- Nothing restarts a dead job by itself.
- The alert and the Mailpit inbox are local; a real mail relay is not set up.
- 30 seconds holds up to about 300 events per second on 2 CPUs and 4 GB (600 is borderline, 1,200 fails), and only while the landing folder stays small.
- Who to call: the data engineer for the job and the tables, the web team for a feed that stopped.
