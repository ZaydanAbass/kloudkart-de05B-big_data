# Post-mortem: live feed job killed during a busy feed (Drill 1)

**Status:** written from our own rehearsal of Drill 1 (evidence below). If the instructor's drill runs differently, replace the timeline with the real one and keep the structure.
**Blameless:** this describes how the system behaved, not who did what.
**Severity:** the scoreboard was stale for about 3 minutes 4 seconds. No data was lost, none was counted twice.

Times are UTC on 2026-12-17. Spark container: 2 CPUs / 4 GB. Source files: `evidence/drill1_rehearsal.txt` and `evidence/drill1_freshness_impact.txt`.

## What happened (plain words)

The job that reads new feed files and writes them to the database was stopped abruptly while the feed was running at about 400 events a second (16 times the normal test rate). The freshness alert emailed 41 seconds later. Someone restarted the job 24 seconds after that. The job then worked through the files that had piled up and the scoreboard caught up. A full check afterwards showed every file ingested, every row accounted for, and revenue identical on both sides (GHS 20,618,980.89).

## Timeline

| Time | What happened |
|---|---|
| 07:33:48 | Live feed starts at 400 events/s. |
| 07:34:09 | The job is killed without warning (`kill -9`). |
| 07:34:10 | Checkpoint inspected: the last batch planned (306) is also committed, so no batch was half-done. |
| 07:34:50 | Alert email `[FIRING] stale` sent, 41 s after the kill. |
| 07:35:14 | Job restarted from the same checkpoint (24 s after the alert). |
| 07:37:13 | Catch-up batch 307 committed: 431 files, 35,612 rows (Spark 26.13 s, database 5.57 s). |
| 07:37:14 | Full reconcile: ALL PASSED over 5,049 files / 406,864 rows. |

## Effect on Nana's numbers

- 437 files landed during the drill. 431 took longer than 30 s to become queryable. Worst 202.9 s, average 158.3 s.
- Stale window: about 3 min 4 s (kill at 07:34:09, last late file committed 07:37:13).
- Rows lost: 0. Rows counted twice: 0. Scoreboard and events agree (0 mismatches).
- The 30-second promise was broken for those 3 minutes. It was met again as soon as the backlog cleared.

## Why it took 3 minutes (contributing factors)

1. **One job, no automatic restart.** Nothing brought it back; a person had to.
2. **Detection was fast but the fix waited on a human.** 41 s to detect, 24 s to act in the rehearsal. A real on-call person may take longer.
3. **The restart is slow when files have piled up.** The job re-reads the folder listing, then one big batch of 431 files took about 32 s. Longer outage means a bigger first batch.
4. **The test feed was 16 times the normal rate**, so more files piled up per second than a normal day would produce.
5. **The alert runs in the same container as the job.** If the whole container died, the alert would die with it. It worked here because only the job process was killed.

## What went well

- The alert fired on its own and said what to check first.
- The checkpoint let the job continue where it stopped; we did not re-send or delete anything.
- Duplicate safety held: no row doubled, even though a restart can re-run a batch.
- `status.py` showed DOWN straight away and the reconcile gave a yes/no answer on correctness.

## What we got lucky on (honest limits)

- **The kill landed between batches**, so nothing was in flight. The harder case is a kill in the middle of a batch. We saw that case once in an earlier rehearsal that was cut short by the laptop sleeping overnight (batch 304: all its files were already in the database, but Spark had not recorded the batch as finished). The data was fully correct after restart, but that run is not kept as evidence. The runbook explains how to tell the two cases apart.
- We killed only the job process, not the container or the database.

## Follow-ups

Dates are assumptions for planning, not commitments from anyone.

| Action | Owner | Target |
|---|---|---|
| Restart the job automatically if it exits (container restart policy or a small supervisor). | Data engineer | Before go-live |
| Move the freshness alert to its own container, so it survives the job's container. | Data engineer | Before go-live |
| Confirm who is on call for `data-oncall` and that the alert email reaches them outside office hours. | Data on-call lead | Before go-live |
| Repeat the drill with a kill in the middle of a batch and keep that run as evidence. | Data engineer | Next sprint |
| Archive processed files on a schedule (already built, see `improvement.md`) so a restart lists fewer files. | Data engineer | Before go-live |
| Tell the web team that a feed-quiet alert may be theirs to look at. | Data on-call | Before go-live |

## What we would tell Nana

If the job stops, the scoreboard freezes and an email goes to the on-call person within about a minute. Once it is restarted it catches up by itself in a few minutes, and the numbers end up exactly right. Today a person has to restart it; the first follow-up removes that step.
