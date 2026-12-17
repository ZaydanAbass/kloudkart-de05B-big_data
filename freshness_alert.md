# Freshness alert

**What it does:** emails the on-call person when the live numbers stop being fresh, once when it starts and once when it ends. Code: `jobs/freshness_alert.py`. Mail goes to the Mailpit container (the lab's mail catcher; web inbox on port 8025) at `data-oncall@localhost`.

## Conditions

| Condition | Meaning | Who acts |
|---|---|---|
| `stale` | a file has been in the folder for more than **30 s** and is still not queryable (job slow, stuck, dead or the database down). The oldest waiting file's age is measured against `ingest_audit`, so it also works when the job is not running at all | data on-call |
| `feed_quiet` | no file has landed for **120 s** (the web team's feed stopped; the job may be fine) | web team contact |

## Behaviour and why

| Setting | Value | Defence |
|---|---|---|
| Threshold | 30 s | The brief's freshness bar. Measured normal maximum was 13.1 s (`latency_report.md`), so 30 s leaves a margin that normal batches do not touch |
| Check interval | 15 s | Half the threshold: a breach is seen within 15 s of crossing it, without querying the database every second |
| Fire after | 2 checks in a row (about 30 s of persistence) | One slow batch (cold start 8-17 s) should not page anyone |
| Clear after | 2 healthy checks in a row | Stops a flapping alert when a backlog drains |
| Messages | one when it fires, one when it clears, one reminder at most every 15 min while it stays down | A flash sale or a long outage produces a handful of emails, not one a minute |
| Counts as stale | a database or folder error in the check itself | If the check cannot look, the numbers cannot be trusted |

## First response (also in the email)

`stale`: open the job log in `checkpoints/logs`, check the job process is running and batches keep arriving (`runbook.md`, "Freshness alert fired"). A restart is safe (ADR-002) but hides the cause, so read the log first. `feed_quiet`: tell the web team; nothing is wrong in the pipeline.

## Shown firing and clearing on a real run (`evidence/alert_mailpit_inbox.txt`, `checkpoints/logs/alert_run2.log`)

| Time (UTC) | Event |
|---|---|
| 20:15 to 20:23 | normal running, 8 minutes: alert silent (`firing: []` on every check) |
| 20:23:23 | streaming job frozen on purpose (the command also froze its own shell, so the freeze lasted 3 min 27 s instead of the 100 s planned) |
| 20:24:11 | **[FIRING] stale**: "oldest unprocessed file events_000166 is 52s old (18 file(s) waiting)"; email received in Mailpit. 48 s after the freeze |
| 20:26:50 | job resumed |
| 20:27:14 | **[RESOLVED] stale**: "back to normal after 3.1 min"; 24 s after the resume |

A second, unplanned firing came from the hard-kill crash test (`evidence/dup_proof.txt`): job killed at 20:35:05, restarted at 20:35:27, **[FIRING]** at 20:35:45 (53 s old file, 97 waiting; 40 s after the kill), **[RESOLVED]** at 20:36:48 after the 98-file catch-up batch (1.1 min). Mailpit holds 4 emails for the two incidents, none repeated.

Two emails for a 3.5-minute outage. The job lost nothing: the frozen period's 70 files were all committed (reconciliation passes, `evidence/dup_proof.txt`).

## Limits

- The alert runs in the same container as the job. If the whole container dies, the alert dies with it and nobody is told. A watcher on a separate machine or a Docker health check would close that; not built.
- Mailpit only catches mail; a real deployment needs a real SMTP relay or a webhook to a chat channel.
- `feed_quiet` has since fired and cleared on real gaps (Mailpit: FIRING 20:40:13, RESOLVED 20:44:23, a 4.2-minute gap between test runs), and `stale` caught two files that were never ingested (`improvement.md`; firing 21:14:12 until they were fixed). Mailpit holds 12 messages for these incidents.
- Not tested: a database outage (the code path exists and counts as `stale`) and the 15-minute reminder (setting only).
