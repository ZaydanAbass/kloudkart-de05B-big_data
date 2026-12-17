# ADR-003: Accept every late event at any age, place it in its own minute and day, and list it

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Zaydan

## Context

Events reach the folder after they happened. In the main live run (cohort_1, 21,628 distinct events, `evidence/late_data_stats.txt`):

| Landed after the event by | Events | Share |
|---|---|---|
| more than 2 minutes | 759 | 3.5% |
| more than 30 minutes | 84 | 0.39% (all of them more than 2 hours; the longest was 30.0 hours) |
| a different UTC day than the day the file landed | 28 | 0.13% |

20 of the 759 are purchases. The generator's own header describes "late by minutes" and "very late" events **[source]**. Whole files can also arrive out of numeric order or days later (the re-upload and the late-file test in ADR-002).

Nana's rule is that a day's purchases must match Finance exactly. Finance books a purchase on the day it happened, not the day we heard about it **[assumption: not confirmed with Finance; to ask]**.

## Decision

- **No lateness limit on acceptance.** Every valid event is stored with its own `event_time`, however old, and counted in its own minute and day. There is no watermark in the job.
- The scoreboard minute an event belongs to is **recomputed** when the event lands (ADR-002), so a late event corrects an earlier minute instead of being dropped or added to "now".
- "Late" is a label, not a filter: `v_late_events` lists events that landed more than 2 minutes after they happened, with their lateness and whether they crossed a UTC day. Two minutes is the shortest delay the feed's "late by minutes" events show (2 to 24 minutes **[source]**), so it separates normal 0-25 s stamping from real lateness.
- The job's one real threshold is the 30-second freshness bar, which concerns how fast a file becomes queryable, not how old its events are.
- **Why "no watermark" does not cost what it usually costs.** A watermark exists to let Spark forget old windows, because a Spark aggregation otherwise keeps every window's state in memory and in the checkpoint for ever, until the job dies. This job holds **no aggregation state in Spark**: the scoreboard lives in PostgreSQL and is recomputed from `events`, and the checkpoint records only which files have been read. So accepting an event of any age costs one indexed re-count of one cell, not memory.
- **What a watermark would have dropped, counted:** a 10-minute watermark would have silently discarded 84 events (0.39%) in a 14-minute run (table above). Under this design the number dropped for lateness is **zero**, and the late events are reported instead (`v_late_events`).
- **The limit I am choosing, stated:** no age limit. What bounds it is the database key (ADR-002) and disk, not a time threshold. If the client later names a cut-off (Finance closing a day), that becomes the threshold and this ADR is revisited (see "What would make me revisit this").

## Alternatives considered

### Alternative A: a watermark (for example 10 minutes) and drop anything older
- **Attractive:** the standard streaming design; bounded state; every number "final" after 10 minutes.
- **Rejected (measured):** it would silently discard 84 events (0.39%) in a 14-minute run, and a batch of 20 late purchases would have gone missing from the Finance match. Dropping is the opposite of Nana's priority. With no state in Spark there is nothing to bound.

### Alternative B: accept late events but put them in the current minute
- **Rejected:** the day's totals would still match, but the minute-by-minute shape (the flash-sale signal) would be wrong, and the 28 events that cross a day boundary would shift one day's revenue into another.

### Alternative C: a long watermark (24 or 48 hours)
- **Rejected:** the feed's lateness reached 30 hours, so any chosen number is a guess about a bound nobody has promised, and a re-upload after an outage can be older still. An unbounded rule is the only one that is always right here.

## Consequences

- **What this buys:** totals by event day that match the events that happened, however they arrive; no silent loss; late arrivals are visible.
- **What this costs:** a published "yesterday" can change after it was read: 28 events in the run changed a day other than the day they landed. Nothing in the pipeline marks a day as closed. A reader who needs frozen numbers must cut a snapshot at a time of their choosing; the live scoreboard is deliberately not frozen. Scoreboard cells for old minutes are rewritten (99 old-minute cells in the run), a small extra cost per late event.
- **What it costs the client if I am wrong:** if Finance closes the day at midnight and ignores later events, the scoreboard would differ from Finance's by the day-crossing events (28 of 21,628 in this run, 0.13%, including their purchases) until Finance's rule is known.
- **What would make me revisit this:** Finance naming a cut-off time; a published daily report that must not change (then add a "closed" marker and route later events to an adjustment table); a source that legitimately sends corrections.

## What this survives

- Lateness of any age, and out-of-order files (ADR-002 tests).
- It does not give "final" numbers for the current day: the last minutes and any recent day can still move.
- **At 3× today's volume:** acceptance costs nothing extra; the late share of 3.5% means about 3× as many old-minute rewrites, which the recompute handles per touched cell.
