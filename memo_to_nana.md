# Memo to Nana Adjei: live shopper numbers

**Subject:** The live scoreboard works, re-uploads are safe, and it is bigger than you need today.
**From:** Data engineering  **Date:** 17 December 2026
**Confidence:** high on speed and correctness (tested), medium on your real traffic (estimated).

## What I found

New shopper activity shows up about 5 to 9 seconds after the web team's file lands, and never took more than 13 seconds in any of our normal-volume tests. Your target was 30. Counts, purchases and revenue match what we recount independently from the raw files.

The feed had fourteen problems, ranked in `data_findings.md`. The costly ones: repeated order references, prices in pesewas instead of cedis, and events arriving minutes or hours late.

## What I built

A live feed reader that cleans each file and keeps a scoreboard of events per minute, category and type. About 0.5% of rows (cut-off lines, missing references) are set aside and listed, not silently dropped. Late events count in the minute they happened. An email goes to the on-call person within about a minute if the numbers go stale.

**Can a re-upload hurt us? No.** Every event carries its own reference number. The first copy counts; later copies are logged, not added. We re-sent 350 files and also stopped the system mid-work and restarted it: counts and revenue did not move. One caution: about 1,300 of 376,000 events came back with a reference we had seen but *different* details. We keep the first version and log the difference. Someone on your side should say which version is right if revenue depends on it.

## What I recommend

**The system is more than today's volume needs.** We estimate about 1.6 events a second on average. A much simpler program on one ordinary computer handled over 3,000 a second. Ours stayed inside 30 seconds up to about 300 a second, was borderline at 600, and failed at 1,200. A flash sale on top of three times today's traffic (150 a second) stayed well inside, with the slowest file at about 14 seconds. Your average need is about 1.6 a second, so that is far above it, even allowing for busy peaks. I recommend the simpler design unless you expect traffic far beyond these figures or a move to a live message queue; it is cheaper and easier to look after. The one thing that would change this: a confirmed traffic figure far above 1.6 a second.

If the job stops, the scoreboard freezes for a few minutes (about 3 in our rehearsal), then catches up with nothing lost. Today a person restarts it; I recommend making that automatic before go-live.

## What I could not stand behind

- **What "checkout" means.** I counted it as a purchase; if it means "started checkout", purchases are overstated.
- **Finance's day cut-off and time zone.** I used UTC; daily totals could differ at the edges.
- **Prices in "GHp" and odd quantities.** I read GHp as pesewas. Please confirm with the web team.
- **Your true traffic.** 1.6 a second is an estimate from order counts.
- **Half-written files.** We saw no loss, but cannot rule it out without the web team's upload method.
- **Real conditions.** Tests ran on a laptop with a made-up feed, with the alert on the same machine as the job.

**Please confirm:** the meaning of "checkout", Finance's day cut-off, and which design you want.
