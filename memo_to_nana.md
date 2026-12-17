# Memo to Nana Adjei: live shopper numbers

**From:** Data engineering  **Date:** 17 December 2026

## Short version

The live scoreboard works. New shopper activity shows up about 5 to 7 seconds after the web team's file lands (typical), and in our longest test never took more than 13 seconds at normal busyness. Your target was 30 seconds. The numbers match what we recount from the raw files, and the purchase count and revenue match exactly.

## Can a re-upload hurt us? No.

If the web team sends the same file again, or sends old orders again by mistake, **nothing is counted twice**. Every shopper action carries its own reference number; the first time we see one it counts, and any later copy is set aside and logged, not added. We proved it by deliberately re-sending 350 files and by stopping the system mid-work and restarting it: counts and revenue did not move.

One thing to know: when a repeated reference number arrives with *different* details, we keep the first version and log the difference. In the sample this happened about 1,300 times out of 376,000 events. Someone on your side should decide which version is right if it matters for revenue.

## What we found wrong in the feed

Fourteen problems, ranked in `data_findings.md`. The ones that would have cost you money or trust: repeated order references, prices written in pesewas instead of cedis, and events that arrive minutes or hours late. We fixed what can be fixed safely and set aside about 0.5% of rows that cannot be trusted (cut-off lines, missing references) so you can see them rather than lose them silently. Late events are never thrown away; they are counted in the minute they actually happened.

## Is the system the right size?

**It is more machinery than today's volume needs.** We estimate your real traffic at roughly 1.6 events a second on average. A much simpler program on one ordinary computer handled over 3,000 per second in our test. Our system handled 1,200 per second inside the 30-second target and broke down between 1,200 and 2,400 per second. So we have roughly 700 times more room than you use today. We kept the heavier design because it can grow with a much busier feed (for example, a flash sale or a move to a live message queue). If you do not expect that growth, the simpler design is cheaper to run and easier to look after, and we would recommend it.

## If something breaks

An email goes to the data on-call person within about a minute of the numbers going stale. In our rehearsal the numbers were stale for about 3 minutes, then caught up on their own with nothing lost. Right now a person restarts it; we recommend making that automatic before go-live.

## What we could not verify

- **What "checkout" means.** We counted it as a purchase. If it means "started checkout", purchases are overstated.
- **Finance's cut-off for a "day" and its time zone.** We treated all times as UTC. If Finance uses another cut-off, daily totals will differ at the edges.
- **Prices ending in "GHp" and negative or missing quantities.** We read GHp as pesewas. Please confirm with the web team.
- **Your true traffic.** Our 1.6 per second is an estimate from order counts, not a measurement.
- **Half-written files.** The web team may sometimes show us a file before it is finished. We saw no data lost from this, but we cannot rule it out without their upload method.
- **Real-world conditions.** Tests ran on a laptop with a made-up feed, with the alert and the job on the same machine.

## What we need from you

1. Confirm what "checkout" means.
2. Confirm Finance's day cut-off and time zone.
3. Decide whether to keep this design or choose the simpler one.
