# Data findings: the shopper-event feed (cohort_1)

**Scope and evidence.** Run 1: `event_generator.py --cohort cohort_1 --minutes 3`, 60 files (seq 2-61). All counts below come from `python jobs/analysis/profile_feed.py landing --max-seq 61` (output kept in `evidence/feed_profile_run1.txt`), which uses a plain-Python reference of the cleaning rules (`jobs/analysis/feed_rules.py`). The pipeline (Spark SQL) implements the same rules and is checked against this reference row by row (`jobs/analysis/reconcile.py`). Evidence labels: **[measured]** = counted in run 1; **[source]** = read from the generator code, not seen in run 1; **[inferred]** = my reasoning, not measured.

One run is a sample. Rates on a 3-minute sample (about 4,700 rows, 127 purchases) are indicative; the pipeline is re-reconciled on larger runs (see `latency_report.md`).

## Reconciliation (every row accounted for)

| Step | Rows |
|---|---|
| Data rows in 60 files (header lines excluded) | 4,718 |
| Quarantined (cannot be trusted as an event) | 22 (10 truncated, 12 bad timestamp) |
| Valid rows | 4,696 |
| of which repeat an `event_id` already seen (duplicates) | 37 |
| **Distinct events** | **4,659** (3,951 views, 582 cart adds, 126 purchases) |

4,718 = 22 + 37 + 4,659. Nothing is dropped silently: every row is an event, a counted duplicate, or a quarantined row.

## Findings: problems, ranked by danger to revenue

| # | Problem | How detected | Size in run 1 | Effect on Nana's numbers if uncaught | Handling in pipeline |
|---|---|---|---|---|---|
| 1 | **Same `event_id` sent again with different content** (11 rows, 36 repeated ids overall) | Group by `event_id`, compare other columns | 11 rows in a later file carry an id already used, but with different type/product/price **[measured]** | A "latest row wins" upsert would **overwrite a real purchase with unrelated data** (or the reverse). Silent and untraceable. | First-seen row wins (file order); later row stored in `event_duplicates` with `same_payload=false` for inspection |
| 2 | **Exact duplicate rows** (26 in the same file; whole-afternoon re-upload via `--replay`) | Same id and same content | 26 same-file repeats **[measured]**; one duplicate purchase row = GHS 2,702.68 extra, 0.94% of the run's revenue GHS 288,714.25 **[measured]**. Replay re-sends whole files **[source]** | Purchases and revenue overstated; a replay of half the files would overstate by roughly half. This is the double-counting Nana fears most | `event_id` primary key, insert-or-ignore; scoreboard recomputed from the events table, never incremented |
| 3 | **Prices in pesewas** (`currency = GHp`, price x100) | Currency distinct values; price max 608,335 against a catalogue maximum of about 6,500 | 51 rows (1.1%), 1 purchase: GHS 386.90 would read as 38,690.00 (+38,303.10, **13.3% of the run's revenue from one row**) **[measured]** | Revenue inflated 100x per affected row | Divide by 100 when currency is GHp; flag `price_from_pesewas` |
| 4 | **Purchase has several spellings, and `checkout` is one** | Distinct `event_type` values | 128 purchase rows: `purchase` 64, `PURCHASE` 23, `Purchase` 20, `checkout` 21 **[measured]**. An exact match on `purchase` counts 64 of 128 (50%) | Purchases undercounted by half. **Judgement call:** `checkout` is mapped to purchase because the generator groups it with the purchase spellings **[source]**; if it meant "checkout started", purchases would be overcounted by 21 (about 20%). Not verifiable from the data alone; to confirm with the web team | Case-insensitive map to `purchase` |
| 5 | **Other event-type spellings** (views and cart adds) | Distinct values | 8 further spellings: `view`, `View`, `PAGE_VIEW`, `product_view`; `add_to_cart`, `cart_add`, `AddToCart` **[measured]** | Scoreboard splits one metric across many labels; conversion funnel wrong (Nana's flash-sale signal: carts without purchases) | Map to `view`, `add_to_cart`, `purchase` |
| 6 | **Unusable price or quantity on purchases** | Parse failures | 20 rows with unusable price (`null`, `N/A`, blank; `GHS 240.00` and `1,240.00` are recoverable and are recovered); 31 rows with quantity 0, -1 or -2. 2 deduplicated purchases have unknown revenue **[measured]** | Purchase **count** stays right but revenue silently short if rows are dropped or read as 0 | Row kept and counted; price or quantity set to NULL with a flag; excluded from revenue totals and listed in a view so Finance can chase them |
| 7 | **Unparseable or missing event times** | Parse each of the 4 formats | 12 rows (`not_a_date`, `0000-00-00 00:00:00`, `2026-13-45 99:99:99`, blank): 11 views, 1 purchase **[measured]** | Cannot be placed in a minute or a day. One purchase lost from the day's total | Quarantined with the raw line, never dropped; the purchase can be repaired and replayed |
| 8 | **Late arrivals** | File landing time minus event time | 190 rows (4.0%) land more than 60 s after their event; 167 within 30 min, 23 over 2 h; 4 are purchases; 5 events belong to a different UTC day than the day their file landed **[measured]** | A report cut at midnight misses them; "yesterday" changes after it was published. Dropping late data (watermark) would lose purchases and break the Finance match | Never dropped; written to the event's own minute and day. Scoreboard minutes are recomputed when a late event lands |
| 9 | **Four timestamp formats** | Regex on each value | plain 3,750; ISO with `+00:00` 617; epoch milliseconds 253; `dd/mm/yyyy hh:mm` 79 (minute precision) **[measured]**. 949 rows (20.1%) are not in the plain format | A parser expecting one format nulls 1 in 5 rows. `dd/mm` read as `mm/dd` moves events by months or fails on days over 12 | Explicit parse per pattern, all read as UTC (consistent with landing times: 4,506 of 4,696 valid rows are within 60 s of landing, none in the future) |
| 10 | **Truncated rows** | Field count below 12 (quotes respected) | 10 rows with 4-11 fields **[measured]** | Position-based parsers shift columns; others raise errors or fill nulls and count a half-row as an event | Quarantined |
| 11 | **File with no header line** | First line is not `event_id,...` | 2 of 60 files (3.3%) **[measured]** | A reader set to "first line is header" **silently loses the first data row of those files** (2 rows here) | Header detected per line, not assumed per file |
| 12 | **Category spellings and trailing space** | Distinct `category` values | 26 rows: `fashion`, `phones & accessories`, `PHONES AND ACCESSORIES`, `Phones and accessories`, `Groceries ` **[measured]** | Phantom categories on the scoreboard; real categories undercounted | Normalised to the four categories; flag `category_respelled` |
| 13 | Missing `session_id` (32) or `product_id` (24); city with suffix, e.g. `Tema, Greater Accra` (4) | Blank checks; distinct cities | counts as shown **[measured]** | Session or product reports slightly short; a city appears twice | Kept and flagged; city suffix removed. Counts unaffected |
| 14 | `product_id` outside the catalogue range (50000-59999) | Range check against the ids that dominate the data | 10 rows **[measured]** | Product-level reports would show unknown products; category counts unaffected | Kept as is (no product table to enforce); listed here for the web team |

## Not seen in run 1 but present in the generator **[source]**

- Extra column `ab_variant` (about 1.5% of files): ignored; a reader with a fixed schema in strict mode would fail the file. 0 of 60 files in run 1.
- Files published by copy instead of rename (about 2%): a reader could see a half-written file, and Spark reads each file once, so rows missing from such a read are not read again. A cut-off last row would be quarantined, but whole missing rows would not be noticed. This is a **residual risk not closed in this lab**; it can only be detected by comparing file row counts with the web team.
- `.partial` temporary files: hidden (leading dot); Spark's file source skips them.

## Looked wrong, but is not (things that look wrong but are not)

| Observation | Count | Why it is valid |
|---|---|---|
| Blank `customer_id` | 1,997 valid rows (42.5%); 50 of 127 purchase rows | Guest shoppers. The generator gives about 42% of sessions no customer id **[source]**; a purchase by a guest is plausible. Not quarantined |
| City `Lagos` | 456 rows | One of the generator's normal cities **[source]** (a Nigerian city in a Ghana retailer's feed, still real traffic) |
| Event time before file landing time | 4,506 rows within 60 s | Normal: events are stamped up to 25 s before the batch is written |
| Files arriving out of numeric order / repeated customers and sessions | n/a | Normal feed behaviour |

## Summary: effect in one line

Left uncaught, run 1 would have shown purchases up to **+13.3% in revenue from a single pesewa row**, **about 50% too few purchases** from exact-match spelling, **one duplicate purchase** per three minutes, and a latest-row-wins upsert that **rewrites real purchases with unrelated rows**. The pipeline reduces each to a counted, listed case.

## Could not verify: open questions for the web team and Finance (not verifiable from the feed)

1. Does `checkout` mean a completed purchase? (#4)
2. Are `GHp` prices always pesewas, and are quantity 0 / negative rows refunds? Treated here as bad data, flagged, excluded from revenue.
3. Which time zone and which "day" does Finance use? Assumed UTC (Ghana is UTC+0).
