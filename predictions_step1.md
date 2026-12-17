# Step 1 predictions (written before opening any feed file)

Basis: the generator header and constants only (columns, spelling lists, categories, cities). Generator logic not yet read. Run: `--cohort cohort_1 --minutes 3`.

| # | Prediction | How I will check |
|---|---|---|
| P1 | About 60 files (3 min / ~3 s) of 40-120 rows each: roughly 4,000-7,000 rows | count files and rows |
| P2 | `event_type` has more than 3 distinct values: view / add_to_cart / purchase each appear in several spellings (View, PAGE_VIEW, product_view, cart_add, AddToCart, Purchase, PURCHASE, checkout) | distinct values with counts |
| P3 | Some `event_id` values repeat across or within files (duplicates / re-sends) | group by event_id |
| P4 | Some files have no header line, or extra columns ("a batch may carry extra columns") | read first line and column count per file |
| P5 | Some rows have blank or malformed fields (price, quantity, time, customer_id) | per-column null and parse checks |
| P6 | `currency` is not always one value | distinct values |
| P7 | Some `event_time` values are far from the file's wall-clock time (late events) | compare event_time to file name time |
| P8 | Not every oddity is an error (for example a blank `customer_id` on a view is probably an anonymous shopper) | decide per case, with evidence |

Nothing here is a finding yet. Findings go in `data_findings.md` with counts from the actual run.
