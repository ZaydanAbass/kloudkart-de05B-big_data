"""Profile a folder of feed files and print the numbers data_findings.md cites.

    python analysis/profile_feed.py <landing_dir> [--max-seq N]

Read-only. Every figure is computed from the files, none typed in.
"""

from __future__ import annotations

import argparse
import collections
import glob
import os
import sys
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import feed_rules as fr  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("landing")
ap.add_argument("--max-seq", type=int, default=0)
a = ap.parse_args()

files = sorted(glob.glob(os.path.join(a.landing, "events_*.csv")))
if a.max_seq:
    files = [f for f in files if int(os.path.basename(f).split("_")[1]) <= a.max_seq]
print(f"files: {len(files)}")

hdr_missing, extra_col, raw_rows = [], [], 0
valid, quar = [], []
rawtype = collections.Counter()
rawcat = collections.Counter()
rawcur = collections.Counter()
timefmt = collections.Counter()
for f in files:
    name = os.path.basename(f)
    first = open(f, encoding="utf-8", errors="replace").readline().rstrip("\r\n")
    if not first.startswith("event_id,"):
        hdr_missing.append(name)
    if first.startswith("event_id,") and "ab_variant" in first:
        extra_col.append(name)
    mtime = os.path.getmtime(f)
    for line in fr.iter_file_rows(f):
        raw_rows += 1
        fields = fr.split_line(line)
        if len(fields) >= fr.N_FIELDS:
            rawtype[fields[6]] += 1
            rawcat[fields[5]] += 1
            rawcur[fields[9]] += 1
            t = fields[1]
            kind = (
                "epoch_ms"
                if t.isdigit() and len(t) == 13
                else "iso_t_offset"
                if "T" in t
                else "dmy_minute"
                if "/" in t
                else "plain"
                if t[:2] == "20" and " " in t
                else "unparseable"
            )
            timefmt[kind] += 1
        kind, res = fr.classify(line)
        if kind == "valid":
            valid.append((name, mtime, line, res))
        else:
            quar.append((name, line, res))

print(f"files without header line: {len(hdr_missing)}  files with extra ab_variant column: {len(extra_col)}")
print(f"data rows: {raw_rows}")
print(f"valid rows: {len(valid)}   quarantined rows: {len(quar)}   check sum: {len(valid) + len(quar)}")
print("quarantine reasons:", dict(collections.Counter(r for _, _, r in quar)))
print("raw event_type spellings:", dict(rawtype.most_common()))
print("raw category spellings (non-canonical only):", {k: v for k, v in rawcat.items() if k not in fr.CATEGORIES})
print("raw currency:", dict(rawcur))
print("raw time formats:", dict(timefmt))
print("flag counts (valid rows):", dict(collections.Counter(fl for *_, r in valid for fl in r["flags"]).most_common()))

# duplicates: first occurrence wins, ordered by file name (= arrival order)
by_id = collections.defaultdict(list)
for name, mtime, line, r in valid:
    by_id[r["event_id"]].append((name, line, r))


def payload(r):
    return (
        r["event_time"],
        r["session_id"],
        r["customer_id"],
        r["product_id"],
        r["category"],
        r["event_type"],
        r["quantity"],
        r["unit_price"],
        r["device"],
        r["city"],
    )


dups = {k: v for k, v in by_id.items() if len(v) > 1}
same_file_same = same_file_diff = cross_same = cross_diff = 0
for k, rows in dups.items():
    first = rows[0]
    for other in rows[1:]:
        same_payload = payload(first[2]) == payload(other[2])
        same_file = first[0] == other[0]
        if same_file and same_payload:
            same_file_same += 1
        elif same_file:
            same_file_diff += 1
        elif same_payload:
            cross_same += 1
        else:
            cross_diff += 1
print(f"distinct event_ids (valid): {len(by_id)}  repeated ids: {len(dups)}  extra rows: {len(valid) - len(by_id)}")
print(
    f"extra rows: same file identical={same_file_same}  same file different content={same_file_diff}  "
    f"other file identical={cross_same}  other file DIFFERENT content={cross_diff}"
)

winners = [rows[0] for rows in by_id.values()]
tcount = collections.Counter(r["event_type"] for _, _, r in winners)
print("deduplicated events by type:", dict(tcount))


# revenue effects on purchases
def rev(rs, naive=False):
    tot = Decimal(0)
    for r in rs:
        if r["event_type"] != "purchase" or r["quantity"] is None or r["unit_price"] is None:
            continue
        tot += r["quantity"] * r["unit_price"]
    return tot


all_purch = [r for _, _, _, r in valid if r["event_type"] == "purchase"]
win_purch = [r for _, _, r in winners if r["event_type"] == "purchase"]
print(f"purchase rows (all valid rows): {len(all_purch)}   after dedup: {len(win_purch)}")
print(f"purchase revenue GHS, all rows incl. duplicates: {rev(all_purch)}")
print(f"purchase revenue GHS, deduplicated (correct): {rev(win_purch)}")
pes = [r for r in win_purch if "price_from_pesewas" in r["flags"]]
print(
    f"purchases priced in pesewas: {len(pes)}  revenue if read as cedis: "
    f"{sum((r['quantity'] or 0) * (r['unit_price'] or 0) * 100 for r in pes)}  correct: {rev(pes)}"
)
print(
    "purchases with unusable price or quantity (counted, revenue unknown):",
    sum(1 for r in win_purch if r["unit_price"] is None or r["quantity"] is None),
)
# what a "purchase"-only match would miss
buy_total = sum(v for k, v in rawtype.items() if k.lower() in ("purchase", "checkout"))
print(
    f"purchase rows by spelling: exactly 'purchase' {rawtype['purchase']}, "
    f"any case of 'purchase' {sum(v for k, v in rawtype.items() if k.lower() == 'purchase')}, "
    f"'checkout' {rawtype['checkout']}, total {buy_total}"
)
qt = collections.Counter()
for _, line, reason in quar:
    f = fr.split_line(line)
    t = fr.TYPE_MAP.get(f[6].strip().lower(), "unknown") if len(f) > 6 else "unknown (cut before event_type)"
    qt[(reason, t)] += 1
print("quarantined rows by reason and event type:", dict(qt))

# lateness: file landing time (mtime, UTC) minus event_time
buckets = collections.Counter()
daycross = 0
late_purchases = 0
for name, mtime, line, r in valid:
    import datetime as dt

    landed = dt.datetime.fromtimestamp(mtime, dt.timezone.utc)  # noqa: UP017
    d = (landed - r["event_time"]).total_seconds()
    b = (
        "future (event after landing)"
        if d < -60
        else "0-60s"
        if d <= 60
        else "1-30 min"
        if d <= 1800
        else "30 min-2 h"
        if d <= 7200
        else "over 2 h"
    )
    buckets[b] += 1
    if d > 60 and r["event_type"] == "purchase":
        late_purchases += 1
    if landed.date() != r["event_time"].date():
        daycross += 1
print("landing minus event time:", dict(buckets))
print(f"purchase rows landing more than 60 s after their event time: {late_purchases}")
print(f"events whose UTC calendar day differs from the day the file landed: {daycross}")
print(
    "customer_id blank on valid rows:",
    sum(1 for *_, r in valid if r["customer_id"] is None),
    " of which view:",
    sum(1 for *_, r in valid if r["customer_id"] is None and r["event_type"] == "view"),
    " purchase:",
    sum(1 for *_, r in valid if r["customer_id"] is None and r["event_type"] == "purchase"),
)
print(
    "product_id not in 9001-9026:",
    sum(
        1
        for *_, r in valid
        if r["product_id"] and not (r["product_id"].isdigit() and 9001 <= int(r["product_id"]) <= 9026)
    ),
)
