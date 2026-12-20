"""Create ONE out-of-order, late file for the late-data proof.

    python jobs/analysis/make_late_file.py landing

The file gets sequence number 000001 (lower than everything already landed, so
it arrives out of order) and holds:
  - 12 NEW events (6 purchases) stamped 3 hours before now  -> must be added,
    each in its own earlier minute, with the scoreboard minutes updated
  - 4 exact copies of rows already in the first landed file   -> must be ignored
Prints the expected effect so the database can be compared with it. Atomic
publish (write hidden file, then rename), like the real feed.
"""

import csv
import datetime as dt
import glob
import os
import sys

landing = sys.argv[1]
existing = sorted(glob.glob(os.path.join(landing, "events_*.csv")))
src = [f for f in existing if os.path.basename(f).split("_")[1] != "000001"][0]
with open(src, newline="", encoding="utf-8") as fh:
    rows = list(csv.reader(fh))


def looks_like_timestamp(value):
    """True for a value shaped like 'YYYY-MM-DD HH:MM:SS' (starts '20' and has a space), not a bad time format."""
    return value[:2] == "20" and " " in value


header, body = rows[0], [r for r in rows[1:] if len(r) == 12 and looks_like_timestamp(r[1])][:4]

base = dt.datetime.now(dt.UTC).replace(tzinfo=None, second=0, microsecond=0) - dt.timedelta(hours=3)
new = []
for i in range(12):
    kind = "purchase" if i % 2 == 0 else "view"
    new.append(
        [
            f"e-late-{i:06d}",
            (base + dt.timedelta(minutes=i * 7)).strftime("%Y-%m-%d %H:%M:%S"),
            f"s-late-{i:03d}",
            "",
            "9001",
            "Appliances",
            kind,
            "1",
            "100.00",
            "GHS",
            "desktop",
            "Accra",
        ]
    )

name = "events_000001_" + dt.datetime.now().strftime("%Y%m%dT%H%M%S") + ".csv"
tmp = os.path.join(landing, "." + name + ".partial")
with open(tmp, "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(header)
    w.writerows(new + body)
os.rename(tmp, os.path.join(landing, name))
print(f"wrote {name}: 12 new events (6 purchases, GHS 600.00 revenue), {len(body)} exact copies of existing rows")
print(f"expected effect: events +12, purchases +6, purchase revenue +600.00, event_duplicates +{len(body)}")
