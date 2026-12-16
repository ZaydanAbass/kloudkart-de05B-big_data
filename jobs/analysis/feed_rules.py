"""Reference (plain Python) implementation of the feed-cleaning rules.

The streaming job implements the same rules in Spark SQL. This module is a
second, independent implementation used to profile the feed and to check the
database against the raw files (analysis/reconcile.py). If the two disagree,
one of them has a bug.
"""

from __future__ import annotations

import csv
import datetime as dt
import re
from decimal import Decimal, InvalidOperation

H = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
N_FIELDS = len(H)

TYPE_MAP = {
    "view": "view",
    "product_view": "view",
    "page_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    "checkout": "purchase",
}
CATEGORIES = ["Phones and Accessories", "Appliances", "Fashion", "Groceries"]
CAT_MAP = {c.lower(): c for c in CATEGORIES}

_UTC = dt.timezone.utc  # noqa: UP017


def split_line(line: str) -> list[str]:
    rows = list(csv.reader([line]))
    return rows[0] if rows else []


def parse_time(s: str):
    s = (s or "").strip()
    try:
        if re.fullmatch(r"\d{13}", s):
            return dt.datetime.fromtimestamp(int(s) / 1000, _UTC)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", s):
            return dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=_UTC)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00", s):
            return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=_UTC)
        if re.fullmatch(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}", s):
            return dt.datetime.strptime(s, "%d/%m/%Y %H:%M").replace(tzinfo=_UTC)
    except (ValueError, OverflowError, OSError):
        return None
    return None


def parse_price(raw: str, currency: str):
    """Return (price in cedis or None, flags)."""
    flags = []
    p = (raw or "").strip()
    if p.startswith("GHS"):
        p = p[3:].strip()
        flags.append("price_had_currency_text")
    if "," in p:
        p = p.replace(",", "")
        flags.append("price_had_thousands_separator")
    try:
        val = Decimal(p)
    except (InvalidOperation, ValueError):
        return None, ["price_unusable"]
    if not val.is_finite():
        return None, ["price_unusable"]
    cur = (currency or "").strip()
    if cur == "GHp":
        val = (val / 100).quantize(Decimal("0.01"))
        flags.append("price_from_pesewas")
    elif cur != "GHS":
        return None, ["price_unusable"]
    return val.quantize(Decimal("0.01")), flags


def classify(line: str):
    """Return ("valid", row_dict) or ("quarantine", reason)."""
    f = split_line(line)
    if len(f) < N_FIELDS:
        return "quarantine", "truncated_row"
    r = dict(zip(H, [x for x in f[:N_FIELDS]]))
    if not r["event_id"].strip():
        return "quarantine", "missing_event_id"
    ts = parse_time(r["event_time"])
    if ts is None:
        return "quarantine", "bad_event_time"
    etype = TYPE_MAP.get(r["event_type"].strip().lower())
    if etype is None:
        return "quarantine", "unknown_event_type"
    cat_key = re.sub(r"\s+", " ", r["category"].strip().lower().replace("&", "and"))
    cat = CAT_MAP.get(cat_key)
    if cat is None:
        return "quarantine", "unknown_category"

    flags = []
    price, pflags = parse_price(r["unit_price"], r["currency"])
    flags += pflags
    try:
        qty = int(r["quantity"].strip())
    except ValueError:
        qty = None
    if qty is None or qty <= 0:
        qty = None
        flags.append("quantity_not_positive")
    if not r["session_id"].strip():
        flags.append("session_id_missing")
    if not r["product_id"].strip():
        flags.append("product_id_missing")
    if cat != r["category"]:
        flags.append("category_respelled")
    city = re.sub(r",.*$", "", r["city"]).strip()
    if city != r["city"].strip():
        flags.append("city_suffix_removed")
    return "valid", {
        "event_id": r["event_id"].strip(),
        "event_time": ts,
        "session_id": r["session_id"].strip() or None,
        "customer_id": r["customer_id"].strip() or None,
        "product_id": r["product_id"].strip() or None,
        "category": cat,
        "event_type": etype,
        "quantity": qty,
        "unit_price": price,
        "device": r["device"].strip(),
        "city": city,
        "flags": sorted(flags),
    }


def iter_file_rows(path):
    """Yield data lines of one file (header lines and blanks dropped)."""
    with open(path, newline="", encoding="utf-8", errors="replace") as fh:
        text = fh.read()
    for line in text.splitlines():
        if not line.strip() or line.startswith("event_id,"):
            continue
        yield line
