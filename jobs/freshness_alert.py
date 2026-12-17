#!/usr/bin/env python3
"""Freshness alert: tells a person when the live numbers stop being fresh.

    docker compose exec -d spark python3 /opt/kloudkart/jobs/freshness_alert.py

Two conditions, each with its own state:
  stale      a file landed more than THRESHOLD_S ago and is still not queryable
             (job slow, stuck or dead; measured from the landing folder against
             ingest_audit, so it also works when the job is not running at all)
  feed_quiet no file has landed for FEED_QUIET_S (the web team's feed stopped;
             the job is fine, a different person acts)
Behaviour (to avoid an alert that fires every minute of a flash sale):
  - checks every CHECK_S seconds
  - fires only after CONFIRM_CHECKS consecutive breaches (ignores one slow batch)
  - sends ONE email when it fires, ONE reminder at most every REPEAT_S while it
    keeps firing, and ONE "resolved" email after CLEAR_CHECKS healthy checks
Email goes to the Mailpit container (SMTP, no credentials). Connection details
for PostgreSQL come from the PG* environment variables, never from this file.
"""

from __future__ import annotations

import json
import os
import smtplib
import time
from email.message import EmailMessage

import psycopg

LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
THRESHOLD_S = float(os.environ.get("ALERT_THRESHOLD_S", "30"))
CHECK_S = float(os.environ.get("ALERT_CHECK_S", "15"))
CONFIRM_CHECKS = int(os.environ.get("ALERT_CONFIRM_CHECKS", "2"))
CLEAR_CHECKS = int(os.environ.get("ALERT_CLEAR_CHECKS", "2"))
REPEAT_S = float(os.environ.get("ALERT_REPEAT_S", "900"))
FEED_QUIET_S = float(os.environ.get("ALERT_FEED_QUIET_S", "120"))
SMTP_HOST = os.environ.get("ALERT_SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("ALERT_SMTP_PORT", "1025"))
MAIL_FROM = os.environ.get("ALERT_FROM", "kloudkart-alerts@localhost")
MAIL_TO = os.environ.get("ALERT_TO", "data-oncall@localhost")

ACTIONS = {
    "stale": (
        "Live numbers are late. First response (data on-call): check the streaming job is "
        "running and processing (runbook.md, 'Freshness alert fired'); do not restart it "
        "before reading its log, a restart is safe but hides the cause."
    ),
    "feed_quiet": (
        "No new files are landing. The job is not necessarily at fault. First response "
        "(web team contact): check the storefront export is running; nothing to do "
        "on the pipeline."
    ),
}


def landing_state():
    """(oldest not-yet-queryable file age in s, its name, newest file age in s, file count)"""
    files = {}
    with os.scandir(LANDING) as it:
        for e in it:
            if e.name.startswith("events_") and e.name.endswith(".csv"):
                files[e.name] = e.stat().st_mtime
    if not files:
        return 0.0, None, None, 0
    with psycopg.connect(connect_timeout=5) as conn:
        done = {r[0] for r in conn.execute("SELECT source_file FROM ingest_audit")}
    now = time.time()
    pending = {n: t for n, t in files.items() if n not in done}
    if pending:
        name = min(pending, key=pending.get)
        oldest = now - pending[name]
    else:
        name, oldest = None, 0.0
    return oldest, name, now - max(files.values()), len(pending)


def send(subject, body):
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = MAIL_FROM, MAIL_TO, subject
    msg.set_content(body)
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as s:
        s.send_message(msg)


def main():
    cond = {k: {"bad": 0, "ok": 0, "firing": False, "last_sent": 0.0, "since": None} for k in ACTIONS}
    print(
        json.dumps(
            {
                "started": True,
                "threshold_s": THRESHOLD_S,
                "check_s": CHECK_S,
                "confirm": CONFIRM_CHECKS,
                "clear": CLEAR_CHECKS,
                "repeat_s": REPEAT_S,
            }
        ),
        flush=True,
    )
    while True:
        try:
            oldest, name, newest_age, pending = landing_state()
            err = None
        except Exception as exc:  # database or folder unreachable counts as stale
            oldest, name, newest_age, pending, err = THRESHOLD_S + 1, None, None, 0, str(exc)[:120]
        breach = {"stale": oldest > THRESHOLD_S, "feed_quiet": newest_age is not None and newest_age > FEED_QUIET_S}
        detail = {
            "stale": f"oldest unprocessed file {name or 'n/a'} is {oldest:.0f}s old "
            f"({pending} file(s) waiting; threshold {THRESHOLD_S:.0f}s)" + (f"; check error: {err}" if err else ""),
            "feed_quiet": f"newest file landed {newest_age or 0:.0f}s ago (threshold {FEED_QUIET_S:.0f}s)",
        }
        now = time.time()
        for k, st in cond.items():
            if breach[k]:
                st["bad"], st["ok"] = st["bad"] + 1, 0
            else:
                st["ok"], st["bad"] = st["ok"] + 1, 0
            if not st["firing"] and st["bad"] >= CONFIRM_CHECKS:
                st["firing"], st["since"], st["last_sent"] = True, now, now
                send(f"[FIRING] Kloud Kart live numbers: {k}", f"{detail[k]}\n\n{ACTIONS[k]}")
                print(json.dumps({"event": "fired", "condition": k, "detail": detail[k]}), flush=True)
            elif st["firing"] and breach[k] and now - st["last_sent"] >= REPEAT_S:
                st["last_sent"] = now
                send(
                    f"[STILL FIRING] Kloud Kart live numbers: {k}",
                    f"Firing for {(now - st['since']) / 60:.0f} min.\n{detail[k]}",
                )
                print(json.dumps({"event": "reminder", "condition": k}), flush=True)
            elif st["firing"] and st["ok"] >= CLEAR_CHECKS:
                send(
                    f"[RESOLVED] Kloud Kart live numbers: {k}",
                    f"Back to normal after {(now - st['since']) / 60:.1f} min.\n{detail[k]}",
                )
                print(
                    json.dumps({"event": "cleared", "condition": k, "minutes": round((now - st["since"]) / 60, 1)}),
                    flush=True,
                )
                st["firing"], st["since"] = False, None
        print(
            json.dumps(
                {
                    "t": time.strftime("%H:%M:%S"),
                    "stale_s": round(oldest),
                    "pending": pending,
                    "firing": [k for k, s in cond.items() if s["firing"]],
                }
            ),
            flush=True,
        )
        time.sleep(CHECK_S)


if __name__ == "__main__":
    main()
