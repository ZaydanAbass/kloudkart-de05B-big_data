"""Starts everything in the order it must start. Run from the project folder:

    python run_all.py

Passwords come from .env through docker compose; none appears here.
The order matters: the job creates its tables on first start, so the alert and
the housekeeping loop (which read those tables) start after the job has
created them. This script waits for the tables (it does not sleep blindly),
stops with an error if the job did not start, and does not start a second copy
of anything that is already running (two copies of the job race on the tables).
Then start the feed from the host (see README):
    python event_generator.py --cohort cohort_1 --out ./landing
"""

from __future__ import annotations

import os
import subprocess
import sys
import time

# Container paths. Defaults match docker-compose.yml; override with environment variables.
JOBS = os.environ.get("KK_JOBS_DIR", "/opt/kloudkart/jobs")
LOGS = os.environ.get("KK_LOGS_DIR", "/opt/kloudkart/checkpoints/logs")
TABLE_WAIT_S = int(os.environ.get("KK_TABLE_WAIT_S", "180"))


def run(args: list[str]) -> None:
    print("+", " ".join(args), flush=True)
    subprocess.run(args, check=True)


def in_container(command: str, detach: bool = False) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "exec"] + (["-d"] if detach else ["-T"]) + ["spark", "sh", "-c", command]
    return subprocess.run(cmd, capture_output=True, text=True)


def is_running(script: str) -> bool:
    """True if a process for this script is already running in the spark container."""
    # the [x] trick stops pgrep matching its own command line
    pattern = f"[{script[0]}]{script[1:]}"
    return in_container(f"pgrep -f '{pattern}'").returncode == 0


def start_once(script: str, command: str) -> None:
    if is_running(script):
        print(f"{script} is already running: not starting a second copy", flush=True)
        return
    run(["docker", "compose", "exec", "-d", "spark", "sh", "-c", command])


def tables_ready() -> bool:
    sql = "SELECT to_regclass('ingest_audit') IS NOT NULL"
    r = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "db",
            "sh",
            "-c",
            f'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "{sql}"',
        ],
        capture_output=True,
        text=True,
    )
    return r.returncode == 0 and r.stdout.strip() == "t"


def wait_for_job() -> None:
    """Wait until the job has created its tables; fail loudly if it never does or if it died."""
    deadline = time.time() + TABLE_WAIT_S
    while time.time() < deadline:
        if tables_ready() and is_running("stream_events.py"):
            print("job is running and its tables exist", flush=True)
            return
        time.sleep(3)
    sys.exit(f"The job did not start within {TABLE_WAIT_S} s. Read {LOGS}/stream.log in the spark container.")


def main() -> int:
    run(["docker", "compose", "up", "-d", "--build"])
    start_once(
        "stream_events.py",
        f"mkdir -p {LOGS}; spark-submit {JOBS}/stream_events.py >> {LOGS}/stream.log 2>&1",
    )
    wait_for_job()
    start_once("freshness_alert.py", f"python3 {JOBS}/freshness_alert.py >> {LOGS}/alert.log 2>&1")
    start_once("archive_processed.py", f"python3 {JOBS}/archive_processed.py >> {LOGS}/archive.log 2>&1")
    run(["docker", "compose", "exec", "spark", "python3", f"{JOBS}/status.py"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
