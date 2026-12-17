"""Starts everything in the order it must start. Run from the project folder:

    python run_all.py

Passwords come from .env through docker compose; none appears here.
The order matters: the job creates its tables on first start, so the alert and
the housekeeping loop (which read those tables) start after it.
Then start the feed from the host (see README):
    python event_generator.py --cohort cohort_1 --out ./landing
"""

from __future__ import annotations

import subprocess
import sys
import time

LOGS = "/opt/kloudkart/checkpoints/logs"
JOBS = "/opt/kloudkart/jobs"


def run(args: list[str]) -> None:
    print("+", " ".join(args), flush=True)
    subprocess.run(args, check=True)


def start_in_container(command: str) -> None:
    run(["docker", "compose", "exec", "-d", "spark", "sh", "-c", command])


def main() -> int:
    run(["docker", "compose", "up", "-d", "--build"])
    start_in_container(f"mkdir -p {LOGS}; spark-submit {JOBS}/stream_events.py >> {LOGS}/stream.log 2>&1")
    time.sleep(60)  # let the job create its tables before the alert and housekeeping read them
    start_in_container(f"python3 {JOBS}/freshness_alert.py >> {LOGS}/alert.log 2>&1")
    start_in_container(f"python3 {JOBS}/archive_processed.py >> {LOGS}/archive.log 2>&1")
    run(["docker", "compose", "exec", "spark", "python3", f"{JOBS}/status.py"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
