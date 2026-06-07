"""Example worker.

Run:
    python examples/worker.py --db queue.db
"""

from __future__ import annotations

import argparse
import random
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sqlite_job_queue_lite import Queue  # noqa: E402


def process(payload: object) -> None:
    """Replace this function with your real task handler."""

    print(f"processing: {payload!r}")
    if isinstance(payload, dict) and payload.get("fail_randomly"):
        if random.random() < 0.5:
            raise RuntimeError("simulated transient failure")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("--queue", default="default")
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--visibility-timeout", type=float, default=30.0)
    args = parser.parse_args()

    queue = Queue(args.db)
    while True:
        job = queue.lease(
            queue=args.queue,
            visibility_timeout=args.visibility_timeout,
        )
        if job is None:
            time.sleep(args.poll_interval)
            continue

        try:
            process(job.payload)
        except Exception as exc:
            next_delay = min(60.0, 2**job.attempts)
            status = queue.fail(job.id, job.lease_token or "", error=str(exc), delay=next_delay)
            print(f"failed job {job.id}; status={status}; next_delay={next_delay}")
        else:
            queue.ack(job.id, job.lease_token or "")
            print(f"acknowledged job {job.id}")


if __name__ == "__main__":
    raise SystemExit(main())
