"""Command line interface for SQLite Job Queue Lite."""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Any, Sequence

from .queue import Queue, QueueError, encode_jobs


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sqlite-job-queue",
        description="Dependency-free SQLite job queue CLI.",
    )
    parser.add_argument("--db", required=True, help="Path to the SQLite database.")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Create the database schema.")

    enqueue = sub.add_parser("enqueue", help="Enqueue a JSON payload.")
    enqueue.add_argument("payload", help="JSON payload, for example '{\"id\":1}'.")
    enqueue.add_argument("--queue", default="default")
    enqueue.add_argument("--delay", type=float, default=0.0)
    enqueue.add_argument("--max-attempts", type=int, default=3)

    lease = sub.add_parser("lease", help="Lease one ready job.")
    lease.add_argument("--queue", default="default")
    lease.add_argument("--visibility-timeout", type=float, default=60.0)

    ack = sub.add_parser("ack", help="Acknowledge a leased job.")
    ack.add_argument("job_id", type=int)
    ack.add_argument("lease_token")

    fail = sub.add_parser("fail", help="Fail a leased job.")
    fail.add_argument("job_id", type=int)
    fail.add_argument("lease_token")
    fail.add_argument("--error", default=None)
    fail.add_argument("--delay", type=float, default=0.0)

    retry = sub.add_parser("retry", help="Retry a dead or leased job.")
    retry.add_argument("job_id", type=int)
    retry.add_argument("--delay", type=float, default=0.0)
    retry.add_argument("--reset-attempts", action="store_true")

    dead = sub.add_parser("dead-letter", help="Move a job to dead-letter state.")
    dead.add_argument("job_id", type=int)
    dead.add_argument("--error", default=None)

    sub.add_parser("reap", help="Release expired leases.")

    stats = sub.add_parser("stats", help="Show queue metrics.")
    stats.add_argument("--queue", default=None)

    jobs = sub.add_parser("jobs", help="List jobs.")
    jobs.add_argument("--queue", default=None)
    jobs.add_argument("--status", default=None)
    jobs.add_argument("--limit", type=int, default=20)

    worker = sub.add_parser("worker", help="Run a simple worker loop.")
    worker.add_argument("--queue", default="default")
    worker.add_argument("--visibility-timeout", type=float, default=60.0)
    worker.add_argument("--poll-interval", type=float, default=1.0)
    worker.add_argument("--once", action="store_true")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    queue = Queue(args.db)

    try:
        result = _run(args, queue)
    except (ValueError, QueueError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2

    if result is not None:
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


def _run(args: argparse.Namespace, queue: Queue) -> dict[str, Any] | None:
    if args.command == "init":
        queue.init()
        return {"ok": True}

    if args.command == "enqueue":
        payload = json.loads(args.payload)
        job_id = queue.enqueue(
            payload,
            queue=args.queue,
            delay=args.delay,
            max_attempts=args.max_attempts,
        )
        return {"ok": True, "id": job_id}

    if args.command == "lease":
        job = queue.lease(queue=args.queue, visibility_timeout=args.visibility_timeout)
        return {"ok": True, "job": job.__dict__ if job else None}

    if args.command == "ack":
        return {"ok": queue.ack(args.job_id, args.lease_token)}

    if args.command == "fail":
        status = queue.fail(
            args.job_id,
            args.lease_token,
            error=args.error,
            delay=args.delay,
        )
        return {"ok": True, "status": status}

    if args.command == "retry":
        return {
            "ok": queue.retry(
                args.job_id,
                delay=args.delay,
                reset_attempts=args.reset_attempts,
            )
        }

    if args.command == "dead-letter":
        return {"ok": queue.dead_letter(args.job_id, error=args.error)}

    if args.command == "reap":
        return {"ok": True, "requeued": queue.reap_expired()}

    if args.command == "stats":
        return {"ok": True, "stats": queue.stats(queue=args.queue)}

    if args.command == "jobs":
        jobs = queue.list(queue=args.queue, status=args.status, limit=args.limit)
        return {"ok": True, "jobs": encode_jobs(jobs)}

    if args.command == "worker":
        return _worker_loop(args, queue)

    raise ValueError(f"unknown command: {args.command}")


def _worker_loop(args: argparse.Namespace, queue: Queue) -> dict[str, Any]:
    processed = 0
    while True:
        job = queue.lease(
            queue=args.queue,
            visibility_timeout=args.visibility_timeout,
        )
        if job is None:
            if args.once:
                return {"ok": True, "processed": processed}
            time.sleep(args.poll_interval)
            continue

        try:
            print(json.dumps({"event": "job", "job": job.__dict__}, ensure_ascii=False))
            queue.ack(job.id, job.lease_token or "")
            processed += 1
        except Exception as exc:  # pragma: no cover - defensive for user workers.
            queue.fail(job.id, job.lease_token or "", error=str(exc), delay=args.poll_interval)
            if args.once:
                raise

        if args.once:
            return {"ok": True, "processed": processed}


if __name__ == "__main__":
    raise SystemExit(main())
