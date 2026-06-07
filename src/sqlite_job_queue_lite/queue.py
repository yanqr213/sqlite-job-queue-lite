"""Core SQLite-backed queue primitives."""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping


class QueueError(RuntimeError):
    """Raised when a queue operation cannot be completed."""


@dataclass(frozen=True)
class Job:
    """A leased or stored job."""

    id: int
    queue: str
    payload: Any
    status: str
    attempts: int
    max_attempts: int
    available_at: float
    leased_until: float | None
    lease_token: str | None
    created_at: float
    updated_at: float
    last_error: str | None


class Queue:
    """A small SQLite job queue.

    Connections are opened per operation, which keeps instances safe to share
    between threads and processes.
    """

    STATUSES = ("queued", "leased", "succeeded", "dead")

    def __init__(self, database: str | Path, *, timeout: float = 30.0) -> None:
        self.database = str(database)
        self.timeout = timeout
        self.init()

    def init(self) -> None:
        """Create or migrate the queue schema."""

        with self._connect() as conn:
            conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA foreign_keys=ON;

                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    queue TEXT NOT NULL DEFAULT 'default',
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'queued'
                        CHECK (status IN ('queued', 'leased', 'succeeded', 'dead')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 3,
                    available_at REAL NOT NULL,
                    leased_until REAL,
                    lease_token TEXT,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_jobs_ready
                    ON jobs (queue, status, available_at, id);

                CREATE INDEX IF NOT EXISTS idx_jobs_leases
                    ON jobs (status, leased_until);

                CREATE INDEX IF NOT EXISTS idx_jobs_stats
                    ON jobs (queue, status);
                """
            )

    def enqueue(
        self,
        payload: Any,
        *,
        queue: str = "default",
        delay: float = 0.0,
        max_attempts: int = 3,
    ) -> int:
        """Add a job and return its id."""

        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        now = self._now()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO jobs (
                    queue, payload, status, attempts, max_attempts, available_at,
                    created_at, updated_at
                )
                VALUES (?, ?, 'queued', 0, ?, ?, ?, ?)
                """,
                (queue, body, max_attempts, now + max(0.0, delay), now, now),
            )
            return int(cur.lastrowid)

    def lease(
        self,
        *,
        queue: str = "default",
        visibility_timeout: float = 60.0,
    ) -> Job | None:
        """Atomically lease one ready job."""

        now = self._now()
        lease_token = uuid.uuid4().hex
        leased_until = now + visibility_timeout
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            self._requeue_expired_locked(conn, now)
            row = conn.execute(
                """
                SELECT id
                FROM jobs
                WHERE queue = ?
                  AND status = 'queued'
                  AND available_at <= ?
                ORDER BY available_at ASC, id ASC
                LIMIT 1
                """,
                (queue, now),
            ).fetchone()
            if row is None:
                conn.commit()
                return None

            conn.execute(
                """
                UPDATE jobs
                SET status = 'leased',
                    lease_token = ?,
                    leased_until = ?,
                    attempts = attempts + 1,
                    updated_at = ?
                WHERE id = ? AND status = 'queued'
                """,
                (lease_token, leased_until, now, row["id"]),
            )
            conn.commit()
            return self.get(int(row["id"]))

    def ack(self, job_id: int, lease_token: str) -> bool:
        """Mark a leased job as succeeded."""

        now = self._now()
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'succeeded',
                    lease_token = NULL,
                    leased_until = NULL,
                    updated_at = ?
                WHERE id = ? AND lease_token = ? AND status = 'leased'
                """,
                (now, job_id, lease_token),
            )
            return cur.rowcount == 1

    def fail(
        self,
        job_id: int,
        lease_token: str,
        *,
        error: str | None = None,
        delay: float = 0.0,
    ) -> str:
        """Fail a leased job.

        Returns the new status: ``queued`` when it will retry, or ``dead`` when
        max attempts have been reached.
        """

        now = self._now()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT attempts, max_attempts
                FROM jobs
                WHERE id = ? AND lease_token = ? AND status = 'leased'
                """,
                (job_id, lease_token),
            ).fetchone()
            if row is None:
                conn.commit()
                raise QueueError("job is not leased with the supplied token")

            if int(row["attempts"]) >= int(row["max_attempts"]):
                status = "dead"
                available_at = now
            else:
                status = "queued"
                available_at = now + max(0.0, delay)

            conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    available_at = ?,
                    lease_token = NULL,
                    leased_until = NULL,
                    last_error = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (status, available_at, error, now, job_id),
            )
            conn.commit()
            return status

    def retry(self, job_id: int, *, delay: float = 0.0, reset_attempts: bool = False) -> bool:
        """Move a dead or leased job back to the queue."""

        now = self._now()
        attempts_expr = "0" if reset_attempts else "attempts"
        with self._connect() as conn:
            cur = conn.execute(
                f"""
                UPDATE jobs
                SET status = 'queued',
                    attempts = {attempts_expr},
                    available_at = ?,
                    lease_token = NULL,
                    leased_until = NULL,
                    updated_at = ?
                WHERE id = ? AND status IN ('dead', 'leased')
                """,
                (now + max(0.0, delay), now, job_id),
            )
            return cur.rowcount == 1

    def dead_letter(self, job_id: int, *, error: str | None = None) -> bool:
        """Move a queued or leased job to the dead-letter state."""

        now = self._now()
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'dead',
                    lease_token = NULL,
                    leased_until = NULL,
                    last_error = COALESCE(?, last_error),
                    updated_at = ?
                WHERE id = ? AND status IN ('queued', 'leased')
                """,
                (error, now, job_id),
            )
            return cur.rowcount == 1

    def reap_expired(self) -> int:
        """Release jobs whose visibility timeout expired."""

        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            count = self._requeue_expired_locked(conn, self._now())
            conn.commit()
            return count

    def get(self, job_id: int) -> Job | None:
        """Fetch a job by id."""

        with self._connect() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._job_from_row(row) if row is not None else None

    def list(
        self,
        *,
        queue: str | None = None,
        status: str | None = None,
        limit: int = 20,
    ) -> list[Job]:
        """List jobs for inspection."""

        clauses: list[str] = []
        params: list[Any] = []
        if queue is not None:
            clauses.append("queue = ?")
            params.append(queue)
        if status is not None:
            if status not in self.STATUSES:
                raise ValueError(f"unknown status: {status}")
            clauses.append("status = ?")
            params.append(status)
        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        params.append(max(1, limit))
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM jobs {where} ORDER BY id DESC LIMIT ?",
                params,
            ).fetchall()
            return [self._job_from_row(row) for row in rows]

    def stats(self, *, queue: str | None = None) -> dict[str, Any]:
        """Return queue counts and ready/dead totals."""

        now = self._now()
        params: list[Any] = []
        queue_where = ""
        if queue is not None:
            queue_where = "WHERE queue = ?"
            params.append(queue)

        counts = {status: 0 for status in self.STATUSES}
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT status, COUNT(*) AS count FROM jobs {queue_where} GROUP BY status",
                params,
            ).fetchall()
            for row in rows:
                counts[str(row["status"])] = int(row["count"])

            ready_params: list[Any] = [now]
            ready_where = "status = 'queued' AND available_at <= ?"
            if queue is not None:
                ready_where += " AND queue = ?"
                ready_params.append(queue)
            ready = conn.execute(
                f"SELECT COUNT(*) AS count FROM jobs WHERE {ready_where}",
                ready_params,
            ).fetchone()["count"]

        total = sum(counts.values())
        return {"queue": queue, "total": total, "ready": int(ready), **counts}

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(
            self.database,
            timeout=self.timeout,
            isolation_level=None,
            check_same_thread=False,
        )
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA busy_timeout=30000")
            yield conn
        finally:
            conn.close()

    def _requeue_expired_locked(self, conn: sqlite3.Connection, now: float) -> int:
        cur = conn.execute(
            """
            UPDATE jobs
            SET status = 'queued',
                lease_token = NULL,
                leased_until = NULL,
                updated_at = ?
            WHERE status = 'leased'
              AND leased_until IS NOT NULL
              AND leased_until <= ?
            """,
            (now, now),
        )
        return cur.rowcount

    def _job_from_row(self, row: sqlite3.Row) -> Job:
        return Job(
            id=int(row["id"]),
            queue=str(row["queue"]),
            payload=json.loads(str(row["payload"])),
            status=str(row["status"]),
            attempts=int(row["attempts"]),
            max_attempts=int(row["max_attempts"]),
            available_at=float(row["available_at"]),
            leased_until=(
                float(row["leased_until"]) if row["leased_until"] is not None else None
            ),
            lease_token=(
                str(row["lease_token"]) if row["lease_token"] is not None else None
            ),
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        )

    @staticmethod
    def _now() -> float:
        return time.time()


def encode_jobs(jobs: Iterable[Job]) -> list[Mapping[str, Any]]:
    """Encode jobs as JSON-friendly dictionaries."""

    return [job.__dict__ for job in jobs]
