from __future__ import annotations

import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path

from sqlite_job_queue_lite import Queue, QueueError


class QueueTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "queue.db"
        self.queue = Queue(self.db)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_schema_created(self) -> None:
        conn = sqlite3.connect(self.db)
        try:
            tables = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
            indexes = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index'"
                )
            }
        finally:
            conn.close()

        self.assertIn("jobs", tables)
        self.assertIn("idx_jobs_ready", indexes)
        self.assertIn("idx_jobs_leases", indexes)
        self.assertIn("idx_jobs_stats", indexes)

    def test_enqueue_lease_ack(self) -> None:
        job_id = self.queue.enqueue({"kind": "email"})
        job = self.queue.lease(visibility_timeout=10)

        self.assertIsNotNone(job)
        assert job is not None
        self.assertEqual(job.id, job_id)
        self.assertEqual(job.payload, {"kind": "email"})
        self.assertEqual(job.attempts, 1)
        self.assertTrue(job.lease_token)
        self.assertTrue(self.queue.ack(job.id, job.lease_token or ""))
        self.assertEqual(self.queue.get(job.id).status, "succeeded")  # type: ignore[union-attr]

    def test_delay_blocks_lease_until_ready(self) -> None:
        self.queue.enqueue({"later": True}, delay=0.2)
        self.assertIsNone(self.queue.lease())
        time.sleep(0.25)
        self.assertIsNotNone(self.queue.lease())

    def test_visibility_timeout_releases_job(self) -> None:
        self.queue.enqueue({"slow": True})
        first = self.queue.lease(visibility_timeout=0.05)
        self.assertIsNotNone(first)
        time.sleep(0.08)
        second = self.queue.lease(visibility_timeout=1)
        self.assertIsNotNone(second)
        assert first is not None and second is not None
        self.assertEqual(first.id, second.id)
        self.assertNotEqual(first.lease_token, second.lease_token)
        self.assertEqual(second.attempts, 2)

    def test_concurrent_lease_claims_each_job_once(self) -> None:
        for i in range(25):
            self.queue.enqueue({"i": i})

        seen: list[int] = []
        lock = threading.Lock()

        def worker() -> None:
            local = Queue(self.db)
            while True:
                job = local.lease(visibility_timeout=30)
                if job is None:
                    return
                with lock:
                    seen.append(job.id)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(len(seen), 25)
        self.assertEqual(len(set(seen)), 25)

    def test_fail_retries_then_dead_letters(self) -> None:
        self.queue.enqueue({"task": "retry"}, max_attempts=2)

        first = self.queue.lease()
        assert first is not None
        self.assertEqual(
            self.queue.fail(first.id, first.lease_token or "", error="boom"),
            "queued",
        )

        second = self.queue.lease()
        assert second is not None
        self.assertEqual(second.attempts, 2)
        self.assertEqual(
            self.queue.fail(second.id, second.lease_token or "", error="again"),
            "dead",
        )

        dead = self.queue.get(second.id)
        assert dead is not None
        self.assertEqual(dead.status, "dead")
        self.assertEqual(dead.last_error, "again")

    def test_fail_requires_matching_lease_token(self) -> None:
        self.queue.enqueue({"x": 1})
        job = self.queue.lease()
        assert job is not None
        with self.assertRaises(QueueError):
            self.queue.fail(job.id, "wrong")

    def test_retry_dead_job(self) -> None:
        job_id = self.queue.enqueue({"x": 1}, max_attempts=1)
        job = self.queue.lease()
        assert job is not None
        self.queue.fail(job.id, job.lease_token or "", error="nope")

        self.assertTrue(self.queue.retry(job_id, reset_attempts=True))
        retried = self.queue.lease()
        assert retried is not None
        self.assertEqual(retried.id, job_id)
        self.assertEqual(retried.attempts, 1)

    def test_stats(self) -> None:
        self.queue.enqueue({"a": 1})
        self.queue.enqueue({"b": 2}, delay=10)
        job = self.queue.lease()
        assert job is not None

        stats = self.queue.stats()
        self.assertEqual(stats["total"], 2)
        self.assertEqual(stats["ready"], 0)
        self.assertEqual(stats["queued"], 1)
        self.assertEqual(stats["leased"], 1)


if __name__ == "__main__":
    unittest.main()
