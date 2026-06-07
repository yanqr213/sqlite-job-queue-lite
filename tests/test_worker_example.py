from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from sqlite_job_queue_lite import Queue


class WorkerSemanticsTest(unittest.TestCase):
    def test_worker_style_ack_and_retry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            queue = Queue(Path(tmp) / "queue.db")
            ok_id = queue.enqueue({"name": "ok"})
            retry_id = queue.enqueue({"name": "retry"}, max_attempts=2)

            ok = queue.lease()
            assert ok is not None
            self.assertEqual(ok.id, ok_id)
            self.assertTrue(queue.ack(ok.id, ok.lease_token or ""))

            retry = queue.lease()
            assert retry is not None
            self.assertEqual(retry.id, retry_id)
            self.assertEqual(
                queue.fail(retry.id, retry.lease_token or "", error="transient"),
                "queued",
            )

            again = queue.lease()
            assert again is not None
            self.assertEqual(again.id, retry_id)
            self.assertEqual(again.attempts, 2)


if __name__ == "__main__":
    unittest.main()
