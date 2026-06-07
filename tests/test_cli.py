from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class CliTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(__file__).resolve().parents[1]
        self.db = Path(self.tmp.name) / "queue.db"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_cli(self, *args: str) -> dict:
        cmd = [
            sys.executable,
            "-m",
            "sqlite_job_queue_lite.cli",
            "--db",
            str(self.db),
            *args,
        ]
        proc = subprocess.run(
            cmd,
            cwd=self.root,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True,
        )
        return json.loads(proc.stdout.strip().splitlines()[-1])

    def test_cli_enqueue_lease_ack_stats(self) -> None:
        enqueued = self.run_cli("enqueue", '{"hello":"world"}')
        self.assertTrue(enqueued["ok"])

        leased = self.run_cli("lease", "--visibility-timeout", "30")
        job = leased["job"]
        self.assertEqual(job["id"], enqueued["id"])
        self.assertEqual(job["payload"], {"hello": "world"})

        acked = self.run_cli("ack", str(job["id"]), job["lease_token"])
        self.assertTrue(acked["ok"])

        stats = self.run_cli("stats")
        self.assertEqual(stats["stats"]["succeeded"], 1)

    def test_cli_fail_retry_dead_letter(self) -> None:
        enqueued = self.run_cli("enqueue", '{"x":1}', "--max-attempts", "1")
        leased = self.run_cli("lease")
        job = leased["job"]

        failed = self.run_cli("fail", str(job["id"]), job["lease_token"], "--error", "bad")
        self.assertEqual(failed["status"], "dead")

        retried = self.run_cli("retry", str(enqueued["id"]), "--reset-attempts")
        self.assertTrue(retried["ok"])

        killed = self.run_cli("dead-letter", str(enqueued["id"]), "--error", "manual")
        self.assertTrue(killed["ok"])

    def test_cli_worker_once_processes_one_job(self) -> None:
        self.run_cli("enqueue", '{"worker":true}')
        result = self.run_cli("worker", "--once")
        self.assertEqual(result["processed"], 1)


if __name__ == "__main__":
    unittest.main()
