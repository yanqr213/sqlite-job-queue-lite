"""Small enqueue example."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sqlite_job_queue_lite import Queue  # noqa: E402


queue = Queue("queue.db")
job_id = queue.enqueue({"email": "hello@example.com", "template": "welcome"})
print(f"enqueued job {job_id}")
