"""SQLite Job Queue Lite.

A tiny, dependency-free job queue backed by SQLite.
"""

from .queue import Job, Queue, QueueError

__all__ = ["Job", "Queue", "QueueError"]
__version__ = "0.1.0"
