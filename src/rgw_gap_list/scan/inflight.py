"""
Stat operations in flight, and the scans in progress.
"""

import threading
import time
from typing import Optional


class InflightTracker:
    """
    Limits and counts stat operations in flight.  acquire() blocks the submitting
    thread at the limit; release() is called once per operation when it is fully
    resolved, from any thread; wait_idle() blocks until none are in flight.
    qsize() reports the count, so the heartbeat can treat it like the old queue.
    """
    def __init__(self, limit: Optional[int], parent: Optional["InflightTracker"] = None) -> None:
        # No limit: only counts ( e.g. one scan's operations, limited by its parent:
        # the process-wide tracker that parallel index shard scans share ).
        self.slots = threading.BoundedSemaphore(limit) if limit else None
        self.parent = parent
        self.cond = threading.Condition()
        self.inflight = 0

    def acquire(self) -> None:
        """Take a slot for a new operation, blocking while all are in use."""
        if self.parent is not None:
            self.parent.acquire()
        if self.slots is not None:
            self.slots.acquire()  # pylint: disable=consider-using-with  # released by another thread
        with self.cond:
            self.inflight += 1

    def release(self) -> None:
        """Mark one operation resolved."""
        with self.cond:
            self.inflight -= 1
            if self.inflight == 0:
                self.cond.notify_all()
        if self.slots is not None:
            self.slots.release()
        if self.parent is not None:
            self.parent.release()

    def wait_idle(self) -> None:
        """Block until every acquired operation has been released."""
        with self.cond:
            self.cond.wait_for(lambda: self.inflight == 0)

    def qsize(self) -> int:
        """Operations currently in flight."""
        return self.inflight


class ScanProgress:
    """
    One scan in progress ( a bucket, or one of its index shards ): the RADOS objects
    submitted so far, for the heartbeat's status and rate.
    """
    def __init__(self, bucket: str, shard: Optional[int] = None, start: Optional[float] = None) -> None:
        self.bucket = bucket
        self.shard = shard
        self.start = start if start is not None else round(time.time(), 3)
        self.count = 0
