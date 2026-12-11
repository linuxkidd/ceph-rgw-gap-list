"""rgw_gap_list.scan.inflight: the in-flight limit and scan progress."""

import threading
import time
import unittest

import support  # noqa: F401  ( module path )  # pylint: disable=unused-import
from rgw_gap_list.scan.inflight import InflightTracker, ScanProgress


class InflightTrackerTest(unittest.TestCase):
    def test_counts(self):
        tracker = InflightTracker(10)
        for _ in range(3):
            tracker.acquire()
        self.assertEqual(tracker.qsize(), 3)
        tracker.release()
        self.assertEqual(tracker.qsize(), 2)

    def test_blocks_at_the_limit(self):
        tracker = InflightTracker(2)
        tracker.acquire()
        tracker.acquire()
        got = threading.Event()

        def third():
            tracker.acquire()
            got.set()
        thread = threading.Thread(target=third, daemon=True)
        thread.start()
        self.assertFalse(got.wait(0.1))
        tracker.release()
        self.assertTrue(got.wait(2))
        thread.join(2)

    def test_no_limit(self):
        tracker = InflightTracker(None)
        for _ in range(1000):
            tracker.acquire()
        self.assertEqual(tracker.qsize(), 1000)

    def test_wait_idle(self):
        tracker = InflightTracker(5)
        for _ in range(5):
            tracker.acquire()
        done = threading.Event()

        def waiter():
            tracker.wait_idle()
            done.set()
        threading.Thread(target=waiter, daemon=True).start()
        for _ in range(4):
            tracker.release()
        self.assertFalse(done.wait(0.05))
        tracker.release()
        self.assertTrue(done.wait(2))

    def test_wait_idle_when_idle(self):
        InflightTracker(1).wait_idle()

    def test_parent_limits_children(self):
        parent = InflightTracker(3)
        a, b = InflightTracker(None, parent), InflightTracker(None, parent)
        a.acquire()
        a.acquire()
        b.acquire()
        self.assertEqual((parent.qsize(), a.qsize(), b.qsize()), (3, 2, 1))
        blocked = threading.Event()
        thread = threading.Thread(target=lambda: (b.acquire(), blocked.set()), daemon=True)
        thread.start()
        self.assertFalse(blocked.wait(0.05))
        a.release()
        self.assertTrue(blocked.wait(2))
        self.assertEqual((parent.qsize(), a.qsize(), b.qsize()), (3, 1, 2))
        thread.join(2)

    def test_release_from_other_threads(self):
        tracker = InflightTracker(50)
        for _ in range(50):
            tracker.acquire()
        threads = [threading.Thread(target=tracker.release) for _ in range(50)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(tracker.qsize(), 0)


class ScanProgressTest(unittest.TestCase):
    def test_defaults(self):
        before = time.time()
        progress = ScanProgress("b")
        self.assertEqual((progress.bucket, progress.shard, progress.count), ("b", None, 0))
        self.assertGreaterEqual(progress.start, round(before, 3) - 0.001)

    def test_shard_and_start(self):
        progress = ScanProgress("b", shard=3, start=12.5)
        self.assertEqual((progress.shard, progress.start), (3, 12.5))


if __name__ == "__main__":
    unittest.main()
