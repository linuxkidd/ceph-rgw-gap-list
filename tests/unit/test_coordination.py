"""rgw_gap_list.state.coordination: locks, the heartbeat and each process's published state."""

import json
import threading
import time
import unittest
from unittest import mock

import support
from rgw_gap_list.scan.inflight import ScanProgress


class CoordinationTestCase(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()
        self.me = f"{self.scan.MYHOST}.{self.scan.MYPID}"

    def lock_holders(self, name):
        obj = self.sync_object(name)
        held = obj.locks.get(self.scan.LOCK_NAME) if obj is not None else None
        return held and (held["exclusive"], held["cookies"])


class BucketLockTest(CoordinationTestCase):
    def test_exclusive_acquire_and_release(self):
        self.assertTrue(self.scan.acquire_bucket_lock("b"))
        self.assertEqual(self.lock_holders("lock.b"), (True, {self.me}))
        self.assertEqual(self.scan.held_locks, {"lock.b": False})
        self.scan.release_bucket_lock("b")
        self.assertIsNone(self.sync_object("lock.b"))   # Removed while held
        self.assertEqual(self.scan.held_locks, {})

    def test_busy(self):
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "other.1", 120)
        self.assertFalse(self.scan.acquire_bucket_lock("b"))
        self.assertEqual(self.scan.held_locks, {})

    def test_shared(self):
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "other.1", 120, shared=True)
        self.assertTrue(self.scan.acquire_bucket_lock("b", shared=True))
        self.assertEqual(self.lock_holders("lock.b"), (False, {"other.1", self.me}))
        self.scan.release_bucket_lock("b")
        self.assertEqual(self.lock_holders("lock.b"), (False, {"other.1"}))   # Kept: another holds it

    def test_shared_last_holder_removes(self):
        self.assertTrue(self.scan.acquire_bucket_lock("b", shared=True))
        self.scan.release_bucket_lock("b")
        self.assertIsNone(self.sync_object("lock.b"))

    def test_exclusive_blocked_by_shared(self):
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "other.1", 120, shared=True)
        self.assertFalse(self.scan.acquire_bucket_lock("b"))

    def test_release_taken_over_lock_leaves_it(self):
        self.assertTrue(self.scan.acquire_bucket_lock("b"))
        obj = self.sync_object("lock.b")
        obj.locks[self.scan.LOCK_NAME] = {"exclusive": True, "cookies": {"other.1"}}   # Expired and taken
        with self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.scan.release_bucket_lock("b")
        self.assertIn("taken over", logs.output[0])
        self.assertIsNotNone(self.sync_object("lock.b"))

    def test_release_failure_only_logged(self):
        self.assertTrue(self.scan.acquire_bucket_lock("b"))
        with mock.patch.object(self.ceph, "lock_syncpool_object", side_effect=RuntimeError("down")), \
                self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.scan.release_bucket_lock("b")
        self.assertIn("will expire", logs.output[0])

    def test_shared_release_failure_only_logged(self):
        self.assertTrue(self.scan.acquire_bucket_lock("b", shared=True))
        with mock.patch.object(self.ceph, "unlock_syncpool_object", side_effect=RuntimeError("down")), \
                self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.scan.release_bucket_lock("b")
        self.assertIn("will expire", logs.output[0])

    def test_lock_object_name(self):
        self.assertEqual(self.scan.bucket_lock_object("t/b"), "lock.t/b")


class StartupLockTest(CoordinationTestCase):
    def test_held_for_the_block(self):
        with self.scan.startup_lock():
            self.assertEqual(self.lock_holders("sync-init"), (True, {self.me}))
            self.assertIsNotNone(self.scan.startup_lock_renewed)
        self.assertIsNone(self.sync_object("sync-init"))
        self.assertIsNone(self.scan.startup_lock_renewed)

    def test_released_on_error(self):
        with self.assertRaises(ValueError), self.scan.startup_lock():
            raise ValueError("x")
        self.assertIsNone(self.sync_object("sync-init"))

    def test_waits_for_another_process(self):
        self.ceph.lock_syncpool_object("sync-init", self.scan.LOCK_NAME, "other.1", 120)

        def release_later():
            time.sleep(0.2)
            self.ceph.unlock_syncpool_object("sync-init", self.scan.LOCK_NAME, "other.1")
        threading.Thread(target=release_later, daemon=True).start()
        with mock.patch("random.uniform", return_value=0.01), self.assertLogs("rgw-gap-list", "INFO") as logs:
            with self.scan.startup_lock():
                self.assertEqual(self.lock_holders("sync-init"), (True, {self.me}))
        self.assertIn("Waiting for another process", logs.output[0])

    def test_gives_up(self):
        self.ceph.lock_syncpool_object("sync-init", self.scan.LOCK_NAME, "other.1", 120)
        self.scan.STARTUP_LOCK_MAX_WAIT = 0.05
        with mock.patch("random.uniform", return_value=0.01), self.assertLogs("rgw-gap-list", "CRITICAL"), \
                self.assertRaises(SystemExit):
            with self.scan.startup_lock():
                self.fail("should not get the lock")

    def test_renew(self):
        self.scan.renew_startup_lock()   # Not held: nothing to do
        with self.scan.startup_lock():
            self.scan.startup_lock_renewed -= self.scan.STARTUP_LOCK_RENEW_EVERY + 1
            before = self.scan.startup_lock_renewed
            self.scan.renew_startup_lock()
            self.assertGreater(self.scan.startup_lock_renewed, before)
            self.sync_object("sync-init").locks[self.scan.LOCK_NAME]["cookies"] = {"other.1"}
            self.scan.startup_lock_renewed -= self.scan.STARTUP_LOCK_RENEW_EVERY + 1
            with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
                self.scan.renew_startup_lock()
            self.sync_object("sync-init").locks[self.scan.LOCK_NAME]["cookies"] = {self.me}


class SyncStateTest(CoordinationTestCase):
    def test_touch_writes_own_state(self):
        self.scan.processed_bucket_count = 3
        self.scan.total_bucket_count = 9
        self.scan.touch_sync_state("b", 12, 4)
        state = self.omap("sync")[self.me]
        self.assertEqual((state["current_bucket"], state["rados_obj_count"], state["queue_size"]), ("b", 12, 4))
        self.assertEqual((state["bucket_counter"], state["total_buckets"]), (3, 9))
        self.assertEqual(state["gap_count"], 0)   # Each check's counts
        self.assertEqual(state["current_shards"], [])

    def test_state_has_the_current_scans_counts(self):
        scan = self.scan.current_scan = mock.Mock(bucket_object_count=10, bucket_objects_processed=4,
                                                  results_obj_count=2)
        scan.counts.return_value = {"gap_count": 5, "bucket_objects_with_gaps": 1}
        self.scan.touch_sync_state("b")
        state = self.omap("sync")[self.me]
        self.assertEqual((state["bucket_object_count"], state["bucket_objects_processed"], state["gap_count"],
                          state["bucket_gap_results_obj_count"]), (10, 4, 5, 2))

    def test_rm_sync_state(self):
        self.scan.touch_sync_state()
        self.scan.rm_sync_state()
        self.assertNotIn(self.me, self.omap("sync"))

    def test_exit_removes_state(self):
        with self.scanner() as scan:
            scan.touch_sync_state()
            self.assertIn(self.me, self.omap("sync"))
        self.assertNotIn(self.me, self.omap("sync"))

    def test_other_running_hosts(self):
        now = time.time()
        for key, epoch, bucket in (("host.a.example.com.11", now, "b1"), ("host.a.example.com.12", now, "b2"),
                                   ("hostb.13", now - 1000, "b3")):
            self.ceph.write_syncpool_omap("sync", key, json.dumps({"epoch": epoch, "current_bucket": bucket}))
        self.scan.touch_sync_state("mine")   # Not another
        hosts = self.scan.get_other_running_hosts()
        self.assertEqual(sorted(hosts), ["host.a.example.com"])   # FQDN kept; stale host left out
        self.assertEqual(sorted(hosts["host.a.example.com"]), ["11", "12"])
        by_bucket = self.scan.get_other_running_hosts(bucket_keyed=True)
        self.assertEqual(sorted(by_bucket), ["b1", "b2"])
        self.assertEqual((by_bucket["b2"]["hostname"], by_bucket["b2"]["pid"]), ("host.a.example.com", "12"))
        self.assertEqual(self.scan.is_bucket_scanning("b1")["pid"], "11")
        self.assertFalse(self.scan.is_bucket_scanning("b3"))


class ScanRegistrationTest(CoordinationTestCase):
    def test_register_and_unregister(self):
        a, b = ScanProgress("b", shard=3, start=100.0), ScanProgress("b", shard=1, start=101.0)
        tracker = self.scan.register_scan(a)
        self.assertIs(self.scan.register_scan(b), tracker)   # One process-wide tracker
        self.assertEqual(self.scan.current_bucket_start, 100.0)
        a.count, b.count = 5, 7
        self.scan.current_bucket = "b"
        self.assertEqual(self.scan.scanned_count(), 12)
        self.assertEqual(self.scan.status_label(), "b ( index shards 1, 3 )")
        self.scan.unregister_scan(a)
        self.assertEqual(self.scan.status_label(), "b ( index shard 1 )")
        self.assertEqual(self.scan.scanned_count(), 12)   # Finished scans still count
        self.scan.unregister_scan(b)
        self.assertIsNone(self.scan.current_op_queue)
        self.assertEqual(self.scan.status_label(), "b")

    def test_tracker_limit(self):
        self.scan.max_inflight = 2
        tracker = self.scan.register_scan(ScanProgress("b"))
        self.assertEqual(tracker.slots._initial_value, 2)  # pylint: disable=protected-access


class HeartbeatTest(CoordinationTestCase):
    def test_publishes_and_renews(self):
        self.scan.HEARTBEAT_INTERVAL = 0.01
        self.assertTrue(self.scan.acquire_bucket_lock("b"))
        progress = ScanProgress("b", start=time.time())
        self.scan.register_scan(progress)
        progress.count = 50
        self.scan.current_bucket = "b"
        renewed = []
        real_lock = self.ceph.lock_syncpool_object

        def lock(*args, **kwargs):
            renewed.append(kwargs.get("renew"))
            return real_lock(*args, **kwargs)
        with mock.patch.object(self.ceph, "lock_syncpool_object", lock), self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.start_heartbeat()
            self.scan.start_heartbeat()   # Already running: no second thread
            deadline = time.time() + 2
            while not renewed and time.time() < deadline:
                time.sleep(0.01)
            self.scan.stop_heartbeat()
        self.assertIn(True, renewed)
        self.assertIsNone(self.scan.heartbeat_thread)
        self.assertEqual(self.omap("sync")[self.me]["rados_obj_count"], 50)
        self.assertTrue(any("[Status] Submitted 50 rados objects" in line for line in logs.output))

    def test_lost_lock_logged(self):
        self.scan.HEARTBEAT_INTERVAL = 0.01
        self.assertTrue(self.scan.acquire_bucket_lock("b"))
        self.sync_object("lock.b").locks[self.scan.LOCK_NAME]["cookies"] = {"other.1"}
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.scan.start_heartbeat()
            time.sleep(0.1)
            self.scan.stop_heartbeat()
        self.assertIn("Lost the scan lock on lock.b", logs.output[0])

    def test_failure_only_logged(self):
        self.scan.HEARTBEAT_INTERVAL = 0.01
        with mock.patch.object(self.scan, "write_sync_state", side_effect=RuntimeError("down")), \
                self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.scan.start_heartbeat()
            time.sleep(0.1)
            self.scan.stop_heartbeat()
        self.assertIn("Heartbeat failed", logs.output[0])

    def test_stop_without_start(self):
        self.scan.stop_heartbeat()

    def test_output_status(self):
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.output_status("b", 10, 2.0, 3)
            self.scan.output_status("b", 10, 2.0, 3, rate=5.0, interval=10.0)
        self.assertNotIn("objects/s", logs.output[0])
        self.assertIn("5.0 rados objects/s over the last 10.0 seconds", logs.output[1])


if __name__ == "__main__":
    unittest.main()
