"""rgw_gap_list.scan.scheduler: which buckets are due, the run over them, its summary and exit status."""

import json
import logging
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
from rgw_gap_list.ceph.radosgw_admin import BucketListError
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.checks.repeat import RepeatCheck

M = "m.1.1"


class SchedulerTestCase(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()

    def set_meta(self, bucket, **meta):
        self.ceph.write_syncpool_omap(f"sync.{self.scan.hash_bucket_name(bucket)}", bucket, json.dumps(meta))


class CheckDueTest(SchedulerTestCase):
    def test_never_completed(self):
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.assertTrue(self.scan.check_due("b", "gap scan", 0, ""))
        self.assertIn("no completed gap scan", logs.output[0])

    def test_too_old(self):
        self.scan.max_age = 60
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.assertTrue(self.scan.check_due("b", "gap scan", time.time() - 120, ""))
        self.assertIn("more than 00:01:00.000 old", logs.output[0])

    def test_narrower_prefix(self):
        self.scan.match = "a/"
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertTrue(self.scan.check_due("b", "gap scan", time.time(), "a/b/"))
            self.assertFalse(self.scan.check_due("b", "gap scan", time.time(), "a"))
            self.assertFalse(self.scan.check_due("b", "gap scan", time.time(), ""))

    def test_recent(self):
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.assertFalse(self.scan.check_due("b", "gap scan", time.time(), ""))
        self.assertIn("is less than 7d old.  Skipping it", logs.output[0])


class PlanTest(SchedulerTestCase):
    def setUp(self):
        super().setUp()
        self.scan.populate_sync_objects(1, 1)
        self.repeat = self.scan.check("repeat")
        self.repeat.checker = mock.Mock(period=4 << 20)   # As --check-repeat sets it

    def test_new_bucket_due_every_enabled_check(self):
        self.assertEqual(self.scan.bucket_scan_plan("b"), ("gaps", "repeat"))
        self.repeat.checker = None
        self.assertEqual(self.scan.bucket_scan_plan("b"), ("gaps",))

    def test_each_check_scheduled_on_its_own(self):
        now = time.time()
        self.set_meta("b", end_time=now, match="", repeat_scan_time=0, repeat_match="", meta_version=2)
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertEqual(self.scan.bucket_scan_plan("b"), ("repeat",))
        self.set_meta("b", end_time=0, match="", repeat_scan_time=now, repeat_match="", repeat_period=4 << 20,
                      meta_version=2)
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertEqual(self.scan.bucket_scan_plan("b"), ("gaps",))

    def test_old_state_upgraded_for_the_plan_only(self):
        now = time.time()
        self.set_meta("b", end_time=now, match="", repeat_period=4 << 20)   # 6.0: end_time was both
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertEqual(self.scan.bucket_scan_plan("b"), ())
        self.assertNotIn("meta_version", self.scan.get_bucket_meta("b"))   # Not stored by planning

    def test_bucket_needs_scan(self):
        self.repeat.checker = None
        self.set_meta("b", end_time=time.time(), match="", meta_version=2)
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertFalse(self.scan.bucket_needs_scan("b"))
            self.assertTrue(self.scan.bucket_needs_scan("new"))


class ProcessBucketTest(SchedulerTestCase):
    def setUp(self):
        super().setUp()
        self.scan.populate_sync_objects(1, 1)

    def test_scans_a_due_bucket(self):
        self.add_bucket("b", [("a", [f"{M}_a"])], missing=(f"{M}_a",))
        self.scan.process_bucket("b")
        self.assertEqual(self.scan.run_counts["scanned: gaps"], 1)
        self.assertGreater(self.scan.get_bucket_meta("b")["end_time"], 0)
        self.assertIsNone(self.sync_object("lock.b"))   # Released

    def test_skips_a_recent_bucket(self):
        self.set_meta("b", end_time=time.time(), match="", meta_version=2)
        self.scan.process_bucket("b")
        self.assertEqual(self.scan.run_counts["skipped: recently scanned"], 1)
        self.assertEqual(self.commands.calls, [])

    def test_skipping_upgrades_old_state(self):
        self.set_meta("b", end_time=time.time(), match="")
        self.scan.process_bucket("b")
        self.assertEqual(self.scan.get_bucket_meta("b")["meta_version"], 2)
        self.assertEqual(self.scan.run_counts["metadata upgraded"], 1)

    def test_skips_a_locked_bucket(self):
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "otherhost.99", 120)
        self.ceph.write_syncpool_omap("sync", "otherhost.99", json.dumps({"epoch": time.time(), "current_bucket": "b"}))
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.process_bucket("b")
        self.assertEqual(self.scan.run_counts["skipped: being scanned by another process"], 1)
        self.assertTrue(any("actively being scanned on otherhost (99)" in line for line in logs.output))

    def test_locked_bucket_skipped_quietly(self):
        # Without INFO logging, who holds the lock isn't looked up
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "gone.1", 120)
        logger = logging.getLogger("rgw-gap-list")
        self.addCleanup(logger.setLevel, logger.level)
        logger.setLevel(logging.WARNING)
        with mock.patch.object(self.scan, "is_bucket_scanning") as scanning:
            self.scan.process_bucket("b")
        scanning.assert_not_called()
        self.assertEqual(self.scan.run_counts["skipped: being scanned by another process"], 1)

    def test_locked_by_a_process_not_listed(self):
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "gone.1", 120)
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.process_bucket("b")
        self.assertIn("Bucket b is locked by another process.  Skipping.", logs.output[-1])

    def test_rechecked_under_the_lock(self):
        self.add_bucket("b", [("a", [f"{M}_a"])])

        def scanned_meanwhile(name):
            self.set_meta(name, end_time=time.time(), match="", meta_version=2)
            return True
        real = self.scan.acquire_bucket_lock
        with mock.patch.object(self.scan, "acquire_bucket_lock",
                               side_effect=lambda name, shared=False: scanned_meanwhile(name) and real(name, shared)):
            self.scan.process_bucket("b")
        self.assertEqual(self.scan.run_counts["skipped: recently scanned"], 1)
        self.assertEqual(self.commands.called("radosgw-admin", "bucket", "radoslist"), [])

    def test_per_shard_for_large_buckets(self):
        self.scan.per_shard_min = 3
        self.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=big",
                              data=support.bucket_stats("big", M, 1, num_shards=3))
        self.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=small",
                              data=support.bucket_stats("small", M, 0, num_shards=2))
        with mock.patch.object(self.scan, "process_bucket_shards") as shards:
            self.scan.process_bucket("big")
            self.scan.process_bucket("small")
        shards.assert_called_once()
        self.assertEqual(shards.call_args[0][0], "big")
        self.assertEqual(self.scan.run_counts["scanned: gaps"], 1)   # small: a 'bucket radoslist' scan

    def test_read_bucket_stats(self):
        self.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=b", data={"marker": M})
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=bad", out=b"nope")
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=list", out=b"[]")
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=fail", rc=1)
        self.assertEqual(self.scan.read_bucket_stats("b"), {"marker": M})
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertIsNone(self.scan.read_bucket_stats("bad"))
            self.assertIsNone(self.scan.read_bucket_stats("fail"))
        self.assertIsNone(self.scan.read_bucket_stats("list"))


class BucketListingTest(SchedulerTestCase):
    def listing(self, out, rc=0, read_size=None):
        self.commands.on("radosgw-admin", "bucket", "list", out=out, rc=rc)
        if read_size:
            self.scan.BUCKET_LIST_READ_SIZE = read_size
        return list(self.scan.iter_all_buckets())

    def test_names(self):
        names = ["a", "tenant/b", "cþ€", 'q"uote', "back\\slash"]
        self.assertEqual(self.listing(json.dumps(names).encode()), names)

    def test_split_across_reads(self):
        names = [f"bucket-þ{i}" for i in range(100)]
        text = json.dumps(names, indent=4).encode()
        for size in (1, 3, 16):
            with self.subTest(read_size=size):
                self.assertEqual(self.listing(text, read_size=size), names)

    def test_escapes(self):
        self.assertEqual(self.listing(b'["\\u00fe\\ud83d\\ude00", "a\\"b"]', read_size=2), ["þ\U0001f600", 'a"b'])

    def test_empty(self):
        self.assertEqual(self.listing(b"[]"), [])
        self.assertEqual(self.listing(b" [ ] "), [])

    def test_empty_name_skipped(self):
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.assertEqual(self.listing(b'["a", "", "b"]'), ["a", "b"])

    def test_malformed(self):
        for out in (b'{"a": 1}', b'["a", ]', b'["a" "b"]', b'["a", 1]', b'["a"] x', b'["a"', b"", b'["a\\x"]',
                    b'["\xff"]'):
            with self.subTest(out=out), self.assertRaises(BucketListError):
                self.listing(out)

    def test_exit_code(self):
        with self.assertRaisesRegex(BucketListError, "exited with code 3"):
            self.listing(b'["a"]', rc=3)
        with self.assertRaisesRegex(BucketListError, "exited with code 3"):
            self.listing(b'["a"', rc=3)   # Truncated by a failure: the exit code is the error


class ProcessListTest(SchedulerTestCase):
    def test_bucket_list(self):
        self.add_bucket("a", [("o", [f"{M}_o"])])
        self.add_bucket("b", [("o", [f"{M}_o"])])
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            self.scan.process_list(["a", "b", "c"], ["c"])
        self.assertEqual(self.scan.run_counts["scanned: gaps"], 2)
        self.assertEqual(self.data_of("sync")["bucket_count"], 3)
        self.assertIn("Run complete: 2 bucket(s) scanned ( gaps: 2 ), 0 skipped", logs.output[-1])
        self.assertIsNotNone(self.scan.heartbeat_thread)

    def test_all_buckets(self):
        self.bucket_list("a", "b", "skip")
        self.add_bucket("a", [("o", [f"{M}_o"])])
        self.add_bucket("b", [])
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.scan.process_list(exclude_bucket_list=["skip"])
        self.assertEqual(self.scan.total_bucket_count, 3)
        self.assertEqual(self.scan.run_counts["scanned: gaps"], 2)
        self.assertEqual(len(self.commands.called("radosgw-admin", "bucket", "list")), 2)   # Counted, then scanned
        self.assertEqual(self.commands.unexpected, [])

    def test_sync_shards_sized_by_bucket_count(self):
        self.bucket_list(*[f"b{i}" for i in range(801)])
        with mock.patch.object(self.scan, "process_bucket"), self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.scan.process_list()
        self.assertEqual(self.data_of("sync")["shard_count"], 3)

    def test_listing_fails(self):
        self.commands.on("radosgw-admin", "bucket", "list", rc=1)
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.scan.process_list()

    def test_listing_fails_part_way(self):
        outputs = [b'["a", "b"]', b'["a", ']

        def bucket_list(_args):
            return outputs.pop(0)
        self.commands.on("radosgw-admin", "bucket", "list", fn=bucket_list)
        with mock.patch.object(self.scan, "process_bucket") as process, \
                self.assertLogs("rgw-gap-list", "CRITICAL") as logs, self.assertRaises(SystemExit):
            self.scan.process_list()
        process.assert_called_once_with("a")
        self.assertTrue(any("failed part way" in line for line in logs.output))


class RunSummaryTest(SchedulerTestCase):
    def test_report_run(self):
        counts = self.scan.run_counts
        counts.update({"scanned: gaps": 2, "scanned: gaps and repeated data": 1, "skipped: recently scanned": 4,
                       "failed": 1, "failed index shards": 2, "metadata upgraded": 3})
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            self.scan.report_run()
        self.assertEqual(logs.output[0].split(":", 2)[2],
                         "Run complete: 3 bucket(s) scanned ( gaps: 2, gaps and repeated data: 1 ), 4 skipped "
                         "( recently scanned: 4 ), 1 failed, 2 index shard(s) failed, 3 bucket sync state(s) upgraded")

    def test_count_scan(self):
        self.scan.checks = [GapCheck(), RepeatCheck()]
        for check in self.scan.checks:
            check.bind(self.scan)
        self.scan.check("repeat").checker = mock.Mock(period=1)
        from rgw_gap_list.scan.bucket import BucketScan
        self.scan.count_scan(BucketScan(self.scan, "b"))
        self.scan.count_scan(BucketScan(self.scan, "b", made=["repeat"]))
        self.assertEqual(dict(self.scan.run_counts), {"scanned: gaps and repeated data": 1, "scanned: repeated data": 1})

    def test_exit_status(self):
        self.assertEqual(self.scan.exit_status(), 0)
        for reason in ("failed", "failed index shards", "verify errors", "check errors"):
            with self.subTest(reason=reason):
                self.scan.run_counts.clear()
                self.scan.run_counts[reason] = 1
                self.assertEqual(self.scan.exit_status(), 1)
        self.scan.run_counts.clear()
        self.scan.run_counts["skipped: recently scanned"] = 5
        self.assertEqual(self.scan.exit_status(), 0)

    def test_check_by_name(self):
        self.assertEqual(self.scan.check("gaps").name, "gaps")
        with self.assertRaises(KeyError):
            self.scan.check("nope")


if __name__ == "__main__":
    unittest.main()
