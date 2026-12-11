"""rgw_gap_list.state.store: the sync objects, bucket sync state and the results objects."""

import json
import time
import unittest

import support
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.checks.repeat import RepeatCheck


class StoreTestCase(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()

    def other_process(self, epoch=None, bucket=""):
        """Another running process's published state."""
        self.ceph.write_syncpool_omap("sync", "otherhost.example.com.4242",
                                      json.dumps({"epoch": epoch or time.time(), "current_bucket": bucket}))


class HashTest(StoreTestCase):
    def test_stable_and_in_range(self):
        self.scan.shard_count = 7
        shards = {self.scan.hash_bucket_name(f"b{i}") for i in range(200)}
        self.assertEqual(shards, set(range(7)))
        self.assertEqual(self.scan.hash_bucket_name("b1"), self.scan.hash_bucket_name("b1"))
        self.scan.shard_count = 1
        self.assertEqual(self.scan.hash_bucket_name("anything"), 0)


class PopulateTest(StoreTestCase):
    def test_creates_sync_objects(self):
        self.scan.populate_sync_objects(3, 10)
        self.assertEqual(self.data_of("sync")["shard_count"], 3)
        self.assertEqual(self.data_of("sync")["bucket_count"], 10)
        self.assertEqual(self.sync_names("sync."), ["sync.0", "sync.1", "sync.2"])
        self.assertIsNotNone(self.sync_object("results"))
        self.assertIn(f"{self.scan.MYHOST}.{self.scan.MYPID}", self.omap("sync"))   # Its own state

    def test_keeps_existing_shard_count(self):
        self.scan.populate_sync_objects(4, 10)
        self.scan.populate_sync_objects(6, 12)   # Not more than 1.5 times: kept
        self.assertEqual(self.scan.shard_count, 4)
        self.assertEqual(self.data_of("sync")["shard_count"], 4)

    def test_reshards_when_much_larger(self):
        self.scan.populate_sync_objects(1, 1)
        for i in range(30):
            self.ceph.write_syncpool_omap("sync.0", f"b{i}", json.dumps({"end_time": i}))
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.populate_sync_objects(5, 2000)
        self.assertTrue(any("resharding sync objects from 1 to 5" in line for line in logs.output))
        self.assertEqual(self.data_of("sync")["shard_count"], 5)
        state = self.scan.get_buckets_state()
        self.assertEqual(len(state), 30)
        for i in range(30):   # Each in the shard it now hashes to
            self.assertIn(f"b{i}", self.omap(f"sync.{self.scan.hash_bucket_name(f'b{i}')}"))

    def test_no_reshard_while_others_run(self):
        self.scan.populate_sync_objects(1, 1)
        self.other_process()
        self.scan.populate_sync_objects(5, 2000)
        self.assertEqual(self.data_of("sync")["shard_count"], 1)


class DeleteTest(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.scan.populate_sync_objects(2, 2)

    def test_delete_sync_objects(self):
        for name in ("lock.b", "lock-shard.b:1"):
            self.ceph.write_syncpool_object_data(name, "")
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.scan.delete_sync_objects()
        self.assertEqual(self.sync_names(), ["results"])

    def test_delete_without_the_primary_sync_object(self):
        self.ceph.remove_syncpool_object("sync")
        self.ceph.remove_syncpool_object("sync.0")
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.scan.delete_sync_objects()
        self.assertEqual(self.sync_names(), ["results"])

    def test_delete_with_an_invalid_sync_header(self):
        self.ceph.write_syncpool_object_data("sync", "garbage")
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.delete_sync_objects()
        self.assertTrue(any("has no valid shard_count, deleting shards up to 2" in line for line in logs.output))
        self.assertEqual(self.sync_names(), ["results"])

    def test_delete_refused_while_others_run(self):
        self.other_process()
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.scan.delete_sync_objects()
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.scan.delete_gap_objects()

    def test_delete_all_results(self):
        for name in ("results.b.1", "results.b:run/0.1", "shard-state.b", "repeat-checks.b", "checks.b", "other"):
            self.ceph.write_syncpool_object_data(name, "")
        self.scan.checks = [GapCheck(), RepeatCheck()]
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.scan.delete_gap_objects()
        self.assertEqual(sorted(self.sync_names()), ["other", "sync", "sync.0", "sync.1"])

    def test_delete_all_without_the_results_object(self):
        self.ceph.remove_syncpool_object("results")
        self.scan.checks = [GapCheck()]
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.scan.delete_gap_objects()
        self.assertEqual(sorted(self.sync_names()), ["sync", "sync.0", "sync.1"])

    def test_delete_one_buckets_results(self):
        self.scan.checks = [GapCheck(), RepeatCheck()]
        self.scan.record_results_count("b", {"results_obj_count": 2})
        self.scan.record_results_count("c", {"results_obj_count": 1})
        # results.b.2 is missing, results.b.3 left by a failed write
        for name in ("results.b.1", "results.b.3", "results.c.1", "repeat-checks.b", "repeat-checks.c"):
            self.ceph.write_syncpool_object_data(name, "")
        self.scan.delete_gap_objects(["b"])
        self.assertEqual(self.sync_names("results."), ["results.c.1"])
        self.assertEqual(self.sync_names("repeat-checks."), ["repeat-checks.c"])
        self.assertEqual(list(self.omap("results")), ["c"])

    def test_delete_keeps_kept_checks_objects(self):
        repeat = RepeatCheck()
        self.scan.checks = [GapCheck(), repeat]
        self.ceph.write_syncpool_object_data("repeat-checks.b", "")
        self.scan.delete_gap_objects(["b"], keep=(repeat,))
        self.assertIsNotNone(self.sync_object("repeat-checks.b"))

    def test_delete_shard_run_results(self):
        self.scan.record_results_count("b", {"results_obj_count": 0, "shard_run": "r1"})
        for name in ("results.b:r1/0.1", "results.b:r0/3.1", "results.bb:r1/0.1"):
            self.ceph.write_syncpool_object_data(name, "")
        self.ceph.write_syncpool_omap("shard-state.b", "run", json.dumps({"run_id": "r1"}))
        self.scan.delete_gap_objects(["b"])
        self.assertEqual(self.sync_names("results."), ["results.bb:r1/0.1"])
        self.assertIsNone(self.sync_object("shard-state.b"))

    def test_require_results(self):
        self.scan.require_results()
        self.ceph.remove_syncpool_object("results")
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.scan.require_results()


class BucketMetaTest(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.scan.populate_sync_objects(3, 3)

    def test_get_and_update(self):
        self.assertFalse(self.scan.get_bucket_meta("b"))
        shard = f"sync.{self.scan.hash_bucket_name('b')}"
        self.ceph.write_syncpool_omap(shard, "b", json.dumps({"start_time": 1}))
        self.assertEqual(self.scan.get_bucket_meta("b"), {"start_time": 1})
        self.scan.update_bucket("b", {"end_time": 2})
        self.assertEqual(self.scan.get_bucket_meta("b"), {"start_time": 1, "end_time": 2})

    def test_update_without_start_state(self):
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.update_bucket("b", {"end_time": 2})
        self.assertFalse(self.scan.get_bucket_meta("b"))

    def test_buckets_state_from_every_shard(self):
        for name in ("a", "b", "c", "d"):
            self.ceph.write_syncpool_omap(f"sync.{self.scan.hash_bucket_name(name)}", name, json.dumps({"n": name}))
        self.assertEqual(sorted(self.scan.get_buckets_state()), ["a", "b", "c", "d"])

    def test_upgrade_bucket_meta(self):
        self.scan.checks = [GapCheck(), RepeatCheck()]
        old = {"end_time": 100.0, "match": "p", "repeat_period": 4 << 20}
        self.assertTrue(self.scan.upgrade_bucket_meta(old))
        self.assertEqual((old["repeat_scan_time"], old["repeat_match"], old["meta_version"]), (100.0, "p", 2))
        self.assertFalse(self.scan.upgrade_bucket_meta(old))   # Already current
        self.assertFalse(self.scan.upgrade_bucket_meta({}))

    def test_upgrade_never_repeat_checked(self):
        self.scan.checks = [GapCheck(), RepeatCheck()]
        old = {"end_time": 100.0, "match": ""}
        self.scan.upgrade_bucket_meta(old)
        self.assertEqual((old["repeat_scan_time"], old["repeat_match"]), (0, ""))

    def test_upgrade_stored_meta(self):
        self.scan.checks = [GapCheck(), RepeatCheck()]
        for check in self.scan.checks:
            check.bind(self.scan)
        shard = f"sync.{self.scan.hash_bucket_name('b')}"
        self.ceph.write_syncpool_omap(shard, "b", json.dumps({"end_time": 100.0, "repeat_period": 5}))
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.upgrade_stored_meta("b")
        self.assertEqual(self.omap(shard)["b"]["meta_version"], 2)
        self.assertEqual(self.scan.run_counts["metadata upgraded"], 1)
        self.assertTrue(any("sync state upgraded ( last made: gaps " in line and "repeated data " in line
                            for line in logs.output))
        self.assertIsNone(self.sync_object("lock.b"))   # Its lock released

    def test_current_stored_meta_left(self):
        shard = f"sync.{self.scan.hash_bucket_name('b')}"
        meta = {"end_time": 100.0, "meta_version": self.scan.META_VERSION}
        self.ceph.write_syncpool_omap(shard, "b", json.dumps(meta))
        self.scan.upgrade_stored_meta("b")
        self.assertEqual(self.omap(shard)["b"], meta)
        self.assertEqual(self.scan.run_counts["metadata upgraded"], 0)
        self.assertIsNone(self.sync_object("lock.b"))

    def test_upgrade_stored_meta_skips_locked_bucket(self):
        shard = f"sync.{self.scan.hash_bucket_name('b')}"
        self.ceph.write_syncpool_omap(shard, "b", json.dumps({"end_time": 100.0}))
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "other.1", 120)
        self.scan.upgrade_stored_meta("b")
        self.assertNotIn("meta_version", self.omap(shard)["b"])

    def test_format_time(self):
        self.assertRegex(self.scan.format_time(0), r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d")


class ResultsTest(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.scan.populate_sync_objects(1, 1)
        self.scan.checks = [GapCheck(), RepeatCheck()]

    def write_results(self, bucket, *objects):
        for i, results in enumerate(objects, 1):
            self.ceph.write_syncpool_object_data(f"results.{bucket}.{i}", json.dumps(results))
        self.scan.record_results_count(bucket, {"results_obj_count": len(objects)})

    def test_results_object_name(self):
        self.assertEqual(self.scan.results_object_name("b", 3), "results.b.3")

    def test_read_results(self):
        self.write_results("b", {"o1": {"epoch": 1, "missing_rados_objects": ["m_o1"]}})
        self.assertEqual(self.scan.read_gap_results("b"), {"o1": {"epoch": 1, "missing_rados_objects": ["m_o1"]}})
        self.assertEqual(self.scan.read_gap_results("nope"), {})

    def test_entry_spanning_results_objects_is_merged(self):
        self.write_results("b",
                           {"o": {"epoch": 1, "missing_rados_objects": ["t1", "t2"]}},
                           {"o": {"epoch": 3, "missing_rados_objects": ["t3"],
                                  "repeated_data": {"rados_object": "m_o"}}})
        self.assertEqual(self.scan.read_gap_results("b"),
                         {"o": {"epoch": 3, "missing_rados_objects": ["t1", "t2", "t3"],
                                "repeated_data": {"rados_object": "m_o"}}})

    def test_merge_keeps_a_result_the_later_part_lacks(self):
        self.write_results("b",
                           {"o": {"epoch": 1, "missing_rados_objects": ["t1"], "repeated_data": {"rados_object": "m_o"}}},
                           {"o": {"epoch": 2, "missing_rados_objects": ["t2"]}})
        self.assertEqual(self.scan.read_gap_results("b"),
                         {"o": {"epoch": 2, "missing_rados_objects": ["t1", "t2"],
                                "repeated_data": {"rados_object": "m_o"}}})

    def test_entries_without_results_dropped(self):
        self.write_results("b", {"clean": {"epoch": 1, "missing_rados_objects": []},
                                 "old": {"epoch": 1, "missing_rados_objects": [], "short_head": {"x": 1}}})
        self.assertEqual(self.scan.read_gap_results("b"), {})

    def test_missing_and_invalid_results_objects(self):
        self.write_results("b", {"o1": {"epoch": 1, "missing_rados_objects": ["a"]}}, {}, {})
        self.ceph.remove_syncpool_object("results.b.2")
        self.ceph.write_syncpool_object_data("results.b.3", "not json")
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.assertEqual(list(self.scan.read_gap_results("b")), ["o1"])
        self.assertEqual(len(logs.output), 2)

    def test_header_cache(self):
        self.write_results("b", {"o": {"epoch": 1, "missing_rados_objects": ["a"]}})
        self.assertEqual(list(self.scan.read_gap_header(cache=True)), ["b"])
        self.scan.record_results_count("c", {"results_obj_count": 0})
        self.assertEqual(list(self.scan.read_gap_header(cache=True)), ["b"])   # Cached
        self.assertEqual(sorted(self.scan.read_gap_header()), ["b", "c"])

    def test_read_results_uncached_resets_header(self):
        self.write_results("b", {"o": {"epoch": 1, "missing_rados_objects": ["a"]}})
        self.scan.read_gap_results("b")
        self.assertIsNone(self.scan.gap_header_data)


class MissingObjectsTest(StoreTestCase):
    def test_read_results_object_not_found(self):
        self.scan.populate_sync_objects(1, 1)
        self.scan.record_results_count("b", {"results_obj_count": 1})
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(self.scan.read_gap_results("b"), {})


if __name__ == "__main__":
    unittest.main()
