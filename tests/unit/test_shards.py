"""rgw_gap_list.scan.shards: index shard runs ( --per-shard ), shared by processes."""

import json
import threading
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import index_fixtures as fx
from index_fixtures import M
from rgw_gap_list.scan.bucket import BucketScan
from rgw_gap_list.util import STOP


class ShardTestCase(fx.IndexMixin, support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()
        self.scan.per_shard_min = 2
        self.scan.populate_sync_objects(1, 1)

    def add_sharded_bucket(self, name="b", shards=None, num_objects=None, **stats):
        """A bucket of len(shards) index shards: shards[n] is [( S3 name, size, missing RADOS objects )]."""
        shards = shards if shards is not None else [[("a", 10, ())], [("c", 3, ())], [("d", 10, (f"{M}__shadow_.pfx_d_2",))]]
        for n, objects in enumerate(shards):
            for obj, size, missing in objects:
                self.put_object(obj, size, missing=missing)
            self.shard(name, n, [fx.entry(obj) for obj, _, _ in objects])
        count = sum(len(objects) for objects in shards) if num_objects is None else num_objects
        self.commands.on_json("radosgw-admin", "bucket", "stats", f"--bucket={name}",
                              data=support.bucket_stats(name, M, count, num_shards=len(shards), **stats))

    def run_state(self, name="b"):
        return self.scan.read_shard_run(name)

    def shard_calls(self):
        return sorted(int(c[-2].split("=")[1]) for c in self.commands.called("radosgw-admin", "bi", "list"))


class NamesTest(ShardTestCase):
    def test_names(self):
        self.assertEqual(self.scan.shard_state_object("b"), "shard-state.b")
        self.assertEqual(self.scan.shard_lock_object("b", 3), "lock-shard.b:3")
        self.assertEqual(self.scan.shard_lock_object("b", "run"), "lock-shard.b:run")
        self.assertEqual(self.scan.shard_key("r1", 7), "r1.00007")
        self.assertEqual(self.scan.shard_results_object("t/b", "r1", 7, 2), "results.t/b:r1/7.2")

    def test_read_shard_run(self):
        self.assertEqual(self.run_state(), (None, {}))
        self.ceph.write_syncpool_omap_multi("shard-state.b", {"run": {"run_id": "r1", "num_shards": 2},
                                                              "r1.00000": {"state": "done"}, "r1.xx": {"state": "x"},
                                                              "r0.00001": {"state": "old run"}})
        run, shards = self.run_state()
        self.assertEqual((run["run_id"], shards), ("r1", {0: {"state": "done"}}))
        self.ceph.write_syncpool_omap("shard-state.b", "run", json.dumps("not a run"))
        self.assertEqual(self.run_state(), (None, {}))


class RunTest(ShardTestCase):
    def test_whole_run(self):
        self.add_sharded_bucket()
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.process_bucket("b")
        meta = self.scan.get_bucket_meta("b")
        self.assertGreater(meta["end_time"], 0)
        self.assertEqual((meta["gap_count"], meta["bucket_objects_with_gaps"], meta["shards_done"], meta["num_shards"]),
                         (1, 1, 3, 3))
        self.assertEqual((meta["bucket_objects_processed"], meta["bucket_object_count"]), (3, 3))
        self.assertEqual(meta["rados_obj_count"], 3 + 1 + 3)
        run, shards = self.run_state()
        self.assertGreater(run["end_time"], 0)
        self.assertEqual([s["state"] for s in shards.values()], ["done"] * 3)
        self.assertEqual(meta["shard_run"], run["run_id"])
        self.assertEqual(self.scan.read_gap_results("b"), {"d": mock.ANY})
        self.assertEqual(self.scan.read_gap_results("b")["d"]["missing_rados_objects"], [f"{M}__shadow_.pfx_d_2"])
        self.assertEqual(self.omap("results")["b"]["gap_count"], 1)
        self.assertEqual(self.scan.run_counts["scanned: gaps"], 1)
        self.assertEqual(self.shard_calls(), [0, 1, 2])
        self.assertEqual(self.sync_names("lock"), [])   # Every lock released
        self.assertTrue(any("Index shard run" in line and "finished: 7 RADOS objects, gap_count 1" in line
                            for line in logs.output))
        self.assertEqual(self.commands.called("radosgw-admin", "bucket", "radoslist"), [])

    def test_small_bucket_uses_radoslist(self):
        self.add_sharded_bucket(shards=[[("a", 3, ())]])
        self.commands.on("radosgw-admin", "bucket", "radoslist", "--bucket=b",
                         out=support.radoslist_output("b", [(f"{M}_a", "a")]))
        self.scan.process_bucket("b")
        self.assertEqual(self.run_state(), (None, {}))
        self.assertEqual(len(self.commands.called("radosgw-admin", "bucket", "radoslist")), 1)

    def test_failed_shard_rescanned_alone(self):
        self.add_sharded_bucket()
        self.shard("b", 1, [], rc=1)
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.scan.process_bucket("b")
        meta = self.scan.get_bucket_meta("b")
        self.assertEqual(meta["end_time"], 0)
        self.assertIn("1 of 3 index shard(s) not scanned ( shard 1: 'bi list' exited with code 1", meta["error"])
        self.assertEqual((self.scan.run_counts["failed"], self.scan.run_counts["failed index shards"]), (1, 1))
        self.assertEqual(self.scan.exit_status(), 1)
        self.assertTrue(any("Scan of index shard 1 of b failed" in line for line in logs.output))
        run_id = self.run_state()[0]["run_id"]
        # The next run joins it: only the failed shard is scanned again
        self.shard("b", 1, [fx.entry("c")])
        self.commands.calls.clear()
        self.scan.process_bucket("b")
        self.assertEqual(self.shard_calls(), [1])
        run, shards = self.run_state()
        self.assertEqual((run["run_id"], shards[1]["attempts"]), (run_id, 2))
        self.assertGreater(self.scan.get_bucket_meta("b")["end_time"], 0)

    def test_bucket_scanned_with_radoslist_elsewhere(self):
        self.add_sharded_bucket()
        self.ceph.lock_syncpool_object("lock.b", self.scan.LOCK_NAME, "other.1", 120)
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.scan.process_bucket("b")
        self.assertEqual(self.scan.run_counts["skipped: being scanned by another process"], 1)
        self.assertEqual(self.shard_calls(), [])

    def test_shard_scanned_elsewhere_left(self):
        self.add_sharded_bucket()
        self.ceph.lock_syncpool_object("lock-shard.b:2", self.scan.LOCK_NAME, "other.1", 120)
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.process_bucket("b")
        self.assertEqual(self.shard_calls(), [0, 1])
        self.assertEqual(self.scan.get_bucket_meta("b")["end_time"], 0)   # Not finished: shard 2 is still scanned
        self.assertTrue(any("2 of 3 index shards done, others are still being scanned" in line for line in logs.output))
        self.assertEqual(self.scan.run_counts["failed"], 0)

    def test_parallel_jobs(self):
        shards = [[(f"o{n}", 10, ())] for n in range(12)]
        self.add_sharded_bucket(shards=shards)
        self.scan.shard_jobs = 4
        self.scan.process_bucket("b")
        self.assertEqual(self.shard_calls(), list(range(12)))
        self.assertGreater(self.scan.get_bucket_meta("b")["end_time"], 0)
        self.assertEqual(self.scan.get_bucket_meta("b")["rados_obj_count"], 36)

    def test_nothing_to_join(self):
        self.add_sharded_bucket()
        with mock.patch.object(self.scan, "join_shard_run", return_value=None):
            self.scan.process_bucket("b")
        self.assertEqual(self.shard_calls(), [])
        self.assertEqual(self.sync_names("lock"), [])

    def test_stopping_process(self):
        self.add_sharded_bucket()
        STOP.set()
        self.scan.process_bucket("b")
        self.assertEqual(self.shard_calls(), [])
        self.assertEqual(self.scan.get_bucket_meta("b")["end_time"], 0)

    def test_error_in_a_run_counted(self):
        self.add_sharded_bucket()
        with mock.patch.object(self.scan, "scan_index_shards", side_effect=RuntimeError("boom")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.process_bucket("b")
        self.assertEqual(self.scan.run_counts["failed"], 1)
        self.assertEqual(self.sync_names("lock"), [])

    def test_shard_results_objects(self):
        self.add_sharded_bucket()
        self.scan.process_bucket("b")
        header = self.omap("results")["b"]
        run_id = self.run_state()[0]["run_id"]
        self.assertEqual(self.scan.shard_results_objects("b", header), [f"results.b:{run_id}/2.1"])
        self.assertEqual(self.scan.shard_results_objects("b", dict(header, shard_run="other")), [])

    def test_rescan_removes_old_run_results(self):
        self.add_sharded_bucket()
        self.scan.process_bucket("b")
        old = self.run_state()[0]["run_id"]
        self.scan.max_age = 0
        time.sleep(0.01)
        self.scan.process_bucket("b")
        self.assertNotEqual(self.run_state()[0]["run_id"], old)
        self.assertEqual([n for n in self.sync_names("results.b:") if old in n], [])


class JoinTest(ShardTestCase):
    def setUp(self):
        super().setUp()
        self.add_sharded_bucket()
        self.stats = self.scan.read_bucket_stats("b")

    def start_run(self):
        with self.assertLogs("rgw-gap-list", "INFO"):
            return self.scan.join_shard_run("b", self.stats)

    def test_new_run(self):
        run = self.start_run()
        self.assertEqual((run["num_shards"], run["marker"], run["match"], run["do_gaps"], run["do_repeat"]),
                         (3, M, "", True, False))
        self.assertEqual(run["carry"], {"obj_count": 0, "gap_count": 0, "objects_with_gaps": 0, "repeat_count": 0})
        self.assertEqual(self.run_state()[0], run)
        self.assertEqual(self.scan.get_bucket_meta("b")["shard_run"], run["run_id"])

    def test_join_current_run(self):
        run = self.start_run()
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.assertEqual(self.scan.join_shard_run("b", self.stats), run)
        self.assertTrue(any(f"Joining index shard run {run['run_id']}" in line for line in logs.output))

    def test_new_run_when(self):
        cases = {"the last run finished": {"end_time": 5.0},
                 "older than the maximum age": {"start_time": 1.0},
                 "index shard count": {"num_shards": 7},
                 "the index shard count, bucket marker or prefix changed": {"marker": "x.1.1"}}
        for reason, change in cases.items():
            with self.subTest(reason=reason):
                run = self.start_run()
                self.ceph.write_syncpool_omap("shard-state.b", "run", json.dumps(dict(run, **change)))
                with self.assertLogs("rgw-gap-list", "INFO") as logs:
                    new = self.scan.join_shard_run("b", self.stats)
                self.assertNotEqual(new["run_id"], run["run_id"])
                self.assertTrue(any(reason in line for line in logs.output))

    def test_new_run_when_sync_state_lost(self):
        self.start_run()
        shard = f"sync.{self.scan.hash_bucket_name('b')}"
        self.ceph.remove_syncpool_omap_keys(shard, ["b"])
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.join_shard_run("b", self.stats)
        self.assertTrue(any("the bucket's sync state is missing" in line for line in logs.output))

    def test_run_with_a_check_this_process_cant_make(self):
        run = self.start_run()
        self.ceph.write_syncpool_omap("shard-state.b", "run", json.dumps(dict(run, do_repeat=True, repeat_period=1024)))
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.assertIsNone(self.scan.join_shard_run("b", self.stats))
        self.assertTrue(any("being scanned with --check-repeat ( period 1024 ) by other processes" in line
                            for line in logs.output))
        self.assertEqual(self.scan.run_counts["skipped: being scanned by another process"], 1)

    def test_nothing_due(self):
        shard = f"sync.{self.scan.hash_bucket_name('b')}"
        self.ceph.write_syncpool_omap(shard, "b", json.dumps({"end_time": time.time(), "match": "", "meta_version": 2}))
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertIsNone(self.scan.join_shard_run("b", self.stats))

    def test_run_is_current(self):
        run = self.start_run()
        self.assertTrue(self.scan.run_is_current("b", run["run_id"]))
        self.assertFalse(self.scan.run_is_current("b", "other"))

    def test_run_lock_timeout(self):
        self.ceph.lock_syncpool_object("lock-shard.b:run", self.scan.LOCK_NAME, "other.1", 120)
        self.scan.HEARTBEAT_STALE_SECONDS = -10
        with self.assertRaisesRegex(RuntimeError, "could not take the run lock"):
            with self.scan.run_lock("b"):
                self.fail("the run lock is held elsewhere")


class CarryTest(ShardTestCase):
    def test_repeated_data_kept_by_a_gap_run(self):
        self.add_sharded_bucket()
        repeated = {"rados_object": f"{M}_a", "size": 8, "period": 4, "etag": "e", "md5": "m"}
        self.ceph.write_syncpool_object_data("results.b.1", json.dumps({"a": {"epoch": 1.0, "missing_rados_objects": [],
                                                                               "repeated_data": repeated}}))
        self.scan.record_results_count("b", {"results_obj_count": 1, "repeat_count": 1})
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.scan.process_bucket("b")
        results = self.scan.read_gap_results("b")
        self.assertEqual(results["a"]["repeated_data"], repeated)
        self.assertEqual(results["d"]["missing_rados_objects"], [f"{M}__shadow_.pfx_d_2"])
        header = self.omap("results")["b"]
        self.assertEqual((header["carry_obj_count"], header["repeat_count"], header["gap_count"]), (1, 1, 1))
        self.assertEqual(self.scan.get_bucket_meta("b")["repeat_scan_time"], 0)   # Never checked here


class ReportProgressTest(ShardTestCase):
    def test_shard_run_progress(self):
        self.add_sharded_bucket()
        self.shard("b", 1, [], rc=1)
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.process_bucket("b")
        run_id = self.run_state()[0]["run_id"]
        self.assertEqual(self.scan.shard_run_progress("b", run_id), {"total": 3, "done": 2, "scanning": 0, "failed": 1})
        self.assertIsNone(self.scan.shard_run_progress("b", "other"))


class RunChangesTest(ShardTestCase):
    """Another process starts a new run, or a shard's scan breaks, while this one scans."""

    def setUp(self):
        super().setUp()
        self.add_sharded_bucket()
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.run = self.scan.join_shard_run("b", self.scan.read_bucket_stats("b"))
        self.run_scan = BucketScan(self.scan, "b", ["gaps"])

    def replace_run(self):
        self.ceph.write_syncpool_omap("shard-state.b", "run", json.dumps(dict(self.run, run_id="newer")))

    def test_results_of_a_replaced_run_discarded(self):
        real = self.scan.run_is_current
        with mock.patch.object(self.scan, "run_is_current", lambda b, r: self.replace_run() or real(b, r)), \
                self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.scan_index_shard(self.run_scan, "b", self.run, 2, {})
        self.assertTrue(any("discarding the results of index shard 2" in line for line in logs.output))
        self.assertEqual(self.sync_names(f"results.b:{self.run['run_id']}"), [])

    def test_shards_stop_when_the_run_changes(self):
        self.replace_run()
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.scan_index_shards(self.run_scan, "b", self.run)
        self.assertTrue(any("The index shard run of b changed: stopping" in line for line in logs.output))
        self.assertEqual(self.shard_calls(), [])
        self.assertEqual(self.sync_names("lock-shard."), [])

    def test_done_shards_skipped(self):
        self.scan.write_shard_state("b", self.run["run_id"], 0, {"state": "done"})
        self.scan.scan_index_shards(self.run_scan, "b", self.run)
        self.assertEqual(self.shard_calls(), [1, 2])

    def test_shard_done_meanwhile_skipped(self):
        real = self.ceph.read_syncpool_omap_vals_by_keys

        def done_meanwhile(obj, keys):
            if obj == "shard-state.b" and keys != ("run",):
                return {keys[0]: {"state": "done"}}
            return real(obj, keys)
        with mock.patch.object(self.ceph, "read_syncpool_omap_vals_by_keys", done_meanwhile):
            self.scan.scan_index_shards(self.run_scan, "b", self.run)
        self.assertEqual(self.shard_calls(), [])

    def test_shard_scan_error(self):
        with mock.patch.object(BucketScan, "check_rados_objects", side_effect=ValueError("broken")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.scan_index_shard(self.run_scan, "b", self.run, 0, {})
        state = self.run_state()[1][0]
        self.assertEqual((state["state"], state["error"]), ("failed", "ValueError: broken"))

    def test_shard_stat_errors(self):
        self.data.faults[("aio_stat", f"{M}_a")] = 5
        self.scan.STAT_RETRY_DELAY = 0
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.scan_index_shard(self.run_scan, "b", self.run, 0, {})
        self.assertIn("1 rados object(s) could not be stat'd", self.run_state()[1][0]["error"])

    def test_stopped_shard_failed(self):
        with mock.patch.object(BucketScan, "check_rados_objects", side_effect=lambda *a: STOP.set() or 0), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.scan_index_shard(self.run_scan, "b", self.run, 0, {})
        self.assertEqual(self.run_state()[1][0]["error"], "stopped")

    def test_earlier_attempts_results_removed(self):
        for idx in (1, 2):
            self.ceph.write_syncpool_object_data(self.scan.shard_results_object("b", self.run["run_id"], 2, idx), "{}")
        self.scan.scan_index_shard(self.run_scan, "b", self.run, 2, {"state": "failed", "results_obj_count": 2,
                                                                     "attempts": 1})
        self.assertEqual(self.sync_names(f"results.b:{self.run['run_id']}/2."), [f"results.b:{self.run['run_id']}/2.1"])
        self.assertEqual(self.run_state()[1][2]["attempts"], 2)

    def test_shard_thread_error_logged(self):
        slots = threading.BoundedSemaphore(1)
        slots.acquire()
        with mock.patch.object(self.scan, "scan_index_shard", side_effect=RuntimeError("x")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan.scan_index_shard_thread(self.run_scan, "b", self.run, 0, {}, "lock-shard.b:0", slots)
        self.assertTrue(slots.acquire(blocking=False))   # Its slot released

    def test_run_lock_waits(self):
        self.ceph.lock_syncpool_object("lock-shard.b:run", self.scan.LOCK_NAME, "other.1", 120)
        real_sleep = time.sleep

        def release(_):
            self.ceph.unlock_syncpool_object("lock-shard.b:run", self.scan.LOCK_NAME, "other.1")
            real_sleep(0)
        with mock.patch("time.sleep", release), self.scan.run_lock("b"):
            self.assertIn("lock-shard.b:run", self.scan.held_locks)

    def test_every_shard_already_done(self):
        for n in range(3):
            self.scan.write_shard_state("b", self.run["run_id"], n, {"state": "done"})
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.scan_index_shards(self.run_scan, "b", self.run)
        self.assertIn("b: 0 of 3 index shards to scan", logs.output[0])
        self.assertEqual(self.shard_calls(), [])

    def test_error_taking_a_shard_frees_its_slot(self):
        made, real = [], threading.BoundedSemaphore

        def semaphore(value):
            made.append(real(value))
            return made[-1]
        with mock.patch.object(self.scan, "acquire_lock", side_effect=RuntimeError("down")), \
                mock.patch("threading.BoundedSemaphore", semaphore), self.assertRaisesRegex(RuntimeError, "down"):
            self.scan.scan_index_shards(self.run_scan, "b", self.run)
        self.assertTrue(made[0].acquire(blocking=False))   # Its one slot ( shard_jobs 1 ) is free again

    def test_missing_earlier_results_objects_skipped(self):
        run_id = self.run["run_id"]
        self.ceph.write_syncpool_object_data(self.scan.shard_results_object("b", run_id, 2, 2), "{}")
        self.scan.delete_shard_results("b", run_id, 2, 2)   # .1 is missing, .2 isn't
        self.assertEqual(self.sync_names(f"results.b:{run_id}/"), [])

    def test_finish_of_a_replaced_run_left(self):
        self.replace_run()
        self.scan.finish_shard_run(self.run_scan, "b", self.run)
        self.assertEqual(self.run_state()[0]["run_id"], "newer")
        self.assertEqual(self.scan.get_bucket_meta("b")["end_time"], 0)

    def test_empty_bucket_run(self):
        self.add_sharded_bucket(name="e", shards=[[], []])
        self.scan.process_bucket("e")
        self.assertGreater(self.scan.get_bucket_meta("e")["end_time"], 0)


if __name__ == "__main__":
    unittest.main()
