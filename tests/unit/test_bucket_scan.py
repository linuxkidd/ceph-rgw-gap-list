"""rgw_gap_list.scan.bucket: BucketScan ( results, stats, checks ) and a bucket's 'bucket radoslist' scan."""

import errno
import json
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
from support import DATA_POOL, NONEC_POOL
from rgw_gap_list.checks import BucketCheck
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.scan.bucket import BucketScan
from rgw_gap_list.scan.inflight import ScanProgress

M = "m.1.1"


class Recorder(BucketCheck):
    """A BucketCheck that records what the scan hands it."""
    COUNTS = ()

    def __init__(self, check, scan, made):
        super().__init__(check, scan, made)
        self.missing, self.groups, self.finished = [], [], 0

    def on_missing(self, object_name, rados_object, bucket_marker):
        self.missing.append((object_name, rados_object, bucket_marker))

    def on_group(self, group):
        self.groups.append(group)

    def finish(self):
        self.finished += 1


class ResultsTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.scanner_.populate_sync_objects(1, 1)
        self.scan = BucketScan(self.scanner_, "b")

    def assert_size_exact(self):
        self.assertEqual(self.scan.results_size, len(json.dumps(self.scan.results)))

    def test_made_checks(self):
        self.assertEqual([bc.check.name for bc in self.scan.made_checks()], ["gaps"])
        self.assertTrue(self.scan.makes("gaps"))
        self.assertFalse(self.scan.makes("repeat"))   # Not enabled ( no --check-repeat )
        self.assertFalse(self.scan.makes("nope"))
        self.assertEqual(self.scan.primary().check.name, "gaps")
        self.assertEqual(self.scan.counts(), {"gap_count": 0, "bucket_objects_with_gaps": 0, "repeat_count": 0,
                                              "repeat_checked": 0, "repeat_unchecked": 0})

    def test_made_only_named_checks(self):
        scan = BucketScan(self.scanner_, "b", made=["repeat"])
        self.assertEqual(scan.made_checks(), [])   # repeat is not enabled, gaps not named

    def test_results_size_tracked_exactly(self):
        self.assert_size_exact()
        self.scan.append_result("o1", "missing_rados_objects", "m_o1")
        self.assert_size_exact()
        self.scan.append_result("o1", "missing_rados_objects", "m_o1_tailþ")
        self.scan.append_result("o\"2\n", "missing_rados_objects", "x")
        self.assert_size_exact()
        self.scan.set_result("o1", "repeated_data", {"rados_object": "m_o1", "size": 5})
        self.assert_size_exact()
        self.scan.set_result("o1", "repeated_data", {"rados_object": "m_o1", "size": 123456})   # Replaced
        self.assert_size_exact()
        self.scan.set_result("o3", "repeated_data", {"a": 1}, epoch=5.0)
        self.assert_size_exact()
        self.assertEqual(self.scan.results["o3"]["epoch"], 5.0)
        self.assertEqual(self.scan.results["o3"]["missing_rados_objects"], [])   # The gap check's empty_result

    def test_flush_when_full(self):
        self.scan.RESULTS_OBJECT_SIZE = 200
        for i in range(20):
            self.scan.append_result(f"obj-{i:03d}", "missing_rados_objects", f"{M}_obj-{i:03d}")
            self.assert_size_exact()
        self.assertGreater(self.scan.results_obj_count, 1)
        self.scan.write_result_object(final=True)
        self.assertEqual(self.scan.results_obj_count, 0)
        stored = self.scanner_.read_gap_results("b")
        self.assertEqual(sorted(stored), [f"obj-{i:03d}" for i in range(20)])

    def test_write_records_counts(self):
        self.scan.checks["gaps"].add("o", f"{M}_o")
        self.scan.write_result_object(final=True)
        header = self.omap("results")["b"]
        self.assertEqual((header["results_obj_count"], header["gap_count"]), (1, 1))
        self.assertIn("latest_scan", header)
        self.assertEqual(self.data_of("results.b.1")["o"]["missing_rados_objects"], [f"{M}_o"])
        self.assertEqual(self.scan.results, {})
        self.assert_size_exact()

    def test_write_nothing(self):
        self.scan.write_result_object(final=True)
        self.assertEqual(self.sync_names("results."), [])
        self.assertNotIn("b", self.omap("results"))

    def test_write_failure_dumps_results(self):
        self.scan.append_result("o", "missing_rados_objects", "x")
        self.ceph.write_syncpool_object_data("results.b.1", "")   # Exists: only the results write is made
        self.index.faults[("write_full", "results.b.1")] = rados.Error("EIO")
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.scan.write_result_object(final=True)
        self.assertTrue(any("Dumping result" in line and '"x"' in line for line in logs.output))
        self.assertNotIn("b", self.omap("results"))

    def test_first_write_failure_dumps_results(self):
        # The results object doesn't exist yet: the write that creates it fails
        self.scan.append_result("o", "missing_rados_objects", "x")
        self.index.faults[("write_full", "results.b.1")] = rados.Error("EIO")
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.scan.write_result_object(final=True)
        self.assertTrue(any("Dumping result" in line and '"x"' in line for line in logs.output))
        self.assertNotIn("b", self.omap("results"))
        self.assertEqual(self.scan.results, {})

    def test_custom_results_objects(self):
        recorded = []
        scan = BucketScan(self.scanner_, "b", results_object_name=lambda i: f"mine.{i}",
                          record_results_count=recorded.append)
        scan.append_result("o", "missing_rados_objects", "x")
        scan.write_result_object()
        self.assertEqual(self.sync_names("mine."), ["mine.1"])
        self.assertEqual(recorded[0]["results_obj_count"], 1)

    def test_restore_results_of_checks_not_made(self):
        scan = BucketScan(self.scanner_, "b", made=[])
        scan.restore_results({"o": {"epoch": 3.0, "missing_rados_objects": ["a", "b"]}})
        self.assertEqual(scan.results["o"], {"epoch": 3.0, "missing_rados_objects": ["a", "b"]})
        self.assertEqual(scan.checks["gaps"].gap_count, 2)

    def test_found(self):
        self.scan.checks["gaps"].gap_count = 4
        self.assertEqual(self.scan.found(), ", gap_count 4")


class StatTest(support.ClusterTestCase):
    pools = (DATA_POOL, NONEC_POOL)

    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.scanner_.STAT_RETRY_DELAY = 0
        self.scan = BucketScan(self.scanner_, "b")
        self.recorder = Recorder(GapCheck(), self.scan, True)
        self.scan.checks = {"gaps": self.recorder}

    def op(self, rados_object, rvs=None):
        stat_ops = self.ceph.async_stat_datapool_object(rados_object, 0)
        return {"stat_op": stat_ops, "rados_object": rados_object, "bucket": "b", "user_object": "o",
                "poolidx": 0, "locator": "", "marker": M}

    def test_found_first_pool(self):
        self.data.put("x", b"123")
        self.assertEqual(self.scan.check_aio_result(self.op("x")), 3)
        self.assertEqual(self.recorder.missing, [])

    def test_found_in_another_pool(self):
        self.cluster.pool(NONEC_POOL).put("x", b"12", ns="multipart")
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertEqual(self.scan.check_aio_result(self.op("x")), 2)

    def test_missing_everywhere(self):
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertIsNone(self.scan.check_aio_result(self.op("x")))
        self.assertEqual(self.recorder.missing, [("o", "x", M)])
        self.assertEqual(self.scan.bucket_stat_errors, 0)

    def test_error_retried_then_found(self):
        self.data.faults[("aio_stat", "x")] = errno.EIO
        self.data.put("x", b"1")
        op = self.op("x")

        def heal(*_):
            self.data.faults.clear()
        with mock.patch("time.sleep", heal), self.assertLogs("rgw-gap-list", "WARNING"):
            self.assertEqual(self.scan.check_aio_result(op), 1)
        self.assertEqual(self.scan.bucket_stat_errors, 0)

    def test_persistent_error_fails_the_scan(self):
        self.data.faults[("aio_stat", "x")] = errno.EIO
        with mock.patch("time.sleep"), self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.assertIsNone(self.scan.check_aio_result(self.op("x")))
        self.assertEqual(self.scan.bucket_stat_errors, 1)
        self.assertEqual(self.recorder.missing, [])
        self.assertEqual(sum("retrying" in line for line in logs.output), self.scanner_.STAT_RETRIES)

    def test_wait_stat_ops(self):
        self.data.put("x")
        ops = self.ceph.async_stat_datapool_object("x")
        self.assertEqual(BucketScan.wait_stat_ops(ops), [0, -errno.ENOENT, -errno.ENOENT])


class CheckRadosObjectsTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.scan = BucketScan(self.scanner_, "b")
        self.recorder = Recorder(GapCheck(), self.scan, True)
        self.scan.checks = {"gaps": self.recorder}

    def run_items(self, items):
        progress = ScanProgress("b")
        count = self.scan.check_rados_objects("b", M, items, progress)
        self.assertEqual(progress.count, count)
        self.assertEqual(self.scanner_.active_scans, [])   # Unregistered
        return count

    def test_groups_by_object(self):
        self.data.put(f"{M}_a", b"1234")
        self.data.put(f"{M}__shadow_a.2~x_1", b"12")
        self.data.put(f"{M}_b", b"1")
        items = [(f"{M}_a", "a", None, None, True), (f"{M}__shadow_a.2~x_1", "a", None, None, True),
                 (f"{M}_b", "b", None, None, True), (f"{M}__multipart_b.2~x.1", "b", None, None, True)]
        self.assertEqual(self.run_items(items), 4)
        groups = {g["object"]: g for g in self.recorder.groups}
        self.assertEqual(groups["a"]["heads"], [f"{M}_a"])
        self.assertEqual(groups["a"]["tails"], [f"{M}__shadow_a.2~x_1"])
        self.assertEqual(groups["a"]["sizes"], {f"{M}_a": 4, f"{M}__shadow_a.2~x_1": 2})
        self.assertFalse(groups["a"]["incomplete"])
        self.assertTrue(groups["b"]["multipart"])
        self.assertTrue(groups["b"]["incomplete"])   # Its part is missing
        self.assertEqual(self.recorder.missing, [("b", f"{M}__multipart_b.2~x.1", M)])
        self.assertEqual(self.scan.bucket_objects_processed, 2)
        self.assertEqual(self.recorder.finished, 1)

    def test_locator_of_underscore_heads(self):
        self.data.put(f"{M}___u", b"1", locator=f"{M}__u")
        self.run_items([(f"{M}___u", "_u", None, None, True)])
        self.assertEqual(self.recorder.missing, [])
        self.assertEqual(self.recorder.groups[0]["locator"], f"{M}__u")

    def test_given_head_and_locator_used(self):
        self.data.put("odd", b"1", locator="loc")
        self.run_items([("odd", "o", True, "loc", True)])
        self.assertEqual(self.recorder.groups[0]["heads"], ["odd"])
        self.assertEqual(self.recorder.missing, [])

    def test_olh_not_counted_with_its_versions(self):
        for oid in (f"{M}_v", f"{M}__:i1_v", f"{M}__:i2_v"):
            self.data.put(oid)
        self.run_items([(f"{M}_v", "v", None, None, True), (f"{M}__:i1_v", "v[i1]", None, None, True),
                        (f"{M}__:i2_v", "v[i2]", None, None, True)])
        self.assertEqual(self.scan.bucket_objects_processed, 2)   # The versions, as 'bucket stats' counts

    def test_uncounted_items(self):
        self.data.put(f"{M}__shadow_up.1_2")
        self.run_items([(f"{M}__shadow_up.1_2", "up.1", False, "", False)])
        self.assertEqual(self.scan.bucket_objects_processed, 0)

    def test_out_of_order_callbacks(self):
        self.cluster.async_callbacks = True
        names = [f"obj{i}" for i in range(300)]
        for i, name in enumerate(names):
            if i % 7:
                self.data.put(f"{M}_{name}", b"x" * i)
        self.scanner_.max_inflight = 16
        self.run_items([(f"{M}_{n}", n, None, None, True) for n in names])
        self.assertEqual(sorted(m[1] for m in self.recorder.missing), sorted(f"{M}_obj{i}" for i in range(0, 300, 7)))
        self.assertEqual(len(self.recorder.groups), 300)
        self.assertEqual(self.cluster.callback_errors, [])

    def test_check_errors_logged_not_raised(self):
        self.data.put(f"{M}_a")
        self.recorder.on_group = mock.Mock(side_effect=ValueError("boom"))
        self.recorder.finish = mock.Mock(side_effect=ValueError("late"))
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.run_items([(f"{M}_a", "a", None, None, True)])
        self.assertTrue(any("boom" in line for line in logs.output))
        self.assertEqual(self.scan.bucket_stat_errors, 1)   # A check that can't finish fails the scan

    def test_completion_error_goes_to_the_resolver(self):
        self.data.put(f"{M}_a")
        real = rados.Completion.get_return_value
        calls = []

        def flaky(completion):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("bad completion")
            return real(completion)
        with mock.patch.object(rados.Completion, "get_return_value", flaky):
            self.run_items([(f"{M}_a", "a", None, None, True)])
        self.assertEqual((self.recorder.missing, self.scan.bucket_stat_errors), ([], 0))
        self.assertEqual(self.recorder.groups[0]["sizes"], {f"{M}_a": 0})

    def test_resolver_error_fails_the_scan(self):
        with mock.patch.object(self.scan, "check_aio_result", side_effect=RuntimeError("boom")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.run_items([(f"{M}_a", "a", None, None, True)])
        self.assertEqual(self.scan.bucket_stat_errors, 1)
        self.assertEqual(self.scanner_.tracker.qsize(), 0)

    def test_submit_failure_frees_its_slot(self):
        with mock.patch.object(self.ceph, "aio_stat_first_pool", side_effect=rados.Error("down")), \
                self.assertRaises(rados.Error):
            self.scan.check_rados_objects("b", M, [(f"{M}_a", "a", None, None, True)], ScanProgress("b"))
        self.assertEqual(self.scanner_.tracker.qsize(), 0)

    def test_submission_error_still_waits(self):
        def items():
            yield (f"{M}_a", "a", None, None, True)
            raise RuntimeError("listing broke")
        self.data.put(f"{M}_a")
        with self.assertRaises(RuntimeError):
            self.scan.check_rados_objects("b", M, items(), ScanProgress("b"))
        self.assertEqual(self.scanner_.active_scans, [])
        self.assertEqual(self.scanner_.tracker.qsize(), 0)


class ScanBucketTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.scanner_.populate_sync_objects(1, 1)

    def scan_bucket(self, name="b", made=None):
        scan = BucketScan(self.scanner_, name, made)
        self.scanner_.scan_bucket(scan, name)
        return scan

    def meta(self, name="b"):
        return self.scanner_.get_bucket_meta(name)

    def test_clean_bucket(self):
        self.add_bucket("b", [("a", [f"{M}_a", f"{M}__shadow_a.2~x_1"]), ("c", [f"{M}_c"])])
        self.scan_bucket()
        meta = self.meta()
        self.assertGreater(meta["end_time"], 0)
        self.assertEqual((meta["gap_count"], meta["bucket_objects_with_gaps"], meta["rados_obj_count"],
                          meta["bucket_object_count"], meta["bucket_objects_processed"]), (0, 0, 3, 2, 2))
        self.assertEqual(meta["meta_version"], self.scanner_.META_VERSION)
        self.assertIn("objects_per_sec", meta)
        self.assertEqual(self.scanner_.read_gap_results("b"), {})
        self.assertEqual(self.commands.unexpected, [])

    def test_gaps_recorded(self):
        self.add_bucket("b", [("a", [f"{M}_a", f"{M}__shadow_a.2~x_1", f"{M}__shadow_a.2~x_2"]), ("c", [f"{M}_c"])],
                        missing=(f"{M}__shadow_a.2~x_1", f"{M}__shadow_a.2~x_2", f"{M}_c"))
        self.scan_bucket()
        meta = self.meta()
        self.assertEqual((meta["gap_count"], meta["bucket_objects_with_gaps"]), (3, 2))
        results = self.scanner_.read_gap_results("b")
        self.assertEqual(sorted(results["a"]["missing_rados_objects"]),
                         [f"{M}__shadow_a.2~x_1", f"{M}__shadow_a.2~x_2"])
        self.assertEqual(results["c"]["missing_rados_objects"], [f"{M}_c"])

    def test_prefix_match(self):
        self.add_bucket("b", [("keep/a", [f"{M}_keep/a"]), ("skip/b", [f"{M}_skip/b"])],
                        missing=(f"{M}_keep/a", f"{M}_skip/b"))
        self.scanner_.match = "keep/"
        self.scan_bucket()
        self.assertEqual(list(self.scanner_.read_gap_results("b")), ["keep/a"])
        self.assertEqual(self.meta()["match"], "keep/")

    def test_empty_bucket(self):
        self.add_bucket("b", [])
        self.scan_bucket()
        self.assertGreater(self.meta()["end_time"], 0)
        self.assertEqual(self.commands.called("radosgw-admin", "bucket", "radoslist"), [])

    def test_stats_failure(self):
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=b", rc=2)
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan_bucket()
        meta = self.meta()
        self.assertEqual(meta["end_time"], 0)
        self.assertIn("'bucket stats' exited with code 2", meta["error"])
        self.assertEqual(self.scanner_.run_counts["failed"], 1)
        self.assertEqual(self.scanner_.exit_status(), 1)

    def test_stats_not_json(self):
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=b", out=b"{oops")
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan_bucket()
        self.assertIn("not valid JSON", self.meta()["error"])

    def test_radoslist_failure_keeps_gaps_found(self):
        self.add_bucket("b", [("a", [f"{M}_a"])], missing=(f"{M}_a",), radoslist_rc=1)
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan_bucket()
        self.assertIn("'bucket radoslist' exited with code 1", self.meta()["error"])
        self.assertEqual(list(self.scanner_.read_gap_results("b")), ["a"])

    def test_malformed_output_fails(self):
        self.add_bucket("b", [("a", [f"{M}_a"])])
        out = support.radoslist_output("b", [(f"{M}_a", "a")]) + b"garbage\xffno-name"
        self.commands.on("radosgw-admin", "bucket", "radoslist", "--bucket=b", out=out)
        with self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.scan_bucket()
        self.assertIn("1 unparseable 'bucket radoslist' line(s)", self.meta()["error"])
        self.assertTrue(any("Unexpected 'bucket radoslist' output" in line for line in logs.output))

    def test_bare_objects_not_checked(self):
        self.add_bucket("b", [("a", [f"{M}_a"])], listed=[(f"{M}_a", "a"), f"{M}__multipart_up.2~x.1"])
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan_bucket()
        self.assertEqual(self.meta()["gap_count"], 0)
        self.assertTrue(any("listed without a name: not checked" in line for line in logs.output))

    def test_stat_errors_fail(self):
        self.add_bucket("b", [("a", [f"{M}_a"])])
        self.data.faults[("aio_stat", f"{M}_a")] = errno.EIO
        self.scanner_.STAT_RETRY_DELAY = 0
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scan_bucket()
        self.assertIn("1 rados object(s) could not be stat'd", self.meta()["error"])

    def test_names_that_are_not_utf8_fail_the_scan(self):
        self.add_bucket("b", [("a", [f"{M}_a"])])
        out = support.radoslist_output("b", [(f"{M}_a", "a")]) + f"{M}_".encode() + b"\xfe\xff" + b"b\xff\xfe\n"
        self.commands.on("radosgw-admin", "bucket", "radoslist", "--bucket=b", out=out)
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.scan_bucket()
        self.assertIn("unparseable 'bucket radoslist' line(s)", self.meta()["error"])

    def test_rescan_replaces_results(self):
        self.add_bucket("b", [("a", [f"{M}_a"])], missing=(f"{M}_a",))
        self.scan_bucket()
        self.data.put(f"{M}_a")
        self.scan_bucket()
        self.assertEqual(self.scanner_.read_gap_results("b"), {})
        self.assertEqual(self.meta()["gap_count"], 0)

    def test_scan_without_the_gap_check_keeps_gaps(self):
        self.add_bucket("b", [("a", [f"{M}_a"])], missing=(f"{M}_a",))
        self.scan_bucket()
        before = self.meta()
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scanner_.start_bucket(BucketScan(self.scanner_, "b", made=[]), "b")
        self.assertTrue(any("Keeping the stored gaps of 1 S3 object(s)" in line for line in logs.output))
        after = self.meta()
        self.assertEqual(after["end_time"], before["end_time"])   # A scan without it leaves its fields

    def test_read_kept_results(self):
        self.assertEqual(self.scanner_.read_kept_results("b", []), {})
        self.add_bucket("b", [("a", [f"{M}_a"]), ("c", [f"{M}_c"])], missing=(f"{M}_a",))
        self.scan_bucket()
        kept = self.scanner_.read_kept_results("b", ["missing_rados_objects"])
        self.assertEqual(list(kept), ["a"])
        self.assertEqual(set(kept["a"]), {"epoch", "missing_rados_objects"})

    def test_scan_fields_only_with_the_gap_check(self):
        scan = BucketScan(self.scanner_, "b", made=[])
        self.assertEqual(self.scanner_.scan_fields(scan, 5), {})
        scan = BucketScan(self.scanner_, "b")
        self.assertEqual(self.scanner_.scan_fields(scan, 5)["rados_obj_count"], 5)

    def test_processed_count(self):
        self.add_bucket("b", [("a", [f"{M}_a"])])
        before = self.scanner_.processed_bucket_count
        self.scan_bucket()
        self.assertEqual(self.scanner_.processed_bucket_count, before + 1)
        self.assertLess(time.time() - self.meta()["start_time"], 60)


if __name__ == "__main__":
    unittest.main()
