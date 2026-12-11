"""rgw_gap_list.reports: '-g' / '-x' ( gap_list ), '-r' ( report ) and '--promexport' ( prometheus )."""

import json
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
from support import capture_stdout
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.reports.gap_list import Review
from rgw_gap_list.reports.report import ReportMixin

M = "m.1.1"


class ReviewTest(unittest.TestCase):
    def test_drop(self):
        checks = [type("C", (), {"result_key": "missing_rados_objects"})(), type("C", (), {"result_key": "repeated_data"})()]
        review = Review(checks, True)
        results = {"b": {"o": {"missing_rados_objects": [], "repeated_data": {"x": 1}},
                         "p": {"missing_rados_objects": []}}}
        review.drop(results, "b", "o")
        self.assertEqual(list(results["b"]), ["o", "p"])   # Still has a result
        review.drop(results, "b", "p")
        self.assertEqual(list(results["b"]), ["o"])
        del results["b"]["o"]["repeated_data"]
        review.drop(results, "b", "o")
        self.assertEqual(results, {})   # The bucket too, once empty
        review.drop(results, "nope", "o")
        self.assertEqual((review.verify, review.verify_errors), (True, 0))


class ReportsTestCase(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()
        self.scan.populate_sync_objects(1, 1)

    def add_results(self, bucket, results):
        self.ceph.write_syncpool_object_data(f"results.{bucket}.1", json.dumps(results))
        self.scan.record_results_count(bucket, {"results_obj_count": 1})

    def run_report(self, method, *args, **kwargs):
        with capture_stdout() as out:
            getattr(self.scan, method)(*args, **kwargs)
        return out.getvalue()


class GapListTest(ReportsTestCase):
    def setUp(self):
        super().setUp()
        self.add_results("b", {"a": {"epoch": 1.0, "missing_rados_objects": [f"{M}_a", f"{M}__shadow_a.x_1"]},
                               "n\nl": {"epoch": 1.0, "missing_rados_objects": [f"{M}_n\nl"]}})
        self.add_results("c", {"z": {"epoch": 2.0, "missing_rados_objects": [f"{M}_z"]}})

    def test_text(self):
        out = self.run_report("generate_gap_list")
        self.assertEqual(out.splitlines(), [f"s3://b/a MISSING {M}_a", f"s3://b/a MISSING {M}__shadow_a.x_1",
                                            f"s3://b/n\\nl MISSING {M}_n\\nl", f"s3://c/z MISSING {M}_z",
                                            "Missing 4 rados objects", "Repeated data: 0 S3 objects"])

    def test_bucket_selection(self):
        out = self.run_report("generate_gap_list", bucket_list=["b", "c"], exclude_bucket_list=["b"])
        self.assertEqual(out.splitlines()[0], f"s3://c/z MISSING {M}_z")

    def test_json(self):
        self.scan.json = True
        data = json.loads(self.run_report("generate_gap_list"))
        self.assertEqual((data["active_processes"], data["verified"], data["repeated_data_count"]), (False, False, 0))
        self.assertEqual(sorted(data["gap_results"]), ["b", "c"])
        self.assertEqual(data["gap_results"]["b"]["n\nl"]["missing_rados_objects"], [f"{M}_n\nl"])

    def test_verify(self):
        self.data.put(f"{M}_z")
        self.data.put(f"{M}_a")
        out = self.run_report("generate_gap_list", verify=True)
        self.assertIn(f"s3://b/a STILL MISSING {M}__shadow_a.x_1", out)
        self.assertNotIn("s3://c/z", out)
        self.assertIn("Verified Missing 2 rados objects, but found 2 rados objects", out)
        self.assertEqual(self.scan.exit_status(), 0)

    def test_verify_json_with_errors(self):
        self.scan.json = True
        self.data.faults[("aio_stat", f"{M}_z")] = 5
        with self.assertLogs("rgw-gap-list", "ERROR"):
            data = json.loads(self.run_report("generate_gap_list", verify=True))
        self.assertEqual((data["verified"], data["verify_errors"], data["found_count"]), (True, 1, 0))
        self.assertEqual(self.scan.exit_status(), 1)

    def test_verify_errors_warned(self):
        self.data.faults[("aio_stat", f"{M}_z")] = 5
        with self.assertLogs("rgw-gap-list", "ERROR"):
            out = self.run_report("generate_gap_list", verify=True)
        self.assertIn("WARNING: 1 rados object(s) could not be verified and are still listed.", out)

    def test_checks_after_lines_printed(self):
        with mock.patch.object(GapCheck, "after_lines", return_value=["after the objects"]):
            out = self.run_report("generate_gap_list")
        self.assertEqual(out.splitlines()[4:6], ["after the objects", "Missing 4 rados objects"])

    def test_active_processes_warned(self):
        self.ceph.write_syncpool_omap("sync", "other.1", json.dumps({"epoch": time.time(), "current_bucket": "x"}))
        out = self.run_report("generate_gap_list")
        self.assertTrue(out.endswith("WARNING: There are active gap list processes, results may be incomplete.\n"))

    def test_needs_results(self):
        self.ceph.remove_syncpool_object("results")
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.run_report("generate_gap_list")


class ReportTest(ReportsTestCase):
    def set_meta(self, bucket, **meta):
        self.ceph.write_syncpool_omap(f"sync.{self.scan.hash_bucket_name(bucket)}", bucket, json.dumps(meta))

    def test_no_activity(self):
        out = self.run_report("generate_report")
        self.assertEqual(out, "No active hosts.\n  No bucket state available.\n")

    def test_needs_sync_object(self):
        self.ceph.remove_syncpool_object("sync")
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.run_report("generate_report")

    def test_running_host_and_buckets(self):
        now = time.time()
        self.ceph.write_syncpool_omap("sync", "host.example.com.77", json.dumps({
            "epoch": now, "current_bucket": "big", "bucket_object_count": 200, "bucket_objects_processed": 50,
            "rados_obj_count": 60, "queue_size": 3, "objects_per_sec": 12.5, "gap_count": 1, "bucket_counter": 4,
            "current_shards": [3, 1]}))
        self.set_meta("done", start_time=now - 10, end_time=now - 5, total_time_secs=5.0, objects_per_sec=2.0,
                      bucket_object_count=10, bucket_objects_processed=10, rados_obj_count=12, gap_count=2,
                      bucket_objects_with_gaps=1, match="p/")
        self.set_meta("failed", start_time=now - 10, end_time=0, error="boom", hostname="h2", pid=1, rados_obj_count=0)
        self.set_meta("big", start_time=now - 10, end_time=0, hostname="host.example.com", pid=77, rados_obj_count=60)
        out = self.run_report("generate_report")
        self.assertIn("  host.example.com ( 1 processes )", out)
        self.assertIn("    PID: 77, big ( index shards 3, 1 ), User Objects: 50/200 (25.0%), Rados Count: 60, QD: 3, "
                      "Rate: 12.5 obj/s, Gap Count: 1, Bucket Counter: 4, Last Updated: ", out)
        self.assertIn("Total processed: 4 of 1", out)
        self.assertRegex(out, r"  done:: Object Count: \(10/10\), Rados Count: 12, Last Scan Completed: [-\d: ]+ in "
                              r"00:00:05\.000 \(2\.0 obj/s\), found 1 S3 / 2 rados gaps \(prefix: 'p/'\)\.")
        self.assertIn("(FAILED: boom)", out)
        self.assertIn("(active on host host.example.com (pid: 77))", out)

    def test_running_host_before_its_counts(self):
        self.ceph.write_syncpool_omap("sync", "h.1", json.dumps({
            "epoch": time.time(), "current_bucket": "b", "bucket_object_count": 0, "rados_obj_count": 0,
            "queue_size": 0, "bucket_counter": 1, "gap_count": 0}))
        out = self.run_report("generate_report")
        self.assertIn("User Objects: 0/0 (0.0%)", out)

    def test_bucket_states_without_times_or_meta(self):
        self.set_meta("waiting", rados_obj_count=0)
        self.ceph.write_syncpool_omap("sync.0", "odd", json.dumps("not a state"))
        out = self.run_report("generate_report")
        self.assertIn("  waiting:: Object Count: (0/0), Rados Count: 0, \n", out)
        self.assertIn("  odd:: Invalid bucket state: 'not a state'\n", out)

    def test_index_shard_progress(self):
        now = time.time()
        self.set_meta("b", start_time=now, end_time=0, hostname="h", pid=1, rados_obj_count=0, shard_run="r1")
        self.ceph.write_syncpool_omap_multi("shard-state.b", {"run": {"run_id": "r1", "num_shards": 3},
                                                              "r1.00000": {"state": "done"},
                                                              "r1.00001": {"state": "running"}})
        out = self.run_report("generate_report")
        self.assertIn("(index shards: 1/3 done, 1 scanning, 0 failed)", out)

    def test_json(self):
        self.scan.json = True
        self.set_meta("b", start_time=1.0, end_time=2.0, rados_obj_count=0, repeat_count=1)
        self.ceph.write_syncpool_omap_multi("repeat-checks.b", {"o": {"status": "GONE"}})
        data = json.loads(self.run_report("generate_report"))
        self.assertEqual(data["active_hosts"], {})
        self.assertEqual(data["bucket_state"]["b"]["repeat_checks"], {"gone": 1})   # Annotated by the repeat check

    def test_seconds_to_human(self):
        human = ReportMixin().seconds_to_human
        cases = {0: "00:00:00.000", 1.0456: "00:00:01.046", 59.9996: "00:01:00.000", 3661.5: "01:01:01.500",
                 7 * 86400: "7d", 86400 + 3661.5: "1d:01:01:01.500", -5: "00:00:00.000", 86400.0004: "1d"}
        for secs, text in cases.items():
            with self.subTest(secs=secs):
                self.assertEqual(human(secs), text)


class PrometheusTest(ReportsTestCase):
    def test_metrics(self):
        now = time.time()
        self.add_results('q"b', {"a": {"epoch": 1700000000.5, "missing_rados_objects": [f"{M}_a"]}})
        self.add_results("r", {"x": {"epoch": 1600000000.0, "missing_rados_objects": [],
                                     "repeated_data": {"rados_object": f"{M}_x"}}})
        for name, meta in (("done", {"end_time": now - 10}), ("stale", {"end_time": now - 30 * 86400}),
                           ("running", {"start_time": now, "end_time": 0})):
            self.ceph.write_syncpool_omap("sync.0", name, json.dumps(meta))
        self.ceph.write_syncpool_omap("sync", "h.1", json.dumps({"epoch": now, "current_bucket": "running"}))
        self.ceph.write_syncpool_omap("sync", "h.2", json.dumps({"epoch": now, "current_bucket": "done"}))
        lines = self.run_report("prometheus_exporter").splitlines()
        self.assertIn('rgw_gap_rados_objects_missing{bucket="q\\"b",kind="head"} 1', lines)
        self.assertIn('rgw_gap_repeated_data_objects{bucket="r"} 1', lines)
        self.assertIn("rgw_gap_results_mtime_seconds 1700000000", lines)
        for state in ("completed", "stale", "running_or_dead"):
            self.assertIn(f'rgw_gap_scan_buckets{{state="{state}"}} 1', lines)
        self.assertIn(f"rgw_gap_scan_last_completed_seconds {int(now - 10)}", lines)
        self.assertIn("rgw_gap_scan_active_hosts 1", lines)
        self.assertIn("rgw_gap_scan_active_processes 2", lines)
        self.assertTrue(all(line.startswith("#") or line.startswith("rgw_gap_") for line in lines))

    def test_reads_every_sync_shard(self):
        self.scan.shard_count = 1
        self.ceph.write_syncpool_object_data("sync", json.dumps({"shard_count": 2, "bucket_count": 2}))
        self.ceph.write_syncpool_omap("sync.1", "b", json.dumps({"end_time": time.time()}))
        lines = self.run_report("prometheus_exporter").splitlines()
        self.assertIn('rgw_gap_scan_buckets{state="completed"} 1', lines)

    def test_invalid_sync_header(self):
        self.ceph.write_syncpool_object_data("sync", "garbage")
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.run_report("prometheus_exporter")

    def test_escape(self):
        self.assertEqual(self.scan.prometheus_escape('a\\b"c\nd'), 'a\\\\b\\"c\\nd')


if __name__ == "__main__":
    unittest.main()
