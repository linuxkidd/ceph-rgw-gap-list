"""rgw_gap_list.checks.repeat.check: the repeated data check ( --check-repeat ) and its repairs."""

import argparse
import hashlib
import io
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
from rgw_gap_list.checks.repeat import RepeatCheck
from rgw_gap_list.checks.repeat.check import RepeatBucketCheck
from rgw_gap_list.checks.repeat.checker import RepeatChecker
from rgw_gap_list.reports.gap_list import Review
from rgw_gap_list.scan.bucket import BucketScan

P = 1024
M = "m.1.1"


def damaged(size):
    first = bytes((i * 7 + 3) % 251 for i in range(P))
    return (first * (size // P + 1))[:size]


def original(size):
    return bytes((i * 13 + 5) % 253 for i in range(size))


def parser():
    """The options RepeatCheck.validate reads, as the command line has them."""
    p = argparse.ArgumentParser()
    for flag, dest in (("-g", "gaps"), ("-r", "report"), ("-d", "delete"), ("-x", "verify"), ("--promexport", "promexport")):
        p.add_argument(flag, dest=dest, action="store_true")
    p.add_argument("-b", "--bucketlist", default="")
    RepeatCheck.add_arguments(p)
    return p


class OptionsTest(unittest.TestCase):
    def validate(self, *argv):
        p = parser()
        args = p.parse_args(list(argv))
        scanning = not (args.promexport or args.gaps or args.report or args.delete or args.verify)
        with mock.patch("sys.stderr", new_callable=io.StringIO) as err:
            try:
                RepeatCheck.validate(args, p, scanning)
            except SystemExit:
                return err.getvalue()
        return None

    def test_valid(self):
        for argv in ([], ["--check-repeat"], ["--check-repeat", "--rgw_get_obj_max_req_size", "8M"],
                     ["-x"], ["-x", "--source-search"], ["-x", "--repair"],
                     ["-x", "--repair", "-b", "b", "--source-bucket", "src"],
                     ["--check-repeat", "--repair", "--yes-i-really-really-mean-it"]):
            with self.subTest(argv=argv):
                self.assertIsNone(self.validate(*argv))

    def test_invalid(self):
        cases = {("-g", "--repair"): "not with -g",
                 ("-r", "--source-search"): "not with -g",
                 ("-x", "--check-repeat"): "--check-repeat is a scan option",
                 ("--rgw_get_obj_max_req_size", "4M"): "only used with --check-repeat",
                 ("--source-search",): "--source-search is used with -x",
                 ("--repair",): "add --check-repeat",
                 ("--check-repeat", "--repair"): "--yes-i-really-really-mean-it",
                 ("-x", "--source-bucket", "src"): "only used with -x --repair",
                 ("-x", "--repair", "--source-bucket", "src"): "exactly one bucket in -b",
                 ("-x", "--repair", "-b", "a b", "--source-bucket", "src"): "exactly one bucket in -b",
                 ("-x", "--repair", "-b", "a", "--source-bucket", "bad name"): "invalid bucket name"}
        for argv, message in cases.items():
            with self.subTest(argv=argv):
                self.assertIn(message, self.validate(*argv) or "")

    def test_size_parsed(self):
        self.assertEqual(parser().parse_args(["--rgw_get_obj_max_req_size", "8M"]).rgw_get_obj_max_req_size, 8 << 20)


class ConfigureTest(support.ClusterTestCase):
    def configure(self, *argv):
        check = RepeatCheck()
        check.configure(parser().parse_args(list(argv)), self.ceph)
        self.addCleanup(check.close)
        return check

    def test_not_enabled(self):
        check = self.configure()
        self.assertFalse(check.enabled)
        self.assertIsNone(check.checker)
        self.assertIsNone(check.repairer)

    def test_check_repeat(self):
        check = self.configure("--check-repeat")
        self.assertTrue(check.enabled)
        self.assertEqual(check.checker.period, 4 << 20)
        self.assertEqual(self.configure("--check-repeat", "--rgw_get_obj_max_req_size", "1M").checker.period, 1 << 20)

    def test_repairer(self):
        check = self.configure("-x", "--source-search")
        self.assertFalse(check.repairer.apply)
        check = self.configure("-x", "--repair", "-b", "b", "--source-bucket", "src")
        self.assertTrue(check.repairer.apply)
        self.assertEqual(check.repairer.source_bucket, "src")


class SchedulingTest(unittest.TestCase):
    def setUp(self):
        self.check = RepeatCheck()
        self.check.bind(mock.Mock())
        self.check.checker = mock.Mock(period=P)

    def test_due_with_another_period(self):
        self.check.scanner.check_due.return_value = False
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.assertTrue(self.check.due("b", {"repeat_scan_time": 5.0, "repeat_period": 2 * P}))
        self.assertFalse(self.check.due("b", {"repeat_scan_time": 5.0, "repeat_period": P}))
        self.check.scanner.check_due.assert_called_with("b", "repeated data check", 5.0, "")

    def test_upgrade_state(self):
        meta = {"end_time": 9.0, "match": "p", "repeat_period": P}
        self.check.upgrade_state(meta)
        self.assertEqual((meta["repeat_scan_time"], meta["repeat_match"]), (9.0, "p"))
        meta = {"end_time": 9.0, "match": "p"}
        self.check.upgrade_state(meta)
        self.assertEqual((meta["repeat_scan_time"], meta["repeat_match"]), (0, ""))
        meta = {"repeat_scan_time": 3.0}
        self.check.upgrade_state(meta)
        self.assertEqual(meta, {"repeat_scan_time": 3.0})

    def test_runs(self):
        self.assertEqual(self.check.run_info(True), {"repeat_period": P})
        self.assertEqual(self.check.run_info(False), {"repeat_period": None})
        self.assertTrue(self.check.in_run({"do_repeat": True}))
        self.assertTrue(self.check.in_run({}))   # A run without the field: as enabled here
        self.assertIsNone(self.check.joins({"repeat_period": P}))
        self.assertEqual(self.check.joins({"repeat_period": 2 * P}), f"--check-repeat ( period {2 * P} )")
        self.check.checker = None
        self.assertFalse(self.check.in_run({}))
        self.assertIsNotNone(self.check.joins({"repeat_period": P}))

    def test_start_state(self):
        self.assertEqual(self.check.start_state(7.0, ""), {"repeat_scan_time": 0, "repeat_start_time": 7.0,
                                                           "repeat_error": ""})

    def test_check_outcome(self):
        outcome = RepeatCheck.check_outcome
        self.assertEqual(outcome({"status": "CONFIRMED", "repair": {"status": "REPAIRED"}}), "repaired")
        self.assertEqual(outcome({"status": "CONFIRMED", "source": {"status": "NOT FOUND"}}), "no source")
        self.assertEqual(outcome({"status": "CONFIRMED", "source": {"status": "DAMAGED"}}), "no source")
        self.assertEqual(outcome({"status": "NOT CONFIRMED"}), "not confirmed")
        self.assertEqual(outcome({}), "unknown")


class BucketCheckTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.check = self.scanner_.check("repeat")
        self.check.checker = mock.Mock(period=P)
        self.scan = BucketScan(self.scanner_, "b")
        self.bc = self.scan.checks["repeat"]

    def group(self, heads=(f"{M}_o",), tails=(), sizes=None, multipart=False):
        sizes = {f"{M}_o": 2 * P} if sizes is None else sizes
        return {"object": "o", "heads": list(heads), "tails": list(tails), "multipart": multipart, "locator": "",
                "sizes": sizes, "pending": 0, "closed": True, "incomplete": False}

    def test_made(self):
        self.assertTrue(self.bc.made)
        self.assertIsInstance(self.bc, RepeatBucketCheck)

    def test_on_group_submits_candidates(self):
        tails = [f"{M}__shadow_o.x_10", f"{M}__shadow_o.x_2"]
        self.bc.on_group(self.group(tails=tails, sizes={f"{M}_o": 2 * P, tails[0]: 5, tails[1]: 6}))
        item, record, waiter = self.check.checker.submit.call_args[0]
        self.assertEqual(item["tails"], [(tails[1], 6), (tails[0], 5)])   # In stripe order
        self.assertEqual((item["head"], item["size"]), (f"{M}_o", 2 * P))
        self.assertEqual((record, waiter), (self.bc.record, self.bc.waiter))
        self.assertEqual(self.bc.repeat_checked, 1)

    def test_on_group_ignores_others(self):
        for group in (self.group(multipart=True), self.group(heads=()), self.group(heads=("a", "b")),
                      self.group(sizes={}), self.group(sizes={f"{M}_o": P})):
            self.bc.on_group(group)
        self.check.checker.submit.assert_not_called()
        self.assertEqual(self.bc.counts(), {"repeat_count": 0, "repeat_checked": 0, "repeat_unchecked": 0})

    def test_on_group_tail_missing(self):
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.bc.on_group(self.group(tails=["t_1"]))
        self.assertEqual(self.bc.repeat_unchecked, 1)
        self.check.checker.submit.assert_not_called()

    def test_record(self):
        item = {"bucket": "b", "object": "o", "tails": [("t_1", 5)]}
        self.bc.record(item, {"status": "repeated", "rados_object": f"{M}_o", "size": 2 * P, "period": P,
                              "etag": "e", "md5": "m"})
        self.assertEqual(self.scan.results["o"]["repeated_data"],
                         {"rados_object": f"{M}_o", "size": 2 * P, "period": P, "etag": "e", "md5": "m", "tails": ["t_1"]})
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.bc.record(item, {"status": "error", "detail": "EIO"})
            self.bc.record(item, {"status": "changed"})
        self.bc.record(item, {"status": "clean"})
        self.assertEqual((self.bc.repeat_count, self.bc.repeat_unchecked), (1, 1))

    def test_repairs_queued_after_the_scan(self):
        import queue
        self.check.repair_queue = queue.Queue()
        self.bc.add("o", {"rados_object": "h"})
        self.bc.restore("p", {"rados_object": "h2"}, 1.0)   # Carried over: not queued again
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.bc.after()
        self.assertEqual(self.check.repair_queue.get_nowait(), ("b", [("b", "o", {"rados_object": "h"})]))
        self.assertEqual(self.bc.repeat_count, 2)
        self.bc.after()
        self.assertTrue(self.check.repair_queue.empty())

    def test_states(self):
        self.bc.repeat_count, self.bc.repeat_checked = 1, 3
        end = self.bc.end_state(8.0, "p")
        self.assertEqual((end["repeat_scan_time"], end["repeat_match"], end["repeat_period"], end["repeat_count"]),
                         (8.0, "p", P, 1))
        failed = self.bc.fail_state(9.0, "boom")
        self.assertEqual((failed["repeat_scan_time"], failed["repeat_failed_time"], failed["repeat_error"]),
                         (0, 9.0, "boom"))
        self.assertNotIn("repeat_period", failed)   # Not checked: due again
        self.assertEqual(self.bc.shard_state()["repeat_period"], P)
        self.assertEqual(RepeatBucketCheck(self.check, self.scan, False).shard_state(), {})

    def test_finish_waits_for_the_checker(self):
        self.bc.finish()
        self.check.checker.wait.assert_called_once_with(self.bc.waiter)


class ScanTest(support.ClusterTestCase):
    """A bucket scan with --check-repeat."""

    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.scanner_.populate_sync_objects(1, 1)
        self.check = self.scanner_.check("repeat")
        self.check.checker = RepeatChecker(self.ceph, P, threads=2)
        self.addCleanup(self.check.close)

    def test_repeated_data_found(self):
        etag = hashlib.md5(original(3 * P)).hexdigest()
        self.add_bucket("b", [("bad", [f"{M}_bad"]), ("good", [f"{M}_good"]), ("small", [f"{M}_small"])])
        self.data.put(f"{M}_bad", damaged(3 * P), xattrs={"user.rgw.etag": etag.encode() + b"\0"})
        self.data.put(f"{M}_good", original(3 * P), xattrs={"user.rgw.etag": etag.encode() + b"\0"})
        self.scanner_.process_bucket("b")
        results = self.scanner_.read_gap_results("b")
        self.assertEqual(list(results), ["bad"])
        self.assertEqual(results["bad"]["repeated_data"]["etag"], etag)
        meta = self.scanner_.get_bucket_meta("b")
        self.assertEqual((meta["repeat_count"], meta["repeat_checked"], meta["repeat_period"]), (1, 2, P))
        self.assertGreater(meta["repeat_scan_time"], 0)
        self.assertEqual(self.omap("results")["b"]["repeat_count"], 1)
        self.assertEqual(self.scanner_.run_counts["scanned: gaps and repeated data"], 1)

    def test_check_alone_keeps_the_gaps(self):
        self.add_bucket("b", [("gap", [f"{M}_gap"]), ("bad", [f"{M}_bad"])], missing=(f"{M}_gap",))
        etag = hashlib.md5(original(3 * P)).hexdigest()
        self.data.put(f"{M}_bad", damaged(3 * P), xattrs={"user.rgw.etag": etag.encode() + b"\0"})
        self.check.checker.close()
        self.check.checker = None
        self.scanner_.process_bucket("b")        # Gaps only
        gap_end = self.scanner_.get_bucket_meta("b")["end_time"]
        self.check.checker = RepeatChecker(self.ceph, P, threads=1)
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.scanner_.process_bucket("b")    # Only the repeated data check is due
        self.assertEqual(self.scanner_.run_counts["scanned: repeated data"], 1)
        results = self.scanner_.read_gap_results("b")
        self.assertEqual(sorted(results), ["bad", "gap"])
        meta = self.scanner_.get_bucket_meta("b")
        self.assertEqual((meta["end_time"], meta["gap_count"]), (gap_end, 1))
        self.assertIn("repeat_objects_per_sec", meta)   # The scan's rate is the repeated data check's

    def test_failed_scan(self):
        self.add_bucket("b", [("a", [f"{M}_a"])], radoslist_rc=1)
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.scanner_.process_bucket("b")
        meta = self.scanner_.get_bucket_meta("b")
        self.assertEqual((meta["repeat_scan_time"], meta["end_time"]), (0, 0))
        self.assertIn("exited with code 1", meta["repeat_error"])


class ReviewTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.check = self.scanner_.check("repeat")
        self.etag = hashlib.md5(original(3 * P)).hexdigest()

    def stored(self, *names):
        return {"b": {name: {"epoch": 1.0, "missing_rados_objects": [],
                             "repeated_data": {"rados_object": f"{M}_{name}", "size": 3 * P, "period": P,
                                               "etag": self.etag, "md5": "m"}} for name in names}}

    def review(self, results, verify):
        review = Review(self.scanner_.checks, verify)
        self.check.review(results, review)
        return review

    def test_verify(self):
        self.data.put(f"{M}_still", damaged(3 * P), xattrs={"user.rgw.etag": self.etag.encode() + b"\0"})
        self.data.put(f"{M}_fixed", original(3 * P), xattrs={"user.rgw.etag": self.etag.encode() + b"\0"})
        self.data.put(f"{M}_err", damaged(3 * P), xattrs={"user.rgw.etag": self.etag.encode() + b"\0"})
        self.data.faults[("get_xattrs", f"{M}_err")] = rados.Error("EIO")
        results = self.stored("still", "fixed", "gone", "err")
        with self.assertLogs("rgw-gap-list", "ERROR"):
            review = self.review(results, True)
        self.assertEqual(sorted(results["b"]), ["err", "still"])
        self.assertEqual((self.check.repeat_fixed, review.verify_errors), (2, 1))
        self.assertEqual(self.check.summary_lines(results, review),
                         ["Verified Repeated data: 2 S3 objects, 2 no longer repeated or present"])
        self.assertEqual(self.check.json_fields(results, review), {"repeated_data_fixed": 2, "repeated_data_count": 2})

    def test_verify_with_repairs_and_nothing_left(self):
        self.check.repairer = mock.Mock()
        results = self.stored("gone")
        self.review(results, True)
        self.assertEqual(results, {})
        self.check.repairer.process.assert_not_called()
        self.assertIsNone(self.sync_object("repeat-checks.b"))

    def test_listing_shows_stored_checks(self):
        self.ceph.write_syncpool_omap_multi("repeat-checks.b", {
            "a": {"key": "a", "head_object": f"{M}_a", "status": "CONFIRMED", "checked": 1.0},
            "b": {"key": "b", "head_object": "other-head", "status": "GONE"}})
        results = self.stored("a", "b")
        self.review(results, False)
        self.assertEqual(results["b"]["a"]["repeated_data"]["check"]["status"], "CONFIRMED")
        self.assertNotIn("check", results["b"]["b"]["repeated_data"])   # Another head's
        lines = self.check.text_lines("b", "a", results["b"]["a"], Review([], False))
        self.assertEqual(lines[0], f"s3://b/a REPEATED DATA {M}_a {3 * P} period {P}")
        self.assertEqual(self.check.text_lines("b", "b", results["b"]["b"], Review([], False)),
                         [f"s3://b/b REPEATED DATA {M}_b {3 * P} period {P}"])   # No check to show
        self.assertRegex(lines[1], r"^  check \d{4}-\d\d-\d\d \d\d:\d\d:\d\d: CONFIRMED$")
        self.assertEqual(self.check.text_lines("b", "x", {}, Review([], False)), [])

    def test_verify_with_repairer(self):
        for name in ("a", "b"):
            self.data.put(f"{M}_{name}", damaged(3 * P), xattrs={"user.rgw.etag": self.etag.encode() + b"\0"})
        self.check.repairer = mock.Mock(apply=False)
        self.check.repairer.process.return_value = [
            {"bucket": "b", "key": "a", "object": "a", "head_object": f"{M}_a", "status": "CONFIRMED",
             "repair": {"status": "REPAIRED", "bytes": 3 * P, "source": "s3://b/s"}},
            {"bucket": "b", "key": "b", "object": "b", "head_object": f"{M}_b", "status": "CONFIRMED",
             "source": {"status": "ERROR", "detail": "x"}}]
        results = self.stored("a", "b")
        review = self.review(results, True)
        self.assertEqual(list(results["b"]), ["b"])   # The repaired one dropped
        self.assertEqual(results["b"]["b"]["repeated_data"]["check"]["source"]["status"], "ERROR")
        self.assertEqual(sorted(self.omap("repeat-checks.b")), ["a", "b"])
        self.assertEqual(self.scanner_.run_counts["check errors"], 1)
        self.assertEqual(self.check.summary_lines(results, review),
                         ["Verified Repeated data: 1 S3 objects, 1 repaired",
                          "Repeated data checked: 2, CONFIRMED: 2", "Repairs: REPAIRED: 1"])
        after = self.check.after_lines(review)
        self.assertEqual(after[0], f"s3://b/a REPAIRED REPEATED DATA {M}_a")
        fields = self.check.json_fields(results, review)
        self.assertEqual(fields["repeated_data_checks"]["counts"], {"CONFIRMED": 2})
        self.assertEqual(len(fields["repeated_data_checks"]["repaired"]), 1)

    def test_dry_run_summary(self):
        self.check.repairer = mock.Mock(apply=False)
        self.check.checks = [{"status": "CONFIRMED"}]
        self.check.check_counts["CONFIRMED"] = 1
        self.check.repair_counts["READY"] = 1
        self.assertEqual(self.check.summary_lines({}, Review([], True))[-1],
                         "Repairs: READY: 1  ( dry run: add --repair to write )")


class ReportTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.check = self.scanner_.check("repeat")

    def test_report_annotate(self):
        self.ceph.write_syncpool_omap_multi("repeat-checks.b", {"a": {"status": "CONFIRMED", "repair": {"status": "READY"}},
                                                                "c": {"status": "GONE"}})
        data = {"repeat_count": 2}
        self.check.report_annotate("b", data)
        self.assertEqual(data["repeat_checks"], {"ready": 1, "gone": 1})
        data = {"repeat_count": 0}
        self.check.report_annotate("b", data)
        self.assertNotIn("repeat_checks", data)
        data = {"repeat_count": 1}
        self.check.report_annotate("none-stored", data)
        self.assertNotIn("repeat_checks", data)

    def test_report_found(self):
        self.assertEqual(self.check.report_found({}), "")
        self.assertEqual(self.check.report_found({"repeat_checked": 5, "repeat_count": 2, "repeat_unchecked": 1,
                                                  "repeat_checks": {"ready": 1, "gone": 1}}),
                         ", 2 repeated data (1 gone, 1 ready) of 5 checked (1 unchecked)")
        self.assertEqual(self.check.report_found({"repeat_checked": 5}), ", 0 repeated data of 5 checked")

    def test_report_status(self):
        now = time.time()
        self.assertEqual(self.check.report_status({}, {}), "")
        self.assertRegex(self.check.report_status({"repeat_scan_time": now}, {}), r"^ Repeated data checked: \d{4}-")
        self.assertIn("Repeated data check FAILED: boom",
                      self.check.report_status({"repeat_error": "boom"}, {}))
        running = {"h": {"5": {}}}
        data = {"repeat_scan_time": 0, "repeat_start_time": now, "end_time": now - 10, "hostname": "h", "pid": 5}
        self.assertIn("(active on host h (pid: 5))", self.check.report_status(data, running))
        self.assertIn("(never completed)", self.check.report_status(data, {}))

    def test_metrics(self):
        self.ceph.write_syncpool_omap_multi("repeat-checks.b", {"a": {"key": "a", "status": "CONFIRMED",
                                                                      "repair": {"status": "REPAIRED"}},
                                                                "old": {"key": "old", "status": "GONE"}})
        self.check.metrics_collect("b", {"a": {"repeated_data": {}}, "x": {"missing_rados_objects": ["m"]}})
        self.check.metrics_collect("c", {"x": {"missing_rados_objects": ["m"]}})
        lines = self.check.metrics_lines()
        self.assertIn('rgw_gap_repeated_data_objects{bucket="b"} 1', lines)
        self.assertFalse(any('bucket="c"' in line for line in lines))
        self.assertIn('rgw_gap_repeated_data_checks{bucket="b",outcome="repaired"} 1', lines)
        self.assertEqual(sum("outcome=" in line for line in lines), 1)   # 'old' isn't listed any more

    def test_store_and_read_checks(self):
        self.assertEqual(self.check.read_checks("b"), {})
        self.check.store_checks("b", [{"key": "o", "status": "GONE"}])
        stored = self.check.read_checks("b")
        self.assertEqual(stored["o"]["status"], "GONE")
        self.assertIn("checked", stored["o"])
        self.check.store_checks("b", [])


class RepairThreadTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.check = self.scanner_.check("repeat")

    def test_worker_stores_and_counts(self):
        repairer = mock.Mock()
        repairer.process.side_effect = [[{"key": "o", "bucket": "b", "status": "ERROR"},
                                         {"key": "p", "bucket": "b", "status": "CONFIRMED",
                                          "repair": {"status": "FAILED"}}],
                                        RuntimeError("down")]
        self.check.repairer = repairer
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.check.start()
        self.check.repair_queue.put(("b", [("b", "o", {}), ("b", "p", {})]))
        self.check.repair_queue.put(("c", [("c", "q", {})]))
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            self.check.finish()
        self.assertIsNone(self.check.repair_thread)
        self.assertEqual(sorted(self.omap("repeat-checks.b")), ["o", "p"])
        self.assertEqual(self.scanner_.run_counts["check errors"], 3)
        self.assertTrue(any("Repeated data checks for c failed: down" in line for line in logs.output))
        self.assertTrue(any("3 repeated data check(s) or repair(s) failed" in line for line in logs.output))
        self.check.close()
        repairer.close.assert_called_once()

    def test_finish_without_repairs(self):
        self.check.finish()
        self.check.close()

    def test_finish_with_nothing_queued(self):
        self.check.repairer = mock.Mock()
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.check.start()
        with mock.patch("rgw_gap_list.checks.repeat.check.logger") as log:
            self.check.finish()
        log.info.assert_not_called()   # Nothing to wait for
        self.assertIsNone(self.check.repair_thread)

    def test_bucket_check_finish_without_a_checker(self):
        bucket_check = self.check.bucket_check(None, made=False)
        self.assertIsNone(bucket_check.finish())


if __name__ == "__main__":
    unittest.main()
