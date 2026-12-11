"""rgw_gap_list.checks.gaps: the gap check ( false gaps, -x, reports, metrics )."""

import errno
import json
import threading
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
from support import DATA_POOL, NONEC_POOL
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.ceph.radosgw_admin import BI_LIST_LIMIT
from rgw_gap_list.reports.gap_list import Review
from rgw_gap_list.scan.bucket import BucketScan

M = "m.1.1"


def bi_entry(name, instance="", flags=0, kind="instance"):
    return {"type": kind, "idx": "\x80" + name, "entry": {"name": name, "instance": instance, "flags": flags}}


class FalseGapSuspectTest(unittest.TestCase):
    suspect = staticmethod(GapCheck.false_gap_suspect)

    def test_version_head(self):
        self.assertEqual(self.suspect(f"{M}__:v1_obj", "obj[v1]", M), "version")
        self.assertEqual(self.suspect(f"{M}__:v1_obj", "obj[v1]"), "version")   # Marker from the head
        self.assertIsNone(self.suspect(f"{M}__:v1_obj", "obj[v1]", "other.1.1"))

    def test_null_version_is_not_suspect(self):
        self.assertIsNone(self.suspect(f"{M}_obj", "obj[null]", M))

    def test_escaped_olh(self):
        # '_name' versioned: radoslist lists its OLH as '<marker>___name' ( '__' + '_name' )
        self.assertEqual(self.suspect(f"{M}____name", "__name", M), "olh")

    def test_ordinary_objects(self):
        for oid, key in ((f"{M}_obj", "obj"), (f"{M}__shadow_obj.x_1", "obj"), (f"{M}___u", "_u"),
                         (f"{M}___name", "__name")):
            with self.subTest(oid=oid):
                self.assertIsNone(self.suspect(oid, key, M))


class FalseGapsTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.check = GapCheck()
        self.check.bind(self.scanner())

    def test_index_entries(self):
        self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", "--object=obj", data=[bi_entry("obj")])
        self.assertEqual(self.check.index_entries("b", "obj")[0]["entry"]["name"], "obj")
        call = self.commands.called("radosgw-admin", "bi", "list")[0]
        self.assertIn(f"--max-entries={BI_LIST_LIMIT}", call)

    def test_index_entries_failures(self):
        self.commands.on("radosgw-admin", "bi", "list", "--bucket=b", "--object=x", rc=5)
        self.commands.on("radosgw-admin", "bi", "list", "--bucket=b", "--object=y", out=b"[{")
        with self.assertLogs("rgw-gap-list", "WARNING") as logs:
            self.assertIsNone(self.check.index_entries("b", "x"))
            self.assertIsNone(self.check.index_entries("b", "y"))
        self.assertIn("exited with code 5", logs.output[0])
        self.assertIn("not valid JSON", logs.output[1])

    def test_index_entries_at_the_limit(self):
        self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", "--object=x", data=[{}] * 3)
        with mock.patch("rgw_gap_list.checks.gaps.BI_LIST_LIMIT", 3), self.assertLogs("rgw-gap-list", "WARNING"):
            self.assertIsNone(self.check.index_entries("b", "x"))

    def test_delete_marker_is_not_a_gap(self):
        self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", "--object=obj",
                              data=[bi_entry("obj", "", 0, "plain"), bi_entry("obj", "dm", GapCheck.FLAG_DELETE_MARKER),
                                    bi_entry("obj", "v2", 0)])
        found = self.check.false_gaps("b", [("obj[dm]", f"{M}__:dm_obj"), ("obj[v2]", f"{M}__:v2_obj")])
        self.assertEqual(list(found), [("obj[dm]", f"{M}__:dm_obj")])
        self.assertIn("delete marker", found[("obj[dm]", f"{M}__:dm_obj")])

    def test_underscore_name_looked_up_escaped(self):
        self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", "--object=__u",
                              data=[bi_entry("__u", "dm", GapCheck.FLAG_DELETE_MARKER)])
        self.assertEqual(len(self.check.false_gaps("b", [("_u[dm]", f"{M}__:dm__u")])), 1)

    def test_unconfirmed_stays_a_gap(self):
        self.commands.on("radosgw-admin", "bi", "list", "--bucket=b", "--object=obj", rc=1)
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.assertEqual(self.check.false_gaps("b", [("obj[dm]", f"{M}__:dm_obj")]), {})

    def test_olh_under_its_own_name(self):
        self.data.put(f"{M}___name", locator=f"{M}__name", xattrs={"user.rgw.olh.info": b"x"})
        found = self.check.false_gaps("b", [("__name", f"{M}____name")])
        self.assertIn("the OLH of '_name' is", found[("__name", f"{M}____name")])

    def test_not_a_suspect_is_a_gap(self):
        self.assertEqual(self.check.false_gaps("b", [("obj", f"{M}_obj")]), {})

    def test_olh_without_its_xattr_is_a_gap(self):
        self.data.put(f"{M}___name", locator=f"{M}__name")
        self.assertEqual(self.check.false_gaps("b", [("__name", f"{M}____name")]), {})


class GapBucketCheckTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scanner_ = self.scanner()
        self.scan = BucketScan(self.scanner_, "b")
        self.bc = self.scan.checks["gaps"]

    def test_add_counts_objects_once(self):
        self.bc.add("o", "t1")
        self.bc.add("o", "t2")
        self.bc.add("p", "t3")
        self.assertEqual(self.bc.counts(), {"gap_count": 3, "bucket_objects_with_gaps": 2})
        self.assertEqual(self.scan.results["o"]["missing_rados_objects"], ["t1", "t2"])

    def test_counted_once_across_a_flush(self):
        self.scan.RESULTS_OBJECT_SIZE = 1
        self.scanner_.populate_sync_objects(1, 1)
        self.bc.add("o", "t1")
        self.bc.add("o", "t2")
        self.assertEqual(self.bc.bucket_objects_with_gaps, 1)

    def test_restore(self):
        self.bc.restore("o", ["t1", "t2"], 4.0)
        self.assertEqual(self.bc.gap_count, 2)
        self.assertEqual(self.scan.results["o"]["epoch"], 4.0)

    def test_suspects_held_until_finish(self):
        self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", "--object=obj",
                              data=[bi_entry("obj", "dm", GapCheck.FLAG_DELETE_MARKER), bi_entry("obj", "v2")])
        self.bc.on_missing("obj[dm]", f"{M}__:dm_obj", M)
        self.bc.on_missing("obj[v2]", f"{M}__:v2_obj", M)
        self.bc.on_missing("plain", f"{M}_plain", M)
        self.assertEqual(self.bc.gap_count, 1)
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.bc.finish()
        self.assertEqual(self.bc.gap_count, 2)
        self.assertEqual(sorted(self.scan.results), ["obj[v2]", "plain"])
        self.assertTrue(any("Not a gap: s3://b/obj[dm]" in line for line in logs.output))
        self.bc.finish()   # Nothing left

    def test_no_false_gap_checks_for_index_shard_scans(self):
        self.scan.false_gap_checks = False
        self.bc.on_missing("obj[dm]", f"{M}__:dm_obj", M)
        self.assertEqual(self.bc.gap_count, 1)

    def test_false_gap_check_failure_keeps_gaps(self):
        self.bc.on_missing("obj[dm]", f"{M}__:dm_obj", M)
        with mock.patch.object(GapCheck, "false_gaps", side_effect=RuntimeError("down")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.bc.finish()
        self.assertEqual(self.bc.gap_count, 1)

    def test_states(self):
        self.bc.add("o", "t")
        self.assertEqual(self.bc.end_state(5.0, ""), {"end_time": 5.0, "gap_count": 1, "bucket_objects_with_gaps": 1})
        failed = self.bc.fail_state(6.0, "boom")
        self.assertEqual((failed["end_time"], failed["failed_time"], failed["error"]), (0, 6.0, "boom"))
        self.assertEqual(self.scanner_.check("gaps").start_state(1.0, "p"),
                         {"gap_count": 0, "bucket_objects_with_gaps": 0, "end_time": 0, "match": "p"})


class GapCheckTest(unittest.TestCase):
    def setUp(self):
        self.check = GapCheck()
        self.check.bind(mock.Mock(prometheus_escape=lambda v: v.replace('"', '\\"')))

    def test_always_enabled(self):
        self.assertTrue(self.check.enabled)
        self.assertTrue(self.check.in_run({}))
        self.assertFalse(self.check.in_run({"do_gaps": False}))
        self.assertIsNone(self.check.joins({}))

    def test_due(self):
        self.check.scanner.check_due.return_value = False
        self.assertFalse(self.check.due("b", {"end_time": 3.0, "match": "x"}))
        self.check.scanner.check_due.assert_called_once_with("b", "gap scan", 3.0, "x")

    def test_text_lines(self):
        entry = {"missing_rados_objects": ["m_a", "m_a\nb"]}
        self.assertEqual(self.check.text_lines("b", "a", entry, Review([], False)),
                         ["s3://b/a MISSING m_a", "s3://b/a MISSING m_a\\nb"])
        self.assertEqual(self.check.text_lines("b", "a", entry, Review([], True))[0], "s3://b/a STILL MISSING m_a")
        self.assertEqual(self.check.text_lines("b", "a", {}, Review([], False)), [])

    def test_summary(self):
        results = {"b": {"a": {"missing_rados_objects": ["1", "2"]}}, "c": {"d": {"missing_rados_objects": ["3"]}}}
        self.assertEqual(self.check.summary_lines(results, Review([], False)), ["Missing 3 rados objects"])
        self.check.found_count, self.check.not_gaps = 2, 1
        self.assertEqual(self.check.summary_lines(results, Review([], True)),
                         ["Verified Missing 3 rados objects, but found 2 rados objects, 1 not gaps "
                          "( listed by 'bucket radoslist' but never created )"])

    def test_json_fields(self):
        self.assertEqual(self.check.json_fields({}, Review([], False)), {})
        self.assertEqual(self.check.json_fields({}, Review([], True)), {"found_count": 0, "not_gaps": 0})

    def test_report(self):
        self.assertEqual(self.check.report_found({"bucket_objects_with_gaps": 2, "gap_count": 5}),
                         "found 2 S3 / 5 rados gaps")
        self.assertEqual(self.check.host_fields({"gap_count": 7}), ["Gap Count: 7"])

    def test_classify(self):
        self.assertEqual(self.check.classify(f"{M}__multipart_o.2~x.1", "o"), "multipart_tail")
        self.assertEqual(self.check.classify(f"{M}__shadow_o.2~x_1", "o"), "multipart_tail")
        self.assertEqual(self.check.classify(f"{M}_o", "o"), "head")
        self.assertEqual(self.check.classify("other.1.1_x", "o"), "other")

    def test_metrics(self):
        self.check.metrics_collect("b\"q", {"o": {"missing_rados_objects": [f"{M}_o", f"{M}__shadow_o.x_1"]},
                                            "p": {"missing_rados_objects": [f"{M}__shadow_p.x_1"]}})
        lines = self.check.metrics_lines()
        self.assertIn('rgw_gap_s3_objects_affected{bucket="b\\"q",kind="multipart_tail"} 2', lines)
        self.assertIn('rgw_gap_rados_objects_missing{bucket="b\\"q",kind="head"} 1', lines)
        self.assertIn("# TYPE rgw_gap_rados_objects_missing gauge", lines)


class VerifyTest(support.ClusterTestCase):
    """-x: each recorded gap stat'd again."""

    pools = (DATA_POOL, NONEC_POOL)

    def setUp(self):
        super().setUp()
        self.check = GapCheck()
        self.check.bind(self.scanner())

    def review(self, results):
        review = Review([self.check], True)
        self.check.review(results, review)
        return review

    def test_found_objects_dropped(self):
        self.data.put(f"{M}_a")
        self.cluster.pool(NONEC_POOL).put(f"{M}__multipart_c.1", ns="multipart")
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a"]},
                         "c": {"missing_rados_objects": [f"{M}__multipart_c.1", f"{M}__multipart_c.2"]}},
                   "e": {"e": {"missing_rados_objects": [f"{M}_e"]}}}
        review = self.review(results)
        self.assertEqual(results, {"b": {"c": {"missing_rados_objects": [f"{M}__multipart_c.2"]}},
                                   "e": {"e": {"missing_rados_objects": [f"{M}_e"]}}})
        self.assertEqual((self.check.found_count, review.verify_errors), (2, 0))

    def test_same_object_listed_twice(self):
        # Merged from two results objects: each listing is verified, and removed, once
        self.data.put(f"{M}_a")
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a", f"{M}_a"]}}}
        self.review(results)
        self.assertEqual((results, self.check.found_count), ({}, 2))

    def test_error_resolving_logged(self):
        self.data.put(f"{M}_a")
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a"]}}}
        with mock.patch.object(Review, "drop", side_effect=RuntimeError("boom")), \
                self.assertLogs("rgw-gap-list", "ERROR") as logs:
            review = self.review(results)
        self.assertIn(f"Error verifying {M}_a: boom", logs.output[0])
        self.assertEqual(review.verify_errors, 1)   # Left listed, unverified

    def test_error_resolving_in_a_callback_logged(self):
        # Every stat reports after submission: the last callback resolves the object
        self.data.put(f"{M}_a")
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a"]}}}
        real = self.check.scanner.ceph.aio_stat_pool
        errors = []

        def later(callback):
            def run(*args):
                try:
                    callback(*args)
                except Exception as e:  # noqa: BLE001  # pylint: disable=broad-exception-caught
                    errors.append(e)
            return lambda *args: threading.Timer(0.02, run, args).start()
        with mock.patch.object(Review, "drop", side_effect=RuntimeError("boom")), \
                mock.patch.object(self.check.scanner.ceph, "aio_stat_pool",
                                  lambda obj, idx, callback, locator: real(obj, idx, later(callback), locator)), \
                self.assertLogs("rgw-gap-list", "ERROR") as logs:
            review = self.review(results)
        self.assertIn(f"Error verifying {M}_a: boom", logs.output[0])
        self.assertEqual((review.verify_errors, errors), (1, []))   # Nothing raised into librados

    def test_underscore_head_stat_with_locator(self):
        self.data.put(f"{M}___u", locator=f"{M}__u")
        results = {"b": {"_u": {"missing_rados_objects": [f"{M}___u"]}}}
        self.review(results)
        self.assertEqual(results, {})

    def test_errors_left_listed(self):
        self.data.faults[("aio_stat", f"{M}_a")] = errno.EIO
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a"]}}}
        with self.assertLogs("rgw-gap-list", "ERROR"):
            review = self.review(results)
        self.assertEqual(review.verify_errors, 1)
        self.assertEqual(list(results["b"]), ["a"])

    def test_async_callbacks(self):
        self.cluster.async_callbacks = True
        self.check.scanner.max_inflight = 4
        results = {"b": {f"o{i}": {"missing_rados_objects": [f"{M}_o{i}"]} for i in range(100)}}
        for i in range(0, 100, 2):
            self.data.put(f"{M}_o{i}")
        self.review(results)
        self.assertEqual(sorted(results["b"]), sorted(f"o{i}" for i in range(1, 100, 2)))
        self.assertEqual(self.check.found_count, 50)

    def test_completion_error_is_unverified(self):
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a"]}}}
        with mock.patch("rados.Completion.get_return_value", side_effect=RuntimeError("x")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            review = self.review(results)
        self.assertEqual(review.verify_errors, 1)

    def test_old_false_gaps_dropped(self):
        self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", "--object=obj",
                              data=[bi_entry("obj", "dm", GapCheck.FLAG_DELETE_MARKER)])
        results = {"b": {"obj[dm]": {"missing_rados_objects": [f"{M}__:dm_obj"]}}}
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.review(results)
        self.assertEqual((results, self.check.not_gaps), ({}, 1))

    def test_listing_only(self):
        results = {"b": {"a": {"missing_rados_objects": [f"{M}_a"]}}}
        self.data.put(f"{M}_a")
        self.check.review(results, Review([self.check], False))
        self.assertEqual(list(results["b"]), ["a"])   # -g: not stat'd
        self.assertEqual(json.dumps(results).count(M), 1)


if __name__ == "__main__":
    unittest.main()
