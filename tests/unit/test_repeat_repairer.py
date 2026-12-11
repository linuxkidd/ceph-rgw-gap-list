"""rgw_gap_list.checks.repeat.repairer: confirming repeated data, the source search and the repair."""

import hashlib
import json
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
from rgw_gap_list.ceph.names import head_locator
from rgw_gap_list.checks.repeat.repairer import RepeatedDataRepairer, data_layout, format_repeat_check

P = 1024   # The period
S = 2048   # Tail stripe size
M = "m.1.1"
OTHER = "o.2.2"


def damaged(size):
    first = bytes((i * 7 + 3) % 251 for i in range(P))
    return (first * (size // P + 1))[:size]


def original(size):
    return bytes((i * 13 + 5) % 253 for i in range(size))


def stat_json(name, size, etag, head_size, prefix, marker=M, multipart=False, attrs=None):
    """'radosgw-admin object stat' of a single-part ( or multipart ) object."""
    rule = {"start_part_num": 1 if multipart else 0, "start_ofs": head_size, "part_size": 0,
            "stripe_max_size": S, "override_prefix": ""}
    return {"name": name, "size": size, "etag": etag,
            "manifest": {"obj_size": size, "head_size": head_size, "max_head_size": head_size, "prefix": prefix,
                         "rules": [{"key": 0, "val": rule}], "tail_instance": "",
                         "tail_placement": {"bucket": {"name": "b", "marker": marker}}},
            "attrs": attrs or {}}


class LayoutTest(unittest.TestCase):
    def test_single_part(self):
        layout = data_layout(stat_json("o", 5000, '"' + "a" * 32 + '"', 1000, "pfx_"))
        self.assertEqual((layout["obj_size"], layout["head_size"], layout["etag"], layout["tail_marker"]),
                         (5000, 1000, "a" * 32, M))
        self.assertTrue(layout["md5_checkable"])
        self.assertFalse(layout["multipart"])

    def test_not_checkable(self):
        cases = {"multipart": stat_json("o", 5000, "a" * 32 + "-2", 0, "p", multipart=True),
                 "compressed": stat_json("o", 5000, "a" * 32, 1000, "p", attrs={"user.rgw.compression": "x"}),
                 "encrypted": stat_json("o", 5000, "a" * 32, 1000, "p", attrs={"user.rgw.crypt.mode": "x"}),
                 "etag": stat_json("o", 5000, "not-an-md5", 1000, "p")}
        for why, stat in cases.items():
            with self.subTest(why=why):
                self.assertFalse(data_layout(stat)["md5_checkable"])

    def test_empty_stat(self):
        layout = data_layout({"size": 3})
        self.assertEqual((layout["obj_size"], layout["rules"], layout["md5_checkable"]), (3, [], False))


class NameAndVersionTest(unittest.TestCase):
    nv = staticmethod(RepeatedDataRepairer.name_and_version)

    def test_plain(self):
        self.assertEqual(self.nv(f"{M}_o", "o", M), ("o", None))

    def test_version(self):
        self.assertEqual(self.nv(f"{M}__:v1_o", "o[v1]", M), ("o", "v1"))

    def test_brackets_in_the_name(self):
        self.assertEqual(self.nv(f"{M}_o[v1]", "o[v1]", M), ("o[v1]", None))

    def test_null_version(self):
        self.assertEqual(self.nv(f"{M}_o", "o[null]", M), ("o", "null"))


class FormatTest(unittest.TestCase):
    def test_confirmed_with_source_and_ready_repair(self):
        rec = {"status": "CONFIRMED", "obj_size": 10, "md5": "m", "etag": "e", "period": P,
               "source": {"status": "INTACT", "objects": [{"object": "s3://b/s", "version": "v1"}],
                          "damaged_copies": [{}], "searched": ["b"]},
               "repair": {"status": "READY", "bytes": 10, "source": "s3://b/s", "source_version": "v1",
                          "dest_head": f"{M}_d"}}
        self.assertEqual(format_repeat_check(rec),
                         f"CONFIRMED 10 bytes, MD5 m, ETag e, repeats every {P} bytes; source: INTACT s3://b/s "
                         f"(version v1) (+1 damaged copy); repair: READY, would write 10 bytes from s3://b/s "
                         f"(version v1) to {M}_d")

    def test_not_confirmed(self):
        rec = {"status": "NOT CONFIRMED", "obj_size": 10, "md5": "e", "etag": "e", "period": P,
               "detail": "its data matches its ETag"}
        self.assertEqual(format_repeat_check(rec), "NOT CONFIRMED 10 bytes, MD5 e, ETag e (its data matches its ETag)")

    def test_no_source(self):
        rec = {"status": "CONFIRMED", "obj_size": 1, "md5": "m", "etag": "e", "period": 1,
               "source": {"status": "NOT FOUND", "searched": ["b", "c"]}}
        self.assertTrue(format_repeat_check(rec).endswith("; source: NOT FOUND (searched b, c)"))

    def test_repaired_and_failed(self):
        rec = {"status": "CONFIRMED", "source": {"status": "INTACT", "objects": [{"object": "s3://b/s"}]},
               "repair": {"status": "REPAIRED", "bytes": 5, "source": "s3://b/s", "md5": "verified"}}
        self.assertIn("repair: REPAIRED, 5 bytes from s3://b/s (MD5 verified)", format_repeat_check(rec))
        rec = {"status": "GONE", "detail": "head object no longer exists"}
        self.assertEqual(format_repeat_check(rec), "GONE (head object no longer exists)")
        rec = {"status": "CONFIRMED", "repair": {"status": "FAILED", "detail": "why"}}
        self.assertEqual(format_repeat_check(rec), "CONFIRMED; repair: FAILED (why)")


class RepairerTestCase(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.index_entries = {}   # bucket -> 'bi list' entries
        self.markers = {"b": M, "src": OTHER}
        for bucket, marker in self.markers.items():
            self.commands.on_json("radosgw-admin", "bucket", "stats", f"--bucket={bucket}",
                                  data=support.bucket_stats(bucket, marker, 1))
            self.commands.on("radosgw-admin", "bi", "list", f"--bucket={bucket}",
                             fn=lambda args, bucket=bucket: json.dumps(self.index_entries.get(bucket, [])))

    def repairer(self, **kw):
        repairer = RepeatedDataRepairer(self.ceph, **kw)
        self.addCleanup(repairer.close)
        return repairer

    def add_object(self, bucket, name, data, etag, head_size=None, instance=None, index=True, **stat):
        """An object of a bucket: its head ( and tails ), 'object stat', and its 'bi list' entry."""
        marker = self.markers[bucket]
        head_size = min(len(data), 3 * P) if head_size is None else head_size
        key = f"{name}[{instance}]" if instance else name
        head = f"{marker}__:{instance}_{name}" if instance else f"{marker}_{'_' + name if name.startswith('_') else name}"
        locator = head_locator(head, key, marker)
        self.data.put(head, data[:head_size], locator=locator, xattrs={"user.rgw.etag": etag.encode() + b"\0"})
        prefix = f".pfx_{name}_"
        offset, n = head_size, 1
        while offset < len(data):
            self.data.put(f"{marker}__shadow_{prefix}{n}", data[offset:offset + S])
            offset, n = offset + S, n + 1
        self.commands.on_json("radosgw-admin", "object", "stat", f"--bucket={bucket}", f"--object={name}",
                              f"--object-version={instance or 'null'}",
                              data=stat_json(name, len(data), etag, head_size, prefix, marker, **stat))
        if index:
            index_name = "_" + name if name.startswith("_") else name
            self.index_entries.setdefault(bucket, []).append(
                {"type": "plain", "idx": index_name, "entry": {"name": index_name, "instance": instance or "",
                                                               "exists": True, "flags": 0,
                                                               "meta": {"category": 1, "size": len(data),
                                                                        "etag": etag}}})
        return head

    def damaged_copy(self, name="d", size=3 * P + 500, bucket="b", **kw):
        """A copy damaged by the bug ( its head repeats ), and the repeated_data entry the scan stored."""
        etag = hashlib.md5(original(size)).hexdigest()
        bad = damaged(min(size, 3 * P)) + original(size)[3 * P:]
        head = self.add_object(bucket, name, bad, etag, **kw)
        return head, {"rados_object": head, "size": min(size, 3 * P), "period": P, "etag": etag,
                      "md5": hashlib.md5(bad).hexdigest()}


class ConfirmTest(RepairerTestCase):
    def test_confirmed(self):
        _, repeated = self.damaged_copy()
        rec = self.repairer().confirm("b", "d", repeated)
        self.assertEqual(rec["status"], "CONFIRMED")
        self.assertEqual((rec["object"], rec["head_size"], rec["obj_size"]), ("d", 3 * P, 3 * P + 500))
        self.assertEqual(rec["head_md5"], hashlib.md5(damaged(3 * P)).hexdigest())

    def test_version(self):
        _, repeated = self.damaged_copy(instance="v1")
        rec = self.repairer().confirm("b", "d[v1]", repeated)
        self.assertEqual((rec["status"], rec["object"], rec["version"]), ("CONFIRMED", "d", "v1"))

    def test_underscore_name(self):
        _, repeated = self.damaged_copy(name="_u")
        rec = self.repairer().confirm("b", "_u", repeated)
        self.assertEqual((rec["status"], rec["head_locator"]), ("CONFIRMED", f"{M}__u"))

    def test_gone(self):
        rec = self.repairer().confirm("b", "x", {"rados_object": f"{M}_x", "period": P})
        self.assertEqual(rec["status"], "GONE")

    def test_object_deleted_leaving_its_head(self):
        _, repeated = self.damaged_copy()
        self.commands.on("radosgw-admin", "object", "stat", "--bucket=b", "--object=d", "--object-version=null", rc=2,
                         err=b"ERROR: failed to stat object, returned error: (2) No such file or directory")
        self.assertEqual(self.repairer().confirm("b", "d", repeated)["status"], "GONE")

    def test_stat_failures(self):
        _, repeated = self.damaged_copy()
        self.data.faults[("stat", repeated["rados_object"])] = rados.Error("EIO")
        with self.assertLogs("rgw-gap-list", "ERROR"):
            rec = self.repairer().confirm("b", "d", repeated)
        self.assertEqual((rec["status"], rec["detail"]), ("ERROR", "unable to stat the head object"))

    def test_object_stat_error(self):
        _, repeated = self.damaged_copy()
        self.commands.on("radosgw-admin", "object", "stat", "--bucket=b", "--object=d", "--object-version=null", rc=13, err=b"EACCES")
        with self.assertLogs("rgw-gap-list", "ERROR"):
            rec = self.repairer().confirm("b", "d", repeated)
        self.assertEqual(rec["status"], "ERROR")
        self.assertIn("exited with code 13: EACCES", rec["detail"])

    def test_no_marker(self):
        _, repeated = self.damaged_copy()
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=b", rc=1)
        with self.assertLogs("rgw-gap-list", "ERROR"):
            rec = self.repairer().confirm("b", "d", repeated)
        self.assertEqual(rec["detail"], "unable to get the bucket marker")

    def test_not_confirmed(self):
        data = b"\0" * (3 * P)
        head = self.add_object("b", "zeros", data, hashlib.md5(data).hexdigest())
        rec = self.repairer().confirm("b", "zeros", {"rados_object": head, "period": P})
        self.assertEqual((rec["status"], rec["detail"]), ("NOT CONFIRMED", "its data matches its ETag"))
        head = self.add_object("b", "other", original(3 * P), "0" * 32)
        rec = self.repairer().confirm("b", "other", {"rados_object": head, "period": P})
        self.assertEqual(rec["status"], "NOT CONFIRMED")
        self.assertIn("other damage", rec["detail"])

    def test_skipped(self):
        head = self.add_object("b", "mp", damaged(3 * P), "0" * 32 + "-2", multipart=True)
        rec = self.repairer().confirm("b", "mp", {"rados_object": head, "period": P})
        self.assertEqual((rec["status"], rec["detail"]), ("SKIPPED", "multipart"))

    def test_tail_missing(self):
        _, repeated = self.damaged_copy()
        self.data.objects.pop(("", "", f"{M}__shadow_.pfx_d_1"))
        rec = self.repairer().confirm("b", "d", repeated)
        self.assertEqual(rec["status"], "ERROR")
        self.assertIn("tail m.1.1__shadow_.pfx_d_1 not found", rec["detail"])


class SourceSearchTest(RepairerTestCase):
    def test_intact_source_in_the_bucket(self):
        _, repeated = self.damaged_copy()
        self.add_object("b", "copy2", damaged(3 * P) + original(3 * P + 500)[3 * P:], repeated["etag"])
        self.add_object("b", "src", original(3 * P + 500), repeated["etag"])
        self.add_object("b", "unrelated", original(100), hashlib.md5(original(100)).hexdigest())
        rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"]["status"], "INTACT")
        self.assertEqual([s["object"] for s in rec["source"]["objects"]], ["s3://b/src"])
        self.assertEqual([s["object"] for s in rec["source"]["damaged_copies"]], ["s3://b/copy2"])
        self.assertEqual(rec["repair"]["status"], "READY")
        self.assertEqual(rec["repair"]["source_head"], f"{M}_src")
        self.assertEqual(self.data.get(repeated["rados_object"]).data, damaged(3 * P))   # Dry run: not written

    def test_source_bucket(self):
        _, repeated = self.damaged_copy()
        self.add_object("src", "orig", original(3 * P + 500), repeated["etag"])
        with self.assertLogs("rgw-gap-list", "WARNING") as logs:
            rec = self.repairer(source_bucket="src").process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"]["objects"][0]["object"], "s3://src/orig")
        self.assertEqual(rec["source"]["searched"], ["b", "src"])
        self.assertTrue(any("No intact source for s3://b/d in its bucket" in line for line in logs.output))

    def test_no_intact_source_anywhere(self):
        _, repeated = self.damaged_copy()
        with self.assertLogs("rgw-gap-list", "WARNING"):
            rec = self.repairer(source_bucket="src", repair=True).process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"], {"status": "NOT FOUND", "searched": ["b", "src"]})
        self.assertNotIn("repair", rec)   # Nothing to repair from

    def test_each_bucket_listed_once(self):
        _, first = self.damaged_copy("d1")
        _, second = self.damaged_copy("d2")
        self.add_object("b", "src", original(3 * P + 500), first["etag"])
        records = self.repairer().process([("b", "d1", first), ("b", "d2", second)])
        self.assertEqual([rec["source"]["status"] for rec in records], ["INTACT", "INTACT"])
        self.assertEqual(len(self.commands.called("radosgw-admin", "bi", "list")), 1)

    def test_candidate_in_a_bucket_without_stats(self):
        _, repeated = self.damaged_copy()
        repairer = self.repairer()
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=b", rc=2)
        self.assertIsNone(repairer.check_source("b", "src", "", {"etag": repeated["etag"]}))

    def test_source_version(self):
        _, repeated = self.damaged_copy()
        self.add_object("b", "s", original(3 * P + 500), repeated["etag"], instance="v9")
        rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertEqual((rec["source"]["objects"][0]["version"], rec["repair"]["source_version"]), ("v9", "v9"))

    def test_not_found_and_damaged(self):
        _, repeated = self.damaged_copy()
        with self.assertLogs("rgw-gap-list", "WARNING"):
            rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"], {"status": "NOT FOUND", "searched": ["b"]})
        self.assertNotIn("repair", rec)
        self.add_object("b", "copy2", damaged(3 * P) + original(3 * P + 500)[3 * P:], repeated["etag"])
        with self.assertLogs("rgw-gap-list", "WARNING"):
            rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"]["status"], "DAMAGED")

    def test_listing_error(self):
        _, repeated = self.damaged_copy()
        self.commands.on("radosgw-admin", "bi", "list", "--bucket=b", rc=1)
        with self.assertLogs("rgw-gap-list", "ERROR"):
            rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"]["status"], "ERROR")
        self.assertIn("'bi list' of b exited with code 1", rec["source"]["detail"])

    def test_index_listed_by_shard(self):
        _, repeated = self.damaged_copy()
        self.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=b", data=support.bucket_stats("b", M, 1, 3))
        entries = self.index_entries.pop("b")
        self.add_object("b", "src", original(3 * P + 500), repeated["etag"], index=False)
        source = {"type": "plain", "entry": {"name": "src", "instance": "", "flags": 0, "exists": True,
                                             "meta": {"category": 1, "size": 3 * P + 500, "etag": repeated["etag"]}}}
        for shard, shard_entries in enumerate((entries, [], [source])):
            self.commands.on_json("radosgw-admin", "bi", "list", "--bucket=b", f"--shard-id={shard}", data=shard_entries)
        rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertEqual(rec["source"]["status"], "INTACT")
        self.assertEqual(len(self.commands.called("radosgw-admin", "bi", "list")), 3)

    def test_listing_at_its_limit(self):
        _, repeated = self.damaged_copy()
        with mock.patch("rgw_gap_list.checks.repeat.repairer.BI_LIST_LIMIT", 1), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            rec = self.repairer().process([("b", "d", repeated)])[0]
        self.assertIn("stopped at its limit of 1 entries", rec["source"]["detail"])

    def test_candidates_filtered(self):
        repairer = self.repairer()
        want = ("e" * 32, 10)
        entries = [
            {"type": "plain", "entry": {"name": "ok", "meta": {"category": 1, "size": 10, "etag": '"' + "e" * 32 + '"'}}},
            {"type": "plain", "entry": {"name": "__u", "meta": {"category": 1, "size": 10, "etag": "e" * 32}}},
            {"type": "plain", "entry": {"name": "dm", "flags": 4, "meta": {"category": 1, "size": 10, "etag": "e" * 32}}},
            {"type": "plain", "entry": {"name": "gone", "exists": False, "meta": {"category": 1, "size": 10,
                                                                                    "etag": "e" * 32}}},
            {"type": "plain", "entry": {"name": "_multipart_x.1", "meta": {"category": 1, "size": 10, "etag": "e" * 32}}},
            {"type": "plain", "entry": {"name": "mp-part", "meta": {"category": 2, "size": 10, "etag": "e" * 32}}},
            {"type": "instance", "entry": {"name": "inst", "meta": {"category": 1, "size": 10, "etag": "e" * 32}}},
            {"type": "plain", "entry": {"name": "big", "meta": {"category": 1, "size": 11, "etag": "e" * 32}}},
        ]
        self.index_entries["b"] = entries
        found, err = repairer.list_candidates("b", {want})
        self.assertEqual((dict(found), err), ({want: [("ok", ""), ("_u", "")]}, ""))

    def test_invalid_listing(self):
        self.commands.on("radosgw-admin", "bi", "list", "--bucket=b", out=b'[{"type": "plain"')
        _, err = self.repairer().list_candidates("b", set())
        self.assertIn("truncated JSON array", err)


class RepairTest(RepairerTestCase):
    def setUp(self):
        super().setUp()
        self.head, self.repeated = self.damaged_copy()
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])

    def test_repaired(self):
        with self.assertLogs("rgw-gap-list", "WARNING") as logs:
            rec = self.repairer(repair=True).process([("b", "d", self.repeated)])[0]
        self.assertEqual(rec["repair"]["status"], "REPAIRED")
        self.assertEqual(rec["repair"]["md5"], "verified")
        self.assertEqual(self.data.get(self.head).data, original(3 * P))
        self.assertTrue(any("Repaired repeated data of s3://b/d" in line for line in logs.output))
        self.assertEqual(self.data.get(self.head).xattrs["user.rgw.etag"], self.repeated["etag"].encode() + b"\0")

    def test_underscore_name_repaired_under_its_locator(self):
        head, repeated = self.damaged_copy(name="_u")
        rec = self.repairer(repair=True).process([("b", "_u", repeated)])[0]
        self.assertEqual(rec["repair"]["status"], "REPAIRED")
        self.assertEqual(self.data.get(head, locator=f"{M}__u").data, original(3 * P))

    def test_head_changed_since_checked(self):
        repairer = self.repairer(repair=True)
        rec = repairer.confirm("b", "d", self.repeated)
        repairer.find_sources([rec])
        repairer.plan_repairs([rec])
        self.data.get(self.head).data = b"rewritten" + damaged(3 * P)[9:]
        repairer.repair(rec)
        self.assertEqual(rec["repair"]["status"], "FAILED")
        self.assertIn("changed since it was checked", rec["repair"]["detail"])

    def test_version_guard(self):
        repairer = self.repairer(repair=True)
        rec = repairer.confirm("b", "d", self.repeated)
        repairer.find_sources([rec])
        repairer.plan_repairs([rec])
        real = rados.Ioctx.get_last_version
        with mock.patch.object(rados.Ioctx, "get_last_version", lambda ioctx: real(ioctx) - 1):
            repairer.repair(rec)
        self.assertEqual(rec["repair"]["status"], "FAILED")
        self.assertIn("object changed since it was checked, not written", rec["repair"]["detail"])
        self.assertEqual(self.data.get(self.head).data, damaged(3 * P))

    def test_source_no_longer_intact(self):
        repairer = self.repairer(repair=True)
        rec = repairer.confirm("b", "d", self.repeated)
        repairer.find_sources([rec])
        repairer.plan_repairs([rec])
        self.data.get(f"{M}_src").data = damaged(3 * P)
        repairer.repair(rec)
        self.assertIn("the source's data no longer matches the ETag", rec["repair"]["detail"])

    def test_not_repairable(self):
        repairer = self.repairer()
        rec = repairer.confirm("b", "d", self.repeated)
        repairer.find_sources([rec])
        repairer.layouts[("b", self.head)]["head_size"] = 1
        repairer.plan_repairs([rec])
        self.assertEqual(rec["repair"]["status"], "NOT REPAIRABLE")

    def test_failed_repair_logged(self):
        with mock.patch.object(RepeatedDataRepairer, "object_stat", side_effect=[
                (stat_json("d", 3 * P + 500, self.repeated["etag"], 3 * P, ".pfx_d_"), ""),
                (stat_json("src", 3 * P + 500, self.repeated["etag"], 3 * P, ".pfx_src_"), ""),
                (None, "gone")]), self.assertLogs("rgw-gap-list", "ERROR") as logs:
            rec = self.repairer(repair=True).process([("b", "d", self.repeated)])[0]
        self.assertEqual((rec["repair"]["status"], rec["repair"]["detail"]), ("FAILED", "source: gone"))
        self.assertIn("Repair of the repeated data of s3://b/d failed", logs.output[-1])

    def test_close(self):
        repairer = RepeatedDataRepairer(self.ceph)
        ioctxs = list(repairer.ioctxs)
        repairer.close()
        self.assertTrue(all(i.closed for i in ioctxs))
        self.assertEqual(repairer.ioctxs, [])


class GuardsTest(RepairerTestCase):
    """What stops a confirmation, a source or a repair: nothing is written unless every check passes."""

    def setUp(self):
        super().setUp()
        self.head, self.repeated = self.damaged_copy()

    def planned(self, repair=True):
        repairer = self.repairer(repair=repair)
        rec = repairer.confirm("b", "d", self.repeated)
        repairer.find_sources([rec])
        repairer.plan_repairs([rec])
        self.assertEqual(rec["repair"]["status"], "READY")
        return repairer, rec

    def test_tail_shorter_than_its_manifest(self):
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])
        self.data.get(f"{M}__shadow_.pfx_d_1").data = b"short"
        rec = self.repairer().confirm("b", "d", self.repeated)
        self.assertIn("holds 5 bytes, 500 expected", rec["detail"])

    def test_head_larger_than_the_object(self):
        layout = data_layout(stat_json("d", 10, self.repeated["etag"], 10, ".pfx_d_"))
        md5, _, why = self.repairer().read_object(self.head, "", layout)
        self.assertIsNone(md5)
        self.assertIn("more than the object's 10", why)

    def test_head_not_where_the_tails_start(self):
        layout = data_layout(stat_json("d", 9 * P, self.repeated["etag"], 2 * P, ".pfx_d_"))
        _, _, why = self.repairer().read_object(self.head, "", layout)
        self.assertIn(f"head holds {3 * P} bytes, its manifest's tails start at {2 * P}", why)

    def test_head_missing(self):
        layout = data_layout(stat_json("x", 1, "e", 1, "p"))
        self.assertEqual(self.repairer().read_object("nope", "", layout), (None, b"", "head object not found"))

    def test_kept_bytes_span_the_tails(self):
        repairer = self.repairer()
        layout = data_layout(stat_json("d", 3 * P + 500, self.repeated["etag"], 3 * P, ".pfx_d_"))
        _, kept, _ = repairer.read_object(self.head, "", layout, keep=3 * P + 100)
        self.assertEqual(kept, damaged(3 * P) + original(3 * P + 500)[3 * P:3 * P + 100])

    def test_unreadable_candidates_skipped(self):
        self.add_object("b", "nostat", original(3 * P + 500), self.repeated["etag"])
        self.commands.on("radosgw-admin", "object", "stat", "--bucket=b", "--object=nostat", "--object-version=null",
                         rc=2)
        self.add_object("b", "mp", original(3 * P + 500), self.repeated["etag"], multipart=True)
        self.add_object("b", "notail", original(3 * P + 500), self.repeated["etag"])
        self.data.objects.pop(("", "", f"{M}__shadow_.pfx_notail_1"))
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            rec = self.repairer().process([("b", "d", self.repeated)])[0]
        self.assertEqual(rec["source"]["status"], "NOT FOUND")
        self.assertTrue(any("Candidate source s3://b/nostat" in line for line in logs.output))
        self.assertTrue(any("Candidate source s3://b/notail: tail" in line for line in logs.output))

    def test_underscore_source(self):
        self.add_object("b", "_src", original(3 * P + 500), self.repeated["etag"])
        repairer, rec = self.planned()
        self.assertEqual(rec["repair"]["source_locator"], f"{M}__src")
        repairer.repair(rec)
        self.assertEqual(rec["repair"]["status"], "REPAIRED")

    def test_failed_repair_not_reported_repaired(self):
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])
        repairer = self.repairer(repair=True)

        def fail(rec):
            rec["repair"].update(status="FAILED", detail="write refused")
        with mock.patch.object(repairer, "repair", side_effect=fail), \
                mock.patch("rgw_gap_list.checks.repeat.repairer.logger") as log:
            rec = repairer.process([("b", "d", self.repeated)])[0]
        self.assertEqual(rec["repair"]["status"], "FAILED")
        self.assertFalse(any("Repaired repeated data" in str(call) for call in log.warning.call_args_list))

    def test_damaged_head_gone(self):
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])
        repairer, rec = self.planned()
        self.data.objects.pop(("", "", self.head))
        repairer.repair(rec)
        self.assertEqual(rec["repair"]["detail"], "damaged head no longer exists")

    def test_source_head_smaller(self):
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])
        repairer, rec = self.planned()
        rec["repair"]["bytes"] = 4 * P
        repairer.repair(rec)
        self.assertIn(f"the source holds {3 * P + 500} bytes, {4 * P} needed", rec["repair"]["detail"])

    def test_read_back_differs(self):
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])
        repairer, rec = self.planned()
        real = rados.Ioctx.operate_write_op

        def write_other(ioctx, op, oid, *args):
            op.ops = [("write_full", b"other")]
            return real(ioctx, op, oid, *args)
        with mock.patch.object(rados.Ioctx, "operate_write_op", write_other):
            repairer.repair(rec)
        self.assertIn("read back 5 bytes that do not match", rec["repair"]["detail"])

    def test_object_still_wrong_after_the_write(self):
        self.add_object("b", "src", original(3 * P + 500), self.repeated["etag"])
        repairer, rec = self.planned()
        real = rados.Ioctx.operate_write_op

        def write_then_break_tail(ioctx, op, oid, *args):
            real(ioctx, op, oid, *args)
            self.data.get(f"{M}__shadow_.pfx_d_1").data = b"x" * 500
        with mock.patch.object(rados.Ioctx, "operate_write_op", write_then_break_tail):
            repairer.repair(rec)
        self.assertIn("written, but the object's data does not match its ETag", rec["repair"]["detail"])

    def test_radosgw_admin_not_json(self):
        self.commands.on("radosgw-admin", "bucket", "stats", "--bucket=b", out=b"{")
        stats, err = RepeatedDataRepairer.radosgw_admin(["bucket", "stats", "--bucket=b"])
        self.assertIsNone(stats)
        self.assertIn("output is not valid JSON", err)

    def test_bad_shard_count(self):
        self.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=b",
                              data=support.bucket_stats("b", M, 1, num_shards="many"))
        _, err = self.repairer().list_candidates("b", set())
        self.assertEqual(err, "")
        self.assertEqual(len(self.commands.called("radosgw-admin", "bi", "list")), 1)   # Listed whole

    def test_close_ignores_errors(self):
        repairer = RepeatedDataRepairer(self.ceph)
        repairer.ioctxs[0].close = mock.Mock(side_effect=rados.Error("x"))
        repairer.close()
        self.assertEqual(repairer.ioctxs, [])

    def test_format_source_detail(self):
        rec = {"status": "CONFIRMED", "source": {"status": "ERROR", "detail": "bi list failed", "searched": ["b"]}}
        self.assertEqual(format_repeat_check(rec), "CONFIRMED; source: ERROR (searched b) (bi list failed)")


if __name__ == "__main__":
    unittest.main()
