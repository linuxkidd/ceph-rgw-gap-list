"""rgw_gap_list.listing.index_shard: an index shard's RADOS objects, from 'bi list' and the manifests."""

import json
import os
import queue
import tempfile
import threading
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
import index_fixtures as fx
from index_fixtures import M
from rgw_gap_list.listing.index_shard import (IndexShardLister, ManifestIter, decode_with_dencoder,
                                              upload_part_manifest)


class ManifestIterTest(unittest.TestCase):
    def test_single_part_with_tails(self):
        m = fx.single_part("o", 10)
        self.assertEqual(ManifestIter.raw_objects(m, M), [f"{M}_o", f"{M}__shadow_.pfx_o_1", f"{M}__shadow_.pfx_o_2"])

    def test_head_only(self):
        self.assertEqual(ManifestIter.raw_objects(fx.single_part("o", 3), M), [f"{M}_o"])
        self.assertEqual(ManifestIter.raw_objects(fx.single_part("o", 4), M), [f"{M}_o"])

    def test_empty_object(self):
        self.assertEqual(ManifestIter.raw_objects(fx.single_part("o", 0), M), [])

    def test_head_location_from_the_manifest(self):
        m = fx.single_part("o", 10, instance="v1")
        self.assertEqual(ManifestIter.raw_objects(m, M)[0], f"{M}__:v1_o")

    def test_multipart(self):
        m = fx.multipart("o.2~abc", 2)
        self.assertEqual(ManifestIter.raw_objects(m, M),
                         [f"{M}__multipart_o.2~abc.1", f"{M}__shadow_o.2~abc.1_1",
                          f"{M}__multipart_o.2~abc.2", f"{M}__shadow_o.2~abc.2_1"])

    def test_multipart_parts_of_one_stripe(self):
        m = fx.multipart("p", 3, part_size=4, stripe=4)
        self.assertEqual(ManifestIter.raw_objects(m, M), [f"{M}__multipart_p.{n}" for n in (1, 2, 3)])

    def test_tails_in_another_bucket(self):
        m = fx.single_part("o", 10, marker="src.9.9")   # A copy whose tails are its source's
        self.assertEqual(ManifestIter.raw_objects(m, M)[1:], ["src.9.9__shadow_.pfx_o_1", "src.9.9__shadow_.pfx_o_2"])
        m["tail_placement"] = {}
        self.assertEqual(ManifestIter.raw_objects(m, M)[1], f"{M}__shadow_.pfx_o_1")

    def test_tail_instance(self):
        m = fx.single_part("o", 10)
        m["tail_instance"] = "ti"
        self.assertEqual(ManifestIter.raw_objects(m, M)[1], f"{M}__shadow:ti_.pfx_o_1")

    def test_override_prefix(self):
        m = fx.multipart("p", 2)
        m["rules"].append({"key": 6, "val": dict(fx.rule(6, 2, 6), override_prefix="q")})
        self.assertEqual(ManifestIter.raw_objects(m, M),
                         [f"{M}__multipart_p.1", f"{M}__shadow_p.1_1", f"{M}__multipart_q.2", f"{M}__shadow_q.2_1"])

    def test_explicit_manifest(self):
        part = lambda name: {"loc": {"bucket": {"marker": M}, "key": {"name": name, "ns": "shadow"}}}  # noqa: E731
        m = {"explicit_objs": True, "objs": [4, part("b"), 0, part("a")]}
        self.assertEqual(ManifestIter.raw_objects(m, M), [f"{M}__shadow_a", f"{M}__shadow_b"])

    def test_zero_stripe_size_raises(self):
        m = fx.single_part("o", 10)
        m["rules"][0]["val"]["stripe_max_size"] = 0   # A corrupt manifest: its stripes never advance the offset
        with self.assertRaisesRegex(ValueError, "manifest rule has stripe_max_size 0 at offset 4"):
            ManifestIter(m, M).locations()

    @staticmethod
    def tails_only(size=10, max_head=0, stripe=4):
        """An object whose data is all in tails ( head_size 0 )."""
        return {"obj_size": size, "head_size": 0, "max_head_size": max_head, "prefix": "p",
                "rules": [{"key": 0, "val": fx.rule(0, stripe=stripe)}], "begin_iter": fx.location(M, "o")}

    def test_data_all_in_tails(self):
        self.assertEqual(ManifestIter.raw_objects(self.tails_only(), M),
                         [f"{M}__shadow_p0", f"{M}__shadow_p1", f"{M}__shadow_p2"])

    def test_head_smaller_than_its_maximum(self):
        # The first stripe, below max_head_size, is the head's, though it holds none of the data
        self.assertEqual(ManifestIter.raw_objects(self.tails_only(max_head=4), M),
                         [f"{M}_o", f"{M}__shadow_p1", f"{M}__shadow_p2"])

    def test_head_in_the_first_part(self):
        m = {"obj_size": 20, "head_size": 4, "max_head_size": 4, "prefix": "p",
             "rules": [{"key": 0, "val": fx.rule(0, 1, 8, 4)}], "begin_iter": fx.location(M, "o")}
        self.assertEqual(ManifestIter.raw_objects(m, M), [f"{M}_o", f"{M}__shadow_p.1_1", f"{M}__multipart_p.2",
                                                          f"{M}__shadow_p.2_1", f"{M}__multipart_p.3"])

    def test_seek_agrees_with_iteration(self):
        override = fx.multipart("p", 2)
        override["rules"].append({"key": 6, "val": dict(fx.rule(6, 2, 6), override_prefix="q")})
        manifests = {"single part": fx.single_part("o", 23, head=8), "multipart": fx.multipart("p", 3),
                     "multipart stripes": fx.multipart("p", 2, part_size=10), "override prefix": override,
                     "tails only": self.tails_only(), "small head": self.tails_only(max_head=4),
                     "head in the first part": {"obj_size": 20, "head_size": 4, "max_head_size": 4, "prefix": "p",
                                                "rules": [{"key": 0, "val": fx.rule(0, 1, 8, 4)}]}}
        for name, m in manifests.items():
            iterator = ManifestIter(m, M)
            while iterator.ofs != iterator.obj_size:
                for ofs in range(iterator.ofs, iterator.ofs + iterator.stripe_size):
                    with self.subTest(manifest=name, ofs=ofs):
                        sought = ManifestIter(m, M)
                        sought.seek(ofs)
                        self.assertEqual(sought.location(), iterator.location())
                iterator.advance()

    def test_seek_before_the_first_rule(self):
        m = self.tails_only()
        m["rules"][0] = {"key": 4, "val": fx.rule(4, stripe=4)}
        iterator = ManifestIter(m, M)
        iterator.seek(2)
        self.assertEqual((iterator.stripe_ofs, iterator.stripe_size), (2, 0))

    def test_without_rules_raises(self):
        # RGW gives every implicit manifest a rule: without one, its tails can't be named
        for head in (4, 0):
            m = {"obj_size": 10, "head_size": head, "max_head_size": head, "prefix": "p", "rules": []}
            with self.subTest(head=head), self.assertRaisesRegex(ValueError, "no progress"):
                ManifestIter(m, M).locations()

    def test_zero_stripe_size_without_a_head_raises(self):
        with self.assertRaisesRegex(ValueError, "stripe_max_size 0 at offset 0"):
            ManifestIter(self.tails_only(stripe=0), M).locations()

    def test_stuck_offset_raises(self):
        m = fx.single_part("o", 10)
        iterator = ManifestIter(m, M)
        with mock.patch.object(ManifestIter, "advance", lambda self: None), \
                self.assertRaisesRegex(ValueError, "no progress at offset 0"):
            iterator.locations()


class UploadPartTest(unittest.TestCase):
    def test_manifest_cut_out(self):
        manifest = fx.multipart("up.2~x", 1)
        num, blob = upload_part_manifest(fx.upload_part(7, manifest))
        self.assertEqual(num, 7)
        self.assertEqual(json.loads(blob[6:]), manifest)

    def test_old_part_without_manifest(self):
        self.assertEqual(upload_part_manifest(fx.upload_part(2, None, version=2)), (2, None))

    def test_manifest_overruns_the_entry(self):
        blob = bytearray(fx.upload_part(1, fx.multipart("p", 1)))
        pos = 6 + 12 + 4 + 32 + 8   # Header, num and size, the ETag's length and ETag, modified
        blob[pos + 2:pos + 6] = (len(blob)).to_bytes(4, "little")   # The manifest's length: past the entry's end
        with self.assertRaisesRegex(ValueError, "manifest overruns it"):
            upload_part_manifest(bytes(blob))

    def test_invalid(self):
        good = fx.upload_part(1, fx.multipart("p", 1))
        for blob in (b"", good[:10], good[:-5]):
            with self.subTest(length=len(blob)), self.assertRaises(ValueError):
                upload_part_manifest(blob)


class DencoderTest(unittest.TestCase):
    def setUp(self):
        self.commands = support.Commands()
        self.commands.dencoder()
        installed = self.commands.installed()
        installed.__enter__()
        self.addCleanup(installed.__exit__, None, None, None)
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(os.rmdir, self.tmp)

    def test_batches(self):
        blobs = [json.dumps({"n": i}).encode() for i in range(7)]
        results, errors = decode_with_dencoder("RGWObjManifest", blobs, self.tmp, batch=3)
        self.assertEqual(results, [{"n": i} for i in range(7)])
        self.assertEqual(errors, {})
        self.assertEqual(len(self.commands.called("ceph-dencoder")), 3)
        self.assertEqual(os.listdir(self.tmp), [])   # Its files removed

    def test_bad_blob_recorded_and_skipped(self):
        blobs = [b'{"n": 0}', b"\x01\x02garbage", b'{"n": 2}']
        results, errors = decode_with_dencoder("RGWObjManifest", blobs, self.tmp)
        self.assertEqual(results, [{"n": 0}, None, {"n": 2}])
        self.assertEqual(errors, {1: "error: buffer::end_of_buffer"})

    def test_trailing_output_ignored(self):
        self.commands.on("ceph-dencoder", fn=lambda args: (b'{"n": 0}\n{"n": 1}\n{not json', 0, b""))
        results, errors = decode_with_dencoder("RGWObjManifest", [b"a", b"b", b"c"], self.tmp)
        self.assertEqual((results, errors), ([{"n": 0}, {"n": 1}, None], {2: "ceph-dencoder exited with code 0"}))

    def test_nothing_to_decode(self):
        self.assertEqual(decode_with_dencoder("RGWObjManifest", [], self.tmp), ([], {}))
        self.assertEqual(self.commands.calls, [])


class FullOnce:
    """A queue that is full the first time something is put on it."""

    def __init__(self):
        self.items, self.full = [], True

    def put(self, item, timeout=None):
        if self.full:
            self.full = False
            raise queue.Full
        self.items.append(item)

    def get_nowait(self):
        raise queue.Empty


class ListerTestCase(fx.IndexMixin, support.ClusterTestCase):
    def lister(self, shard=0, match="", bucket="b"):
        return IndexShardLister(self.ceph, bucket, M, shard, match, threads=4)

    def items(self, lister):
        return list(lister.items())


class IndexKeysTest(ListerTestCase):
    def test_keys(self):
        lister = self.lister()
        batch = [fx.entry("a"), fx.entry("__u"), fx.entry("v", "i1"), fx.entry("v", "i2"),
                 fx.entry("v", "dm", flags=IndexShardLister.FLAG_DELETE_MARKER),
                 fx.entry("w", "", flags=IndexShardLister.FLAG_VER_MARKER), fx.entry("p", exists=False),
                 fx.entry("_multipart_up.2~x.meta"), fx.entry("_multipart_up.2~x.1"),
                 fx.entry("x", kind="instance"), fx.entry("d", "dm2", flags=IndexShardLister.FLAG_DELETE_MARKER)]
        keys, uploads = lister.index_keys(batch)
        self.assertEqual(keys, [("a", "", "", "", "a"), ("_u", "", "", "", "__u"),
                                ("v", "", "", "olh", "v"), ("v", "", "i1", "", "v"), ("v", "", "i2", "", "v"),
                                ("p", "", "", "pending", "p"),
                                ("up.2~x.meta", "multipart", "", "", "_multipart_up.2~x.meta"),
                                ("up.2~x.1", "multipart", "", "", "_multipart_up.2~x.1"),
                                ("d", "", "", "olh", "d")])   # A deleted object's OLH is still listed
        self.assertEqual(uploads, ["up.2~x.meta"])
        self.assertEqual(lister.stats["index entries"], len(batch))

    def test_olh_listed_once_across_batches(self):
        lister = self.lister()
        keys1, _ = lister.index_keys([fx.entry("v", "i1")])
        keys2, _ = lister.index_keys([fx.entry("v", "i2")])
        self.assertEqual([k[3] for k in keys1 + keys2], ["olh", "", ""])

    def test_match(self):
        lister = self.lister(match="keep/")
        keys, _ = lister.index_keys([fx.entry("keep/a"), fx.entry("skip/b"), fx.entry("keep/v", "i1")])
        self.assertEqual([k[4] for k in keys], ["keep/a", "keep/v", "keep/v"])


class ItemsTest(ListerTestCase):
    def test_listing(self):
        a = self.put_object("a", 10)
        u = self.put_object("_u", 3)
        v1 = self.put_object("v", 3, instance="i1")
        self.data.put(f"{M}_v")   # The OLH: no manifest
        mp = fx.multipart("mp.2~y", 2)
        mp_head = self.put_object("mp", 12, manifest=mp)[0]
        self.data.put(f"{M}__multipart_mp.2~y.1")
        self.data.put(f"{M}__multipart_up.2~x.meta", omap={"part.00000001": fx.upload_part(1, fx.multipart("up.2~x", 1))},
                      ns="")
        self.data.put(f"{M}__multipart_up.2~x.1")
        self.shard("b", 0, [fx.entry("a"), fx.entry("__u"), fx.entry("mp"), fx.entry("v", "i1"),
                            fx.entry("gone", exists=False), fx.entry("_multipart_up.2~x.1"),
                            fx.entry("_multipart_up.2~x.meta")])
        lister = self.lister()
        items = self.items(lister)
        self.assertEqual(lister.errors, [])
        by_key = {}
        for oid, key, is_head, locator, counted in items:
            by_key.setdefault(key, []).append((oid, is_head, locator, counted))
        self.assertEqual(sorted(by_key["a"]), sorted([(a[0], True, "", True), (a[1], False, "", True),
                                                      (a[2], False, "", True)]))   # Together, in name order
        self.assertEqual(by_key["_u"], [(u[0], True, f"{M}__u", True)])
        self.assertEqual([o for o, *_ in by_key["v"]], [f"{M}_v"])
        self.assertEqual([o for o, *_ in by_key["v[i1]"]], v1)
        self.assertEqual(sorted(o for o, *_ in by_key["mp"]),
                         sorted([mp_head] + ManifestIter.raw_objects(mp, M)))   # Its head too: it holds no data
        self.assertNotIn("gone", by_key)   # A pending entry whose head doesn't exist
        self.assertEqual(by_key["up.2~x.1"][-1], (f"{M}__shadow_up.2~x.1_1", False, "", False))
        self.assertEqual(lister.stats["incomplete uploads"], 1)
        self.assertEqual(lister.stats["S3 objects"], 7)

    def test_missing_head_listed_as_a_gap(self):
        self.shard("b", 0, [fx.entry("a")])
        self.assertEqual(self.items(self.lister()), [(f"{M}_a", "a", True, "", True)])

    def test_pending_entry_with_a_head_listed(self):
        self.put_object("p", 3)
        self.shard("b", 0, [fx.entry("p", exists=False)])
        self.assertEqual([i[0] for i in self.items(self.lister())], [f"{M}_p"])

    def test_dlo_and_slo_heads_listed_as_is(self):
        for name, attr in (("dlo", IndexShardLister.ATTR_DLO), ("slo", IndexShardLister.ATTR_SLO)):
            self.put_object(name, 10)
            self.data.get(f"{M}_{name}").xattrs[attr] = b"x"
        self.shard("b", 0, [fx.entry("dlo"), fx.entry("slo")])
        self.assertEqual([i[0] for i in self.items(self.lister())], [f"{M}_dlo", f"{M}_slo"])

    def test_empty_object_head_listed(self):
        self.put_object("e", 0)
        self.shard("b", 0, [fx.entry("e")])
        self.assertEqual([i[0] for i in self.items(self.lister())], [f"{M}_e"])

    def test_batches_in_order(self):
        names = [f"o{i:03d}" for i in range(25)]
        for name in names:
            self.put_object(name, 3)
        self.shard("b", 2, [fx.entry(n) for n in names])
        lister = self.lister(shard=2)
        lister.BATCH = 4
        self.assertEqual([i[1] for i in self.items(lister)], names)

    def test_head_read_error(self):
        self.put_object("a", 3)
        self.data.faults[("get_xattrs", f"{M}_a")] = rados.Error("EIO")
        self.shard("b", 0, [fx.entry("a")])
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            items = self.items(lister)
        self.assertEqual([i[0] for i in items], [f"{M}_a"])
        self.assertIn(f"reading the head {M}_a of s3://b/a: EIO", lister.errors[0])

    def test_bad_manifest(self):
        self.put_object("a", 10)
        self.data.get(f"{M}_a").xattrs["user.rgw.manifest"] = b"\x01\x02garbage"
        self.shard("b", 0, [fx.entry("a")])
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual([i[0] for i in self.items(lister)], [f"{M}_a"])
        self.assertIn("decoding the manifest of s3://b/a", lister.errors[0])

    def test_bi_list_fails(self):
        self.shard("b", 0, [], rc=5)
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(self.items(lister), [])
        self.assertEqual(lister.errors, ["'bi list' exited with code 5: ERROR: last line"])

    def test_bi_list_not_json(self):
        self.commands.on("radosgw-admin", "bi", "list", "--bucket=b", "--shard-id=0", out=b'[{"type"')
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.items(lister)
        self.assertIn("'bi list' output is not valid JSON", lister.errors[0])

    def test_bi_list_at_its_limit(self):
        self.shard("b", 0, [fx.entry("a"), fx.entry("b")])
        lister = self.lister()
        with mock.patch("rgw_gap_list.listing.index_shard.BI_LIST_LIMIT", 2), self.assertLogs("rgw-gap-list", "ERROR"):
            self.items(lister)
        self.assertIn("stopped at its limit of 2 entries", lister.errors[0])

    def test_upload_parts_unreadable(self):
        self.data.put(f"{M}__multipart_up.2~x.meta", omap={"part.00000001": b"\x01"})
        self.shard("b", 0, [fx.entry("_multipart_up.2~x.meta")])
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.items(lister)
        self.assertIn("reading part.00000001 of upload", lister.errors[0])

    def test_upload_finished_meanwhile(self):
        self.shard("b", 0, [fx.entry("_multipart_up.2~x.meta")])
        lister = self.lister()
        self.assertEqual(lister.upload_parts("up.2~x.meta", "/tmp"), [])
        self.assertEqual(lister.errors, [])

    def test_upload_part_manifest_errors(self):
        meta = f"{M}__multipart_up.2~x.meta"
        bad_iteration = fx.multipart("up.2~x", 1)
        del bad_iteration["rules"][0]["val"]["part_size"]
        good = fx.multipart("up.2~x", 1)
        payload = json.dumps(good).encode()
        undecodable = fx.upload_part(1, good).replace(payload, b"\x01" * len(payload))
        self.data.put(meta, omap={"part.00000001": undecodable, "part.00000002": fx.upload_part(2, bad_iteration)})
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(lister.upload_parts("up.2~x.meta", self.tmp()), [])
        self.assertIn("decoding the manifest of part.00000001", lister.errors[0])
        self.assertIn("listing the RADOS objects of part.00000002", lister.errors[1])

    def test_parts_without_manifests_skipped(self):
        meta = f"{M}__multipart_up.2~x.meta"
        self.data.put(meta, omap={"part.00000001": fx.upload_part(1, fx.multipart("up.2~x", 1, part_size=8)),
                                  "part.00000002": fx.upload_part(2, None, version=2)})
        lister = self.lister()
        self.assertEqual(lister.upload_parts("up.2~x.meta", self.tmp()),
                         [(f"{M}__shadow_up.2~x.1_1", "up.2~x.1", False, "", False)])
        self.assertEqual(lister.errors, [])

    def test_close_errors_ignored(self):
        lister = self.lister()
        broken = mock.Mock()
        broken.close.side_effect = rados.Error("x")
        lister.opened = [broken, mock.Mock()]
        lister.close()
        self.assertEqual(lister.opened, [])

    def test_put_waits_for_room(self):
        out = FullOnce()
        self.lister().put(out, ["batch"])
        self.assertEqual(out.items, [["batch"]])

    def test_end_of_listing_waits_for_room(self):
        lister = self.lister()
        out = FullOnce()
        with mock.patch.object(lister, "list_entries"):
            lister.produce(out)
        self.assertFalse(lister.abandoned.is_set())
        self.assertEqual(out.items, [None])

    def test_end_of_listing_put_when_the_caller_left(self):
        lister = self.lister()
        out = FullOnce()
        lister.stop.set()
        with mock.patch.object(lister, "list_entries"):
            lister.produce(out)
        self.assertTrue(lister.abandoned.is_set())
        self.assertEqual(out.items, [None])

    def test_upload_parts_read_error(self):
        meta = f"{M}__multipart_up.2~x.meta"
        self.data.put(meta, omap={"part.00000001": b""})
        self.data.faults[("operate_read_op", meta)] = rados.Error("EIO")
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(lister.upload_parts("up.2~x.meta", self.tmp()), [])
        self.assertIn("reading the parts of upload", lister.errors[0])

    def test_read_parts_pages(self):
        meta = f"{M}__multipart_up.2~x.meta"
        self.data.put(meta, omap={f"part.{n:08d}": b"x" for n in range(1, 2502)})
        self.data.get(meta).omap["other"] = b"x"
        state, parts = self.lister().read_parts(meta)
        self.assertEqual((state, len(parts)), ("ok", 2501))

    def test_object_manifest_iteration_error(self):
        manifest = fx.single_part("a", 10)
        del manifest["rules"][0]["val"]["part_size"]
        self.put_object("a", 10, manifest=manifest)
        self.shard("b", 0, [fx.entry("a")])
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(self.items(lister), [])
        self.assertIn("listing the RADOS objects of s3://b/a", lister.errors[0])

    def test_listing_failure_recorded(self):
        self.shard("b", 0, [fx.entry("a")])
        lister = self.lister()
        with mock.patch.object(IndexShardLister, "process", side_effect=KeyError("name")), \
                self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(self.items(lister), [])
        self.assertEqual(lister.errors, ["listing failed: KeyError: 'name'"])

    def tmp(self):
        path = tempfile.mkdtemp()
        self.addCleanup(os.rmdir, path)
        return path

    def test_errors_capped(self):
        lister = self.lister()
        with self.assertLogs("rgw-gap-list", "ERROR"):
            for i in range(30):
                lister.error(f"e{i}")
        self.assertEqual(len(lister.errors), 21)
        self.assertEqual(lister.errors[-1], "( more errors not shown )")

    def test_caller_stops_early(self):
        names = [f"o{i:03d}" for i in range(40)]
        self.shard("b", 0, [fx.entry(n) for n in names])
        lister = self.lister()
        lister.BATCH = 2
        it = lister.items()
        next(it)
        it.close()   # The producer is told to stop, and joined
        self.assertTrue(lister.abandoned.is_set())
        self.assertEqual(lister.opened, [])

    def test_process_stopping(self):
        stop = threading.Event()
        stop.set()
        self.shard("b", 0, [fx.entry("a")])
        lister = IndexShardLister(self.ceph, "b", M, 0, stop=stop)
        self.assertEqual(self.items(lister), [])
        self.assertEqual(lister.errors, [])

    def test_ioctxs_per_thread_closed(self):
        self.put_object("a", 3)
        self.shard("b", 0, [fx.entry("a")])
        lister = self.lister()
        self.items(lister)
        self.assertEqual(lister.opened, [])


if __name__ == "__main__":
    unittest.main()
