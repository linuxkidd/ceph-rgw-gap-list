"""
Property-based tests ( hypothesis ): invariants of the parsers, encoders and names,
checked over generated inputs rather than chosen examples.  Loaded by
test_properties.py, which skips them when hypothesis isn't installed.

Profiles ( HYPOTHESIS_PROFILE ): "default", the same 100 examples a test on every
run, so the suite stays repeatable; "thorough", 2000 random ones a test.
"""

import argparse
import io
import itertools
import json
import os
import re
import struct
import unittest

from hypothesis import HealthCheck, assume, given, settings, strategies as st

import support
import index_fixtures as fx
from rgw_gap_list import util
from rgw_gap_list.ceph import names
from rgw_gap_list.ceph.radosgw_admin import iter_json_array
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.checks.repeat import RepeatCheck
from rgw_gap_list.listing.index_shard import ManifestIter, upload_part_manifest
from rgw_gap_list.listing.radoslist import RADOSLIST_FS, iter_radoslist

settings.register_profile("default", max_examples=100, derandomize=True, deadline=None, database=None,
                          suppress_health_check=[HealthCheck.too_slow])
settings.register_profile("thorough", max_examples=2000, deadline=None, database=None,
                          suppress_health_check=[HealthCheck.too_slow])
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))

M = "m.1.1"
MARKER_AFTER_NEWLINE = re.compile(rb"\n[0-9A-Za-z-]+\.[0-9]+\.[0-9]+_")   # As radoslist.MARKER_RE, after a newline

# S3 object names: any text ( no surrogates: not UTF-8 ), with the pieces that make
# names hard to parse more likely than random text would make them
TRICKY = ["\n", "\r", "_", "__", "[", "]", "[null]", ".", "~", " ", "é", "\t",
          f"\n{M}_", f"\n{M}__shadow_", f"\n{M}__multipart_", "\nother.2.3_", "\n1.2.3_x"]
TEXT = st.text(st.characters(blacklist_categories=("Cs",)), max_size=6)
S3_NAMES = st.lists(st.one_of(st.sampled_from(TRICKY), TEXT), min_size=1, max_size=5).map("".join).filter(bool)
INSTANCES = st.text("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-", min_size=1, max_size=12)


class Chunked(io.BytesIO):
    """A stream that returns at most n bytes ( or characters ) per read: reads end anywhere."""

    def __init__(self, data, n):
        super().__init__(data)
        self.n = n

    def read(self, size=-1):
        return super().read(self.n if size is None or size < 0 else min(size, self.n))


class ChunkedText(io.StringIO):
    def __init__(self, text, n):
        super().__init__(text)
        self.n = n

    def read(self, size=-1):
        return super().read(self.n if size is None or size < 0 else min(size, self.n))


# ---------------------------------------------------------------- 'bucket radoslist'

@st.composite
def radoslist_listing(draw):
    """
    ( records, bare ): what 'bucket radoslist' prints for some S3 objects: each
    object's head and tails, together, the tails sometimes first ( as 20.2 can
    list them ), some objects versions; then the bare RADOS objects of incomplete
    uploads.
    """
    records = []
    for name in draw(st.lists(S3_NAMES, min_size=1, max_size=4, unique=True)):
        instance = draw(st.one_of(st.none(), st.just("null"), INSTANCES))
        key = names.rgw_key_str(name, instance or "")
        head = f"{M}_{names.rgw_oid(name, '', instance or '')}"
        tails = [f"{M}__shadow_{name}.x_{n}" for n in range(1, draw(st.integers(0, 2)) + 1)]
        parts = [f"{M}__multipart_{name}.2~u.{n}" for n in range(1, draw(st.integers(0, 2)) + 1)]
        objects = [head] + tails + parts
        if draw(st.booleans()):
            objects = objects[1:] + objects[:1]   # The head listed last
        records += [(oid, key) for oid in objects]
    bare = [f"{M}__multipart_{name}.2~b.1" for name in draw(st.lists(S3_NAMES, max_size=2))]
    return records, bare


def listing_bytes(records, bare):
    return support.radoslist_output("b", list(records) + list(bare))


def parse(data, chunk=None):
    stream = Chunked(data, chunk) if chunk else io.BytesIO(data)
    return list(iter_radoslist(stream, M))


def unparse(parsed):
    """The output that parsed records came from ( see iter_radoslist )."""
    out = b""
    for kind, a, b in parsed:
        out += a + RADOSLIST_FS + b"b" + RADOSLIST_FS + b + b"\n" if kind == "object" else a + b"\n"
    return out


class RadoslistPropertiesTest(unittest.TestCase):
    @given(radoslist_listing())
    def test_nothing_lost_or_added(self, listing):
        # However the names split, every byte is accounted for, and nothing is malformed
        data = listing_bytes(*listing)
        parsed = parse(data)
        self.assertNotIn("malformed", [kind for kind, _, _ in parsed])
        self.assertEqual(unparse(parsed), data)

    @given(radoslist_listing())
    def test_records_as_listed_when_only_one_split(self, listing):
        # Without a newline followed by a bucket marker in any name, there is one way to read it
        records, bare = listing
        data = listing_bytes(records, bare)
        assume(not MARKER_AFTER_NEWLINE.search(b"\n".join(o.encode() + k.encode() for o, k in records)
                                               + "".join(bare).encode()))
        expected = [("object", o.encode(), k.encode()) for o, k in records] + [("bare", o.encode(), None) for o in bare]
        self.assertEqual(parse(data), expected)

    @given(radoslist_listing(), st.integers(1, 64))
    def test_same_records_however_it_is_read(self, listing, chunk):
        data = listing_bytes(*listing)
        self.assertEqual(parse(data, chunk), parse(data))

    @given(st.binary(max_size=300), st.integers(1, 32))
    def test_any_output_parsed_without_error(self, data, chunk):
        parsed = parse(data, chunk)
        self.assertTrue(all(kind in ("object", "bare", "malformed") for kind, _, _ in parsed))


# ---------------------------------------------------------------- streamed JSON

JSON_VALUES = st.recursive(
    st.none() | st.booleans() | st.integers(-10 ** 12, 10 ** 12) | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(st.characters(blacklist_categories=("Cs",))),
    lambda children: st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=4), children, max_size=3),
    max_leaves=8)


def json_text(values, ensure_ascii, indent):
    return json.dumps(values, ensure_ascii=ensure_ascii, indent=indent)


class JsonArrayPropertiesTest(unittest.TestCase):
    @given(st.lists(JSON_VALUES, max_size=6), st.booleans(), st.sampled_from([None, 0, 2]), st.integers(1, 16))
    def test_same_elements_as_json_loads(self, values, ensure_ascii, indent, chunk):
        text = json_text(values, ensure_ascii, indent)
        self.assertEqual(list(iter_json_array(ChunkedText(text, chunk))), json.loads(text))

    @given(st.lists(JSON_VALUES, min_size=1, max_size=6), st.data())
    def test_truncated_array_raises(self, values, data):
        text = json.dumps(values)
        cut = data.draw(st.integers(1, len(text) - 1))
        with self.assertRaises(ValueError):
            list(iter_json_array(ChunkedText(text[:cut], 7)))


class BucketListPropertiesTest(support.ClusterTestCase):
    """'radosgw-admin bucket list', read a few characters at a time ( scan/scheduler.py )."""

    @given(st.lists(st.text(st.characters(blacklist_categories=("Cs",)), max_size=8), max_size=8),
           st.booleans(), st.integers(1, 24))
    def test_every_name_read(self, bucket_names, ensure_ascii, read_size):
        scan = self.scanner()
        scan.BUCKET_LIST_READ_SIZE = read_size
        self.commands.on("radosgw-admin", "bucket", "list",
                         out=json.dumps(bucket_names, ensure_ascii=ensure_ascii).encode())
        self.assertEqual(list(scan.iter_all_buckets()), [name for name in bucket_names if name])


# ---------------------------------------------------------------- manifests

@st.composite
def single_part_manifests(draw):
    size, head, stripe = draw(st.integers(0, 120)), draw(st.sampled_from([0, 4, 8, 16])), draw(st.integers(1, 16))
    m = fx.single_part("o", size, head=head, stripe=stripe)
    m["head_size"] = min(size, head)
    return m, size, head, stripe


@st.composite
def multipart_manifests(draw):
    parts, part_size, stripe = draw(st.integers(1, 6)), draw(st.integers(1, 20)), draw(st.integers(1, 20))
    last = draw(st.integers(1, part_size))
    m = fx.multipart("p", parts, part_size=part_size, stripe=stripe)
    m["obj_size"] = (parts - 1) * part_size + last
    return m, parts, part_size, stripe, last


def ceil_div(a, b):
    return -(-a // b)


class ManifestPropertiesTest(unittest.TestCase):
    @given(single_part_manifests())
    def test_single_part_locations(self, case):
        # The head's bytes, then a tail per stripe: '<prefix><n>', from 1 after a head, else from 0
        m, size, head, stripe = case
        tails = ceil_div(size - head, stripe) if size > head else 0
        first = 1 if head else 0
        expected = ([ManifestIter.HEAD] if size and head else []) + \
            [f"{M}__shadow_.pfx_o_{n}" for n in range(first, first + tails)]
        self.assertEqual(ManifestIter(m, M).locations(), expected)

    @given(multipart_manifests())
    def test_multipart_locations(self, case):
        # Each part: '<prefix>.<part>' for its first stripe, then '<prefix>.<part>_<n>'
        m, parts, part_size, stripe, last = case
        expected = []
        for part in range(1, parts + 1):
            stripes = ceil_div(last if part == parts else part_size, stripe)
            expected += [f"{M}__multipart_p.{part}"] + [f"{M}__shadow_p.{part}_{n}" for n in range(1, stripes)]
        self.assertEqual(ManifestIter(m, M).locations(), expected)

    @given(st.one_of(single_part_manifests(), multipart_manifests()))
    def test_seek_agrees_with_iteration(self, case):
        m = case[0]
        iterator = ManifestIter(m, M)
        while iterator.ofs != iterator.obj_size:
            for ofs in range(iterator.ofs, iterator.ofs + iterator.stripe_size):
                sought = ManifestIter(m, M)
                sought.seek(ofs)
                self.assertEqual(sought.location(), iterator.location(), f"offset {ofs}")
            iterator.advance()


def encode_upload_part(num, size, etag, version, manifest):
    """An RGWUploadPartInfo encoding ( see index_shard.upload_part_manifest )."""
    body = struct.pack("<IQI", num, size, len(etag)) + etag + b"\0" * 8
    if version >= 3:
        body += struct.pack("<BBI", 10, 6, len(manifest)) + manifest
    return struct.pack("<BBI", version, 2, len(body)) + body


class UploadPartPropertiesTest(unittest.TestCase):
    PARTS = st.tuples(st.integers(0, 2 ** 32 - 1), st.integers(0, 2 ** 64 - 1), st.binary(max_size=40),
                      st.integers(1, 6), st.binary(max_size=80))

    @given(PARTS)
    def test_manifest_cut_out(self, part):
        num, size, etag, version, manifest = part
        blob = encode_upload_part(num, size, etag, version, manifest)
        expected = struct.pack("<BBI", 10, 6, len(manifest)) + manifest if version >= 3 else None
        self.assertEqual(upload_part_manifest(blob), (num, expected))

    @given(PARTS, st.data())
    def test_truncated_entry_raises_value_error(self, part, data):
        blob = encode_upload_part(*part)
        cut = data.draw(st.integers(0, len(blob) - 1))
        with self.assertRaises(ValueError):
            upload_part_manifest(blob[:cut])


# ---------------------------------------------------------------- names, sizes, text

NAMESPACES = st.sampled_from(["", "multipart", "shadow"])


class NamesPropertiesTest(unittest.TestCase):
    @given(S3_NAMES, NAMESPACES)
    def test_index_key_round_trip(self, name, ns):
        # An index key is the name's oid without an instance: parse_index_key reverses rgw_oid
        self.assertEqual(names.parse_index_key(names.rgw_oid(name, ns, "")), (name, ns))

    @given(S3_NAMES, INSTANCES)
    def test_version_key_round_trip(self, name, instance):
        self.assertEqual(names.split_object_key(names.rgw_key_str(name, instance)), (name, instance))

    @given(S3_NAMES, st.one_of(st.just(""), st.just("null"), INSTANCES))
    def test_head_recognised(self, name, instance):
        key = names.rgw_key_str(name, instance)
        assume(names.split_object_key(key) == (name, instance or None))   # 'a[b]' unversioned reads as a version
        head = f"{M}_{names.rgw_oid(name, '', instance)}"
        self.assertTrue(names.is_head_object(head, key, M))
        self.assertFalse(names.is_head_object(f"{M}__shadow_{name}.x_1", key, M))
        self.assertFalse(names.is_head_object(f"{M}__multipart_{name}.2~u.1", key, M))

    @given(S3_NAMES)
    def test_head_locator(self, name):
        # A plain head's locator, given the marker or taken from the head's name
        head = f"{M}_{names.rgw_oid(name, '', '')}"
        expected = names.rgw_locator(M, name, "")
        self.assertEqual(names.head_locator(head, name, M), expected)
        self.assertEqual(names.head_locator(head, name), expected)


class SizePropertiesTest(unittest.TestCase):
    @given(st.integers(1, 2 ** 20), st.sampled_from(["", "K", "M", "G", "k", "m", "g"]),
           st.sampled_from(["", "B", "iB"]), st.sampled_from(["", " "]))
    def test_sizes(self, number, unit, suffix, space):
        shift = {"": 0, "K": 10, "M": 20, "G": 30}[unit.upper()]
        self.assertEqual(util.parse_size(f"{space}{number}{space}{unit}{suffix}{space}"), number << shift)

    @given(st.text(max_size=12))
    def test_anything_else_refused_cleanly(self, text):
        try:
            self.assertGreater(util.parse_size(text), 0)
        except argparse.ArgumentTypeError:
            pass


class TextLinePropertiesTest(unittest.TestCase):
    @given(st.text())
    def test_one_line(self, text):
        line = util.text_line(text)
        self.assertNotIn("\n", line)
        self.assertNotIn("\r", line)

    @given(st.text().filter(lambda t: "\\" not in t))
    def test_reversible_without_backslashes(self, text):
        self.assertEqual(util.text_line(text).replace("\\n", "\n").replace("\\r", "\r"), text)


# ---------------------------------------------------------------- stored results

@st.composite
def split_results(draw):
    """( results of a bucket, the same results split over several results objects, as flushes split them )."""
    results = {}
    for name in draw(st.lists(S3_NAMES, min_size=1, max_size=5, unique=True)):
        entry = {"epoch": 1.0, "missing_rados_objects": [f"{M}_{name}.t{n}" for n in range(draw(st.integers(0, 4)))]}
        if draw(st.booleans()):
            entry["repeated_data"] = {"rados_object": f"{M}_{name}", "size": 8}
        if entry["missing_rados_objects"] or "repeated_data" in entry:
            results[name] = entry
    assume(results)
    count = draw(st.integers(1, 4))
    objects = [{} for _ in range(count)]
    for name, entry in results.items():
        missing = entry["missing_rados_objects"]
        cuts = sorted(draw(st.lists(st.integers(0, len(missing)), min_size=count - 1, max_size=count - 1)))
        pieces = [missing[a:b] for a, b in zip([0] + cuts, cuts + [len(missing)])]
        holder = draw(st.integers(0, count - 1))   # The results object that holds the repeated data
        for n, piece in enumerate(pieces):
            if piece or n == holder:
                part = {"epoch": 1.0, "missing_rados_objects": piece}
                if n == holder and "repeated_data" in entry:
                    part["repeated_data"] = entry["repeated_data"]
                objects[n][name] = part
    return results, objects


class StoredResultsPropertiesTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner(checks=[GapCheck(), RepeatCheck()])
        self.scan.populate_sync_objects(1, 1)
        self.buckets = (f"b{n}" for n in itertools.count())

    @given(split_results())
    def test_split_results_merged(self, case):
        # However a scan's flushes split an entry over results objects, it reads back whole
        results, objects = case
        bucket = next(self.buckets)
        for n, part in enumerate(objects, 1):
            self.ceph.write_syncpool_object_data(f"results.{bucket}.{n}", json.dumps(part))
        self.scan.record_results_count(bucket, {"results_obj_count": len(objects)})
        self.assertEqual(self.scan.read_gap_results(bucket), results)
