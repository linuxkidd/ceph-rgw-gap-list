"""rgw_gap_list.listing.radoslist: parsing 'bucket radoslist --rgw-obj-fs=\\xff' output."""

import io
import unittest

import support
from rgw_gap_list.listing import radoslist

M = "abc.123.4"
B = "bkt"


class Chunked(io.BytesIO):
    """A binary stream returning at most n bytes per read."""
    def __init__(self, data: bytes, n: int) -> None:
        super().__init__(data)
        self.n = n

    def read(self, size=-1):
        return super().read(self.n)


def parse(data: bytes, marker: str = M, chunk: int = 0):
    stream = Chunked(data, chunk) if chunk else io.BytesIO(data)
    return [(kind, a.decode("utf-8", "surrogateescape"), None if b is None else b.decode("utf-8", "surrogateescape"))
            for kind, a, b in radoslist.iter_radoslist(stream, marker)]


def objects(*pairs):
    return [("object", oid, key) for oid, key in pairs]


class RadoslistTest(unittest.TestCase):
    def test_separator_is_a_byte_utf8_never_uses(self):
        self.assertEqual(radoslist.RADOSLIST_FS, b"\xff")
        with self.assertRaises(UnicodeDecodeError):
            radoslist.RADOSLIST_FS.decode("utf-8")

    def test_marker_pattern(self):
        self.assertTrue(radoslist.MARKER_RE.match(b"abc-def.123.45_obj"))
        self.assertFalse(radoslist.MARKER_RE.match(b"obj"))

    def test_empty_output(self):
        self.assertEqual(parse(b""), [])

    def test_ordinary_records(self):
        pairs = [(f"{M}_a", "a"), (f"{M}__shadow_a.2~x_1", "a"), (f"{M}_b/c.txt", "b/c.txt")]
        self.assertEqual(parse(support.radoslist_output(B, pairs)), objects(*pairs))

    def test_chunked_reads_give_the_same_records(self):
        pairs = [(f"{M}_obj-{i}", f"obj-{i}") for i in range(40)]
        data = support.radoslist_output(B, pairs)
        for n in (1, 3, 17, 100):
            with self.subTest(chunk=n):
                self.assertEqual(parse(data, chunk=n), objects(*pairs))

    def test_bare_objects_after_the_bucket_objects(self):
        records = [(f"{M}_a", "a"), f"{M}__multipart_up.2~x.1", f"{M}__shadow_up.2~x.1_1"]
        self.assertEqual(parse(support.radoslist_output(B, records)),
                         objects((f"{M}_a", "a")) + [("bare", f"{M}__multipart_up.2~x.1", None),
                                                     ("bare", f"{M}__shadow_up.2~x.1_1", None)])

    def test_only_bare_objects(self):
        records = [f"{M}__multipart_up.2~x.1", f"{M}__multipart_up.2~x.2"]
        self.assertEqual(parse(support.radoslist_output(B, records)),
                         [("bare", f"{M}__multipart_up.2~x.1", None), ("bare", f"{M}__multipart_up.2~x.2", None)])

    def test_names_with_newlines(self):
        # Both names hold a newline: the record is still split right
        pairs = [(f"{M}_line1\nline2", "line1\nline2"), (f"{M}_next", "next")]
        self.assertEqual(parse(support.radoslist_output(B, pairs)), objects(*pairs))

    def test_name_holding_a_marker_after_a_newline(self):
        # The S3 name holds '\n<marker>_...', as if a new record began there
        name = f"x\n{M}_y"
        pairs = [(f"{M}_{name}", name), (f"{M}_z", "z")]
        self.assertEqual(parse(support.radoslist_output(B, pairs)), objects(*pairs))

    def test_tails_before_the_head(self):
        name = f"t\n{M}_u"
        pairs = [(f"{M}__shadow_{name}.2~x_1", name), (f"{M}_{name}", name), (f"{M}_v", "v")]
        self.assertEqual(parse(support.radoslist_output(B, pairs)), objects(*pairs))

    def test_names_with_carriage_return_and_thorn(self):
        pairs = [(f"{M}_a\rb", "a\rb"), (f"{M}_þþ", "þþ")]
        self.assertEqual(parse(support.radoslist_output(B, pairs)), objects(*pairs))

    def test_version_heads(self):
        pairs = [(f"{M}_obj", "obj"), (f"{M}__:v1_obj", "obj[v1]"), (f"{M}__:v2_obj", "obj[v2]")]
        self.assertEqual(parse(support.radoslist_output(B, pairs)), objects(*pairs))

    def test_record_without_its_name_is_malformed(self):
        data = support.radoslist_output(B, [(f"{M}_a", "a")]) + f"{M}_b".encode() + b"\xff" + B.encode()
        out = parse(data)
        self.assertEqual(out[0], ("object", f"{M}_a", "a"))
        self.assertEqual(out[-1][0], "malformed")

    def test_last_record_without_newline_is_malformed(self):
        data = support.radoslist_output(B, [(f"{M}_a", "a")])[:-1]
        self.assertEqual(parse(data)[-1][0], "malformed")

    def test_marker_taken_from_the_names_without_one_given(self):
        pairs = [(f"{M}_a\nb", "a\nb"), (f"{M}_c", "c")]
        self.assertEqual(parse(support.radoslist_output(B, pairs), marker=""), objects(*pairs))

    def test_many_records_with_newlines(self):
        pairs = []
        for i in range(30):
            name = f"n{i}\n{M}_n{i}" if i % 3 == 0 else f"n{i}"
            pairs += [(f"{M}_{name}", name), (f"{M}__shadow_{name}.2~x_1", name)]
        self.assertEqual(parse(support.radoslist_output(B, pairs), chunk=50), objects(*pairs))


class RadoslistEdgeTest(unittest.TestCase):
    def test_bare_object_between_records_read_as_a_name(self):
        # Bare RADOS objects come after the bucket's objects: one between two records
        # that could be part of the S3 name is taken as part of it
        data = support.radoslist_output(B, [(f"{M}_a", "a"), f"{M}__multipart_up.2~x.1", (f"{M}_b", "b")])
        self.assertEqual(parse(data), [("object", f"{M}_a", f"a\n{M}__multipart_up.2~x.1"), ("object", f"{M}_b", "b")])

    def test_bare_object_with_a_newline(self):
        data = support.radoslist_output(B, [(f"{M}_a", "a"), f"{M}__multipart_u\np.2~x.1"])
        self.assertEqual(parse(data)[1:], [("bare", f"{M}__multipart_u\np.2~x.1", None)])

    def test_malformed_record_in_the_middle(self):
        data = (support.radoslist_output(B, [(f"{M}_a", "a")]) + b"junk\xffjunk\xff\xff" +
                support.radoslist_output(B, [(f"{M}_b", "b")]))
        kinds = [k for k, _, _ in parse(data)]
        self.assertIn("malformed", kinds)
        self.assertEqual(kinds[0], "object")

    def test_bare_objects_after_names_with_newlines(self):
        data = support.radoslist_output(B, [(f"{M}_a\nb", "a\nb"), f"{M}__multipart_up.1", f"{M}__multipart_up.2"])
        self.assertEqual(parse(data), [("object", f"{M}_a\nb", "a\nb"), ("bare", f"{M}__multipart_up.1", None),
                                       ("bare", f"{M}__multipart_up.2", None)])


class FirstNameWithoutAMarkerTest(unittest.TestCase):
    def test_split_still_chosen(self):
        # The first RADOS object fits no name ( it has no bucket marker ): the next decides the split
        data = (b"junk" + radoslist.RADOSLIST_FS + B.encode() + radoslist.RADOSLIST_FS + f"a\n{M}_x\n{M}_y".encode()
                + radoslist.RADOSLIST_FS + B.encode() + radoslist.RADOSLIST_FS + b"y\n")
        self.assertEqual(parse(data), [("object", "junk", f"a\n{M}_x"), ("object", f"{M}_y", "y")])


if __name__ == "__main__":
    unittest.main()
