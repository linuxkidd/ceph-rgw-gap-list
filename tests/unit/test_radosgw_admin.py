"""rgw_gap_list.ceph.radosgw_admin: 'bi list' limits and streamed JSON arrays."""

import io
import json
import unittest

import support  # noqa: F401  ( module path )  # pylint: disable=unused-import
from rgw_gap_list.ceph import radosgw_admin


class SmallReads(io.StringIO):
    """A text stream that returns at most n characters per read, to split elements across reads."""
    def __init__(self, text: str, n: int) -> None:
        super().__init__(text)
        self.n = n

    def read(self, size=-1):
        return super().read(self.n if size is None or size < 0 else min(size, self.n))


class BiListTest(unittest.TestCase):
    def test_max_entries_is_the_limit(self):
        self.assertEqual(radosgw_admin.bi_list_max_entries(), f"--max-entries={radosgw_admin.BI_LIST_LIMIT}")
        self.assertEqual(radosgw_admin.BI_LIST_LIMIT, 2 ** 31 - 1)


class IterJsonArrayTest(unittest.TestCase):
    def items(self, text, n=None):
        return list(radosgw_admin.iter_json_array(SmallReads(text, n) if n else io.StringIO(text)))

    def test_elements(self):
        data = [{"a": 1}, "two", 3, [4], None, {"nested": {"x": [1, 2]}}]
        self.assertEqual(self.items(json.dumps(data)), data)

    def test_empty_array(self):
        self.assertEqual(self.items("[]"), [])
        self.assertEqual(self.items("  [ \n ] \n"), [])

    def test_whitespace_and_newlines(self):
        self.assertEqual(self.items('\n[\n  {"a": 1},\n  {"b": 2}\n]\n'), [{"a": 1}, {"b": 2}])

    def test_elements_split_across_reads(self):
        data = [{"name": "obj-%d" % i, "s": "þ€" * 3} for i in range(50)]
        text = json.dumps(data)
        for n in (1, 2, 7, 64):
            with self.subTest(read=n):
                self.assertEqual(self.items(text, n), data)

    def test_numbers_split_across_reads(self):
        # A number that ends a read may go on in the next: '1' of '10', '1.' of '1.5e3'
        # ( found by the property-based tests )
        text = "[10, 1.5e3, -2, 300, true, null]"
        for n in range(1, len(text) + 1):
            with self.subTest(read=n):
                self.assertEqual(self.items(text, n), [10, 1500.0, -2, 300, True, None])

    def test_empty_input_yields_nothing(self):
        self.assertEqual(self.items(""), [])

    def test_not_an_array(self):
        with self.assertRaisesRegex(ValueError, "not a JSON array"):
            self.items('{"a": 1}')

    def test_truncated(self):
        with self.assertRaisesRegex(ValueError, "truncated"):
            self.items('[{"a": 1}, {"b"')
        with self.assertRaisesRegex(ValueError, "truncated"):
            self.items('[{"a": 1}')

    def test_streams_before_the_end(self):
        stream = io.StringIO('[1, 2, ')
        it = radosgw_admin.iter_json_array(stream)
        self.assertEqual(next(it), 1)
        self.assertEqual(next(it), 2)
        with self.assertRaises(ValueError):
            next(it)

    def test_bucket_list_error_is_an_exception(self):
        self.assertTrue(issubclass(radosgw_admin.BucketListError, Exception))


if __name__ == "__main__":
    unittest.main()
