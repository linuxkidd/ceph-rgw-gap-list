"""rgw_gap_list.ceph.names: RGW's naming of buckets, RADOS objects, locators and index keys."""

import unittest

import support  # noqa: F401  ( module path )  # pylint: disable=unused-import
from rgw_gap_list.ceph import names

M = "abc.123.4"   # A bucket marker


class BucketNameTest(unittest.TestCase):
    def test_valid(self):
        for name in ("bucket", "my.bucket-1", "Legacy_Bucket", "tenant1/mybucket", "a", "x" * 255, "0bucket"):
            with self.subTest(name=name):
                self.assertTrue(names.BUCKET_NAME_RE.match(name))

    def test_invalid(self):
        for name in ("", "a b", "bucket/", "/bucket", "t/b/c", "x" * 256, "bücket", "a:b", "-tenant/b"):
            with self.subTest(name=name):
                self.assertFalse(names.BUCKET_NAME_RE.match(name))


class IndexKeyTest(unittest.TestCase):
    def test_plain_name(self):
        self.assertEqual(names.parse_index_key("photo.jpg"), ("photo.jpg", ""))

    def test_escaped_underscore_name(self):
        # A name starting with '_' is stored as '__name'
        self.assertEqual(names.parse_index_key("__name"), ("_name", ""))

    def test_namespaced(self):
        self.assertEqual(names.parse_index_key("_multipart_obj.2~abc.meta"), ("obj.2~abc.meta", "multipart"))

    def test_underscore_without_namespace_end(self):
        self.assertEqual(names.parse_index_key("_noend"), ("_noend", ""))


class OidTest(unittest.TestCase):
    def test_plain(self):
        self.assertEqual(names.rgw_oid("obj", "", ""), "obj")

    def test_underscore_name_gets_another(self):
        self.assertEqual(names.rgw_oid("_obj", "", ""), "__obj")

    def test_null_instance_is_plain(self):
        self.assertEqual(names.rgw_oid("obj", "", "null"), "obj")

    def test_instance(self):
        self.assertEqual(names.rgw_oid("obj", "", "v1"), "_:v1_obj")

    def test_namespace(self):
        self.assertEqual(names.rgw_oid("pfx.1", "shadow", ""), "_shadow_pfx.1")

    def test_namespace_and_instance(self):
        self.assertEqual(names.rgw_oid("pfx.1", "shadow", "v1"), "_shadow:v1_pfx.1")

    def test_raw_oid(self):
        obj = {"bucket": {"marker": M}, "key": {"name": "pfx_1", "ns": "shadow", "instance": ""}}
        self.assertEqual(names.raw_oid(obj), f"{M}__shadow_pfx_1")
        self.assertEqual(names.raw_oid({"bucket": {"marker": M}, "key": {"name": "o"}}), f"{M}_o")


class LocatorTest(unittest.TestCase):
    def test_underscore_head_has_locator(self):
        self.assertEqual(names.rgw_locator(M, "_obj", ""), f"{M}__obj")

    def test_others_have_none(self):
        self.assertEqual(names.rgw_locator(M, "obj", ""), "")
        self.assertEqual(names.rgw_locator(M, "_obj", "multipart"), "")

    def test_key_str(self):
        self.assertEqual(names.rgw_key_str("obj", ""), "obj")
        self.assertEqual(names.rgw_key_str("obj", "v1"), "obj[v1]")


class SplitObjectKeyTest(unittest.TestCase):
    def test_unversioned(self):
        self.assertEqual(names.split_object_key("obj"), ("obj", None))

    def test_version(self):
        self.assertEqual(names.split_object_key("obj[v1]"), ("obj", "v1"))

    def test_brackets_in_name(self):
        self.assertEqual(names.split_object_key("a[b]c[v1]"), ("a[b]c", "v1"))

    def test_empty_instance_is_not_a_version(self):
        self.assertEqual(names.split_object_key("obj[]"), ("obj[]", None))

    def test_unclosed(self):
        self.assertEqual(names.split_object_key("obj[v1"), ("obj[v1", None))


class HeadObjectTest(unittest.TestCase):
    def test_plain_head(self):
        self.assertTrue(names.is_head_object(f"{M}_obj", "obj", M))

    def test_underscore_head(self):
        self.assertTrue(names.is_head_object(f"{M}___obj", "_obj", M))
        self.assertFalse(names.is_head_object(f"{M}__obj", "_obj", M))

    def test_version_head(self):
        self.assertTrue(names.is_head_object(f"{M}__:v1_obj", "obj[v1]", M))

    def test_null_version_head(self):
        self.assertTrue(names.is_head_object(f"{M}_obj", "obj[null]", M))

    def test_tails(self):
        for oid in (f"{M}__shadow_obj.2~x_1", f"{M}__multipart_obj.2~x.1", f"other.1.1_obj"):
            with self.subTest(oid=oid):
                self.assertFalse(names.is_head_object(oid, "obj", M))

    def test_name_with_brackets_listed_plain(self):
        # 'a[b]' unversioned: its head is the plain name, brackets and all
        self.assertTrue(names.is_head_object(f"{M}_a[b]", "a[b]", M))

    def test_version_of_other_name(self):
        self.assertFalse(names.is_head_object(f"{M}__:v2_obj", "obj[v1]", M))


class HeadLocatorTest(unittest.TestCase):
    def test_plain_name_has_none(self):
        self.assertEqual(names.head_locator(f"{M}_obj", "obj", M), "")

    def test_underscore_name(self):
        self.assertEqual(names.head_locator(f"{M}___obj", "_obj", M), f"{M}__obj")

    def test_marker_from_head(self):
        self.assertEqual(names.head_locator(f"{M}___obj", "_obj"), f"{M}__obj")

    def test_wrong_marker(self):
        self.assertEqual(names.head_locator(f"{M}___obj", "_obj", "other.1.1"), "")

    def test_underscore_version(self):
        self.assertEqual(names.head_locator(f"{M}__:v1__obj", "_obj[v1]", M), f"{M}__obj")

    def test_underscore_null_version(self):
        self.assertEqual(names.head_locator(f"{M}___obj", "_obj[null]", M), f"{M}__obj")

    def test_tail_has_none(self):
        self.assertEqual(names.head_locator(f"{M}__shadow__obj.x_1", "_obj", M), "")


if __name__ == "__main__":
    unittest.main()
