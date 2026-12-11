"""rgw_gap_list.checks: finding, validating and registering checks; and the Check / BucketCheck defaults."""

import os
import shutil
import sys
import tempfile
import textwrap
import unittest
from unittest import mock

import support
from rgw_gap_list import checks
from rgw_gap_list.checks import BucketCheck, Check, CheckError
from rgw_gap_list.checks.gaps import GapCheck
from rgw_gap_list.checks.repeat import RepeatCheck


def make_check(name="extra", **attrs):
    """A valid check named name ( attrs override its class attributes; bucket_attrs its BucketCheck's )."""
    bucket_attrs = attrs.pop("bucket_attrs", {})
    bcc = type(f"{name.title()}BucketCheck", (BucketCheck,), dict({
        "COUNTS": (f"{name}_count", f"{name}_checked"),
        "CARRY": {f"{name}_count": f"{name}_count"},
        "RESULT_COUNTS": (f"{name}_count",)}, **bucket_attrs))
    return type(f"{name.title()}Check", (Check,), dict({
        "name": name, "title": f"{name} title", "order": 50, "result_key": f"{name}_result",
        "state_prefix": f"{name}_", "completed_field": f"{name}_scan_time", "match_field": f"{name}_match",
        "stored_prefixes": (f"{name}-checks.",), "bucket_check_class": bcc, "__module__": "test_checks_registry"},
        **attrs))


class DiscoveryTest(unittest.TestCase):
    def test_builtin_checks_in_order(self):
        self.assertEqual(checks.check_classes()[:2], [GapCheck, RepeatCheck])

    def test_get_check_class(self):
        self.assertIs(checks.get_check_class("gaps"), GapCheck)
        self.assertIs(checks.get_check_class("repeat"), RepeatCheck)
        self.assertIsNone(checks.get_check_class("nope"))

    def test_new_checks_are_fresh_instances(self):
        a, b = checks.new_checks(), checks.new_checks()
        self.assertEqual([type(c) for c in a], checks.check_classes())
        self.assertTrue(all(x is not y for x, y in zip(a, b)))
        self.assertTrue(all(c.scanner is None for c in a))

    def test_order_then_name(self):
        with support.saved_registry():
            late, early, also_early = make_check("zz", order=5), make_check("bb", order=30), make_check("aa", order=30)
            for cls in (late, early, also_early):
                checks.register(cls)
            names = [cls.name for cls in checks.check_classes()]
            self.assertEqual(names[:4], ["zz", "gaps", "repeat", "aa"])
            self.assertEqual(names[4], "bb")

    def test_module_checks_ignores_imported_checks(self):
        module = type(sys)("rgw_gap_list.checks.fake")
        module.GapCheck = GapCheck   # Imported, not its own
        own = make_check("own", __module__="rgw_gap_list.checks.fake")
        module.OwnCheck = own
        module.Check = Check
        self.assertEqual(checks._module_checks(module), [own])  # pylint: disable=protected-access


class DiscoveryFailureTest(unittest.TestCase):
    """Modules found in the package directory: one that fails or defines no check stops the run."""

    def discover_with(self, source: str, module: str = "zz_unit_check"):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        with open(os.path.join(tmp, f"{module}.py"), "w", encoding="utf-8") as f:
            f.write(textwrap.dedent(source))
        self.addCleanup(sys.modules.pop, f"rgw_gap_list.checks.{module}", None)
        with support.saved_registry(), mock.patch.object(checks, "__path__", list(checks.__path__) + [tmp]):
            checks._registry.clear()  # pylint: disable=protected-access
            checks._discovered = False  # pylint: disable=protected-access
            return [cls.name for cls in checks.check_classes()]

    def test_extra_module_found(self):
        names = self.discover_with("""
            from rgw_gap_list.checks.base import BucketCheck, Check
            class UnitBucketCheck(BucketCheck):
                COUNTS = ("unit_count",)
            class UnitCheck(Check):
                name = "unit"
                title = "unit"
                result_key = "unit_result"
                state_prefix = "unit_"
                completed_field = "unit_scan_time"
                match_field = "unit_match"
                bucket_check_class = UnitBucketCheck
        """)
        self.assertEqual(names, ["gaps", "repeat", "unit"])

    def test_check_under_two_names_registered_once(self):
        names = self.discover_with("""
            from rgw_gap_list.checks.base import Check
            class UnitCheck(Check):
                name = "unit"
                title = "unit"
                result_key = "unit_result"
                state_prefix = "unit_"
                completed_field = "unit_scan_time"
                match_field = "unit_match"
            OtherName = UnitCheck
        """)
        self.assertEqual(names, ["gaps", "repeat", "unit"])

    def test_module_that_fails_to_import(self):
        with self.assertRaisesRegex(CheckError, r"zz_unit_check can't be imported: ZeroDivisionError"):
            self.discover_with("1 / 0\n")

    def test_module_without_a_check(self):
        with self.assertRaisesRegex(CheckError, "defines no check"):
            self.discover_with("X = 1\n")

    def test_private_modules_skipped(self):
        self.assertEqual(self.discover_with("1 / 0\n", module="_private"), ["gaps", "repeat"])

    def test_invalid_check_in_module(self):
        with self.assertRaisesRegex(CheckError, "name 'Bad' must be lower case"):
            self.discover_with("""
                from rgw_gap_list.checks.base import Check
                class BadCheck(Check):
                    name = "Bad"
            """)


class RegisterTest(unittest.TestCase):
    def test_register_and_find(self):
        with support.saved_registry():
            cls = make_check()
            self.assertIs(checks.register(cls), cls)   # Usable as a decorator
            self.assertIs(checks.get_check_class("extra"), cls)
            checks.register(cls)   # Again: the same class is fine
        self.assertIsNone(checks.get_check_class("extra"))

    def test_registry_restored(self):
        with support.saved_registry():
            checks.register(make_check())
        self.assertEqual([c.name for c in checks.check_classes()], ["gaps", "repeat"])


class ValidateTest(unittest.TestCase):
    """Each rule of base.py, broken one at a time."""

    def assert_invalid(self, pattern, cls=None, **attrs):
        cls = cls or make_check(**attrs)
        with support.saved_registry(), self.assertRaisesRegex(CheckError, pattern):
            checks.register(cls)

    def test_valid(self):
        with support.saved_registry():
            checks.register(make_check())

    def test_name(self):
        for name in ("", "Upper", "1st", "with-dash", "sp ace"):
            with self.subTest(name=name):
                cls = make_check("x")
                cls.name = name
                self.assert_invalid("must be lower case", cls=cls)

    def test_required_attributes(self):
        for attr in ("title", "result_key", "completed_field", "match_field"):
            with self.subTest(attr=attr):
                self.assert_invalid(f"{attr} is not set", **{attr: ""})

    def test_bucket_check_class(self):
        self.assert_invalid("not a BucketCheck subclass", bucket_check_class=object)
        self.assert_invalid("not a BucketCheck subclass", bucket_check_class=BucketCheck(None, None, False))

    def test_fields_start_with_state_prefix(self):
        self.assert_invalid("completed_field 'other_time' doesn't start", completed_field="other_time")
        self.assert_invalid("match_field 'match' doesn't start", match_field="match")

    def test_counts_start_with_state_prefix(self):
        self.assert_invalid("count 'gap_count' must start", bucket_attrs={"COUNTS": ("gap_count",), "CARRY": {},
                                                                         "RESULT_COUNTS": ()})

    def test_reserved_counts(self):
        for count in ("rados_obj_count", "bucket_objects_processed", "results_obj_count"):
            with self.subTest(count=count):
                cls = make_check(name="x", state_prefix="", completed_field="x_t", match_field="x_m",
                                 bucket_attrs={"COUNTS": (count,), "CARRY": {}, "RESULT_COUNTS": ()})
                with support.saved_registry(), self.assertRaisesRegex(CheckError, "must start with state_prefix|share"):
                    checks._validate(cls, [])  # pylint: disable=protected-access

    def test_result_counts_in_carry_in_counts(self):
        self.assert_invalid("RESULT_COUNTS must be in CARRY", bucket_attrs={"RESULT_COUNTS": ("extra_checked",)})
        self.assert_invalid("RESULT_COUNTS must be in CARRY", bucket_attrs={"CARRY": {"extra_other": "x"},
                                                                          "RESULT_COUNTS": ()})

    def test_reserved_carry_name(self):
        self.assert_invalid("CARRY can't use", bucket_attrs={"CARRY": {"extra_count": "obj_count"}})

    def test_stored_prefixes(self):
        for prefix in ("", "results.extra.", "sync-extra.", "shard-state.x", "lock.extra", "res"):
            with self.subTest(prefix=prefix):
                self.assert_invalid("overlaps the scanner's own objects", stored_prefixes=(prefix,))


class ClashTest(unittest.TestCase):
    """A check must not share names or fields with one already registered."""

    def assert_clash(self, pattern, **attrs):
        with support.saved_registry():
            checks.register(make_check("first"))
            with self.assertRaisesRegex(CheckError, f"share {pattern}"):
                checks.register(make_check("second", **attrs))

    def test_same_name(self):
        with support.saved_registry(), self.assertRaisesRegex(CheckError, "share name 'gaps'"):
            checks.register(make_check("gaps", state_prefix="gaps_", completed_field="gaps_t", match_field="gaps_m",
                                       bucket_attrs={"COUNTS": (), "CARRY": {}, "RESULT_COUNTS": ()}))

    def test_same_result_key(self):
        self.assert_clash("result_key 'first_result'", result_key="first_result")

    def test_two_empty_state_prefixes(self):
        with support.saved_registry(), self.assertRaisesRegex(CheckError, "share an empty state_prefix"):
            checks.register(make_check("x", state_prefix="", completed_field="x_time", match_field="x_match",
                                       bucket_attrs={"COUNTS": (), "CARRY": {}, "RESULT_COUNTS": ()}))

    def test_overlapping_state_prefixes(self):
        self.assert_clash("state_prefix 'first_more_'", state_prefix="first_more_", completed_field="first_more_t",
                          match_field="first_more_m", bucket_attrs={"COUNTS": (), "CARRY": {}, "RESULT_COUNTS": ()})

    def test_shared_count(self):
        # Only a check with an empty state_prefix ( the gap check's ) can name another's count
        other = make_check("second")
        owner = make_check("x", state_prefix="", completed_field="x_t", match_field="x_m",
                           bucket_attrs={"COUNTS": ("second_count",), "CARRY": {}, "RESULT_COUNTS": ()})
        with self.assertRaisesRegex(CheckError, "share count 'second_count'"):
            checks._validate(owner, [other])  # pylint: disable=protected-access

    def test_shared_carry_name(self):
        self.assert_clash("CARRY name 'first_count'", bucket_attrs={"CARRY": {"second_count": "first_count"}})

    def test_overlapping_stored_prefixes(self):
        self.assert_clash("stored prefix", stored_prefixes=("first-checks.more.",))

    def test_overlap(self):
        overlap = checks._overlap  # pylint: disable=protected-access
        self.assertTrue(overlap("abc", "ab"))
        self.assertTrue(overlap("ab", "abc"))
        self.assertTrue(overlap("", "x"))
        self.assertFalse(overlap("ab", "ac"))


class BaseClassesTest(unittest.TestCase):
    """The defaults of Check and BucketCheck."""

    def test_bucket_check_counts(self):
        cls = make_check().bucket_check_class
        bc = cls(None, None, True)
        self.assertEqual(bc.counts(), {"extra_count": 0, "extra_checked": 0})
        bc.set_counts({"extra_count": "3", "extra_checked": None, "other": 9})
        self.assertEqual(bc.counts(), {"extra_count": 3, "extra_checked": 0})
        self.assertEqual(bc.shard_state(), bc.counts())
        self.assertEqual(bc.end_state(1.0, ""), {})
        self.assertEqual(bc.fail_state(1.0, "x"), {})
        self.assertIsNone(bc.restore("o", [], None))
        self.assertIsNone(bc.on_missing("o", "m_o", "m"))
        self.assertIsNone(bc.on_group({}))
        self.assertIsNone(bc.finish())
        self.assertIsNone(bc.after())

    def test_check_defaults(self):
        check = make_check()()
        self.assertFalse(check.enabled)
        self.assertEqual(check.run_info(True), {})
        self.assertEqual(check.start_state(1.0, ""), {})
        self.assertTrue(check.in_run({"do_extra": True}))
        self.assertFalse(check.in_run({}))
        self.assertEqual(check.joins({}), "extra title")   # Not enabled: can't join a run that makes it
        for method in ("text_lines", "after_lines", "summary_lines", "host_fields", "metrics_lines"):
            self.assertTrue(hasattr(check, method))
        self.assertEqual(check.text_lines("b", "o", {}, None), [])
        self.assertEqual(check.after_lines(None), [])
        self.assertEqual(check.summary_lines({}, None), [])
        self.assertEqual(check.json_fields({}, None), {})
        self.assertEqual(check.report_found({}), "")
        self.assertEqual(check.report_status({}, {}), "")
        self.assertEqual(check.metrics_lines(), [])

    def test_bind_and_due(self):
        check = make_check()()
        scanner = mock.Mock()
        check.bind(scanner)
        self.assertIs(check.scanner, scanner)
        scanner.check_due.return_value = True
        self.assertTrue(check.due("b", {"extra_scan_time": 5.0, "extra_match": "p"}))
        scanner.check_due.assert_called_once_with("b", "extra title check", 5.0, "p")

    def test_bucket_check_made(self):
        check = make_check()()
        bc = check.bucket_check("scan", made=True)
        self.assertIsInstance(bc, check.bucket_check_class)
        self.assertEqual((bc.check, bc.scan, bc.made), (check, "scan", True))


if __name__ == "__main__":
    unittest.main()
