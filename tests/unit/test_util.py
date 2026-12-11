"""rgw_gap_list.util: text lines, sizes, the signal handler."""

import argparse
import signal
import unittest
from unittest import mock

import support  # noqa: F401  ( module path )  # pylint: disable=unused-import
from rgw_gap_list import util


class TextLineTest(unittest.TestCase):
    def test_plain_line_unchanged(self):
        self.assertEqual(util.text_line("s3://b/o MISSING m_o"), "s3://b/o MISSING m_o")

    def test_newline_and_carriage_return_escaped(self):
        self.assertEqual(util.text_line("a\nb\rc\r\n"), "a\\nb\\rc\\r\\n")

    def test_result_is_one_line(self):
        self.assertNotIn("\n", util.text_line("x\n" * 5))


class ParseSizeTest(unittest.TestCase):
    def test_suffixes(self):
        cases = {"1": 1, "4096": 4096, "4K": 4 << 10, "4k": 4 << 10, "4M": 4 << 20, "2G": 2 << 30,
                 "4MiB": 4 << 20, "4MB": 4 << 20, " 16 M ": 16 << 20, "8KiB": 8 << 10, "5B": 5}
        for text, value in cases.items():
            with self.subTest(text=text):
                self.assertEqual(util.parse_size(text), value)

    def test_int_argument(self):
        self.assertEqual(util.parse_size(512), 512)

    def test_invalid(self):
        for text in ("", "M", "4T", "-4", "4.5M", "four", "4 M B"):
            with self.subTest(text=text), self.assertRaises(argparse.ArgumentTypeError):
                util.parse_size(text)

    def test_zero_is_invalid(self):
        with self.assertRaisesRegex(argparse.ArgumentTypeError, "more than 0"):
            util.parse_size("0K")

    def test_usable_as_argparse_type(self):
        parser = argparse.ArgumentParser()
        parser.add_argument("--size", type=util.parse_size)
        self.assertEqual(parser.parse_args(["--size", "4M"]).size, 4 << 20)
        with mock.patch("sys.stderr"), self.assertRaises(SystemExit):
            parser.parse_args(["--size", "4X"])


class SignalHandlerTest(unittest.TestCase):
    def tearDown(self):
        util.STOP.clear()

    def test_sets_stop_and_exits_1(self):
        with mock.patch("builtins.print") as printed, self.assertRaises(SystemExit) as exit_:
            util.signal_handler(signal.SIGTERM, None)
        self.assertEqual(exit_.exception.code, 1)
        self.assertTrue(util.STOP.is_set())
        printed.assert_called_once()

    def test_log_levels_from_critical_to_debug(self):
        self.assertEqual(util.LOG_LEVELS, [50, 30, 20, 10])


if __name__ == "__main__":
    unittest.main()
