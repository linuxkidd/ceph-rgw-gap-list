"""rgw_gap_list.cli: the command line, end to end over the fake cluster; and the commands that run it."""

import io
import json
import os
import runpy
import signal
import subprocess
import sys
import tempfile
import unittest
import warnings
from unittest import mock

import support  # noqa: I100  ( first: the module path )
from support import DATA_POOL
from rgw_gap_list import cli
from rgw_gap_list.checks import CheckError

M = "m.1.1"


class CliTestCase(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        for sig in (signal.SIGINT, signal.SIGTERM):   # main() installs its own
            self.addCleanup(signal.signal, sig, signal.getsignal(sig))
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def main(self, *argv):
        """Run main() with argv: ( exit status, stdout, stderr )."""
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(sys, "argv", ["rgw-gap-list", "-p", DATA_POOL] + list(argv)), \
                mock.patch("sys.stdout", out), mock.patch("sys.stderr", err):
            try:
                status = cli.main()
            except SystemExit as e:
                status = e.code
        return status, out.getvalue(), err.getvalue()

    def file(self, name, text):
        path = os.path.join(self.tmp.name, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        return path


class OptionsTest(CliTestCase):
    def assert_usage_error(self, message, *argv):
        status, _, err = self.main(*argv)
        self.assertEqual(status, 2)
        self.assertIn(message, err)

    def test_usage_errors(self):
        cases = [("--per-shard is a scan option", ["-g", "--per-shard"]),
                 ("MIN_SHARDS must be at least 1", ["--per-shard", "0"]),
                 ("--shard-jobs must be at least 1", ["--shard-jobs", "0"]),
                 ("--shard-jobs is used with --per-shard", ["--shard-jobs", "3"]),
                 ("--source-search is used with -x", ["--source-search"]),
                 ("--check-repeat is a scan option", ["-r", "--check-repeat"]),
                 ("unrecognized arguments", ["--nope"])]
        for message, argv in cases:
            with self.subTest(argv=argv):
                self.assert_usage_error(message, *argv)

    def test_per_shard_needs_dencoder(self):
        with mock.patch("shutil.which", return_value=None):
            self.assert_usage_error("--per-shard needs ceph-dencoder", "--per-shard")

    def test_broken_check_module(self):
        with mock.patch.object(cli, "check_classes", side_effect=CheckError("check module x can't be imported")):
            status, _, err = self.main("-g")
        self.assertEqual((status, err), (1, "rgw-gap-list: check module x can't be imported\n"))

    def test_help_lists_every_checks_options(self):
        status, out, _ = self.main("--help")
        self.assertEqual(status, 0)
        for option in ("--check-repeat", "--repair", "--per-shard", "--shard-jobs", "-x, --verify"):
            self.assertIn(option, out)
        self.assertNotIn("--norandom", out)   # Deprecated: hidden

    def test_invalid_bucket_names(self):
        self.add_bucket("good", [])
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            status, _, err = self.main("-b", "good bad:name", "-e", "x y")
        self.assertEqual(status, 0)
        self.assertIn("WARNING: Ignoring invalid bucket name 'bad:name' from the bucket list (-b)", err)

    def test_only_invalid_bucket_names(self):
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            status, _, _ = self.main("-b", "bad:name")
        self.assertEqual(status, 1)
        self.assertIn("did not contain any valid bucket names", logs.output[0])

    def test_unreadable_list_file(self):
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            status, _, _ = self.main("-l", os.path.join(self.tmp.name, "nope"))
        self.assertEqual(status, 1)
        self.assertIn("Unable to read the bucket file", logs.output[0])

    def test_list_files(self):
        listed = self.file("list", "a\n\nb\n  c  \n")
        excluded = self.file("exclude", "b\n")
        with mock.patch("rgw_gap_list.scan.scanner.CephGapScanner.process_list") as process:
            status, _, _ = self.main("-l", listed, "-f", excluded)
        self.assertEqual(status, 0)
        process.assert_called_once_with(bucket_list=["a", "b", "c"], exclude_bucket_list=["b"])

    def test_options_take_precedence_over_files(self):
        listed = self.file("list", "a\n")
        with mock.patch("rgw_gap_list.scan.scanner.CephGapScanner.process_list") as process:
            self.main("-l", listed, "-b", "z", "-f", listed, "-e", "y")
        process.assert_called_once_with(bucket_list=["z"], exclude_bucket_list=["y"])

    def test_scanner_settings(self):
        seen = {}

        def capture(scanner, **_):
            seen.update(max_inflight=scanner.max_inflight, match=scanner.match, max_age=scanner.max_age,
                        per_shard_min=scanner.per_shard_min, shard_jobs=scanner.shard_jobs)
        with mock.patch("rgw_gap_list.scan.scanner.CephGapScanner.process_list", capture):
            self.main("-i", "0", "-m", "pre/", "-a", "-5", "--per-shard", "--shard-jobs", "2", "-n")
        self.assertEqual(seen, {"max_inflight": 1, "match": "pre/", "max_age": 0, "per_shard_min": 97, "shard_jobs": 2})

    def test_broken_pipe(self):
        with mock.patch("rgw_gap_list.scan.scanner.CephGapScanner.generate_gap_list", side_effect=BrokenPipeError), \
                mock.patch("os.open", return_value=99) as os_open, mock.patch("os.dup2") as dup2, \
                mock.patch("sys.stdout") as stdout:
            stdout.fileno.return_value = 1
            with mock.patch.object(sys, "argv", ["rgw-gap-list", "-p", DATA_POOL, "-g"]):
                self.assertEqual(cli.main(), 0)
        os_open.assert_called_once_with(os.devnull, os.O_WRONLY)
        dup2.assert_called_once_with(99, 1)

    def test_checks_closed_on_error(self):
        with mock.patch("rgw_gap_list.scan.scanner.CephGapScanner.process_list", side_effect=RuntimeError("x")), \
                mock.patch("rgw_gap_list.checks.repeat.RepeatCheck.close") as close, self.assertRaises(RuntimeError):
            with mock.patch.object(sys, "argv", ["rgw-gap-list", "-p", DATA_POOL]):
                cli.main()
        close.assert_called_once()


class EndToEndTest(CliTestCase):
    """A scan, then each report of what it found."""

    def setUp(self):
        super().setUp()
        self.bucket_list("b", "clean")
        self.add_bucket("b", [("a", [f"{M}_a", f"{M}__shadow_a.x_1"]), ("c", [f"{M}_c"])],
                        missing=(f"{M}__shadow_a.x_1",))
        self.add_bucket("clean", [("o", [f"{M}_o"])])
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            status, _, _ = self.main("-vv")
        self.assertEqual(status, 0)
        self.assertIn("Run complete: 2 bucket(s) scanned ( gaps: 2 ), 0 skipped", logs.output[-1])

    def test_gap_list(self):
        status, out, _ = self.main("-g")
        self.assertEqual((status, out), (0, f"s3://b/a MISSING {M}__shadow_a.x_1\nMissing 1 rados objects\n"
                                            "Repeated data: 0 S3 objects\n"))

    def test_gap_list_json(self):
        _, out, _ = self.main("-g", "-j")
        self.assertEqual(list(json.loads(out)["gap_results"]), ["b"])

    def test_rescan_skips_recent_buckets(self):
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            self.main()
        self.assertIn("0 bucket(s) scanned, 2 skipped ( recently scanned: 2 )", logs.output[-1])
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs:
            self.main("-a", "0", "-b", "b")
        self.assertIn("1 bucket(s) scanned ( gaps: 1 )", logs.output[-1])

    def test_verify(self):
        self.data.put(f"{M}__shadow_a.x_1")
        status, out, _ = self.main("-x")
        self.assertEqual(status, 0)
        self.assertIn("Verified Missing 0 rados objects, but found 1 rados objects", out)

    def test_verify_error_exit_status(self):
        self.data.faults[("aio_stat", f"{M}__shadow_a.x_1")] = 5
        with self.assertLogs("rgw-gap-list", "ERROR"):
            status, _, _ = self.main("-x")
        self.assertEqual(status, 1)

    def test_report(self):
        status, out, _ = self.main("-r")
        self.assertEqual(status, 0)
        self.assertIn("No active hosts.", out)
        self.assertRegex(out, r"  b:: Object Count: \(2/2\), Rados Count: 3, Last Scan Completed: .*found 1 S3 / 1 rados gaps\.")
        _, out, _ = self.main("-r", "-j")
        self.assertEqual(sorted(json.loads(out)["bucket_state"]), ["b", "clean"])

    def test_promexport(self):
        status, out, _ = self.main("--promexport")
        self.assertEqual(status, 0)
        self.assertIn('rgw_gap_rados_objects_missing{bucket="b",kind="multipart_tail"} 1', out)
        self.assertIn('rgw_gap_scan_buckets{state="completed"} 2', out)

    def test_delete(self):
        self.ceph.write_syncpool_object_data("lock.left", "")
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            status, _, _ = self.main("-d")
        self.assertEqual(status, 0)
        self.assertEqual(self.sync_names(), [])

    def test_failed_scan_exit_status(self):
        self.commands.on("radosgw-admin", "bucket", "radoslist", "--bucket=b", rc=1)
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            status, _, _ = self.main("-a", "0", "-b", "b")
        self.assertEqual(status, 1)


class CommandsTest(unittest.TestCase):
    """python3 -m rgw_gap_list and usr/bin/rgw-gap-list, run as processes."""

    def run_command(self, argv, pythonpath):
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(pythonpath), PYTHONDONTWRITEBYTECODE="1")
        return subprocess.run([sys.executable] + argv, capture_output=True, text=True, env=env, timeout=60,
                              cwd=support.UNIT, check=False)

    def test_module_help(self):
        proc = self.run_command(["-m", "rgw_gap_list", "--help"], [support.FAKE, support.SRC])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("Multi-run / Multi-host capable rgw-gap-list tool", proc.stdout)

    def test_launcher_help(self):
        script = os.path.join(support.REPO, "usr", "bin", "rgw-gap-list")
        proc = self.run_command([script, "--help"], [support.FAKE, support.SRC])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("--check-repeat", proc.stdout)

    def test_launcher_without_the_package(self):
        script = os.path.join(support.REPO, "usr", "bin", "rgw-gap-list")
        proc = self.run_command(["-S", script, "--help"], [support.FAKE])
        self.assertEqual(proc.returncode, 1)
        self.assertIn("the rgw_gap_list Python package is not installed", proc.stderr)

    def test_entry_points_in_process(self):
        # As the commands above, but measured by coverage: -m rgw_gap_list, and cli.py run as a script
        for module in ("rgw_gap_list", "rgw_gap_list.cli"):
            with self.subTest(module=module), mock.patch.object(sys, "argv", ["rgw-gap-list", "--help"]), \
                    mock.patch("sys.stdout", io.StringIO()) as out, warnings.catch_warnings(), \
                    self.assertRaises(SystemExit) as exit_:
                warnings.simplefilter("ignore", RuntimeWarning)   # cli is already imported
                runpy.run_module(module, run_name="__main__")
            self.assertEqual(exit_.exception.code, 0)
            self.assertIn("--per-shard", out.getvalue())

    def test_version(self):
        import rgw_gap_list
        self.assertRegex(rgw_gap_list.VERSION, r"^\d+\.\d+(\.\d+)?$")
        self.assertIn(f"Version: {rgw_gap_list.VERSION}", rgw_gap_list.__doc__)


if __name__ == "__main__":
    unittest.main()
