# Unit tests

The unit tests check the `rgw_gap_list` package without a Ceph cluster. They need only the Python standard library, on Python 3.9 or later (the oldest Python the tool supports). Fakes stand in for librados and for the commands the tool runs, so every test runs in memory and the whole suite takes a second or two.

- [Running the tests](#running-the-tests)
- [Property-based tests](#property-based-tests)
- [Coverage](#coverage)
- [How the tests are laid out](#how-the-tests-are-laid-out)
- [The fakes](#the-fakes)
- [Common test patterns](#common-test-patterns)
- [Testing a new check](#testing-a-new-check)
- [Rules for new tests](#rules-for-new-tests)
- [Troubleshooting](#troubleshooting)

For the benchmarks, see [Performance tests](../perf/README.md).

## Running the tests

From the top of the repository:

```bash
python3 -m unittest discover -s tests/unit                  # Every test
python3 -m unittest discover -s tests/unit -p test_shards.py  # One file
python3 -m unittest discover -s tests/unit -v               # Each test's name and result
```

One test class or one test, from `tests/unit`:

```bash
cd tests/unit
python3 -m unittest test_shards.RunTest
python3 -m unittest test_shards.RunTest.test_whole_run
```

## Property-based tests

`test_properties.py` checks invariants over generated inputs rather than chosen examples, with the [hypothesis](https://hypothesis.readthedocs.io/) package. The rest of the suite needs only the standard library, so without hypothesis these tests are skipped, and the run prints a notice saying so and how to install it. To run them, install hypothesis (in a virtual environment, for example):

```bash
python3 -m pip install hypothesis
python3 -m unittest discover -s tests/unit                       # They run with the rest
HYPOTHESIS_PROFILE=thorough python3 -m unittest test_properties  # From tests/unit: 2,000 random examples a test
```

By default each test tries the same 100 examples on every run, so a failure can be repeated, and they add about 6 seconds. The `thorough` profile tries 2,000 random examples a test (about 3 minutes): run it after changing a parser or an encoder. A failure shows the smallest input that hypothesis could find that still fails: add it as an ordinary test in the module's test file, so the suite without hypothesis keeps it fixed too.

| What | Invariant |
|---|---|
| `bucket radoslist` parsing | Every byte is accounted for; with no name that can be read two ways, the records are exactly as listed; reads ending anywhere give the same records; any bytes parse without an exception |
| `iter_json_array`, `bucket list` | The same elements as `json.loads`, however the reads split the text; a truncated array raises |
| Manifests | The RADOS objects of single-part and multipart manifests match a model of their layout; `seek` agrees with iteration at every offset |
| Upload parts | The manifest is cut out of any encoded part; a truncated part raises `ValueError` |
| Names | Index keys and version keys round-trip; heads are recognised and tails are not; head locators |
| Sizes, text lines | `parse_size` accepts every documented form and refuses the rest cleanly; `text_line` leaves one line |
| Stored results | However a scan's flushes split results over results objects, they read back whole |

The tests themselves are in `hypothesis_properties.py`, which `test_properties.py` loads only when hypothesis is installed.

## Coverage

With the `coverage` package installed (in a virtual environment, for example), measure statements and branches:

```bash
python3 -m coverage run --branch --source=src/rgw_gap_list -m unittest discover -s tests/unit
python3 -m coverage report --show-missing
python3 -m coverage html        # A page per module, in htmlcov/
```

The package is covered in full (see [COVERAGE.md](COVERAGE.md)). A change should keep it that way: test each new line and branch. Code that can't run today is marked `# pragma: no cover`, with a comment that says why. Don't use the pragma for code that is merely hard to reach: a fault, a fake command or a mock reaches nearly anything (see [Common test patterns](#common-test-patterns)).

## How the tests are laid out

Each module of the package has a test file of its own:

| Test file | Tests |
|---|---|
| `test_util.py` | `util`: text lines, sizes, the signal handler |
| `test_names.py` | `ceph/names.py`: bucket names, index keys, RADOS object names and locators |
| `test_radosgw_admin.py` | `ceph/radosgw_admin.py`: `bi list` limits, streamed JSON arrays |
| `test_connection.py` | `ceph/connection.py`: connecting, keyrings, pools, the sync pool, omap, locks |
| `test_radoslist.py` | `listing/radoslist.py`: parsing `bucket radoslist` output |
| `test_index_shard.py` | `listing/index_shard.py`: manifests, upload parts, `ceph-dencoder`, the index shard listing |
| `test_inflight.py` | `scan/inflight.py`: the in-flight limit, scan progress |
| `test_bucket_scan.py` | `scan/bucket.py`: one bucket's scan, its results and stats |
| `test_scheduler.py` | `scan/scheduler.py`: which buckets are due, the run, its summary and exit status |
| `test_shards.py` | `scan/shards.py`: `--per-shard` runs, shared by processes |
| `test_store.py` | `state/store.py`: sync objects, bucket state, results |
| `test_coordination.py` | `state/coordination.py`: locks, the heartbeat, running hosts |
| `test_checks_registry.py` | `checks/__init__.py` and `checks/base.py`: finding checks, their rules, the defaults |
| `test_gaps.py` | `checks/gaps.py`: the gap check, false gaps, `-x` |
| `test_repeat_check.py` | `checks/repeat/check.py`: the repeated data check's options, scans, reports |
| `test_repeat_checker.py` | `checks/repeat/checker.py`: reading data for repeats |
| `test_repeat_repairer.py` | `checks/repeat/repairer.py`: confirming, finding sources, repairing |
| `test_reports.py` | `reports/`: `-g` / `-x`, `-r`, `--promexport` |
| `test_cli.py` | `cli.py` and the commands: options, exit statuses, a scan and each report end to end |
| `test_perf.py` | `tests/perf`: each benchmark at a tiny size, and the runner's history and comparisons |
| `test_properties.py` | Property-based tests, with hypothesis (see [Property-based tests](#property-based-tests)) |

And the files the tests share:

| File | What it holds |
|---|---|
| `support.py` | The module path, `Commands`, `ClusterTestCase` and small helpers |
| `fake/rados.py` | The in-memory librados |
| `index_fixtures.py` | Index entries, manifests and upload parts, for `--per-shard` |

## The fakes

### `fake/rados.py`: librados in memory

`support` puts `fake/` first on the module path, so `import rados`, in the tests and in the package, gets the fake. It keeps pools of objects, each with data, xattrs, omap, locks and a version, keyed by namespace, locator and name. It supports what the package uses: reads, writes, omap read and write operations, exclusive and shared locks, `aio_stat` with callbacks, and object versions.

- `rados.reset()` starts a new, empty cluster. `ClusterTestCase` calls it for each test.
- `cluster.pool(name)` returns a pool, creating it if needed. `pool.put(name, data, ns=..., locator=..., xattrs=..., omap=...)` creates an object, and `pool.get(name, ns=...)` returns it, or `None`.
- `pool.faults[(op, name)]` makes an operation on one object fail. The value is the exception to raise, or for `aio_stat`, the error number its completion returns.
- `cluster.async_callbacks = True` runs `aio_stat` callbacks on other threads, in no particular order, as librados does. By default they run at once, on the calling thread. Exceptions raised by callbacks go to `cluster.callback_errors`, because librados ignores them.
- `cluster.stat_latency = 0.002` makes each `aio_stat` complete that many seconds after it was submitted. Callbacks then run in completion order on one finisher thread, as librados runs them. The performance tests use this.

### `support.Commands`: the commands the tool runs

`Commands` replaces `subprocess.Popen`, `subprocess.run` and `shutil.which`. It answers `radosgw-admin`, `ceph-dencoder` and anything else the package runs.

- `commands.on("radosgw-admin", "bucket", "stats", "--bucket=b", out=b"...", rc=0, err=b"")` answers a command. The words must start the command line, and each `--option` must appear in it. `fn=lambda args: ...` computes the answer instead: `out`, `(out, rc)` or `(out, rc, err)`.
- `commands.on_json(..., data=...)` answers with `data` as JSON.
- When several handlers match, the most specific one wins: the most leading words, then the most options. Among equally specific handlers, the one registered last wins, so a test can override an answer that `setUp` gave.
- `commands.calls` lists every command line run. `commands.called("radosgw-admin", "bi", "list")` lists those that start with these words.
- A command line no handler answers exits with status 1. It is recorded in `commands.unexpected`.
- `commands.dencoder()` adds a fake `ceph-dencoder`: each blob decodes to the JSON stored in it. `ClusterTestCase` sets it up.

### `support.ClusterTestCase`

The base class of most tests. Each test gets:

- `self.cluster`: a fresh fake cluster, with the pools in the class's `pools` (default: the data pool);
- `self.data`: the first data pool. `self.index`: the index pool, which is also the sync pool;
- `self.commands`: the fake commands, installed for the test;
- `self.ceph`: a real `CephClusterConnection` to the fake cluster.

Its helpers:

- `self.scanner(checks=None)` makes a `CephGapScanner` over `self.ceph`, and stops its heartbeat after the test.
- `self.add_bucket(name, [(S3 key, [RADOS objects])], missing=(...), sizes={...}, radoslist_rc=0, **stats)` adds a bucket for a `bucket radoslist` scan. It creates the RADOS objects, except those in `missing`, and answers `bucket stats` and `bucket radoslist` for the bucket.
- `self.bucket_list(*names)` answers `radosgw-admin bucket list`.
- `self.sync_object(name)`, `self.sync_names(prefix)`, `self.omap(name)` and `self.data_of(name)` read what the scan stored in the sync pool's namespace.

`index_fixtures.IndexMixin` adds `put_object` (an object's head, with its manifest, and its tails) and `shard` (a `bi list --shard-id` answer), for `--per-shard` scans.

## Common test patterns

Each example below is a complete test class. Put it in a test file that starts with these imports:

```python
import json
import threading
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
import index_fixtures as fx
from support import capture_stdout

M = "m.1.1"   # The bucket marker support.add_bucket gives a bucket
```

### Scan a bucket and read what it stored

Run `process_bucket`, as one bucket of a run, then read the results and the bucket's sync state. `populate_sync_objects` makes the sync objects that a run makes before its first bucket.

```python
class ScanExampleTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()
        self.scan.populate_sync_objects(1, 1)

    def test_gap_found(self):
        self.add_bucket("b", [("a", [f"{M}_a", f"{M}__shadow_a.x_1"]), ("c", [f"{M}_c"])],
                        missing=(f"{M}__shadow_a.x_1",))
        self.scan.process_bucket("b")
        self.assertEqual(self.scan.read_gap_results("b")["a"]["missing_rados_objects"], [f"{M}__shadow_a.x_1"])
        meta = self.scan.get_bucket_meta("b")
        self.assertEqual((meta["gap_count"], meta["bucket_objects_processed"]), (1, 2))
        self.assertGreater(meta["end_time"], 0)
```

### Answer a command, or make it fail

Add a handler for the command. A handler that is more specific, or registered later, overrides the answer `add_bucket` gave.

```python
class CommandExampleTest(support.ClusterTestCase):
    def test_radoslist_fails(self):
        scan = self.scanner()
        scan.populate_sync_objects(1, 1)
        self.add_bucket("b", [("a", [f"{M}_a"])])
        self.commands.on("radosgw-admin", "bucket", "radoslist", "--bucket=b", rc=1, err=b"ERROR: no bucket")
        with self.assertLogs("rgw-gap-list", "ERROR"):
            scan.process_bucket("b")
        self.assertIn("exited with code 1", scan.get_bucket_meta("b")["error"])
        self.assertEqual(len(self.commands.called("radosgw-admin", "bucket", "radoslist")), 1)
        self.assertEqual(self.commands.unexpected, [])

    def test_computed_answer(self):
        self.commands.on("radosgw-admin", "bucket", "stats", fn=lambda args: (json.dumps({"args": args[3:]}), 0))
        self.assertEqual(self.scanner().read_bucket_stats("x"), {"args": ["--bucket=x"]})
```

### Make a cluster operation fail

Set a fault on the object. `aio_stat` faults are the error number its completion returns. Faults on other operations are the exception the operation raises.

```python
class FaultExampleTest(support.ClusterTestCase):
    def test_stat_error_fails_the_bucket(self):
        scan = self.scanner()
        scan.populate_sync_objects(1, 1)
        scan.STAT_RETRY_DELAY = 0                        # No waiting between retries
        self.add_bucket("b", [("a", [f"{M}_a"])])
        self.data.faults[("aio_stat", f"{M}_a")] = 5     # EIO, every time
        with self.assertLogs("rgw-gap-list", "ERROR"):
            scan.process_bucket("b")
        self.assertIn("could not be stat'd", scan.get_bucket_meta("b")["error"])

    def test_read_error(self):
        self.ceph.write_syncpool_object_data("o", "{}")
        self.index.faults[("read", "o")] = rados.Error("EIO")
        with self.assertRaises(rados.Error):
            self.ceph.read_syncpool_object_data("o")
```

### Callbacks on other threads

By default the fake runs each `aio_stat` callback at once. To test code that must cope with callbacks arriving later, in any order, set `async_callbacks`. To make a callback arrive after something specific, wrap the callback the code passes, as below. That runs one path every time, where `async_callbacks` gives a different order on each run.

```python
class CallbackExampleTest(support.ClusterTestCase):
    def test_any_order(self):
        self.cluster.async_callbacks = True
        scan = self.scanner()
        scan.populate_sync_objects(1, 1)
        self.add_bucket("b", [(f"o{n}", [f"{M}_o{n}"]) for n in range(50)], missing=(f"{M}_o7",))
        scan.process_bucket("b")
        self.assertEqual(list(scan.read_gap_results("b")), ["o7"])
        self.assertEqual(self.cluster.callback_errors, [])

    def test_stat_reports_after_submission(self):
        real = self.ceph.aio_stat_first_pool
        later = []

        def deferred(rados_object, callback, locator=""):
            def run_later(*args):
                later.append(threading.Timer(0.01, callback, args))
                later[-1].start()
            return real(rados_object, run_later, locator)
        scan = self.scanner()
        scan.populate_sync_objects(1, 1)
        self.add_bucket("b", [("a", [f"{M}_a"])])
        with mock.patch.object(self.ceph, "aio_stat_first_pool", deferred):
            scan.process_bucket("b")
        self.assertEqual(len(later), 1)
        self.assertGreater(scan.get_bucket_meta("b")["end_time"], 0)
```

### Check what is logged, and what is printed

The `rgw-gap-list` logger has no handler during the tests and doesn't pass messages on, so the suite prints nothing. `assertLogs("rgw-gap-list", LEVEL)` sees its messages at `LEVEL` and above. It fails if there are none, so wrap only code that logs. To check that nothing is logged on Python 3.9, which has no `assertNoLogs`, patch the module's `logger`. `capture_stdout()` collects what the reports print.

```python
class OutputExampleTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()
        self.scan.populate_sync_objects(1, 1)
        self.add_bucket("b", [("a", [f"{M}_a"])], missing=(f"{M}_a",))
        self.scan.process_bucket("b")

    def test_gap_list_printed(self):
        with capture_stdout() as out:
            self.scan.generate_gap_list()
        self.assertEqual(out.getvalue().splitlines()[0], f"s3://b/a MISSING {M}_a")

    def test_logged(self):
        self.scan.max_age = 3600
        with self.assertLogs("rgw-gap-list", "INFO") as logs:
            self.scan.process_bucket("b")
        self.assertTrue(any("Skipping" in line for line in logs.output))

    def test_nothing_logged(self):
        with mock.patch("rgw_gap_list.reports.gap_list.logger") as logger, capture_stdout():
            self.scan.generate_gap_list()
        logger.error.assert_not_called()
```

### A `--per-shard` scan

`IndexMixin.put_object` creates an object's head, with its manifest, and its tails. `shard` answers `bi list` for one index shard. A bucket is scanned one index shard at a time when it has at least `per_shard_min` index shards.

```python
class PerShardExampleTest(fx.IndexMixin, support.ClusterTestCase):
    def test_two_shards(self):
        scan = self.scanner()
        scan.populate_sync_objects(1, 1)
        scan.per_shard_min = 2
        self.put_object("a", 10)
        self.put_object("c", 10, missing=(f"{M}__shadow_.pfx_c_2",))
        self.shard("b", 0, [fx.entry("a")])
        self.shard("b", 1, [fx.entry("c")])
        self.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=b",
                              data=support.bucket_stats("b", M, 2, num_shards=2))
        with self.assertLogs("rgw-gap-list", "INFO"):
            scan.process_bucket("b")
        self.assertEqual(list(scan.read_gap_results("b")), ["c"])
        self.assertEqual(scan.get_bucket_meta("b")["shards_done"], 2)
```

### The command line, end to end

Run `cli.main()` with `sys.argv` patched, and catch `SystemExit`: `argparse` exits for `--help` and for option errors. `main` installs signal handlers, so restore them afterwards. `test_cli.CliTestCase` does all of this. Subclass it, and call `self.main(...)`, which returns the exit status, stdout and stderr.

```python
from test_cli import CliTestCase


class CliExampleTest(CliTestCase):
    def test_scan_then_list(self):
        self.bucket_list("b")
        self.add_bucket("b", [("a", [f"{M}_a"])], missing=(f"{M}_a",))
        with self.assertLogs("rgw-gap-list", "CRITICAL"):
            self.assertEqual(self.main()[0], 0)
        status, out, _ = self.main("-g")
        self.assertEqual((status, out.splitlines()[0]), (0, f"s3://b/a MISSING {M}_a"))

    def test_usage_error(self):
        status, _, err = self.main("--shard-jobs", "3")
        self.assertEqual(status, 2)
        self.assertIn("--shard-jobs is used with --per-shard", err)
```

### Register a check in a test

Checks are registered for the whole process. Wrap a test that registers one in `support.saved_registry()`, which puts the registry back afterwards.

```python
from rgw_gap_list import checks


class RegistryExampleTest(unittest.TestCase):
    def test_registered_check_listed(self):
        class UnitCheck(checks.Check):
            name, title, result_key = "unit", "unit", "unit_result"
            state_prefix, completed_field, match_field = "unit_", "unit_scan_time", "unit_match"
        with support.saved_registry():
            checks.register(UnitCheck)
            self.assertIn(UnitCheck, checks.check_classes())
        self.assertNotIn(UnitCheck, checks.check_classes())
```

## Testing a new check

[Writing a check](../../docs/writing-a-check.md) explains how to write a check. Test one the way `test_repeat_check.py` tests the repeated data check:

1. **Its options.** Run `cli.main()` (see [the command line](#the-command-line-end-to-end)) with the options `validate` should refuse, and check for exit status 2 and the message.
2. **A scan.** Get the check from `self.scanner()`, which has every check, and set what `configure` would set. Then scan a bucket and check its results and sync state.
3. **A scan that doesn't make it.** A scan with the check off must keep the check's stored results (`restore`) and its sync state.
4. **A failed scan.** Make the scan fail (`radoslist_rc=1`, for example), and check the check's `fail_state` fields.
5. **`--per-shard`.** If the check keeps counts, scan a bucket of several index shards, and check that the counts add up (`COUNTS`) and that the run's totals are right.
6. **The reports.** Check its lines in `-g` (`text_lines`, `summary_lines`), `-x` (`review`), `-r` (`report_found`, `report_status`) and `--promexport` (`metrics_lines`).

For the large objects example check in the guide, saved as `rgw_gap_list/checks/large.py`, the first tests could be:

```python
import io
import sys
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
from support import capture_stdout
from rgw_gap_list import cli

M = "m.1.1"


class LargeCheckTest(support.ClusterTestCase):
    def setUp(self):
        super().setUp()
        self.scan = self.scanner()                 # Every check, as before its options are read
        self.scan.populate_sync_objects(1, 1)
        self.scan.check("large").min_size = 10     # As --check-large 10

    def test_large_object_listed(self):
        self.add_bucket("b", [("big", [f"{M}_big", f"{M}__shadow_big.x_1"]), ("small", [f"{M}_small"])],
                        sizes={f"{M}_big": 8, f"{M}__shadow_big.x_1": 8})
        self.scan.process_bucket("b")
        results = self.scan.read_gap_results("b")
        self.assertEqual(results, {"big": {"epoch": mock.ANY, "missing_rados_objects": [],
                                           "large_object": {"size": 16}}})
        self.assertEqual(self.scan.get_bucket_meta("b")["large_count"], 1)

    def test_object_with_a_gap_not_measured(self):
        self.add_bucket("b", [("big", [f"{M}_big", f"{M}__shadow_big.x_1"])], missing=(f"{M}__shadow_big.x_1",),
                        sizes={f"{M}_big": 20})
        self.scan.process_bucket("b")
        self.assertNotIn("large_object", self.scan.read_gap_results("b")["big"])

    def test_gap_list(self):
        self.add_bucket("b", [("big", [f"{M}_big"])], sizes={f"{M}_big": 16})
        self.scan.process_bucket("b")
        with capture_stdout() as out:
            self.scan.generate_gap_list()
        self.assertIn("s3://b/big LARGE 16\n", out.getvalue())
        self.assertIn("Large objects: 1 S3 objects\n", out.getvalue())


class LargeOptionTest(unittest.TestCase):
    def test_a_scan_option(self):
        with mock.patch.object(sys, "argv", ["rgw-gap-list", "-g", "--check-large", "1G"]), \
                mock.patch("sys.stderr", new_callable=io.StringIO) as err, self.assertRaises(SystemExit) as exit_:
            cli.main()
        self.assertEqual(exit_.exception.code, 2)
        self.assertIn("--check-large is a scan option", err.getvalue())
```

A check added to the package is found by every test that lists the checks. In particular, `test_checks_registry.DiscoveryTest` checks that the gap and repeated data checks come first. Run the whole suite, not only the new check's tests.

## Rules for new tests

- **Import `support` first**, before `rados` and `rgw_gap_list`: it puts `fake/` and `src/` first on the module path.
- **Python 3.9.** The tests run on the oldest Python the tool supports. Don't use `assertNoLogs` (3.10), `match` (3.10), `X | Y` in annotations (3.10), or parenthesized context managers (3.10). Run the suite on Python 3.9 before committing, if you can.
- **No real cluster, commands or network.** Everything goes through the fakes. A command the test didn't answer shows in `commands.unexpected`.
- **No sleeping to wait for threads.** Wait on what the code waits on (`wait_idle`, `join`), or control when a callback runs (see [callbacks](#callbacks-on-other-threads)). Set retry delays such as `STAT_RETRY_DELAY` to 0.
- **Leave nothing behind.** Clean up temporary files with `addCleanup`. Clear `util.STOP` if a test sets it (`ClusterTestCase` does). Restore signal handlers after `cli.main()` (`CliTestCase` does).
- **One behaviour per test,** named for what it shows: `test_failed_shard_rescanned_alone`, not `test_shards_3`.

## Troubleshooting

**`ModuleNotFoundError: No module named 'rados'`, or the real `rados` is used.**
The test imports `rados` or `rgw_gap_list` before `support`. Import `support` first.

**A command fails with exit status 1 and "unexpected command".**
No handler answers that command line. Print `self.commands.unexpected` to see it, then add a handler with `on` or `on_json`. Remember that each `--option` given to `on` must appear in the command line, exactly.

**A handler is ignored.**
A more specific handler matches the same command line: one with more leading words, or more options. `add_bucket` and `IndexMixin.shard` register handlers with `--bucket=...` and `--shard-id=...`. Give the overriding handler at least the same words and options. Among equally specific handlers, the last one registered wins.

**`AssertionError: no logs of level INFO or higher triggered on rgw-gap-list`.**
Nothing was logged at that level inside the `assertLogs` block. Use a lower level, or take `assertLogs` away if the code logs nothing. Messages from threads count only if they are logged before the block ends.

**A test hangs.**
The code is waiting for something that never happens:
- **Stat callbacks:** a callback raised an exception, so the slot it held was never freed. Look at `self.cluster.callback_errors`. With `async_callbacks`, also check that nothing set a fault the code retries forever.
- **A queue:** a mocked `put` or `get` never returns. A fake queue must eventually accept an item.
- **A lock:** another "process" holds a lock the code waits for. The fake's locks never expire: a lock a test takes with `lock_syncpool_object` is held until the test releases it. Release it, or set the code's wait timeout low (for example `HEARTBEAT_STALE_SECONDS`).

To see where it hangs, abort the test after a while. With `-X faulthandler`, Python prints every thread's traceback when it is aborted:

```bash
cd tests/unit
timeout -s ABRT 30 python3 -X faulthandler -m unittest test_shards.RunTest.test_whole_run
```

**A test passes alone but fails in the suite, or fails only sometimes.**
- It depends on state another test left: `STOP` set, a check registered without `saved_registry`, a module-level setting changed without `mock.patch`.
- It depends on the order of callbacks or threads. Make the order explicit (see [callbacks](#callbacks-on-other-threads)), and run the suite several times: `for i in $(seq 20); do python3 -m unittest discover -s tests/unit -q || break; done`.

**A test passes on a new Python but fails on 3.9.**
It uses something added after 3.9: see [Rules for new tests](#rules-for-new-tests). The error is often a `SyntaxError` or an `AttributeError` on a `unittest` method.

**Coverage is below 100%.**
Run `python3 -m coverage report --show-missing` for the lines and branches the tests miss. In the HTML report, a partly covered branch is marked in yellow, with the way it never went. Add a test for each. If the code can't run at all, remove it, or mark it `# pragma: no cover` with the reason.
