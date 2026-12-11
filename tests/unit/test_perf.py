"""tests/perf: each benchmark, at a tiny size, still runs and checks its result; and the runner's comparisons."""

import io
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )

sys.path.insert(0, os.path.join(os.path.dirname(support.UNIT), "perf"))
import benchmarks  # noqa: E402
import run  # noqa: E402

ENV = {"python": "3.9", "machine": "m1"}


def past_run(rates, size=100, commit="abc1234", when="2026-12-01T10:00:00", **env):
    """A recorded run: { benchmark: rate }."""
    return dict(time=when, commit=commit, results={k: {"rate": r, "size": size} for k, r in rates.items()},
                **dict(ENV, **env))


class BenchmarksTest(unittest.TestCase):
    """Every benchmark at a tiny size: it runs, and its own check of the result passes."""

    def test_each_benchmark(self):
        for name, bench in benchmarks.BENCHMARKS.items():
            with self.subTest(benchmark=name):
                results = bench.function(16)
                self.assertTrue(results)
                for res in results.values():
                    self.assertGreater(res["items"], 0)
                    self.assertGreater(res["rate"], 0)
                self.assertTrue(bench.description and bench.unit and bench.size > 16)

    def test_stat_throughput_variants(self):
        self.assertEqual(list(benchmarks.stat_throughput(16)), ["inflight=16", "inflight=128", "inflight=1024"])

    def test_wrong_result_stops_the_benchmark(self):
        with mock.patch.object(benchmarks, "iter_radoslist", return_value=iter([])), \
                self.assertRaisesRegex(AssertionError, "wrong result: 0 records parsed of 64"):
            benchmarks.radoslist_parse(16)

    def test_latency_cluster_completes_later(self):
        with benchmarks.Cluster(latency=0.01) as env:
            env.data.put("o", b"x")
            done = []
            env.ceph.aio_stat_first_pool("o", lambda completion, size, _: done.append((completion.get_return_value(), size)))
            self.assertEqual(done, [])   # Not yet: it completes 10 ms later
        deadline = time.monotonic() + 2
        while not done and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertEqual(done, [(0, 1)])


class CompareTest(unittest.TestCase):
    def test_baseline_is_the_median_of_comparable_runs(self):
        history = [past_run({"a": 100}), past_run({"a": 200}), past_run({"a": 900}),
                   past_run({"a": 5}, machine="other"), past_run({"a": 5}, python="3.15"), past_run({"a": 5}, size=7),
                   past_run({"b": 5})]
        self.assertEqual(run.baseline(history, "a", 100, ENV, 5), 200)
        self.assertEqual(run.baseline(history, "a", 100, ENV, 2), 550)    # The last 2
        self.assertIsNone(run.baseline(history, "c", 100, ENV, 5))

    def test_change(self):
        self.assertEqual(run.change(90, 100), -10.0)
        self.assertEqual(run.change(150, 100), 50.0)
        self.assertIsNone(run.change(150, None))

    def test_run_benchmarks_takes_the_median(self):
        rates = iter([30, 10, 20])

        def fake_runner(name, size):
            rate = next(rates)
            return {"": {"items": size, "seconds": 1.0, "rate": rate, "peak_mb": rate}}
        history = [past_run({"gap_list": 10}, size=400)]
        with mock.patch.object(run, "environment", return_value=ENV), mock.patch.object(run, "commit", return_value="c"):
            result = run.run_benchmarks(["gap_list"], 0.001, 3, history, 5, runner=fake_runner)
        res = result["results"]["gap_list"]
        self.assertEqual((res["rate"], res["rate_min"], res["rate_max"], res["peak_mb"]), (20, 10, 30, 30))
        self.assertEqual((res["size"], res["change"]), (400, 100.0))
        self.assertEqual(result["units"], {"gap_list": "gaps"})

    def test_variants_named(self):
        def fake_runner(name, size):
            return {"inflight=16": {"items": 1, "seconds": 1.0, "rate": 1.0, "peak_mb": 1.0}}
        with mock.patch.object(run, "commit", return_value="c"):
            result = run.run_benchmarks(["stat_throughput"], 0.001, 1, [], 5, runner=fake_runner)
        self.assertEqual(list(result["results"]), ["stat_throughput[inflight=16]"])


class HistoryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "history.jsonl")

    def test_append_and_read(self):
        self.assertEqual(run.read_history(self.path), [])
        run.append_history(self.path, past_run({"a": 1}))
        with open(self.path, "a", encoding="utf-8") as f:
            f.write("not json\n[]\n")
        run.append_history(self.path, past_run({"a": 2}))
        self.assertEqual([r["results"]["a"]["rate"] for r in run.read_history(self.path)], [1, 2])

    def test_trend(self):
        history = [past_run({"a": 100, "b[x=1]": 5}, commit="c1", when="2026-12-01T10:00:00"),
                   past_run({"a": 50}, commit="c2", when="2026-12-02T10:00:00"),
                   past_run({"a": 1}, machine="other")]
        lines = run.trend_lines(history, ENV, None, 10)
        self.assertEqual(lines[0], "a:")
        self.assertRegex(lines[1], r"^  2026-12-01T10:00  c1 .*100\.0/s +#{30}$")
        self.assertRegex(lines[2], r"c2 .* 50\.0/s +-50\.0%  #{15}$")
        self.assertEqual(lines[3], "b[x=1]:")
        self.assertEqual(run.trend_lines(history, ENV, ["b"], 10)[0], "b[x=1]:")
        self.assertEqual(run.trend_lines([], ENV, None, 10), ["No earlier runs on this machine and Python."])

    def test_format_rate(self):
        self.assertEqual([run.format_rate(r) for r in (12.34, 4567, 2_500_000)], ["12.3", "4.57k", "2.50M"])


class CommandTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.history = os.path.join(self.tmp.name, "history.jsonl")

    def main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch("sys.stdout", out), mock.patch("sys.stderr", err):
            try:
                status = run.main(["--history", self.history] + list(argv))
            except SystemExit as e:
                status = e.code
        return status, out.getvalue(), err.getvalue()

    def in_process(self, name, size):
        return run.run_one(name, size)

    def test_list(self):
        status, out, _ = self.main("--list")
        self.assertEqual(status, 0)
        self.assertEqual([line.split()[0] for line in out.splitlines()], list(benchmarks.BENCHMARKS))

    def test_run_records_and_compares(self):
        with mock.patch.object(run, "run_in_process", self.in_process):
            status, out, _ = self.main("gap_list", "--scale", "0.0001", "--repeat", "1")
            self.assertEqual(status, 0)
            self.assertIn("gap_list", out)
            status, out, _ = self.main("gap_list", "--scale", "0.0001", "--repeat", "1", "--json")
        self.assertEqual(status, 0)
        self.assertIsNotNone(json.loads(out)["results"]["gap_list"]["change"])   # Compared with the first
        self.assertEqual(len(run.read_history(self.history)), 2)

    def test_slower_run_fails(self):
        run.append_history(self.history, dict(past_run({"gap_list": 1e12}, size=40), **run.environment()))
        with mock.patch.object(run, "run_in_process", self.in_process):
            status, _, err = self.main("gap_list", "--scale", "0.0001", "--repeat", "1", "--fail-over", "10",
                                       "--no-record")
        self.assertEqual(status, 1)
        self.assertIn("Slower by more than 10%: gap_list", err)
        self.assertEqual(len(run.read_history(self.history)), 1)   # --no-record

    def test_trend_and_errors(self):
        self.assertEqual(self.main("--trend")[1], "No earlier runs on this machine and Python.\n")
        status, _, err = self.main("nope")
        self.assertEqual((status, err), (2, "Unknown benchmark(s): nope ( see --list )\n"))
        self.assertEqual(self.main("--repeat", "0")[0], 2)
        with mock.patch.object(run, "run_in_process", side_effect=RuntimeError("gap_list failed: boom")):
            self.assertEqual(self.main("gap_list")[0:3:2], (1, "gap_list failed: boom\n"))

    def test_quick(self):
        args = run.parse_args(["--quick"])
        self.assertEqual((args.scale, args.repeat), (0.1, 1))

    def test_one_benchmark_in_its_own_process(self):
        status, out, _ = self.main("--one", "gap_list", "--size", "8")
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(out)[""]["items"], 8)

    def test_run_in_process(self):
        results = run.run_in_process("gap_list", 8)
        self.assertEqual(results[""]["items"], 8)
        self.assertGreater(results[""]["peak_mb"], 0)
        with self.assertRaisesRegex(RuntimeError, "nope failed: KeyError"):
            run.run_in_process("nope", 8)

    def test_commit_and_machine(self):
        self.assertRegex(run.commit(), r"^([0-9a-f]{7,}\+?|unknown)$")
        self.assertRegex(run.machine_id(), r"^[0-9a-f]{12}$")


if __name__ == "__main__":
    unittest.main()
