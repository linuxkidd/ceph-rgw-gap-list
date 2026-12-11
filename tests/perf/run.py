#!/usr/bin/env python3
"""
Run the performance benchmarks ( benchmarks.py ), compare them with earlier runs
on this machine, and record them ( see README.md ).

Each run of a benchmark is a process of its own, so its peak memory is its own
and nothing is left over from the one before.
"""

import argparse
import datetime
import hashlib
import json
import os
import platform
import resource
import statistics
import subprocess
import sys
import time
from typing import Dict, List, Optional

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
HISTORY = os.path.join(HERE, "history.jsonl")


# ---------------------------------------------------------------- one benchmark, in its own process

def run_one(name: str, size: int) -> Dict[str, Dict]:
    """Run one benchmark here: its results, each with this process's peak memory."""
    import benchmarks  # pylint: disable=import-outside-toplevel  # Not loaded by the parent
    results = benchmarks.BENCHMARKS[name].function(size)
    peak_mb = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)   # KiB on Linux
    return {variant: dict(res, peak_mb=peak_mb) for variant, res in results.items()}


def run_in_process(name: str, size: int) -> Dict[str, Dict]:
    """Run one benchmark in a new process."""
    proc = subprocess.run([sys.executable, os.path.abspath(__file__), "--one", name, "--size", str(size)],
                          capture_output=True, text=True, check=False, cwd=HERE)
    if proc.returncode != 0:
        raise RuntimeError(f"{name} failed: {(proc.stderr.strip().splitlines() or ['exit status %d' % proc.returncode])[-1]}")
    return json.loads(proc.stdout)


# ---------------------------------------------------------------- what a run is compared with

def machine_id() -> str:
    """This machine, without naming it: results are compared only with the same machine's."""
    text = f"{platform.node()} {platform.machine()} {os.cpu_count()}"
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def commit() -> str:
    """The commit measured, with '+' if the work tree has changes to tracked files."""
    def git(*args: str) -> str:
        proc = subprocess.run(["git", *args], capture_output=True, text=True, check=False, cwd=REPO)
        return proc.stdout.strip() if proc.returncode == 0 else ""
    sha = git("rev-parse", "--short", "HEAD") or "unknown"
    return sha + ("+" if git("status", "--porcelain", "--untracked-files=no") else "")


def environment() -> Dict:
    return {"python": ".".join(platform.python_version_tuple()[:2]), "machine": machine_id()}


def read_history(path: str) -> List[Dict]:
    """Earlier runs, oldest first ( a line that isn't a run is skipped )."""
    runs = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    run = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(run, dict) and isinstance(run.get("results"), dict):
                    runs.append(run)
    except FileNotFoundError:
        pass
    return runs


def append_history(path: str, run: Dict) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(run, sort_keys=True) + "\n")


def comparable(run: Dict, env: Dict) -> bool:
    return run.get("python") == env["python"] and run.get("machine") == env["machine"]


def baseline(history: List[Dict], key: str, size: int, env: Dict, last: int) -> Optional[float]:
    """The median rate of key at size in the last runs on this machine and Python, or None."""
    rates = [run["results"][key]["rate"] for run in history
             if comparable(run, env) and key in run["results"] and run["results"][key].get("size") == size]
    return statistics.median(rates[-last:]) if rates else None


def change(rate: float, base: Optional[float]) -> Optional[float]:
    """The rate's change from the baseline, in percent ( negative: slower )."""
    return None if not base else round((rate - base) / base * 100, 1)


# ---------------------------------------------------------------- output

def format_rate(rate: float) -> str:
    for limit, suffix in ((1e6, "M"), (1e3, "k")):
        if rate >= limit:
            return f"{rate / limit:.2f}{suffix}"
    return f"{rate:.1f}"


def results_table(run: Dict, units: Dict[str, str]) -> List[str]:
    lines = [f"{'benchmark':40s} {'size':>9s} {'rate':>10s}  {'unit':16s} {'change':>8s} {'peak MB':>8s} {'seconds':>8s}"]
    for key, res in run["results"].items():
        delta = "" if res.get("change") is None else f"{res['change']:+.1f}%"
        lines.append(f"{key:40s} {res['size']:>9d} {format_rate(res['rate']):>10s}  {units[key] + '/s':16s} "
                     f"{delta:>8s} {res['peak_mb']:>8.1f} {res['seconds']:>8.3f}")
    return lines


def trend_lines(history: List[Dict], env: Dict, keys: Optional[List[str]], last: int) -> List[str]:
    """Each benchmark's rate over the last runs on this machine and Python, oldest first."""
    runs = [run for run in history if comparable(run, env)]
    names = sorted({key for run in runs for key in run["results"]} if keys is None
                   else {key for run in runs for key in run["results"] if key.split("[")[0] in keys})
    if not names:
        return ["No earlier runs on this machine and Python."]
    lines = []
    for key in names:
        points = [(run, run["results"][key]) for run in runs if key in run["results"]][-last:]
        top = max(res["rate"] for _, res in points)
        lines.append(f"{key}:")
        previous = None
        for run, res in points:
            bar = "#" * max(1, round(res["rate"] / top * 30)) if top else ""
            step = "" if previous is None or not previous else f"{(res['rate'] - previous) / previous * 100:+6.1f}%"
            lines.append(f"  {run['time'][:16]}  {run['commit']:10s} size {res['size']:>8d}  "
                         f"{format_rate(res['rate']):>9s}/s {step:>8s}  {bar}")
            previous = res["rate"]
    return lines


# ---------------------------------------------------------------- the command

def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the rgw_gap_list performance benchmarks.")
    parser.add_argument("names", nargs="*", help="Benchmarks to run ( default: all )")
    parser.add_argument("--list", action="store_true", help="List the benchmarks and exit")
    parser.add_argument("--scale", type=float, default=1.0, help="Multiply each benchmark's size ( default 1 )")
    parser.add_argument("--quick", action="store_true", help="A tenth of each size, one run: a quick look")
    parser.add_argument("--repeat", type=int, default=3, help="Runs of each benchmark; the median is reported ( default 3 )")
    parser.add_argument("--history", default=HISTORY, help=f"Where runs are recorded ( default {HISTORY} )")
    parser.add_argument("--no-record", action="store_true", help="Don't add this run to the history")
    parser.add_argument("--compare", type=int, default=5, metavar="N",
                        help="Compare with the median of the last N runs on this machine ( default 5 )")
    parser.add_argument("--fail-over", type=float, metavar="PERCENT",
                        help="Exit with status 1 if a rate is more than PERCENT below its baseline")
    parser.add_argument("--trend", action="store_true", help="Show each benchmark's rate over the recorded runs, and exit")
    parser.add_argument("--last", type=int, default=10, help="Runs shown by --trend ( default 10 )")
    parser.add_argument("--json", action="store_true", help="Print the run as JSON")
    parser.add_argument("--one", help=argparse.SUPPRESS)       # Internal: run one benchmark here
    parser.add_argument("--size", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.quick:
        args.scale, args.repeat = args.scale * 0.1, 1
    if args.repeat < 1 or args.scale <= 0 or args.compare < 1:
        parser.error("--repeat and --compare must be at least 1, and --scale above 0")
    return args


def run_benchmarks(names: List[str], scale: float, repeat: int,
                   history: List[Dict], compare: int, runner=None) -> Dict:
    """Run each benchmark repeat times: the run, its median rates compared with the history."""
    import benchmarks  # pylint: disable=import-outside-toplevel
    runner = runner or run_in_process
    env = environment()
    run = dict(time=datetime.datetime.now().isoformat(timespec="seconds"), commit=commit(), scale=scale,
               repeat=repeat, results={}, units={}, **env)
    for name in names:
        bench = benchmarks.BENCHMARKS[name]
        size = max(1, int(bench.size * scale))
        samples: Dict[str, List[Dict]] = {}
        for _ in range(repeat):
            for variant, res in runner(name, size).items():
                samples.setdefault(f"{name}[{variant}]" if variant else name, []).append(res)
        for key, results in samples.items():
            middle = sorted(results, key=lambda r: r["rate"])[len(results) // 2]
            res = dict(middle, size=size, rate_min=min(r["rate"] for r in results),
                       rate_max=max(r["rate"] for r in results),
                       peak_mb=max(r["peak_mb"] for r in results))
            res["change"] = change(res["rate"], baseline(history, key, size, env, compare))
            run["results"][key] = res
            run["units"][key] = bench.unit
    return run


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    sys.path.insert(0, HERE)
    import benchmarks  # pylint: disable=import-outside-toplevel
    if args.one:
        print(json.dumps(run_one(args.one, args.size)))
        return 0
    if args.list:
        for name, bench in benchmarks.BENCHMARKS.items():
            print(f"{name:28s} size {bench.size:>8d}  {bench.description}")
        return 0
    unknown = [name for name in args.names if name not in benchmarks.BENCHMARKS]
    if unknown:
        print(f"Unknown benchmark(s): {', '.join(unknown)} ( see --list )", file=sys.stderr)
        return 2
    history = read_history(args.history)
    if args.trend:
        print("\n".join(trend_lines(history, environment(), args.names or None, args.last)))
        return 0
    started = time.monotonic()
    try:
        run = run_benchmarks(args.names or list(benchmarks.BENCHMARKS), args.scale, args.repeat, history, args.compare)
    except RuntimeError as e:
        print(e, file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(run, indent=2))
    else:
        print("\n".join(results_table(run, run["units"])))
        print(f"\n{run['commit']}, Python {run['python']}, {time.monotonic() - started:.0f}s; "
              "change: from the median of the last "
              f"{args.compare} run(s) on this machine")
    if not args.no_record:
        append_history(args.history, run)
    slower = [key for key, res in run["results"].items()
              if args.fail_over is not None and res["change"] is not None and res["change"] < -args.fail_over]
    if slower:
        print(f"Slower by more than {args.fail_over:g}%: {', '.join(slower)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
