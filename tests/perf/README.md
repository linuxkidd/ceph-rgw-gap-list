# Performance tests

The performance tests measure how fast the `rgw_gap_list` package does its own work: parsing listings, scanning buckets, keeping stats in flight, and writing reports. Like the [unit tests](../unit/README.md), they run over the fake cluster, with no Ceph cluster. They need only the Python standard library, on Linux (for the peak memory figure).

They answer one question: **did a change make the tool slower, or use more memory?** They don't predict how fast a scan of a real cluster runs. There, the cluster's latency and load usually set the pace. The rates below include the cost of the fakes, so compare them only with other runs of these tests.

- [Running them](#running-them)
- [The benchmarks](#the-benchmarks)
- [Reading the results](#reading-the-results)
- [Trends](#trends)
- [Adding a benchmark](#adding-a-benchmark)

## Running them

From the top of the repository:

```bash
python3 tests/perf/run.py                       # Every benchmark, 3 runs each: about 2 minutes
python3 tests/perf/run.py bucket_scan gap_list  # Some of them
python3 tests/perf/run.py --quick               # A tenth of each size, one run: a quick look, not a measurement
python3 tests/perf/run.py --list                # The benchmarks and their sizes
```

| Option | What it does |
|---|---|
| `--scale F` | Multiply each benchmark's size by F (for example `--scale 4` for a larger bucket) |
| `--repeat N` | Run each benchmark N times (default 3). The median is reported. |
| `--compare N` | Compare with the median of the last N runs on this machine (default 5) |
| `--fail-over PERCENT` | Exit with status 1 if a rate is more than PERCENT below its baseline |
| `--history FILE` | Where runs are recorded (default `tests/perf/history.jsonl`) |
| `--no-record` | Don't record this run |
| `--trend` | Show each benchmark's rate over the recorded runs, then exit (`--last N` runs, default 10) |
| `--json` | Print the run as JSON |

Each run of a benchmark is a separate Python process. Its peak memory is then its own, and nothing is left over from the run before.

To check a change for regressions, record a few runs before making it, then run again after:

```bash
git stash                                   # Or check out the commit before the change
python3 tests/perf/run.py; python3 tests/perf/run.py
git stash pop
python3 tests/perf/run.py --fail-over 15    # Status 1 if anything is more than 15% slower
```

## The benchmarks

| Benchmark | Default size | Measures |
|---|---|---|
| `radoslist_parse` | 250,000 S3 objects (1,000,000 RADOS objects) | Parsing `bucket radoslist` output with ordinary names |
| `radoslist_parse_ambiguous` | 20,000 S3 objects | Parsing names that hold a newline and a bucket marker. Each such split is scored, which is the parser's slow path. |
| `bucket_scan` | 100,000 S3 objects (300,000 RADOS objects, 1% with a gap) | A whole bucket scan with `bucket radoslist`: listing, stats, grouping, the gap check and writing results. Stats complete at once, so this is the scan's own processing cost. |
| `stat_throughput` | 20,000 to 160,000 RADOS objects | A bucket scan where each stat takes 2 ms, at `-i` (`--inflight`) 16, 128 and 1024: how well the scan keeps stats in flight |
| `per_shard_scan` | 20,000 S3 objects in 8 index shards | A `--per-shard` scan: `bi list`, head xattr reads, manifests decoded with `ceph-dencoder`, 4 shards at a time |
| `gap_list` | 400,000 gaps | `-g`: reading the stored results and printing a line for each |
| `verify_throughput` | 100,000 gaps | `-x`: stat'ing each gap again, with stats that take 2 ms, half found again |

Each benchmark builds its data first and times only the operation. Then it checks the result, for example the number of gaps the scan found. A change that makes a benchmark faster by getting the answer wrong fails the benchmark instead of improving it.

### Async throughput: `stat_throughput`

The scan submits each stat with a callback and keeps up to `-i` (`--inflight`) of them in flight (see `scan/bucket.py`). In the fake cluster, `stat_latency` makes each stat complete 2 ms after it was submitted. Its callback then runs on one finisher thread, as librados runs callbacks. With a limit of N stats in flight, the best possible rate is N / 2 ms. Each variant reports its rate, that ideal (`ideal_rate`) and the ratio of the two (`efficiency`, in the JSON):

- At a low limit, efficiency should be close to 1: the scan keeps every slot busy.
- At a high limit, the rate levels off where the tool's own processing, on the submitting, finisher and resolver threads, becomes the limit. A change that raises that level makes scans of a fast cluster faster.

**On a host with few CPUs, `stat_throughput` at high in-flight limits (`inflight=1024` and above) mostly measures the fake cluster's own overhead, not how fast the tool stats objects through librados.** In the fake cluster, one Python thread completes every stat and runs its callback, so it competes for Python's interpreter lock with the scan's own threads. librados completes stats in C, outside Python. With few CPUs, that competition can make the rate *fall* as the limit rises. On a 2-CPU host with Python 3.9, `stat_throughput` dropped from 33k stats/s at a limit of 128 to 19k at 1,024. With real stats on a test cluster (Ceph 20.2.2), the same host's scan rate held level instead:

| Stats in flight | Bare librados | The scan (`BucketScan.check_rados_objects`) |
|---|---|---|
| 16 | 19.5k/s | 13.6k/s |
| 128 | 27.4k/s | 17.2k/s |
| 1,024 | 30.4k/s | 16.7k/s |
| 15,000 (the default) | 28.7k/s | 15.9k/s |

Those stats took 0.27 ms each (median), mostly answered from the OSDs' metadata cache. So the default `-i 15000` costs nothing on a small host, and the drop the benchmark shows there is not a regression in the tool. Compare `stat_throughput` only with earlier runs on the same machine, as with every benchmark. Don't read its high-limit variants as a guide to choosing `-i`.

## Reading the results

```text
benchmark                                     size       rate  unit               change  peak MB  seconds
bucket_scan                                 100000    229.97k  RADOS objects/s     +0.0%    281.4    1.304
stat_throughput[inflight=16]                 20000      7.62k  RADOS objects/s     +0.1%    232.3    2.626
```

- **rate:** the median of the runs, in the benchmark's unit per second. Higher is better.
- **change:** how far the rate is from the baseline, which is the median of the last `--compare` runs on this machine with this Python at the same size. Empty when there is no such run yet.
- **peak MB:** the largest peak memory of the benchmark's runs. It includes Python itself and the benchmark's own data.
- **seconds:** the time of the median run.

The JSON (`--json`, and each line of the history) also has `rate_min` and `rate_max`, the spread of the runs.

**How much is noise?** On an idle machine, the runs of one benchmark were within 8% of each other, and whole runs within 5%. A change of 10% or more is worth a look. `--fail-over 15` is a reasonable threshold. To reduce noise:
- Run on an idle machine.
- Use more runs (`--repeat 5`).
- Use a larger size (`--scale 2`).
- Don't compare `--quick` runs: they are too short to measure well.

Results are compared only with runs on the same machine, with the same Python version (major.minor) and the same size. Rates from different machines aren't comparable.

## Trends

Each run adds a line to the history file (`tests/perf/history.jsonl`). It records the time, the commit (with `+` when the work tree has uncommitted changes), the Python version, a machine id and every result. The machine id is a hash, not the host name. The history file isn't committed (see `tests/perf/.gitignore`), because each machine's rates are its own.

```bash
python3 tests/perf/run.py --trend                  # Every benchmark, the last 10 runs
python3 tests/perf/run.py --trend bucket_scan --last 30
```

```text
gap_list:
  2026-12-11T10:20  6497fea+   size   400000    685.64k/s           ##############################
  2026-12-11T10:20  6497fea+   size   400000    666.78k/s    -2.8%  #############################
```

To keep a shared record, for example on a build host, point `--history` at a file that is kept, and run the tests on each commit with `--fail-over`.

## Adding a benchmark

Add a function to `benchmarks.py` with the `@benchmark(size=..., unit=...)` decorator:

1. Its docstring's first line describes it in `--list`.
2. It takes the size and builds its data. Use `Cluster` for a fake cluster, a connection and a scanner, with `latency=` for stats that take time.
3. It times only the operation, with `time.perf_counter()`.
4. It checks the result with `check(...)`.
5. It returns `{"": result(items, seconds)}`, or one result per variant, `{"name=value": ...}`.

Choose a default size that runs for about a second: a shorter run varies more. `tests/unit/test_perf.py` runs every benchmark at a tiny size with the unit tests, so a benchmark that breaks is found there.
