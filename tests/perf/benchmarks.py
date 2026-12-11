"""
Benchmarks of the rgw_gap_list package over the fake cluster ( tests/unit/fake ),
for tests/perf/run.py: what the package itself costs, apart from the cluster.

Each benchmark builds its data, then times only the operation, and checks its
result ( e.g. the gaps a scan found ), so a faster but wrong change can't pass for
an improvement.  It returns one result per variant: { variant: result }, the
variant "" for a benchmark of one.
"""

import contextlib
import io
import json
import os
import sys
import time
from typing import Callable, Dict, NamedTuple

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "unit"))

import support  # noqa: E402  ( first: the module path )
import rados  # noqa: E402  ( the fake )
import index_fixtures as fx  # noqa: E402
from rgw_gap_list.ceph.connection import CephClusterConnection  # noqa: E402
from rgw_gap_list.checks.gaps import GapCheck  # noqa: E402
from rgw_gap_list.listing.radoslist import iter_radoslist  # noqa: E402
from rgw_gap_list.reports.gap_list import Review  # noqa: E402
from rgw_gap_list.scan.scanner import CephGapScanner  # noqa: E402

M = "m.1.1"
LATENCY = 0.002   # Seconds a simulated stat takes ( a cluster's round trip )


class Benchmark(NamedTuple):
    function: Callable[[int], Dict[str, Dict]]
    size: int          # Default size, before --scale
    unit: str          # What the rate counts, per second
    description: str


BENCHMARKS: Dict[str, Benchmark] = {}


def benchmark(size: int, unit: str):
    """Register a benchmark: its function's name and docstring name and describe it."""
    def register(function):
        BENCHMARKS[function.__name__] = Benchmark(function, size, unit, function.__doc__.strip().splitlines()[0])
        return function
    return register


def result(items: int, seconds: float, **extra) -> Dict:
    return dict(items=items, seconds=round(seconds, 6), rate=round(items / seconds, 1) if seconds > 0 else 0.0, **extra)


def check(condition: bool, what: str) -> None:
    """A benchmark's result is wrong: stop, rather than report its time."""
    if not condition:
        raise AssertionError(f"wrong result: {what}")


class Cluster(fx.IndexMixin, contextlib.ExitStack):
    """A fake cluster, its fake commands, a connection and a scanner, as support.ClusterTestCase sets up."""

    def __init__(self, latency: float = 0.0, max_inflight: int = 15000) -> None:
        super().__init__()
        self.cluster = rados.reset()
        self.cluster.stat_latency = latency
        self.cluster.pool(support.DATA_POOL)
        self.data = self.cluster.pool(support.DATA_POOL)
        self.index = self.cluster.pool(support.INDEX_POOL)
        self.commands = support.Commands()
        self.commands.dencoder()
        self.enter_context(self.commands.installed())
        self.ceph = self.enter_context(CephClusterConnection(
            ceph_conf="/dev/null", client_name="client.admin", pool_names=[support.DATA_POOL],
            sync_pool=support.INDEX_POOL, namespace=support.NAMESPACE))
        self.scan = CephGapScanner(self.ceph)
        self.callback(self.scan.stop_heartbeat)
        self.scan.max_inflight = max_inflight
        self.scan.populate_sync_objects(1, 1)

    def add_bucket(self, name: str, objects, missing=frozenset()) -> int:
        """A bucket for a 'bucket radoslist' scan ( as ClusterTestCase.add_bucket ); returns its RADOS object count."""
        records = []
        for key, oids in objects:
            for oid in oids:
                if oid not in missing:
                    self.data.put(oid, b"x")
                records.append((oid, key))
        self.commands.on_json("radosgw-admin", "bucket", "stats", f"--bucket={name}",
                              data=support.bucket_stats(name, M, len(objects)))
        self.commands.on("radosgw-admin", "bucket", "radoslist", f"--bucket={name}",
                         out=support.radoslist_output(name, records))
        return len(records)


def objects_with_tails(count: int, tails: int, prefix: str = "o"):
    """[( S3 object, [ its head, its tails ] )]."""
    return [(f"{prefix}{n}", [f"{M}_{prefix}{n}"] + [f"{M}__shadow_{prefix}{n}.x_{t}" for t in range(1, tails + 1)])
            for n in range(count)]


# ---------------------------------------------------------------- listing

@benchmark(size=250_000, unit="RADOS objects")
def radoslist_parse(size: int) -> Dict[str, Dict]:
    """Parse 'bucket radoslist' output: S3 objects of a head and 3 tails."""
    records = [(oid, key) for key, oids in objects_with_tails(size, 3) for oid in oids]
    data = support.radoslist_output("b", records)
    start = time.perf_counter()
    parsed = sum(1 for _ in iter_radoslist(io.BytesIO(data), M))
    seconds = time.perf_counter() - start
    check(parsed == len(records), f"{parsed} records parsed of {len(records)}")
    return {"": result(len(records), seconds, mb_per_sec=round(len(data) / seconds / 1e6, 1))}


@benchmark(size=20_000, unit="RADOS objects")
def radoslist_parse_ambiguous(size: int) -> Dict[str, Dict]:
    """Parse 'bucket radoslist' output whose S3 names hold a newline and a bucket marker ( each split scored )."""
    keys = [f"a{n}\n{M}_x{n}" for n in range(size)]
    data = support.radoslist_output("b", [(f"{M}_{key}", key) for key in keys])
    start = time.perf_counter()
    parsed = [key.decode() for kind, _, key in iter_radoslist(io.BytesIO(data), M) if kind == "object"]
    seconds = time.perf_counter() - start
    check(parsed == keys, "names split wrongly")
    return {"": result(size, seconds)}


# ---------------------------------------------------------------- scans

@benchmark(size=100_000, unit="RADOS objects")
def bucket_scan(size: int) -> Dict[str, Dict]:
    """Scan a bucket ( 'bucket radoslist' ): S3 objects of a head and 2 tails, 1% with a gap; stats complete at once."""
    with Cluster() as env:
        objects = objects_with_tails(size, 2)
        missing = {oids[2] for _, oids in objects[::100]}
        rados_count = env.add_bucket("b", objects, missing)
        start = time.perf_counter()
        env.scan.process_bucket("b")
        seconds = time.perf_counter() - start
        meta = env.scan.get_bucket_meta("b")
    check(meta["end_time"] > 0, f"scan failed: {meta.get('error')}")
    check(meta["gap_count"] == len(missing), f"{meta['gap_count']} gaps found of {len(missing)}")
    return {"": result(rados_count, seconds, s3_objects_per_sec=round(size / seconds, 1))}


@benchmark(size=20_000, unit="RADOS objects")
def stat_throughput(size: int) -> Dict[str, Dict]:
    """Scan a bucket with stats that take 2 ms, at several -i ( --inflight ) limits: how many stats stay in flight."""
    out = {}
    # More objects at the higher limits, so each variant runs about as long ( a short one varies more )
    for inflight, objects in ((16, size), (128, size * 4), (1024, size * 8)):
        with Cluster(latency=LATENCY, max_inflight=inflight) as env:
            rados_count = env.add_bucket("b", [(f"o{n}", [f"{M}_o{n}"]) for n in range(objects)])
            start = time.perf_counter()
            env.scan.process_bucket("b")
            seconds = time.perf_counter() - start
            meta = env.scan.get_bucket_meta("b")
        check(meta["end_time"] > 0 and meta["gap_count"] == 0, f"scan failed: {meta.get('error')}")
        ideal = inflight / LATENCY
        res = result(rados_count, seconds)
        out[f"inflight={inflight}"] = dict(res, ideal_rate=ideal, efficiency=round(res["rate"] / ideal, 3))
    return out


@benchmark(size=20_000, unit="index entries")
def per_shard_scan(size: int) -> Dict[str, Dict]:
    """Scan a bucket one index shard at a time ( --per-shard ): 8 shards, objects of a head and 2 tails."""
    shards = 8
    with Cluster() as env:
        env.scan.per_shard_min = 2
        env.scan.shard_jobs = 4
        names = [f"o{n}" for n in range(size)]
        for name in names:
            env.put_object(name, 10)
        for shard in range(shards):
            env.shard("b", shard, [fx.entry(name) for name in names[shard::shards]])
        env.commands.on_json("radosgw-admin", "bucket", "stats", "--bucket=b",
                             data=support.bucket_stats("b", M, size, num_shards=shards))
        start = time.perf_counter()
        env.scan.process_bucket("b")
        seconds = time.perf_counter() - start
        meta = env.scan.get_bucket_meta("b")
    check(meta.get("shards_done") == shards, f"{meta.get('shards_done')} index shards done of {shards}")
    check(meta["rados_obj_count"] == 3 * size, f"{meta['rados_obj_count']} RADOS objects of {3 * size}")
    return {"": result(size, seconds, rados_objects_per_sec=round(3 * size / seconds, 1))}


# ---------------------------------------------------------------- reports

def stored_gaps(env: Cluster, count: int) -> None:
    """Results of one bucket: count S3 objects, each with one missing RADOS object."""
    results = {f"o{n}": {"epoch": 1.0, "missing_rados_objects": [f"{M}__shadow_o{n}.x_1"]} for n in range(count)}
    env.ceph.write_syncpool_object_data("results.b.1", json.dumps(results))
    env.scan.record_results_count("b", {"results_obj_count": 1, "gap_count": count})


@benchmark(size=400_000, unit="gaps")
def gap_list(size: int) -> Dict[str, Dict]:
    """List stored gaps ( -g ): read the results and print a line for each."""
    with Cluster() as env, open(os.devnull, "w", encoding="utf-8") as devnull:
        stored_gaps(env, size)
        out = io.StringIO()
        start = time.perf_counter()
        with contextlib.redirect_stdout(out):
            env.scan.generate_gap_list()
        seconds = time.perf_counter() - start
        devnull.write(out.getvalue())
    lines = out.getvalue().count(" MISSING ")
    check(lines == size, f"{lines} gaps listed of {size}")
    return {"": result(size, seconds)}


@benchmark(size=100_000, unit="gaps")
def verify_throughput(size: int) -> Dict[str, Dict]:
    """Verify stored gaps ( -x ) with stats that take 2 ms: half are found again."""
    with Cluster(latency=LATENCY, max_inflight=1024) as env:
        for n in range(0, size, 2):
            env.data.put(f"{M}__shadow_o{n}.x_1", b"x")
        results = {"b": {f"o{n}": {"missing_rados_objects": [f"{M}__shadow_o{n}.x_1"]} for n in range(size)}}
        check_ = GapCheck()
        check_.bind(env.scan)
        review = Review([check_], True)
        start = time.perf_counter()
        check_.review(results, review)
        seconds = time.perf_counter() - start
    check(check_.found_count == (size + 1) // 2, f"{check_.found_count} found of {(size + 1) // 2}")
    check(review.verify_errors == 0, f"{review.verify_errors} verify errors")
    return {"": result(size, seconds)}
