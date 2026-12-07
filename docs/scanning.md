# Scanning

[⬆ Contents](../README.md#contents) · [← Installation and configuration](installation.md) · [Gaps (missing RADOS objects) →](gaps.md)

A scan lists each bucket's RADOS objects and checks that each one exists. It records any that are missing ([gaps](gaps.md)) and, with `--check-repeat`, checks single-part objects for [repeated data](repeated-data.md). Results are stored in the cluster, for the [reports](reports.md) and the [Prometheus exporter](prometheus.md).

## How a bucket is scanned

For each bucket, the tool streams `radosgw-admin bucket radoslist` and issues an asynchronous RADOS `stat` for every backing object in the first data pool; only objects not found there are checked in the remaining configured data pools. An object that is not found (`ENOENT`) in any pool is recorded as a gap. Stat results are handled as they complete (via librados completion callbacks), so one slow stat does not hold up the others. `-x` verify stats each recorded gap in every data pool at once. Results and per-bucket scan state are stored in RADOS (by default in the bucket index pool, namespace `rgw-gap-list`), so they can be reported on, verified and exported from any host.

A bucket scan that cannot be completed reliably (a failed `radosgw-admin` call, or RADOS stat errors other than "not found" that persist after retries) is marked **FAILED** rather than clean, and is rescanned on the next run.

## Multiple processes and hosts

Any number of instances can run at the same time, on one or several hosts, as long as they use the same sync pool (`-s`) and namespace (`-N`):

- Each bucket is claimed with an exclusive RADOS lock (`lock.<bucket>`) before it is scanned, so a bucket is never scanned by two processes. Locks are renewed every 10 seconds and expire after 120 seconds if their holder dies. With `--per-shard`, processes share a large bucket instead, one index shard each (see [Index shard scans](#index-shard-scans---per-shard)).
- Creating, resizing and deleting the sync objects is serialized by a startup lock (`sync-init`), so instances started at the same moment do not race.
- Every 10 seconds while scanning, each process refreshes its status and, with `-vv`, logs a status line including its scan rate (objects/s over that interval). A process that has not refreshed its status for 120 seconds is considered dead.
- When scanning all buckets, the bucket list is streamed from `radosgw-admin bucket list` (twice: once to count, once to process), so memory use stays flat regardless of the number of buckets.

All instances should run the same version: older versions do not take the locks.

## Index shard scans (`--per-shard`)

`bucket radoslist` lists a bucket from one process, so one huge bucket takes as long as one stream of it. With `--per-shard [MIN_SHARDS]`, a bucket with at least `MIN_SHARDS` bucket index shards (default 97) is scanned one index shard at a time instead, by `--shard-jobs` threads (default 4) in each process, and by every process that reaches it. Buckets with fewer index shards are still scanned with `bucket radoslist`. `ceph-dencoder` must be installed.

For each index shard, the RADOS objects are listed as `bucket radoslist` lists them: the shard's entries (`radosgw-admin bi list --shard-id`), streamed in batches; each head's manifest, read from its xattrs (on threads of its own) and decoded by `ceph-dencoder`; every version of a versioned object and its OLH; and the parts of incomplete multipart uploads (from the upload's meta object), listed under `<upload prefix>.<part number>`. Listing runs ahead of the stats, which go through the same pipeline as a `bucket radoslist` scan; `-i` limits the stats in flight across all of a process's index shards. Two differences from `bucket radoslist`: DLO / SLO segments are not followed into other buckets (they are objects of their own, scanned with their bucket), and an object whose head can't be read fails its index shard, where `bucket radoslist` leaves it out silently.

Processes coordinate through the sync namespace:

- A bucket's index shard scans hold `lock.<bucket>` shared, so they never run alongside a `bucket radoslist` scan of it, which takes it exclusive.
- Its run is kept in `shard-state.<bucket>`: the run, and each index shard's state (running, done or failed, with its host, counts and results). Each index shard is claimed with a lock of its own, `lock-shard.<bucket>:<shard>`, so it is scanned by one process.
- Whoever finds every index shard done records the bucket's totals; the bucket is then complete, as after a `bucket radoslist` scan. If only failed index shards are left, with no one scanning them, the bucket is marked FAILED, and the next scan rescans only those. A process whose own index shard failed exits with status 1, even if another process finishes the bucket.
- A new run starts after the maximum age (`-a`), or when the bucket's index shard count (e.g. after a reshard), its marker, or the `-m` prefix changes.
- Gaps are stored per index shard (`results.<bucket>:<run>/<shard>.<n>`); `-g`, `-x`, `-r` and `--promexport` read them as any other bucket's. The bucket's totals are recorded when its run finishes. `-r` shows a run in progress as `index shards: <done>/<total> done, <n> scanning, <n> failed`.

On a test bucket of 86,073 objects (11 index shards), a `--per-shard` scan found the same 15 gaps in the same 86,799 RADOS objects as `bucket radoslist`. A single process was slower (30 s, against 14 s): reading heads and decoding manifests costs more than `bucket radoslist` does in C++. The gain is in spreading one huge bucket over several processes.

## When buckets are checked

The gap scan and the repeated data check are scheduled on their own. A bucket's sync state records when its last gap scan completed (`end_time`) and when it was last checked for repeated data (`repeat_scan_time`, 0 if never). Each check is due when it never completed, completed more than `-a` ago, or covered a narrower `-m` prefix; a repeated data check is also due when it used another period. A run makes only the checks that are due:

| Last gap scan | Last repeated data check | Plain run | `--check-repeat` run |
|---|---|---|---|
| within `-a` | within `-a` | skipped | skipped |
| within `-a` | due | skipped | repeated data only |
| due | within `-a` | gaps only | gaps only |
| due | due | gaps only | both |

A check made alone keeps the other check's stored results: a repeated data check keeps the stored gaps, and a gap scan keeps the stored repeated data and its checks. A failed repeated data check is recorded (`-r` shows it) and is due again on the next run; the gap scan's state is untouched. Sync state written by earlier versions is upgraded in place without a scan: a bucket last scanned with `--check-repeat` counts as checked when that scan ended, any other as never checked.

Each scan run ends with a summary of the buckets it scanned and skipped, e.g. `Run complete: 12 bucket(s) scanned ( gaps: 2, repeated data: 10 ), 40 skipped ( recently scanned: 39, being scanned by another process: 1 )`.

## Limitations and known issues

- Only the pools of the cluster it connects to are checked. In a multisite configuration, scan each zone on its own.
- An object name is read from `bucket radoslist`, where it ends with a newline, and may hold newlines itself. Where a newline in it is followed by text shaped like a RADOS object name (`<marker>_...`, or `<id>.<n>.<n>_...`), the records around it are split the way their names best fit their RADOS objects: a head is named for its S3 object, multipart parts and their tails carry the name, and the RADOS objects of one S3 object are listed together. Names that fit equally well either way are split at the first such newline; that takes names made to look like the bucket's RADOS objects.
- Parts of an incomplete multipart upload that `bucket radoslist` lists without their bucket and object name (seen with 19.2.1) are skipped, not checked.
- `--per-shard` lists each index shard with one `bi list`, which returns at most 2³¹ − 1 entries on newer Ceph builds. An index shard that returns that many fails, as its listing may be incomplete.
- `--per-shard` does not follow DLO / SLO segments into other buckets; each segment is checked when its own bucket is scanned.
- `--per-shard` costs more per object than `bucket radoslist` (it reads every head and decodes its manifest): it pays off only when several processes share a huge bucket.
- Instances running a version older than 5.6 don't take the bucket locks, so they may scan a bucket at the same time as another process.
- `-d` (remove all stored state) is refused while other processes are active.

---

[⬆ Contents](../README.md#contents) · [← Installation and configuration](installation.md) · [Gaps (missing RADOS objects) →](gaps.md)
