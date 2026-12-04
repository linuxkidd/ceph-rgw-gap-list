# Ceph RGW Gap List Tool

This project provides systemd unit and timer files to automate the execution of a tool that lists gaps in Ceph RGW (RADOS Gateway) buckets. The tool helps identify inconsistencies or missing objects in RGW buckets.

The `rgw-gap-list` tool is designed to:
- Identify gaps in Ceph RGW bucket data
- Perform consistency checks across buckets
- Generate reports on bucket scrub metadata
- Support multi-run/multi-host environments for large-scale deployments

This tool is particularly useful for maintaining data integrity in Ceph RGW systems by detecting missing or inconsistent objects across buckets.

Current version: **7.0** (see the change log at the top of `usr/bin/rgw-gap-list`).

## How It Works

For each bucket, the tool streams `radosgw-admin bucket radoslist` and issues an asynchronous RADOS `stat` for every backing object in the first data pool; only objects not found there are checked in the remaining configured data pools. An object that is not found (`ENOENT`) in any pool is recorded as a gap. Stat results are handled as they complete (via librados completion callbacks), so one slow stat does not hold up the others. `-x` verify stats each recorded gap in every data pool at once. Results and per-bucket scan state are stored in RADOS (by default in the bucket index pool, namespace `rgw-gap-list`), so they can be reported on, verified and exported from any host.

The head of an object whose name starts with `_` is stored under a RADOS locator (`<marker>_<name>`), so it is stat'd (and, when checking or repairing repeated data, read and written) with that locator. `bucket radoslist` (seen with Ceph 19.2.1) also lists RADOS objects that RGW never creates: the head of each delete marker, and for a versioned object whose name starts with `_`, its OLH under the index's escaped name. Once confirmed (from the bucket index, or by finding the OLH under its own name), these are not recorded as gaps, and `-x` drops any that earlier versions recorded. So `rgw-gap-verify-versioned.sh` is needed only for `-g` output of results from earlier versions.

A bucket scan that cannot be completed reliably (a failed `radosgw-admin` call, or RADOS stat errors other than "not found" that persist after retries) is marked **FAILED** rather than clean, and is rescanned on the next run.

## Index Shard Scans (`--per-shard`)

`bucket radoslist` lists a bucket from one process, so one huge bucket takes as long as one stream of it. With `--per-shard [MIN_SHARDS]`, a bucket with at least `MIN_SHARDS` bucket index shards (default 97) is scanned one index shard at a time instead, by `--shard-jobs` threads (default 4) in each process, and by every process that reaches it. Buckets with fewer index shards are still scanned with `bucket radoslist`. `ceph-dencoder` must be installed.

For each index shard, the RADOS objects are listed as `bucket radoslist` lists them: the shard's entries (`radosgw-admin bi list --shard-id`), streamed in batches; each head's manifest, read from its xattrs (on threads of its own) and decoded by `ceph-dencoder`; every version of a versioned object and its OLH; and the parts of incomplete multipart uploads (from the upload's meta object), listed under `<upload prefix>.<part number>`. Listing runs ahead of the stats, which go through the same pipeline as a `bucket radoslist` scan; `-i` limits the stats in flight across all of a process's index shards. Two differences from `bucket radoslist`: DLO / SLO segments are not followed into other buckets (they are objects of their own, scanned with their bucket), and an object whose head can't be read fails its index shard, where `bucket radoslist` leaves it out silently.

Processes coordinate through the sync namespace:

- A bucket's index shard scans hold `lock.<bucket>` shared, so they never run alongside a `bucket radoslist` scan of it, which takes it exclusive.
- Its run is kept in `shard-state.<bucket>`: the run, and each index shard's state (running, done or failed, with its host, counts and results). Each index shard is claimed with a lock of its own, `lock-shard.<bucket>:<shard>`, so it is scanned by one process.
- Whoever finds every index shard done records the bucket's totals; the bucket is then complete, as after a `bucket radoslist` scan. If only failed index shards are left, with no one scanning them, the bucket is marked FAILED, and the next scan rescans only those.
- A new run starts after the maximum age (`-a`), or when the bucket's index shard count (e.g. after a reshard), its marker, or the `-m` prefix changes.
- Gaps are stored per index shard (`results.<bucket>:<run>/<shard>.<n>`); `-g`, `-x`, `-r` and `--promexport` read them as any other bucket's. The bucket's totals are recorded when its run finishes. `-r` shows a run in progress as `index shards: <done>/<total> done, <n> scanning, <n> failed`.

On a test bucket of 86,073 objects (11 index shards), a `--per-shard` scan found the same 15 gaps in the same 86,799 RADOS objects as `bucket radoslist`. A single process was slower (30 s, against 14 s): reading heads and decoding manifests costs more than `bucket radoslist` does in C++. The gain is in spreading one huge bucket over several processes.

## Multi-Process / Multi-Host Operation

Any number of instances can run at the same time, on one or several hosts, as long as they use the same sync pool (`-s`) and namespace (`-N`):

- Each bucket is claimed with an exclusive RADOS lock (`lock.<bucket>`) before it is scanned, so a bucket is never scanned by two processes. Locks are renewed every 10 seconds and expire after 120 seconds if their holder dies. With `--per-shard`, processes share a large bucket instead, one index shard each (see above).
- Creating, resizing and deleting the sync objects is serialized by a startup lock (`sync-init`), so instances started at the same moment do not race.
- Every 10 seconds while scanning, each process refreshes its status and, with `-vv`, logs a status line including its scan rate (objects/s over that interval). A process that has not refreshed its status for 120 seconds is considered dead.
- When scanning all buckets, the bucket list is streamed from `radosgw-admin bucket list` (twice: once to count, once to process), so memory use stays flat regardless of the number of buckets.

All instances should run the same version: older versions do not take the locks.

## Reports

- `-r` shows each running process (progress, queue depth, current objects/s) and each bucket's state: completed (with scan duration and whole-bucket objects/s), FAILED (with the reason), or started but not completed.
- `-g` lists the recorded gaps; `-x` re-checks them against RADOS and lists those still missing, warning about any that could not be checked.
- `--promexport` prints Prometheus metrics: gap counts per bucket and kind, repeated data objects per bucket and their check outcomes, bucket scan states, last completion time, and active hosts / processes.
- `-j` switches `-g`, `-r` and `-x` to JSON output.

## Repeated Data Detection (CopyObject Damage, issue #16)

On some Ceph versions an S3 CopyObject writes a damaged copy: from `rgw_get_obj_max_req_size` bytes on (the **period**, 4 MiB by default), the data of its head RADOS object repeats its first period bytes over and over. For a 10 MiB source, with `rgw_max_chunk_size` 16M, the copy is `src[0:4M] + src[0:4M] + src[0:2M]`. The copy keeps the source's size and ETag, and RGW serves the wrong data without an error (a client that checks a checksum stored at upload, such as a recent AWS CLI, fails the GET). It was reported (issue #16) on a cluster running 20.2.1 with `rgw_max_chunk_size` 16M and `rgw_get_obj_max_req_size` 4M; upstream 20.2.1 does not have the bug, so that is likely a build carrying the backport below.

The cause is `DataProcessorFilter::handle_data` (`src/rgw/rgw_op.h`), which copied each read from the start of its buffer (`bl.begin()`) instead of from its offset in it (`bl.begin(bl_ofs)`). It came in with Ceph commit 81145b1a129 (`rgw: introduce DataProcessorFilter`; Tentacle backport 37695c70d5b) and was fixed in dfdbb84a19c (Tentacle backport 1be6f3a596e). A copy that goes through this filter reads the source's head from a single prefetched buffer, `rgw_get_obj_max_req_size` bytes at a time, so each read after the first copies the first period again. Tail RADOS objects are read into buffers of their own and are never damaged. So:

- Damage needs `rgw_max_chunk_size` larger than `rgw_get_obj_max_req_size`. With both at their 4M default, no head is larger than the period.
- A single-part object larger than the period and no larger than `rgw_max_chunk_size` (all head, no tail) is damaged from the period to its end. A copy onto itself damages the original.
- A larger single-part object (a head and tails) is normally copied by copying its head directly and sharing its tails, and is not damaged. But `RGWRados::copy_obj` rewrites the whole object through the faulty filter when:
  - the copy changes the placement rule or storage class (for example a CopyObject with `x-amz-storage-class`, often used to move an object to another storage class), or the data pool;
  - the source's head is larger than the destination's `rgw_max_chunk_size` (for example after the chunk size was lowered);
  - the source is encrypted, or the copy requests encryption (SSE-C, SSE-S3, SSE-KMS). Encrypted objects can't be checked from RADOS, so these copies are not detected.

  Such a copy gets new tails, intact, and a head damaged from the period to `rgw_max_chunk_size`. That is why `--check-repeat` also checks objects with tails, and why a hit can be an object with tails: it is only listed when its head repeats and its MD5 differs from its ETag, so a hit is real damage. An intact object costs two 64 KiB reads.
- Multipart objects are not affected: their head holds no data.

Affected upstream releases:

| Release | Status |
|---|---|
| 19.x (Squid), 20.0.0 – 20.2.2 | not affected |
| **20.2.3, 20.2.4** (Tentacle) | **affected** |
| 20.2.5 and later | fixed |
| **21.0.0** (development) | **affected** |
| 21.0.1 and later | fixed |

Downstream builds may carry the backports under other version numbers. Copies made while the cluster ran an affected version stay damaged after an upgrade: check the RGW versions your cluster has run, not only the current one.

The check reads data, so it is opt-in:

```bash
rgw-gap-list --check-repeat
rgw-gap-list --check-repeat --rgw_get_obj_max_req_size 4M
```

- Each single-part object whose head is larger than the period is checked on separate threads while the scan goes on. 64 KiB is read at offset 0 and at the period. If they differ (nearly every object), the object is fine. Only if they match is the head checked: every period-sized block of the head must repeat the first. Then the whole object (head and any tails) is hashed, and its MD5 must differ from the ETag. The tails are read only because the ETag covers them; they are not damaged. Data that repeats by itself (such as zeros) matches its ETag and is not reported. The ETag is read again afterwards, so an object rewritten meanwhile is never reported.
- `--rgw_get_obj_max_req_size` sets the period. If the cluster's value has since been changed (for example as a workaround), give the value the copies were made with.
- Compressed and encrypted objects (including SSE-C) can't be checked from RADOS, because their stored data is not the object's data.
- `-g` lists damaged objects as `s3://<bucket>/<object> REPEATED DATA <head> <size> period <period>`, and `-x` checks them again (dropping those whose data now matches the ETag, or that are gone).
- `-r` shows, per bucket scanned with `--check-repeat`, how many objects were found and how many were checked (and any that couldn't be read), and when it was last checked. Each version in a versioned bucket is checked on its own, and is reported as `<object>[<version id>]`.
- `--promexport` exports `rgw_gap_repeated_data_objects` per bucket.

#### When buckets are checked

The gap scan and the repeated data check are scheduled on their own. A bucket's sync state records when its last gap scan completed (`end_time`) and when it was last checked for repeated data (`repeat_scan_time`, 0 if never). Each check is due when it never completed, completed more than `-a` ago, or covered a narrower `-m` prefix; a repeated data check is also due when it used another period. A run makes only the checks that are due:

| Last gap scan | Last repeated data check | Plain run | `--check-repeat` run |
|---|---|---|---|
| within `-a` | within `-a` | skipped | skipped |
| within `-a` | due | skipped | repeated data only |
| due | within `-a` | gaps only | gaps only |
| due | due | gaps only | both |

A check made alone keeps the other check's stored results: a repeated data check keeps the stored gaps, and a gap scan keeps the stored repeated data and its checks. A failed repeated data check is recorded (`-r` shows it) and is due again on the next run; the gap scan's state is untouched. Sync state written by earlier versions is upgraded in place without a scan: a bucket last scanned with `--check-repeat` counts as checked when that scan ended, any other as never checked.

Each scan run ends with a summary of the buckets it scanned and skipped, e.g. `Run complete: 12 bucket(s) scanned ( gaps: 2, repeated data: 10 ), 40 skipped ( recently scanned: 39, being scanned by another process: 1 )`.

`-x --source-search` confirms each one and looks for an intact copy of the data. It writes nothing:

```bash
rgw-gap-list -x --source-search
rgw-gap-list -x --source-search -j > repeated-data.json
```

- It reads the object's manifest (`radosgw-admin object stat`) and its data. The object is **CONFIRMED** if the MD5 of its data differs from its ETag and its head repeats every period. It is **NOT CONFIRMED** if its data matches the ETag, or doesn't repeat (other damage). The other outcomes are **GONE**, **SKIPPED** (multipart, compressed or encrypted) and **ERROR**.
- A damaged copy shares nothing with its source, so the source is found through the data. The object's bucket index is listed once per batch (`bi list`) for objects with the same ETag and size, and each one's data is read. **INTACT** names one whose MD5 matches the ETag. **DAMAGED** means only other damaged copies were found. **NOT FOUND** means none was found, as for a copy made onto itself. When the bucket holds no intact source, a warning is logged.
- Each result is printed under its object (`  check <time>: CONFIRMED ...; source: INTACT ...; repair: READY ...`) and stored with the bucket's results: `-g` shows each object's last check, and `-r` and `--promexport` (`rgw_gap_repeated_data_checks`) count the outcomes. Stored checks are removed when the bucket is checked for repeated data again, and by `-d`.

### Repairing repeated data (RADOS level)

`rgw-gap-list` can repair a damaged object without S3 access. It writes the first head-size bytes of an INTACT source's data over the damaged head's data. Only the head is written: the head's xattrs (manifest, ETag, ACL, metadata) are kept, and the tails (intact) and the bucket index are not touched.

```bash
rgw-gap-list -x --source-search                                    # dry run: shows each planned repair
rgw-gap-list -x --repair                                           # writes them
rgw-gap-list -x --repair -b dst-bucket --source-bucket src-bucket   # also search the bucket they were copied from
rgw-gap-list -x                                                    # repaired objects are dropped
```

- Every confirmed object with an INTACT source is planned as **READY** (showing the source and the exact write) or **NOT REPAIRABLE**, with the reason.
- `--source-bucket` searches one more bucket for sources, for copies made from another bucket. It is accepted only with `-x --repair` and a single bucket in `-b`.
- Nothing is written without `--repair`. Before writing, the source's data is read again and must still match the ETag, and the damaged head must be unchanged since it was checked.
- The write is guarded by the head's RADOS object version, so an object that RGW rewrites in the meantime is never overwritten (**FAILED**, not written). After the write, the head is read back and the whole object's MD5 is checked against its ETag (**REPAIRED**, MD5 verified).
- Each repair is logged at WARNING (shown with `-v`) and stored with the bucket's results like any check.
- Stop new damage first. In a multisite configuration a RADOS write is not logged for sync, so check each zone on its own.

#### Repairing while scanning

A scan can repair what it finds, without review, so it needs `--check-repeat` and `--yes-i-really-really-mean-it`:

```bash
rgw-gap-list --check-repeat --repair --yes-i-really-really-mean-it
```

When a bucket's scan ends, its damaged objects are handed to a separate thread, which checks, searches and repairs them as above while the scan moves on to the next bucket. The scan never waits for it. At the end, the process waits for the thread to finish the queued buckets. If it is stopped (a signal), queued buckets are left unchecked: run `-x --repair` for them.

Results and checks stored by 5.7 / 5.8 are ignored, and removed when the bucket is rescanned or by `-d`.

## Systemd Unit Files

### Service File: `rgw-gap-list@.service`

The service file defines how the gap list tool should be executed.


### Timer File: `rgw-gap-list@.timer`

The timer file defines when the service should run.
The default schedule is set to run on the 1st and 15th of each month at 04:00:00.

## Usage

### Enabling and Starting the Timer

After copying all files into place, you can enable and start the timer as follows:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now rgw-gap-list@1.timer
```

**NOTE:** The enable line can be ran multiple times, incrementing the `1` value to set up multiple processes to run on a single host. The processes coordinate through the cluster (see above), so each bucket is scanned only once.

### Checking Timer Status

```bash
sudo systemctl status rgw-gap-list@1.timer
```

### Viewing Logs

```bash
sudo journalctl -u rgw-gap-list@1.service
```

## Configuration

The tool uses a configuration file at `/etc/default/rgw-gap-list` which contains command-line options for the Python script.

Example configuration:
```bash
# Basic Ceph configuration
OPTS="-c /etc/ceph/ceph.conf"

# Example with specific buckets and verbosity
OPTS="-b 'bucket1 bucket2' -vv"

# Example with custom pools and namespace
OPTS="-p 'my_pool1 my_pool2' --namespace my-namespace"
```

Values containing spaces (bucket and pool lists) can be single-quoted inside `OPTS`, as above: systemd passes a quoted value as one argument (verified with systemd 252 on RHEL 9 and systemd 262).

The available options include (see `rgw-gap-list --help` or `man rgw-gap-list` for full details):
- `-a MAXAGE`: Rescan buckets whose last gap scan (or, with `--check-repeat`, repeated data check) is older than this many seconds (default 7 days); see "When buckets are checked"
- `-b BUCKETLIST`: Bucket(s) to operate on (space-separated list). Listed buckets still honor `-a`; use `-a 1` to force a rescan. Invalid bucket names in `-b`, `-l`, `-e` and `-f` are reported on stderr and skipped
- `-l LISTFILE`: File with list of buckets to operate on, one per line
- `-e EXCLUDELIST`: Bucket(s) to skip (space-separated list)
- `-f EXCLUDEFILE`: File with list of buckets to skip, one per line
- `-m MATCH`: Only check objects whose names start with this prefix
- `-c CONF`: Ceph conf file to use, default '/etc/ceph/ceph.conf'
- `--ceph_client_name` / `--ceph_client_keyring`: Ceph client name (default `client.admin`) and keyring. Without a keyring, librados looks in its default locations for that client, e.g. `/etc/ceph/ceph.client.<name>.keyring`. If no keyring with that client's key is found, the tool exits at once with the paths it searched, instead of waiting out librados' 300 s connection timeout
- `-i INFLIGHT`: The maximum number of asynchronous RADOS stat operations to allow to be in flight (default 15000). With `-x`, the number of objects being verified, each with one stat per data pool
- `-p POOL`: Bucket Data Pool(s) to check (space-separated list)
- `-s SYNCPOOL`: Synchronization pool to use
- `-N NAMESPACE`, `--namespace NAMESPACE`: Namespace to use for sync/results objects
- `-v`: Verbosity level (multiple -v's for higher verbosity - up to 3 maximum)
- `-r`: Generate bucket scrub metadata report
- `-g`: Dump gap results from RADOS object contents
- `-x`: Verify the stored gap results against RADOS and dump those still missing
- `--check-repeat`: While scanning, check single-part objects for repeated data (reads data; see above)
- `--rgw_get_obj_max_req_size SIZE`: With `--check-repeat`, the repeat period (default 4M)
- `--source-search`: With `-x`, confirm repeated data, find sources and plan the repairs (dry run)
- `--repair`: With `-x`, also repair them; while scanning, repair what `--check-repeat` finds (requires `--yes-i-really-really-mean-it`)
- `--source-bucket BUCKET`: With `-x --repair` and a single `-b` bucket, also search this bucket for sources
- `--per-shard [MIN_SHARDS]`: Scan buckets with at least MIN_SHARDS (default 97) index shards one index shard at a time, with other processes (see above; needs `ceph-dencoder`)
- `--shard-jobs N`: With `--per-shard`, index shards scanned at once by each process (default 4)
- `-j`: JSON output for `-g`, `-r` and `-x`
- `--promexport`: Print Prometheus metrics
- `-d`: Remove all sync, results and leftover lock objects (refused while other processes are active)

`-n`/`--norandom` is no longer needed (buckets are processed in listing order) and is accepted but ignored, so existing configurations keep working.

The default configuration sets `OPTS=""` which means all defaults are used.

## Customizing the Schedule

The timer can be customized by modifying the `OnCalendar` directive in the `.timer` file. Several examples are included:
- Monthly: Run on the 1st of each month
- Every two weeks: Run an hour after boot and then every two weeks
- Weekly: Run every Monday at midnight

## Requirements

- Ceph RGW environment with proper access credentials (by default `client.admin`)
- Python 3 with the Ceph `rados` bindings (e.g. `python3-rados`), and `radosgw-admin` in the `PATH`
- For `--per-shard`: `ceph-dencoder` in the `PATH` (packaged with Ceph, e.g. in `ceph-base` or `ceph-common`)
- Scripts (`rgw-gap-list`, and optionally `rgw-gap-verify-versioned.sh`) installed in `/usr/bin/`. **Note:** Ceph's `ceph-common` package ships an older shell script with the same path (`/usr/bin/rgw-gap-list`); installing this tool replaces it, and a `ceph-common` update or reinstall may silently restore the packaged script, so re-check `/usr/bin/rgw-gap-list` after Ceph package updates.
- Systemd service manager

## Notes

This tool is designed to run as a scheduled task to periodically check for gaps in Ceph RGW buckets, helping confirm data integrity and consistency across the system.