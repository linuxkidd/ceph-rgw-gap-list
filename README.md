# Ceph RGW Gap List Tool

This project provides systemd unit and timer files to automate the execution of a tool that lists gaps in Ceph RGW (RADOS Gateway) buckets. The tool helps identify inconsistencies or missing objects in RGW buckets.

The `rgw-gap-list` tool is designed to:
- Identify gaps in Ceph RGW bucket data
- Perform consistency checks across buckets
- Generate reports on bucket scrub metadata
- Support multi-run/multi-host environments for large-scale deployments

This tool is particularly useful for maintaining data integrity in Ceph RGW systems by detecting missing or inconsistent objects across buckets.

Current version: **5.8.1** (see the change log at the top of `usr/bin/rgw-gap-list`).

## How It Works

For each bucket, the tool streams `radosgw-admin bucket radoslist` and issues an asynchronous RADOS `stat` for every backing object in the first data pool; only objects not found there are checked in the remaining configured data pools. An object that is not found (`ENOENT`) in any pool is recorded as a gap. Stat results are handled as they complete (via librados completion callbacks), so one slow stat does not hold up the others. `-x` verify stats each recorded gap in every data pool at once. Results and per-bucket scan state are stored in RADOS (by default in the bucket index pool, namespace `rgw-gap-list`), so they can be reported on, verified and exported from any host.

The head of an object whose name starts with `_` is stored under a RADOS locator (`<marker>_<name>`), so it is stat'd (and, when repairing a short head, read and written) with that locator. `bucket radoslist` (seen with Ceph 19.2.1) also lists RADOS objects that RGW never creates: the head of each delete marker, and for a versioned object whose name starts with `_`, its OLH under the index's escaped name. Once confirmed (from the bucket index, or by finding the OLH under its own name), these are not recorded as gaps, and `-x` drops any that earlier versions recorded. So `rgw-gap-verify-versioned.sh` is needed only for `-g` output of results from earlier versions.

A bucket scan that cannot be completed reliably (a failed `radosgw-admin` call, or RADOS stat errors other than "not found" that persist after retries) is marked **FAILED** rather than clean, and is rescanned on the next run.

## Multi-Process / Multi-Host Operation

Any number of instances can run at the same time, on one or several hosts, as long as they use the same sync pool (`-s`) and namespace (`-N`):

- Each bucket is claimed with an exclusive RADOS lock (`lock.<bucket>`) before it is scanned, so a bucket is never scanned by two processes. Locks are renewed every 10 seconds and expire after 120 seconds if their holder dies.
- Creating, resizing and deleting the sync objects is serialized by a startup lock (`sync-init`), so instances started at the same moment do not race.
- Every 10 seconds while scanning, each process refreshes its status and, with `-vv`, logs a status line including its scan rate (objects/s over that interval). A process that has not refreshed its status for 120 seconds is considered dead.
- When scanning all buckets, the bucket list is streamed from `radosgw-admin bucket list` (twice: once to count, once to process), so memory use stays flat regardless of the number of buckets.

All instances should run the same version: older versions do not take the locks.

## Reports

- `-r` shows each running process (progress, queue depth, current objects/s) and each bucket's state: completed (with scan duration and whole-bucket objects/s), FAILED (with the reason), or started but not completed.
- `-g` lists the recorded gaps; `-x` re-checks them against RADOS and lists those still missing, warning about any that could not be checked.
- `--promexport` prints Prometheus metrics: gap counts per bucket and kind, short heads per bucket and their check outcomes, bucket scan states, last completion time, and active hosts / processes.
- `-j` switches `-g`, `-r` and `-x` to JSON output.

## Short Head Detection (CopyObject Truncation)

With `rgw_max_chunk_size` larger than `rgw_get_obj_max_req_size` (for example 16M and 4M), an S3 CopyObject of a single-part object copies only the first `rgw_get_obj_max_req_size` bytes of the head RADOS object. The tail RADOS objects are shared with the source (reference counted), so they keep their full size. The copy silently loses the bytes between the two sizes. An object rename (copy, then delete the source) loses them entirely once the source's head is deleted. Multipart objects are not affected: their head holds no data.

This bug is present only in some Ceph versions: check the RGW version your cluster runs, and has run in the past, against the Ceph release notes and tracker. The detection is harmless on unaffected versions; it simply finds no short heads, unless the same damage came from another cause.

During its scan, `rgw-gap-list` compares each single-part object's head with its tails, using the sizes from the stats it already makes (no extra RADOS ops). A head smaller than the largest tail is recorded as a **short head**. This assumes `rgw_obj_stripe_size` equals `rgw_max_chunk_size`, so that a complete head is at least as large as any tail.

- `-g` lists them as `s3://<bucket>/<object> SHORT HEAD <head> <size> < <tail> <size>`, and `-x` re-checks them (dropping those now complete or gone).
- `-r` shows the count per bucket. Objects that could not be checked (a missing or failed stat) are counted as unchecked. Each version in a versioned bucket is checked on its own, and is reported as `<object>[<version id>]`, as `bucket radoslist` lists it.
- `--promexport` exports `rgw_gap_short_head_objects` per bucket.

`-x --source-search` confirms each one and looks for an intact copy of the data. It writes nothing:

```bash
rgw-gap-list -x --source-search
rgw-gap-list -x --source-search -j > short-heads.json
```

- It reads the object's manifest (`radosgw-admin object stat`): a head smaller than `min(obj_size, max_head_size)` is **CONFIRMED**. It also reports **NOT CONFIRMED** (head complete), **GONE** (object deleted), **SKIPPED** (multipart, or no data in tails) and **ERROR**.
- It decodes the tail's `refcount` xattr: the tags of every object still sharing the tails. `(original)` is the implicit reference of the object that first wrote them.
- It lists the bucket that owns the tails once (`bucket radoslist`) for other objects sharing them, and stats their heads. **INTACT** names an object with a complete head, from which the data can be restored. **DAMAGED** means only other short copies share the tails. **NOT FOUND** means the source is gone, as after a rename.
- Each result is printed under its short head (`  check <time>: CONFIRMED head ...; source: INTACT ...; repair: READY ...`), and stored with the bucket's results: `-g` shows the last check of each short head, and `-r` and `--promexport` (`rgw_gap_short_head_checks`) count their outcomes. The stored checks are removed when the bucket is rescanned, and by `-d`.

On an affected version, set `rgw_get_obj_max_req_size` to at least `rgw_max_chunk_size` to stop new damage.

### Repairing short heads (RADOS level)

A copy's head holds the same stored bytes as its source's head, so `rgw-gap-list` can repair a short head without S3 access: it writes the first `expected_head_size` bytes of an INTACT source's head over the damaged head's data. The head's xattrs (manifest, ETag, ACL, metadata) are kept, and the tails, their refcounts and the bucket index are not touched.

```bash
rgw-gap-list -x --source-search                 # dry run: shows each planned repair
rgw-gap-list -x --repair --verify-md5           # writes them
rgw-gap-list -x                                 # repaired objects are dropped
```

- Every confirmed short head with an INTACT source is planned as **READY** (showing the source and the exact write) or **NOT REPAIRABLE**, with the reason:
  - no intact source with the same data (ETag, size and manifest layout);
  - the manifest itself records the short head size, which a RADOS write can't fix, so the object must be re-copied through RGW;
  - an encrypted object.
- Nothing is written without `--repair`. Before writing, the damaged head is read again and must be unchanged: same size, and its data a prefix of the source's.
- The write is guarded by the head's RADOS object version, so an object RGW rewrites in the meantime is never overwritten (**FAILED**, not written). The head is read back after the write (**REPAIRED**).
- `--verify-md5` reads each whole object (head and tails) from RADOS and checks its MD5 against the ETag: the source before writing, and the repaired object after. This applies to single-part objects without compression or encryption, and reads all their data.
- Each repair is logged at WARNING (shown with `-v`), and stored with the bucket's results like any check.
- Fix the configuration first. In a multisite configuration a RADOS write is not logged for sync, so check each zone on its own.

#### Repairing while scanning

A scan can repair what it finds, without review, so it also needs `--yes-i-really-really-mean-it`:

```bash
rgw-gap-list --repair --yes-i-really-really-mean-it --verify-md5
```

`--verify-md5` is recommended here: with no review, it is the check that each source's data is whole before it is copied. An object repaired earlier in the run can become the source for a later repair; with `--verify-md5`, its whole contents are checked against its ETag first. It reads each source and repaired object in full.

When a bucket's scan ends, its short heads are handed to a separate thread, which checks, searches and repairs them as above while the scan moves on to the next bucket. The scan never waits for it, and the source search lists each tail bucket once per scanned bucket. At the end, the process waits for the thread to finish the queued buckets. If it is stopped (a signal), queued buckets are left unchecked: run `-x --repair` for them.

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
- `-a MAXAGE`: Rescan buckets whose last scan is older than this many seconds (default 7 days)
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
- `--source-search`: With `-x`, confirm short heads, find their sources and plan their repair (dry run)
- `--repair`: With `-x`, also repair them; while scanning, repair what the scan finds (requires `--yes-i-really-really-mean-it`)
- `--verify-md5`: With `--repair`, check the MD5 of the source before writing and the repaired object after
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
- Scripts (`rgw-gap-list`, and optionally `rgw-gap-verify-versioned.sh`) installed in `/usr/bin/`. **Note:** Ceph's `ceph-common` package ships an older shell script with the same path (`/usr/bin/rgw-gap-list`); installing this tool replaces it, and a `ceph-common` update or reinstall may silently restore the packaged script, so re-check `/usr/bin/rgw-gap-list` after Ceph package updates.
- Systemd service manager

## Notes

This tool is designed to run as a scheduled task to periodically check for gaps in Ceph RGW buckets, helping confirm data integrity and consistency across the system.