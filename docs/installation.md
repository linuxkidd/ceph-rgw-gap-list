# Installation and configuration

[⬆ Contents](../README.md#contents) · [Scanning →](scanning.md)

## Requirements

- Ceph RGW environment with proper access credentials (by default `client.admin`)
- Python 3 with the Ceph `rados` bindings (e.g. `python3-rados`), and `radosgw-admin` in the `PATH`
- The `rgw_gap_list` Python package installed in the system Python's library path, and the commands (`rgw-gap-list`, and optionally `rgw-gap-verify-versioned.sh`) in `/usr/bin/`. `/usr/bin/rgw-gap-list` only runs the package, which other Python code can also import. **Note:** Ceph's `ceph-common` package ships an older shell script with the same path (`/usr/bin/rgw-gap-list`); installing this tool replaces it, and a `ceph-common` update or reinstall may silently restore the packaged script, so re-check `/usr/bin/rgw-gap-list` after Ceph package updates.
- For `--per-shard`: `ceph-dencoder` in the `PATH` (packaged with Ceph, e.g. in `ceph-base` or `ceph-common`)
- Systemd service manager

## Installing

From a copy of this repository:

```bash
lib=$(/usr/bin/python3 -c 'import sysconfig; print(sysconfig.get_path("purelib"))')   # e.g. /usr/lib/python3.9/site-packages
sudo rm -rf "$lib/rgw_gap_list" && sudo cp -r src/rgw_gap_list "$lib/"   # Replaces an older copy whole
sudo install -m 755 usr/bin/rgw-gap-list usr/bin/rgw-gap-verify-versioned.sh /usr/bin/
sudo install -m 644 usr/man/man1/rgw-gap-list.1 /usr/share/man/man1/
sudo install -m 644 etc/systemd/system/rgw-gap-list@.service etc/systemd/system/rgw-gap-list@.timer /etc/systemd/system/
[ -e /etc/default/rgw-gap-list ] || sudo install -m 644 etc/default/rgw-gap-list /etc/default/   # keeps an existing configuration
```

Install the same version on every host that runs it: see [Scanning](scanning.md#multiple-processes-and-hosts).

Install both the package and `/usr/bin/rgw-gap-list`: the command doesn't run without the package, and says so.

### With pip instead

The repository is also a Python project (`pyproject.toml`), so pip can install the package:

```bash
sudo /usr/bin/python3 -m pip install .   # then install the other files as above, except the package
```

pip usually installs into `/usr/local/lib/python3.<n>/site-packages`, which the system Python also searches. Use one method or the other on a host, not both: Python would load one copy and ignore the other. Some distributions (Debian, Ubuntu) refuse a pip install into the system Python unless `--break-system-packages` is given; use the copy above there. The package needs the Ceph `rados` bindings, which come from the Ceph packages, not from PyPI.

### Using the package from other code

```python
from rgw_gap_list import cli    # the scanner, reports and command line
rc = cli.main()                 # what /usr/bin/rgw-gap-list runs ( reads sys.argv )
```

`python3 -m rgw_gap_list` runs the command too.

## Systemd unit files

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
- `-a MAXAGE`: Rescan buckets whose last gap scan (or, with `--check-repeat`, repeated data check) is older than this many seconds (default 7 days); see [When buckets are checked](scanning.md#when-buckets-are-checked)
- `-b BUCKETLIST`: Bucket(s) to operate on (space-separated list). Listed buckets still honor `-a`; use `-a 1` to force a rescan. Invalid bucket names in `-b`, `-l`, `-e` and `-f` are reported on stderr and skipped
- `-l LISTFILE`: File with list of buckets to operate on, one per line
- `-e EXCLUDELIST`: Bucket(s) to skip (space-separated list)
- `-f EXCLUDEFILE`: File with list of buckets to skip, one per line
- `-m MATCH`: Only check objects whose names start with this prefix
- `-c CONF`: Ceph conf file to use, default '/etc/ceph/ceph.conf'
- `--ceph_client_name` / `--ceph_client_keyring`: Ceph client name (default `client.admin`) and keyring. Without a keyring, librados looks in its default locations for that client, e.g. `/etc/ceph/ceph.client.<name>.keyring`. If no keyring with that client's key is found, the tool exits at once with the paths it searched, instead of waiting out librados' 300 s connection timeout
- `-i INFLIGHT`: The maximum number of asynchronous RADOS stat operations to allow to be in flight (default 15000). With `-x`, the number of objects being verified, each with one stat per data pool
- `-p POOL`: Bucket Data Pool(s) to check (space-separated list). Each pool named must exist, or the tool exits with status 1; with the default pools, a missing one (such as no `.non-ec` pool) is skipped with a warning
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
- `--per-shard [MIN_SHARDS]`: Scan buckets with at least MIN_SHARDS (default 97) index shards one index shard at a time, with other processes (see [Index shard scans](scanning.md#index-shard-scans---per-shard); needs `ceph-dencoder`)
- `--shard-jobs N`: With `--per-shard`, index shards scanned at once by each process (default 4)
- `-j`: JSON output for `-g`, `-r` and `-x`
- `--promexport`: Print Prometheus metrics
- `-d`: Remove all sync, results and leftover lock objects (refused while other processes are active)

### Exit status (see [Reports and verification](reports.md#exit-status))

- **0**: the run completed: every bucket due was scanned (or skipped as recently scanned or being scanned elsewhere), and, with `-x` or `--repair`, every result was verified and every repeated data check and repair was made. Damage found is reported, not an error: use `-g` / `-x` or `--promexport` for it.
- **1**: something failed. A bucket's scan or one of its index shard scans (`--per-shard`) failed (the run summary counts it, and `-r` shows why), a stored result could not be verified (`-x`), a repeated data check or repair failed (ERROR / FAILED, shown by `-g`), a `-l` / `-f` file can't be read, a pool named with `-p` or the sync pool doesn't exist, or the cluster can't be reached.
- **2**: the command line is invalid (an unknown option, or options that can't be used together).

`-n`/`--norandom` is no longer needed (buckets are processed in listing order) and is accepted but ignored, so existing configurations keep working.

The default configuration sets `OPTS=""` which means all defaults are used.

## Customizing the schedule

The timer can be customized by modifying the `OnCalendar` directive in the `.timer` file. Several examples are included:
- Monthly: Run on the 1st of each month
- Every two weeks: Run an hour after boot and then every two weeks
- Weekly: Run every Monday at midnight

## Limitations and known issues

- The `ceph-common` package's own `/usr/bin/rgw-gap-list` (an older shell script) has the same path, and a Ceph package update may restore it (see [Requirements](#requirements)).
- `-n` / `--norandom` is accepted for older configurations but does nothing.

---

[⬆ Contents](../README.md#contents) · [Scanning →](scanning.md)
