# Ceph RGW Gap List Tool

This project provides systemd unit and timer files to automate the execution of a tool that lists gaps in Ceph RGW (RADOS Gateway) buckets. The tool helps identify inconsistencies or missing objects in RGW buckets.

The `rgw-gap-list` tool is designed to:
- Identify gaps in Ceph RGW bucket data
- Perform consistency checks across buckets
- Generate reports on bucket scrub metadata
- Support multi-run/multi-host environments for large-scale deployments

This tool is particularly useful for maintaining data integrity in Ceph RGW systems by detecting missing or inconsistent objects across buckets.

Current version: **8.0** (see the [change log](CHANGELOG.md)).

## Contents

1. [Installation and configuration](docs/installation.md): requirements, installing the files, the systemd timer, `/etc/default/rgw-gap-list` and every option
2. [Scanning](docs/scanning.md): how a bucket is scanned, running many processes and hosts at once, index shard scans of huge buckets (`--per-shard`), and when each bucket is due
3. [Gaps (missing RADOS objects)](docs/gaps.md): what a gap is, what is not recorded as one, and what to do about one
4. [Repeated data: detection](docs/repeated-data.md): the CopyObject bug, the affected Ceph releases, and `--check-repeat`
5. [Repeated data: source search and repair](docs/repeated-data-repair.md): confirming damage, finding an intact source, and repairing at the RADOS level
6. [Reports and verification](docs/reports.md): `-r`, `-g`, `-x`, JSON output and the exit status
7. [Worked example](docs/example.md): sample output of every command, on a bucket with a gap and three damaged copies
8. [Prometheus exporter](docs/prometheus.md): `--promexport`: each metric and its labels, and how to collect them
9. [Writing a check](docs/writing-a-check.md): adding a check of your own: how a scan runs it, the rules, and a complete example
10. [Unit tests](tests/unit/README.md): running the tests and coverage, the fakes, common test patterns, testing a check, and troubleshooting
11. [Performance tests](tests/perf/README.md): benchmarks of large bucket scans, async stat throughput and the reports, and tracking them over time

The man page (`man rgw-gap-list`) and `rgw-gap-list --help` describe every option.

## Quick start

```bash
# Install (see Installation and configuration)
lib=$(/usr/bin/python3 -c 'import sysconfig; print(sysconfig.get_path("purelib"))')
sudo rm -rf "$lib/rgw_gap_list" && sudo cp -r src/rgw_gap_list "$lib/"
sudo install -m 755 usr/bin/rgw-gap-list usr/bin/rgw-gap-verify-versioned.sh /usr/bin/
sudo install -m 644 etc/systemd/system/rgw-gap-list@.service etc/systemd/system/rgw-gap-list@.timer /etc/systemd/system/
[ -e /etc/default/rgw-gap-list ] || sudo install -m 644 etc/default/rgw-gap-list /etc/default/

# Scan every bucket now, also checking for repeated data
rgw-gap-list --check-repeat -v

# Or on a schedule ( the 1st and 15th of each month )
sudo systemctl daemon-reload
sudo systemctl enable --now rgw-gap-list@1.timer

# See what was found, and check it again
rgw-gap-list -r
rgw-gap-list -g
rgw-gap-list -x
```

## What it finds

- **Gaps:** RADOS objects that RGW's manifests name but that no longer exist, so the S3 object can't be read. See [Gaps](docs/gaps.md).
- **Repeated data** (opt-in, `--check-repeat`): copies whose head was damaged by a CopyObject bug in some Ceph 20.2 and 21.0 builds, served without an error. See [Repeated data: detection](docs/repeated-data.md); they can be [repaired](docs/repeated-data-repair.md) at the RADOS level.

The exit status is 0 only when the run completed: see [Exit status](docs/reports.md#exit-status).

## Limitations and known issues

Each page has its own section. The most important:

- Gaps are not repaired: restore the object, or upload it again.
- Repeated data is repaired only from an intact, identical source in the same bucket or one more (`--source-bucket`), and the source search sees at most 2³¹ − 1 index entries per index shard on newer Ceph builds ([details](docs/repeated-data-repair.md#limitations-and-known-issues)).
- Compressed and encrypted objects can't be checked for repeated data.
- In a multisite configuration, scan and repair each zone on its own.
