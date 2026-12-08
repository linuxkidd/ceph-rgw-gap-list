# Prometheus exporter

[⬆ Contents](../README.md#contents) · [← Worked example](example.md) · [Writing a check →](writing-a-check.md)

`rgw-gap-list --promexport` prints the stored results and scan states as Prometheus metrics (text exposition format) on stdout, and exits. It reads the results stored in the cluster, so it can run on any host with access to it.

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `rgw_gap_s3_objects_affected` | `bucket`, `kind` | S3 objects with at least one missing RADOS object |
| `rgw_gap_rados_objects_missing` | `bucket`, `kind` | Missing RADOS objects |
| `rgw_gap_repeated_data_objects` | `bucket` | S3 objects with repeated data (`--check-repeat`) |
| `rgw_gap_repeated_data_checks` | `bucket`, `outcome` | Objects with repeated data, by the outcome of their last check |
| `rgw_gap_results_mtime_seconds` | | Unix time of the newest recorded gap or repeated data |
| `rgw_gap_scan_buckets` | `state` | Buckets by scan state |
| `rgw_gap_scan_last_completed_seconds` | | Unix time of the most recently completed bucket scan |
| `rgw_gap_scan_active_hosts` | | Hosts with at least one active scanning process |
| `rgw_gap_scan_active_processes` | | Active scanning processes, across all hosts |

All are gauges. The label values:

- `kind`: `head` (an object's head), `multipart_tail` (a `__multipart_` or `__shadow_` tail) or `other`.
- `outcome`: `repaired`, `ready` (planned, dry run), `not repairable`, `failed`, `no source`, `not confirmed`, `gone`, `skipped` or `error`.
- `state`: `completed`, `stale` (completed longer ago than `-a`) or `running_or_dead` (started, not completed).

A bucket appears only in the metrics it has results for.

## Sample

After the [Worked example](example.md):

```
$ rgw-gap-list --promexport
# HELP rgw_gap_s3_objects_affected Distinct S3 objects with at least one missing rados object
# TYPE rgw_gap_s3_objects_affected gauge
rgw_gap_s3_objects_affected{bucket="media",kind="multipart_tail"} 1
# HELP rgw_gap_rados_objects_missing Missing rados objects referenced by RGW manifests
# TYPE rgw_gap_rados_objects_missing gauge
rgw_gap_rados_objects_missing{bucket="media",kind="multipart_tail"} 1
# HELP rgw_gap_repeated_data_objects Single-part S3 objects whose data repeats its first block ( rgw_get_obj_max_req_size ) and does not match its ETag ( --check-repeat )
# TYPE rgw_gap_repeated_data_objects gauge
rgw_gap_repeated_data_objects{bucket="media"} 3
# HELP rgw_gap_repeated_data_checks Repeated data objects by the outcome of their last check: repaired, ready ( dry run ), not repairable, failed, no source, not confirmed, gone, skipped or error
# TYPE rgw_gap_repeated_data_checks gauge
rgw_gap_repeated_data_checks{bucket="media",outcome="no source"} 1
rgw_gap_repeated_data_checks{bucket="media",outcome="repaired"} 2
# HELP rgw_gap_results_mtime_seconds Unix time of the newest recorded gap or repeated data
# TYPE rgw_gap_results_mtime_seconds gauge
rgw_gap_results_mtime_seconds 1796379930
# HELP rgw_gap_scan_buckets Buckets by scan state: completed, stale (completed longer ago than the max age) or running_or_dead (started, not completed)
# TYPE rgw_gap_scan_buckets gauge
rgw_gap_scan_buckets{state="completed"} 1
# HELP rgw_gap_scan_last_completed_seconds Unix time of the most recently completed bucket scan
# TYPE rgw_gap_scan_last_completed_seconds gauge
rgw_gap_scan_last_completed_seconds 1796379930
# HELP rgw_gap_scan_active_hosts Hosts with at least one active scanning process
# TYPE rgw_gap_scan_active_hosts gauge
rgw_gap_scan_active_hosts 0
# HELP rgw_gap_scan_active_processes Active scanning processes, across all hosts
# TYPE rgw_gap_scan_active_processes gauge
rgw_gap_scan_active_processes 0
```

## Collecting the metrics

The exporter doesn't listen on a port. One way to collect them is node_exporter's textfile collector: write them to its directory (the one given to node_exporter as `--collector.textfile.directory`) from a timer or cron job, renaming the file into place so that it is never read half-written:

```bash
DIR=/var/lib/node_exporter/textfile_collector
rgw-gap-list --promexport > "$DIR/rgw_gap.prom.tmp" && mv "$DIR/rgw_gap.prom.tmp" "$DIR/rgw_gap.prom"
```

Some alerts to consider: `rgw_gap_rados_objects_missing > 0`, `rgw_gap_repeated_data_objects > 0`, and `time() - rgw_gap_scan_last_completed_seconds` growing past your scan schedule.

## Limitations and known issues

- The metrics are as of each bucket's last scan or check: the exporter checks nothing itself.
- Before the first scan there is nothing stored: the exporter logs that the sync / results objects are not found, and exits 1.
- `stale` is judged with the `-a` given to `--promexport` (default 7 days): give it the same `-a` as the scans.
- Each call reads every bucket's stored results, so it takes longer with many buckets with results.

---

[⬆ Contents](../README.md#contents) · [← Worked example](example.md) · [Writing a check →](writing-a-check.md)
