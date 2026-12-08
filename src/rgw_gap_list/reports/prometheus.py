"""
'--promexport': the results as Prometheus metrics.
"""

import re
import sys
import time
from collections import defaultdict

from ..util import logger


class PrometheusMixin:
    """'--promexport'.  Part of CephGapScanner ( see scan/scanner.py )."""

    def prometheus_exporter(self) -> None:
        """
        Print Prometheus metrics: gap counts per bucket and kind, bucket scan
        states, the last completion time, and active hosts / processes.
        """
        tail_re = re.compile(r'__multipart_|__shadow_')

        def esc(v):
            return v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

        def classify(oid,object_name):
            if tail_re.search(oid):
                return "multipart_tail"
            if oid.endswith("_" + object_name):
                return "head"
            return "other"

        for obj in [self.SYNC_OBJECT_NAME, self.RESULTS_OBJECT_NAME]:
            if not self.ceph.stat_syncpool_object(obj):
                logger.critical("Sync / Results object not found: %s.  Exiting", obj)
                sys.exit(1)
            logger.debug("Found primary sync / results object: %s", obj)

        # Bucket state is spread across shard_count sync objects; load the real count.
        sync_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
        if isinstance(sync_header, dict) and "shard_count" in sync_header:
            self.shard_count = sync_header["shard_count"]
        else:
            logger.error("Primary sync object %s has no valid shard_count, bucket state may be incomplete.", self.SYNC_OBJECT_NAME)

        newest = 0
        gap_results = {}
        affected = defaultdict(set)
        missing = defaultdict(int)
        repeated = defaultdict(int)
        check_outcomes = defaultdict(int)
        running_hosts = self.get_other_running_hosts()
        bucket_state = self.get_buckets_state()

        bucket_list = list(self.read_gap_header(cache = True))

        for bucket_name in bucket_list:
            gap_results[bucket_name] = self.read_gap_results(bucket_name, cache=True)

            for object_name, object_data in list(gap_results[bucket_name].items()):
                newest = max(newest, object_data['epoch'])
                for rados_object in list(object_data["missing_rados_objects"]):
                    kind = classify(rados_object,object_name)
                    affected[(bucket_name, kind)].add(object_name)
                    missing[(bucket_name, kind)] += 1
                if "repeated_data" in object_data:
                    repeated[bucket_name] += 1
            if repeated[bucket_name]:
                for rec in self.read_checks(bucket_name).values():
                    if rec.get("key") in gap_results[bucket_name]:
                        check_outcomes[(bucket_name, self.check_outcome(rec))] += 1

        out = []
        out.append("# HELP rgw_gap_s3_objects_affected Distinct S3 objects with at least one missing rados object")
        out.append("# TYPE rgw_gap_s3_objects_affected gauge")
        for (b, k), s in sorted(affected.items()):
            out.append(f'rgw_gap_s3_objects_affected{{bucket="{esc(b)}",kind="{k}"}} {len(s)}')
        out.append("# HELP rgw_gap_rados_objects_missing Missing rados objects referenced by RGW manifests")
        out.append("# TYPE rgw_gap_rados_objects_missing gauge")
        for (b, k), n in sorted(missing.items()):
            out.append(f'rgw_gap_rados_objects_missing{{bucket="{esc(b)}",kind="{k}"}} {n}')
        out.append("# HELP rgw_gap_repeated_data_objects Single-part S3 objects whose data repeats its first block "
                   "( rgw_get_obj_max_req_size ) and does not match its ETag ( --check-repeat )")
        out.append("# TYPE rgw_gap_repeated_data_objects gauge")
        for b, n in sorted(repeated.items()):
            if n:
                out.append(f'rgw_gap_repeated_data_objects{{bucket="{esc(b)}"}} {n}')
        out.append("# HELP rgw_gap_repeated_data_checks Repeated data objects by the outcome of their last check: repaired, ready ( dry run ), "
                   "not repairable, failed, no source, not confirmed, gone, skipped or error")
        out.append("# TYPE rgw_gap_repeated_data_checks gauge")
        for (b, o), n in sorted(check_outcomes.items()):
            out.append(f'rgw_gap_repeated_data_checks{{bucket="{esc(b)}",outcome="{o}"}} {n}')
        out.append("# HELP rgw_gap_results_mtime_seconds Unix time of the newest recorded gap or repeated data")
        out.append("# TYPE rgw_gap_results_mtime_seconds gauge")
        out.append(f'rgw_gap_results_mtime_seconds {int(newest)}')

        states = defaultdict(int)
        last_done = 0
        now = time.time()
        for st in bucket_state.values():
            if st.get("end_time"):
                last_done = max(last_done, st["end_time"])
                states["stale" if now - st["end_time"] > self.max_age else "completed"] += 1
            else:
                states["running_or_dead"] += 1
        out.append("# HELP rgw_gap_scan_buckets Buckets by scan state: completed, stale (completed longer ago than the max age) or running_or_dead (started, not completed)")
        out.append("# TYPE rgw_gap_scan_buckets gauge")
        for s, n in states.items():
            out.append(f'rgw_gap_scan_buckets{{state="{s}"}} {n}')
        out.append("# HELP rgw_gap_scan_last_completed_seconds Unix time of the most recently completed bucket scan")
        out.append("# TYPE rgw_gap_scan_last_completed_seconds gauge")
        out.append(f'rgw_gap_scan_last_completed_seconds {int(last_done)}')
        out.append("# HELP rgw_gap_scan_active_hosts Hosts with at least one active scanning process")
        out.append("# TYPE rgw_gap_scan_active_hosts gauge")
        out.append(f'rgw_gap_scan_active_hosts {len(running_hosts)}')
        out.append("# HELP rgw_gap_scan_active_processes Active scanning processes, across all hosts")
        out.append("# TYPE rgw_gap_scan_active_processes gauge")
        out.append(f'rgw_gap_scan_active_processes {sum(len(procs) for procs in running_hosts.values())}')

        print("\n".join(out))
