"""
'--promexport': the results as Prometheus metrics.
"""

import time
from collections import defaultdict

from ..util import logger


class PrometheusMixin:
    """'--promexport'.  Part of CephGapScanner ( see scan/scanner.py )."""

    @staticmethod
    def prometheus_escape(v: str) -> str:
        """A label value, escaped."""
        return v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

    def prometheus_exporter(self) -> None:
        """
        Print Prometheus metrics: each check's ( e.g. gap counts per bucket and kind ),
        bucket scan states, the last completion time, and active hosts / processes.
        """
        self.require_results()

        # Bucket state is spread across shard_count sync objects; load the real count.
        sync_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
        if isinstance(sync_header, dict) and "shard_count" in sync_header:
            self.shard_count = sync_header["shard_count"]
        else:
            logger.error("Primary sync object %s has no valid shard_count, bucket state may be incomplete.", self.SYNC_OBJECT_NAME)

        newest = 0
        running_hosts = self.get_other_running_hosts()
        bucket_state = self.get_buckets_state()

        for bucket_name in list(self.read_gap_header(cache = True)):
            results = self.read_gap_results(bucket_name, cache=True)
            for object_data in results.values():
                newest = max(newest, object_data['epoch'])
            for check in self.checks:
                check.metrics_collect(bucket_name, results)

        out = []
        for check in self.checks:
            out += check.metrics_lines()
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
