"""
The scanner: CephGapScanner, one process's scan of the buckets ( each bucket's,
or index shard's, a BucketScan: see scan/bucket.py ).
"""

import threading
from collections import defaultdict
from typing import List, Dict, Optional

from ..ceph.connection import CephClusterConnection
from ..checks import Check, new_checks
from ..listing.index_shard import IndexShardLister
from ..reports.gap_list import GapListMixin
from ..reports.prometheus import PrometheusMixin
from ..reports.report import ReportMixin
from .bucket import BucketLifecycleMixin, BucketScan
from .inflight import InflightTracker, ScanProgress
from .scheduler import SchedulerMixin
from .shards import ShardRunMixin
from ..state.coordination import CoordinationMixin
from ..state.store import StateStoreMixin


class CephGapScanner(BucketLifecycleMixin, ShardRunMixin, SchedulerMixin,
                     StateStoreMixin, CoordinationMixin, GapListMixin, ReportMixin, PrometheusMixin):
    """
    A class to handle scanning and validating data consistency between the RADOS Gateway bucket index
    and the backing data pools.  What it checks of each bucket's objects are its checks
    ( see checks/base.py ): that every RADOS object RGW's manifests name exists ( gaps ),
    and with --check-repeat that the data isn't repeated ( issue #16 ).

    Args:
        localceph (CephClusterConnection): The cluster
        checks (List[Check]): The checks, configured ( see Check.configure ); default:
            each check as it is before configure ( the gap check only )
    """
    # Its methods are in the mixins, by job: see each module

    def __init__(self, localceph: CephClusterConnection, checks: Optional[List[Check]] = None) -> None:
        self.checks: List[Check] = new_checks() if checks is None else list(checks)
        for check in self.checks:
            check.bind(self)
        self.current_scan: Optional[BucketScan] = None   # The current bucket's scan, for the heartbeat's counts
        self.ceph = localceph
        self.gap_header_data = None
        self.json = False
        self.match = ""
        self.max_age = 7 * 86400
        self.max_inflight = 15000
        self.processed_bucket_count = 0
        self.shard_count = 1
        self.total_bucket_count = 0

        self.startup_lock_renewed = None        # Last renewal time while held, else None

        # Last reported progress, re-published by the heartbeat thread
        self.current_bucket = ''
        self.current_rados_obj_count = 0
        self.current_qsize = 0
        self.current_op_queue = None
        self.current_bucket_start = 0.0
        self.current_rate = 0.0        # RADOS objects/s submitted during the last heartbeat interval
        self.rate_last_time = 0.0      # Time and count at the previous heartbeat, for the rate
        self.rate_last_count = 0
        self.held_locks: Dict[str, bool] = {}   # Lock objects held ( value: shared ), renewed by the heartbeat
        self.tracker: Optional[InflightTracker] = None   # Process-wide limit on stats in flight ( max_inflight )
        self.active_scans: List[ScanProgress] = []     # Scans in progress ( several with --shard-jobs ), for the heartbeat
        self.finished_count = 0           # RADOS objects of this bucket's finished scans ( index shards ), for the rate
        self.run_counts: Dict[str, int] = defaultdict(int)   # What became of each bucket, for the run summary
        self.per_shard_min: Optional[int] = None   # --per-shard: scan buckets with at least this many index shards by shard
        self.shard_jobs = 4               # --shard-jobs: index shards scanned at once
        self.shard_threads = IndexShardLister.THREADS
        self.sync_state_lock = threading.Lock()
        self.heartbeat_stop = threading.Event()
        self.heartbeat_thread = None

    def check(self, name: str) -> Check:
        """The check of that name."""
        for check in self.checks:
            if check.name == name:
                return check
        raise KeyError(name)

    def __enter__(self):
        """
        Called when entering the 'with' block.

        Returns:
            CephGapScanner: The instance itself for use in 'with' statements
        """
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """
        Called when exiting the 'with' block.

        Calls function to remove the sync state for this process from the cluster.

        Args:
            exc_type: Exception type (if any)
            exc_val: Exception value (if any)
            exc_tb: Exception traceback (if any)
        """
        # Stop the heartbeat first, or it could re-add our key after it is removed.
        self.stop_heartbeat()
        self.rm_sync_state()
