"""
The scanner: CephGapScanner, one process's scan of the buckets, and IndexShardScan,
the scan of one index shard.
"""

import json
import threading
from collections import defaultdict
from typing import List, Dict, Optional, Tuple

from ..ceph.connection import CephClusterConnection
from ..checks.gaps import GapCheckMixin
from ..checks.repeat.scan import RepeatScanMixin
from ..listing.index_shard import IndexShardLister
from ..reports.gap_list import GapListMixin
from ..reports.prometheus import PrometheusMixin
from ..reports.report import ReportMixin
from .bucket import BucketScanMixin
from .inflight import InflightTracker, ScanProgress
from .scheduler import SchedulerMixin
from .shards import ShardRunMixin
from ..state.coordination import CoordinationMixin
from ..state.store import StateStoreMixin


class CephGapScanner(BucketScanMixin, GapCheckMixin, RepeatScanMixin, ShardRunMixin, SchedulerMixin,
                     StateStoreMixin, CoordinationMixin, GapListMixin, ReportMixin, PrometheusMixin):
    """
    A class to handle scanning and validating data consistency between the RADOS Gateway bucket index
    and the backing data pools.  Specifically, it checks that all RADOS objects referenced in the
    bucket index exist in RADOS.
    """
    # Its methods are in the mixins, by job: see each module

    def __init__(self, localceph: CephClusterConnection) -> None:
        self.bucket_gap_count = 0
        self.bucket_gap_results_obj_count = 0
        self.bucket_object_count = 0
        self.bucket_objects_processed = 0
        self.bucket_objects_with_gaps = 0
        self.bucket_gap_objects = set()
        self.bucket_repeat_count = 0       # S3 objects with repeated data ( see RepeatChecker )
        self.bucket_repeat_checked = 0     # S3 objects whose data was checked for it
        self.bucket_repeat_unchecked = 0   # S3 objects whose data could not be read
        self.results_lock = threading.RLock()   # The resolver records gaps, RepeatChecker workers repeated data
        self.repeat_checker: Optional["RepeatChecker"] = None   # Set by --check-repeat
        self.bucket_stat_errors = 0
        self.suspect_gaps: List[Tuple[str, str]] = []   # See check_aio_result
        self.do_gaps = True               # This bucket's scan records gaps ( see bucket_scan_plan )
        self.do_repeat = True             # ... and, with --check-repeat, checks for repeated data
        self.run_counts: Dict[str, int] = defaultdict(int)   # What became of each bucket, for the run summary
        self.ceph = localceph
        self.gap_header_data = None
        self.json = False
        self.match = ""
        self.max_age = 7 * 86400
        self.max_inflight = 15000
        self.processed_bucket_count = 0
        self.results = {}
        self.results_size = len(json.dumps(self.results))  # Serialized size of self.results, kept up to date
        self.shard_count = 1
        self.total_bucket_count = 0

        self.startup_lock_renewed = None        # Last renewal time while held, else None

        # Repeated data checks / repairs ( see RepeatedDataRepairer ): with -x, run by
        # generate_gap_list; while scanning, by a thread fed one batch per bucket.
        self.repairer = None
        self.repair_queue = None
        self.repair_thread = None
        self.repair_pending = []            # This bucket's repeated data objects, queued when its scan ends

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
        self.owner = self                 # The process's scanner: an index shard scan's parent ( see IndexShardScan )
        self.tracker: Optional[InflightTracker] = None   # Process-wide limit on stats in flight ( max_inflight )
        self.active_scans: List[ScanProgress] = []     # Scans in progress ( several with --shard-jobs ), for the heartbeat
        self.finished_count = 0           # RADOS objects of this bucket's finished scans ( index shards ), for the rate
        self.false_gap_checks = True      # 'bucket radoslist' lists RADOS objects that never exist ( see false_gap_suspect )
        self.do_gaps = True               # This bucket's scan records gaps ( see bucket_scan_plan )
        self.do_repeat = True             # ... and, with --check-repeat, checks for repeated data
        self.run_counts: Dict[str, int] = defaultdict(int)   # What became of each bucket, for the run summary
        self.per_shard_min: Optional[int] = None   # --per-shard: scan buckets with at least this many index shards by shard
        self.shard_jobs = 4               # --shard-jobs: index shards scanned at once
        self.shard_threads = IndexShardLister.THREADS
        self.sync_state_lock = threading.Lock()
        self.heartbeat_stop = threading.Event()
        self.heartbeat_thread = None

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


class IndexShardScan(CephGapScanner):
    """
    The scan of one bucket index shard, run on a thread of its own by its process's
    scanner ( the parent, see process_bucket_shards ).  It has its own results and
    counts, stored with the shard ( results.<bucket>:<run>/<shard>.<n>, and its key
    in shard-state.<bucket> ); it shares the parent's connection, stat limit,
    repeated data checker and repair thread.
    """
    def __init__(self, parent: CephGapScanner, bucket: str, run_id: str, shard: int) -> None:
        super().__init__(parent.ceph)
        self.owner = parent
        for attr in ("match", "max_inflight", "repeat_checker", "json", "max_age", "repair_queue", "do_gaps", "do_repeat"):
            setattr(self, attr, getattr(parent, attr))
        self.false_gap_checks = False   # The listing has no false gaps
        self.bucket = bucket
        self.run_id = run_id
        self.shard = shard
        self.state: Dict = {}

    def results_object_name(self, bucket_name: str, idx: int) -> str:
        return f"{self.RESULTS_OBJECT_NAME}.{bucket_name}:{self.run_id}/{self.shard}.{idx}"

    def record_results_count(self, bucket_name: str, bucket_statistics: Dict) -> None:
        self.state["results_obj_count"] = bucket_statistics["results_obj_count"]
        self.owner.write_shard_state(bucket_name, self.run_id, self.shard, self.state)
