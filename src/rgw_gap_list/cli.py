"""
rgw-gap-list's scanner, reports and command line ( see the package docstring ).
"""

import argparse
import contextlib
import errno
import hashlib
import io
import json
import logging
import os
import queue
import random
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import Iterable, Iterator, List, Dict, Optional, Tuple, Union
import rados

from .ceph.connection import CephClusterConnection
from .ceph.names import BUCKET_NAME_RE, head_locator, is_head_object, split_object_key
from .ceph.radosgw_admin import BI_LIST_LIMIT, BucketListError, bi_list_max_entries
from .checks.repeat.checker import RepeatChecker
from .checks.repeat.repairer import RepeatedDataRepairer, format_repeat_check
from .listing.index_shard import IndexShardLister
from .listing.radoslist import RADOSLIST_FS, iter_radoslist
from .scan.inflight import InflightTracker, ScanProgress
from .util import LOG_LEVELS, STOP, logger, parse_size, signal_handler, text_line


DEFAULT_POOLS = 'default.rgw.buckets.data default.rgw.buckets.non-ec'


class CephGapScanner:
    """
    A class to handle scanning and validating data consistency between the RADOS Gateway bucket index
    and the backing data pools.  Specifically, it checks that all RADOS objects referenced in the
    bucket index exist in RADOS.
    """
    MYPID = os.getpid()
    MYHOST = os.uname().nodename

    BUCKET_LIST_COMMAND = ["radosgw-admin", "bucket", "list"]
    BUCKET_LIST_READ_SIZE = 65536   # Characters read from 'bucket list' at a time
    BUCKET_RADOSLIST_COMMAND = ['radosgw-admin', 'bucket', 'radoslist', b'--rgw-obj-fs=' + RADOSLIST_FS]
    BUCKET_STATS_COMMAND = ['radosgw-admin', 'bucket', 'stats']
    RESULTS_OBJECT_NAME = "results"
    SYNC_OBJECT_NAME = "sync"
    STAT_RETRIES = 3          # Retries for stat errors other than ENOENT
    STAT_RETRY_DELAY = 1.0    # Seconds, multiplied by the attempt number
    FLAG_DELETE_MARKER = 0x4  # RGW_BUCKET_DIRENT_FLAG_DELETE_MARKER, in a bucket index entry's flags
    HEARTBEAT_INTERVAL = 10   # Seconds between sync state refreshes / status logs while scanning
    HEARTBEAT_STALE_SECONDS = 120  # A process not seen for this long is considered dead
    LOCK_OBJECT_PREFIX = "lock."   # Per-bucket scan lock objects: lock.<bucket>
    CHECKS_OBJECT_PREFIX = "repeat-checks."   # Repeated data checks / repairs: omap of repeat-checks.<bucket>, keyed by object
    LEGACY_CHECKS_OBJECT_PREFIX = "checks."   # Checks stored by 5.7 / 5.8: ignored, removed with the results
    LOCK_NAME = "rgw-gap-list-scan"
    # Bucket sync state format.  2: the gap scan ( end_time ) and the repeated data
    # check ( repeat_scan_time, 0 = never ) are scheduled on their own.
    META_VERSION = 2
    SHARD_STATE_PREFIX = "shard-state."   # Index shard scan runs: omap of shard-state.<bucket> ( see process_bucket_shards )
    SHARD_LOCK_PREFIX = "lock-shard."     # lock-shard.<bucket>:<shard> per index shard; lock-shard.<bucket>:run for run changes
    STARTUP_LOCK_OBJECT = "sync-init"  # Serializes sync object setup / reset / deletion
    STARTUP_LOCK_SECONDS = 120         # Expiry if the holder dies; renewed during long setups
    STARTUP_LOCK_RENEW_EVERY = 30      # Seconds between renewals while holding it
    STARTUP_LOCK_MAX_WAIT = 600        # Give up waiting for another process's setup after this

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

    def start_heartbeat(self) -> None:
        """
        Start a thread that refreshes this process's sync state every
        HEARTBEAT_INTERVAL seconds, so liveness does not depend on scan progress
        (slow stats, long 'bucket stats' calls, or '-m' skipping most objects).
        """
        if self.heartbeat_thread is not None:
            return
        self.heartbeat_stop.clear()
        self.heartbeat_thread = threading.Thread(target=self.heartbeat_func, daemon=True)
        self.heartbeat_thread.start()

    def stop_heartbeat(self) -> None:
        """
        Stop the heartbeat thread, if running.
        """
        if self.heartbeat_thread is None:
            return
        self.heartbeat_stop.set()
        self.heartbeat_thread.join()
        self.heartbeat_thread = None

    def bucket_lock_object(self, bucket_name: str) -> str:
        """
        Name of the RADOS object holding a bucket's scan lock.
        """
        return f"{self.LOCK_OBJECT_PREFIX}{bucket_name}"

    def acquire_bucket_lock(self, bucket_name: str, shared: bool = False) -> bool:
        """
        Atomically claim a bucket for scanning with a RADOS lock.  The lock expires
        after HEARTBEAT_STALE_SECONDS unless renewed by the heartbeat, so a crashed
        process cannot hold a bucket forever.

        A 'bucket radoslist' scan takes it exclusive.  Index shard scans take it
        shared ( other processes scan other shards of the bucket at the same time,
        each shard claimed with its own lock ), so the two kinds of scan never run
        on one bucket at once.

        Args:
            bucket_name (str): Name of the bucket
            shared (bool): Take it shared, for an index shard scan

        Returns:
            bool: True if this process now holds the lock
        """
        return self.acquire_lock(self.bucket_lock_object(bucket_name), shared)

    def release_bucket_lock(self, bucket_name: str) -> None:
        """
        Release a bucket's scan lock ( see release_lock ).

        Args:
            bucket_name (str): Name of the bucket
        """
        self.release_lock(self.bucket_lock_object(bucket_name))

    def acquire_lock(self, lock_object: str, shared: bool = False) -> bool:
        """Take a scan lock, renewed by the heartbeat until released.  True if now held."""
        with self.sync_state_lock:
            if not self.ceph.lock_syncpool_object(lock_object, self.LOCK_NAME, f"{self.MYHOST}.{self.MYPID}",
                                                  self.HEARTBEAT_STALE_SECONDS, shared=shared):
                return False
            self.held_locks[lock_object] = shared
        return True

    def release_lock(self, lock_object: str) -> None:
        """
        Release a scan lock taken by acquire_lock.

        An exclusive lock is released by removing its lock object while the lock is
        held (re-confirmed by a renew), never unlocked first: an unlock followed by a
        remove would let another process take the lock in between and then have its
        lock object deleted.  A shared lock is unlocked ( others may hold it ); its
        object is then removed only if an exclusive lock on it can be had, i.e. no
        one else holds it.
        """
        with self.sync_state_lock:
            # Stop heartbeat renewals before the object goes away, or a renew could re-create it.
            shared = self.held_locks.pop(lock_object, False)
            if not shared:
                self.release_lock_object(lock_object, self.HEARTBEAT_STALE_SECONDS)
                return
            cookie = f"{self.MYHOST}.{self.MYPID}"
            try:
                self.ceph.unlock_syncpool_object(lock_object, self.LOCK_NAME, cookie)
                if self.ceph.lock_syncpool_object(lock_object, self.LOCK_NAME, cookie, self.HEARTBEAT_STALE_SECONDS):
                    self.ceph.remove_syncpool_object(lock_object)
            except Exception as e:  # pylint: disable=broad-except
                logger.warning("Failed to release lock %s (it will expire in %is): %s", lock_object,
                               self.HEARTBEAT_STALE_SECONDS, e)

    def release_lock_object(self, lock_object: str, duration: int) -> None:
        """
        Release a lock held by this process by removing its lock object.

        The object is removed while the lock is held (re-confirmed by a renew), never
        unlocked first: an unlock followed by a remove would let another process take
        the lock in between and then have its lock object deleted.

        Args:
            lock_object (str): The lock object
            duration (int): The lock's duration, used for the renew
        """
        try:
            if self.ceph.lock_syncpool_object(lock_object, self.LOCK_NAME, f"{self.MYHOST}.{self.MYPID}",
                                              duration, renew=True):
                self.ceph.remove_syncpool_object(lock_object)
            else:
                logger.warning("Lock on %s was taken over by another process; leaving it in place.", lock_object)
        except Exception as e:  # pylint: disable=broad-except
            logger.warning("Failed to release lock %s (it will expire in %is): %s", lock_object, duration, e)

    @contextlib.contextmanager
    def startup_lock(self):
        """
        Hold the cluster-wide startup lock for the duration of a 'with' block.

        Creating, resizing (reset) and deleting the sync objects all happen under this
        lock, so processes started at the same moment cannot race each other: e.g. two
        processes writing the sync header with different shard counts, or one process
        resetting the sync objects while another is setting them up.  Other processes
        wait their turn; the lock expires after STARTUP_LOCK_SECONDS if its holder dies.
        """
        cookie = f"{self.MYHOST}.{self.MYPID}"
        started = time.time()
        next_log = started
        while not self.ceph.lock_syncpool_object(self.STARTUP_LOCK_OBJECT, self.LOCK_NAME, cookie, self.STARTUP_LOCK_SECONDS):
            now = time.time()
            if now - started > self.STARTUP_LOCK_MAX_WAIT:
                logger.critical("Timed out after %is waiting for the startup lock (%s) held by another process.  Exiting.",
                                self.STARTUP_LOCK_MAX_WAIT, self.STARTUP_LOCK_OBJECT)
                sys.exit(1)
            if now >= next_log:
                logger.info("Waiting for another process to finish setting up sync objects (lock %s)...", self.STARTUP_LOCK_OBJECT)
                next_log = now + 30
            time.sleep(random.uniform(0.1, 0.5))  # Jitter so simultaneous starters don't retry in lockstep

        logger.debug("Acquired startup lock %s after %.3fs", self.STARTUP_LOCK_OBJECT, time.time() - started)
        self.startup_lock_renewed = time.time()
        try:
            yield
        finally:
            self.startup_lock_renewed = None
            self.release_lock_object(self.STARTUP_LOCK_OBJECT, self.STARTUP_LOCK_SECONDS)

    def renew_startup_lock(self) -> None:
        """
        Renew the startup lock if held and due, so a long setup (many shards) does not
        outlive its expiry.  Cheap to call from loops.
        """
        if self.startup_lock_renewed is None or time.time() - self.startup_lock_renewed < self.STARTUP_LOCK_RENEW_EVERY:
            return
        if not self.ceph.lock_syncpool_object(self.STARTUP_LOCK_OBJECT, self.LOCK_NAME, f"{self.MYHOST}.{self.MYPID}",
                                              self.STARTUP_LOCK_SECONDS, renew=True):
            logger.critical("Lost the startup lock %s to another process during setup.  Exiting.", self.STARTUP_LOCK_OBJECT)
            sys.exit(1)
        self.startup_lock_renewed = time.time()

    def heartbeat_func(self) -> None:
        """
        Heartbeat thread body: re-publish the last known progress with a fresh epoch.
        """
        while not self.heartbeat_stop.wait(self.HEARTBEAT_INTERVAL):
            try:
                with self.sync_state_lock:
                    if self.active_scans:
                        now = time.time()
                        count = self.current_rados_obj_count = self.scanned_count()
                        interval = now - self.rate_last_time
                        self.current_rate = (count - self.rate_last_count) / interval if interval > 0 else 0.0
                        self.rate_last_time, self.rate_last_count = now, count
                        self.current_qsize = self.tracker.qsize() if self.tracker is not None else 0
                        self.output_status(self.status_label(), count, now - self.current_bucket_start,
                                           self.current_qsize, self.current_rate, interval)
                    self.write_sync_state()
                    for lock_object, shared in list(self.held_locks.items()):
                        if not self.ceph.lock_syncpool_object(lock_object, self.LOCK_NAME, f"{self.MYHOST}.{self.MYPID}",
                                                              self.HEARTBEAT_STALE_SECONDS, renew=True, shared=shared):
                            logger.error("Lost the scan lock on %s to another process.", lock_object)
            except Exception as e:  # pylint: disable=broad-except
                logger.warning("Heartbeat failed to update sync state or renew lock: %s", e)

    def register_scan(self, progress: "ScanProgress") -> InflightTracker:
        """
        A scan ( a bucket, or one of its index shards ) starts: report its progress in
        the heartbeat.  Returns the process-wide stat tracker, which limits the stats
        in flight across parallel scans.
        """
        with self.sync_state_lock:
            if self.tracker is None:
                self.tracker = InflightTracker(self.max_inflight)
            if not self.active_scans:
                self.current_bucket_start = progress.start
                self.finished_count = 0
                self.rate_last_time, self.rate_last_count, self.current_rate = progress.start, 0, 0.0  # Rate restarts per bucket
            self.active_scans.append(progress)
            self.current_op_queue = self.tracker  # Lets the heartbeat report progress and the in-flight count
            return self.tracker

    def unregister_scan(self, progress: "ScanProgress") -> None:
        """A scan registered by register_scan has ended."""
        with self.sync_state_lock:
            self.active_scans.remove(progress)
            self.finished_count += progress.count
            if not self.active_scans:
                self.current_op_queue = None
                self.current_rate = 0.0  # Not scanning: don't keep reporting the last bucket's rate

    def scanned_count(self) -> int:
        """RADOS objects submitted for the current bucket by this process.  Callers hold sync_state_lock."""
        return self.finished_count + sum(p.count for p in self.active_scans)

    def status_label(self) -> str:
        """What the process is scanning, for status lines.  Callers hold sync_state_lock."""
        shards = sorted(p.shard for p in self.active_scans if p.shard is not None)
        return f"{self.current_bucket} ( index shard{'s' if len(shards) > 1 else ''} {', '.join(map(str, shards))} )" \
            if shards else self.current_bucket

    def hash_bucket_name(self,bucket_name: str) -> int:
        """
        Calculate the hash of a bucket name for shard assignment.

        Args:
            bucket_name (str): Name of the bucket

        Returns:
            int: Hash value modulo shard count
        """
        digest = hashlib.sha256(bucket_name.encode("utf-8")).digest()
        return int.from_bytes(digest,byteorder="big") % self.shard_count

    def populate_sync_objects(self, shard_count: int = 1, bucket_count: int = 0) -> None:
        """
        Initialize synchronization objects in the cluster.

        Args:
            shard_count (int): Number of shards to use for bucket distribution
            bucket_count (int): Total count of buckets to process
        """
        self.shard_count=shard_count
        if not self.ceph.stat_syncpool_object(self.RESULTS_OBJECT_NAME):
            self.ceph.write_syncpool_object_data(self.RESULTS_OBJECT_NAME,"")

        if self.ceph.stat_syncpool_object(self.SYNC_OBJECT_NAME):
            logger.debug("Found primary sync object: %s", self.SYNC_OBJECT_NAME)
            self.touch_sync_state('', 0)
            bucket_metadata_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
            running_hosts = self.get_other_running_hosts()
            logger.debug("Request %i shards, existing %i", shard_count, bucket_metadata_header["shard_count"])
            if shard_count <= ( bucket_metadata_header["shard_count"] * 1.5 ) or running_hosts:
                shard_count = self.shard_count = bucket_metadata_header["shard_count"]
            else:
                logger.info("No running hosts, and shard count is too low: resharding sync objects from %i to %i shards.",
                            bucket_metadata_header["shard_count"], shard_count)
                self.reshard_sync_objects(bucket_metadata_header, shard_count, bucket_count)
        else:
            logger.info("Populating sync objects...")
            logger.debug("Creating primary sync object: %s", self.SYNC_OBJECT_NAME)
            sync_data = { "bucket_count": bucket_count, "shard_count": shard_count, "epoch": round(time.time(),3) }
            self.ceph.write_syncpool_object_data(self.SYNC_OBJECT_NAME,json.dumps(sync_data).encode("utf-8"))
            self.touch_sync_state('', 0)

        for i in range(shard_count):
            self.renew_startup_lock()
            if self.ceph.stat_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}"):
                logger.debug("Found sync object: %s.%i", self.SYNC_OBJECT_NAME, i)
            else:
                logger.debug("Creating sync object: %s.%i", self.SYNC_OBJECT_NAME, i)
                self.ceph.write_syncpool_object_data(f"{self.SYNC_OBJECT_NAME}.{i}",'')

        logger.info("Finished populating sync objects...")

    def reshard_sync_objects(self, header: Dict, new_shard_count: int, bucket_count: int) -> None:
        """
        Grow the number of sync shards, moving each bucket's scan state to its new
        shard rather than discarding it (which would force every bucket to be
        rescanned).  Must be called under the startup lock with no other processes
        running.

        Shards are processed one at a time, so memory use is bounded by one shard.
        Each entry is written to its new shard before it is removed from the old one,
        and the header's shard count is updated last: if this is interrupted, a moved
        bucket is at worst looked up in its old shard, not found, and rescanned.

        Args:
            header (Dict): The current sync header
            new_shard_count (int): The new number of shards
            bucket_count (int): Total count of buckets, recorded in the header
        """
        old_shard_count = header["shard_count"]
        self.shard_count = new_shard_count   # hash_bucket_name() now maps to the new shards

        for i in range(new_shard_count):
            self.renew_startup_lock()
            if not self.ceph.stat_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}"):
                self.ceph.write_syncpool_object_data(f"{self.SYNC_OBJECT_NAME}.{i}", '')

        moved = 0
        for i in range(old_shard_count):
            self.renew_startup_lock()
            old_shard = f"{self.SYNC_OBJECT_NAME}.{i}"
            by_target: Dict[int, Dict[str, Dict]] = {}
            for bucket_name, state in self.ceph.read_syncpool_omap_vals(old_shard).items():
                target = self.hash_bucket_name(bucket_name)
                if target != i:
                    by_target.setdefault(target, {})[bucket_name] = state
            for target, entries in by_target.items():
                self.ceph.write_syncpool_omap_multi(f"{self.SYNC_OBJECT_NAME}.{target}", entries)
                self.ceph.remove_syncpool_omap_keys(old_shard, list(entries))
                moved += len(entries)

        header = dict(header, shard_count=new_shard_count, bucket_count=bucket_count)
        self.ceph.write_syncpool_object_data(self.SYNC_OBJECT_NAME, json.dumps(header))
        logger.info("Resharded sync objects to %i shards, moved %i bucket state entries.", new_shard_count, moved)

    def touch_sync_state(self, bucket_name: str = '', rados_obj_count: int = 0, qsize: int = 0) -> None:
        """
        Update the synchronization state for this process.

        Args:
            bucket_name (str): Name of the current bucket being processed
            rados_obj_count (int): Count of RADOS objects processed
            qsize (int): The number of RADOS stat calls in queue
        """
        with self.sync_state_lock:
            self.current_bucket = bucket_name
            self.current_rados_obj_count = rados_obj_count
            self.current_qsize = qsize
            self.write_sync_state()

    def write_sync_state(self) -> None:
        """
        Write this process's sync state from the current_* progress values.
        Callers must hold sync_state_lock.
        """
        sync_state = { "epoch": round(time.time(),3), "current_bucket": self.current_bucket, "bucket_object_count": self.bucket_object_count,
                        "bucket_objects_processed": self.bucket_objects_processed, "rados_obj_count": self.current_rados_obj_count,
                        "bucket_objects_with_gaps": self.bucket_objects_with_gaps, "gap_count": self.bucket_gap_count,
                        "bucket_counter": self.processed_bucket_count, "queue_size": self.current_qsize,
                        "objects_per_sec": round(self.current_rate, 1),
                        "total_buckets": self.total_bucket_count, "bucket_gap_results_obj_count": self.bucket_gap_results_obj_count,
                        "current_shards": sorted(p.shard for p in self.active_scans if p.shard is not None) }
        self.ceph.write_syncpool_omap(self.SYNC_OBJECT_NAME, f"{self.MYHOST}.{self.MYPID}" , json.dumps(sync_state))

    def rm_sync_state(self) -> None:
        """
        Remove the synchronization state for this process from the cluster.
        """
        self.ceph.remove_syncpool_omap_keys(self.SYNC_OBJECT_NAME, [ f"{self.MYHOST}.{self.MYPID}" ])

    def delete_sync_objects(self) -> None:
        """
        Delete all synchronization objects from the cluster.

        This method removes both primary and shard-level sync objects.
        """
        running_hosts = self.get_other_running_hosts()
        if len(running_hosts) > 0:
            logger.critical("There are active running processes. Exiting!")
            sys.exit(1)

        logger.critical("Deleting sync objects...")
        if self.ceph.stat_syncpool_object(self.SYNC_OBJECT_NAME):
            sync_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
            if isinstance(sync_header, dict) and "shard_count" in sync_header:
                self.shard_count = sync_header["shard_count"]
            else:
                logger.error("Primary sync object %s has no valid shard_count, deleting shards up to %i.", self.SYNC_OBJECT_NAME, self.shard_count)
            logger.info("Deleting primary sync object: %s", self.SYNC_OBJECT_NAME)
            self.ceph.remove_syncpool_object(self.SYNC_OBJECT_NAME)

        for i in range(self.shard_count):
            self.renew_startup_lock()
            if self.ceph.stat_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}"):
                logger.info("Deleting sync object: %s.%i", self.SYNC_OBJECT_NAME, i)
                self.ceph.remove_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}")

        # Lock objects are normally removed when a scan ends; only crashed processes leave them.
        for lock_object in self.ceph.list_syncpool_objects(self.LOCK_OBJECT_PREFIX) + \
                           self.ceph.list_syncpool_objects(self.SHARD_LOCK_PREFIX):
            logger.info("Deleting leftover lock object: %s", lock_object)
            self.ceph.remove_syncpool_object(lock_object)

        logger.critical("Finished deleting sync objects.")

    def delete_gap_objects(self, bucket_list: list = None, keep_checks: bool = False) -> None:
        """
        Delete gap result objects for specified buckets.

        Args:
            bucket_list (list, optional): List of bucket names to delete results for.
                                          If None or empty, deletes all gap results.
            keep_checks (bool): Keep the buckets' repeated data checks ( their
                                repeated data is carried over, see start_bucket )
        """
        remove_all = False
        if not isinstance(bucket_list, List):
            bucket_list = []
            remove_all = True

        running_hosts = self.get_other_running_hosts()
        if len(running_hosts) and remove_all:
            logger.critical("There are active running processes. Exiting!")
            sys.exit(1)

        if remove_all:
            # List the namespace rather than trusting the header, so results objects of
            # buckets missing from it (e.g. after a failed write) are removed too.
            logger.critical("Deleting gap results object(s)...")
            for results_object in self.ceph.list_syncpool_objects(f"{self.RESULTS_OBJECT_NAME}.") + \
                                  self.ceph.list_syncpool_objects(self.SHARD_STATE_PREFIX) + \
                                  self.ceph.list_syncpool_objects(self.CHECKS_OBJECT_PREFIX) + \
                                  self.ceph.list_syncpool_objects(self.LEGACY_CHECKS_OBJECT_PREFIX):
                logger.info("Deleting results object: %s", results_object)
                self.ceph.remove_syncpool_object(results_object)
        else:
            logger.debug("Deleting prior gap results for bucket(s) %s", bucket_list)
            header = self.ceph.read_syncpool_omap_vals_by_keys(self.RESULTS_OBJECT_NAME, tuple(bucket_list))
            for bucket_name in bucket_list:
                # Delete every object the header knows of, even if one in the middle is
                # missing, then anything beyond that count (left by a failed write).
                known = 0
                if isinstance(header.get(bucket_name), dict):
                    known = int(header[bucket_name].get("results_obj_count", 0))
                idx = 0
                while True:
                    idx += 1
                    results_object = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{idx}"
                    if self.ceph.stat_syncpool_object(results_object):
                        logger.info("Results object found, deleting: %s", results_object)
                        self.ceph.remove_syncpool_object(results_object)
                    elif idx > known:
                        break
                # Index shard runs: every run's results ( a run's shards may still be
                # writing theirs after a new run started; see scan_index_shard ) and state
                shard_prefix = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}:"
                if self.ceph.stat_syncpool_object(self.shard_state_object(bucket_name)) or \
                        (isinstance(header.get(bucket_name), dict) and header[bucket_name].get("shard_run")):
                    for results_object in self.ceph.list_syncpool_objects(shard_prefix):
                        logger.info("Results object found, deleting: %s", results_object)
                        self.ceph.remove_syncpool_object(results_object)
                    self.ceph.remove_syncpool_object(self.shard_state_object(bucket_name))
                # The repeated data checks ( and 5.7 / 5.8 checks ) belong to these results
                for prefix in () if keep_checks else (self.CHECKS_OBJECT_PREFIX, self.LEGACY_CHECKS_OBJECT_PREFIX):
                    checks_object = f"{prefix}{bucket_name}"
                    if self.ceph.stat_syncpool_object(checks_object):
                        logger.info("Deleting checks object: %s", checks_object)
                        self.ceph.remove_syncpool_object(checks_object)

        if remove_all:
            if self.ceph.stat_syncpool_object(self.RESULTS_OBJECT_NAME):
                logger.info("Deleting primary results object: %s", self.RESULTS_OBJECT_NAME)
                self.ceph.remove_syncpool_object(self.RESULTS_OBJECT_NAME)
        else:
            logger.info("Deleting bucket keys from %s", self.RESULTS_OBJECT_NAME)
            self.ceph.remove_syncpool_omap_keys(self.RESULTS_OBJECT_NAME,bucket_list)

    def add_result_entry(self, bucket_name: str = '', object_name: str = '', rados_object: str = '') -> None:
        """
        Add a gap result entry to the results dictionary.

        Args:
            bucket_name (str): Name of the bucket being processed
            object_name (str): Name of the S3 object with gaps
            rados_object (str): Name of the missing RADOS object
        """
        if not self.do_gaps:
            return   # Only checking for repeated data: the stored gaps are kept ( see start_bucket )
        with self.results_lock:
            self._add_result_entry(bucket_name, object_name, rados_object)

    def _add_result_entry(self, bucket_name: str, object_name: str, rados_object: str,
                          epoch: Optional[float] = None) -> None:
        """add_result_entry, with results_lock held.  epoch: when it was found ( carried over results )."""
        logger.debug("Adding gap for s3://%s/%s :: %s", bucket_name, object_name, rados_object)
        if object_name not in self.bucket_gap_objects:
            # Tracked per bucket (not per results object), so an S3 object whose gaps
            # span a 4mb results object flush is only counted once.
            self.bucket_gap_objects.add(object_name)
            self.bucket_objects_with_gaps += 1
        # self.results_size tracks len(json.dumps(self.results)) exactly as entries are
        # added: re-serializing the results for every gap cost milliseconds per gap
        # once they grew toward 4mb, slowing scans of buckets with many gaps.
        # ( json.dumps output is ASCII, so its length is its size in bytes. )
        if object_name not in self.results:
            epoch = round(time.time(), 3) if epoch is None else epoch
            self.results_size += (2 if self.results else 0) + len(json.dumps(object_name)) + 2 \
                + len(json.dumps({"epoch": epoch, "missing_rados_objects": []}))
            self.results[object_name]={ "epoch": epoch, "missing_rados_objects": [ ] }
        missing = self.results[object_name]["missing_rados_objects"]
        self.results_size += (2 if missing else 0) + len(json.dumps(rados_object))
        missing.append(rados_object)
        self.bucket_gap_count += 1

        if self.results_size >= 1<<22: # 4mb
            self.write_result_object(bucket_name, False)

    def add_repeat_entry(self, bucket_name: str, object_name: str, repeated: Dict) -> None:
        """
        Record an S3 object whose data repeats its first block ( see RepeatChecker ):
        stored under "repeated_data" in the object's results entry, next to any
        missing objects.

        Args:
            bucket_name (str): Name of the bucket being processed
            object_name (str): Name of the S3 object, as 'bucket radoslist' lists it
            repeated (Dict): rados_object, size, period, etag, md5, and tails if any
        """
        with self.results_lock:
            self._add_repeat_entry(bucket_name, object_name, repeated)

    def _add_repeat_entry(self, bucket_name: str, object_name: str, repeated: Dict, epoch: Optional[float] = None,
                          new: bool = True) -> None:
        """add_repeat_entry, with results_lock held.  new=False: carried over ( not queued for repair again )."""
        logger.debug("Adding repeated data for s3://%s/%s :: %s", bucket_name, object_name, repeated)
        if object_name not in self.results:
            epoch = round(time.time(), 3) if epoch is None else epoch
            self.results_size += (2 if self.results else 0) + len(json.dumps(object_name)) + 2 \
                + len(json.dumps({"epoch": epoch, "missing_rados_objects": []}))
            self.results[object_name] = { "epoch": epoch, "missing_rados_objects": [ ] }
        entry = self.results[object_name]
        if "repeated_data" in entry:   # Not expected ( one per S3 object ), but keep the size exact
            self.results_size -= 2 + len(json.dumps("repeated_data")) + 2 + len(json.dumps(entry["repeated_data"]))
        # The entry's dict is never empty, so the new key adds ', "repeated_data": {...}'
        self.results_size += 2 + len(json.dumps("repeated_data")) + 2 + len(json.dumps(repeated))
        entry["repeated_data"] = repeated
        self.bucket_repeat_count += 1
        if self.repair_queue is not None and new:
            self.repair_pending.append((bucket_name, object_name, repeated))

        if self.results_size >= 1<<22: # 4mb
            self.write_result_object(bucket_name, False)

    def write_result_object(self, bucket_name: str = '', final: bool = False) -> None:
        """
        Write gap results to a result object in the cluster.

        Args:
            bucket_name (str): Name of the bucket being processed
            final (bool): Whether this is the final write for the bucket
        """
        with self.results_lock:
            self._write_result_object(bucket_name, final)

    def results_object_name(self, bucket_name: str, idx: int) -> str:
        """The name of a bucket's idx'th results object ( from 1 )."""
        return f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{idx}"

    def record_results_count(self, bucket_name: str, bucket_statistics: Dict) -> None:
        """Record a bucket's results objects and counts once one is written: in its results header."""
        self.ceph.write_syncpool_omap(self.RESULTS_OBJECT_NAME, bucket_name, json.dumps(bucket_statistics))

    def _write_result_object(self, bucket_name: str, final: bool) -> None:
        """write_result_object, with results_lock held."""
        if len(self.results):
            self.bucket_gap_results_obj_count += 1  # Increment first, so 0 means no objects in the bucket status omap.
            results_data = json.dumps(self.results)   # Serialized once for the size, the write and any error dump
            results_object = self.results_object_name(bucket_name, self.bucket_gap_results_obj_count)
            logger.info("Writing result object %s of %i bytes", results_object, len(results_data))
            if not self.ceph.stat_syncpool_object(results_object):
                self.ceph.write_syncpool_object_data(results_object,"")

            try:
                self.ceph.write_syncpool_object_data(results_object,results_data)
            except Exception as e:  # pylint: disable=broad-exception-caught  # any failure: dump results to the log
                logger.error("Failed to write results to %s: %s", results_object, e)
                logger.critical("Dumping result here due to failure to write %s: %s", results_object, results_data)
            else:
                bucket_statistics = { "results_obj_count": self.bucket_gap_results_obj_count, "gap_count": self.bucket_gap_count,
                                      "repeat_count": self.bucket_repeat_count, "latest_scan": round(time.time(),3) }
                self.record_results_count(bucket_name, bucket_statistics)

            self.results={}
            self.results_size = len(json.dumps(self.results))
            if final:
                self.bucket_gap_results_obj_count = 0
        else:
            self.bucket_gap_results_obj_count = 0

    def repeat_on(self) -> bool:
        """Whether this bucket's scan checks for repeated data."""
        return self.repeat_checker is not None and self.do_repeat

    def start_bucket(self, bucket_name, match: str = '') -> None:
        """
        Initialize processing for a bucket, for the checks set by do_gaps and
        do_repeat ( see bucket_scan_plan ).  The bucket's results are replaced, except
        those of a check this scan doesn't make: a gap scan alone keeps the stored
        repeated data ( and its checks ), a repeated data check alone the stored gaps.

        Args:
            bucket_name (str): Name of the bucket to process
            match (str): Prefix match filter for objects
        """
        old = self.get_bucket_meta(bucket_name) or {}
        self.upgrade_bucket_meta(old)
        keep = None
        if self.do_gaps and not self.repeat_on():
            keep = "repeated_data"
        elif self.repeat_on() and not self.do_gaps:
            keep = "missing_rados_objects"
        carried = self.read_kept_results(bucket_name, keep)
        self.delete_gap_objects([ bucket_name ], keep_checks=keep == "repeated_data")
        shardid = self.hash_bucket_name(bucket_name)
        now = round(time.time(), 3)
        if self.do_gaps:
            logger.debug("Setting bucket start metadata to sync shard %i", shardid)
            sync_metadata = { "hostname": self.MYHOST, "pid": self.MYPID, "bucket_object_count": self.bucket_object_count,
                             "bucket_objects_processed": self.bucket_objects_processed,
                             "bucket_objects_with_gaps": self.bucket_objects_with_gaps,
                             "rados_obj_count": 0, "gap_count": 0, "start_time": now,
                             "end_time": 0, "match": match }
            # The repeated data check's state stays: it is kept, or replaced below
            sync_metadata.update({k: v for k, v in old.items() if k.startswith("repeat_")})
            sync_metadata.setdefault("repeat_scan_time", 0)   # Never checked for repeated data
        else:
            sync_metadata = dict(old, hostname=self.MYHOST, pid=self.MYPID)
        if self.repeat_on():
            # Its results are being replaced: not checked until this check completes
            sync_metadata.update({"repeat_scan_time": 0, "repeat_start_time": now, "repeat_error": ""})
        sync_metadata["meta_version"] = self.META_VERSION
        self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{shardid}", bucket_name, json.dumps(sync_metadata))
        if carried:
            logger.info("Keeping the stored %s of %i S3 object(s) in %s", "gaps" if keep == "missing_rados_objects"
                        else "repeated data", len(carried), bucket_name)
            self.restore_results(bucket_name, carried)
        self.touch_sync_state(bucket_name,0)

    def read_kept_results(self, bucket_name: str, keep: Optional[str]) -> Dict[str, Dict]:
        """
        The stored results of a bucket to carry over: each S3 object's entry under
        keep ( "missing_rados_objects" or "repeated_data" ) and its epoch.
        """
        if keep is None:
            return {}
        kept = {}
        for object_name, entry in self.read_gap_results(bucket_name).items():
            if entry.get(keep):
                kept[object_name] = {"epoch": entry.get("epoch"), keep: entry[keep]}
        return kept

    def restore_results(self, bucket_name: str, carried: Dict[str, Dict]) -> None:
        """Add carried over results ( see read_kept_results ), counted as this scan's."""
        with self.results_lock:
            for object_name, entry in carried.items():
                for rados_object in entry.get("missing_rados_objects", []):
                    self._add_result_entry(bucket_name, object_name, rados_object, entry.get("epoch"))
                if "repeated_data" in entry:
                    self._add_repeat_entry(bucket_name, object_name, entry["repeated_data"], entry.get("epoch"), new=False)

    def upgrade_bucket_meta(self, meta: Dict) -> bool:
        """
        Bring a bucket's sync state up to META_VERSION ( in place ); True if it changed.
        Before 6.1 a scan's end_time was also its repeated data check's, if it made
        one ( it then stored repeat_period ).
        """
        if not meta or meta.get("meta_version", 1) >= self.META_VERSION:
            return False
        if "repeat_scan_time" not in meta:
            checked = "repeat_period" in meta and meta.get("end_time", 0)
            meta["repeat_scan_time"] = meta["end_time"] if checked else 0
            meta["repeat_match"] = meta.get("match", "") if checked else ""
        meta["meta_version"] = self.META_VERSION
        return True

    def upgrade_stored_meta(self, bucket_name: str) -> None:
        """Upgrade a bucket's stored sync state ( see upgrade_bucket_meta ), unless it is being scanned."""
        if not self.acquire_bucket_lock(bucket_name):
            return
        try:
            meta = self.get_bucket_meta(bucket_name)
            if meta and self.upgrade_bucket_meta(meta):
                self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{self.hash_bucket_name(bucket_name)}",
                                              bucket_name, json.dumps(meta))
                self.run_counts["metadata upgraded"] += 1
                logger.info("Bucket %s: sync state upgraded ( last repeated data check: %s )", bucket_name,
                            self.format_time(meta["repeat_scan_time"]) if meta["repeat_scan_time"] else "never")
        finally:
            self.release_bucket_lock(bucket_name)

    @staticmethod
    def format_time(epoch: float) -> str:
        """An epoch as local time."""
        return datetime.fromtimestamp(epoch).strftime('%Y-%m-%d %H:%M:%S')

    def get_bucket_meta(self, bucket_name: str) -> Union[Dict, bool]:
        """
        Retrieve metadata for a specific bucket from the sync pool.

        Args:
            bucket_name (str): Name of the bucket to retrieve metadata for

        Returns:
            Dict|bool: Bucket metadata if found, False otherwise
        """
        shardid = self.hash_bucket_name(bucket_name)
        logger.info("Getting bucket metadata from shard %i", shardid)
        omap_data = self.ceph.read_syncpool_omap_vals_by_keys(f"{self.SYNC_OBJECT_NAME}.{shardid}", ( bucket_name, ))
        results = list(omap_data)

        if results:
            rval = results[0]
            logger.debug("Found bucket metadata: %s", rval)
            return omap_data[rval]

        logger.debug("Bucket metadata not present.")
        return False

    def update_bucket(self, bucket_name: str, data: Dict = None) -> None:
        """
        Update the bucket metadata object with the provide K/V data provided.

        Args:
            bucket_name (str): Name of the bucket that was processed
            data (dict): KV data to add/update
        """
        shardid = self.hash_bucket_name(bucket_name)
        logger.info("Setting bucket end metadata for %s to sync shard %i", bucket_name, shardid)
        bucket_meta = self.get_bucket_meta(bucket_name)
        if bucket_meta:
            bucket_meta.update( data )
            logger.debug("Bucket meta: %s", bucket_meta)
            self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{shardid}", bucket_name, json.dumps(bucket_meta))
        else:
            logger.error("Bucket start metadata for %s is missing from shard %i", bucket_name, shardid)

    def end_bucket(self, bucket_name: str, rados_obj_count: int) -> None:
        """
        Mark the completion of processing a specified bucket.

        Args:
            bucket_name (str): Name of the bucket that was processed
            rados_obj_count (int): Count of RADOS objects processed
        """
        now = round(time.time(),3)
        update_data = {}
        if self.do_gaps:
            update_data = { "end_time": now, "gap_count": self.bucket_gap_count,
                            "bucket_object_count": self.bucket_object_count, "rados_obj_count": rados_obj_count,
                            "bucket_objects_processed": self.bucket_objects_processed,
                            "bucket_objects_with_gaps": self.bucket_objects_with_gaps }
        if self.repeat_on():
            update_data.update({ **self.repeat_stats(), "repeat_scan_time": now, "repeat_match": self.match,
                                 "repeat_error": "" })
        update_data["meta_version"] = self.META_VERSION
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        self.bucket_gap_count = 0
        self.reset_repeat_stats()

    def fail_bucket(self, bucket_name: str, rados_obj_count: int, error: str) -> None:
        """
        Mark a bucket scan as failed.  end_time stays 0, so the bucket is not
        reported as cleanly scanned and will be rescanned on the next run.

        Args:
            bucket_name (str): Name of the bucket that was processed
            rados_obj_count (int): Count of RADOS objects processed
            error (str): Description of the failure
        """
        logger.error("Scan of bucket %s failed: %s", bucket_name, error)
        self.run_counts["failed"] += 1
        now = round(time.time(),3)
        update_data = {}
        if self.do_gaps:
            update_data = { "end_time": 0, "failed_time": now, "error": error,
                            "gap_count": self.bucket_gap_count,
                            "bucket_object_count": self.bucket_object_count, "rados_obj_count": rados_obj_count,
                            "bucket_objects_processed": self.bucket_objects_processed,
                            "bucket_objects_with_gaps": self.bucket_objects_with_gaps }
        if self.repeat_on():
            # Not checked: due again ( the period is not recorded as checked )
            update_data.update({ **{k: v for k, v in self.repeat_stats().items() if k != "repeat_period"},
                                 "repeat_scan_time": 0, "repeat_failed_time": now, "repeat_error": error })
        update_data["meta_version"] = self.META_VERSION
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        self.bucket_gap_count = 0
        self.reset_repeat_stats()

    def repeat_stats(self) -> Dict:
        """The bucket's repeated data counts, for its sync state ( none unless --check-repeat )."""
        if not self.repeat_on():
            return {}
        return {"repeat_count": self.bucket_repeat_count, "repeat_checked": self.bucket_repeat_checked,
                "repeat_unchecked": self.bucket_repeat_unchecked, "repeat_period": self.repeat_checker.period}

    def reset_repeat_stats(self) -> None:
        """Zero the bucket's repeated data counts."""
        self.bucket_repeat_count = 0
        self.bucket_repeat_checked = 0
        self.bucket_repeat_unchecked = 0

    def is_bucket_scanning(self, bucket_name: str) -> Union[ Dict, bool ]:
        """
        Check if a bucket is currently being scanned by another process.

        Args:
            bucket_name (str): Name of the bucket to check

        Returns:
            Dict | bool : Running host data if bucket is being scanned, False otherwise

        """
        running_hosts = self.get_other_running_hosts(bucket_keyed=True)
        if bucket_name in running_hosts:
            return running_hosts[bucket_name]

        return False

    def get_other_running_hosts(self, bucket_keyed: bool = False) -> Dict:
        """
        Get information about other hosts currently running the gap scanner.

        Args:
            bucket_keyed (bool): If True, return a dictionary keyed by bucket name instead of host

        Returns:
            Dict: Dictionary containing information about running hosts
        """
        running_hosts = {}
        running_hosts_raw = self.ceph.read_syncpool_omap_vals(self.SYNC_OBJECT_NAME)
        # Processes refresh their state every HEARTBEAT_INTERVAL seconds while scanning.
        stale_host_seconds = self.HEARTBEAT_STALE_SECONDS

        for key, value in running_hosts_raw.items():
            if key == f"{self.MYHOST}.{self.MYPID}":
                continue
            if value.get('epoch',time.time()) < time.time() - stale_host_seconds:
                # If the host has not updated the sync state, consider it stale / dead.
                continue

            # Key is "<hostname>.<pid>", and hostname may be an FQDN containing dots.
            remote_host, _, remote_pid = key.strip().rpartition(".")
            status = value
            if not remote_host in running_hosts and not bucket_keyed:
                running_hosts[remote_host] = {}
            if bucket_keyed:
                status.update( {'hostname': remote_host, 'pid': remote_pid } )
                running_hosts[status['current_bucket']] = status
            else:
                running_hosts[remote_host][remote_pid] = value

        return running_hosts

    def get_buckets_state(self) -> Dict:
        """
        Get the state of all buckets that have been or are being processed.

        Returns:
            Dict: Dictionary containing bucket states from all shards
        """
        buckets_state = {}
        for i in range(self.shard_count):
            buckets_state |= self.ceph.read_syncpool_omap_vals(f"{self.SYNC_OBJECT_NAME}.{i}")

        return buckets_state

    def read_gap_header(self, cache: bool = False) -> Dict:
        """
        Read the gap results header data.

        Args:
            cache (bool): Whether to use cached data

        Returns:
            Dict: Gap header data
        """
        if not cache:
            self.gap_header_data = {}
            return self.ceph.read_syncpool_omap_vals(self.RESULTS_OBJECT_NAME)

        if not self.gap_header_data:
            self.gap_header_data = self.ceph.read_syncpool_omap_vals(self.RESULTS_OBJECT_NAME)

        return self.gap_header_data

    def read_gap_results(self, bucket_name: str, cache: bool = False) -> Dict:
        """
        Read gap results for a specific bucket.

        Args:
            bucket_name (str): Name of the bucket to read results for
            cache (bool): Whether to use cached data

        Returns:
            Dict: Gap results for the specified bucket
        """
        bucket_gap_results = {}

        if not cache or not self.gap_header_data:
            self.gap_header_data = self.read_gap_header(cache)

        if bucket_name in self.gap_header_data:
            header = self.gap_header_data[bucket_name]
            if header.get("shard_run"):
                results_objects = self.shard_results_objects(bucket_name, header)
            else:
                results_objects = [self.results_object_name(bucket_name, i) for i in range(1, header["results_obj_count"] + 1)]
            for results_object in results_objects:
                try:
                    object_results = self.ceph.read_syncpool_object_data(results_object)
                except rados.ObjectNotFound:
                    logger.error("Results object %s is missing, results for %s are incomplete.", results_object, bucket_name)
                    continue
                if not isinstance(object_results, dict):
                    logger.error("Results object %s is not valid JSON, results for %s are incomplete.", results_object, bucket_name)
                    continue

                # An S3 object's gaps can span more than one results object (a flush at 4mb
                # happens mid-object), so merge the missing lists rather than replacing them.
                for object_name, object_data in object_results.items():
                    if object_name in bucket_gap_results:
                        merged = bucket_gap_results[object_name]
                        merged["missing_rados_objects"].extend(object_data.get("missing_rados_objects", []))
                        merged["epoch"] = max(merged.get("epoch", 0), object_data.get("epoch", 0))
                        if "repeated_data" in object_data:
                            merged["repeated_data"] = object_data["repeated_data"]
                    else:
                        bucket_gap_results[object_name] = object_data
                    # Entries recorded by 5.7 / 5.8 ( "short_head" ) are ignored
                    bucket_gap_results[object_name].pop("short_head", None)
                    if not bucket_gap_results[object_name].get("missing_rados_objects") \
                            and "repeated_data" not in bucket_gap_results[object_name]:
                        del bucket_gap_results[object_name]

        if not cache:
            self.gap_header_data = None

        return bucket_gap_results

    def generate_gap_list(self, verify: bool = False, bucket_list: List = None, exclude_bucket_list: List = None) -> None:
        """
        Generate a list of gaps found in the RADOS objects.

        Args:
            verify (bool): Whether to verify the results against actual RADOS objects
            bucket_list (List): List of buckets to process (None means process all buckets)
            exclude_bucket_list (List): List of buckets to exclude from processing
        """
        if not isinstance(exclude_bucket_list, List):
            exclude_bucket_list = []

        if not isinstance(bucket_list,List):
            bucket_list = []

        logger.info("Generating gap list report")
        gap_results = {}
        found_count = 0
        missing_count = 0
        verify_errors = 0

        for obj in [self.SYNC_OBJECT_NAME, self.RESULTS_OBJECT_NAME]:
            if not self.ceph.stat_syncpool_object(obj):
                logger.critical("Sync / Results object not found: %s.  Exiting", obj)
                sys.exit(1)
            logger.debug("Found primary sync / results object: %s", obj)

        running_hosts = self.get_other_running_hosts()

        if not bucket_list:
            bucket_list = list(self.read_gap_header(cache = True))

        # Verify: every pool is stat'd at once, each with a callback, and the callback
        # that delivers an object's last result resolves it.  Callbacks run on
        # librados threads and only take results_lock briefly, so nothing blocks
        # there.  At most max_inflight objects are being verified at a time.
        results_lock = threading.Lock()
        tracker = InflightTracker(self.max_inflight) if verify else None
        pool_count = len(self.ceph.pool_ioctl)

        def resolve(bucket: str, obj_name: str, rados_obj: str, results: List[int]) -> None:
            """Apply one object's stat results ( called with results_lock held )."""
            nonlocal found_count, verify_errors
            if 0 in results:
                logger.debug("Found %s", rados_obj)
                found_count += 1
                if bucket in gap_results and obj_name in gap_results[bucket]:
                    missing = gap_results[bucket][obj_name]['missing_rados_objects']
                    if rados_obj in missing:
                        missing.remove(rados_obj)
                    if not missing and "repeated_data" not in gap_results[bucket][obj_name]:
                        del gap_results[bucket][obj_name]
                    if not gap_results[bucket]:
                        del gap_results[bucket]
            elif len(results) < pool_count or any(r != -errno.ENOENT for r in results):
                # Not confirmed missing either: leave it listed, but say so.
                verify_errors += 1
                logger.error("Unable to verify %s, stat results: %s", rados_obj, results)

        def verify_object(bucket: str, obj_name: str, rados_obj: str) -> None:
            """Submit the stats for one object; it is resolved when its last result arrives."""
            state = {"results": [], "expected": None, "resolved": False}

            def finish_if_complete() -> None:
                # Called with results_lock held: resolve exactly once, when every
                # submitted stat has reported.
                if not state["resolved"] and state["expected"] is not None and len(state["results"]) == state["expected"]:
                    state["resolved"] = True
                    try:
                        resolve(bucket, obj_name, rados_obj, state["results"])
                    finally:
                        tracker.release()

            def on_stat(completion, _size, _mtime) -> None:
                try:
                    rv = completion.get_return_value()
                except Exception:  # pylint: disable=broad-exception-caught  # never raise into librados
                    rv = -errno.EIO
                with results_lock:
                    state["results"].append(rv)
                    try:
                        finish_if_complete()
                    except Exception as e:  # pylint: disable=broad-exception-caught
                        logger.error("Error verifying %s: %s", rados_obj, e)

            tracker.acquire()
            submitted = 0
            locator = head_locator(rados_obj, obj_name)
            try:
                for idx in range(pool_count):
                    self.ceph.aio_stat_pool(rados_obj, idx, on_stat, locator)
                    submitted += 1
            finally:
                # Fewer results than pools ( submission failed part way ) is reported
                # as unverified by resolve().
                with results_lock:
                    state["expected"] = submitted
                    finish_if_complete()

        try:
            for bucket_name in bucket_list:
                if bucket_name in exclude_bucket_list:
                    continue

                bucket_gap_results = self.read_gap_results(bucket_name, cache=True)
                if verify:
                    with results_lock:
                        gap_results[bucket_name] = bucket_gap_results
                else:
                    gap_results[bucket_name] = bucket_gap_results

                if verify:
                    # Iterate over copies: callbacks remove entries as objects are found
                    with results_lock:
                        to_verify = [(object_name, rados_object) for object_name, object_data in bucket_gap_results.items()
                                     for rados_object in object_data["missing_rados_objects"]]
                    for object_name, rados_object in to_verify:
                        logger.debug("Verifying %s", rados_object)
                        verify_object(bucket_name, object_name, rados_object)
        finally:
            if verify:
                tracker.wait_idle()   # Every submitted object resolved before reporting

        not_gaps = 0
        if verify:
            # Gaps recorded by older versions that are not gaps ( see false_gap_suspect )
            for bucket_name, bucket_data in list(gap_results.items()):
                suspects = [(object_name, rados_object) for object_name, object_data in bucket_data.items()
                            for rados_object in object_data["missing_rados_objects"]
                            if self.false_gap_suspect(rados_object, object_name)]
                if not suspects:
                    continue
                for (object_name, rados_object), why in self.false_gaps(bucket_name, suspects).items():
                    logger.info("Not a gap: s3://%s/%s %s is %s", bucket_name, object_name, rados_object, why)
                    not_gaps += 1
                    object_data = bucket_data[object_name]
                    object_data["missing_rados_objects"].remove(rados_object)
                    if not object_data["missing_rados_objects"] and "repeated_data" not in object_data:
                        del bucket_data[object_name]
                if not bucket_data:
                    del gap_results[bucket_name]

        repeat_fixed = 0
        if verify:
            # Repeated data is checked again, the same way the scan checked it: an object
            # whose data now matches its ETag ( rewritten or repaired ), or that is gone,
            # is dropped.
            ioctxs = None
            for bucket_name, bucket_data in list(gap_results.items()):
                for object_name, object_data in list(bucket_data.items()):
                    repeated = object_data.get("repeated_data")
                    if not repeated:
                        continue
                    if ioctxs is None:
                        ioctxs = self.ceph.open_data_ioctxs()
                    result = RepeatChecker.check_data(ioctxs, repeated["rados_object"],
                                                      head_locator(repeated["rados_object"], object_name),
                                                      repeated.get("tails", []), repeated["period"])
                    if result["status"] == "repeated":
                        repeated.update({k: result[k] for k in ("size", "etag", "md5")})
                        continue
                    if result["status"] in ("error", "changed"):
                        verify_errors += 1
                        logger.error("Unable to verify the repeated data of s3://%s/%s: %s", bucket_name, object_name,
                                     result.get("detail", result["status"]))
                        continue
                    logger.debug("s3://%s/%s no longer has repeated data: %s", bucket_name, object_name, result)
                    repeat_fixed += 1
                    del object_data["repeated_data"]
                    if not object_data["missing_rados_objects"]:
                        del bucket_data[object_name]
                if not bucket_data:
                    del gap_results[bucket_name]
            for ioctx in ioctxs or []:
                ioctx.close()

        # Repeated data checks: with -x and a repairer ( --source-search / --repair ),
        # every object still listed is confirmed, its source searched and its repair
        # planned ( or applied ) now, in one batch, and the records stored; otherwise
        # the stored records of the last check are shown.  A repaired object is
        # dropped from the list, like one found fixed above.
        checks = []
        repaired = []
        if verify and self.repairer is not None:
            items = [(bucket_name, object_name, object_data["repeated_data"]) for bucket_name, bucket_data in gap_results.items()
                     for object_name, object_data in bucket_data.items() if "repeated_data" in object_data]
            if items:
                checks = self.repairer.process(items)
            by_bucket = defaultdict(list)
            for rec in checks:
                by_bucket[rec["bucket"]].append(rec)
            for bucket_name, records in by_bucket.items():
                self.store_checks(bucket_name, records)
            for rec in checks:
                object_data = gap_results[rec["bucket"]][rec["key"]]
                if rec.get("repair", {}).get("status") == "REPAIRED":
                    repaired.append(rec)
                    del object_data["repeated_data"]
                    if not object_data["missing_rados_objects"]:
                        del gap_results[rec["bucket"]][rec["key"]]
                    if not gap_results[rec["bucket"]]:
                        del gap_results[rec["bucket"]]
                else:
                    object_data["repeated_data"]["check"] = rec
        else:
            for bucket_name, bucket_data in gap_results.items():
                if not any("repeated_data" in object_data for object_data in bucket_data.values()):
                    continue
                stored = self.read_checks(bucket_name)
                for object_name, object_data in bucket_data.items():
                    rec = stored.get(object_name)
                    if rec and "repeated_data" in object_data and rec.get("head_object") == object_data["repeated_data"]["rados_object"]:
                        object_data["repeated_data"]["check"] = rec

        repeat_count = sum(1 for bucket_data in gap_results.values() for object_data in bucket_data.values()
                           if "repeated_data" in object_data)
        check_counts: Dict[str, int] = defaultdict(int)
        repair_counts: Dict[str, int] = defaultdict(int)
        for rec in checks:
            check_counts[rec["status"]] += 1
            if "repair" in rec:
                repair_counts[rec["repair"]["status"]] += 1

        def check_line(rec: Dict) -> str:
            when = f" {datetime.fromtimestamp(rec['checked']).strftime('%Y-%m-%d %H:%M:%S')}" if rec.get("checked") else ""
            return f"  check{when}: {format_repeat_check(rec)}"

        if self.json:
            dump_object = {"active_processes": bool(len(running_hosts) > 0), "verified": verify }
            if verify:
                dump_object['found_count'] = found_count
                dump_object['not_gaps'] = not_gaps
                dump_object['repeated_data_fixed'] = repeat_fixed
                dump_object['verify_errors'] = verify_errors
            dump_object['repeated_data_count'] = repeat_count
            if checks:
                dump_object['repeated_data_checks'] = {"counts": dict(check_counts), "repairs": dict(repair_counts),
                                                       "repaired": repaired}
            print(json.dumps(dump_object | { "gap_results": gap_results }))
        else:
            missing_text = "STILL MISSING" if verify else "MISSING"
            repeat_text = "STILL REPEATED DATA" if verify else "REPEATED DATA"

            for bucket_name, bucket_data in gap_results.items():
                for object_name, object_data in bucket_data.items():
                    for rados_object in object_data['missing_rados_objects']:
                        print(text_line(f"s3://{bucket_name}/{object_name} {missing_text} {rados_object}"))
                        missing_count += 1
                    repeated = object_data.get("repeated_data")
                    if repeated:
                        print(text_line(f"s3://{bucket_name}/{object_name} {repeat_text} {repeated['rados_object']} "
                                        f"{repeated['size']} period {repeated['period']}"))
                        if repeated.get("check"):
                            print(text_line(check_line(repeated["check"])))
            for rec in repaired:
                print(text_line(f"s3://{rec['bucket']}/{rec['key']} REPAIRED REPEATED DATA {rec['head_object']}"))
                print(text_line(check_line(rec)))

        if not self.json:
            verified="Verified " if verify else ""
            found=f", but found {found_count} rados objects" if found_count else ""
            found += f", {not_gaps} not gaps ( listed by 'bucket radoslist' but never created )" if not_gaps else ""
            print(f"{verified}Missing {missing_count} rados objects{found}")
            fixed = f", {repeat_fixed} no longer repeated or present" if repeat_fixed else ""
            fixed += f", {len(repaired)} repaired" if repaired else ""
            print(f"{verified}Repeated data: {repeat_count} S3 objects{fixed}")
            if checks:
                print(f"Repeated data checked: {len(checks)}" + "".join(f", {k}: {v}" for k, v in sorted(check_counts.items())))
            if repair_counts:
                dry_run = "READY" in repair_counts and not self.repairer.apply
                print("Repairs: " + ", ".join(f"{k}: {v}" for k, v in sorted(repair_counts.items())) +
                      ("  ( dry run: add --repair to write )" if dry_run else ""))
            if verify_errors:
                print(f"WARNING: {verify_errors} rados object(s) could not be verified and are still listed.")
        self.run_counts["verify errors"] += verify_errors
        self.count_check_errors(checks)

        if len(running_hosts) and not self.json:
            print("WARNING: There are active gap list processes, results may be incomplete.")


    def generate_report(self) -> None:
        """
        Generate a report of bucket metadata and processing status.
        """
        logger.info("Generating bucket metadata report")
        if not self.ceph.stat_syncpool_object(self.SYNC_OBJECT_NAME):
            logger.critical("No primary sync object found.  Exiting")
            sys.exit(1)

        logger.debug("Found primary sync object: %s", self.SYNC_OBJECT_NAME)

        bucket_metadata_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
        self.shard_count = bucket_metadata_header["shard_count"]
        self.total_bucket_count = bucket_metadata_header["bucket_count"]

        running_hosts = self.get_other_running_hosts()
        bucket_state = self.get_buckets_state()
        # What became of the repeated data checked ( see RepeatedDataRepairer ), e.g. repaired: 2
        for bucket_name, data in bucket_state.items():
            if isinstance(data, dict) and data.get('repeat_count'):
                outcomes = defaultdict(int)
                for rec in self.read_checks(bucket_name).values():
                    outcomes[self.check_outcome(rec)] += 1
                if outcomes:
                    data['repeat_checks'] = dict(outcomes)
            if isinstance(data, dict) and data.get('shard_run') and not data.get('end_time'):
                data['index_shards'] = self.shard_run_progress(bucket_name, data['shard_run'])
        if self.json:
            print(json.dumps({"active_hosts": running_hosts,"bucket_state": bucket_state}))
        else:
            if len(running_hosts):
                print("\nRunning Hosts:")
                total_processed=0
                for host,data in running_hosts.items():
                    host_processed=0
                    print(f"  {host} ( {len(data.items())} processes )")
                    for pid,status in data.items():
                        dt = datetime.fromtimestamp(status['epoch']).strftime('%Y-%m-%d %H:%M:%S')
                        pct_complete = 0
                        if status.get('bucket_object_count',0)>0:
                            pct_complete = status.get('bucket_objects_processed',0)/status.get('bucket_object_count',99999999999999) * 100
                        shards = status.get('current_shards')
                        where = f"{status['current_bucket']} ( index shard{'s' if len(shards) > 1 else ''} " \
                                f"{', '.join(map(str, shards))} )" if shards else status['current_bucket']
                        print(f"    PID: {pid}, {where}, "
                              f"User Objects: {status.get('bucket_objects_processed',0)}/{status.get('bucket_object_count',0)} ({pct_complete:0.1f}%), "
                              f"Rados Count: {status['rados_obj_count']}, QD: {status['queue_size']}, "
                              f"Rate: {status.get('objects_per_sec', 0):.1f} obj/s, Gap Count: {status['gap_count']}, "
                              f"Bucket Counter: {status['bucket_counter']}, Last Updated: {dt}")
                        host_processed += status['bucket_counter']
                        total_processed += status['bucket_counter']
                    print(f"  Host processed: {host_processed}")
                print(f"Total processed: {total_processed} of {self.total_bucket_count}")
            else:
                print("No active hosts.")

            if len(bucket_state):
                print("\nBucket State:")
                for bucket_name,data in bucket_state.items():
                    output_line = f"  {bucket_name}:: Object Count: ({data.get('bucket_objects_processed',0)}/{data.get('bucket_object_count',0)}), Rados Count: {data['rados_obj_count']}, "
                    if data.get('end_time',0):
                        dt = datetime.fromtimestamp(data['end_time']).strftime('%Y-%m-%d %H:%M:%S')
                        hum = self.seconds_to_human(data.get('total_time_secs',0))
                        scope = f" (prefix: '{data['match']}')" if data.get('match') else ""
                        rate = f" ({data['objects_per_sec']:.1f} obj/s)" if 'objects_per_sec' in data else ""
                        repeat = ""
                        if 'repeat_checked' in data:   # Scanned with --check-repeat
                            repeat = f", {data.get('repeat_count', 0)} repeated data"
                            if data.get('repeat_checks'):
                                repeat += " (" + ", ".join(f"{n} {k}" for k, n in sorted(data['repeat_checks'].items())) + ")"
                            repeat += f" of {data['repeat_checked']} checked"
                            if data.get('repeat_unchecked'):
                                repeat += f" ({data['repeat_unchecked']} unchecked)"
                        output_line += (f"Last Scan Completed: {dt} in {hum}{rate}, found {data.get('bucket_objects_with_gaps',0)} S3 / "
                                        f"{data.get('gap_count',0)} rados gaps{repeat}{scope}.")
                    elif data.get('start_time',0):
                        dt = datetime.fromtimestamp(data['start_time']).strftime('%Y-%m-%d %H:%M:%S')
                        state = "never completed, process not running"
                        if data.get('error'):
                            state = f"FAILED: {data['error']}"
                        if data['hostname'] in running_hosts and str(data['pid']) in running_hosts[data['hostname']]:
                            state = f"active on host {data['hostname']} (pid: {data['pid']})"
                        shards = data.get('index_shards')
                        if shards:
                            state = (f"index shards: {shards['done']}/{shards['total']} done, {shards['scanning']} scanning, "
                                     f"{shards['failed']} failed" + (f"; {state}" if data.get('error') else ""))
                        output_line += f"Scan Started: {dt} ({state})"
                    output_line += self.repeat_check_status(data, running_hosts)
                    print(output_line)
            else:
                print("  No bucket state available.")

    def repeat_check_status(self, data: Dict, running_hosts: Dict) -> str:
        """For -r: when a bucket was last checked for repeated data, and any check in progress or failed."""
        status = ""
        done = data.get("repeat_scan_time", 0)
        if done:
            status = f" Repeated data checked: {self.format_time(done)}."
        if data.get("repeat_error"):
            status += f" Repeated data check FAILED: {data['repeat_error']}."
        elif data.get("repeat_start_time", 0) > done and data.get("end_time", 0):
            # A repeated data check alone ( the gap scan's state is shown above )
            active = data.get("hostname") in running_hosts and str(data.get("pid")) in running_hosts[data["hostname"]]
            state = f"active on host {data['hostname']} (pid: {data['pid']})" if active else "never completed"
            status += f" Repeated data check started: {self.format_time(data['repeat_start_time'])} ({state})."
        return status

    def shard_run_progress(self, bucket_name: str, run_id: str) -> Optional[Dict]:
        """How far a bucket's index shard run is: shards done, scanning ( recently updated ), failed, of total."""
        run, shards = self.read_shard_run(bucket_name)
        if run is None or run["run_id"] != run_id:
            return None
        states = [shards.get(n, {}).get("state") for n in range(run["num_shards"])]
        return {"total": run["num_shards"], "done": states.count("done"), "scanning": states.count("running"),
                "failed": states.count("failed")}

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

    def seconds_to_human(self, secs: float) -> str:
        """
        Convert seconds to a human-readable time format: [Nd:]HH:MM:SS.mmm, or just
        "Nd" for a whole number of days (e.g. the default max age, "7d").

        The total is rounded to milliseconds once, before it is split up, so rounding
        can never produce a "60.000" seconds field.  Negative values are shown as 0.

        Args:
            secs (float): Number of seconds to convert

        Returns:
            str: Human-readable time string, e.g. "00:00:01.046" or "1d:01:01:01.500"
        """
        total_ms = max(0, int(round(float(secs) * 1000)))
        days, rem_ms = divmod(total_ms, 86400 * 1000)
        hours, rem_ms = divmod(rem_ms, 3600 * 1000)
        minutes, rem_ms = divmod(rem_ms, 60 * 1000)
        seconds, millis = divmod(rem_ms, 1000)

        clock = f"{hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}"
        if days:
            return f"{days}d" if rem_ms == 0 and hours == 0 and minutes == 0 and seconds == 0 else f"{days}d:{clock}"
        return clock

    @staticmethod
    def wait_stat_ops(stat_ops: List) -> List[int]:
        """
        Wait for a list of async stat operations and collect their return values.

        Args:
            stat_ops (List): Async stat completions

        Returns:
            List[int]: Return value of each op (0 = exists, negative errno otherwise)
        """
        results = []
        for stat_op in stat_ops:
            stat_op.wait_for_complete()
            results.append(stat_op.get_return_value())
        return results

    def found_size(self, rados_object: str, locator: str = "") -> Optional[int]:
        """
        Size of an object a stat just found, or None if it can't be had.

        Args:
            rados_object (str): RADOS object name
            locator (str): Its RADOS locator, or "" for none

        Returns:
            Optional[int]: The size, or None
        """
        state, size = self.ceph.stat_object(rados_object, locator)
        return size if state == "found" else None

    def check_aio_result(self, op_obj: Dict) -> Optional[int]:
        """
        Check return of Async Object Stat, and record a gap if the object is missing.

        All follow-up checks are done here, synchronously, rather than by re-queueing
        the op: re-queueing onto the bounded op queue from its only consumer can
        deadlock, and can land behind the end-of-bucket sentinel and be dropped.

        - If found in any pool: nothing to do.
        - If not found in the first pool, check the remaining pools.
        - Only -ENOENT from every pool counts as a gap.  Any other error (EIO,
          ETIMEDOUT, EPERM, ...) is retried; if it persists, it is counted in
          bucket_stat_errors and the bucket scan is marked failed, not clean.
        - A gap that may be one of the RADOS objects 'bucket radoslist' lists but
          which never exist ( see false_gap_suspect ) is held in suspect_gaps,
          checked when the bucket's stats are done.

        Args:
            op_obj (Dict): Operation object containing stat operation data

        Returns:
            Optional[int]: The object's size if it was found ( needed by the repeated
            data check ), else None.  Rarely needed: only objects not found on the
            first try get here.
        """
        rados_object = op_obj['rados_object']
        locator = op_obj.get('locator', "")
        results = self.wait_stat_ops(op_obj['stat_op'])
        if 0 in results:
            return self.found_size(rados_object, locator)

        if op_obj['poolidx'] == 0 and len(self.ceph.pool_ioctl) > 1:
            logger.info("%s not found in default pool, checking remaining pools.", rados_object)
            results += self.wait_stat_ops(self.ceph.async_stat_datapool_object(rados_object, 1, locator))
            if 0 in results:
                return self.found_size(rados_object, locator)

        attempt = 0
        while any(r != -errno.ENOENT for r in results) and attempt < self.STAT_RETRIES:
            attempt += 1
            logger.warning("Stat of %s returned %s, retrying (%i/%i).", rados_object, results, attempt, self.STAT_RETRIES)
            time.sleep(self.STAT_RETRY_DELAY * attempt)
            results = self.wait_stat_ops(self.ceph.async_stat_datapool_object(rados_object, None, locator))
            if 0 in results:
                return self.found_size(rados_object, locator)

        if all(r == -errno.ENOENT for r in results) and self.false_gap_checks and self.do_gaps \
                and self.false_gap_suspect(rados_object, op_obj['user_object'], op_obj.get('marker')):
            self.suspect_gaps.append((op_obj['user_object'], rados_object))
        elif all(r == -errno.ENOENT for r in results):
            self.add_result_entry(bucket_name=op_obj['bucket'], object_name=op_obj['user_object'], rados_object=rados_object)
            logger.debug("[NOT FOUND] s3://%s/%s MISSING %s", op_obj['bucket'], op_obj['user_object'], rados_object)
        else:
            self.bucket_stat_errors += 1
            logger.error("Unable to stat s3://%s/%s rados object %s, results: %s.  Bucket scan will be marked failed.",
                         op_obj['bucket'], op_obj['user_object'], rados_object, results)
        return None

    def output_status(self, bucket_name: str = '', rados_obj_count: int = 0, elapsed: float = 0, qsize: int = 0,
                      rate: Optional[float] = None, interval: float = 0) -> None:
        """
        Log processing status.  Called by the heartbeat during a scan, and once at the end of each bucket.

        Args:
            bucket_name (str): Name of the bucket being processed
            rados_obj_count (int): Count of RADOS objects submitted
            elapsed (float): Seconds since the bucket scan started
            qsize (int): The number of RADOS stat calls in queue
            rate (Optional[float]): RADOS objects/s submitted over the last heartbeat interval
            interval (float): Length of that interval in seconds
        """
        if rate is None:
            logger.info("[Status] Submitted %s rados objects in %.3f seconds for %s. Queue size: %i",
                        rados_obj_count, elapsed, bucket_name, qsize)
        else:
            logger.info("[Status] Submitted %s rados objects in %.3f seconds for %s. Queue size: %i, %.1f rados objects/s over the last %.1f seconds",
                        rados_obj_count, elapsed, bucket_name, qsize, rate, interval)

    def bucket_needs_scan(self, bucket_name: str) -> bool:
        """
        Decide from the bucket's sync metadata whether it should be scanned.

        Args:
            bucket_name (str): Name of the bucket

        Returns:
            bool: True if the bucket should be scanned
        """
        return any(self.bucket_scan_plan(bucket_name))

    def bucket_scan_plan(self, bucket_name: str, meta: Optional[Dict] = None) -> Tuple[bool, bool]:
        """
        Which checks a bucket is due, from its sync state: ( gap scan, repeated data
        check ).  Each is due if it never completed, completed more than the maximum
        age ago, or covered a narrower -m prefix.  A repeated data check is due only
        with --check-repeat, and also if it was made with another period.

        Args:
            bucket_name (str): Name of the bucket
            meta (Dict): Its sync state, if already read

        Returns:
            Tuple[bool, bool]: ( gap scan due, repeated data check due )
        """
        if meta is None:
            meta = self.get_bucket_meta(bucket_name)
        want_repeat = self.repeat_checker is not None
        if not meta:
            return True, want_repeat
        meta = dict(meta)
        self.upgrade_bucket_meta(meta)
        gaps = self.check_due(bucket_name, "gap scan", meta.get("end_time", 0), meta.get("match", ""))
        repeat = False
        if want_repeat:
            repeat = self.check_due(bucket_name, "repeated data check", meta.get("repeat_scan_time", 0),
                                    meta.get("repeat_match", ""))
            if not repeat and meta.get("repeat_period") != self.repeat_checker.period:
                logger.info("Bucket %s: last repeated data check used a period of %s, not %i.  Processing again.",
                            bucket_name, meta.get("repeat_period"), self.repeat_checker.period)
                repeat = True
        return gaps, repeat

    def check_due(self, bucket_name: str, what: str, completed: float, scanned_match: str) -> bool:
        """Whether a check last completed at completed ( 0: never ) for prefix scanned_match is due."""
        if not completed:
            logger.info("Bucket %s: no completed %s.  Processing.", bucket_name, what)
            return True
        dt = self.format_time(completed)
        hum = self.seconds_to_human(self.max_age)
        if time.time() - completed > int(self.max_age):
            logger.info("Bucket %s: last %s ( %s ) is more than %s old.  Processing again.", bucket_name, what, dt, hum)
            return True
        if not self.match.startswith(scanned_match):
            logger.info("Bucket %s: last %s ( %s ) only covered prefix '%s', not '%s'.  Processing again.",
                        bucket_name, what, dt, scanned_match, self.match)
            return True
        logger.info("Bucket %s: last %s ( %s ) is less than %s old.  Skipping it.", bucket_name, what, dt, hum)
        return False

    def process_bucket(self, bucket_name: str) -> None:
        """
        Process a single bucket for gap detection, if no other process is scanning it.

        A bucket is claimed with an exclusive RADOS lock on lock.<bucket> before it is
        scanned, so two processes cannot both claim it.  The bucket's own sync state
        ( one omap key ) is checked first, so recently scanned buckets are skipped
        without taking the lock; the lock is what makes the claim atomic.  The process
        list is only read when the lock is busy, to name the process holding it, so
        skipping a bucket costs the same however many processes are running.

        Args:
            bucket_name (str): Name of the bucket to process
        """
        self.bucket_object_count = 0
        self.bucket_objects_processed = 0
        self.bucket_objects_with_gaps = 0
        self.bucket_gap_objects = set()
        self.reset_repeat_stats()
        self.bucket_stat_errors = 0
        self.repair_pending = []

        logger.info("Checking %s via sync state", bucket_name)
        meta = self.get_bucket_meta(bucket_name)
        if not any(self.bucket_scan_plan(bucket_name, meta)):
            if meta and meta.get("meta_version", 1) < self.META_VERSION:
                self.upgrade_stored_meta(bucket_name)
            self.run_counts["skipped: recently scanned"] += 1
            return None

        if self.per_shard_min is not None:
            stats = self.read_bucket_stats(bucket_name)
            if stats is not None and int(stats.get("num_shards", 0) or 0) >= self.per_shard_min:
                self.process_bucket_shards(bucket_name, stats)
                return None

        if not self.acquire_bucket_lock(bucket_name):
            self.run_counts["skipped: being scanned by another process"] += 1
            if logger.isEnabledFor(logging.INFO):
                is_scanning = self.is_bucket_scanning(bucket_name)
                if is_scanning:
                    logger.info("Bucket %s is actively being scanned on %s (%s).  Skipping.",
                                bucket_name, is_scanning['hostname'], is_scanning['pid'])
                    return None
            logger.info("Bucket %s is locked by another process.  Skipping.", bucket_name)
            return None

        try:
            # Re-check under the lock: another process may have finished this bucket
            # between our first check and our taking the lock.
            plan = self.bucket_scan_plan(bucket_name)
            if not any(plan):
                self.run_counts["skipped: recently scanned"] += 1
                return None
            self.do_gaps, self.do_repeat = plan
            self.count_scan()
            self.scan_bucket(bucket_name)
            self.queue_repairs(bucket_name)
        finally:
            self.do_gaps = self.do_repeat = True
            self.release_bucket_lock(bucket_name)

        return None

    # ------------------------------------------------------------ index shard scans
    #
    # With --per-shard, a bucket with at least MIN_SHARDS index shards is scanned one
    # index shard at a time ( IndexShardScan ), shard_jobs shards at once, by every
    # process that reaches it:
    #
    # - lock.<bucket> is held shared by each process scanning the bucket's shards, so
    #   a 'bucket radoslist' scan ( which takes it exclusive ) never runs alongside.
    # - shard-state.<bucket> ( omap ) holds the run, under "run": its id, index shard
    #   count, bucket marker, prefix ( -m ) and times; and each shard's state, under
    #   "<run>.<shard>": running / done / failed, its host, counts and results
    #   objects ( results.<bucket>:<run>/<shard>.<n> ; ':' is never in a bucket name ).
    # - lock-shard.<bucket>:<shard> is held while a shard is scanned, and
    #   lock-shard.<bucket>:run while a run is started or finished.
    #
    # A new run starts when there is none, the last one finished, it is older than
    # the maximum age, or the bucket's index shard count, marker or the prefix
    # changed.  Otherwise a process joins the run and scans the shards not yet done:
    # after a failure, only the failed shards are scanned again.  Whoever finds every
    # shard done records the bucket's totals; whoever finds only failed shards left,
    # none being scanned, marks the bucket failed.

    def read_bucket_stats(self, bucket_name: str) -> Optional[Dict]:
        """'radosgw-admin bucket stats' of a bucket, or None ( logged ) if it fails."""
        with subprocess.Popen(self.BUCKET_STATS_COMMAND + [f"--bucket={bucket_name}"], bufsize=1048576,
                              shell=False, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as bsl:
            data, _ = bsl.communicate()
        if bsl.returncode != 0:
            logger.error("'bucket stats' of %s exited with code %i", bucket_name, bsl.returncode)
            return None
        try:
            stats = json.loads(data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.error("'bucket stats' of %s is not valid JSON: %s", bucket_name, e)
            return None
        return stats if isinstance(stats, dict) else None

    def shard_state_object(self, bucket_name: str) -> str:
        """The omap object holding a bucket's index shard run."""
        return f"{self.SHARD_STATE_PREFIX}{bucket_name}"

    def shard_lock_object(self, bucket_name: str, shard: Union[int, str]) -> str:
        """The lock object of one index shard ( or of the run: shard 'run' )."""
        return f"{self.SHARD_LOCK_PREFIX}{bucket_name}:{shard}"

    @staticmethod
    def shard_key(run_id: str, shard: int) -> str:
        """An index shard's key in shard-state.<bucket>."""
        return f"{run_id}.{shard:05d}"

    def write_shard_state(self, bucket_name: str, run_id: str, shard: int, state: Dict) -> None:
        """Store one index shard's state."""
        self.ceph.write_syncpool_omap(self.shard_state_object(bucket_name), self.shard_key(run_id, shard), json.dumps(state))

    def read_shard_run(self, bucket_name: str) -> Tuple[Optional[Dict], Dict[int, Dict]]:
        """A bucket's index shard run and its shards' states ( by shard ), or ( None, {} )."""
        state_object = self.shard_state_object(bucket_name)
        if not self.ceph.stat_syncpool_object(state_object):
            return None, {}
        vals = self.ceph.read_syncpool_omap_vals(state_object)
        run = vals.get("run")
        if not isinstance(run, dict):
            return None, {}
        prefix = run["run_id"] + "."
        shards = {}
        for key, val in vals.items():
            if key.startswith(prefix) and isinstance(val, dict):
                with contextlib.suppress(ValueError):
                    shards[int(key[len(prefix):])] = val
        return run, shards

    @contextlib.contextmanager
    def run_lock(self, bucket_name: str):
        """Hold a bucket's run lock ( waiting for it: it is held briefly )."""
        lock_object = self.shard_lock_object(bucket_name, "run")
        deadline = time.time() + self.HEARTBEAT_STALE_SECONDS + 10   # Expired by then if its holder died
        while not self.acquire_lock(lock_object):
            if time.time() > deadline or STOP.is_set():
                raise RuntimeError(f"could not take the run lock {lock_object}")
            time.sleep(0.5 + random.random())
        try:
            yield
        finally:
            self.release_lock(lock_object)

    def process_bucket_shards(self, bucket_name: str, stats: Dict) -> None:
        """
        Scan a bucket one index shard at a time, with other processes ( see above ).

        Args:
            bucket_name (str): Name of the bucket
            stats (Dict): Its 'bucket stats'
        """
        if not self.acquire_bucket_lock(bucket_name, shared=True):
            self.run_counts["skipped: being scanned by another process"] += 1
            logger.info("Bucket %s is being scanned by another process with 'bucket radoslist'.  Skipping.", bucket_name)
            return
        try:
            with self.run_lock(bucket_name):
                run = self.join_shard_run(bucket_name, stats)
            if run is None:
                return
            # The run's checks ( a process joining a run makes the checks it was started for )
            self.do_gaps = run.get("do_gaps", True)
            self.do_repeat = run.get("do_repeat", self.repeat_checker is not None)
            self.count_scan()
            self.scan_index_shards(bucket_name, run)
            with self.run_lock(bucket_name):
                self.finish_shard_run(bucket_name, run)
        except Exception as e:  # pylint: disable=broad-exception-caught  # keep scanning other buckets
            logger.error("Index shard scan of %s failed: %s", bucket_name, e)
            self.run_counts["failed"] += 1
        finally:
            self.do_gaps = self.do_repeat = True
            self.release_bucket_lock(bucket_name)

    def join_shard_run(self, bucket_name: str, stats: Dict) -> Optional[Dict]:
        """With the run lock held: the run to scan, a new one if needed ( None: nothing to scan )."""
        num_shards = int(stats.get("num_shards", 0))
        marker = stats.get("marker", "")
        num_objects = stats.get('usage', {}).get('rgw.main', {}).get('num_objects', 0)
        run, _ = self.read_shard_run(bucket_name)
        now = round(time.time(), 3)
        reason = None
        if run is None:
            reason = "no run"
        elif run.get("end_time"):
            reason = "the last run finished"
        elif now - run.get("start_time", 0) > int(self.max_age):
            reason = "the run is older than the maximum age"
        elif (run.get("num_shards"), run.get("marker"), run.get("match", "")) != (num_shards, marker, self.match):
            reason = "the index shard count, bucket marker or prefix changed"
        self.current_bucket = bucket_name
        self.processed_bucket_count += 1
        if reason is None:
            if not self.get_bucket_meta(bucket_name):
                # The run outlived the bucket's sync state ( e.g. -d ): it can't be finished
                reason = "the bucket's sync state is missing"
            elif run.get("do_repeat") and (self.repeat_checker is None
                                           or run.get("repeat_period") != self.repeat_checker.period):
                # Its repeated data check can't be made here: leave the run to its processes
                logger.info("Bucket %s is being scanned with --check-repeat ( period %s ) by other processes.  Skipping.",
                            bucket_name, run.get("repeat_period"))
                self.run_counts["skipped: being scanned by another process"] += 1
                return None
            else:
                logger.info("Joining index shard run %s of %s ( %i shards )", run["run_id"], bucket_name, num_shards)
                self.touch_sync_state(bucket_name, 0, 0)
                return run

        # Re-check under the run lock: another process may have just finished it
        plan = self.bucket_scan_plan(bucket_name)
        if not any(plan):
            self.run_counts["skipped: recently scanned"] += 1
            return None
        self.do_gaps, self.do_repeat = plan
        logger.info("Starting an index shard run of %s ( %i shards, %s ): %s", bucket_name, num_shards,
                    "gaps and repeated data" if self.do_gaps and self.repeat_on()
                    else "gaps" if self.do_gaps else "repeated data", reason)
        self.bucket_object_count = num_objects
        self.start_bucket(bucket_name, self.match)   # Removes the old results, run and checks ( keeping any carried over )
        # Results carried over ( those of the check this run doesn't make ) go in plain
        # results.<bucket>.<n> objects, read before the shards' ( see shard_results_objects )
        if self.results:
            self.write_result_object(bucket_name, False)
        carry = {"obj_count": self.bucket_gap_results_obj_count, "gap_count": self.bucket_gap_count,
                 "objects_with_gaps": self.bucket_objects_with_gaps, "repeat_count": self.bucket_repeat_count}
        self.bucket_gap_results_obj_count = self.bucket_gap_count = self.bucket_objects_with_gaps = 0
        self.bucket_repeat_count = 0
        self.bucket_gap_objects = set()
        run = {"run_id": f"{int(now * 1000):x}{random.randrange(1 << 16):04x}", "num_shards": num_shards,
               "marker": marker, "match": self.match, "start_time": now, "end_time": 0,
               "bucket_object_count": num_objects, "hostname": self.MYHOST, "pid": self.MYPID,
               "do_gaps": self.do_gaps, "do_repeat": self.repeat_on(),
               "repeat_period": self.repeat_checker.period if self.repeat_on() else None, "carry": carry}
        self.ceph.write_syncpool_omap(self.shard_state_object(bucket_name), "run", json.dumps(run))
        self.update_bucket(bucket_name, {"bucket_object_count": num_objects, "shard_run": run["run_id"],
                                         "num_shards": num_shards})
        self.record_results_count(bucket_name, {"results_obj_count": carry["obj_count"], "gap_count": carry["gap_count"],
                                                "repeat_count": carry["repeat_count"], "latest_scan": now,
                                                "shard_run": run["run_id"], "num_shards": num_shards,
                                                "carry_obj_count": carry["obj_count"]})
        if num_objects == 0 and not self.match:
            logger.debug("Bucket %s has zero objects: its index shards are still listed.", bucket_name)
        return run

    def run_is_current(self, bucket_name: str, run_id: str) -> bool:
        """Whether run_id is still the bucket's index shard run."""
        vals = self.ceph.read_syncpool_omap_vals_by_keys(self.shard_state_object(bucket_name), ("run",))
        return isinstance(vals.get("run"), dict) and vals["run"].get("run_id") == run_id

    def scan_index_shards(self, bucket_name: str, run: Dict) -> None:
        """Scan the run's index shards not yet done ( shard_jobs at a time ) that no one else is scanning."""
        run_id = run["run_id"]
        _, shards = self.read_shard_run(bucket_name)
        todo = [n for n in range(run["num_shards"]) if shards.get(n, {}).get("state") != "done"]
        # Start at a different shard in each process, so processes joining a run
        # don't all try the same locks first.
        if todo:
            start = random.randrange(len(todo))
            todo = todo[start:] + todo[:start]
        logger.info("%s: %i of %i index shards to scan", bucket_name, len(todo), run["num_shards"])
        slots = threading.BoundedSemaphore(max(1, self.shard_jobs))
        threads = []
        for n in todo:
            if STOP.is_set():
                break
            slots.acquire()   # pylint: disable=consider-using-with  # released by the shard's thread
            try:
                lock_object = self.shard_lock_object(bucket_name, n)
                if not self.acquire_lock(lock_object):
                    logger.debug("Index shard %i of %s is being scanned elsewhere", n, bucket_name)
                    slots.release()
                    continue
                state = self.ceph.read_syncpool_omap_vals_by_keys(self.shard_state_object(bucket_name),
                                                                  (self.shard_key(run_id, n),))
                previous = state.get(self.shard_key(run_id, n), {})
                if previous.get("state") == "done" or not self.run_is_current(bucket_name, run_id):
                    self.release_lock(lock_object)
                    slots.release()
                    if previous.get("state") != "done":
                        logger.info("The index shard run of %s changed: stopping", bucket_name)
                        break
                    continue
            except BaseException:
                slots.release()
                raise
            thread = threading.Thread(target=self.scan_index_shard_thread, name=f"index-shard-{n}", daemon=True,
                                      args=(bucket_name, run, n, previous, lock_object, slots))
            thread.start()
            threads.append(thread)
        for thread in threads:
            thread.join()

    def scan_index_shard_thread(self, bucket_name: str, run: Dict, shard: int, previous: Dict, lock_object: str,
                                slots: threading.BoundedSemaphore) -> None:
        """A shard's thread: scan it, then release its lock and job slot."""
        try:
            self.scan_index_shard(bucket_name, run, shard, previous)
        except Exception as e:  # pylint: disable=broad-exception-caught
            logger.error("Index shard %i of %s: %s", shard, bucket_name, e)
        finally:
            try:
                self.release_lock(lock_object)
            finally:
                slots.release()

    def delete_shard_results(self, bucket_name: str, run_id: str, shard: int, known: int) -> None:
        """Remove an index shard's results objects ( from an earlier attempt )."""
        idx = 0
        while True:
            idx += 1
            results_object = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}:{run_id}/{shard}.{idx}"
            if self.ceph.stat_syncpool_object(results_object):
                self.ceph.remove_syncpool_object(results_object)
            elif idx > known:
                break

    def scan_index_shard(self, bucket_name: str, run: Dict, shard: int, previous: Dict) -> None:
        """Scan one index shard, holding its lock, and record its state."""
        run_id = run["run_id"]
        if previous:
            self.delete_shard_results(bucket_name, run_id, shard, int(previous.get("results_obj_count", 0)))
        worker = IndexShardScan(self, bucket_name, run_id, shard)
        start = round(time.time(), 3)
        worker.state = {"state": "running", "hostname": self.MYHOST, "pid": self.MYPID, "start_time": start,
                        "end_time": 0, "results_obj_count": 0, "attempts": int(previous.get("attempts", 0)) + 1}
        self.write_shard_state(bucket_name, run_id, shard, worker.state)
        logger.info("Scanning index shard %i of %s", shard, bucket_name)

        lister = IndexShardLister(self.ceph, bucket_name, run["marker"], shard, self.match, self.shard_threads, STOP)
        progress = ScanProgress(bucket_name, shard=shard, start=start)
        errors: List[str] = []
        count = 0
        try:
            count = worker.check_rados_objects(bucket_name, run["marker"], lister.items(), progress)
        except Exception as e:  # pylint: disable=broad-exception-caught  # recorded: the shard failed
            errors.append(f"{type(e).__name__}: {e}")
        finally:
            worker.write_result_object(bucket_name, final=True)   # Gaps found so far are real
        if STOP.is_set():
            errors.append("stopped")
        errors += lister.errors
        if worker.bucket_stat_errors:
            errors.append(f"{worker.bucket_stat_errors} rados object(s) could not be stat'd")

        end = round(time.time(), 3)
        worker.state.update({"state": "failed" if errors else "done", "end_time": end, "rados_obj_count": count,
                             "gap_count": worker.bucket_gap_count,
                             "bucket_objects_processed": worker.bucket_objects_processed,
                             "bucket_objects_with_gaps": worker.bucket_objects_with_gaps,
                             "s3_objects": lister.stats.get("S3 objects", 0),
                             "incomplete_uploads": lister.stats.get("incomplete uploads", 0),
                             **worker.repeat_stats()})
        if errors:
            worker.state["error"] = "; ".join(errors)
            logger.error("Scan of index shard %i of %s failed: %s", shard, bucket_name, worker.state["error"])
            self.run_counts["failed index shards"] += 1   # Even if another process finishes the bucket ( see exit_status )
        if self.run_is_current(bucket_name, run_id):
            self.write_shard_state(bucket_name, run_id, shard, worker.state)
            worker.queue_repairs(bucket_name)
        else:
            # A new run started meanwhile ( and removed this run's results ): don't leave any behind
            logger.info("The index shard run of %s changed: discarding the results of index shard %i", bucket_name, shard)
            self.delete_shard_results(bucket_name, run_id, shard, int(worker.state.get("results_obj_count", 0)))
        logger.info("Index shard %i of %s: %i RADOS objects, %i gap(s) in %.1fs", shard, bucket_name, count,
                    worker.bucket_gap_count, end - start)

    def finish_shard_run(self, bucket_name: str, run: Dict) -> None:
        """
        With the run lock held, after this process's shards: record the bucket's
        totals if every shard is done, or mark it failed if only failed shards are
        left and no one is scanning them.
        """
        current, shards = self.read_shard_run(bucket_name)
        if current is None or current["run_id"] != run["run_id"] or current.get("end_time"):
            return
        num_shards = current["num_shards"]
        unfinished = [n for n in range(num_shards) if shards.get(n, {}).get("state") != "done"]
        if unfinished:
            for n in unfinished:
                lock_object = self.shard_lock_object(bucket_name, n)
                if not self.acquire_lock(lock_object):
                    logger.info("%s: %i of %i index shards done, others are still being scanned",
                                bucket_name, num_shards - len(unfinished), num_shards)
                    return
                self.release_lock(lock_object)
        totals: Dict[str, int] = defaultdict(int)
        for state in shards.values():
            for field in ("rados_obj_count", "gap_count", "bucket_objects_processed", "bucket_objects_with_gaps",
                          "results_obj_count", "repeat_count", "repeat_checked", "repeat_unchecked"):
                totals[field] += int(state.get(field, 0) or 0)
        carry = current.get("carry", {})   # Results carried over from the last scan ( see join_shard_run )
        totals["results_obj_count"] += carry.get("obj_count", 0)
        totals["gap_count"] += carry.get("gap_count", 0)
        totals["bucket_objects_with_gaps"] += carry.get("objects_with_gaps", 0)
        totals["repeat_count"] += carry.get("repeat_count", 0)
        self.bucket_object_count = current.get("bucket_object_count", 0)
        self.bucket_gap_count = totals["gap_count"]
        self.bucket_objects_processed = totals["bucket_objects_processed"]
        self.bucket_objects_with_gaps = totals["bucket_objects_with_gaps"]
        self.bucket_repeat_count = totals["repeat_count"]
        self.bucket_repeat_checked = totals["repeat_checked"]
        self.bucket_repeat_unchecked = totals["repeat_unchecked"]
        now = round(time.time(), 3)
        total_time = now - current["start_time"]
        prefix = "" if self.do_gaps else "repeat_"   # A repeated data check alone keeps the gap scan's
        self.update_bucket(bucket_name, {f"{prefix}total_time_secs": round(total_time, 3),
                                         "shards_done": num_shards - len(unfinished),
                                         f"{prefix}objects_per_sec": round(totals["rados_obj_count"] / total_time, 1)
                                                                     if total_time > 0 else 0.0})
        self.record_results_count(bucket_name, {"results_obj_count": totals["results_obj_count"],
                                                "gap_count": totals["gap_count"], "repeat_count": totals["repeat_count"],
                                                "latest_scan": now, "shard_run": current["run_id"],
                                                "num_shards": num_shards, "carry_obj_count": carry.get("obj_count", 0)})
        if unfinished:
            failed = [shards[n] for n in unfinished if n in shards]
            first = next((s.get("error") for s in failed if s.get("error")), "not scanned")
            self.fail_bucket(bucket_name, totals["rados_obj_count"],
                             f"{len(unfinished)} of {num_shards} index shard(s) not scanned ( shard {unfinished[0]}: {first} ); "
                             "the next scan rescans only those")
            return
        self.end_bucket(bucket_name, totals["rados_obj_count"])
        current["end_time"] = now
        self.ceph.write_syncpool_omap(self.shard_state_object(bucket_name), "run", json.dumps(current))
        logger.info("Index shard run %s of %s finished: %i RADOS objects, %i gap(s)", current["run_id"], bucket_name,
                    totals["rados_obj_count"], totals["gap_count"])

    def shard_results_objects(self, bucket_name: str, header: Dict) -> List[str]:
        """The results objects of a bucket's index shard run, in shard order."""
        run, shards = self.read_shard_run(bucket_name)
        if run is None or run["run_id"] != header.get("shard_run"):
            return []
        carried = [self.results_object_name(bucket_name, i) for i in range(1, int(header.get("carry_obj_count", 0)) + 1)]
        return carried + [f"{self.RESULTS_OBJECT_NAME}.{bucket_name}:{run['run_id']}/{n}.{i}"
                          for n in sorted(shards) for i in range(1, int(shards[n].get("results_obj_count", 0)) + 1)]

    def count_scan(self) -> None:
        """Count a bucket scan, by the checks it makes, for the run summary."""
        if self.do_gaps and self.repeat_on():
            self.run_counts["scanned: gaps and repeated data"] += 1
        elif self.do_gaps:
            self.run_counts["scanned: gaps"] += 1
        else:
            self.run_counts["scanned: repeated data"] += 1

    def report_run(self) -> None:
        """Log how many buckets this run scanned ( by checks made ) and skipped ( by reason )."""
        counts = self.run_counts
        scanned = {k[9:]: v for k, v in counts.items() if k.startswith("scanned: ")}
        skipped = {k[9:]: v for k, v in counts.items() if k.startswith("skipped: ")}
        def detail(parts: Dict[str, int]) -> str:
            return f" ( {', '.join(f'{k}: {v}' for k, v in sorted(parts.items()))} )" if parts else ""
        line = (f"Run complete: {sum(scanned.values())} bucket(s) scanned{detail(scanned)}, "
                f"{sum(skipped.values())} skipped{detail(skipped)}")
        if counts.get("failed"):
            line += f", {counts['failed']} failed"
        if counts.get("failed index shards"):
            line += f", {counts['failed index shards']} index shard(s) failed"
        if counts.get("metadata upgraded"):
            line += f", {counts['metadata upgraded']} bucket sync state(s) upgraded"
        logger.critical(line)

    def report_repairs(self) -> None:
        """After the scan's repairs ( --repair ) are done: log any that failed."""
        if self.run_counts.get("check errors"):
            logger.critical("%i repeated data check(s) or repair(s) failed: see '-g'", self.run_counts["check errors"])

    @staticmethod
    def false_gap_suspect(rados_object: str, object_name: str, bucket_marker: Optional[str] = None) -> Optional[str]:
        """
        Whether a missing RADOS object may be one that 'bucket radoslist' lists but
        RGW never creates ( seen with Ceph 19.2.1 ):
        - "version": the head of a version, which a delete marker doesn't have
        - "olh": for a versioned object whose name starts with '_', radoslist lists
          its OLH under the index's escaped name, '_' + name ( so as '<marker>___name'
          for '_name' ), rather than the OLH's own, '<marker>__name'
        Either is confirmed by false_gaps.

        Args:
            rados_object (str): RADOS object name, from 'bucket radoslist'
            object_name (str): S3 object name, from 'bucket radoslist'
            bucket_marker (Optional[str]): The bucket's marker; None to take it from
                the head's name ( for recorded gaps )

        Returns:
            Optional[str]: "version", "olh", or None
        """
        name, instance = split_object_key(object_name)
        if instance is not None and instance != "null":
            suffix = f"__:{instance}_{name}"
            if rados_object.endswith(suffix) and rados_object[:-len(suffix)] \
                    and bucket_marker in (None, rados_object[:-len(suffix)]):
                return "version"
        if object_name.startswith("__"):
            suffix = f"__{object_name}"
            if rados_object.endswith(suffix) and rados_object[:-len(suffix)] \
                    and bucket_marker in (None, rados_object[:-len(suffix)]):
                return "olh"
        return None

    @staticmethod
    def index_entries(bucket_name: str, index_name: str) -> Optional[List[Dict]]:
        """The bucket index entries of an object ( 'bi list --object' ), or None on error."""
        proc = subprocess.run(["radosgw-admin", "bi", "list", f"--bucket={bucket_name}", f"--object={index_name}",
                               bi_list_max_entries()],
                              capture_output=True, check=False)
        if proc.returncode != 0:
            logger.warning("'bi list' of s3://%s/%s exited with code %i", bucket_name, index_name, proc.returncode)
            return None
        try:
            # The 'idx' of instance and OLH entries holds raw bytes ( e.g. 0x80 ), which
            # are not UTF-8; only the entries' names and instances are used.
            entries = json.loads(proc.stdout.decode("utf-8", "surrogateescape"))
        except json.JSONDecodeError as e:
            logger.warning("'bi list' of s3://%s/%s output is not valid JSON: %s", bucket_name, index_name, e)
            return None
        if isinstance(entries, list) and len(entries) >= BI_LIST_LIMIT:
            logger.warning("'bi list' of s3://%s/%s stopped at its limit of %i entries", bucket_name, index_name,
                           BI_LIST_LIMIT)
            return None
        return entries

    def false_gaps(self, bucket_name: str, suspects: List[Tuple[str, str]]) -> Dict[Tuple[str, str], str]:
        """
        Which of the missing RADOS objects false_gap_suspect picked out are not
        gaps at all ( anything that can't be confirmed stays a gap ):
        - "version": the version's bucket index entry is a delete marker ( one
          'bi list --object' per S3 object, run in parallel )
        - "olh": the OLH exists under its own name, with its 'user.rgw.olh.info'

        Args:
            bucket_name (str): The bucket
            suspects: ( S3 object name, RADOS object ) as listed by 'bucket radoslist'

        Returns:
            Dict: ( S3 object name, RADOS object ) -> why it is not a gap
        """
        found: Dict[Tuple[str, str], str] = {}
        versions = defaultdict(list)   # index name -> [ ( S3 object name, RADOS object, instance ) ]
        for object_name, rados_object in suspects:
            kind = self.false_gap_suspect(rados_object, object_name)
            if kind == "olh":
                olh = f"{rados_object[:-len(object_name) - 2]}_{object_name}"
                locator = f"{rados_object[:-len(object_name) - 2]}_{object_name[1:]}"
                if self.ceph.has_xattr(olh, "user.rgw.olh.info", locator):
                    found[(object_name, rados_object)] = f"listed under its index name; the OLH of '{object_name[1:]}' is {olh}"
            elif kind == "version":
                name, instance = split_object_key(object_name)
                # The index escapes a name starting with '_' with one more '_'
                versions["_" + name if name.startswith("_") else name].append((object_name, rados_object, instance))
        if versions:
            with ThreadPoolExecutor(8) as ex:
                entries = dict(zip(versions, ex.map(lambda n: self.index_entries(bucket_name, n), versions)))
            for index_name, items in versions.items():
                for object_name, rados_object, instance in items:
                    flags = [int(e.get("entry", {}).get("flags") or 0) for e in entries[index_name] or []
                             if e.get("type") in ("plain", "instance") and e.get("entry", {}).get("name") == index_name
                             and e.get("entry", {}).get("instance") == instance]
                    if flags and all(f & self.FLAG_DELETE_MARKER for f in flags):
                        found[(object_name, rados_object)] = "a delete marker ( it has no RADOS object )"
        return found

    def resolve_suspect_gaps(self, bucket_name: str) -> None:
        """Record the suspect gaps of a bucket's scan that are real ( see false_gaps )."""
        if not self.suspect_gaps:
            return
        found = self.false_gaps(bucket_name, self.suspect_gaps)
        for object_name, rados_object in self.suspect_gaps:
            if (object_name, rados_object) in found:
                logger.info("Not a gap: s3://%s/%s %s is %s", bucket_name, object_name, rados_object,
                            found[(object_name, rados_object)])
            else:
                self.add_result_entry(bucket_name=bucket_name, object_name=object_name, rados_object=rados_object)
        if found:
            logger.info("%i RADOS object(s) listed by 'bucket radoslist' for s3://%s are not gaps", len(found), bucket_name)
        self.suspect_gaps = []

    def start_repairs(self, repairer: "RepeatedDataRepairer") -> None:
        """
        Check ( and, if the repairer applies them, repair ) the repeated data the scan
        finds, on a thread of their own so the scan never waits for them.  Each
        bucket's objects are handed over as one batch when its scan ends, so the
        bucket's index is listed for the source search once per scanned bucket.

        Args:
            repairer (RepeatedDataRepairer): Confirms, searches and repairs
        """
        self.repairer = repairer
        self.repair_queue = queue.Queue()
        self.repair_thread = threading.Thread(target=self.repair_worker, name="repeated-data-repair", daemon=True)
        self.repair_thread.start()

    def queue_repairs(self, bucket_name: str) -> None:
        """Hand the repeated data found in a bucket's scan to the repair thread."""
        if self.repair_queue is not None and self.repair_pending:
            logger.info("Queueing %i repeated data object(s) in %s for checking", len(self.repair_pending), bucket_name)
            self.repair_queue.put((bucket_name, self.repair_pending))
        self.repair_pending = []

    def repair_worker(self) -> None:
        """The repair thread: check one bucket's repeated data at a time, and store the results."""
        while True:
            item = self.repair_queue.get()
            if item is None:
                return
            bucket_name, items = item
            try:
                records = self.repairer.process(items)
                self.store_checks(bucket_name, records)
                self.count_check_errors(records)
            except Exception as e:  # pylint: disable=broad-exception-caught  # keep checking other buckets
                logger.error("Repeated data checks for %s failed: %s", bucket_name, e)
                self.run_counts["check errors"] += len(items)

    def finish_repairs(self) -> None:
        """Wait for the repair thread to check every queued bucket, then stop it."""
        if self.repair_thread is None:
            return
        pending = self.repair_queue.qsize()
        if pending:
            logger.info("Scan done, waiting for repeated data checks of %i bucket(s)", pending)
        self.repair_queue.put(None)
        self.repair_thread.join()
        self.repair_thread = None
        self.repair_queue = None

    def count_check_errors(self, records: List[Dict]) -> None:
        """Count the repeated data checks that could not be made, and repairs that failed ( see exit_status )."""
        self.run_counts["check errors"] += sum(
            1 for rec in records if rec["status"] == "ERROR" or rec.get("source", {}).get("status") == "ERROR"
            or rec.get("repair", {}).get("status") == "FAILED")

    def exit_status(self) -> int:
        """
        The process's exit status: 1 if a bucket's scan or an index shard's scan
        failed, a stored result could not be verified ( -x ), or a repeated data check
        or repair failed; else 0.
        """
        counts = self.run_counts
        return 1 if counts.get("failed") or counts.get("failed index shards") or counts.get("verify errors") \
            or counts.get("check errors") else 0

    def store_checks(self, bucket_name: str, records: List[Dict]) -> None:
        """
        Store repeated data check records in repeat-checks.<bucket>, keyed by object name.
        They are removed with the bucket's results ( e.g. when it is rescanned ).
        """
        if records:
            now = round(time.time(), 3)
            for rec in records:
                rec["checked"] = now
            self.ceph.write_syncpool_omap_multi(f"{self.CHECKS_OBJECT_PREFIX}{bucket_name}",
                                                {rec["key"]: rec for rec in records})

    def read_checks(self, bucket_name: str) -> Dict[str, Dict]:
        """The stored repeated data check records of a bucket, by object name."""
        checks_object = f"{self.CHECKS_OBJECT_PREFIX}{bucket_name}"
        if not self.ceph.stat_syncpool_object(checks_object):
            return {}
        return {k: v for k, v in self.ceph.read_syncpool_omap_vals(checks_object).items() if isinstance(v, dict)}

    @staticmethod
    def check_outcome(rec: Dict) -> str:
        """
        One word for what became of a repeated data check, for counts: the repair
        status if it got that far, else why not.
        """
        if "repair" in rec:
            return rec["repair"]["status"].lower()
        source = rec.get("source", {}).get("status")
        if rec.get("status") == "CONFIRMED" and source in ("NOT FOUND", "DAMAGED"):
            return "no source"
        return str(rec.get("status", "unknown")).lower()

    def check_repeat_group(self, bucket_name: str, group: Dict, waiter: Optional[InflightTracker] = None) -> None:
        """
        With --check-repeat, hand one S3 object to the RepeatChecker once every stat
        of its group has reported.  Called only from the resolver thread.

        Only a single-part object whose head is larger than the repeat period can
        hold repeated data in its head.  Multipart objects are not checked ( their
        head holds no data ), nor groups without exactly one head of known size:
        a missing head is a gap, and a versioned object's OLH ( no data ) is listed
        on its own.

        Args:
            bucket_name (str): Name of the bucket being scanned
            group (Dict): The S3 object's RADOS objects and their sizes
            waiter (InflightTracker): Counts the scan's objects until checked
        """
        checker = self.repeat_checker
        if checker is None or not self.do_repeat or group["multipart"] or len(group["heads"]) != 1:
            return
        head = group["heads"][0]
        head_size = group["sizes"].get(head)
        if head_size is None or head_size <= checker.period:
            return
        tails = sorted(group["tails"], key=RepeatChecker.stripe_number)
        if any(t not in group["sizes"] for t in tails):
            with self.results_lock:
                self.bucket_repeat_unchecked += 1
            logger.info("Unable to check s3://%s/%s for repeated data: a tail is missing or failed its stat",
                        bucket_name, group["object"])
            return
        with self.results_lock:
            self.bucket_repeat_checked += 1
        item = {"bucket": bucket_name, "object": group["object"], "head": head, "size": head_size,
                "locator": group.get("locator", ""),
                "tails": [(t, group["sizes"][t]) for t in tails]}
        checker.submit(item, self.record_repeat_check, waiter)

    def record_repeat_check(self, item: Dict, result: Dict) -> None:
        """Record the RepeatChecker's result for one S3 object ( runs on a checker thread )."""
        if result["status"] == "repeated":
            logger.debug("[REPEATED DATA] s3://%s/%s %s", item["bucket"], item["object"], result)
            entry = {k: result[k] for k in ("rados_object", "size", "period", "etag", "md5")}
            if item["tails"]:
                entry["tails"] = [t for t, _ in item["tails"]]
            self.add_repeat_entry(item["bucket"], item["object"], entry)
        elif result["status"] == "error":
            with self.results_lock:
                self.bucket_repeat_unchecked += 1
            logger.warning("Unable to check s3://%s/%s for repeated data: %s", item["bucket"], item["object"],
                           result.get("detail"))
        elif result["status"] == "changed":
            logger.info("s3://%s/%s changed while being checked for repeated data", item["bucket"], item["object"])

    def check_rados_objects(self, bucket_name: str, bucket_marker: str,
                            items: Iterable[Tuple[str, str, Optional[bool], Optional[str], bool]],
                            progress: "ScanProgress") -> int:
        """
        Stat RADOS objects and record the missing ones as gaps ( and, with
        --check-repeat, check the data of single-part objects ).  The RADOS objects
        of an S3 object must come together, as 'bucket radoslist' lists them.

        Args:
            bucket_name (str): Name of the bucket
            bucket_marker (str): Its marker
            items: ( RADOS object, S3 object key as 'bucket radoslist' prints it,
                   whether it is the head ( None: work it out ), its RADOS locator
                   ( None: work it out ), whether a new key counts as an S3 object )
            progress (ScanProgress): Updated with the count, for the heartbeat

        Returns:
            int: RADOS objects submitted
        """
        # Stats complete in any order and are handled as they complete, rather than
        # waited on in submission order ( where one slow stat held up all behind it ):
        # - The submitting thread takes a slot ( at most max_inflight in flight, across
        #   the process's parallel scans ) and submits the first-pool stat with a callback.
        # - The callback runs on a librados thread and must not block: if the object
        #   exists ( nearly always ) it just frees the slot; otherwise it hands the
        #   completion to the resolver.
        # - The resolver thread does everything that can block or touches results:
        #   checking the remaining pools, retries, and recording gaps.  It is the only
        #   thread of this scan that writes gaps.
        tracker = InflightTracker(None, parent=self.owner.register_scan(progress))
        repeat_waiter = InflightTracker(None)   # This scan's objects queued for the RepeatChecker
        unresolved = queue.SimpleQueue()
        bucket_rados_obj_count = 0
        last_user_object_processed = None

        # Repeated data check ( --check-repeat ): each S3 object's RADOS objects come
        # together, so they are grouped by S3 object name, and once every stat of a
        # group has reported, a single-part object whose head is larger than the repeat
        # period is handed to the RepeatChecker's threads ( see check_repeat_group ),
        # which read its data.
        group_lock = threading.Lock()

        def note_size(group: Optional[Dict], rados_object: str, size: Optional[int]) -> bool:
            """Record one stat's size ( None: missing or failed ); True if that completed the group."""
            if group is None:
                return False
            with group_lock:
                if size is None:
                    group["incomplete"] = True
                else:
                    group["sizes"][rados_object] = size
                group["pending"] -= 1
                return group["pending"] == 0 and group["closed"]

        self.suspect_gaps = []   # Written only by the resolver; see check_aio_result

        def make_callback(rados_object: str, user_object: str, group: Optional[Dict], locator: str):
            def on_stat(completion, size, _mtime) -> None:
                try:
                    if completion.get_return_value() == 0:
                        try:
                            if note_size(group, rados_object, size):
                                unresolved.put(("check", group))   # Checked by the resolver, which records results
                        finally:
                            tracker.release()
                        return
                except Exception:  # pylint: disable=broad-exception-caught  # never raise into librados
                    pass
                unresolved.put(("stat", completion, rados_object, user_object, group, locator))
            return on_stat

        def check_group(group: Dict) -> None:
            self.check_repeat_group(bucket_name, group, repeat_waiter)

        def resolver() -> None:
            while True:
                item = unresolved.get()
                if item is None:
                    break
                if item[0] == "check":
                    try:
                        check_group(item[1])
                    except Exception as e:  # pylint: disable=broad-exception-caught
                        logger.error("Error checking s3://%s/%s for repeated data: %s", bucket_name, item[1]["object"], e)
                    continue
                _, completion, rados_object, user_object, group, locator = item
                try:
                    size = self.check_aio_result({"stat_op": [completion], "rados_object": rados_object,
                                                  "bucket": bucket_name, "user_object": user_object, "poolidx": 0,
                                                  "locator": locator, "marker": bucket_marker})
                    if note_size(group, rados_object, size):
                        check_group(group)
                except Exception as e:  # pylint: disable=broad-exception-caught
                    self.bucket_stat_errors += 1
                    logger.error("Error checking %s: %s", rados_object, e)
                finally:
                    tracker.release()

        def close_group(group: Optional[Dict]) -> None:
            """No more RADOS objects for this group: check it now if its stats are all in."""
            if group is None:
                return
            with group_lock:
                group["closed"] = True
                done = group["pending"] == 0
            if done:
                unresolved.put(("check", group))

        resolver_thread = threading.Thread(target=resolver, daemon=True)
        resolver_thread.start()
        group = None

        try:
            for rados_object, object_key, is_head, locator, counted in items:
                if object_key != last_user_object_processed:
                    # In a versioned bucket, an object's OLH ( '<marker>_<name>' alone, under
                    # the plain name ) is listed just before its versions ( 'name[instance]' ):
                    # count the versions, as 'bucket stats' does, not the OLH too.  ( For a
                    # name starting with '_', 'bucket radoslist' lists the OLH under '_' + name. )
                    name, instance = split_object_key(object_key)
                    if instance is not None and group is not None \
                            and group["object"] in (name, "_" + name if name.startswith("_") else name) \
                            and len(group["heads"]) + len(group["tails"]) == 1:
                        self.bucket_objects_processed -= 1
                    if counted:
                        self.bucket_objects_processed += 1
                    last_user_object_processed = object_key
                    close_group(group)
                    group = {"object": object_key, "heads": [], "tails": [], "multipart": False, "locator": "",
                             "sizes": {}, "pending": 0, "closed": False, "incomplete": False}

                bucket_rados_obj_count += 1
                progress.count = bucket_rados_obj_count  # Reported by the heartbeat

                if is_head is None:
                    is_head = is_head_object(rados_object, object_key, bucket_marker)
                if locator is None:
                    locator = head_locator(rados_object, object_key, bucket_marker) if is_head else ""
                with group_lock:
                    if is_head:
                        group["heads"].append(rados_object)
                        group["locator"] = locator
                    else:
                        group["tails"].append(rados_object)
                        if "__multipart_" in rados_object:
                            group["multipart"] = True
                    group["pending"] += 1

                tracker.acquire()   # Blocks while max_inflight stats are outstanding
                try:
                    self.ceph.aio_stat_first_pool(rados_object, make_callback(rados_object, object_key, group, locator),
                                                  locator)
                except BaseException:
                    tracker.release()   # Never submitted: no callback will free its slot
                    raise
            close_group(group)
        finally:
            # Always wait for every submitted stat to be resolved, even if submission
            # raised: callbacks still reference this scan's state.  Then stop the resolver.
            tracker.wait_idle()
            unresolved.put(None)
            resolver_thread.join()
            if self.repeat_checker is not None:
                self.repeat_checker.wait(repeat_waiter)   # Every object handed over by the resolver checked and recorded
            self.owner.unregister_scan(progress)
            try:
                self.resolve_suspect_gaps(bucket_name)
            except Exception as e:  # pylint: disable=broad-exception-caught
                # Unconfirmed: keep them as gaps
                logger.error("Error checking the possible false gaps of %s: %s", bucket_name, e)
                for object_name, rados_object in self.suspect_gaps:
                    self.add_result_entry(bucket_name=bucket_name, object_name=object_name, rados_object=rados_object)
                self.suspect_gaps = []
        return bucket_rados_obj_count

    def scan_bucket(self, bucket_name: str) -> None:
        """
        Scan a single bucket for gaps.  The caller must hold the bucket's lock.

        Args:
            bucket_name (str): Name of the bucket to scan
        """
        logger.info("Processing %s", bucket_name)
        self.processed_bucket_count += 1

        bucket_rados_obj_count = 0
        start_time = round(time.time(),3)
        self.start_bucket(bucket_name,self.match)

        with subprocess.Popen(self.BUCKET_STATS_COMMAND + [f"--bucket={bucket_name}"], bufsize=1048576,
                              shell=False, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as bsl:
            bsl_data, _ = bsl.communicate()

        # A failed stats call must not be mistaken for an empty bucket.
        if bsl.returncode != 0:
            self.fail_bucket(bucket_name, bucket_rados_obj_count, f"'bucket stats' exited with code {bsl.returncode}")
            return None
        try:
            bucket_stats = json.loads(bsl_data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            self.fail_bucket(bucket_name, bucket_rados_obj_count, f"'bucket stats' output is not valid JSON: {e}")
            return None

        # A bucket with no objects has no 'rgw.main' usage category.
        num_objects = bucket_stats.get('usage', {}).get('rgw.main', {}).get('num_objects', 0)
        if num_objects == 0:
            logger.debug("Bucket %s has zero objects.  Skipping.", bucket_name)
            now_time = round(time.time(),3)
            self.output_status(bucket_name, bucket_rados_obj_count, now_time - start_time)
            prefix = "" if self.do_gaps else "repeat_"
            self.update_bucket(bucket_name, { f"{prefix}total_time_secs": round(now_time - start_time,3),
                                              f"{prefix}objects_per_sec": 0.0 })
            self.end_bucket(bucket_name,bucket_rados_obj_count)
            return None

        self.bucket_object_count=num_objects
        self.update_bucket(bucket_name, { "bucket_object_count": self.bucket_object_count } )
        self.touch_sync_state(bucket_name, 0, 0)

        malformed_lines = 0
        bare_objects = 0
        bucket_marker = bucket_stats.get('marker', '')

        def radoslist_items(stdout) -> Iterator[Tuple[str, str, Optional[bool], Optional[str], bool]]:
            nonlocal malformed_lines, bare_objects
            for kind, raw_object, raw_key in iter_radoslist(stdout, bucket_marker):
                if kind == "bare":
                    # A part of an incomplete multipart upload: not an S3 object
                    bare_objects += 1
                    logger.debug("'bucket radoslist' listed %r without an object name: not checked", raw_object)
                    continue
                object_data = None
                if kind == "object" and raw_object and raw_key:
                    try:
                        object_data = (raw_object.decode("utf-8"), raw_key.decode("utf-8"))
                    except UnicodeDecodeError:
                        pass
                if object_data is None:
                    malformed_lines += 1
                    logger.warning("Unexpected 'bucket radoslist' output for %s: %r", bucket_name,
                                   raw_object if raw_key is None else raw_object + RADOSLIST_FS + raw_key)
                    continue
                if self.match and not object_data[1].startswith(self.match):
                    continue
                yield object_data[0], object_data[1], None, None, True

        progress = ScanProgress(bucket_name, start=start_time)
        with subprocess.Popen(self.BUCKET_RADOSLIST_COMMAND + [f"--bucket={bucket_name}"], bufsize=1048576, shell=False, \
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as brl:
            bucket_rados_obj_count = self.check_rados_objects(bucket_name, bucket_marker,
                                                              radoslist_items(brl.stdout), progress)
        if bare_objects:
            logger.info("Bucket %s: %i RADOS object(s) of incomplete multipart uploads listed without a name: "
                        "not checked", bucket_name, bare_objects)

        # Gaps found so far are real, so keep them even if the scan failed.
        self.write_result_object(bucket_name, final = True)

        now_time = round(time.time(),3)
        self.output_status(bucket_name, bucket_rados_obj_count, now_time - start_time)

        total_time = now_time - start_time
        # Whole-bucket average: RADOS objects submitted over the full scan time (including 'bucket stats').
        objects_per_sec = round(bucket_rados_obj_count / total_time, 1) if total_time > 0 else 0.0
        prefix = "" if self.do_gaps else "repeat_"   # A repeated data check alone keeps the gap scan's
        self.update_bucket(bucket_name, { f"{prefix}total_time_secs": round(total_time,3),
                                          f"{prefix}objects_per_sec": objects_per_sec })
        if brl.returncode != 0:
            self.fail_bucket(bucket_name, bucket_rados_obj_count, f"'bucket radoslist' exited with code {brl.returncode}")
        elif malformed_lines:
            self.fail_bucket(bucket_name, bucket_rados_obj_count, f"{malformed_lines} unparseable 'bucket radoslist' line(s)")
        elif self.bucket_stat_errors:
            self.fail_bucket(bucket_name, bucket_rados_obj_count, f"{self.bucket_stat_errors} rados object(s) could not be stat'd")
        else:
            self.end_bucket(bucket_name,bucket_rados_obj_count)
        return None

    def iter_all_buckets(self) -> Iterator[str]:
        """
        Stream every bucket name from 'radosgw-admin bucket list' without holding the
        whole listing in memory.

        The output is parsed incrementally as a JSON array of strings, one element at a
        time with json's own decoder, so escapes (\\", \\\\, \\uXXXX, surrogate pairs) are
        decoded correctly and the layout/whitespace of the output does not matter.
        Elements split across read boundaries, including multi-byte UTF-8 characters,
        are handled.  Anything that is not a well formed array of strings (truncated
        output, trailing comma, non-string element, trailing data), or a non-zero exit
        code, raises BucketListError rather than silently yielding a partial list.

        Yields:
            str: Bucket names, in listing order

        Raises:
            BucketListError: If the command fails or its output is malformed
        """
        whitespace = " \t\n\r"
        decoder = json.JSONDecoder()
        with subprocess.Popen(self.BUCKET_LIST_COMMAND, bufsize=1048576, shell=False,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as bl:
            # The text wrapper's incremental decoder keeps multi-byte characters intact across reads.
            reader = io.TextIOWrapper(bl.stdout, encoding="utf-8", errors="strict")
            buf = ""
            pos = 0
            eof = False
            state = "start"   # start -> first -> (element -> after)* -> end
            consumed = 0      # characters consumed before buf[0], for error messages

            def fill() -> bool:
                """Append the next chunk to buf, dropping the consumed prefix.  False at EOF."""
                nonlocal buf, pos, eof, consumed
                if eof:
                    return False
                try:
                    chunk = reader.read(self.BUCKET_LIST_READ_SIZE)
                except UnicodeDecodeError as e:
                    raise BucketListError(f"'bucket list' output is not valid UTF-8: {e}") from e
                if not chunk:
                    eof = True
                    return False
                consumed += pos
                buf = buf[pos:] + chunk
                pos = 0
                return True

            try:
                while True:
                    # Skip whitespace, reading more as needed.
                    while True:
                        while pos < len(buf) and buf[pos] in whitespace:
                            pos += 1
                        if pos < len(buf) or not fill():
                            break

                    if pos >= len(buf):  # EOF
                        if state != "end":
                            raise BucketListError("'bucket list' output ended before the closing ']' (truncated?)")
                        break

                    char = buf[pos]
                    where = consumed + pos
                    if state == "start":
                        if char != "[":
                            raise BucketListError(f"'bucket list' output is not a JSON array (found {char!r} at offset {where})")
                        pos += 1
                        state = "first"
                    elif state in ("first", "element"):
                        if char == "]" and state == "first":  # Empty array
                            pos += 1
                            state = "end"
                            continue
                        if char != '"':
                            raise BucketListError(f"Unexpected {char!r} in 'bucket list' output at offset {where}, expected a bucket name string")
                        # Decode one string, reading more if it is cut off at the end of the buffer.
                        while True:
                            try:
                                name, end_pos = decoder.raw_decode(buf, pos)
                                break
                            except json.JSONDecodeError as e:
                                # Only read more if the string is cut off at the end of the buffer
                                # (no closing quote yet, or an escape sequence split by the read);
                                # a genuinely invalid string (bad escape, raw control character)
                                # fails immediately.
                                cut_off = e.msg.startswith("Unterminated string") or e.pos >= len(buf) - 12
                                if not cut_off or not fill():
                                    raise BucketListError(f"Invalid or truncated bucket name in 'bucket list' output at offset {where}: {e.msg}") from e
                        pos = end_pos
                        state = "after"
                        if name:
                            yield name
                        else:
                            logger.warning("Skipping empty bucket name in 'bucket list' output at offset %i", where)
                    elif state == "after":
                        if char == ",":
                            state = "element"
                        elif char == "]":
                            state = "end"
                        else:
                            raise BucketListError(f"Unexpected {char!r} in 'bucket list' output at offset {where}, expected ',' or ']'")
                        pos += 1
                    else:  # end
                        raise BucketListError(f"Unexpected data after the end of the 'bucket list' array at offset {where}")
            except BucketListError:
                # If the command itself failed, its exit code is the more useful error.
                if eof and bl.wait() != 0:
                    raise BucketListError(f"'bucket list' exited with code {bl.returncode}") from None
                raise

        if bl.returncode != 0:
            raise BucketListError(f"'bucket list' exited with code {bl.returncode}")

    def process_list(self, bucket_list: List = None, exclude_bucket_list: List = None) -> None:
        """
        Process a list of buckets for gap detection.

        Args:
            bucket_list (List): List of bucket names to process (None for all)
            exclude_bucket_list (List): List of bucket names to exclude from processing
        """
        if not isinstance(exclude_bucket_list, List):
            exclude_bucket_list = []

        if not isinstance(bucket_list, List):
            bucket_list = []

        if len(bucket_list) > 0:
            logger.info("Starting processing of %i bucket(s)", len(bucket_list))
            with self.startup_lock():
                self.populate_sync_objects(1, len(bucket_list))
            self.start_heartbeat()

            for bucket in bucket_list:
                if bucket not in exclude_bucket_list:
                    self.process_bucket(bucket)
                else:
                    logger.debug("Found %s in exclude_bucket_list, skipping.", bucket)
            self.report_run()
            return None

        # If we get here, we're processing -all- buckets.  The listing is streamed
        # twice, rather than held in memory, so memory use does not grow with the
        # bucket count: once to count buckets (which sizes the sync shards), then again
        # to process them.  Buckets created or deleted between the two listings are
        # simply picked up or skipped; the count only sizes shards and reports.
        #
        # Buckets are processed in listing order: concurrent instances coordinate
        # through the per-bucket scan lock, so the list does not need to be randomized.
        try:
            self.total_bucket_count = sum(1 for _ in self.iter_all_buckets())
        except BucketListError as e:
            logger.critical("Unable to list buckets: %s.  Exiting.", e)
            sys.exit(1)
        logger.info("Starting processing of %i bucket(s)", self.total_bucket_count)

        self.shard_count = int(self.total_bucket_count/400) + 1
        with self.startup_lock():
            self.populate_sync_objects(self.shard_count, self.total_bucket_count)
        self.start_heartbeat()

        try:
            for bucket in self.iter_all_buckets():
                if bucket not in exclude_bucket_list:
                    self.process_bucket(bucket)
                else:
                    logger.debug("Found %s in exclude_bucket_list, skipping.", bucket)
        except BucketListError as e:
            logger.critical("Bucket listing failed part way through processing: %s.  Exiting.", e)
            self.report_run()
            sys.exit(1)

        self.report_run()
        return None

# End class CephGapScanner

# Index shard scanning ( --per-shard ): list a bucket's RADOS objects one bucket index
# shard at a time, instead of 'bucket radoslist', so several threads and processes can
# scan one huge bucket at once.  IndexShardLister collects a shard's RADOS objects;
# IndexShardScan checks them; CephGapScanner.process_bucket_shards coordinates.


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


# Repeated data ( issue #16 ): detection ( RepeatChecker ), confirmation, source search
# and RADOS-level repair ( RepeatedDataRepairer )


def main() -> int:
    """
    Main entry point for the rgw-gap-list tool.

    This script performs gap analysis on Ceph RGW S3 buckets by stat'ing
    all RADOS objects which are referenced by bucket index entries to
    identify missing objects.

    The script supports various modes of operation:
    - Gap detection and process state reporting
    - Result reporting and verification

    Command line arguments control the behavior of the gap scanner, including
    which buckets to process, how to filter results, and where to store synchronization
    data.
    """

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    parser = argparse.ArgumentParser(description="Multi-run / Multi-host capable rgw-gap-list tool")
    parser.add_argument("-a", "--maxage",  default = 7*86400, type=int,
                        help="Maximum age (in seconds) of a bucket's last gap scan ( and with --check-repeat, of its last "
                             "repeated data check ) before it is made again.  Default 7 days.")
    parser.add_argument("-b", "--bucketlist",  default = '', help="Optional: Bucket(s) to operate on, default is all buckets, quoted space separated list is supported. Supercedes -l.")
    parser.add_argument("-e", "--excludelist",  default = '', help="Optional: Bucket(s) to skip, default is process all buckets, quoted space separated list is supported. Supercedes -f.")
    parser.add_argument("-f", "--excludefile", default = '', help="Optional: File with list of bucket(s) to skip, should be one bucket name per line.")
    parser.add_argument("-c", "--conf", default = '/etc/ceph/ceph.conf', help="Ceph conf file to use, default '/etc/ceph/ceph.conf'")
    parser.add_argument("--ceph_client_name", default = 'client.admin', help="Ceph client name to use, default 'client.admin'")
    parser.add_argument("--ceph_client_keyring", default = None,
                        help="Ceph client keyring to use.  Default: librados' search path for the client name, "
                             "e.g. '/etc/ceph/ceph.client.admin.keyring' for client.admin")
    parser.add_argument("-d", "--delete",  default = False, action="store_true",
                        help="Remove all sync, results and leftover lock objects, then Exit. Used to clear all synchronized "
                             "bucket status data and gap results.  Refused while other processes are active.")
    parser.add_argument("-g", "--gaps",  default = False, action="store_true", help="Dump the gap and repeated data results from RADOS object contents.  All other options are ignore ( except -j )")
    parser.add_argument("-i", "--inflight",  default = 15000, type=int,
                        help="Maximum number of in-flight ops to allow without a response.  With -x, the number of "
                             "objects being verified, each with one stat per data pool.  Default: 15000")
    parser.add_argument("-l", "--listfile", default = '', help="Optional: Bucket list file, should be one bucket name per line.")
    parser.add_argument("-m", "--match", default = '', help="Specify a prefix match for the object names.  Only objects matching this prefix will be checked for gaps.")
    # Deprecated no-op: buckets are no longer randomized.  Still accepted so existing
    # command lines (e.g. OPTS in /etc/default/rgw-gap-list) keep working.
    parser.add_argument("-n", "--norandom", default = False, action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("-N", "--namespace", default = 'rgw-gap-list', help="What namespace to use for sync / results objects. Default: rgw-gap-list")
    parser.add_argument("-p", "--pool", default = None,
                        help=f"Bucket Data Pool(s), default '{DEFAULT_POOLS}', quoted space separated list is supported.  "
                             "An empty value means the default.  Each pool named must exist; a missing default pool is "
                             "skipped with a warning.")
    parser.add_argument("--promexport",  default = False, action="store_true", help="Prometheus Export.  All other processing and output options are ignored if this flag is specified.")
    parser.add_argument("-s", "--syncpool", default = 'default.rgw.buckets.index', help="Synchronization / Queuing pool for the script to use, default 'default.rgw.buckets.index'.")
    parser.add_argument("-r", "--report",  default = False, action="store_true", help="Generate bucket scrub metadata report.")
    parser.add_argument("-j", "--json",  default = False, action="store_true", help="Use JSON format for bucket scrub metadata report. Only considered with -g, -r and -x")
    parser.add_argument("-v", "--verbosity", default = 0, action="count", help="Optional: Verbosity level, multiple -v's are supported for higher verbosity, example: -vvv")
    parser.add_argument("-x", "--verify", default = False, action="store_true", help="Used to verify the results from a prior run: missing objects are stat'd again, and repeated data re-checked.")
    parser.add_argument("--check-repeat", default = False, action="store_true",
                        help="While scanning, also check the data of each single-part object whose head is larger than the repeat "
                             "period, for the CopyObject damage of issue #16: data repeating its first period bytes, not matching "
                             "its ETag.  Reads 64 KiB twice per such object, and only when those match the head and any "
                             "tails ( the tails for the MD5: only the head is damaged )")
    parser.add_argument("--rgw_get_obj_max_req_size", default = None, type=parse_size, metavar="SIZE",
                        help="With --check-repeat: the repeat period, the rgw_get_obj_max_req_size the damaged copies were made with "
                             "( K / M / G suffixes accepted ).  Default 4M.  Give it explicitly if the cluster's value was changed, "
                             "e.g. as a workaround: the damage follows the value at the time of the copy")
    parser.add_argument("--source-search", default = False, action="store_true",
                        help="With -x: confirm each repeated data object against its manifest and ETag, search its bucket for an "
                             "intact source ( the same ETag and size, its data matching the ETag ) and plan its repair ( dry run: "
                             "nothing is written ).  One 'bi list' per bucket")
    parser.add_argument("--repair", default = False, action="store_true",
                        help="Repair repeated data at the RADOS level: as --source-search, then write an intact source's data over "
                             "the damaged head's data, and check the object's MD5 against its ETag.  With -x, repairs the stored "
                             "results; while scanning ( requires --check-repeat and --yes-i-really-really-mean-it ), repairs what "
                             "the scan finds, on a separate thread")
    parser.add_argument("--source-bucket", default = None, metavar="BUCKET",
                        help="With -x --repair and a single bucket in -b: also search this bucket for sources ( e.g. the bucket "
                             "the damaged objects were copied from )")
    parser.add_argument("--yes-i-really-really-mean-it", default = False, action="store_true",
                        help="Confirm --repair while scanning: repeated data is repaired without review")
    parser.add_argument("--per-shard", default = None, nargs="?", const=97, type=int, metavar="MIN_SHARDS",
                        help="Scan buckets with at least MIN_SHARDS ( default 97 ) bucket index shards one index shard at "
                             "a time, instead of with 'bucket radoslist': several threads and processes scan one bucket at "
                             "once.  Needs ceph-dencoder.")
    parser.add_argument("--shard-jobs", default = 4, type=int, metavar="N",
                        help="With --per-shard, index shards scanned at once by this process.  Default 4.")
    args = parser.parse_args()

    scanning = not (args.promexport or args.gaps or args.report or args.delete or args.verify)
    if args.promexport or args.gaps or args.report or args.delete:
        if args.source_search or args.repair:
            parser.error("--source-search and --repair are used with -x ( or --repair with a scan ), not with -g, -r, -d or --promexport")
    if args.check_repeat and not scanning:
        parser.error("--check-repeat is a scan option ( -x re-checks the stored results with their own period )")
    if args.rgw_get_obj_max_req_size is not None and not args.check_repeat:
        parser.error("--rgw_get_obj_max_req_size is only used with --check-repeat")
    if args.source_search and not args.verify:
        parser.error("--source-search is used with -x ( a scan with --repair always searches )")
    if args.repair and scanning and not args.check_repeat:
        parser.error("--repair while scanning repairs what --check-repeat finds: add --check-repeat")
    if args.repair and scanning and not args.yes_i_really_really_mean_it:
        parser.error("--repair while scanning writes to S3 objects' data without review.  Review first with "
                     "'-x --source-search', repair with '-x --repair', or add --yes-i-really-really-mean-it")
    if args.per_shard is not None:
        if not scanning:
            parser.error("--per-shard is a scan option")
        if args.per_shard < 1:
            parser.error("--per-shard MIN_SHARDS must be at least 1")
        if shutil.which("ceph-dencoder") is None:
            parser.error("--per-shard needs ceph-dencoder ( package ceph-base or ceph-common ), to decode RGW manifests")
    if args.shard_jobs < 1:
        parser.error("--shard-jobs must be at least 1")
    if args.shard_jobs != 4 and args.per_shard is None:
        parser.error("--shard-jobs is used with --per-shard")
    if args.source_bucket is not None:
        if not (args.verify and args.repair):
            parser.error("--source-bucket is only used with -x --repair")
        if len(args.bucketlist.split()) != 1:
            parser.error("--source-bucket needs exactly one bucket in -b: the bucket whose objects are repaired")
        if not BUCKET_NAME_RE.match(args.source_bucket):
            parser.error(f"invalid bucket name {args.source_bucket!r} for --source-bucket")

    debug_level = min([len(LOG_LEVELS)-1,args.verbosity])

    logging.basicConfig(
        level=LOG_LEVELS[debug_level],
        format=f'%(asctime)s {os.getpid()}.{os.uname().nodename} %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler()
        ]
    )

    bucket_list = []
    exclude_bucket_list = []
    def parse_bucket_names(names: List[str], source: str) -> List[str]:
        """
        Validate bucket names from an option or file, warning about each invalid one.
        Empty entries ( e.g. blank lines ) are skipped silently.
        """
        valid = []
        for name in names:
            if not name:
                continue
            if BUCKET_NAME_RE.match(name):
                valid.append(name)
            else:
                # Printed rather than logged: it is feedback on the user's own input and
                # must be visible at the default verbosity (which only logs CRITICAL).
                print(f"WARNING: Ignoring invalid bucket name {name!r} from {source}", file=sys.stderr)
        if not valid:
            logger.critical("%s did not contain any valid bucket names.  Please confirm proper bucket names are present.", source)
            sys.exit(1)
        return valid

    def read_names(path: str, option: str) -> List[str]:
        """The lines of a bucket list file, or exit 1 if it can't be read."""
        try:
            with open(path, encoding="utf-8") as names:
                return [line.strip() for line in names]
        except (OSError, UnicodeDecodeError) as e:
            logger.critical("Unable to read the bucket file %s ( %s ): %s.  Exiting.", path, option, e)
            sys.exit(1)

    if args.excludelist.strip():
        exclude_bucket_list = parse_bucket_names(args.excludelist.split(), "the exclude bucket list (-e)")
    elif args.excludefile:
        exclude_bucket_list = parse_bucket_names(read_names(args.excludefile, "-f"), f"the exclude bucket file {args.excludefile}")

    if args.bucketlist.strip():
        bucket_list = parse_bucket_names(args.bucketlist.split(), "the bucket list (-b)")
    elif args.listfile:
        bucket_list = parse_bucket_names(read_names(args.listfile, "-l"), f"the bucket list file {args.listfile}")

    with CephClusterConnection(
            ceph_conf=args.conf,
            client_name=args.ceph_client_name,
            client_keyring=args.ceph_client_keyring,
            pool_names=((args.pool or "").strip() or DEFAULT_POOLS).split(),  # Empty value = default
            sync_pool=args.syncpool,
            namespace=args.namespace,
            pools_required=bool((args.pool or "").strip())
            ) as ceph:
        with CephGapScanner(ceph) as scanner:
            scanner.max_inflight = max(args.inflight,1)
            scanner.match = args.match
            scanner.max_age = max(0,int(args.maxage))
            scanner.json = args.json
            scanner.per_shard_min = args.per_shard
            scanner.shard_jobs = args.shard_jobs
            repairer = None
            if args.repair or args.source_search:
                repairer = RepeatedDataRepairer(ceph, repair=args.repair, source_bucket=args.source_bucket)
                scanner.repairer = repairer
            if args.check_repeat:
                scanner.repeat_checker = RepeatChecker(ceph, args.rgw_get_obj_max_req_size or 4 << 20)
            try:
                if args.promexport:
                    scanner.prometheus_exporter()
                elif args.gaps:
                    scanner.generate_gap_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list)
                elif args.report:
                    scanner.generate_report()
                elif args.delete:
                    with scanner.startup_lock():
                        scanner.delete_gap_objects()
                        scanner.delete_sync_objects()
                elif args.verify:
                    scanner.generate_gap_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list, verify=True)
                else:
                    if repairer is not None:
                        logger.warning("Repeated data found will be repaired ( --repair --yes-i-really-really-mean-it )")
                        scanner.start_repairs(repairer)
                    scanner.process_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list)
                    # Only after a normal finish: a signal or error exits without waiting
                    # ( a repair's write is a single atomic RADOS op )
                    scanner.finish_repairs()
                    scanner.report_repairs()
            except BrokenPipeError:
                # Redirect stdout to /dev/null to avoid a second BrokenPipeError at exit
                devnull = os.open(os.devnull, os.O_WRONLY)
                os.dup2(devnull, sys.stdout.fileno())
            finally:
                if repairer is not None:
                    repairer.close()
                if scanner.repeat_checker is not None:
                    scanner.repeat_checker.close()
            return scanner.exit_status()


if __name__ == "__main__":
    sys.exit(main())
