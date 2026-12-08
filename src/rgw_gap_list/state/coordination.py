"""
Coordinating processes and hosts: bucket and startup locks, the heartbeat, and
each process's published state ( its sync state entry ).
"""

import contextlib
import json
import os
import random
import sys
import threading
import time
from typing import Dict, Optional, Union

from ..scan.inflight import InflightTracker
from ..util import logger


class CoordinationMixin:
    """Locks, the heartbeat and the process's published state.  Part of CephGapScanner ( see scan/scanner.py )."""

    MYPID = os.getpid()
    MYHOST = os.uname().nodename
    HEARTBEAT_INTERVAL = 10   # Seconds between sync state refreshes / status logs while scanning
    HEARTBEAT_STALE_SECONDS = 120  # A process not seen for this long is considered dead
    LOCK_OBJECT_PREFIX = "lock."   # Per-bucket scan lock objects: lock.<bucket>
    LOCK_NAME = "rgw-gap-list-scan"
    STARTUP_LOCK_OBJECT = "sync-init"  # Serializes sync object setup / reset / deletion
    STARTUP_LOCK_SECONDS = 120         # Expiry if the holder dies; renewed during long setups
    STARTUP_LOCK_RENEW_EVERY = 30      # Seconds between renewals while holding it
    STARTUP_LOCK_MAX_WAIT = 600        # Give up waiting for another process's setup after this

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
        scan = self.current_scan   # The current bucket's counts ( none between buckets )
        counts = {k: getattr(scan, k, 0) for k in ("bucket_object_count", "bucket_objects_processed",
                                                    "bucket_objects_with_gaps", "bucket_gap_count",
                                                    "bucket_gap_results_obj_count")}
        sync_state = { "epoch": round(time.time(),3), "current_bucket": self.current_bucket, "bucket_object_count": counts["bucket_object_count"],
                        "bucket_objects_processed": counts["bucket_objects_processed"], "rados_obj_count": self.current_rados_obj_count,
                        "bucket_objects_with_gaps": counts["bucket_objects_with_gaps"], "gap_count": counts["bucket_gap_count"],
                        "bucket_counter": self.processed_bucket_count, "queue_size": self.current_qsize,
                        "objects_per_sec": round(self.current_rate, 1),
                        "total_buckets": self.total_bucket_count, "bucket_gap_results_obj_count": counts["bucket_gap_results_obj_count"],
                        "current_shards": sorted(p.shard for p in self.active_scans if p.shard is not None) }
        self.ceph.write_syncpool_omap(self.SYNC_OBJECT_NAME, f"{self.MYHOST}.{self.MYPID}" , json.dumps(sync_state))

    def rm_sync_state(self) -> None:
        """
        Remove the synchronization state for this process from the cluster.
        """
        self.ceph.remove_syncpool_omap_keys(self.SYNC_OBJECT_NAME, [ f"{self.MYHOST}.{self.MYPID}" ])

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
