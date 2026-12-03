#!/usr/bin/python3

"""
By: Michael J. Kidd (linuxkidd)
Last Revision: 2026-12-02
Version: 5.5.2

## Major version change log
v5.5.2: Correctness, coordination and robustness fixes:
        - Fixed a deadlock and lost gaps when an object had to be checked in
          more than one data pool; only ENOENT counts as a gap (other stat
          errors are retried, then mark the bucket scan FAILED)
        - Failed 'radosgw-admin' calls mark a bucket FAILED instead of clean
        - Gaps split across results objects are merged, not overwritten
        - Per-bucket exclusive RADOS locks: a bucket is never scanned twice
        - Startup lock serializes sync object setup / reset / deletion
        - Timer-based heartbeat (every 10s) replaces the every-10k-objects
          status update; status includes objects/s, stored per bucket too
        - Bucket list is streamed (flat memory use), no longer randomized;
          '-n' is accepted but ignored
        - Fixed FQDN hostnames, '-d' without sync objects, '--promexport'
          shard count and format, and time formatting in reports
        - '-N' short option for '--namespace'; empty / whitespace only '-b',
          '-e' and '-p' values mean the default
v5.3: Add client name/keyring support
v5.2: Added prometheus exporter
v5: Now multi-threaded ( separate submit / process threads )
v4: Now storing results in RADOS
v3: Now using async io
v2: Now in Python, performing RADOS stat on the backing objects
v1: Initial shell script, has performance limitations due to long running
    listing processes.

Performs a Rados Gateway Gap analysis

Over the years, there have been a couple of bugs which resulted in backing
user data being deleted for Ceph RGW S3 objects.  It's rare, but has happend.

There is a shell script tool available ( that I also wrote ) but it has a few
drawbacks:
- It must wait for a complete `radosgw-admin bucket radoslist` to complete
- It must wait for a complete `rados ls` on the bucket data pool to complete
- Then it compares the listings looking for gaps in `rados ls`
- It's prone to false positives which can be tedious for mere mortals to
  verify.

-- This can take a LONG time on large clusters, and it doesn't generate any
   usable output until both lists are complete and the comparison begins.

This python version attempts to address these shortcoming in the following way:
1. It runs on a per-bucket basis and generates usable output for each bucket
   along the way.
2. This script maintains state synchronization using dedicated objects in the
   bucket index pool in the 'rgw-gap-list' namespace (by default).
3. Since the state is synchronized via Ceph RADOS... multiple instances can be
   running in parallel, even across different hosts!
4. This script can also be ran with the '-r' option to generate a report of
   current running hosts, and state per bucket.
5. This script can verify its own results by passing the '-x' flag.

Usage can be had by passing '--help' to the script.

## Tips:
- I recommend using '-vv' the first time ( or any time ) to see what is going
  on.
- Get a report of current host activity and bucket scan states by passing '-r'
- You can force a rescan by passing '-a #' with a value in seconds to consider
  the prior scan stale ( after the # seconds value ) - use 1 to force rescan
  everything.
- You can wipe out the synchronized state data by passing '-d'
- Bucket constraints ( -b or -l ) still use the synchronized state: buckets
  scanned within the max age ( -a ) are skipped, so use '-a 1' to force a
  rescan of the listed buckets.
- The bucket data pool(s) and the sync state pool can be overridden with '-p'
  and '-s', respectively.
  -- NOTE -- If you don't use the same pools on all instances of this script,
  the synchronized state will not work.
- You can verify the RADOS stored results with the '-x' parameter.
- You can limit the objects to only those matching a given prefix using the
  '-m' parameter.
- The '-g', '-r' and '-x' parameters support json output by adding '-j' flag.
- A bucket whose scan could not be completed reliably ( radosgw-admin failure,
  persistent RADOS stat errors ) is reported as FAILED by '-r' and is rescanned
  on the next run.
- While scanning, each process logs ( with '-vv' ) and publishes its status
  every 10 seconds, including the objects/s rate over that interval; '-r'
  shows it for running processes, and the whole-bucket rate for completed ones.

## Bucket claiming:
- Each bucket is claimed with an exclusive RADOS lock on 'lock.<bucket>' in the
  sync namespace before it is scanned, so only one instance can scan a bucket
  at a time.  The lock is renewed by the heartbeat and expires after 120s if
  the holder dies; '-d' removes any lock objects left by crashed instances.
- Creating, resizing and deleting the sync objects is serialized by a startup
  lock ('sync-init'), so instances started at the same moment don't race.

Enjoy!
"""

import argparse
import contextlib
from datetime import datetime
import errno
import hashlib
import io
import json
import logging
import os
import queue
import random
import re
import signal
import subprocess
import sys
import threading
import time
from types import FrameType
from typing import Iterator, List, Dict, Optional, Tuple, Union
import rados

LOG_LEVELS = [ 50, 30, 20, 10 ]

def signal_handler(sig: int, _frame: Optional[FrameType]) -> None:
    """
    A handler for SIGINT and SIGTERM signals.
    """
    print(f'Received {sig}, Terminating')
    sys.exit(1)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

class BucketListError(Exception):
    """
    Raised when 'radosgw-admin bucket list' fails or its output cannot be parsed.
    """

class CephClusterConnection:
    """
    A context manager to handle connecting to and disconnecting from a
    Ceph RADOS cluster, ensuring resources are cleaned up properly.
    """
    def __init__(self, ceph_conf: str = '/etc/ceph/ceph.conf', 
                 client_name: str = None, 
                 client_keyring: str = None, 
                 pool_names: List = None,
                 sync_pool: str = None,
                 namespace: str = None) -> None:
        self.ceph_conf = ceph_conf
        self.cluster = None
        self.client_name = client_name
        self.client_keyring = client_keyring
        self.pool_names = pool_names
        self.pool_ioctl = []
        self.sync_pool = sync_pool
        self.sync_ioctl = None
        self.namespace = namespace

    def __enter__(self):
        """
        Called when entering the 'with' block.

        Establishes connection to the Ceph cluster and opens IO contexts for
        the specified pools.

        Returns:
            CephClusterConnection: The instance itself for use in 'with' statements
        """
        self.cluster = rados.Rados(
            conffile=self.ceph_conf,
            name=self.client_name,
            conf={'keyring': self.client_keyring})
        try:
            self.cluster.connect()
            logger.info("Successfully connected to the Ceph cluster.")
        except rados.Error as e:
            logger.critical("Failed to connect to the Ceph cluster: %s", e)
            raise RuntimeError(f'Failed to connect to the Ceph cluster: {e}') from e

        logger.info("Opening ioctl for sync pool %s", self.sync_pool)
        try:
            self.sync_ioctl = self.cluster.open_ioctx(self.sync_pool)
        except rados.ObjectNotFound:
            logger.critical("Sync Pool %s not present.  Exiting.", self.sync_pool)
            sys.exit(1)
        else:
            if len(self.namespace) > 0:
                self.sync_ioctl.set_namespace(self.namespace)

        for pool_name in self.pool_names:
            logger.info("Opening ioctl for pool %s", pool_name)
            try:
                self.pool_ioctl.append(self.cluster.open_ioctx(pool_name))
            except rados.ObjectNotFound:
                logger.error("Pool %s not present, skipping.", pool_name)
            else:
                if re.search(r"\.non-ec$",pool_name):
                    logger.info("Pool %s, adding namespace 'multipart'", pool_name)
                    self.pool_ioctl.append(self.cluster.open_ioctx(pool_name))
                    self.pool_ioctl[len(self.pool_ioctl)-1].set_namespace('multipart')

        if len(self.pool_ioctl)==0:
            logger.critical("None of the listed pools exist!  Exiting!")
            sys.exit(1)

        return self


    def __exit__(self, exc_type, exc_val, exc_tb):
        """
        Called when exiting the 'with' block, ensuring safe shutdown.

        Closes all IO contexts and disconnects from the Ceph cluster.

        Args:
            exc_type: Exception type (if any)
            exc_val: Exception value (if any)
            exc_tb: Exception traceback (if any)
        """
        if self.cluster:
            for ioctx in self.pool_ioctl:
                try:
                    ioctx.close()
                except:
                    pass
            try:
                self.sync_ioctl.close()
            except:
                pass
            try:
                self.cluster.shutdown()
            except:
                pass
            logger.info("Connection to the Ceph cluster closed.")

    def null_cb(self, *extra_args) -> None:
        """
        A null callback for aio stat commands. The callback doesn't contain anything
        useful for our purposes.

        Args:
            *extra_args: Additional arguments (unused)
        """
        return None

    def async_stat_datapool_object(self, object_name: str = "", idx: Optional[int] = None) -> List:
        """
        Perform an asynchronous stat command to the RADOS data pool(s) to check if the object exists.

        Since there can be many data bearing pools (even by default, `.data` and `.non-ec`)
        Based on the value of the idx variable passed to the function, it will selectively check:
        - None: all data pools
        - 0: First data pool only
        - >=1: Stat all pools from this index and all remaining pools.

        Args:
            object_name (str): Name of the object to stat
            idx (Optional[int]): Index to determine which pools to check (None for all, 0 for first only, >=1 for starting from that index)

        Returns:
            List: List of asynchronous stat operations
        """
        if not self.cluster:
            logger.critical("Cluster is not connected.")
            raise RuntimeError("Cluster is not connected.")

        idxstart = 0
        idxend = len(self.pool_ioctl)

        # iterate over each pool attempting to stat the object.
        stat_ops = []
        if idx is not None:
            if idx == 0:
                idxend = 1
            elif idx >= 1 and len(self.pool_ioctl) > 1:
                idxstart = idx
            else:
                return stat_ops

        for myidx in range(idxstart,idxend):
            stat_ops.append(self.pool_ioctl[myidx].aio_stat(object_name,self.null_cb))

        return stat_ops

    def write_syncpool_object_data(self, object_name: str = "", contents: Union[str,bytes] = "") -> None:
        """
        Write data to an object in the sync pool.

        Args:
            object_name (str): Name of the object to write
            contents (Union[str, bytes]): Contents to write to the object
        """
        try:
            self.sync_ioctl.write_full(object_name, contents.encode("utf-8"))
        except AttributeError:
            self.sync_ioctl.write_full(object_name, contents)

    def read_syncpool_object_data(self, object_name: str = "") -> Union[ Dict, str ]:
        """
        Read data from an object in the sync pool.

        Args:
            object_name (str): Name of the object to read

        Returns:
            Union[Dict, str]: The decoded JSON data or raw string if not valid JSON
        """
        size, _ = self.sync_ioctl.stat(object_name)
        data = self.sync_ioctl.read(object_name, size).decode("utf-8")
        try:
            return json.loads(data)
        except json.JSONDecodeError:
            return data

    def stat_syncpool_object(self, object_name: str = "") ->  bool:
        """
        Synchronous stat of an object in the sync pool.

        Args:
            object_name (str): Name of the object to stat

        Returns:
            bool: True if object exists, False otherwise
        """
        try:
            self.sync_ioctl.stat(object_name)
            logger.debug("[STAT] Object exists: %s", object_name)
            return True
        except rados.ObjectNotFound:
            logger.debug("[STAT] Object does not exist: %s", object_name)
            return False

    def remove_syncpool_object(self, object_name: str = "") -> None:
        """
        Remove an object in the sync pool.

        Args:
            object_name (str): Name of the object to remove
        """
        try:
            self.sync_ioctl.remove_object(object_name)
            logger.debug("Removed %s", object_name)
        except rados.ObjectNotFound:
            logger.debug("Removal unnecessary, object %s not present.", object_name)

    def lock_syncpool_object(self, object_name: str, lock_name: str, cookie: str, duration: int, renew: bool = False) -> bool:
        """
        Take (or renew) an exclusive lock on an object in the sync pool.  The object
        is created if it does not exist.

        Args:
            object_name (str): Object to lock
            lock_name (str): Name of the lock
            cookie (str): Identifies this holder
            duration (int): Seconds until the lock expires unless renewed
            renew (bool): Renew if this holder already has it (also acquires it if free)

        Returns:
            bool: True if held by this holder, False if held by someone else
        """
        try:
            self.sync_ioctl.lock_exclusive(object_name, lock_name, cookie, "rgw-gap-list bucket scan",
                                           duration, 1 if renew else 0)  # 1 = LOCK_FLAG_MAY_RENEW
        except rados.ObjectBusy:
            return False
        return True

    def list_syncpool_objects(self, prefix: str = "") -> List[str]:
        """
        List object names in the sync pool namespace, optionally filtered by prefix.

        Args:
            prefix (str): Only return names starting with this

        Returns:
            List[str]: Matching object names
        """
        return [obj.key for obj in self.sync_ioctl.list_objects() if obj.key.startswith(prefix)]

    def write_syncpool_omap(self, object_name: str = "", key_name: str = "", contents: str = "") -> None:
        """
        Write omap to an object in the sync pool.

        Args:
            object_name (str): Name of the object to write omap data to
            key_name (str): Name of the omap key
            contents (str): Contents to store with the key
        """
        with rados.WriteOpCtx() as write_op:
            self.sync_ioctl.set_omap(write_op,(key_name, ),( contents, ))
            self.sync_ioctl.operate_write_op(write_op, object_name)

    def read_syncpool_omap_vals(self, object_name: str) -> Dict:
        """
        Read all omap key/value pairs from an object in the sync pool

        Args:
            object_name (str): Name of the object to read omap data from

        Returns:
            Dict: Dictionary of key, value pairs
        """
        kvdata = {}
        last_omap_key = ""
        batch_size = 5000

        with rados.ReadOpCtx() as read_op:
            while True:
                omap_iterator, ret = self.sync_ioctl.get_omap_vals(
                    read_op,
                    start_after=last_omap_key,
                    filter_prefix="",
                    max_return=batch_size
                )

                if not ret==0:
                    logger.critical("Failed to setup omap data read.")
                    sys.exit(1)

                try:
                    self.sync_ioctl.operate_read_op(read_op, object_name)
                except rados.ObjectNotFound:
                    logger.error("Missing Object %s", object_name)
                    break

                omap_batch = list(omap_iterator)

                if not omap_batch:
                    break

                for k,v in omap_batch:
                    try:
                        kvdata[k] = json.loads(v)
                    except (json.JSONDecodeError, TypeError):
                        kvdata[k] = v

                last_omap_key = omap_batch[-1][0]

                # If we received fewer keys than max_return, we've reached the end
                if len(omap_batch) < batch_size:
                    break

        return kvdata

    def read_syncpool_omap_vals_by_keys(self, object_name: str = "", key_list: Tuple = () ) -> Dict:
        """
        Read the omap key, value pair(s) for a given object and key(s) in the sync pool

        Args:
            object_name (str): Name of the object to write omap data to
            key_list (tuple): Name(s) of the omap key(s) to return

        Returns:
            Dict: Dictionary of the key, value pair(s)
        """
        results = {}
        with rados.ReadOpCtx() as read_op:
            omap_iterator, _ret = self.sync_ioctl.get_omap_vals_by_keys(read_op, key_list)
            try:
                self.sync_ioctl.operate_read_op(read_op,object_name)
            except rados.ObjectNotFound:
                logger.debug("Object %s not found.", object_name)
            else:
                results = {key: json.loads(val.decode("utf-8")) for key, val in dict(omap_iterator).items()}

        return results

    def remove_syncpool_omap_keys(self, object_name: str = "", key_list: List = None) -> None:
        """
        Remove omap key, value pair(s) from a given object in the sync pool

        Args:
            object_name (str): Name of the object to write omap data to
            key_list (list): Name of the omap key(s) to remove
        """
        if not isinstance(key_list,List):
            return

        with rados.WriteOpCtx() as write_op:
            self.sync_ioctl.remove_omap_keys(write_op, tuple(key_list))
            try:
                self.sync_ioctl.operate_write_op(write_op, object_name)
            except rados.ObjectNotFound:
                logger.info("Primary results object not found: %s", object_name)

# End class CephClusterConnection

class CephGapScanner:
    """
    A class to handle scanning a validating data consistency between the RADOS Gateway bucket index
    and the backing data pools.  Specifically, it checks that all RADOS objects referenced in the
    bucket index exist in RADOS.
    """
    def __init__(self, localceph: CephClusterConnection) -> None:
        self.bucket_gap_count = 0
        self.bucket_gap_results_obj_count = 0
        self.bucket_object_count = 0
        self.bucket_objects_processed = 0
        self.bucket_objects_with_gaps = 0
        self.bucket_gap_objects = set()
        self.bucket_stat_errors = 0
        self.ceph = localceph
        self.gap_header_data = None
        self.json = False
        self.match = ""
        self.max_age = 7 * 86400
        self.max_inflight = 15000
        self.processed_bucket_count = 0
        self.results = {}
        self.shard_count = 1
        self.skipped_bucket_count = 0
        self.total_bucket_count = 0 

        self.MYPID = os.getpid()
        self.MYHOST = os.uname().nodename

        self.FIELD_SEPARATOR = "\xfe"
        self.BUCKET_LIST_COMMAND = ["radosgw-admin", "bucket", "list"]
        self.BUCKET_RADOSLIST_COMMAND = ['radosgw-admin', 'bucket', 'radoslist', f'--rgw-obj-fs={self.FIELD_SEPARATOR}']
        self.BUCKET_STATS_COMMAND = ['radosgw-admin', 'bucket', 'stats']
        self.RESULTS_OBJECT_NAME = "results"
        self.SYNC_OBJECT_NAME = "sync"
        self.STAT_RETRIES = 3          # Retries for stat errors other than ENOENT
        self.STAT_RETRY_DELAY = 1.0    # Seconds, multiplied by the attempt number
        self.HEARTBEAT_INTERVAL = 10   # Seconds between sync state refreshes / status logs while scanning
        self.HEARTBEAT_STALE_SECONDS = 120  # A process not seen for this long is considered dead
        self.LOCK_OBJECT_PREFIX = "lock."   # Per-bucket scan lock objects: lock.<bucket>
        self.LOCK_NAME = "rgw-gap-list-scan"
        self.STARTUP_LOCK_OBJECT = "sync-init"  # Serializes sync object setup / reset / deletion
        self.STARTUP_LOCK_SECONDS = 120         # Expiry if the holder dies; renewed during long setups
        self.STARTUP_LOCK_RENEW_EVERY = 30      # Seconds between renewals while holding it
        self.STARTUP_LOCK_MAX_WAIT = 600        # Give up waiting for another process's setup after this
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
        self.current_lock_bucket = None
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

    def acquire_bucket_lock(self, bucket_name: str) -> bool:
        """
        Atomically claim a bucket for scanning with an exclusive RADOS lock.  The lock
        expires after HEARTBEAT_STALE_SECONDS unless renewed by the heartbeat, so a
        crashed process cannot hold a bucket forever.

        Args:
            bucket_name (str): Name of the bucket

        Returns:
            bool: True if this process now holds the lock
        """
        with self.sync_state_lock:
            if not self.ceph.lock_syncpool_object(self.bucket_lock_object(bucket_name), self.LOCK_NAME,
                                                  f"{self.MYHOST}.{self.MYPID}", self.HEARTBEAT_STALE_SECONDS):
                return False
            self.current_lock_bucket = bucket_name
        return True

    def release_bucket_lock(self, bucket_name: str) -> None:
        """
        Release a bucket's scan lock by removing its lock object.

        The object is removed while the lock is held (re-confirmed by a renew), never
        unlocked first: an unlock followed by a remove would let another process take
        the lock in between and then have its lock object deleted.

        Args:
            bucket_name (str): Name of the bucket
        """
        with self.sync_state_lock:
            # Stop heartbeat renewals before the object goes away, or a renew could re-create it.
            self.current_lock_bucket = None
            self.release_lock_object(self.bucket_lock_object(bucket_name), self.HEARTBEAT_STALE_SECONDS)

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
                    op_queue = self.current_op_queue
                    if op_queue is not None:
                        now = time.time()
                        count = self.current_rados_obj_count
                        interval = now - self.rate_last_time
                        self.current_rate = (count - self.rate_last_count) / interval if interval > 0 else 0.0
                        self.rate_last_time, self.rate_last_count = now, count
                        self.current_qsize = op_queue.qsize()
                        self.output_status(self.current_bucket, count, now - self.current_bucket_start,
                                           self.current_qsize, self.current_rate, interval)
                    self.write_sync_state()
                    if self.current_lock_bucket is not None:
                        lock_object = self.bucket_lock_object(self.current_lock_bucket)
                        if not self.ceph.lock_syncpool_object(lock_object, self.LOCK_NAME, f"{self.MYHOST}.{self.MYPID}",
                                                              self.HEARTBEAT_STALE_SECONDS, renew=True):
                            logger.error("Lost the scan lock on %s to another process.", lock_object)
            except Exception as e:  # pylint: disable=broad-except
                logger.warning("Heartbeat failed to update sync state or renew lock: %s", e)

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
                logger.info("No running hosts, and shard count is too low, resetting sync objects.")
                self.delete_sync_objects()
                self.populate_sync_objects(shard_count, bucket_count)
                return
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
                        "total_buckets": self.total_bucket_count, "bucket_gap_results_obj_count": self.bucket_gap_results_obj_count }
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
        for lock_object in self.ceph.list_syncpool_objects(self.LOCK_OBJECT_PREFIX):
            logger.info("Deleting leftover lock object: %s", lock_object)
            self.ceph.remove_syncpool_object(lock_object)

        logger.critical("Finished deleting sync objects.")

    def delete_gap_objects(self, bucket_list: list = None) -> None:
        """
        Delete gap result objects for specified buckets.

        Args:
            bucket_list (list, optional): List of bucket names to delete results for.
                                          If None or empty, deletes all gap results.
        """
        remove_all = False
        if not isinstance(bucket_list, List):
            bucket_list = []
            remove_all = True

        running_hosts = self.get_other_running_hosts()
        if len(running_hosts) and remove_all:
            logger.critical("There are active running processes. Exiting!")
            sys.exit(1)

        if len(bucket_list) > 0:
            logger.debug("Deleting prior gap results for bucket(s) %s", bucket_list)
        else:
            logger.critical("Deleting gap results object(s)...")
            bucket_list = list(self.read_gap_header(cache=True))

        for bucket_name in bucket_list:
            idx = 0
            while True:
                idx += 1
                results_object = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{idx}"
                if self.ceph.stat_syncpool_object(results_object):
                    logger.info("Sync object found, deleting: %s", results_object)
                    self.ceph.remove_syncpool_object(results_object)
                else:
                    break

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
        logger.debug("Adding gap for s3://%s/%s :: %s", bucket_name, object_name, rados_object)
        if object_name not in self.bucket_gap_objects:
            # Tracked per bucket (not per results object), so an S3 object whose gaps
            # span a 4mb results object flush is only counted once.
            self.bucket_gap_objects.add(object_name)
            self.bucket_objects_with_gaps += 1
        if object_name not in self.results:
            self.results[object_name]={ "epoch": round(time.time(), 3), "missing_rados_objects": [ ] }
        self.results[object_name]["missing_rados_objects"].append(rados_object)
        self.bucket_gap_count += 1

        if len(json.dumps(self.results).encode("utf-8")) >= 1<<22: # 4mb
            self.write_result_object(bucket_name, False)

    def write_result_object(self, bucket_name: str = '', final: bool = False) -> None:
        """
        Write gap results to a result object in the cluster.

        Args:
            bucket_name (str): Name of the bucket being processed
            final (bool): Whether this is the final write for the bucket
        """
        if len(self.results):
            self.bucket_gap_results_obj_count += 1  # Increment first, so 0 means no objects in the bucket status omap.
            results_stored_size = len(json.dumps(self.results).encode("utf-8"))
            results_object = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{self.bucket_gap_results_obj_count}"
            logger.info("Writing result object %s of %i bytes", results_object, results_stored_size)
            if not self.ceph.stat_syncpool_object(results_object):
                self.ceph.write_syncpool_object_data(results_object,"")

            try:
                self.ceph.write_syncpool_object_data(results_object,json.dumps(self.results))
            except Exception as e:
                logger.error("Failed to write results to %s: %s", results_object, e)
                logger.critical("Dumping result here due to failure to write %s: %s", results_object, json.dumps(self.results))
            else:
                bucket_statistics = { "results_obj_count": self.bucket_gap_results_obj_count, "gap_count": self.bucket_gap_count, "latest_scan": round(time.time(),3) }
                self.ceph.write_syncpool_omap(self.RESULTS_OBJECT_NAME, bucket_name, json.dumps(bucket_statistics))

            self.results={}
            if final:
                self.bucket_gap_results_obj_count = 0
        else:
            self.bucket_gap_results_obj_count = 0

    def start_bucket(self, bucket_name, match: str = '') -> None:
        """
        Initialize processing for a bucket.

        Args:
            bucket_name (str): Name of the bucket to process
            match (str): Prefix match filter for objects
        """
        self.delete_gap_objects([ bucket_name ])
        shardid = self.hash_bucket_name(bucket_name)
        logger.debug("Setting bucket start metadata to sync shard %i", shardid)
        sync_metadata = { "hostname": self.MYHOST, "pid": self.MYPID, "bucket_object_count": self.bucket_object_count,
                         "bucket_objects_processed": self.bucket_objects_processed,
                         "bucket_objects_with_gaps": self.bucket_objects_with_gaps,
                         "rados_obj_count": 0, "gap_count": 0, "start_time": round(time.time(),3), 
                         "end_time": 0, "match": match }
        self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{shardid}", bucket_name, json.dumps(sync_metadata))
        self.touch_sync_state(bucket_name,0)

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
        update_data = { "end_time": round(time.time(),3), "gap_count": self.bucket_gap_count, 
                        "bucket_object_count": self.bucket_object_count, "rados_obj_count": rados_obj_count,
                        "bucket_objects_processed": self.bucket_objects_processed,
                        "bucket_objects_with_gaps": self.bucket_objects_with_gaps }
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        self.bucket_gap_count = 0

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
        update_data = { "end_time": 0, "failed_time": round(time.time(),3), "error": error,
                        "gap_count": self.bucket_gap_count,
                        "bucket_object_count": self.bucket_object_count, "rados_obj_count": rados_obj_count,
                        "bucket_objects_processed": self.bucket_objects_processed,
                        "bucket_objects_with_gaps": self.bucket_objects_with_gaps }
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        self.bucket_gap_count = 0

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
            for i in range(1,self.gap_header_data[bucket_name]["results_obj_count"]+1):
                results_object = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{i}"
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
                    else:
                        bucket_gap_results[object_name] = object_data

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
                logger.critical("Sync / Results object found: %s.  Exiting", obj)
                sys.exit(1)
            logger.debug("Found primary sync / results object: %s", obj)

        running_hosts = self.get_other_running_hosts()

        if not bucket_list:
            bucket_list = list(self.read_gap_header(cache = True))

        if verify:
            op_queue = queue.Queue(maxsize=self.max_inflight)
            results_lock = threading.Lock()

            def verify_processor():
                nonlocal verify_errors
                while True:
                    op_obj = op_queue.get()
                    if op_obj is None:
                        op_queue.task_done()
                        break

                    # Keep draining the queue even if one check fails, or the
                    # submitting thread blocks forever on put().
                    try:
                        verify_one(op_obj)
                    except Exception as e:  # pylint: disable=broad-except
                        with results_lock:
                            verify_errors += 1
                        logger.error("Error verifying %s: %s", op_obj.get('rados_object'), e)

                    op_queue.task_done()

            def verify_one(op_obj):
                """Check one verify op and drop the gap if the object now exists."""
                nonlocal found_count, verify_errors
                results = self.wait_stat_ops(op_obj['stat_op'])

                if 0 not in results and any(r != -errno.ENOENT for r in results):
                    # Not confirmed missing either: leave it listed, but say so.
                    with results_lock:
                        verify_errors += 1
                    logger.error("Unable to verify %s, stat results: %s", op_obj['rados_object'], results)

                # If any pool returned 0, the object was found
                if 0 in results:
                    logger.debug("Found %s", op_obj['rados_object'])

                    # Thread-safe deletion of resolved gaps
                    with results_lock:
                        found_count += 1
                        bucket = op_obj['bucket_name']
                        obj_name = op_obj['object_name']
                        rados_obj = op_obj['rados_object']

                        if bucket in gap_results and obj_name in gap_results[bucket]:
                            if rados_obj in gap_results[bucket][obj_name]['missing_rados_objects']:
                                gap_results[bucket][obj_name]['missing_rados_objects'].remove(rados_obj)
                            if len(gap_results[bucket][obj_name]['missing_rados_objects']) == 0:
                                del gap_results[bucket][obj_name]
                            if len(gap_results[bucket]) == 0:
                                del gap_results[bucket]

            processor_thread = threading.Thread(target=verify_processor, daemon=True)
            processor_thread.start()

        try:
            for bucket_name in bucket_list:
                if bucket_name in exclude_bucket_list:
                    self.skipped_bucket_count += 1
                    continue

                bucket_gap_results = self.read_gap_results(bucket_name, cache=True)
                if verify:
                    with results_lock:
                        gap_results[bucket_name] = bucket_gap_results
                else:
                    gap_results[bucket_name] = bucket_gap_results

                if verify:
                    # Iterate over copies: the processor thread removes entries as they are found
                    for object_name, object_data in list(bucket_gap_results.items()):
                        for rados_object in list(object_data["missing_rados_objects"]):
                            logger.debug("Verifying %s", rados_object)
                            op_queue.put({
                                "stat_op": self.ceph.async_stat_datapool_object(rados_object),
                                "bucket_name": bucket_name,
                                "rados_object": rados_object,
                                "object_name": object_name
                            })
        finally:
            if verify:
                op_queue.put(None)
                processor_thread.join()

        if self.json:
            dump_object = {"active_processes": bool(len(running_hosts) > 0), "verified": verify }
            if verify:
                dump_object['found_count'] = found_count
                dump_object['verify_errors'] = verify_errors
            print(json.dumps(dump_object | { "gap_results": gap_results }))
        else:
            missing_text = "STILL MISSING" if verify else "MISSING"

            for bucket_name, bucket_data in gap_results.items():
                for object_name, object_data in bucket_data.items():
                    for rados_object in object_data['missing_rados_objects']:
                        print(f"s3://{bucket_name}/{object_name} {missing_text} {rados_object}")
                        missing_count += 1

        if not self.json:
            verified="Verified " if verify else ""
            found=f", but found {found_count} rados objects" if found_count else ""
            print(f"{verified}Missing {missing_count} rados objects{found}")
            if verify_errors:
                print(f"WARNING: {verify_errors} rados object(s) could not be verified and are still listed as missing.")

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
                        print(f"    PID: {pid}, {status['current_bucket']}, User Objects: {status.get('bucket_objects_processed',0)}/{status.get('bucket_object_count',0)} ({pct_complete:0.1f}%), Rados Count: {status['rados_obj_count']}, QD: {status['queue_size']}, Rate: {status.get('objects_per_sec', 0):.1f} obj/s, Gap Count: {status['gap_count']}, Bucket Counter: {status['bucket_counter']}, Last Updated: {dt}")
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
                        output_line += f"Last Scan Completed: {dt} in {hum}{rate}, found {data.get('bucket_objects_with_gaps',0)} S3 / {data.get('gap_count',0)} rados gaps{scope}."
                    elif data.get('start_time',0):
                        dt = datetime.fromtimestamp(data['start_time']).strftime('%Y-%m-%d %H:%M:%S')
                        state = "never completed, process not running"
                        if data.get('error'):
                            state = f"FAILED: {data['error']}"
                        if data['hostname'] in running_hosts and str(data['pid']) in running_hosts[data['hostname']]:
                            state = f"active on host {data['hostname']} (pid: {data['pid']})"
                        output_line += f"Scan Started: {dt} ({state})"
                    print(output_line)
            else:
                print("  No bucket state available.")

    def prometheus_exporter(self):
        from collections import defaultdict

        def esc(v):
            return v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

        def classify(oid,object_name):
            MP   = re.compile(r'__multipart_|__shadow_')
            if MP.search(oid):
                return "multipart_tail"
            if oid.endswith("_" + object_name):
                return "head"
            return "other"

        for obj in [self.SYNC_OBJECT_NAME, self.RESULTS_OBJECT_NAME]:
            if not self.ceph.stat_syncpool_object(obj):
                logger.critical("Sync / Results object found: %s.  Exiting", obj)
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

        out = []
        out.append("# HELP rgw_gap_s3_objects_affected Distinct S3 objects with at least one missing rados object")
        out.append("# TYPE rgw_gap_s3_objects_affected gauge")
        for (b, k), s in sorted(affected.items()):
            out.append(f'rgw_gap_s3_objects_affected{{bucket="{esc(b)}",kind="{k}"}} {len(s)}')
        out.append("# HELP rgw_gap_rados_objects_missing Missing rados objects referenced by RGW manifests")
        out.append("# TYPE rgw_gap_rados_objects_missing gauge")
        for (b, k), n in sorted(missing.items()):
            out.append(f'rgw_gap_rados_objects_missing{{bucket="{esc(b)}",kind="{k}"}} {n}')
        out.append("# HELP rgw_gap_results_mtime_seconds Unix time of the newest recorded gap")
        out.append("# TYPE rgw_gap_results_mtime_seconds gauge")
        out.append(f'rgw_gap_results_mtime_seconds {int(newest)}')

        states = defaultdict(int)
        last_done = 0
        now = time.time()
        for bname, st in bucket_state.items():
            if st.get("end_time"):
                last_done = max(last_done, st["end_time"])
                states["stale" if now - st["end_time"] > self.max_age else "completed"] += 1
            else:
                states["running_or_dead"] += 1
        out.append("# TYPE rgw_gap_scan_buckets gauge")
        for s, n in states.items():
            out.append(f'rgw_gap_scan_buckets{{state="{s}"}} {n}')
        out.append("# TYPE rgw_gap_scan_last_completed_seconds gauge")
        out.append(f'rgw_gap_scan_last_completed_seconds {int(last_done)}')
        out.append("# TYPE rgw_gap_scan_active_hosts gauge")
        out.append(f'rgw_gap_scan_active_hosts {len(running_hosts)}')

        print("\n".join(out))

        return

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

    def check_aio_result(self, op_obj: Dict) -> None:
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

        Args:
            op_obj (Dict): Operation object containing stat operation data
        """
        rados_object = op_obj['rados_object']
        results = self.wait_stat_ops(op_obj['stat_op'])
        if 0 in results:
            return

        if op_obj['poolidx'] == 0 and len(self.ceph.pool_ioctl) > 1:
            logger.info("%s not found in default pool, checking remaining pools.", rados_object)
            results += self.wait_stat_ops(self.ceph.async_stat_datapool_object(rados_object, 1))
            if 0 in results:
                return

        attempt = 0
        while any(r != -errno.ENOENT for r in results) and attempt < self.STAT_RETRIES:
            attempt += 1
            logger.warning("Stat of %s returned %s, retrying (%i/%i).", rados_object, results, attempt, self.STAT_RETRIES)
            time.sleep(self.STAT_RETRY_DELAY * attempt)
            results = self.wait_stat_ops(self.ceph.async_stat_datapool_object(rados_object))
            if 0 in results:
                return

        if all(r == -errno.ENOENT for r in results):
            self.add_result_entry(bucket_name=op_obj['bucket'], object_name=op_obj['user_object'], rados_object=rados_object)
            logger.debug("[NOT FOUND] s3://%s/%s MISSING %s", op_obj['bucket'], op_obj['user_object'], rados_object)
        else:
            self.bucket_stat_errors += 1
            logger.error("Unable to stat s3://%s/%s rados object %s, results: %s.  Bucket scan will be marked failed.",
                         op_obj['bucket'], op_obj['user_object'], rados_object, results)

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

    def bucket_needs_scan(self, bucket_name: str, force_scan: bool = False) -> bool:
        """
        Decide from the bucket's sync metadata whether it should be scanned.

        Args:
            bucket_name (str): Name of the bucket
            force_scan (bool): Whether to force scanning even if recently scanned

        Returns:
            bool: True if the bucket should be scanned
        """
        if force_scan:
            logger.info("Force scan set, scanning.")
            return True

        bucket_meta = self.get_bucket_meta(bucket_name)
        if not bucket_meta:
            return True

        dt = datetime.fromtimestamp(bucket_meta["end_time"]).strftime('%Y-%m-%d %H:%M:%S')
        hum = self.seconds_to_human(self.max_age)
        scanned_match = bucket_meta.get("match", "")

        if time.time() - bucket_meta["end_time"] > int(self.max_age):
            logger.info("Bucket %s end time ( %s ) is more than %s old.  Processing again.", bucket_name, dt, hum)
            return True
        if not self.match.startswith(scanned_match):
            logger.info("Bucket %s last scan ( %s ) only covered prefix '%s', not '%s'.  Processing again.",
                        bucket_name, dt, scanned_match, self.match)
            return True

        logger.info("Bucket %s end time ( %s ) is less than %s old.  Skipping.", bucket_name, dt, hum)
        return False

    def process_bucket(self, bucket_name: str, force_scan = False) -> None:
        """
        Process a single bucket for gap detection, if no other process is scanning it.

        A bucket is claimed with an exclusive RADOS lock on lock.<bucket> before it is
        scanned, so two processes cannot both claim it.  The sync state check before
        the lock is only a cheap pre-filter; the lock is what makes the claim atomic.

        Args:
            bucket_name (str): Name of the bucket to process
            force_scan (bool): Whether to force scanning even if recently scanned
        """
        self.bucket_object_count = 0
        self.bucket_objects_processed = 0
        self.bucket_objects_with_gaps = 0
        self.bucket_gap_objects = set()
        self.bucket_stat_errors = 0

        if not force_scan:
            logger.info("Checking %s via sync state", bucket_name)
            is_scanning = self.is_bucket_scanning(bucket_name)
            if is_scanning:
                logger.info("Bucket %s is actively being scanned on %s (%i)", bucket_name, is_scanning['hostname'], int(is_scanning['pid']))
                return None

        if not self.bucket_needs_scan(bucket_name, force_scan):
            return None

        if not self.acquire_bucket_lock(bucket_name):
            logger.info("Bucket %s is locked by another process.  Skipping.", bucket_name)
            return None

        try:
            # Re-check under the lock: another process may have finished this bucket
            # between our first check and our taking the lock.
            if not self.bucket_needs_scan(bucket_name, force_scan):
                return None
            self.scan_bucket(bucket_name)
        finally:
            self.release_bucket_lock(bucket_name)

        return None

    def scan_bucket(self, bucket_name: str) -> None:
        """
        Scan a single bucket for gaps.  The caller must hold the bucket's lock.

        Args:
            bucket_name (str): Name of the bucket to scan
        """
        last_user_object_processed = None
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
            self.update_bucket(bucket_name, { "total_time_secs": round(now_time - start_time,3), "objects_per_sec": 0.0 })
            self.end_bucket(bucket_name,bucket_rados_obj_count)
            return None

        self.bucket_object_count=num_objects
        self.update_bucket(bucket_name, { "bucket_object_count": self.bucket_object_count } )
        self.touch_sync_state(bucket_name, 0, 0)

        # Initialize thread-safe queue to manage in-flight operations natively
        op_queue = queue.Queue(maxsize=self.max_inflight)

        def result_processor():
            while True:
                op_obj = op_queue.get()
                if op_obj is None:  # Sentinel value to exit
                    op_queue.task_done()
                    break

                # This thread must never put onto op_queue (it is the only consumer
                # of a bounded queue), and must keep draining it even if a check
                # fails, or the submitting thread blocks forever.
                try:
                    self.check_aio_result(op_obj)
                except Exception as e:  # pylint: disable=broad-except
                    self.bucket_stat_errors += 1
                    logger.error("Error checking %s: %s", op_obj.get('rados_object'), e)

                op_queue.task_done()

        # Start consumer thread
        processor_thread = threading.Thread(target=result_processor, daemon=True)
        processor_thread.start()
        with self.sync_state_lock:
            self.current_bucket_start = start_time
            self.rate_last_time, self.rate_last_count, self.current_rate = start_time, 0, 0.0  # Rate restarts per bucket
            self.current_op_queue = op_queue  # Lets the heartbeat report progress and the live queue size
        malformed_lines = 0

        try:
            with subprocess.Popen(self.BUCKET_RADOSLIST_COMMAND + [f"--bucket={bucket_name}"], bufsize=1048576, shell=False, \
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as brl:
                for brl_line in io.TextIOWrapper(brl.stdout, encoding="utf-8"):
                    # Only strip the line ending: whitespace can be part of the object name.
                    object_data = brl_line.rstrip("\r\n").split(self.FIELD_SEPARATOR)
                    if len(object_data) < 3 or not object_data[0]:
                        malformed_lines += 1
                        logger.warning("Unexpected 'bucket radoslist' line for %s: %r", bucket_name, brl_line)
                        continue

                    if self.match and not object_data[2].startswith(self.match):
                        continue

                    if object_data[2] != last_user_object_processed:
                        self.bucket_objects_processed += 1
                        last_user_object_processed=object_data[2]

                    bucket_rados_obj_count += 1
                    self.current_rados_obj_count = bucket_rados_obj_count  # Reported by the heartbeat

                    # Add initial op to the queue. put() will naturally block if maxsize is reached
                    op_obj = {
                        "stat_op": self.ceph.async_stat_datapool_object(object_data[0], 0),
                        "rados_object": object_data[0],
                        "bucket": bucket_name,
                        "user_object": object_data[2],
                        "poolidx": 0
                    }
                    op_queue.put(op_obj)
        finally:
            # Always stop the consumer, even if submission raised, so it is not left behind.
            op_queue.put(None)
            processor_thread.join()
            with self.sync_state_lock:
                self.current_op_queue = None
                self.current_rate = 0.0  # Not scanning: don't keep reporting the last bucket's rate

        # Gaps found so far are real, so keep them even if the scan failed.
        self.write_result_object(bucket_name, final = True)

        now_time = round(time.time(),3)
        self.output_status(bucket_name, bucket_rados_obj_count, now_time - start_time)

        total_time = now_time - start_time
        # Whole-bucket average: RADOS objects submitted over the full scan time (including 'bucket stats').
        objects_per_sec = round(bucket_rados_obj_count / total_time, 1) if total_time > 0 else 0.0
        self.update_bucket(bucket_name, { "total_time_secs": round(total_time,3), "objects_per_sec": objects_per_sec })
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
                    chunk = reader.read(65536)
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
                    self.skipped_bucket_count += 1
                    logger.debug("Found %s in exclude_bucket_list, skipping.", bucket)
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
                    self.skipped_bucket_count += 1
                    logger.debug("Found %s in exclude_bucket_list, skipping.", bucket)
        except BucketListError as e:
            logger.critical("Bucket listing failed part way through processing: %s.  Exiting.", e)
            sys.exit(1)

        return None

# End class CephGapScanner

if __name__ == "__main__":
    """
    Main entry point for the rgw-gap-list tool.

    This script performs gap analysis on Ceph RGW S3 buckets by by stat'ing
    all RADOS objects which are referenced by bucket index entries to
    identify missing objects.

    The script supports various modes of operation:
    - Gap detection and process state reporting
    - Result reporting and verification

    Command line arguments control the behavior of the gap scanner, including
    which buckets to process, how to filter results, and where to store synchronization
    data.
    """

    DEFAULT_POOLS = 'default.rgw.buckets.data default.rgw.buckets.non-ec'
    parser = argparse.ArgumentParser(description="Multi-run / Multi-host capable rgw-gap-list tool")
    parser.add_argument("-a", "--maxage",  default = 7*86400, type=int, help="Maximum age (in seconds) of last scan before rescan is forced.  Default 7 days.")
    parser.add_argument("-b", "--bucketlist",  default = '', help="Optional: Bucket(s) to operate on, default is all buckets, quoted space separated list is supported. Supercedes -l.")
    parser.add_argument("-e", "--excludelist",  default = '', help="Optional: Bucket(s) to skip, default is process all buckets, quoted space separated list is supported. Supercedes -f.")
    parser.add_argument("-f", "--excludefile", default = '', help="Optional: File with list of bucket(s) to skip, should be one bucket name per line.")
    parser.add_argument("-c", "--conf", default = '/etc/ceph/ceph.conf', help="Ceph conf file to use, default '/etc/ceph/ceph.conf'")
    parser.add_argument("--ceph_client_name", default = 'client.admin', help="Ceph client name to use, default 'client.admin'")
    parser.add_argument("--ceph_client_keyring", default = '/etc/ceph/ceph.client.admin.keyring', help="Ceph client keyring to use, default '/etc/ceph/ceph.client.admin.keyring'")
    parser.add_argument("-d", "--delete",  default = False, action="store_true", help="Remove all sync, results and leftover lock objects, then Exit. Used to clear all synchronized bucket status data and gap results.  Refused while other processes are active.")
    parser.add_argument("-g", "--gaps",  default = False, action="store_true", help="Dump the gap results from RADOS object contents.  All other options are ignore ( except -j )")
    parser.add_argument("-i", "--inflight",  default = 15000, type=int, help="Maximum number of in-flight ops to allow without a response.  Default: 15000")
    parser.add_argument("-l", "--listfile", default = '', help="Optional: Bucket list file, should be one bucket name per line.")
    parser.add_argument("-m", "--match", default = '', help="Specify a prefix match for the object names.  Only objects matching this prefix will be checked for gaps.")
    # Deprecated no-op: buckets are no longer randomized.  Still accepted so existing
    # command lines (e.g. OPTS in /etc/default/rgw-gap-list) keep working.
    parser.add_argument("-n", "--norandom", default = False, action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("-N", "--namespace", default = 'rgw-gap-list', help="What namespace to use for sync / results objects. Default: rgw-gap-list")
    parser.add_argument("-p", "--pool", default = DEFAULT_POOLS, help=f"Bucket Data Pool(s), default '{DEFAULT_POOLS}', quoted space separated list is supported.  An empty value means the default.")
    parser.add_argument("--promexport",  default = False, action="store_true", help="Prometheus Export.  All other processing and output options are ignored if this flag is specified.")
    parser.add_argument("-s", "--syncpool", default = 'default.rgw.buckets.index', help="Synchronization / Queuing pool for the script to use, default 'default.rgw.buckets.index'.")
    parser.add_argument("-r", "--report",  default = False, action="store_true", help="Generate bucket scrub metadata report.")
    parser.add_argument("-j", "--json",  default = False, action="store_true", help="Use JSON format for bucket scrub metadata report. Only considered with -g, -r and -x")
    parser.add_argument("-v", "--verbosity", default = 0, action="count", help="Optional: Verbosity level, multiple -v's are supported for higher verbosity, example: -vvv")
    parser.add_argument("-x", "--verify", default = False, action="store_true", help="Used to verify the results from a prior run.")
    args = parser.parse_args()

    debug_level = min([len(LOG_LEVELS)-1,args.verbosity])

    logging.basicConfig(
        level=LOG_LEVELS[debug_level],
        format=f'%(asctime)s {os.getpid()}.{os.uname().nodename} %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler()
        ]
    )

    logger = logging.getLogger('rgw-gap-list')

    bucket_list = []
    exclude_bucket_list = []
    BUCKET_NAME_RE = re.compile(
        r"^([a-zA-Z0-9][a-zA-Z0-9._-]*/)?[a-z0-9][a-z0-9.-]{1,253}[a-z0-9]$"
    )

    if args.excludelist.strip():
        exclude_bucket_list = [ bn for bn in args.excludelist.split() if BUCKET_NAME_RE.match(bn) ]
        if len(exclude_bucket_list) == 0:
            logger.critical("The provided exclude bucket list did not contain any valid bucket names.  Please confirm proper s3 bucket names are present.")
            sys.exit(1)
    elif args.excludefile:
        with open(args.excludefile, encoding="utf-8") as elist:
            exclude_bucket_list = [ line.strip() for line in elist if BUCKET_NAME_RE.match(line.strip()) ]
        if len(exclude_bucket_list) == 0:
            logger.critical("The provided exclude bucket list file did not contain any valid bucket names.  Please confirm proper s3 bucket names are present.")
            sys.exit(1)

    if args.bucketlist.strip():
        bucket_list = [ bn for bn in args.bucketlist.split() if BUCKET_NAME_RE.match(bn) ]
        if len(bucket_list) == 0:
            logger.critical("The provided bucket list did not contain any valid bucket names.  Please confirm proper s3 bucket names are present.")
            sys.exit(1)
    elif args.listfile:
        with open(args.listfile, encoding="utf-8") as blist:
            bucket_list = [ line.strip() for line in blist if BUCKET_NAME_RE.match(line.strip()) ]
        if len(bucket_list) == 0:
            logger.critical("The provided bucket list file did not contain any valid bucket names.  Please confirm proper s3 bucket names are present.")
            sys.exit(1)

    with CephClusterConnection(
            ceph_conf=args.conf, 
            client_name=args.ceph_client_name, 
            client_keyring=args.ceph_client_keyring, 
            pool_names=(args.pool.strip() or DEFAULT_POOLS).split(),  # Empty value = default 
            sync_pool=args.syncpool,
            namespace=args.namespace
            ) as ceph:
        with CephGapScanner(ceph) as scanner:
            scanner.max_inflight = max(args.inflight,1)
            scanner.match = args.match
            scanner.max_age = max(0,int(args.maxage))
            scanner.json = args.json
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
                    scanner.process_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list)
            except BrokenPipeError:
                # Redirect stdout to /dev/null to avoid a second BrokenPipeError at exit
                devnull = os.open(os.devnull, os.O_WRONLY)
                os.dup2(devnull, sys.stdout.fileno())
