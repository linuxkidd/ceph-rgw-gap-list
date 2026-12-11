"""
Scanning one bucket ( or index shard ): its start and end, the stat of each RADOS
object, and its results.
"""

import errno
import json
import queue
import subprocess
import threading
import time
from typing import Callable, Iterable, Iterator, List, Dict, Optional, Tuple

from ..ceph.names import head_locator, is_head_object, split_object_key
from ..checks.base import BucketCheck
from ..listing.radoslist import RADOSLIST_FS, iter_radoslist
from .inflight import InflightTracker, ScanProgress
from ..util import logger


class BucketScan:
    """
    One scan of a bucket, or of one of its index shards: its counts and results, and
    the stat of each of its RADOS objects ( check_rados_objects ), whose outcome goes
    to the checks it makes ( see checks/base.py ).  The process's scanner
    ( CephGapScanner ) makes it, and holds what the process's scans share: the
    connection, the stat limit and the heartbeat's progress, and the checks.

    Each check has its part of the scan ( a BucketCheck, in self.checks ): one the
    scan makes records what it finds; one it doesn't only keeps its stored results
    ( see BucketLifecycleMixin.start_bucket ).

    A bucket's results go in results.<bucket>.<n> ( see StateStoreMixin ), an index
    shard's in objects of its own ( see ShardRunMixin.scan_index_shard ):
    results_object_name and record_results_count say where.

    Args:
        scanner: The process's scanner
        bucket_name (str): The bucket
        made: The names of the checks the scan makes ( see SchedulerMixin.bucket_scan_plan );
            None: every enabled check
        results_object_name: Results object idx ( from 1 ) -> its name; default the bucket's
        record_results_count: Called with the counts after each results object is written;
            default: stored in the bucket's results header
        false_gap_checks (bool): The listing may hold RADOS objects that never exist
            ( 'bucket radoslist': see GapCheck.false_gap_suspect )
    """

    RESULTS_OBJECT_SIZE = 1 << 22   # A results object is written once its results reach 4mb

    def __init__(self, scanner, bucket_name: str, made: Optional[Iterable[str]] = None,
                 results_object_name: Optional[Callable[[int], str]] = None,
                 record_results_count: Optional[Callable[[Dict], None]] = None,
                 false_gap_checks: bool = True) -> None:
        self.scanner = scanner
        self.ceph = scanner.ceph
        self.bucket_name = bucket_name
        if made is None:
            made = [check.name for check in scanner.checks if check.enabled]
        made = set(made)
        self.checks: Dict[str, BucketCheck] = {
            check.name: check.bucket_check(self, check.enabled and check.name in made) for check in scanner.checks}
        self.false_gap_checks = false_gap_checks
        self.results_object_name = results_object_name or (lambda idx: scanner.results_object_name(bucket_name, idx))
        self.record_results_count = record_results_count \
            or (lambda stats: scanner.record_results_count(bucket_name, stats))
        self.results_obj_count = 0
        self.bucket_object_count = 0
        self.bucket_objects_processed = 0
        self.bucket_stat_errors = 0
        self.results_lock = threading.RLock()   # Checks record results from the resolver and their own threads
        self.results = {}
        self.results_size = len(json.dumps(self.results))  # Serialized size of self.results, kept up to date

    # ---------------------------------------------------------------- its checks

    def made_checks(self) -> List[BucketCheck]:
        """The parts of the checks this scan makes, in order."""
        return [bc for bc in self.checks.values() if bc.made]

    def makes(self, name: str) -> bool:
        """Whether this scan makes a check."""
        return name in self.checks and self.checks[name].made

    def primary(self) -> BucketCheck:
        """
        The first check the scan makes: the bucket's own fields of its sync state
        ( its object counts and scan rate ) are this check's.  The gap check's fields
        are the bucket's; another check's are named with its state_prefix.
        """
        return self.made_checks()[0]

    def counts(self) -> Dict[str, int]:
        """Every check's counts, by name ( for the heartbeat )."""
        return {count: value for bc in self.checks.values() for count, value in bc.counts().items()}

    def found(self) -> str:
        """What the checks it makes found, for the log: e.g. ', gap_count 2, repeat_count 1'."""
        return "".join(f", {count} {value}" for bc in self.made_checks() for count, value in bc.counts().items()
                       if count in bc.RESULT_COUNTS)

    def after(self) -> None:
        """The scan is recorded: each check hands on what it found ( e.g. for repair )."""
        for bc in self.made_checks():
            bc.after()

    # ---------------------------------------------------------------- results

    def _entry(self, object_name: str, epoch: Optional[float]) -> Dict:
        """An S3 object's results entry, made if new; with results_lock held."""
        # self.results_size tracks len(json.dumps(self.results)) exactly as entries are
        # added: re-serializing the results for every gap cost milliseconds per gap
        # once they grew toward 4mb, slowing scans of buckets with many gaps.
        # ( json.dumps output is ASCII, so its length is its size in bytes. )
        if object_name not in self.results:
            entry = {"epoch": round(time.time(), 3) if epoch is None else epoch}
            for bc in self.checks.values():
                if bc.check.empty_result is not None:
                    entry[bc.check.result_key] = json.loads(json.dumps(bc.check.empty_result))
            self.results_size += (2 if self.results else 0) + len(json.dumps(object_name)) + 2 + len(json.dumps(entry))
            self.results[object_name] = entry
        return self.results[object_name]

    def _flush_if_full(self) -> None:
        if self.results_size >= self.RESULTS_OBJECT_SIZE:
            self.write_result_object(False)

    def append_result(self, object_name: str, key: str, item, epoch: Optional[float] = None) -> None:
        """
        Append to the list under key in an S3 object's results entry ( the check's
        empty_result must be [] ).  epoch: when it was found ( carried over results ).
        """
        with self.results_lock:
            values = self._entry(object_name, epoch)[key]
            self.results_size += (2 if values else 0) + len(json.dumps(item))
            values.append(item)
            self._flush_if_full()

    def set_result(self, object_name: str, key: str, value, epoch: Optional[float] = None) -> None:
        """Set key in an S3 object's results entry.  epoch: when it was found ( carried over results )."""
        with self.results_lock:
            entry = self._entry(object_name, epoch)
            # The entry is never empty ( it has its epoch ), so a key adds ', "key": value'
            if key in entry:
                self.results_size -= 2 + len(json.dumps(key)) + 2 + len(json.dumps(entry[key]))
            self.results_size += 2 + len(json.dumps(key)) + 2 + len(json.dumps(value))
            entry[key] = value
            self._flush_if_full()

    def restore_results(self, carried: Dict[str, Dict]) -> None:
        """Add carried over results ( see read_kept_results ), counted as this scan's."""
        with self.results_lock:
            for object_name, entry in carried.items():
                for bc in self.checks.values():
                    if not bc.made and entry.get(bc.check.result_key):
                        bc.restore(object_name, entry[bc.check.result_key], entry.get("epoch"))

    def write_result_object(self, final: bool = False) -> None:
        """
        Write gap results to a result object in the cluster.

        Args:
            final (bool): Whether this is the final write for the bucket
        """
        with self.results_lock:
            self._write_result_object(final)

    def _write_result_object(self, final: bool) -> None:
        """write_result_object, with results_lock held."""
        if len(self.results):
            self.results_obj_count += 1  # Increment first, so 0 means no objects in the bucket status omap.
            results_data = json.dumps(self.results)   # Serialized once for the size, the write and any error dump
            results_object = self.results_object_name(self.results_obj_count)
            logger.info("Writing result object %s of %i bytes", results_object, len(results_data))
            try:
                if not self.ceph.stat_syncpool_object(results_object):
                    self.ceph.write_syncpool_object_data(results_object,"")
                self.ceph.write_syncpool_object_data(results_object,results_data)
            except Exception as e:  # pylint: disable=broad-exception-caught  # any failure: dump results to the log
                logger.error("Failed to write results to %s: %s", results_object, e)
                logger.critical("Dumping result here due to failure to write %s: %s", results_object, results_data)
            else:
                bucket_statistics = {"results_obj_count": self.results_obj_count}
                for bc in self.checks.values():
                    bucket_statistics.update({count: getattr(bc, count) for count in bc.RESULT_COUNTS})
                bucket_statistics["latest_scan"] = round(time.time(), 3)
                self.record_results_count(bucket_statistics)

            self.results={}
            self.results_size = len(json.dumps(self.results))
            if final:
                self.results_obj_count = 0
        else:
            self.results_obj_count = 0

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
        - An object missing from every pool is handed to the checks the scan makes
          ( see BucketCheck.on_missing: the gap check records it ).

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
        while any(r != -errno.ENOENT for r in results) and attempt < self.scanner.STAT_RETRIES:
            attempt += 1
            logger.warning("Stat of %s returned %s, retrying (%i/%i).", rados_object, results, attempt, self.scanner.STAT_RETRIES)
            time.sleep(self.scanner.STAT_RETRY_DELAY * attempt)
            results = self.wait_stat_ops(self.ceph.async_stat_datapool_object(rados_object, None, locator))
            if 0 in results:
                return self.found_size(rados_object, locator)

        if all(r == -errno.ENOENT for r in results):
            for bc in self.made_checks():
                bc.on_missing(op_obj['user_object'], rados_object, op_obj.get('marker'))
        else:
            self.bucket_stat_errors += 1
            logger.error("Unable to stat s3://%s/%s rados object %s, results: %s.  Bucket scan will be marked failed.",
                         op_obj['bucket'], op_obj['user_object'], rados_object, results)
        return None

    def check_rados_objects(self, bucket_name: str, bucket_marker: str,
                            items: Iterable[Tuple[str, str, Optional[bool], Optional[str], bool]],
                            progress: "ScanProgress") -> int:
        """
        Stat RADOS objects, and hand the outcome to the checks the scan makes: each
        missing one ( BucketCheck.on_missing ), and each S3 object's RADOS objects
        and their sizes once all are in ( BucketCheck.on_group ).  The RADOS objects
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
        #   checking the remaining pools, retries, and the checks' on_missing and
        #   on_group.  It is the only thread of this scan that calls them.
        tracker = InflightTracker(None, parent=self.scanner.register_scan(progress))
        unresolved = queue.SimpleQueue()
        bucket_rados_obj_count = 0
        last_user_object_processed = None

        # Each S3 object's RADOS objects come together, so they are grouped by S3
        # object name, and once every stat of a group has reported, the group is
        # handed to the checks ( e.g. the repeated data check reads its data ).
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
            for bc in self.made_checks():
                try:
                    bc.on_group(group)
                except Exception as e:  # pylint: disable=broad-exception-caught
                    logger.error("Error checking s3://%s/%s for %s: %s", bucket_name, group["object"], bc.check.title, e)

        def resolver() -> None:
            while True:
                item = unresolved.get()
                if item is None:
                    break
                if item[0] == "check":
                    check_group(item[1])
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
            try:
                for bc in self.made_checks():
                    try:
                        bc.finish()   # e.g. every object handed to the repeated data check recorded
                    except Exception as e:  # pylint: disable=broad-exception-caught
                        self.bucket_stat_errors += 1
                        logger.error("Error finishing the %s check of %s: %s", bc.check.title, bucket_name, e)
            finally:
                self.scanner.unregister_scan(progress)
        return bucket_rados_obj_count


class BucketLifecycleMixin:
    """A bucket's scan: its start and end in its sync state, and the 'bucket radoslist' scan.  Part of CephGapScanner ( see scan/scanner.py )."""

    STAT_RETRIES = 3          # Retries for stat errors other than ENOENT
    STAT_RETRY_DELAY = 1.0    # Seconds, multiplied by the attempt number
    BUCKET_RADOSLIST_COMMAND = ['radosgw-admin', 'bucket', 'radoslist', b'--rgw-obj-fs=' + RADOSLIST_FS]
    BUCKET_STATS_COMMAND = ['radosgw-admin', 'bucket', 'stats']

    def start_bucket(self, scan: BucketScan, bucket_name, match: str = '') -> None:
        """
        Initialize processing for a bucket, for the checks the scan makes ( see
        bucket_scan_plan ).  The bucket's results are replaced, except those of a check
        the scan doesn't make, which are carried over ( with the check's own objects,
        e.g. the repeated data checks ): a gap scan alone keeps the stored repeated
        data, a repeated data check alone the stored gaps.

        The bucket's own fields ( its object counts, start time ... ) are its gap
        scan's: a scan without it leaves them, and only changes its checks' fields.

        Args:
            scan (BucketScan): The bucket's scan
            bucket_name (str): Name of the bucket to process
            match (str): Prefix match filter for objects
        """
        old = self.get_bucket_meta(bucket_name) or {}
        self.upgrade_bucket_meta(old)
        kept = [bc.check for bc in scan.checks.values() if not bc.made]
        carried = self.read_kept_results(bucket_name, [check.result_key for check in kept])
        self.delete_gap_objects([ bucket_name ], keep=tuple(kept))
        shardid = self.hash_bucket_name(bucket_name)
        now = round(time.time(), 3)
        base = [bc for bc in scan.made_checks() if not bc.check.state_prefix]
        if base:
            logger.debug("Setting bucket start metadata to sync shard %i", shardid)
            sync_metadata = { "hostname": self.MYHOST, "pid": self.MYPID, "bucket_object_count": scan.bucket_object_count,
                             "bucket_objects_processed": scan.bucket_objects_processed,
                             "rados_obj_count": 0, "start_time": now }
            # The other checks' state stays: it is kept, or replaced below
            for check in self.checks:
                if check.state_prefix:
                    sync_metadata.update({k: v for k, v in old.items() if k.startswith(check.state_prefix)})
                    sync_metadata.setdefault(check.completed_field, 0)   # Never made
        else:
            sync_metadata = dict(old, hostname=self.MYHOST, pid=self.MYPID)
        for bc in scan.made_checks():
            sync_metadata.update(bc.check.start_state(now, match))
        sync_metadata["meta_version"] = self.META_VERSION
        self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{shardid}", bucket_name, json.dumps(sync_metadata))
        if carried:
            logger.info("Keeping the stored %s of %i S3 object(s) in %s",
                        " and ".join(check.title for check in kept if any(check.result_key in e for e in carried.values())),
                        len(carried), bucket_name)
            scan.restore_results(carried)
        self.touch_sync_state(bucket_name,0)

    def read_kept_results(self, bucket_name: str, keys: List[str]) -> Dict[str, Dict]:
        """
        The stored results of a bucket to carry over: each S3 object's entries under
        keys ( the result_key of each check kept ) and its epoch.
        """
        if not keys:
            return {}
        kept = {}
        for object_name, entry in self.read_gap_results(bucket_name).items():
            values = {key: entry[key] for key in keys if entry.get(key)}
            if values:
                kept[object_name] = {"epoch": entry.get("epoch"), **values}
        return kept

    def end_bucket(self, scan: BucketScan, bucket_name: str, rados_obj_count: int) -> None:
        """
        Mark the completion of processing a specified bucket.

        Args:
            scan (BucketScan): The bucket's scan ( or its index shard run's totals )
            bucket_name (str): Name of the bucket that was processed
            rados_obj_count (int): Count of RADOS objects processed
        """
        now = round(time.time(),3)
        update_data = self.scan_fields(scan, rados_obj_count)
        for bc in scan.made_checks():
            update_data.update(bc.end_state(now, self.match))
        update_data["meta_version"] = self.META_VERSION
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        for bc in scan.made_checks():
            bc.set_counts({})

    def scan_fields(self, scan: BucketScan, rados_obj_count: int) -> Dict:
        """The bucket's own fields of its sync state at a scan's end: only a gap scan's ( see start_bucket )."""
        if any(not bc.check.state_prefix for bc in scan.made_checks()):
            return { "bucket_object_count": scan.bucket_object_count, "rados_obj_count": rados_obj_count,
                     "bucket_objects_processed": scan.bucket_objects_processed }
        return {}

    def fail_bucket(self, scan: BucketScan, bucket_name: str, rados_obj_count: int, error: str) -> None:
        """
        Mark a bucket scan as failed.  Each check's completion time is 0, so the
        bucket is not reported as cleanly scanned and will be rescanned on the next run.

        Args:
            scan (BucketScan): The bucket's scan ( or its index shard run's totals )
            bucket_name (str): Name of the bucket that was processed
            rados_obj_count (int): Count of RADOS objects processed
            error (str): Description of the failure
        """
        logger.error("Scan of bucket %s failed: %s", bucket_name, error)
        self.run_counts["failed"] += 1
        now = round(time.time(),3)
        update_data = self.scan_fields(scan, rados_obj_count)
        for bc in scan.made_checks():
            update_data.update(bc.fail_state(now, error))
        update_data["meta_version"] = self.META_VERSION
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        for bc in scan.made_checks():
            bc.set_counts({})

    def update_scan_rate(self, scan: BucketScan, bucket_name: str, total_time: float, objects_per_sec: float) -> None:
        """Record a scan's time and rate, as its first check's ( see BucketScan.primary )."""
        prefix = scan.primary().check.state_prefix
        self.update_bucket(bucket_name, { f"{prefix}total_time_secs": round(total_time, 3),
                                          f"{prefix}objects_per_sec": objects_per_sec })

    def scan_bucket(self, scan: BucketScan, bucket_name: str) -> None:
        """
        Scan a single bucket with 'bucket radoslist'.  The caller must hold the bucket's lock.

        Args:
            scan (BucketScan): The bucket's scan
            bucket_name (str): Name of the bucket to scan
        """
        logger.info("Processing %s", bucket_name)
        self.processed_bucket_count += 1   # pylint: disable=no-member  # CephGapScanner's count

        bucket_rados_obj_count = 0
        start_time = round(time.time(),3)
        self.start_bucket(scan, bucket_name, self.match)

        with subprocess.Popen(self.BUCKET_STATS_COMMAND + [f"--bucket={bucket_name}"], bufsize=1048576,
                              shell=False, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as bsl:
            bsl_data, _ = bsl.communicate()

        # A failed stats call must not be mistaken for an empty bucket.
        if bsl.returncode != 0:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"'bucket stats' exited with code {bsl.returncode}")
            return None
        try:
            bucket_stats = json.loads(bsl_data.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"'bucket stats' output is not valid JSON: {e}")
            return None

        # A bucket with no objects has no 'rgw.main' usage category.
        num_objects = bucket_stats.get('usage', {}).get('rgw.main', {}).get('num_objects', 0)
        if num_objects == 0:
            logger.debug("Bucket %s has zero objects.  Skipping.", bucket_name)
            now_time = round(time.time(),3)
            self.output_status(bucket_name, bucket_rados_obj_count, now_time - start_time)
            self.update_scan_rate(scan, bucket_name, now_time - start_time, 0.0)
            self.end_bucket(scan, bucket_name, bucket_rados_obj_count)
            return None

        scan.bucket_object_count=num_objects
        self.update_bucket(bucket_name, { "bucket_object_count": scan.bucket_object_count } )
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
            bucket_rados_obj_count = scan.check_rados_objects(bucket_name, bucket_marker,
                                                              radoslist_items(brl.stdout), progress)
        if bare_objects:
            logger.info("Bucket %s: %i RADOS object(s) of incomplete multipart uploads listed without a name: "
                        "not checked", bucket_name, bare_objects)

        # Gaps found so far are real, so keep them even if the scan failed.
        scan.write_result_object(final=True)

        now_time = round(time.time(),3)
        self.output_status(bucket_name, bucket_rados_obj_count, now_time - start_time)

        total_time = now_time - start_time
        # Whole-bucket average: RADOS objects submitted over the full scan time (including 'bucket stats').
        objects_per_sec = round(bucket_rados_obj_count / total_time, 1) if total_time > 0 else 0.0
        self.update_scan_rate(scan, bucket_name, total_time, objects_per_sec)
        if brl.returncode != 0:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"'bucket radoslist' exited with code {brl.returncode}")
        elif malformed_lines:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"{malformed_lines} unparseable 'bucket radoslist' line(s)")
        elif scan.bucket_stat_errors:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"{scan.bucket_stat_errors} rados object(s) could not be stat'd")
        else:
            self.end_bucket(scan, bucket_name, bucket_rados_obj_count)
        return None
