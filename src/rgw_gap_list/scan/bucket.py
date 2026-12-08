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
from ..listing.radoslist import RADOSLIST_FS, iter_radoslist
from ..checks.repeat.checker import RepeatChecker
from .inflight import InflightTracker, ScanProgress
from ..util import logger


class BucketScan:
    """
    One scan of a bucket, or of one of its index shards: its counts and results, and
    the stat of each of its RADOS objects ( check_rados_objects ), which records gaps
    and hands objects to the repeated data check.  The process's scanner
    ( CephGapScanner ) makes it, and holds what the process's scans share: the
    connection, the stat limit and the heartbeat's progress, the repeated data
    checker and repair thread, and the false gap check.

    A bucket's results go in results.<bucket>.<n> ( see StateStoreMixin ), an index
    shard's in objects of its own ( see ShardRunMixin.scan_index_shard ):
    results_object_name and record_results_count say where.

    Args:
        scanner: The process's scanner
        bucket_name (str): The bucket
        do_gaps (bool): The scan records gaps ( see SchedulerMixin.bucket_scan_plan )
        do_repeat (bool): ... and, with --check-repeat, checks for repeated data
        results_object_name: Results object idx ( from 1 ) -> its name; default the bucket's
        record_results_count: Called with the counts after each results object is written;
            default: stored in the bucket's sync state
        false_gap_checks (bool): The listing may hold RADOS objects that never exist
            ( 'bucket radoslist': see GapCheckMixin.false_gap_suspect )
    """

    def __init__(self, scanner, bucket_name: str, do_gaps: bool = True, do_repeat: bool = True,
                 results_object_name: Optional[Callable[[int], str]] = None,
                 record_results_count: Optional[Callable[[Dict], None]] = None,
                 false_gap_checks: bool = True) -> None:
        self.scanner = scanner
        self.ceph = scanner.ceph
        self.bucket_name = bucket_name
        self.do_gaps = do_gaps
        self.do_repeat = do_repeat
        self.repeat_checker: Optional[RepeatChecker] = scanner.repeat_checker   # Set by --check-repeat
        self.false_gap_checks = false_gap_checks
        self.results_object_name = results_object_name or (lambda idx: scanner.results_object_name(bucket_name, idx))
        self.record_results_count = record_results_count \
            or (lambda stats: scanner.record_results_count(bucket_name, stats))
        self.bucket_gap_count = 0
        self.bucket_gap_results_obj_count = 0
        self.bucket_object_count = 0
        self.bucket_objects_processed = 0
        self.bucket_objects_with_gaps = 0
        self.bucket_gap_objects = set()
        self.bucket_repeat_count = 0       # S3 objects with repeated data ( see RepeatChecker )
        self.bucket_repeat_checked = 0     # S3 objects whose data was checked for it
        self.bucket_repeat_unchecked = 0   # S3 objects whose data could not be read
        self.bucket_stat_errors = 0
        self.results_lock = threading.RLock()   # The resolver records gaps, RepeatChecker workers repeated data
        self.results = {}
        self.results_size = len(json.dumps(self.results))  # Serialized size of self.results, kept up to date
        self.suspect_gaps: List[Tuple[str, str]] = []   # See check_aio_result
        self.repair_pending = []   # Repeated data found, queued for the repair thread when the scan ends

    def repeat_on(self) -> bool:
        """Whether this bucket's scan checks for repeated data."""
        return self.repeat_checker is not None and self.do_repeat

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
            self.write_result_object(False)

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
        if self.scanner.repair_queue is not None and new:
            self.repair_pending.append((bucket_name, object_name, repeated))

        if self.results_size >= 1<<22: # 4mb
            self.write_result_object(False)

    def restore_results(self, bucket_name: str, carried: Dict[str, Dict]) -> None:
        """Add carried over results ( see read_kept_results ), counted as this scan's."""
        with self.results_lock:
            for object_name, entry in carried.items():
                for rados_object in entry.get("missing_rados_objects", []):
                    self._add_result_entry(bucket_name, object_name, rados_object, entry.get("epoch"))
                if "repeated_data" in entry:
                    self._add_repeat_entry(bucket_name, object_name, entry["repeated_data"], entry.get("epoch"), new=False)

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
            self.bucket_gap_results_obj_count += 1  # Increment first, so 0 means no objects in the bucket status omap.
            results_data = json.dumps(self.results)   # Serialized once for the size, the write and any error dump
            results_object = self.results_object_name(self.bucket_gap_results_obj_count)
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
                self.record_results_count(bucket_statistics)

            self.results={}
            self.results_size = len(json.dumps(self.results))
            if final:
                self.bucket_gap_results_obj_count = 0
        else:
            self.bucket_gap_results_obj_count = 0

    def queue_repairs(self, bucket_name: str) -> None:
        """Hand the repeated data found in a bucket's scan to the repair thread."""
        if self.scanner.repair_queue is not None and self.repair_pending:
            logger.info("Queueing %i repeated data object(s) in %s for checking", len(self.repair_pending), bucket_name)
            self.scanner.repair_queue.put((bucket_name, self.repair_pending))
        self.repair_pending = []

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
        while any(r != -errno.ENOENT for r in results) and attempt < self.scanner.STAT_RETRIES:
            attempt += 1
            logger.warning("Stat of %s returned %s, retrying (%i/%i).", rados_object, results, attempt, self.scanner.STAT_RETRIES)
            time.sleep(self.scanner.STAT_RETRY_DELAY * attempt)
            results = self.wait_stat_ops(self.ceph.async_stat_datapool_object(rados_object, None, locator))
            if 0 in results:
                return self.found_size(rados_object, locator)

        if all(r == -errno.ENOENT for r in results) and self.false_gap_checks and self.do_gaps \
                and self.scanner.false_gap_suspect(rados_object, op_obj['user_object'], op_obj.get('marker')):
            self.suspect_gaps.append((op_obj['user_object'], rados_object))
        elif all(r == -errno.ENOENT for r in results):
            self.add_result_entry(bucket_name=op_obj['bucket'], object_name=op_obj['user_object'], rados_object=rados_object)
            logger.debug("[NOT FOUND] s3://%s/%s MISSING %s", op_obj['bucket'], op_obj['user_object'], rados_object)
        else:
            self.bucket_stat_errors += 1
            logger.error("Unable to stat s3://%s/%s rados object %s, results: %s.  Bucket scan will be marked failed.",
                         op_obj['bucket'], op_obj['user_object'], rados_object, results)
        return None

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
        tracker = InflightTracker(None, parent=self.scanner.register_scan(progress))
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
            self.scanner.unregister_scan(progress)
            try:
                self.resolve_suspect_gaps(bucket_name)
            except Exception as e:  # pylint: disable=broad-exception-caught
                # Unconfirmed: keep them as gaps
                logger.error("Error checking the possible false gaps of %s: %s", bucket_name, e)
                for object_name, rados_object in self.suspect_gaps:
                    self.add_result_entry(bucket_name=bucket_name, object_name=object_name, rados_object=rados_object)
                self.suspect_gaps = []
        return bucket_rados_obj_count

    def resolve_suspect_gaps(self, bucket_name: str) -> None:
        """Record the suspect gaps of a bucket's scan that are real ( see false_gaps )."""
        if not self.suspect_gaps:
            return
        found = self.scanner.false_gaps(bucket_name, self.suspect_gaps)
        for object_name, rados_object in self.suspect_gaps:
            if (object_name, rados_object) in found:
                logger.info("Not a gap: s3://%s/%s %s is %s", bucket_name, object_name, rados_object,
                            found[(object_name, rados_object)])
            else:
                self.add_result_entry(bucket_name=bucket_name, object_name=object_name, rados_object=rados_object)
        if found:
            logger.info("%i RADOS object(s) listed by 'bucket radoslist' for s3://%s are not gaps", len(found), bucket_name)
        self.suspect_gaps = []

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


class BucketLifecycleMixin:
    """A bucket's scan: its start and end in its sync state, and the 'bucket radoslist' scan.  Part of CephGapScanner ( see scan/scanner.py )."""

    STAT_RETRIES = 3          # Retries for stat errors other than ENOENT
    STAT_RETRY_DELAY = 1.0    # Seconds, multiplied by the attempt number
    BUCKET_RADOSLIST_COMMAND = ['radosgw-admin', 'bucket', 'radoslist', b'--rgw-obj-fs=' + RADOSLIST_FS]
    BUCKET_STATS_COMMAND = ['radosgw-admin', 'bucket', 'stats']

    def start_bucket(self, scan: BucketScan, bucket_name, match: str = '') -> None:
        """
        Initialize processing for a bucket, for the checks set by the scan's do_gaps
        and do_repeat ( see bucket_scan_plan ).  The bucket's results are replaced, except
        those of a check this scan doesn't make: a gap scan alone keeps the stored
        repeated data ( and its checks ), a repeated data check alone the stored gaps.

        Args:
            scan (BucketScan): The bucket's scan
            bucket_name (str): Name of the bucket to process
            match (str): Prefix match filter for objects
        """
        old = self.get_bucket_meta(bucket_name) or {}
        self.upgrade_bucket_meta(old)
        keep = None
        if scan.do_gaps and not scan.repeat_on():
            keep = "repeated_data"
        elif scan.repeat_on() and not scan.do_gaps:
            keep = "missing_rados_objects"
        carried = self.read_kept_results(bucket_name, keep)
        self.delete_gap_objects([ bucket_name ], keep_checks=keep == "repeated_data")
        shardid = self.hash_bucket_name(bucket_name)
        now = round(time.time(), 3)
        if scan.do_gaps:
            logger.debug("Setting bucket start metadata to sync shard %i", shardid)
            sync_metadata = { "hostname": self.MYHOST, "pid": self.MYPID, "bucket_object_count": scan.bucket_object_count,
                             "bucket_objects_processed": scan.bucket_objects_processed,
                             "bucket_objects_with_gaps": scan.bucket_objects_with_gaps,
                             "rados_obj_count": 0, "gap_count": 0, "start_time": now,
                             "end_time": 0, "match": match }
            # The repeated data check's state stays: it is kept, or replaced below
            sync_metadata.update({k: v for k, v in old.items() if k.startswith("repeat_")})
            sync_metadata.setdefault("repeat_scan_time", 0)   # Never checked for repeated data
        else:
            sync_metadata = dict(old, hostname=self.MYHOST, pid=self.MYPID)
        if scan.repeat_on():
            # Its results are being replaced: not checked until this check completes
            sync_metadata.update({"repeat_scan_time": 0, "repeat_start_time": now, "repeat_error": ""})
        sync_metadata["meta_version"] = self.META_VERSION
        self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{shardid}", bucket_name, json.dumps(sync_metadata))
        if carried:
            logger.info("Keeping the stored %s of %i S3 object(s) in %s", "gaps" if keep == "missing_rados_objects"
                        else "repeated data", len(carried), bucket_name)
            scan.restore_results(bucket_name, carried)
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

    def end_bucket(self, scan: BucketScan, bucket_name: str, rados_obj_count: int) -> None:
        """
        Mark the completion of processing a specified bucket.

        Args:
            scan (BucketScan): The bucket's scan ( or its index shard run's totals )
            bucket_name (str): Name of the bucket that was processed
            rados_obj_count (int): Count of RADOS objects processed
        """
        now = round(time.time(),3)
        update_data = {}
        if scan.do_gaps:
            update_data = { "end_time": now, "gap_count": scan.bucket_gap_count,
                            "bucket_object_count": scan.bucket_object_count, "rados_obj_count": rados_obj_count,
                            "bucket_objects_processed": scan.bucket_objects_processed,
                            "bucket_objects_with_gaps": scan.bucket_objects_with_gaps }
        if scan.repeat_on():
            update_data.update({ **scan.repeat_stats(), "repeat_scan_time": now, "repeat_match": self.match,
                                 "repeat_error": "" })
        update_data["meta_version"] = self.META_VERSION
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        scan.bucket_gap_count = 0
        scan.reset_repeat_stats()

    def fail_bucket(self, scan: BucketScan, bucket_name: str, rados_obj_count: int, error: str) -> None:
        """
        Mark a bucket scan as failed.  end_time stays 0, so the bucket is not
        reported as cleanly scanned and will be rescanned on the next run.

        Args:
            scan (BucketScan): The bucket's scan ( or its index shard run's totals )
            bucket_name (str): Name of the bucket that was processed
            rados_obj_count (int): Count of RADOS objects processed
            error (str): Description of the failure
        """
        logger.error("Scan of bucket %s failed: %s", bucket_name, error)
        self.run_counts["failed"] += 1
        now = round(time.time(),3)
        update_data = {}
        if scan.do_gaps:
            update_data = { "end_time": 0, "failed_time": now, "error": error,
                            "gap_count": scan.bucket_gap_count,
                            "bucket_object_count": scan.bucket_object_count, "rados_obj_count": rados_obj_count,
                            "bucket_objects_processed": scan.bucket_objects_processed,
                            "bucket_objects_with_gaps": scan.bucket_objects_with_gaps }
        if scan.repeat_on():
            # Not checked: due again ( the period is not recorded as checked )
            update_data.update({ **{k: v for k, v in scan.repeat_stats().items() if k != "repeat_period"},
                                 "repeat_scan_time": 0, "repeat_failed_time": now, "repeat_error": error })
        update_data["meta_version"] = self.META_VERSION
        self.update_bucket(bucket_name, update_data)
        self.touch_sync_state(bucket_name, rados_obj_count)
        scan.bucket_gap_count = 0
        scan.reset_repeat_stats()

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
            prefix = "" if scan.do_gaps else "repeat_"
            self.update_bucket(bucket_name, { f"{prefix}total_time_secs": round(now_time - start_time,3),
                                              f"{prefix}objects_per_sec": 0.0 })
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
        prefix = "" if scan.do_gaps else "repeat_"   # A repeated data check alone keeps the gap scan's
        self.update_bucket(bucket_name, { f"{prefix}total_time_secs": round(total_time,3),
                                          f"{prefix}objects_per_sec": objects_per_sec })
        if brl.returncode != 0:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"'bucket radoslist' exited with code {brl.returncode}")
        elif malformed_lines:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"{malformed_lines} unparseable 'bucket radoslist' line(s)")
        elif scan.bucket_stat_errors:
            self.fail_bucket(scan, bucket_name, bucket_rados_obj_count, f"{scan.bucket_stat_errors} rados object(s) could not be stat'd")
        else:
            self.end_bucket(scan, bucket_name, bucket_rados_obj_count)
        return None
