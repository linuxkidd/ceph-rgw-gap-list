"""
Gaps: RADOS objects that RGW's manifests name but that no longer exist, so the S3
object can't be read.  Each RADOS object a scan lists is stat'd ( BucketScan ); one
missing from every data pool is a gap, recorded under "missing_rados_objects" in
its S3 object's results entry.

Some RADOS objects that 'bucket radoslist' lists never exist ( false gaps: see
false_gap_suspect ); they are checked before being recorded.
"""

import errno
import json
import re
import subprocess
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Optional, Tuple

from .base import BucketCheck, Check
from ..ceph.names import head_locator, split_object_key
from ..ceph.radosgw_admin import BI_LIST_LIMIT, bi_list_max_entries
from ..scan.inflight import InflightTracker
from ..util import logger, text_line


class GapCheck(Check):
    """The gap check: always made."""

    name = "gaps"
    title = "gaps"
    order = 10
    result_key = "missing_rados_objects"
    empty_result = []            # Every results entry has its list, if empty
    state_prefix = ""            # Its fields predate the other checks'
    completed_field = "end_time"
    match_field = "match"

    FLAG_DELETE_MARKER = 0x4  # RGW_BUCKET_DIRENT_FLAG_DELETE_MARKER, in a bucket index entry's flags
    TAIL_RE = re.compile(r'__multipart_|__shadow_')

    def __init__(self) -> None:
        super().__init__()
        self.found_count = 0       # -x: RADOS objects found after all
        self.not_gaps = 0          # -x: false gaps recorded by older versions
        self.affected = defaultdict(set)   # --promexport: ( bucket, kind ) -> S3 objects with gaps
        self.missing = defaultdict(int)    # --promexport: ( bucket, kind ) -> missing RADOS objects

    @property
    def enabled(self) -> bool:
        return True

    def due(self, bucket_name: str, meta: Dict) -> bool:
        return self.scanner.check_due(bucket_name, "gap scan", meta.get(self.completed_field, 0),
                                      meta.get(self.match_field, ""))

    def in_run(self, run: Dict) -> bool:
        return bool(run.get("do_gaps", True))

    def start_state(self, now: float, match: str) -> Dict:
        return {"gap_count": 0, "bucket_objects_with_gaps": 0, "end_time": 0, "match": match}

    # ---------------------------------------------------------------- false gaps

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
                if self.scanner.ceph.has_xattr(olh, "user.rgw.olh.info", locator):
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

    # ---------------------------------------------------------------- -g / -x

    def review(self, gap_results: Dict[str, Dict[str, Dict]], review) -> None:
        """
        -x: stat each missing RADOS object again, in every data pool ( one found is
        dropped ), then drop the false gaps older versions recorded.
        """
        self.found_count = self.not_gaps = 0
        if not review.verify:
            return
        ceph = self.scanner.ceph
        # Every pool is stat'd at once, each with a callback, and the callback that
        # delivers an object's last result resolves it.  Callbacks run on librados
        # threads and only take results_lock briefly, so nothing blocks there.  At
        # most max_inflight objects are being verified at a time.
        results_lock = threading.Lock()
        tracker = InflightTracker(self.scanner.max_inflight)
        pool_count = len(ceph.pool_ioctl)

        def resolve(bucket: str, obj_name: str, rados_obj: str, results: List[int]) -> None:
            """Apply one object's stat results ( called with results_lock held )."""
            if 0 in results:
                logger.debug("Found %s", rados_obj)
                self.found_count += 1
                # Each listed RADOS object is verified once, and an entry is dropped only once
                # its list is empty, so the entry and this RADOS object are still there.
                gap_results[bucket][obj_name][self.result_key].remove(rados_obj)
                review.drop(gap_results, bucket, obj_name)
            elif len(results) < pool_count or any(r != -errno.ENOENT for r in results):
                # Not confirmed missing either: leave it listed, but say so.
                review.verify_errors += 1
                logger.error("Unable to verify %s, stat results: %s", rados_obj, results)

        def verify_object(bucket: str, obj_name: str, rados_obj: str) -> None:
            """Submit the stats for one object; it is resolved when its last result arrives."""
            state = {"results": [], "expected": None, "resolved": False}

            def finish_if_complete() -> None:
                # Called with results_lock held, by the last callback or, if every stat has
                # already reported, by the submitting thread: resolve exactly once, when
                # every submitted stat has reported.  An error leaves the object listed.
                if not state["resolved"] and state["expected"] is not None and len(state["results"]) == state["expected"]:
                    state["resolved"] = True
                    try:
                        resolve(bucket, obj_name, rados_obj, state["results"])
                    except Exception as e:  # pylint: disable=broad-exception-caught  # never raise into librados
                        review.verify_errors += 1
                        logger.error("Error verifying %s: %s", rados_obj, e)
                    finally:
                        tracker.release()

            def on_stat(completion, _size, _mtime) -> None:
                try:
                    rv = completion.get_return_value()
                except Exception:  # pylint: disable=broad-exception-caught  # never raise into librados
                    rv = -errno.EIO
                with results_lock:
                    state["results"].append(rv)
                    finish_if_complete()

            tracker.acquire()
            submitted = 0
            locator = head_locator(rados_obj, obj_name)
            try:
                for idx in range(pool_count):
                    ceph.aio_stat_pool(rados_obj, idx, on_stat, locator)
                    submitted += 1
            finally:
                # Fewer results than pools ( submission failed part way ) is reported
                # as unverified by resolve().
                with results_lock:
                    state["expected"] = submitted
                    finish_if_complete()

        # Iterate over copies: callbacks remove entries as objects are found
        to_verify = [(bucket_name, object_name, rados_object) for bucket_name, bucket_data in gap_results.items()
                     for object_name, object_data in bucket_data.items() for rados_object in object_data[self.result_key]]
        try:
            for bucket_name, object_name, rados_object in to_verify:
                logger.debug("Verifying %s", rados_object)
                verify_object(bucket_name, object_name, rados_object)
        finally:
            tracker.wait_idle()   # Every submitted object resolved before reporting

        # Gaps recorded by older versions that are not gaps ( see false_gap_suspect )
        for bucket_name, bucket_data in list(gap_results.items()):
            suspects = [(object_name, rados_object) for object_name, object_data in bucket_data.items()
                        for rados_object in object_data[self.result_key]
                        if self.false_gap_suspect(rados_object, object_name)]
            if not suspects:
                continue
            for (object_name, rados_object), why in self.false_gaps(bucket_name, suspects).items():
                logger.info("Not a gap: s3://%s/%s %s is %s", bucket_name, object_name, rados_object, why)
                self.not_gaps += 1
                bucket_data[object_name][self.result_key].remove(rados_object)
                review.drop(gap_results, bucket_name, object_name)

    def text_lines(self, bucket_name: str, object_name: str, entry: Dict, review) -> List[str]:
        missing_text = "STILL MISSING" if review.verify else "MISSING"
        return [text_line(f"s3://{bucket_name}/{object_name} {missing_text} {rados_object}")
                for rados_object in entry.get(self.result_key, [])]

    def summary_lines(self, gap_results: Dict[str, Dict[str, Dict]], review) -> List[str]:
        missing_count = sum(len(entry.get(self.result_key, [])) for bucket_data in gap_results.values()
                            for entry in bucket_data.values())
        verified = "Verified " if review.verify else ""
        found = f", but found {self.found_count} rados objects" if self.found_count else ""
        found += f", {self.not_gaps} not gaps ( listed by 'bucket radoslist' but never created )" if self.not_gaps else ""
        return [f"{verified}Missing {missing_count} rados objects{found}"]

    def json_fields(self, gap_results: Dict[str, Dict[str, Dict]], review) -> Dict:
        return {"found_count": self.found_count, "not_gaps": self.not_gaps} if review.verify else {}

    # ---------------------------------------------------------------- -r

    def report_found(self, data: Dict) -> str:
        return f"found {data.get('bucket_objects_with_gaps', 0)} S3 / {data.get('gap_count', 0)} rados gaps"

    def host_fields(self, status: Dict) -> List[str]:
        return [f"Gap Count: {status['gap_count']}"]

    # ---------------------------------------------------------------- --promexport

    def classify(self, oid: str, object_name: str) -> str:
        """--promexport: the kind of a missing RADOS object."""
        if self.TAIL_RE.search(oid):
            return "multipart_tail"
        if oid.endswith("_" + object_name):
            return "head"
        return "other"

    def metrics_collect(self, bucket_name: str, results: Dict[str, Dict]) -> None:
        for object_name, object_data in results.items():
            for rados_object in object_data.get(self.result_key, []):
                kind = self.classify(rados_object, object_name)
                self.affected[(bucket_name, kind)].add(object_name)
                self.missing[(bucket_name, kind)] += 1

    def metrics_lines(self) -> List[str]:
        esc = self.scanner.prometheus_escape
        out = ["# HELP rgw_gap_s3_objects_affected Distinct S3 objects with at least one missing rados object",
               "# TYPE rgw_gap_s3_objects_affected gauge"]
        for (b, k), s in sorted(self.affected.items()):
            out.append(f'rgw_gap_s3_objects_affected{{bucket="{esc(b)}",kind="{k}"}} {len(s)}')
        out.append("# HELP rgw_gap_rados_objects_missing Missing rados objects referenced by RGW manifests")
        out.append("# TYPE rgw_gap_rados_objects_missing gauge")
        for (b, k), n in sorted(self.missing.items()):
            out.append(f'rgw_gap_rados_objects_missing{{bucket="{esc(b)}",kind="{k}"}} {n}')
        return out


class GapBucketCheck(BucketCheck):
    """The gaps of one bucket's ( or index shard's ) scan."""

    COUNTS = ("gap_count", "bucket_objects_with_gaps")
    CARRY = {"gap_count": "gap_count", "bucket_objects_with_gaps": "objects_with_gaps"}
    RESULT_COUNTS = ("gap_count",)

    def __init__(self, check: GapCheck, scan, made: bool) -> None:
        super().__init__(check, scan, made)
        self.gap_count = 0                  # Missing RADOS objects
        self.bucket_objects_with_gaps = 0   # S3 objects with any
        self.gap_objects = set()   # S3 objects with gaps, counted once however many results objects they span
        self.suspect_gaps: List[Tuple[str, str]] = []   # Written only by the resolver; see on_missing

    def add(self, object_name: str, rados_object: str, epoch: Optional[float] = None) -> None:
        """Record a gap."""
        scan = self.scan
        with scan.results_lock:
            logger.debug("Adding gap for s3://%s/%s :: %s", scan.bucket_name, object_name, rados_object)
            if object_name not in self.gap_objects:
                # Tracked per bucket ( not per results object ), so an S3 object whose gaps
                # span a 4mb results object flush is only counted once.
                self.gap_objects.add(object_name)
                self.bucket_objects_with_gaps += 1
            self.gap_count += 1
            scan.append_result(object_name, self.check.result_key, rados_object, epoch)

    def restore(self, object_name: str, value, epoch: Optional[float]) -> None:
        for rados_object in value:
            self.add(object_name, rados_object, epoch)

    def on_missing(self, object_name: str, rados_object: str, bucket_marker: Optional[str]) -> None:
        """
        A missing RADOS object is a gap, unless it may be one of those 'bucket
        radoslist' lists but which never exist ( see false_gap_suspect ): such a
        suspect is held, and checked when the scan's stats are done ( finish ).
        """
        if self.scan.false_gap_checks and self.check.false_gap_suspect(rados_object, object_name, bucket_marker):
            self.suspect_gaps.append((object_name, rados_object))
            return
        self.add(object_name, rados_object)
        logger.debug("[NOT FOUND] s3://%s/%s MISSING %s", self.scan.bucket_name, object_name, rados_object)

    def finish(self) -> None:
        """Record the suspect gaps that are real ( see false_gaps )."""
        bucket_name = self.scan.bucket_name
        suspects, self.suspect_gaps = self.suspect_gaps, []
        if not suspects:
            return
        try:
            found = self.check.false_gaps(bucket_name, suspects)
        except Exception as e:  # pylint: disable=broad-exception-caught
            # Unconfirmed: keep them as gaps
            logger.error("Error checking the possible false gaps of %s: %s", bucket_name, e)
            found = {}
        for object_name, rados_object in suspects:
            if (object_name, rados_object) in found:
                logger.info("Not a gap: s3://%s/%s %s is %s", bucket_name, object_name, rados_object,
                            found[(object_name, rados_object)])
            else:
                self.add(object_name, rados_object)
        if found:
            logger.info("%i RADOS object(s) listed by 'bucket radoslist' for s3://%s are not gaps", len(found), bucket_name)

    def end_state(self, now: float, match: str) -> Dict:
        return {"end_time": now, "gap_count": self.gap_count, "bucket_objects_with_gaps": self.bucket_objects_with_gaps}

    def fail_state(self, now: float, error: str) -> Dict:
        return {"end_time": 0, "failed_time": now, "error": error, "gap_count": self.gap_count,
                "bucket_objects_with_gaps": self.bucket_objects_with_gaps}


GapCheck.bucket_check_class = GapBucketCheck
