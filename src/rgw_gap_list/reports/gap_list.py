"""
'-g' and '-x': the stored gaps and repeated data, listed or verified.
"""

import errno
import json
import sys
import threading
from datetime import datetime
from collections import defaultdict
from typing import List, Dict

from ..ceph.names import head_locator
from ..checks.repeat.checker import RepeatChecker
from ..checks.repeat.repairer import format_repeat_check
from ..scan.inflight import InflightTracker
from ..util import logger, text_line


class GapListMixin:
    """'-g' / '-x'.  Part of CephGapScanner ( see scan/scanner.py )."""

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
