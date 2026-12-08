"""
Repeated data during a scan: each S3 object's check, its records, and the
repairs queued as buckets finish ( --repair ).
"""

import queue
import threading
from typing import List, Dict, Optional

from .checker import RepeatChecker
from ...scan.inflight import InflightTracker
from ...util import logger


class RepeatScanMixin:
    """Repeated data checks and repairs while scanning.  Part of CephGapScanner ( see scan/scanner.py )."""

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
