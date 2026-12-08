"""
Repeated data during a scan: each S3 object's check, its records, and the
repairs queued as buckets finish ( --repair ).
"""

import queue
import threading
from typing import List, Dict

from ...util import logger


class RepeatScanMixin:
    """Repeated data checks and repairs while scanning.  Part of CephGapScanner ( see scan/scanner.py )."""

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
