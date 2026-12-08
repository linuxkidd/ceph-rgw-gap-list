"""
The repeated data check ( --check-repeat ): copies damaged by the CopyObject bug
of issue #16, whose head's data repeats its first period ( rgw_get_obj_max_req_size )
bytes and doesn't match the ETag.  Recorded under "repeated_data" in the S3
object's results entry.

Each single-part S3 object whose head is larger than the period is handed to the
RepeatChecker's threads once every stat of its RADOS objects is in.  What they find
can be confirmed, searched for a source and repaired ( RepeatedDataRepairer ):
with -x --source-search / --repair, or while scanning ( --repair ) on a thread of
its own.  Each object's last check is stored in repeat-checks.<bucket>.
"""

import argparse
import queue
import threading
import time
from collections import defaultdict
from datetime import datetime
from typing import List, Dict, Optional

from ..base import BucketCheck, Check
from .checker import RepeatChecker
from .repairer import RepeatedDataRepairer, format_repeat_check
from ...ceph.names import BUCKET_NAME_RE, head_locator
from ...scan.inflight import InflightTracker
from ...util import logger, parse_size, text_line


class RepeatCheck(Check):
    """The repeated data check, made with --check-repeat; and the repairs of what it finds."""

    name = "repeat"
    title = "repeated data"
    order = 20
    result_key = "repeated_data"
    state_prefix = "repeat_"
    completed_field = "repeat_scan_time"
    match_field = "repeat_match"
    CHECKS_OBJECT_PREFIX = "repeat-checks."   # Repeated data checks / repairs: omap of repeat-checks.<bucket>, keyed by object
    LEGACY_CHECKS_OBJECT_PREFIX = "checks."   # Checks stored by 5.7 / 5.8: ignored, removed with the results
    stored_prefixes = (CHECKS_OBJECT_PREFIX, LEGACY_CHECKS_OBJECT_PREFIX)

    def __init__(self) -> None:
        super().__init__()
        self.checker: Optional[RepeatChecker] = None   # Set by --check-repeat
        # Repeated data checks / repairs ( see RepeatedDataRepairer ): with -x, run by
        # review; while scanning, by a thread fed one batch per bucket.
        self.repairer: Optional[RepeatedDataRepairer] = None
        self.repair_queue = None
        self.repair_thread = None
        # -g / -x
        self.repeat_fixed = 0
        self.checks: List[Dict] = []
        self.repaired: List[Dict] = []
        self.check_counts: Dict[str, int] = defaultdict(int)
        self.repair_counts: Dict[str, int] = defaultdict(int)
        # --promexport
        self.repeated: Dict[str, int] = defaultdict(int)
        self.check_outcomes: Dict = defaultdict(int)

    # ---------------------------------------------------------------- options

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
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

    @classmethod
    def validate(cls, args: argparse.Namespace, parser: argparse.ArgumentParser, scanning: bool) -> None:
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
        if args.source_bucket is not None:
            if not (args.verify and args.repair):
                parser.error("--source-bucket is only used with -x --repair")
            if len(args.bucketlist.split()) != 1:
                parser.error("--source-bucket needs exactly one bucket in -b: the bucket whose objects are repaired")
            if not BUCKET_NAME_RE.match(args.source_bucket):
                parser.error(f"invalid bucket name {args.source_bucket!r} for --source-bucket")

    def configure(self, args: argparse.Namespace, ceph) -> None:
        if args.repair or args.source_search:
            self.repairer = RepeatedDataRepairer(ceph, repair=args.repair, source_bucket=args.source_bucket)
        if args.check_repeat:
            self.checker = RepeatChecker(ceph, args.rgw_get_obj_max_req_size or 4 << 20)

    @property
    def enabled(self) -> bool:
        return self.checker is not None

    # ---------------------------------------------------------------- the run

    def start(self) -> None:
        if self.repairer is not None:
            logger.warning("Repeated data found will be repaired ( --repair --yes-i-really-really-mean-it )")
            self.start_repairs(self.repairer)

    def finish(self) -> None:
        # Only after a normal finish: a signal or error exits without waiting ( a
        # repair's write is a single atomic RADOS op )
        self.finish_repairs()
        if self.scanner.run_counts.get("check errors"):
            logger.critical("%i repeated data check(s) or repair(s) failed: see '-g'", self.scanner.run_counts["check errors"])

    def close(self) -> None:
        if self.repairer is not None:
            self.repairer.close()
        if self.checker is not None:
            self.checker.close()

    def start_repairs(self, repairer: RepeatedDataRepairer) -> None:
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
                self.scanner.run_counts["check errors"] += len(items)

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
        self.scanner.run_counts["check errors"] += sum(
            1 for rec in records if rec["status"] == "ERROR" or rec.get("source", {}).get("status") == "ERROR"
            or rec.get("repair", {}).get("status") == "FAILED")

    # ---------------------------------------------------------------- stored checks

    def store_checks(self, bucket_name: str, records: List[Dict]) -> None:
        """
        Store repeated data check records in repeat-checks.<bucket>, keyed by object name.
        They are removed with the bucket's results ( e.g. when it is rescanned ).
        """
        if records:
            now = round(time.time(), 3)
            for rec in records:
                rec["checked"] = now
            self.scanner.ceph.write_syncpool_omap_multi(f"{self.CHECKS_OBJECT_PREFIX}{bucket_name}",
                                                        {rec["key"]: rec for rec in records})

    def read_checks(self, bucket_name: str) -> Dict[str, Dict]:
        """The stored repeated data check records of a bucket, by object name."""
        ceph = self.scanner.ceph
        checks_object = f"{self.CHECKS_OBJECT_PREFIX}{bucket_name}"
        if not ceph.stat_syncpool_object(checks_object):
            return {}
        return {k: v for k, v in ceph.read_syncpool_omap_vals(checks_object).items() if isinstance(v, dict)}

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

    # ---------------------------------------------------------------- scheduling

    def due(self, bucket_name: str, meta: Dict) -> bool:
        """Also due if its last check was made with another period."""
        if super().due(bucket_name, meta):
            return True
        if meta.get("repeat_period") != self.checker.period:
            logger.info("Bucket %s: last repeated data check used a period of %s, not %i.  Processing again.",
                        bucket_name, meta.get("repeat_period"), self.checker.period)
            return True
        return False

    def upgrade_state(self, meta: Dict) -> None:
        """Before 6.1 a scan's end_time was also its repeated data check's, if it made one ( it then stored repeat_period )."""
        if "repeat_scan_time" not in meta:
            checked = "repeat_period" in meta and meta.get("end_time", 0)
            meta["repeat_scan_time"] = meta["end_time"] if checked else 0
            meta["repeat_match"] = meta.get("match", "") if checked else ""

    def run_info(self, made: bool) -> Dict:
        return {"repeat_period": self.checker.period if made else None}

    def in_run(self, run: Dict) -> bool:
        return bool(run.get("do_repeat", self.enabled))

    def joins(self, run: Dict) -> Optional[str]:
        # Its repeated data check can't be made here: leave the run to its processes
        if self.checker is None or run.get("repeat_period") != self.checker.period:
            return f"--check-repeat ( period {run.get('repeat_period')} )"
        return None

    # ---------------------------------------------------------------- a bucket

    def start_state(self, now: float, match: str) -> Dict:
        # Its results are being replaced: not checked until this check completes
        return {"repeat_scan_time": 0, "repeat_start_time": now, "repeat_error": ""}

    # ---------------------------------------------------------------- -g / -x

    def review(self, gap_results: Dict[str, Dict[str, Dict]], review) -> None:
        """
        -x: check the data again, the same way the scan checked it ( dropping an
        object whose data now matches its ETag, rewritten or repaired, or that is
        gone ), then with a repairer ( --source-search / --repair ) confirm each one
        still listed, search its source and plan ( or apply ) its repair, in one
        batch, storing the records: a repaired object is dropped too.  Otherwise
        each object's stored record of its last check is shown.
        """
        self.repeat_fixed = 0
        self.checks, self.repaired = [], []
        self.check_counts.clear()
        self.repair_counts.clear()
        key = self.result_key
        if review.verify:
            ioctxs = None
            for bucket_name, bucket_data in list(gap_results.items()):
                for object_name, object_data in list(bucket_data.items()):
                    repeated = object_data.get(key)
                    if not repeated:
                        continue
                    if ioctxs is None:
                        ioctxs = self.scanner.ceph.open_data_ioctxs()
                    result = RepeatChecker.check_data(ioctxs, repeated["rados_object"],
                                                      head_locator(repeated["rados_object"], object_name),
                                                      repeated.get("tails", []), repeated["period"])
                    if result["status"] == "repeated":
                        repeated.update({k: result[k] for k in ("size", "etag", "md5")})
                        continue
                    if result["status"] in ("error", "changed"):
                        review.verify_errors += 1
                        logger.error("Unable to verify the repeated data of s3://%s/%s: %s", bucket_name, object_name,
                                     result.get("detail", result["status"]))
                        continue
                    logger.debug("s3://%s/%s no longer has repeated data: %s", bucket_name, object_name, result)
                    self.repeat_fixed += 1
                    del object_data[key]
                    review.drop(gap_results, bucket_name, object_name)
            for ioctx in ioctxs or []:
                ioctx.close()

        if review.verify and self.repairer is not None:
            items = [(bucket_name, object_name, object_data[key]) for bucket_name, bucket_data in gap_results.items()
                     for object_name, object_data in bucket_data.items() if key in object_data]
            if items:
                self.checks = self.repairer.process(items)
            by_bucket = defaultdict(list)
            for rec in self.checks:
                by_bucket[rec["bucket"]].append(rec)
            for bucket_name, records in by_bucket.items():
                self.store_checks(bucket_name, records)
            for rec in self.checks:
                object_data = gap_results[rec["bucket"]][rec["key"]]
                if rec.get("repair", {}).get("status") == "REPAIRED":
                    self.repaired.append(rec)
                    del object_data[key]
                    review.drop(gap_results, rec["bucket"], rec["key"])
                else:
                    object_data[key]["check"] = rec
        else:
            for bucket_name, bucket_data in gap_results.items():
                if not any(key in object_data for object_data in bucket_data.values()):
                    continue
                stored = self.read_checks(bucket_name)
                for object_name, object_data in bucket_data.items():
                    rec = stored.get(object_name)
                    if rec and key in object_data and rec.get("head_object") == object_data[key]["rados_object"]:
                        object_data[key]["check"] = rec

        for rec in self.checks:
            self.check_counts[rec["status"]] += 1
            if "repair" in rec:
                self.repair_counts[rec["repair"]["status"]] += 1
        self.count_check_errors(self.checks)

    @staticmethod
    def check_line(rec: Dict) -> str:
        """-g / -x: one line for a check record."""
        when = f" {datetime.fromtimestamp(rec['checked']).strftime('%Y-%m-%d %H:%M:%S')}" if rec.get("checked") else ""
        return f"  check{when}: {format_repeat_check(rec)}"

    def text_lines(self, bucket_name: str, object_name: str, entry: Dict, review) -> List[str]:
        repeated = entry.get(self.result_key)
        if not repeated:
            return []
        repeat_text = "STILL REPEATED DATA" if review.verify else "REPEATED DATA"
        lines = [text_line(f"s3://{bucket_name}/{object_name} {repeat_text} {repeated['rados_object']} "
                           f"{repeated['size']} period {repeated['period']}")]
        if repeated.get("check"):
            lines.append(text_line(self.check_line(repeated["check"])))
        return lines

    def after_lines(self, review) -> List[str]:
        lines = []
        for rec in self.repaired:
            lines.append(text_line(f"s3://{rec['bucket']}/{rec['key']} REPAIRED REPEATED DATA {rec['head_object']}"))
            lines.append(text_line(self.check_line(rec)))
        return lines

    def repeat_count(self, gap_results: Dict[str, Dict[str, Dict]]) -> int:
        """S3 objects listed with repeated data."""
        return sum(1 for bucket_data in gap_results.values() for object_data in bucket_data.values()
                   if self.result_key in object_data)

    def summary_lines(self, gap_results: Dict[str, Dict[str, Dict]], review) -> List[str]:
        verified = "Verified " if review.verify else ""
        fixed = f", {self.repeat_fixed} no longer repeated or present" if self.repeat_fixed else ""
        fixed += f", {len(self.repaired)} repaired" if self.repaired else ""
        lines = [f"{verified}Repeated data: {self.repeat_count(gap_results)} S3 objects{fixed}"]
        if self.checks:
            lines.append(f"Repeated data checked: {len(self.checks)}" +
                         "".join(f", {k}: {v}" for k, v in sorted(self.check_counts.items())))
        if self.repair_counts:
            dry_run = "READY" in self.repair_counts and not self.repairer.apply
            lines.append("Repairs: " + ", ".join(f"{k}: {v}" for k, v in sorted(self.repair_counts.items())) +
                         ("  ( dry run: add --repair to write )" if dry_run else ""))
        return lines

    def json_fields(self, gap_results: Dict[str, Dict[str, Dict]], review) -> Dict:
        fields = {"repeated_data_fixed": self.repeat_fixed} if review.verify else {}
        fields["repeated_data_count"] = self.repeat_count(gap_results)
        if self.checks:
            fields["repeated_data_checks"] = {"counts": dict(self.check_counts), "repairs": dict(self.repair_counts),
                                              "repaired": self.repaired}
        return fields

    # ---------------------------------------------------------------- -r

    def report_annotate(self, bucket_name: str, data: Dict) -> None:
        """What became of the repeated data checked ( see RepeatedDataRepairer ), e.g. repaired: 2."""
        if data.get('repeat_count'):
            outcomes = defaultdict(int)
            for rec in self.read_checks(bucket_name).values():
                outcomes[self.check_outcome(rec)] += 1
            if outcomes:
                data['repeat_checks'] = dict(outcomes)

    def report_found(self, data: Dict) -> str:
        if 'repeat_checked' not in data:   # Never scanned with --check-repeat
            return ""
        repeat = f", {data.get('repeat_count', 0)} repeated data"
        if data.get('repeat_checks'):
            repeat += " (" + ", ".join(f"{n} {k}" for k, n in sorted(data['repeat_checks'].items())) + ")"
        repeat += f" of {data['repeat_checked']} checked"
        if data.get('repeat_unchecked'):
            repeat += f" ({data['repeat_unchecked']} unchecked)"
        return repeat

    def report_status(self, data: Dict, running_hosts: Dict) -> str:
        """When a bucket was last checked for repeated data, and any check in progress or failed."""
        format_time = self.scanner.format_time
        status = ""
        done = data.get("repeat_scan_time", 0)
        if done:
            status = f" Repeated data checked: {format_time(done)}."
        if data.get("repeat_error"):
            status += f" Repeated data check FAILED: {data['repeat_error']}."
        elif data.get("repeat_start_time", 0) > done and data.get("end_time", 0):
            # A repeated data check alone ( the gap scan's state is shown above )
            active = data.get("hostname") in running_hosts and str(data.get("pid")) in running_hosts[data["hostname"]]
            state = f"active on host {data['hostname']} (pid: {data['pid']})" if active else "never completed"
            status += f" Repeated data check started: {format_time(data['repeat_start_time'])} ({state})."
        return status

    # ---------------------------------------------------------------- --promexport

    def metrics_collect(self, bucket_name: str, results: Dict[str, Dict]) -> None:
        self.repeated[bucket_name] = sum(1 for object_data in results.values() if self.result_key in object_data)
        if self.repeated[bucket_name]:
            for rec in self.read_checks(bucket_name).values():
                if rec.get("key") in results:
                    self.check_outcomes[(bucket_name, self.check_outcome(rec))] += 1

    def metrics_lines(self) -> List[str]:
        esc = self.scanner.prometheus_escape
        out = ["# HELP rgw_gap_repeated_data_objects Single-part S3 objects whose data repeats its first block "
               "( rgw_get_obj_max_req_size ) and does not match its ETag ( --check-repeat )",
               "# TYPE rgw_gap_repeated_data_objects gauge"]
        for b, n in sorted(self.repeated.items()):
            if n:
                out.append(f'rgw_gap_repeated_data_objects{{bucket="{esc(b)}"}} {n}')
        out.append("# HELP rgw_gap_repeated_data_checks Repeated data objects by the outcome of their last check: repaired, ready ( dry run ), "
                   "not repairable, failed, no source, not confirmed, gone, skipped or error")
        out.append("# TYPE rgw_gap_repeated_data_checks gauge")
        for (b, o), n in sorted(self.check_outcomes.items()):
            out.append(f'rgw_gap_repeated_data_checks{{bucket="{esc(b)}",outcome="{o}"}} {n}')
        return out


class RepeatBucketCheck(BucketCheck):
    """The repeated data check of one bucket's ( or index shard's ) scan."""

    COUNTS = ("repeat_count", "repeat_checked", "repeat_unchecked")   # S3 objects with repeated data; checked; unreadable
    CARRY = {"repeat_count": "repeat_count"}
    RESULT_COUNTS = ("repeat_count",)

    def __init__(self, check: RepeatCheck, scan, made: bool) -> None:
        super().__init__(check, scan, made)
        self.repeat_count = 0       # S3 objects with repeated data
        self.repeat_checked = 0     # S3 objects whose data was checked for it
        self.repeat_unchecked = 0   # S3 objects whose data could not be read
        self.waiter = InflightTracker(None)   # This scan's objects queued for the RepeatChecker
        self.repair_pending = []   # Repeated data found, queued for the repair thread when the scan ends

    def add(self, object_name: str, repeated: Dict, epoch: Optional[float] = None, new: bool = True) -> None:
        """
        Record an S3 object whose data repeats its first block ( see RepeatChecker ).
        new=False: carried over ( not queued for repair again ).

        Args:
            object_name (str): Name of the S3 object, as 'bucket radoslist' lists it
            repeated (Dict): rados_object, size, period, etag, md5, and tails if any
        """
        scan = self.scan
        with scan.results_lock:
            logger.debug("Adding repeated data for s3://%s/%s :: %s", scan.bucket_name, object_name, repeated)
            self.repeat_count += 1
            scan.set_result(object_name, self.check.result_key, repeated, epoch)
            if self.check.repair_queue is not None and new:
                self.repair_pending.append((scan.bucket_name, object_name, repeated))

    def restore(self, object_name: str, value, epoch: Optional[float]) -> None:
        self.add(object_name, value, epoch, new=False)

    def on_group(self, group: Dict) -> None:
        """
        Hand one S3 object to the RepeatChecker.  Only a single-part object whose
        head is larger than the repeat period can hold repeated data in its head.
        Multipart objects are not checked ( their head holds no data ), nor groups
        without exactly one head of known size: a missing head is a gap, and a
        versioned object's OLH ( no data ) is listed on its own.
        """
        checker = self.check.checker
        bucket_name = self.scan.bucket_name
        if checker is None or group["multipart"] or len(group["heads"]) != 1:
            return
        head = group["heads"][0]
        head_size = group["sizes"].get(head)
        if head_size is None or head_size <= checker.period:
            return
        tails = sorted(group["tails"], key=RepeatChecker.stripe_number)
        if any(t not in group["sizes"] for t in tails):
            with self.scan.results_lock:
                self.repeat_unchecked += 1
            logger.info("Unable to check s3://%s/%s for repeated data: a tail is missing or failed its stat",
                        bucket_name, group["object"])
            return
        with self.scan.results_lock:
            self.repeat_checked += 1
        item = {"bucket": bucket_name, "object": group["object"], "head": head, "size": head_size,
                "locator": group.get("locator", ""),
                "tails": [(t, group["sizes"][t]) for t in tails]}
        checker.submit(item, self.record, self.waiter)

    def record(self, item: Dict, result: Dict) -> None:
        """Record the RepeatChecker's result for one S3 object ( runs on a checker thread )."""
        if result["status"] == "repeated":
            logger.debug("[REPEATED DATA] s3://%s/%s %s", item["bucket"], item["object"], result)
            entry = {k: result[k] for k in ("rados_object", "size", "period", "etag", "md5")}
            if item["tails"]:
                entry["tails"] = [t for t, _ in item["tails"]]
            self.add(item["object"], entry)
        elif result["status"] == "error":
            with self.scan.results_lock:
                self.repeat_unchecked += 1
            logger.warning("Unable to check s3://%s/%s for repeated data: %s", item["bucket"], item["object"],
                           result.get("detail"))
        elif result["status"] == "changed":
            logger.info("s3://%s/%s changed while being checked for repeated data", item["bucket"], item["object"])

    def finish(self) -> None:
        if self.check.checker is not None:
            self.check.checker.wait(self.waiter)   # Every object handed over checked and recorded

    def after(self) -> None:
        """Hand the repeated data found to the repair thread."""
        if self.check.repair_queue is not None and self.repair_pending:
            logger.info("Queueing %i repeated data object(s) in %s for checking", len(self.repair_pending),
                        self.scan.bucket_name)
            self.check.repair_queue.put((self.scan.bucket_name, self.repair_pending))
        self.repair_pending = []

    def stats(self) -> Dict:
        """Its counts and period, for the bucket's sync state."""
        return {**self.counts(), "repeat_period": self.check.checker.period}

    def shard_state(self) -> Dict:
        return self.stats() if self.made else {}

    def end_state(self, now: float, match: str) -> Dict:
        return {**self.stats(), "repeat_scan_time": now, "repeat_match": match, "repeat_error": ""}

    def fail_state(self, now: float, error: str) -> Dict:
        # Not checked: due again ( the period is not recorded as checked )
        return {**self.counts(), "repeat_scan_time": 0, "repeat_failed_time": now, "repeat_error": error}


RepeatCheck.bucket_check_class = RepeatBucketCheck
