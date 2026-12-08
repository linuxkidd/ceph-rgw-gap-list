"""
The run: which buckets are listed and due, each bucket's scan, and the run's
summary and exit status.
"""

import io
import json
import logging
import subprocess
import sys
import time
from typing import Iterator, List, Dict, Optional, Tuple

from ..ceph.radosgw_admin import BucketListError
from ..util import logger


class SchedulerMixin:
    """The run over the buckets, and its outcome.  Part of CephGapScanner ( see scan/scanner.py )."""

    BUCKET_LIST_COMMAND = ["radosgw-admin", "bucket", "list"]
    BUCKET_LIST_READ_SIZE = 65536   # Characters read from 'bucket list' at a time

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

    def exit_status(self) -> int:
        """
        The process's exit status: 1 if a bucket's scan or an index shard's scan
        failed, a stored result could not be verified ( -x ), or a repeated data check
        or repair failed; else 0.
        """
        counts = self.run_counts
        return 1 if counts.get("failed") or counts.get("failed index shards") or counts.get("verify errors") \
            or counts.get("check errors") else 0
