"""
The interface of a check: a kind of check made of each bucket's objects ( a scan
type ), such as gaps ( checks/gaps.py ) or repeated data ( checks/repeat ).

A check is one module in rgw_gap_list.checks: a Check subclass ( one instance per
process ) and a BucketCheck subclass ( its part of one bucket's, or one index
shard's, scan ).  The scanner calls them through the methods below: each has a
default that does nothing, so a check implements only what it needs.  The check
is found there ( see checks/__init__.py ); docs/writing-a-check.md explains how a
scan runs it and the rules it follows, with a complete example.

What a check stores:
- Its results: one field ( result_key ) in each S3 object's entry of the bucket's
  results objects ( see BucketScan.append_result / set_result ).  A scan that
  doesn't make the check keeps them ( see BucketCheck.restore ).
- Its state: fields of the bucket's sync state, named with state_prefix; when it
  last completed is completed_field, and the -m prefix it covered match_field.
  The gap check's fields have no prefix ( they predate the others ), so a new
  check's fields start with '<name>_'.
- Anything else: sync pool objects named '<prefix><bucket>', for each prefix in
  stored_prefixes ( removed with the bucket's results ).
"""
# The methods below are defaults, which ignore their arguments:
# pylint: disable=unused-argument

import argparse
from typing import Dict, List, Optional, Tuple


class BucketCheck:
    """
    A check's part of one bucket's ( or index shard's ) scan.  made: the scan makes
    the check; otherwise the part only keeps the check's stored results, carried
    over from the last scan that made it ( see restore ).

    Its counts are stored in the bucket's sync state, an index shard's state and the
    results header, by name: COUNTS are summed over a bucket's index shards,
    CARRY maps a count to its name in an index shard run's carry-over, and
    RESULT_COUNTS go in the results header.
    """
    COUNTS: Tuple[str, ...] = ()
    CARRY: Dict[str, str] = {}
    RESULT_COUNTS: Tuple[str, ...] = ()

    def __init__(self, check: "Check", scan, made: bool) -> None:
        self.check = check
        self.scan = scan
        self.made = made
        for count in self.COUNTS:
            setattr(self, count, 0)

    def counts(self) -> Dict[str, int]:
        """Its counts, by name."""
        return {count: getattr(self, count) for count in self.COUNTS}

    def set_counts(self, counts: Dict[str, int]) -> None:
        """Set its counts ( e.g. a bucket's totals over its index shards )."""
        for count in self.COUNTS:
            setattr(self, count, int(counts.get(count, 0) or 0))

    def restore(self, object_name: str, value, epoch: Optional[float]) -> None:
        """Keep one S3 object's stored result ( its result_key value ) in this scan's results."""

    def on_missing(self, object_name: str, rados_object: str, bucket_marker: Optional[str]) -> None:
        """A RADOS object of an S3 object was not found in any data pool ( resolver thread )."""

    def on_group(self, group: Dict) -> None:
        """Every stat of an S3 object's RADOS objects is in ( resolver thread; see BucketScan.check_rados_objects )."""

    def finish(self) -> None:
        """The scan's stats are done: finish its work ( before the results are written )."""

    def after(self) -> None:
        """The bucket's ( or index shard's ) scan is recorded: hand on what it found ( e.g. for repair )."""

    def shard_state(self) -> Dict:
        """Its fields of an index shard's state, when the shard's scan ends ( summed by COUNTS at the run's end )."""
        return self.counts()

    def end_state(self, now: float, match: str) -> Dict:
        """Its sync state fields when the bucket's scan completed."""
        return {}

    def fail_state(self, now: float, error: str) -> Dict:
        """Its sync state fields when the bucket's scan failed."""
        return {}


class Check:
    """One check, for the whole process: its options, scheduling, and reports."""

    name = ""              # Registry key; 'do_<name>' in an index shard run's state
    title = ""             # Its name in logs and the run summary, e.g. "repeated data"
    order = 100            # Checks are called in this order ( gaps 10, repeated data 20 )
    result_key = ""        # Its field in an S3 object's results entry
    empty_result = None    # If not None, every results entry has result_key, starting as this ( e.g. [] )
    state_prefix = ""      # Prefix of its fields in a bucket's sync state ( see above )
    completed_field = ""   # Sync state field: when it last completed ( 0: never )
    match_field = ""       # Sync state field: the -m prefix it covered
    stored_prefixes: Tuple[str, ...] = ()   # Its own sync pool objects, '<prefix><bucket>'
    bucket_check_class = BucketCheck        # Its part of a bucket's scan: a BucketCheck subclass

    def __init__(self) -> None:
        self.scanner = None   # Set by bind()

    # ---------------------------------------------------------------- options

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        """Add its command line options."""

    @classmethod
    def validate(cls, args: argparse.Namespace, parser: argparse.ArgumentParser, scanning: bool) -> None:
        """Check its options ( parser.error() ); scanning: the run is a scan, not -g, -x, -r, -d or --promexport."""

    def configure(self, args: argparse.Namespace, ceph) -> None:
        """Set itself up from the command line ( after validate )."""

    def bind(self, scanner) -> None:
        """Called by the scanner that uses it."""
        self.scanner = scanner

    @property
    def enabled(self) -> bool:
        """Whether this run's scans make it."""
        return False

    # ---------------------------------------------------------------- the run

    def start(self) -> None:
        """Before a scan of the buckets ( not -g, -x, -r ... )."""

    def finish(self) -> None:
        """After a scan of the buckets that ended normally."""

    def close(self) -> None:
        """At exit, always."""

    # ---------------------------------------------------------------- scheduling

    def due(self, bucket_name: str, meta: Dict) -> bool:
        """Whether a bucket with this sync state is due this check ( only asked if enabled )."""
        return self.scanner.check_due(bucket_name, f"{self.title} check", meta.get(self.completed_field, 0),
                                      meta.get(self.match_field, ""))

    def upgrade_state(self, meta: Dict) -> None:
        """Bring its fields of a bucket's sync state, written by an older version, up to date ( in place )."""

    def run_info(self, made: bool) -> Dict:
        """What an index shard run it starts stores about it ( besides 'do_<name>' )."""
        return {}

    def in_run(self, run: Dict) -> bool:
        """Whether an index shard run makes it."""
        return bool(run.get(f"do_{self.name}", False))

    def joins(self, run: Dict) -> Optional[str]:
        """
        None if this process can make its part of a run that makes it, else how
        the run makes it, for the log ( the process leaves the run to others ).
        """
        return None if self.enabled else self.title

    # ---------------------------------------------------------------- a bucket

    def bucket_check(self, scan, made: bool) -> "BucketCheck":
        """Its part of a bucket's scan ( made: the scan makes it; otherwise it only keeps its stored results )."""
        return self.bucket_check_class(self, scan, made)

    def start_state(self, now: float, match: str) -> Dict:
        """Its sync state fields when a scan making it starts."""
        return {}

    # ---------------------------------------------------------------- -g / -x

    def review(self, gap_results: Dict[str, Dict[str, Dict]], review) -> None:
        """
        -g / -x: prepare its stored results for listing; with -x ( review.verify ),
        check them again, dropping those no longer true ( review.drop ).
        """

    def text_lines(self, bucket_name: str, object_name: str, entry: Dict, review) -> List[str]:
        """-g / -x text: the lines of one S3 object's results."""
        return []

    def after_lines(self, review) -> List[str]:
        """-g / -x text: lines after every object's."""
        return []

    def summary_lines(self, gap_results: Dict[str, Dict[str, Dict]], review) -> List[str]:
        """-g / -x text: its summary."""
        return []

    def json_fields(self, gap_results: Dict[str, Dict[str, Dict]], review) -> Dict:
        """-g / -x JSON: its fields, beside gap_results."""
        return {}

    # ---------------------------------------------------------------- -r

    def report_annotate(self, bucket_name: str, data: Dict) -> None:
        """-r: add to a bucket's sync state, before it is shown ( JSON too )."""

    def report_found(self, data: Dict) -> str:
        """-r: what a completed scan found ( joined in check order, without separators, after 'Last Scan Completed: ... , ' )."""
        return ""

    def report_status(self, data: Dict, running_hosts: Dict) -> str:
        """-r: appended to the bucket's line: its own state ( e.g. when it last completed )."""
        return ""

    def host_fields(self, status: Dict) -> List[str]:
        """-r: fields of a running process's line ( status: its published state, see write_sync_state )."""
        return []

    # ---------------------------------------------------------------- --promexport

    def metrics_collect(self, bucket_name: str, results: Dict[str, Dict]) -> None:
        """--promexport: take in one bucket's stored results."""

    def metrics_lines(self) -> List[str]:
        """--promexport: its metrics."""
        return []
