# Writing a check

[⬆ Contents](../README.md#contents) · [← Prometheus exporter](prometheus.md)

A **check** is one kind of check made of each bucket's objects: gaps (`checks/gaps.py`) and repeated data (`checks/repeat/`) are the two that come with the tool. A check is a module, or a package, in `rgw_gap_list/checks/`. The tool finds each one there when it starts; nothing else in the code names a check. A new check needs no change anywhere else: its options, its scheduling, its stored results and state, and its part of `-g`, `-x`, `-r` and `--promexport` all come from the check itself.

This page explains how a scan runs a check, and the rules a check must follow. It ends with a complete example check that you can copy.

## What a check is made of

A check is two classes, both defined in `checks/base.py`:

- **`Check`**: one instance per process. It holds the check's command line options and decides when a bucket is due. It also provides the check's part of the reports.
- **`BucketCheck`**: the check's part of one bucket's scan, or of one index shard's scan with `--per-shard`. It is handed each S3 object as the scan finds it. It keeps the scan's counts and records results.

Every method in `base.py` has a default that does nothing, so a check implements only the methods it needs. The docstrings in `base.py` are the reference for each method.

## How a scan runs a check

1. **Options.** At startup, each check's `add_arguments` adds its options and `validate` checks them (call `parser.error()` to refuse). `configure(args, ceph)` then sets up the instance. A check with options is usually off unless one of them is given: `enabled` says whether this run makes it. The gap check is always enabled.
2. **Is the bucket due?** For each bucket, each enabled check's `due(bucket, meta)` is asked, given the bucket's sync state. The default makes the check due if it never completed, if it completed more than `--maxage` ago, or if it covered a narrower `-m` prefix. Override `due` to add reasons of your own, such as a different setting from the last time (the example does this). A bucket is scanned when any check is due. Only the checks that are due are made.
3. **Scan start.** `start_state(now, match)` returns the check's sync state fields for the start of the scan. A check that isn't made keeps its stored results: `restore` is called once for each S3 object that has one, and puts the result back in the new results. The check's sync state is left as it was.
4. **Each S3 object.** These calls run on the scan's resolver thread, one at a time per scan, but scans of several buckets or index shards run at once:
   - `on_missing(object, rados_object, marker)`: a RADOS object of the S3 object wasn't found in any data pool.
   - `on_group(group)`: every stat of the S3 object's RADOS objects is in. `group` holds:
     - `object`: the S3 object's name, as listed;
     - `heads` and `tails`: its RADOS objects;
     - `sizes`: the size of each RADOS object that was found;
     - `locator`: the head's RADOS locator;
     - `multipart`: whether it has multipart tails;
     - `incomplete`: whether a RADOS object was missing or failed its stat.

   Don't block the resolver for long. A check that reads data should hand the work to threads of its own (the repeated data check does), then wait for them in `finish`.
5. **Scan end.** `finish()` is called when every stat is done, before the results are written. Then `end_state(now, match)` returns the check's sync state fields; if the scan failed, `fail_state(now, error)` is used instead. `after()` is called once the scan is recorded, for example to queue repairs.

With `--per-shard`, a bucket's scan is split into index shard scans that can run in several processes:

- Each index shard scan has its own `BucketCheck`. Its `shard_state()` is stored with the shard.
- When the run ends, the counts are summed over the shards, and `end_state` is called on a `BucketCheck` that holds the totals.
- The run records whether it makes the check (`do_<name>`), plus whatever `run_info(made)` returns. A process joins the run only if each check's `joins(run)` returns `None`. Use these when the check has a setting that every process must share, such as the repeat period or the example's size.

## What a check stores, and the rules

The tool checks these rules when it starts; a check that breaks one stops the run (see [Failures](#failures)). They keep checks from overwriting each other's stored data.

| Attribute | What it is | Rule |
|---|---|---|
| `name` | The check's key, e.g. `large`. Also `do_<name>` in an index shard run. | Lower case letters, digits and `_`; unique. |
| `title` | Its name in logs and the run summary, e.g. `large objects`. | Set. |
| `order` | The order checks are called in (gaps 10, repeated data 20). Ties are broken by name. | |
| `result_key` | Its field in an S3 object's results entry. | Set; unique. |
| `empty_result` | `None`, or `[]` if every entry should hold the check's list, even when it is empty (the gap check does this). | |
| `state_prefix` | The prefix of each of its fields in a bucket's sync state, e.g. `large_`. | Set (only the gap check, which owns the bucket's own fields, has none); no two checks' prefixes may overlap. |
| `completed_field`, `match_field` | Its sync state fields: when it last completed (0 if never), and the `-m` prefix that scan covered. | Start with `state_prefix`. |
| `stored_prefixes` | Its own sync pool objects, named `<prefix><bucket>`. They are removed with the bucket's results, and kept by a scan that doesn't make the check. | May not overlap the scanner's own (`results`, `sync`, `shard-state.`, `lock`) or another check's. |
| `bucket_check_class` | Its `BucketCheck` subclass. | Set (after the class, as in the example). |
| `BucketCheck.COUNTS` | Its counts, as attributes. They are stored in the bucket's sync state and summed over index shards. | Start with `state_prefix`; unique. |
| `BucketCheck.CARRY` | Maps each count kept by a run that doesn't make the check to its name in the run's carry-over. | Keys in `COUNTS`; unique names; not `obj_count`. |
| `BucketCheck.RESULT_COUNTS` | The counts written to the results header. | In `CARRY`. |

Recording results:

- **A list** (`empty_result = []`): add to it with `scan.append_result(object, result_key, item)`. A list can be split across results objects, and is merged back together when read.
- **One value**: set it with `scan.set_result(object, result_key, value)`. A later value replaces an earlier one.
- **What counts as a result**: an entry is listed only if a check's value in it is truthy. An empty list, `0` or `{}` is no result.
- **Locking**: hold `scan.results_lock` while changing counts, since checks may record from threads of their own. `append_result` and `set_result` take the lock themselves, and it can be held around them.
- **Size**: keep the stored values small. The results of a bucket are stored in 4 MB objects, read whole by `-g`, `-x` and `--promexport`.

## The reports

| Report | Methods |
|---|---|
| `-g`, `-x` | `review` runs first. With `-x` (`review.verify`), it checks the stored results again and calls `review.drop()` for the ones no longer true. `text_lines` returns the lines for one S3 object and `after_lines` the lines after every object. `summary_lines` returns the check's summary; with `-j`, `json_fields` returns its JSON fields instead. |
| `-r` | `report_annotate` adds to a bucket's state before it is shown. `report_found` is appended after the bucket's gap counts, and `report_status` at the end of its line. `host_fields` adds to a running process's line. |
| `--promexport` | `metrics_collect` takes in each bucket's stored results; `metrics_lines` returns the metrics. |

A check that was never used should print nothing. Then output from installs without it, and from runs that don't make it, stays unchanged.

## An example: large objects

This check lists each S3 object whose RADOS objects add up to more than `--check-large SIZE` bytes. To try it, save it as `rgw_gap_list/checks/large.py` in the installed package (see [Installation](installation.md)), then:

```bash
rgw-gap-list --help | grep -A1 check-large   # Its option
rgw-gap-list --check-large 1G -b mybucket   # Scan: only the large object check if the gap scan is recent
rgw-gap-list -g -b mybucket                 # s3://mybucket/... LARGE <size>, and "Large objects: N S3 objects"
rgw-gap-list -r                             # ", N larger than 1073741824" on each bucket's line
```

```python
"""
Large objects ( --check-large SIZE ): an example check.  Lists each S3 object whose
RADOS objects add up to more than SIZE bytes, under "large_object" in its results
entry.
"""

import argparse
from typing import Dict, List, Optional

from .base import BucketCheck, Check
from ..util import parse_size, text_line


class LargeCheck(Check):
    """S3 objects larger than --check-large, for the whole run."""

    name = "large"                       # 'do_large' in an index shard run
    title = "large objects"
    order = 30                           # After gaps ( 10 ) and repeated data ( 20 )
    result_key = "large_object"          # {"size": ...} in an S3 object's results entry
    state_prefix = "large_"              # Every field of its sync state starts with this
    completed_field = "large_scan_time"
    match_field = "large_match"

    def __init__(self) -> None:
        super().__init__()
        self.min_size: Optional[int] = None   # --check-large: None, the check isn't made
        self.listed: Dict[str, int] = {}      # -g / --promexport: bucket -> S3 objects listed

    # ---------------------------------------------------------------- options

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--check-large", default=None, type=parse_size, metavar="SIZE",
                            help="While scanning, also list S3 objects larger than SIZE ( K / M / G suffixes accepted )")

    @classmethod
    def validate(cls, args: argparse.Namespace, parser: argparse.ArgumentParser, scanning: bool) -> None:
        if args.check_large is not None and not scanning:
            parser.error("--check-large is a scan option")

    def configure(self, args: argparse.Namespace, ceph) -> None:
        self.min_size = args.check_large

    @property
    def enabled(self) -> bool:
        return self.min_size is not None

    # ---------------------------------------------------------------- scheduling

    def due(self, bucket_name: str, meta: Dict) -> bool:
        """Also due if it was last made with another size."""
        return super().due(bucket_name, meta) or meta.get("large_min_size") != self.min_size

    def run_info(self, made: bool) -> Dict:
        return {"large_min_size": self.min_size if made else None}

    def joins(self, run: Dict) -> Optional[str]:
        # Only a process with the run's size makes its part of the run
        if run.get("large_min_size") != self.min_size:
            return f"--check-large {run.get('large_min_size')}"
        return None

    def start_state(self, now: float, match: str) -> Dict:
        # Its results are being replaced: not complete until this scan ends
        return {"large_scan_time": 0, "large_start_time": now, "large_error": ""}

    # ---------------------------------------------------------------- -g / -x

    def review(self, gap_results: Dict[str, Dict[str, Dict]], review) -> None:
        self.listed = {bucket_name: sum(1 for entry in objects.values() if self.result_key in entry)
                       for bucket_name, objects in gap_results.items()}

    def text_lines(self, bucket_name: str, object_name: str, entry: Dict, review) -> List[str]:
        large = entry.get(self.result_key)
        if not large:
            return []
        return [text_line(f"s3://{bucket_name}/{object_name} LARGE {large['size']}")]

    def summary_lines(self, gap_results: Dict[str, Dict[str, Dict]], review) -> List[str]:
        listed = sum(self.listed.values())
        return [f"Large objects: {listed} S3 objects"] if listed else []   # Nothing, if never used

    def json_fields(self, gap_results: Dict[str, Dict[str, Dict]], review) -> Dict:
        return {"large_object_count": sum(self.listed.values())}

    # ---------------------------------------------------------------- -r

    def report_found(self, data: Dict) -> str:
        if "large_count" not in data:   # Never scanned with --check-large
            return ""
        return f", {data['large_count']} larger than {data.get('large_min_size')}"

    def report_status(self, data: Dict, running_hosts: Dict) -> str:
        if data.get("large_error"):
            return f" Large object check FAILED: {data['large_error']}."
        return ""

    # ---------------------------------------------------------------- --promexport

    def metrics_collect(self, bucket_name: str, results: Dict[str, Dict]) -> None:
        self.listed[bucket_name] = sum(1 for entry in results.values() if self.result_key in entry)

    def metrics_lines(self) -> List[str]:
        esc = self.scanner.prometheus_escape
        out = ["# HELP rgw_gap_large_objects S3 objects larger than --check-large",
               "# TYPE rgw_gap_large_objects gauge"]
        out += [f'rgw_gap_large_objects{{bucket="{esc(b)}"}} {n}' for b, n in sorted(self.listed.items()) if n]
        return out


class LargeBucketCheck(BucketCheck):
    """The large objects of one bucket's ( or index shard's ) scan."""

    COUNTS = ("large_count",)                  # Summed over a bucket's index shards
    CARRY = {"large_count": "large_count"}     # Kept by a scan that doesn't make it
    RESULT_COUNTS = ("large_count",)           # In the results header

    def __init__(self, check: LargeCheck, scan, made: bool) -> None:
        super().__init__(check, scan, made)
        self.large_count = 0

    def add(self, object_name: str, size: int, epoch: Optional[float] = None) -> None:
        """Record a large S3 object ( any thread: the results are shared by the scan's checks )."""
        with self.scan.results_lock:
            self.large_count += 1
            self.scan.set_result(object_name, self.check.result_key, {"size": size}, epoch)

    def restore(self, object_name: str, value, epoch: Optional[float]) -> None:
        self.add(object_name, value["size"], epoch)

    def on_group(self, group: Dict) -> None:
        """One S3 object's RADOS objects, stat'd: its size is theirs, if every one was found."""
        if group["incomplete"]:   # A RADOS object is missing ( a gap ) or failed its stat
            return
        size = sum(group["sizes"].values())
        if size > self.check.min_size:
            self.add(group["object"], size)

    def end_state(self, now: float, match: str) -> Dict:
        return {"large_count": self.large_count, "large_min_size": self.check.min_size,
                "large_scan_time": now, "large_match": match, "large_error": ""}

    def fail_state(self, now: float, error: str) -> Dict:
        # Not complete: due again
        return {"large_count": self.large_count, "large_scan_time": 0, "large_failed_time": now, "large_error": error}


LargeCheck.bucket_check_class = LargeBucketCheck
```

## Failures

- **A check that can't be loaded stops every run, with exit status 1.** This covers a module that fails to import, a module in `checks/` that defines no check, and a check that breaks a rule above. Going on without the check would be worse: a scan keeps only the results of the checks it knows, so the next scan of each bucket would drop that check's stored results.
- **Removing a check drops its results.** Each bucket's stored results for that check are dropped the next time the bucket is scanned. Its sync state fields stay, but nothing uses them.
- **An upgrade can remove a check.** The [install steps](installation.md) replace the whole `rgw_gap_list` directory, which deletes a check module you added there. Copy it back before the next scan, or keep the check outside the package and [register it](#registering-a-check-from-outside-the-package).
- **An error in `on_group` is logged** for that S3 object, and the scan goes on.
- **An error in `on_missing` or `finish` fails the bucket's scan.** The error is logged, the failure is recorded with `fail_state`, and the bucket is due again.

## Testing a check

Test a new check with the unit tests in `tests/unit`, which need no Ceph cluster. Their guide, [Unit tests](../tests/unit/README.md#testing-a-new-check), lists what to test: the options, a scan, a scan that doesn't make the check, a failed scan, `--per-shard` and the reports. It also has tests for the example above. Run the whole suite after adding a check: the tests that list the checks see it too.

```bash
python3 -m unittest discover -s tests/unit
```

## Registering a check from outside the package

A program that runs the tool with a check of its own, without adding a module to the package, can register the check before calling `main`:

```python
from rgw_gap_list.checks import register
from rgw_gap_list.cli import main
from mychecks import MyCheck

register(MyCheck)   # The same rules apply
raise SystemExit(main())
```

## Limitations

- A check sees only what the scan lists: each S3 object's RADOS objects, as `bucket radoslist` lists them or, with `--per-shard`, as the bucket index lists them, and their sizes. Anything else, such as object data, xattrs or the bucket index, the check reads itself, through the `ceph` connection given to `configure`.
- The bucket's own sync state fields (`end_time`, `start_time`, object counts) are the gap scan's. Another check has only its own fields.
- The man page and these docs don't pick up a new check's options: document them yourself.

---

[⬆ Contents](../README.md#contents) · [← Prometheus exporter](prometheus.md)
