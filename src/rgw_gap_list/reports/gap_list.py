"""
'-g' and '-x': each check's stored results, listed or verified.
"""

import json
from typing import List, Dict

from ..util import logger


class Review:
    """
    One -g / -x listing, as the checks see it ( see Check.review ).

    Args:
        checks: The checks, whose result_key fields make an S3 object's entry
        verify (bool): -x: the checks check their stored results again
    """

    def __init__(self, checks, verify: bool) -> None:
        self.checks = checks
        self.verify = verify
        self.verify_errors = 0   # Results that could not be verified, still listed

    def drop(self, gap_results: Dict[str, Dict[str, Dict]], bucket_name: str, object_name: str) -> None:
        """Remove an S3 object's entry once no check has a result in it, and its bucket's once empty."""
        bucket_data = gap_results.get(bucket_name)
        if bucket_data is None:
            return
        entry = bucket_data.get(object_name)
        if entry is not None and not any(entry.get(check.result_key) for check in self.checks):
            del bucket_data[object_name]
        if not bucket_data:
            del gap_results[bucket_name]


class GapListMixin:
    """'-g' / '-x'.  Part of CephGapScanner ( see scan/scanner.py )."""

    def generate_gap_list(self, verify: bool = False, bucket_list: List = None, exclude_bucket_list: List = None) -> None:
        """
        List each check's stored results; with verify ( -x ), each check first checks
        its results again ( see Check.review ), and only those still true are listed.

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

        self.require_results()

        running_hosts = self.get_other_running_hosts()

        if not bucket_list:
            bucket_list = list(self.read_gap_header(cache = True))

        gap_results = {bucket_name: self.read_gap_results(bucket_name, cache=True)
                       for bucket_name in bucket_list if bucket_name not in exclude_bucket_list}

        review = Review(self.checks, verify)
        for check in self.checks:
            check.review(gap_results, review)

        if self.json:
            dump_object = {"active_processes": bool(len(running_hosts) > 0), "verified": verify }
            for check in self.checks:
                dump_object.update(check.json_fields(gap_results, review))
            if verify:
                dump_object['verify_errors'] = review.verify_errors
            print(json.dumps(dump_object | { "gap_results": gap_results }))
        else:
            for bucket_name, bucket_data in gap_results.items():
                for object_name, object_data in bucket_data.items():
                    for check in self.checks:
                        for line in check.text_lines(bucket_name, object_name, object_data, review):
                            print(line)
            for check in self.checks:
                for line in check.after_lines(review):
                    print(line)
            for check in self.checks:
                for line in check.summary_lines(gap_results, review):
                    print(line)
            if review.verify_errors:
                print(f"WARNING: {review.verify_errors} rados object(s) could not be verified and are still listed.")
        self.run_counts["verify errors"] += review.verify_errors

        if len(running_hosts) and not self.json:
            print("WARNING: There are active gap list processes, results may be incomplete.")
