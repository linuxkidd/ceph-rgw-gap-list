"""
Gaps: telling RADOS objects that 'bucket radoslist' lists but RGW never creates
( false gaps ) from real ones.
"""

import json
import subprocess
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Optional, Tuple

from ..ceph.names import split_object_key
from ..ceph.radosgw_admin import BI_LIST_LIMIT, bi_list_max_entries
from ..util import logger


class GapCheckMixin:
    """False gap checks.  Part of CephGapScanner ( see scan/scanner.py )."""

    FLAG_DELETE_MARKER = 0x4  # RGW_BUCKET_DIRENT_FLAG_DELETE_MARKER, in a bucket index entry's flags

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
                if self.ceph.has_xattr(olh, "user.rgw.olh.info", locator):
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

    def resolve_suspect_gaps(self, bucket_name: str) -> None:
        """Record the suspect gaps of a bucket's scan that are real ( see false_gaps )."""
        if not self.suspect_gaps:
            return
        found = self.false_gaps(bucket_name, self.suspect_gaps)
        for object_name, rados_object in self.suspect_gaps:
            if (object_name, rados_object) in found:
                logger.info("Not a gap: s3://%s/%s %s is %s", bucket_name, object_name, rados_object,
                            found[(object_name, rados_object)])
            else:
                self.add_result_entry(bucket_name=bucket_name, object_name=object_name, rados_object=rados_object)
        if found:
            logger.info("%i RADOS object(s) listed by 'bucket radoslist' for s3://%s are not gaps", len(found), bucket_name)
        self.suspect_gaps = []
