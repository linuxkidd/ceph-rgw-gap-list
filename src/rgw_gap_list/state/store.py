"""
Stored state in the sync pool: the sync objects ( each bucket's sync state ), the
results objects, and the repeated data check records.
"""

import hashlib
import json
import sys
import time
from datetime import datetime
from typing import List, Dict, Union
import rados

from ..util import logger


class StateStoreMixin:
    """The sync, results and repeated data check objects.  Part of CephGapScanner ( see scan/scanner.py )."""

    RESULTS_OBJECT_NAME = "results"
    SYNC_OBJECT_NAME = "sync"
    CHECKS_OBJECT_PREFIX = "repeat-checks."   # Repeated data checks / repairs: omap of repeat-checks.<bucket>, keyed by object
    LEGACY_CHECKS_OBJECT_PREFIX = "checks."   # Checks stored by 5.7 / 5.8: ignored, removed with the results

    # Bucket sync state format.  2: the gap scan ( end_time ) and the repeated data
    # check ( repeat_scan_time, 0 = never ) are scheduled on their own.
    META_VERSION = 2

    def hash_bucket_name(self,bucket_name: str) -> int:
        """
        Calculate the hash of a bucket name for shard assignment.

        Args:
            bucket_name (str): Name of the bucket

        Returns:
            int: Hash value modulo shard count
        """
        digest = hashlib.sha256(bucket_name.encode("utf-8")).digest()
        return int.from_bytes(digest,byteorder="big") % self.shard_count

    def populate_sync_objects(self, shard_count: int = 1, bucket_count: int = 0) -> None:
        """
        Initialize synchronization objects in the cluster.

        Args:
            shard_count (int): Number of shards to use for bucket distribution
            bucket_count (int): Total count of buckets to process
        """
        self.shard_count=shard_count
        if not self.ceph.stat_syncpool_object(self.RESULTS_OBJECT_NAME):
            self.ceph.write_syncpool_object_data(self.RESULTS_OBJECT_NAME,"")

        if self.ceph.stat_syncpool_object(self.SYNC_OBJECT_NAME):
            logger.debug("Found primary sync object: %s", self.SYNC_OBJECT_NAME)
            self.touch_sync_state('', 0)
            bucket_metadata_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
            running_hosts = self.get_other_running_hosts()
            logger.debug("Request %i shards, existing %i", shard_count, bucket_metadata_header["shard_count"])
            if shard_count <= ( bucket_metadata_header["shard_count"] * 1.5 ) or running_hosts:
                shard_count = self.shard_count = bucket_metadata_header["shard_count"]
            else:
                logger.info("No running hosts, and shard count is too low: resharding sync objects from %i to %i shards.",
                            bucket_metadata_header["shard_count"], shard_count)
                self.reshard_sync_objects(bucket_metadata_header, shard_count, bucket_count)
        else:
            logger.info("Populating sync objects...")
            logger.debug("Creating primary sync object: %s", self.SYNC_OBJECT_NAME)
            sync_data = { "bucket_count": bucket_count, "shard_count": shard_count, "epoch": round(time.time(),3) }
            self.ceph.write_syncpool_object_data(self.SYNC_OBJECT_NAME,json.dumps(sync_data).encode("utf-8"))
            self.touch_sync_state('', 0)

        for i in range(shard_count):
            self.renew_startup_lock()
            if self.ceph.stat_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}"):
                logger.debug("Found sync object: %s.%i", self.SYNC_OBJECT_NAME, i)
            else:
                logger.debug("Creating sync object: %s.%i", self.SYNC_OBJECT_NAME, i)
                self.ceph.write_syncpool_object_data(f"{self.SYNC_OBJECT_NAME}.{i}",'')

        logger.info("Finished populating sync objects...")

    def reshard_sync_objects(self, header: Dict, new_shard_count: int, bucket_count: int) -> None:
        """
        Grow the number of sync shards, moving each bucket's scan state to its new
        shard rather than discarding it (which would force every bucket to be
        rescanned).  Must be called under the startup lock with no other processes
        running.

        Shards are processed one at a time, so memory use is bounded by one shard.
        Each entry is written to its new shard before it is removed from the old one,
        and the header's shard count is updated last: if this is interrupted, a moved
        bucket is at worst looked up in its old shard, not found, and rescanned.

        Args:
            header (Dict): The current sync header
            new_shard_count (int): The new number of shards
            bucket_count (int): Total count of buckets, recorded in the header
        """
        old_shard_count = header["shard_count"]
        self.shard_count = new_shard_count   # hash_bucket_name() now maps to the new shards

        for i in range(new_shard_count):
            self.renew_startup_lock()
            if not self.ceph.stat_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}"):
                self.ceph.write_syncpool_object_data(f"{self.SYNC_OBJECT_NAME}.{i}", '')

        moved = 0
        for i in range(old_shard_count):
            self.renew_startup_lock()
            old_shard = f"{self.SYNC_OBJECT_NAME}.{i}"
            by_target: Dict[int, Dict[str, Dict]] = {}
            for bucket_name, state in self.ceph.read_syncpool_omap_vals(old_shard).items():
                target = self.hash_bucket_name(bucket_name)
                if target != i:
                    by_target.setdefault(target, {})[bucket_name] = state
            for target, entries in by_target.items():
                self.ceph.write_syncpool_omap_multi(f"{self.SYNC_OBJECT_NAME}.{target}", entries)
                self.ceph.remove_syncpool_omap_keys(old_shard, list(entries))
                moved += len(entries)

        header = dict(header, shard_count=new_shard_count, bucket_count=bucket_count)
        self.ceph.write_syncpool_object_data(self.SYNC_OBJECT_NAME, json.dumps(header))
        logger.info("Resharded sync objects to %i shards, moved %i bucket state entries.", new_shard_count, moved)

    def delete_sync_objects(self) -> None:
        """
        Delete all synchronization objects from the cluster.

        This method removes both primary and shard-level sync objects.
        """
        running_hosts = self.get_other_running_hosts()
        if len(running_hosts) > 0:
            logger.critical("There are active running processes. Exiting!")
            sys.exit(1)

        logger.critical("Deleting sync objects...")
        if self.ceph.stat_syncpool_object(self.SYNC_OBJECT_NAME):
            sync_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
            if isinstance(sync_header, dict) and "shard_count" in sync_header:
                self.shard_count = sync_header["shard_count"]
            else:
                logger.error("Primary sync object %s has no valid shard_count, deleting shards up to %i.", self.SYNC_OBJECT_NAME, self.shard_count)
            logger.info("Deleting primary sync object: %s", self.SYNC_OBJECT_NAME)
            self.ceph.remove_syncpool_object(self.SYNC_OBJECT_NAME)

        for i in range(self.shard_count):
            self.renew_startup_lock()
            if self.ceph.stat_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}"):
                logger.info("Deleting sync object: %s.%i", self.SYNC_OBJECT_NAME, i)
                self.ceph.remove_syncpool_object(f"{self.SYNC_OBJECT_NAME}.{i}")

        # Lock objects are normally removed when a scan ends; only crashed processes leave them.
        for lock_object in self.ceph.list_syncpool_objects(self.LOCK_OBJECT_PREFIX) + \
                           self.ceph.list_syncpool_objects(self.SHARD_LOCK_PREFIX):
            logger.info("Deleting leftover lock object: %s", lock_object)
            self.ceph.remove_syncpool_object(lock_object)

        logger.critical("Finished deleting sync objects.")

    def delete_gap_objects(self, bucket_list: list = None, keep_checks: bool = False) -> None:
        """
        Delete gap result objects for specified buckets.

        Args:
            bucket_list (list, optional): List of bucket names to delete results for.
                                          If None or empty, deletes all gap results.
            keep_checks (bool): Keep the buckets' repeated data checks ( their
                                repeated data is carried over, see start_bucket )
        """
        remove_all = False
        if not isinstance(bucket_list, List):
            bucket_list = []
            remove_all = True

        running_hosts = self.get_other_running_hosts()
        if len(running_hosts) and remove_all:
            logger.critical("There are active running processes. Exiting!")
            sys.exit(1)

        if remove_all:
            # List the namespace rather than trusting the header, so results objects of
            # buckets missing from it (e.g. after a failed write) are removed too.
            logger.critical("Deleting gap results object(s)...")
            for results_object in self.ceph.list_syncpool_objects(f"{self.RESULTS_OBJECT_NAME}.") + \
                                  self.ceph.list_syncpool_objects(self.SHARD_STATE_PREFIX) + \
                                  self.ceph.list_syncpool_objects(self.CHECKS_OBJECT_PREFIX) + \
                                  self.ceph.list_syncpool_objects(self.LEGACY_CHECKS_OBJECT_PREFIX):
                logger.info("Deleting results object: %s", results_object)
                self.ceph.remove_syncpool_object(results_object)
        else:
            logger.debug("Deleting prior gap results for bucket(s) %s", bucket_list)
            header = self.ceph.read_syncpool_omap_vals_by_keys(self.RESULTS_OBJECT_NAME, tuple(bucket_list))
            for bucket_name in bucket_list:
                # Delete every object the header knows of, even if one in the middle is
                # missing, then anything beyond that count (left by a failed write).
                known = 0
                if isinstance(header.get(bucket_name), dict):
                    known = int(header[bucket_name].get("results_obj_count", 0))
                idx = 0
                while True:
                    idx += 1
                    results_object = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{idx}"
                    if self.ceph.stat_syncpool_object(results_object):
                        logger.info("Results object found, deleting: %s", results_object)
                        self.ceph.remove_syncpool_object(results_object)
                    elif idx > known:
                        break
                # Index shard runs: every run's results ( a run's shards may still be
                # writing theirs after a new run started; see scan_index_shard ) and state
                shard_prefix = f"{self.RESULTS_OBJECT_NAME}.{bucket_name}:"
                if self.ceph.stat_syncpool_object(self.shard_state_object(bucket_name)) or \
                        (isinstance(header.get(bucket_name), dict) and header[bucket_name].get("shard_run")):
                    for results_object in self.ceph.list_syncpool_objects(shard_prefix):
                        logger.info("Results object found, deleting: %s", results_object)
                        self.ceph.remove_syncpool_object(results_object)
                    self.ceph.remove_syncpool_object(self.shard_state_object(bucket_name))
                # The repeated data checks ( and 5.7 / 5.8 checks ) belong to these results
                for prefix in () if keep_checks else (self.CHECKS_OBJECT_PREFIX, self.LEGACY_CHECKS_OBJECT_PREFIX):
                    checks_object = f"{prefix}{bucket_name}"
                    if self.ceph.stat_syncpool_object(checks_object):
                        logger.info("Deleting checks object: %s", checks_object)
                        self.ceph.remove_syncpool_object(checks_object)

        if remove_all:
            if self.ceph.stat_syncpool_object(self.RESULTS_OBJECT_NAME):
                logger.info("Deleting primary results object: %s", self.RESULTS_OBJECT_NAME)
                self.ceph.remove_syncpool_object(self.RESULTS_OBJECT_NAME)
        else:
            logger.info("Deleting bucket keys from %s", self.RESULTS_OBJECT_NAME)
            self.ceph.remove_syncpool_omap_keys(self.RESULTS_OBJECT_NAME,bucket_list)

    def results_object_name(self, bucket_name: str, idx: int) -> str:
        """The name of a bucket's idx'th results object ( from 1 )."""
        return f"{self.RESULTS_OBJECT_NAME}.{bucket_name}.{idx}"

    def record_results_count(self, bucket_name: str, bucket_statistics: Dict) -> None:
        """Record a bucket's results objects and counts once one is written: in its results header."""
        self.ceph.write_syncpool_omap(self.RESULTS_OBJECT_NAME, bucket_name, json.dumps(bucket_statistics))

    def get_bucket_meta(self, bucket_name: str) -> Union[Dict, bool]:
        """
        Retrieve metadata for a specific bucket from the sync pool.

        Args:
            bucket_name (str): Name of the bucket to retrieve metadata for

        Returns:
            Dict|bool: Bucket metadata if found, False otherwise
        """
        shardid = self.hash_bucket_name(bucket_name)
        logger.info("Getting bucket metadata from shard %i", shardid)
        omap_data = self.ceph.read_syncpool_omap_vals_by_keys(f"{self.SYNC_OBJECT_NAME}.{shardid}", ( bucket_name, ))
        results = list(omap_data)

        if results:
            rval = results[0]
            logger.debug("Found bucket metadata: %s", rval)
            return omap_data[rval]

        logger.debug("Bucket metadata not present.")
        return False

    def update_bucket(self, bucket_name: str, data: Dict = None) -> None:
        """
        Update the bucket metadata object with the provide K/V data provided.

        Args:
            bucket_name (str): Name of the bucket that was processed
            data (dict): KV data to add/update
        """
        shardid = self.hash_bucket_name(bucket_name)
        logger.info("Setting bucket end metadata for %s to sync shard %i", bucket_name, shardid)
        bucket_meta = self.get_bucket_meta(bucket_name)
        if bucket_meta:
            bucket_meta.update( data )
            logger.debug("Bucket meta: %s", bucket_meta)
            self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{shardid}", bucket_name, json.dumps(bucket_meta))
        else:
            logger.error("Bucket start metadata for %s is missing from shard %i", bucket_name, shardid)

    def upgrade_bucket_meta(self, meta: Dict) -> bool:
        """
        Bring a bucket's sync state up to META_VERSION ( in place ); True if it changed.
        Before 6.1 a scan's end_time was also its repeated data check's, if it made
        one ( it then stored repeat_period ).
        """
        if not meta or meta.get("meta_version", 1) >= self.META_VERSION:
            return False
        if "repeat_scan_time" not in meta:
            checked = "repeat_period" in meta and meta.get("end_time", 0)
            meta["repeat_scan_time"] = meta["end_time"] if checked else 0
            meta["repeat_match"] = meta.get("match", "") if checked else ""
        meta["meta_version"] = self.META_VERSION
        return True

    def upgrade_stored_meta(self, bucket_name: str) -> None:
        """Upgrade a bucket's stored sync state ( see upgrade_bucket_meta ), unless it is being scanned."""
        if not self.acquire_bucket_lock(bucket_name):
            return
        try:
            meta = self.get_bucket_meta(bucket_name)
            if meta and self.upgrade_bucket_meta(meta):
                self.ceph.write_syncpool_omap(f"{self.SYNC_OBJECT_NAME}.{self.hash_bucket_name(bucket_name)}",
                                              bucket_name, json.dumps(meta))
                self.run_counts["metadata upgraded"] += 1
                logger.info("Bucket %s: sync state upgraded ( last repeated data check: %s )", bucket_name,
                            self.format_time(meta["repeat_scan_time"]) if meta["repeat_scan_time"] else "never")
        finally:
            self.release_bucket_lock(bucket_name)

    @staticmethod
    def format_time(epoch: float) -> str:
        """An epoch as local time."""
        return datetime.fromtimestamp(epoch).strftime('%Y-%m-%d %H:%M:%S')

    def get_buckets_state(self) -> Dict:
        """
        Get the state of all buckets that have been or are being processed.

        Returns:
            Dict: Dictionary containing bucket states from all shards
        """
        buckets_state = {}
        for i in range(self.shard_count):
            buckets_state |= self.ceph.read_syncpool_omap_vals(f"{self.SYNC_OBJECT_NAME}.{i}")

        return buckets_state

    def read_gap_header(self, cache: bool = False) -> Dict:
        """
        Read the gap results header data.

        Args:
            cache (bool): Whether to use cached data

        Returns:
            Dict: Gap header data
        """
        if not cache:
            self.gap_header_data = {}
            return self.ceph.read_syncpool_omap_vals(self.RESULTS_OBJECT_NAME)

        if not self.gap_header_data:
            self.gap_header_data = self.ceph.read_syncpool_omap_vals(self.RESULTS_OBJECT_NAME)

        return self.gap_header_data

    def read_gap_results(self, bucket_name: str, cache: bool = False) -> Dict:
        """
        Read gap results for a specific bucket.

        Args:
            bucket_name (str): Name of the bucket to read results for
            cache (bool): Whether to use cached data

        Returns:
            Dict: Gap results for the specified bucket
        """
        bucket_gap_results = {}

        if not cache or not self.gap_header_data:
            self.gap_header_data = self.read_gap_header(cache)

        if bucket_name in self.gap_header_data:
            header = self.gap_header_data[bucket_name]
            if header.get("shard_run"):
                results_objects = self.shard_results_objects(bucket_name, header)
            else:
                results_objects = [self.results_object_name(bucket_name, i) for i in range(1, header["results_obj_count"] + 1)]
            for results_object in results_objects:
                try:
                    object_results = self.ceph.read_syncpool_object_data(results_object)
                except rados.ObjectNotFound:
                    logger.error("Results object %s is missing, results for %s are incomplete.", results_object, bucket_name)
                    continue
                if not isinstance(object_results, dict):
                    logger.error("Results object %s is not valid JSON, results for %s are incomplete.", results_object, bucket_name)
                    continue

                # An S3 object's gaps can span more than one results object (a flush at 4mb
                # happens mid-object), so merge the missing lists rather than replacing them.
                for object_name, object_data in object_results.items():
                    if object_name in bucket_gap_results:
                        merged = bucket_gap_results[object_name]
                        merged["missing_rados_objects"].extend(object_data.get("missing_rados_objects", []))
                        merged["epoch"] = max(merged.get("epoch", 0), object_data.get("epoch", 0))
                        if "repeated_data" in object_data:
                            merged["repeated_data"] = object_data["repeated_data"]
                    else:
                        bucket_gap_results[object_name] = object_data
                    # Entries recorded by 5.7 / 5.8 ( "short_head" ) are ignored
                    bucket_gap_results[object_name].pop("short_head", None)
                    if not bucket_gap_results[object_name].get("missing_rados_objects") \
                            and "repeated_data" not in bucket_gap_results[object_name]:
                        del bucket_gap_results[object_name]

        if not cache:
            self.gap_header_data = None

        return bucket_gap_results

    def store_checks(self, bucket_name: str, records: List[Dict]) -> None:
        """
        Store repeated data check records in repeat-checks.<bucket>, keyed by object name.
        They are removed with the bucket's results ( e.g. when it is rescanned ).
        """
        if records:
            now = round(time.time(), 3)
            for rec in records:
                rec["checked"] = now
            self.ceph.write_syncpool_omap_multi(f"{self.CHECKS_OBJECT_PREFIX}{bucket_name}",
                                                {rec["key"]: rec for rec in records})

    def read_checks(self, bucket_name: str) -> Dict[str, Dict]:
        """The stored repeated data check records of a bucket, by object name."""
        checks_object = f"{self.CHECKS_OBJECT_PREFIX}{bucket_name}"
        if not self.ceph.stat_syncpool_object(checks_object):
            return {}
        return {k: v for k, v in self.ceph.read_syncpool_omap_vals(checks_object).items() if isinstance(v, dict)}
