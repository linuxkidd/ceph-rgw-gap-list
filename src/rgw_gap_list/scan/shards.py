"""
Index shard runs ( --per-shard ).

With --per-shard, a bucket with at least MIN_SHARDS index shards is scanned one
index shard at a time ( scan_index_shard ), shard_jobs shards at once, by every
process that reaches it:

- lock.<bucket> is held shared by each process scanning the bucket's shards, so
  a 'bucket radoslist' scan ( which takes it exclusive ) never runs alongside.
- shard-state.<bucket> ( omap ) holds the run, under "run": its id, index shard
  count, bucket marker, prefix ( -m ) and times; and each shard's state, under
  "<run>.<shard>": running / done / failed, its host, counts and results
  objects ( results.<bucket>:<run>/<shard>.<n> ; ':' is never in a bucket name ).
- lock-shard.<bucket>:<shard> is held while a shard is scanned, and
  lock-shard.<bucket>:run while a run is started or finished.

A new run starts when there is none, the last one finished, it is older than
the maximum age, or the bucket's index shard count, marker or the prefix
changed.  Otherwise a process joins the run and scans the shards not yet done:
after a failure, only the failed shards are scanned again.  Whoever finds every
shard done records the bucket's totals; whoever finds only failed shards left,
none being scanned, marks the bucket failed.
"""

import contextlib
import json
import random
import threading
import time
from collections import defaultdict
from typing import List, Dict, Optional, Tuple, Union

from ..listing.index_shard import IndexShardLister
from .bucket import BucketScan
from .inflight import ScanProgress
from ..util import STOP, logger


class ShardRunMixin:
    """Index shard runs ( --per-shard ).  Part of CephGapScanner ( see scan/scanner.py )."""

    SHARD_STATE_PREFIX = "shard-state."   # Index shard scan runs: omap of shard-state.<bucket> ( see process_bucket_shards )
    SHARD_LOCK_PREFIX = "lock-shard."     # lock-shard.<bucket>:<shard> per index shard; lock-shard.<bucket>:run for run changes

    def shard_state_object(self, bucket_name: str) -> str:
        """The omap object holding a bucket's index shard run."""
        return f"{self.SHARD_STATE_PREFIX}{bucket_name}"

    def shard_lock_object(self, bucket_name: str, shard: Union[int, str]) -> str:
        """The lock object of one index shard ( or of the run: shard 'run' )."""
        return f"{self.SHARD_LOCK_PREFIX}{bucket_name}:{shard}"

    @staticmethod
    def shard_key(run_id: str, shard: int) -> str:
        """An index shard's key in shard-state.<bucket>."""
        return f"{run_id}.{shard:05d}"

    def write_shard_state(self, bucket_name: str, run_id: str, shard: int, state: Dict) -> None:
        """Store one index shard's state."""
        self.ceph.write_syncpool_omap(self.shard_state_object(bucket_name), self.shard_key(run_id, shard), json.dumps(state))

    def read_shard_run(self, bucket_name: str) -> Tuple[Optional[Dict], Dict[int, Dict]]:
        """A bucket's index shard run and its shards' states ( by shard ), or ( None, {} )."""
        state_object = self.shard_state_object(bucket_name)
        if not self.ceph.stat_syncpool_object(state_object):
            return None, {}
        vals = self.ceph.read_syncpool_omap_vals(state_object)
        run = vals.get("run")
        if not isinstance(run, dict):
            return None, {}
        prefix = run["run_id"] + "."
        shards = {}
        for key, val in vals.items():
            if key.startswith(prefix) and isinstance(val, dict):
                with contextlib.suppress(ValueError):
                    shards[int(key[len(prefix):])] = val
        return run, shards

    @contextlib.contextmanager
    def run_lock(self, bucket_name: str):
        """Hold a bucket's run lock ( waiting for it: it is held briefly )."""
        lock_object = self.shard_lock_object(bucket_name, "run")
        deadline = time.time() + self.HEARTBEAT_STALE_SECONDS + 10   # Expired by then if its holder died
        while not self.acquire_lock(lock_object):
            if time.time() > deadline or STOP.is_set():
                raise RuntimeError(f"could not take the run lock {lock_object}")
            time.sleep(0.5 + random.random())
        try:
            yield
        finally:
            self.release_lock(lock_object)

    def process_bucket_shards(self, bucket_name: str, stats: Dict) -> None:
        """
        Scan a bucket one index shard at a time, with other processes ( see above ).

        Args:
            bucket_name (str): Name of the bucket
            stats (Dict): Its 'bucket stats'
        """
        if not self.acquire_bucket_lock(bucket_name, shared=True):
            self.run_counts["skipped: being scanned by another process"] += 1
            logger.info("Bucket %s is being scanned by another process with 'bucket radoslist'.  Skipping.", bucket_name)
            return
        try:
            with self.run_lock(bucket_name):
                run = self.join_shard_run(bucket_name, stats)
            if run is None:
                return
            # The run's checks ( a process joining a run makes the checks it was started
            # for ), and at its end the bucket's totals
            scan = self.current_scan = BucketScan(self, bucket_name, run.get("do_gaps", True),
                                                  run.get("do_repeat", self.repeat_checker is not None))
            scan.bucket_object_count = run.get("bucket_object_count", 0)
            self.count_scan(scan)
            self.scan_index_shards(scan, bucket_name, run)
            with self.run_lock(bucket_name):
                self.finish_shard_run(scan, bucket_name, run)
        except Exception as e:  # pylint: disable=broad-exception-caught  # keep scanning other buckets
            logger.error("Index shard scan of %s failed: %s", bucket_name, e)
            self.run_counts["failed"] += 1
        finally:
            self.release_bucket_lock(bucket_name)

    def join_shard_run(self, bucket_name: str, stats: Dict) -> Optional[Dict]:
        """With the run lock held: the run to scan, a new one if needed ( None: nothing to scan )."""
        num_shards = int(stats.get("num_shards", 0))
        marker = stats.get("marker", "")
        num_objects = stats.get('usage', {}).get('rgw.main', {}).get('num_objects', 0)
        run, _ = self.read_shard_run(bucket_name)
        now = round(time.time(), 3)
        reason = None
        if run is None:
            reason = "no run"
        elif run.get("end_time"):
            reason = "the last run finished"
        elif now - run.get("start_time", 0) > int(self.max_age):
            reason = "the run is older than the maximum age"
        elif (run.get("num_shards"), run.get("marker"), run.get("match", "")) != (num_shards, marker, self.match):
            reason = "the index shard count, bucket marker or prefix changed"
        self.current_bucket = bucket_name
        self.processed_bucket_count += 1   # pylint: disable=no-member  # CephGapScanner's count
        if reason is None:
            if not self.get_bucket_meta(bucket_name):
                # The run outlived the bucket's sync state ( e.g. -d ): it can't be finished
                reason = "the bucket's sync state is missing"
            elif run.get("do_repeat") and (self.repeat_checker is None
                                           or run.get("repeat_period") != self.repeat_checker.period):
                # Its repeated data check can't be made here: leave the run to its processes
                logger.info("Bucket %s is being scanned with --check-repeat ( period %s ) by other processes.  Skipping.",
                            bucket_name, run.get("repeat_period"))
                self.run_counts["skipped: being scanned by another process"] += 1
                return None
            else:
                logger.info("Joining index shard run %s of %s ( %i shards )", run["run_id"], bucket_name, num_shards)
                self.touch_sync_state(bucket_name, 0, 0)
                return run

        # Re-check under the run lock: another process may have just finished it
        plan = self.bucket_scan_plan(bucket_name)
        if not any(plan):
            self.run_counts["skipped: recently scanned"] += 1
            return None
        scan = self.current_scan = BucketScan(self, bucket_name, *plan)
        logger.info("Starting an index shard run of %s ( %i shards, %s ): %s", bucket_name, num_shards,
                    "gaps and repeated data" if scan.do_gaps and scan.repeat_on()
                    else "gaps" if scan.do_gaps else "repeated data", reason)
        scan.bucket_object_count = num_objects
        self.start_bucket(scan, bucket_name, self.match)   # Removes the old results, run and checks ( keeping any carried over )
        # Results carried over ( those of the check this run doesn't make ) go in plain
        # results.<bucket>.<n> objects, read before the shards' ( see shard_results_objects )
        if scan.results:
            scan.write_result_object(False)
        carry = {"obj_count": scan.bucket_gap_results_obj_count, "gap_count": scan.bucket_gap_count,
                 "objects_with_gaps": scan.bucket_objects_with_gaps, "repeat_count": scan.bucket_repeat_count}
        run = {"run_id": f"{int(now * 1000):x}{random.randrange(1 << 16):04x}", "num_shards": num_shards,
               "marker": marker, "match": self.match, "start_time": now, "end_time": 0,
               "bucket_object_count": num_objects, "hostname": self.MYHOST, "pid": self.MYPID,
               "do_gaps": scan.do_gaps, "do_repeat": scan.repeat_on(),
               "repeat_period": scan.repeat_checker.period if scan.repeat_on() else None, "carry": carry}
        self.ceph.write_syncpool_omap(self.shard_state_object(bucket_name), "run", json.dumps(run))
        self.update_bucket(bucket_name, {"bucket_object_count": num_objects, "shard_run": run["run_id"],
                                         "num_shards": num_shards})
        self.record_results_count(bucket_name, {"results_obj_count": carry["obj_count"], "gap_count": carry["gap_count"],
                                                "repeat_count": carry["repeat_count"], "latest_scan": now,
                                                "shard_run": run["run_id"], "num_shards": num_shards,
                                                "carry_obj_count": carry["obj_count"]})
        if num_objects == 0 and not self.match:
            logger.debug("Bucket %s has zero objects: its index shards are still listed.", bucket_name)
        return run

    def run_is_current(self, bucket_name: str, run_id: str) -> bool:
        """Whether run_id is still the bucket's index shard run."""
        vals = self.ceph.read_syncpool_omap_vals_by_keys(self.shard_state_object(bucket_name), ("run",))
        return isinstance(vals.get("run"), dict) and vals["run"].get("run_id") == run_id

    def scan_index_shards(self, scan: BucketScan, bucket_name: str, run: Dict) -> None:
        """
        Scan the run's index shards not yet done ( shard_jobs at a time ) that no one
        else is scanning, for the checks of scan ( the run's ).
        """
        run_id = run["run_id"]
        _, shards = self.read_shard_run(bucket_name)
        todo = [n for n in range(run["num_shards"]) if shards.get(n, {}).get("state") != "done"]
        # Start at a different shard in each process, so processes joining a run
        # don't all try the same locks first.
        if todo:
            start = random.randrange(len(todo))
            todo = todo[start:] + todo[:start]
        logger.info("%s: %i of %i index shards to scan", bucket_name, len(todo), run["num_shards"])
        slots = threading.BoundedSemaphore(max(1, self.shard_jobs))
        threads = []
        for n in todo:
            if STOP.is_set():
                break
            slots.acquire()   # pylint: disable=consider-using-with  # released by the shard's thread
            try:
                lock_object = self.shard_lock_object(bucket_name, n)
                if not self.acquire_lock(lock_object):
                    logger.debug("Index shard %i of %s is being scanned elsewhere", n, bucket_name)
                    slots.release()
                    continue
                state = self.ceph.read_syncpool_omap_vals_by_keys(self.shard_state_object(bucket_name),
                                                                  (self.shard_key(run_id, n),))
                previous = state.get(self.shard_key(run_id, n), {})
                if previous.get("state") == "done" or not self.run_is_current(bucket_name, run_id):
                    self.release_lock(lock_object)
                    slots.release()
                    if previous.get("state") != "done":
                        logger.info("The index shard run of %s changed: stopping", bucket_name)
                        break
                    continue
            except BaseException:
                slots.release()
                raise
            thread = threading.Thread(target=self.scan_index_shard_thread, name=f"index-shard-{n}", daemon=True,
                                      args=(scan, bucket_name, run, n, previous, lock_object, slots))
            thread.start()
            threads.append(thread)
        for thread in threads:
            thread.join()

    def scan_index_shard_thread(self, scan: BucketScan, bucket_name: str, run: Dict, shard: int, previous: Dict,
                                lock_object: str, slots: threading.BoundedSemaphore) -> None:
        """A shard's thread: scan it, then release its lock and job slot."""
        try:
            self.scan_index_shard(scan, bucket_name, run, shard, previous)
        except Exception as e:  # pylint: disable=broad-exception-caught
            logger.error("Index shard %i of %s: %s", shard, bucket_name, e)
        finally:
            try:
                self.release_lock(lock_object)
            finally:
                slots.release()

    def delete_shard_results(self, bucket_name: str, run_id: str, shard: int, known: int) -> None:
        """Remove an index shard's results objects ( from an earlier attempt )."""
        idx = 0
        while True:
            idx += 1
            results_object = self.shard_results_object(bucket_name, run_id, shard, idx)
            if self.ceph.stat_syncpool_object(results_object):
                self.ceph.remove_syncpool_object(results_object)
            elif idx > known:
                break

    def scan_index_shard(self, run_scan: BucketScan, bucket_name: str, run: Dict, shard: int, previous: Dict) -> None:
        """
        Scan one index shard, holding its lock, and record its state.  The shard's
        scan has its own results and counts, stored with the shard
        ( results.<bucket>:<run>/<shard>.<n>, and its key in shard-state.<bucket> ),
        and makes the checks of run_scan ( the run's ).
        """
        run_id = run["run_id"]
        if previous:
            self.delete_shard_results(bucket_name, run_id, shard, int(previous.get("results_obj_count", 0)))
        start = round(time.time(), 3)
        state = {"state": "running", "hostname": self.MYHOST, "pid": self.MYPID, "start_time": start,
                 "end_time": 0, "results_obj_count": 0, "attempts": int(previous.get("attempts", 0)) + 1}

        def record_results_count(stats: Dict) -> None:
            state["results_obj_count"] = stats["results_obj_count"]
            self.write_shard_state(bucket_name, run_id, shard, state)

        worker = BucketScan(self, bucket_name, run_scan.do_gaps, run_scan.do_repeat,
                            results_object_name=lambda idx: self.shard_results_object(bucket_name, run_id, shard, idx),
                            record_results_count=record_results_count,
                            false_gap_checks=False)   # The listing has no false gaps
        self.write_shard_state(bucket_name, run_id, shard, state)
        logger.info("Scanning index shard %i of %s", shard, bucket_name)

        lister = IndexShardLister(self.ceph, bucket_name, run["marker"], shard, self.match, self.shard_threads, STOP)
        progress = ScanProgress(bucket_name, shard=shard, start=start)
        errors: List[str] = []
        count = 0
        try:
            count = worker.check_rados_objects(bucket_name, run["marker"], lister.items(), progress)
        except Exception as e:  # pylint: disable=broad-exception-caught  # recorded: the shard failed
            errors.append(f"{type(e).__name__}: {e}")
        finally:
            worker.write_result_object(final=True)   # Gaps found so far are real
        if STOP.is_set():
            errors.append("stopped")
        errors += lister.errors
        if worker.bucket_stat_errors:
            errors.append(f"{worker.bucket_stat_errors} rados object(s) could not be stat'd")

        end = round(time.time(), 3)
        state.update({"state": "failed" if errors else "done", "end_time": end, "rados_obj_count": count,
                             "gap_count": worker.bucket_gap_count,
                             "bucket_objects_processed": worker.bucket_objects_processed,
                             "bucket_objects_with_gaps": worker.bucket_objects_with_gaps,
                             "s3_objects": lister.stats.get("S3 objects", 0),
                             "incomplete_uploads": lister.stats.get("incomplete uploads", 0),
                             **worker.repeat_stats()})
        if errors:
            state["error"] = "; ".join(errors)
            logger.error("Scan of index shard %i of %s failed: %s", shard, bucket_name, state["error"])
            self.run_counts["failed index shards"] += 1   # Even if another process finishes the bucket ( see exit_status )
        if self.run_is_current(bucket_name, run_id):
            self.write_shard_state(bucket_name, run_id, shard, state)
            worker.queue_repairs(bucket_name)
        else:
            # A new run started meanwhile ( and removed this run's results ): don't leave any behind
            logger.info("The index shard run of %s changed: discarding the results of index shard %i", bucket_name, shard)
            self.delete_shard_results(bucket_name, run_id, shard, int(state.get("results_obj_count", 0)))
        logger.info("Index shard %i of %s: %i RADOS objects, %i gap(s) in %.1fs", shard, bucket_name, count,
                    worker.bucket_gap_count, end - start)

    def finish_shard_run(self, scan: BucketScan, bucket_name: str, run: Dict) -> None:
        """
        With the run lock held, after this process's shards: record the bucket's
        totals ( in scan, the run's ) if every shard is done, or mark it failed if
        only failed shards are left and no one is scanning them.
        """
        current, shards = self.read_shard_run(bucket_name)
        if current is None or current["run_id"] != run["run_id"] or current.get("end_time"):
            return
        num_shards = current["num_shards"]
        unfinished = [n for n in range(num_shards) if shards.get(n, {}).get("state") != "done"]
        if unfinished:
            for n in unfinished:
                lock_object = self.shard_lock_object(bucket_name, n)
                if not self.acquire_lock(lock_object):
                    logger.info("%s: %i of %i index shards done, others are still being scanned",
                                bucket_name, num_shards - len(unfinished), num_shards)
                    return
                self.release_lock(lock_object)
        totals: Dict[str, int] = defaultdict(int)
        for state in shards.values():
            for field in ("rados_obj_count", "gap_count", "bucket_objects_processed", "bucket_objects_with_gaps",
                          "results_obj_count", "repeat_count", "repeat_checked", "repeat_unchecked"):
                totals[field] += int(state.get(field, 0) or 0)
        carry = current.get("carry", {})   # Results carried over from the last scan ( see join_shard_run )
        totals["results_obj_count"] += carry.get("obj_count", 0)
        totals["gap_count"] += carry.get("gap_count", 0)
        totals["bucket_objects_with_gaps"] += carry.get("objects_with_gaps", 0)
        totals["repeat_count"] += carry.get("repeat_count", 0)
        scan.bucket_object_count = current.get("bucket_object_count", 0)
        scan.bucket_gap_count = totals["gap_count"]
        scan.bucket_objects_processed = totals["bucket_objects_processed"]
        scan.bucket_objects_with_gaps = totals["bucket_objects_with_gaps"]
        scan.bucket_repeat_count = totals["repeat_count"]
        scan.bucket_repeat_checked = totals["repeat_checked"]
        scan.bucket_repeat_unchecked = totals["repeat_unchecked"]
        now = round(time.time(), 3)
        total_time = now - current["start_time"]
        prefix = "" if scan.do_gaps else "repeat_"   # A repeated data check alone keeps the gap scan's
        self.update_bucket(bucket_name, {f"{prefix}total_time_secs": round(total_time, 3),
                                         "shards_done": num_shards - len(unfinished),
                                         f"{prefix}objects_per_sec": round(totals["rados_obj_count"] / total_time, 1)
                                                                     if total_time > 0 else 0.0})
        self.record_results_count(bucket_name, {"results_obj_count": totals["results_obj_count"],
                                                "gap_count": totals["gap_count"], "repeat_count": totals["repeat_count"],
                                                "latest_scan": now, "shard_run": current["run_id"],
                                                "num_shards": num_shards, "carry_obj_count": carry.get("obj_count", 0)})
        if unfinished:
            failed = [shards[n] for n in unfinished if n in shards]
            first = next((s.get("error") for s in failed if s.get("error")), "not scanned")
            self.fail_bucket(scan, bucket_name, totals["rados_obj_count"],
                             f"{len(unfinished)} of {num_shards} index shard(s) not scanned ( shard {unfinished[0]}: {first} ); "
                             "the next scan rescans only those")
            return
        self.end_bucket(scan, bucket_name, totals["rados_obj_count"])
        current["end_time"] = now
        self.ceph.write_syncpool_omap(self.shard_state_object(bucket_name), "run", json.dumps(current))
        logger.info("Index shard run %s of %s finished: %i RADOS objects, %i gap(s)", current["run_id"], bucket_name,
                    totals["rados_obj_count"], totals["gap_count"])

    def shard_results_objects(self, bucket_name: str, header: Dict) -> List[str]:
        """The results objects of a bucket's index shard run, in shard order."""
        run, shards = self.read_shard_run(bucket_name)
        if run is None or run["run_id"] != header.get("shard_run"):
            return []
        carried = [self.results_object_name(bucket_name, i) for i in range(1, int(header.get("carry_obj_count", 0)) + 1)]
        return carried + [self.shard_results_object(bucket_name, run["run_id"], n, i)
                          for n in sorted(shards) for i in range(1, int(shards[n].get("results_obj_count", 0)) + 1)]

    def shard_results_object(self, bucket_name: str, run_id: str, shard: int, idx: int) -> str:
        """Results object idx ( from 1 ) of an index shard ( ':' is never in a bucket name )."""
        return f"{self.RESULTS_OBJECT_NAME}.{bucket_name}:{run_id}/{shard}.{idx}"
