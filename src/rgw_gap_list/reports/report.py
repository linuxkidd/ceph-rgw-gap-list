"""
'-r': the buckets' scan state, the running processes and the run's progress.
"""

import json
import sys
from datetime import datetime
from collections import defaultdict
from typing import Dict, Optional

from ..util import logger


class ReportMixin:
    """'-r'.  Part of CephGapScanner ( see scan/scanner.py )."""

    def generate_report(self) -> None:
        """
        Generate a report of bucket metadata and processing status.
        """
        logger.info("Generating bucket metadata report")
        if not self.ceph.stat_syncpool_object(self.SYNC_OBJECT_NAME):
            logger.critical("No primary sync object found.  Exiting")
            sys.exit(1)

        logger.debug("Found primary sync object: %s", self.SYNC_OBJECT_NAME)

        bucket_metadata_header = self.ceph.read_syncpool_object_data(self.SYNC_OBJECT_NAME)
        self.shard_count = bucket_metadata_header["shard_count"]
        self.total_bucket_count = bucket_metadata_header["bucket_count"]

        running_hosts = self.get_other_running_hosts()
        bucket_state = self.get_buckets_state()
        # What became of the repeated data checked ( see RepeatedDataRepairer ), e.g. repaired: 2
        for bucket_name, data in bucket_state.items():
            if isinstance(data, dict) and data.get('repeat_count'):
                outcomes = defaultdict(int)
                for rec in self.read_checks(bucket_name).values():
                    outcomes[self.check_outcome(rec)] += 1
                if outcomes:
                    data['repeat_checks'] = dict(outcomes)
            if isinstance(data, dict) and data.get('shard_run') and not data.get('end_time'):
                data['index_shards'] = self.shard_run_progress(bucket_name, data['shard_run'])
        if self.json:
            print(json.dumps({"active_hosts": running_hosts,"bucket_state": bucket_state}))
        else:
            if len(running_hosts):
                print("\nRunning Hosts:")
                total_processed=0
                for host,data in running_hosts.items():
                    host_processed=0
                    print(f"  {host} ( {len(data.items())} processes )")
                    for pid,status in data.items():
                        dt = datetime.fromtimestamp(status['epoch']).strftime('%Y-%m-%d %H:%M:%S')
                        pct_complete = 0
                        if status.get('bucket_object_count',0)>0:
                            pct_complete = status.get('bucket_objects_processed',0)/status.get('bucket_object_count',99999999999999) * 100
                        shards = status.get('current_shards')
                        where = f"{status['current_bucket']} ( index shard{'s' if len(shards) > 1 else ''} " \
                                f"{', '.join(map(str, shards))} )" if shards else status['current_bucket']
                        print(f"    PID: {pid}, {where}, "
                              f"User Objects: {status.get('bucket_objects_processed',0)}/{status.get('bucket_object_count',0)} ({pct_complete:0.1f}%), "
                              f"Rados Count: {status['rados_obj_count']}, QD: {status['queue_size']}, "
                              f"Rate: {status.get('objects_per_sec', 0):.1f} obj/s, Gap Count: {status['gap_count']}, "
                              f"Bucket Counter: {status['bucket_counter']}, Last Updated: {dt}")
                        host_processed += status['bucket_counter']
                        total_processed += status['bucket_counter']
                    print(f"  Host processed: {host_processed}")
                print(f"Total processed: {total_processed} of {self.total_bucket_count}")
            else:
                print("No active hosts.")

            if len(bucket_state):
                print("\nBucket State:")
                for bucket_name,data in bucket_state.items():
                    output_line = f"  {bucket_name}:: Object Count: ({data.get('bucket_objects_processed',0)}/{data.get('bucket_object_count',0)}), Rados Count: {data['rados_obj_count']}, "
                    if data.get('end_time',0):
                        dt = datetime.fromtimestamp(data['end_time']).strftime('%Y-%m-%d %H:%M:%S')
                        hum = self.seconds_to_human(data.get('total_time_secs',0))
                        scope = f" (prefix: '{data['match']}')" if data.get('match') else ""
                        rate = f" ({data['objects_per_sec']:.1f} obj/s)" if 'objects_per_sec' in data else ""
                        repeat = ""
                        if 'repeat_checked' in data:   # Scanned with --check-repeat
                            repeat = f", {data.get('repeat_count', 0)} repeated data"
                            if data.get('repeat_checks'):
                                repeat += " (" + ", ".join(f"{n} {k}" for k, n in sorted(data['repeat_checks'].items())) + ")"
                            repeat += f" of {data['repeat_checked']} checked"
                            if data.get('repeat_unchecked'):
                                repeat += f" ({data['repeat_unchecked']} unchecked)"
                        output_line += (f"Last Scan Completed: {dt} in {hum}{rate}, found {data.get('bucket_objects_with_gaps',0)} S3 / "
                                        f"{data.get('gap_count',0)} rados gaps{repeat}{scope}.")
                    elif data.get('start_time',0):
                        dt = datetime.fromtimestamp(data['start_time']).strftime('%Y-%m-%d %H:%M:%S')
                        state = "never completed, process not running"
                        if data.get('error'):
                            state = f"FAILED: {data['error']}"
                        if data['hostname'] in running_hosts and str(data['pid']) in running_hosts[data['hostname']]:
                            state = f"active on host {data['hostname']} (pid: {data['pid']})"
                        shards = data.get('index_shards')
                        if shards:
                            state = (f"index shards: {shards['done']}/{shards['total']} done, {shards['scanning']} scanning, "
                                     f"{shards['failed']} failed" + (f"; {state}" if data.get('error') else ""))
                        output_line += f"Scan Started: {dt} ({state})"
                    output_line += self.repeat_check_status(data, running_hosts)
                    print(output_line)
            else:
                print("  No bucket state available.")

    def repeat_check_status(self, data: Dict, running_hosts: Dict) -> str:
        """For -r: when a bucket was last checked for repeated data, and any check in progress or failed."""
        status = ""
        done = data.get("repeat_scan_time", 0)
        if done:
            status = f" Repeated data checked: {self.format_time(done)}."
        if data.get("repeat_error"):
            status += f" Repeated data check FAILED: {data['repeat_error']}."
        elif data.get("repeat_start_time", 0) > done and data.get("end_time", 0):
            # A repeated data check alone ( the gap scan's state is shown above )
            active = data.get("hostname") in running_hosts and str(data.get("pid")) in running_hosts[data["hostname"]]
            state = f"active on host {data['hostname']} (pid: {data['pid']})" if active else "never completed"
            status += f" Repeated data check started: {self.format_time(data['repeat_start_time'])} ({state})."
        return status

    def shard_run_progress(self, bucket_name: str, run_id: str) -> Optional[Dict]:
        """How far a bucket's index shard run is: shards done, scanning ( recently updated ), failed, of total."""
        run, shards = self.read_shard_run(bucket_name)
        if run is None or run["run_id"] != run_id:
            return None
        states = [shards.get(n, {}).get("state") for n in range(run["num_shards"])]
        return {"total": run["num_shards"], "done": states.count("done"), "scanning": states.count("running"),
                "failed": states.count("failed")}

    def seconds_to_human(self, secs: float) -> str:
        """
        Convert seconds to a human-readable time format: [Nd:]HH:MM:SS.mmm, or just
        "Nd" for a whole number of days (e.g. the default max age, "7d").

        The total is rounded to milliseconds once, before it is split up, so rounding
        can never produce a "60.000" seconds field.  Negative values are shown as 0.

        Args:
            secs (float): Number of seconds to convert

        Returns:
            str: Human-readable time string, e.g. "00:00:01.046" or "1d:01:01:01.500"
        """
        total_ms = max(0, int(round(float(secs) * 1000)))
        days, rem_ms = divmod(total_ms, 86400 * 1000)
        hours, rem_ms = divmod(rem_ms, 3600 * 1000)
        minutes, rem_ms = divmod(rem_ms, 60 * 1000)
        seconds, millis = divmod(rem_ms, 1000)

        clock = f"{hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}"
        if days:
            return f"{days}d" if rem_ms == 0 and hours == 0 and minutes == 0 and seconds == 0 else f"{days}d:{clock}"
        return clock
