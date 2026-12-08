"""
By: Michael J. Kidd (linuxkidd)
Last Revision: 2026-12-08
Version: 8.0

Change log: CHANGELOG.md

Performs a Rados Gateway Gap analysis

Over the years, there have been a couple of bugs which resulted in backing
user data being deleted for Ceph RGW S3 objects.  It's rare, but has happend.

There is a shell script tool available ( that I also wrote ) but it has a few
drawbacks:
- It must wait for a full `radosgw-admin bucket radoslist` to complete
- It must wait for a full `rados ls` on the bucket data pool to complete
- Then it compares the listings looking for gaps in `rados ls`
- It's prone to false positives which can be tedious for mere mortals to
  verify.

-- This can take a LONG time on large clusters, and it doesn't generate any
   usable output until both lists are complete and the comparison begins.

This python version attempts to address these shortcoming in the following way:
1. It runs on a per-bucket basis and generates usable output for each bucket
   along the way.
2. This script maintains state synchronization using dedicated objects in the
   bucket index pool in the 'rgw-gap-list' namespace (by default).
3. Since the state is synchronized via Ceph RADOS... multiple instances can be
   running in parallel, even across different hosts!
4. This script can also be ran with the '-r' option to generate a report of
   current running hosts, and state per bucket.
5. This script can verify its own results by passing the '-x' flag.

Usage can be had by passing '--help' to the script.

## Tips:
- I recommend using '-vv' the first time ( or any time ) to see what is going
  on.
- Get a report of current host activity and bucket scan states by passing '-r'
- You can force a rescan by passing '-a #' with a value in seconds to consider
  the prior scan stale ( after the # seconds value ) - use 1 to force rescan
  everything.
- You can wipe out the synchronized state data by passing '-d'
- Bucket constraints ( -b or -l ) still use the synchronized state: buckets
  scanned within the max age ( -a ) are skipped, so use '-a 1' to force a
  rescan of the listed buckets.
- The bucket data pool(s) and the sync state pool can be overridden with '-p'
  and '-s', respectively.
  -- NOTE -- If you don't use the same pools on all instances of this script,
  the synchronized state will not work.
- You can verify the RADOS stored results with the '-x' parameter.
- You can limit the objects to only those matching a given prefix using the
  '-m' parameter.
- The '-g', '-r' and '-x' parameters support json output by adding '-j' flag.
- With '--check-repeat', objects whose data repeats its first
  rgw_get_obj_max_req_size bytes ( see docs/repeated-data.md ) are listed by
  '-g' / '-x' as "s3://<bucket>/<object> REPEATED DATA <head> <size> period
  <period>"; confirm them, find an intact source and plan their repair with
  '-x --source-search', and repair them with '-x --repair' ( see
  docs/repeated-data-repair.md ).
- A bucket whose scan could not be completed reliably ( radosgw-admin failure,
  persistent RADOS stat errors ) is reported as FAILED by '-r' and is rescanned
  on the next run.
- While scanning, each process logs ( with '-vv' ) and publishes its status
  every 10 seconds, including the objects/s rate over that interval; '-r'
  shows it for running processes, and the whole-bucket rate for completed ones.

## Bucket claiming:
- Each bucket is claimed with an exclusive RADOS lock on 'lock.<bucket>' in the
  sync namespace before it is scanned, so only one instance can scan a bucket
  at a time.  The lock is renewed by the heartbeat and expires after 120s if
  the holder dies; '-d' removes any lock objects left by crashed instances.
- Creating, resizing and deleting the sync objects is serialized by a startup
  lock ('sync-init'), so instances started at the same moment don't race.

Enjoy!
"""

VERSION = "8.0"
