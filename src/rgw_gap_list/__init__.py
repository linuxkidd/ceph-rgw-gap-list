"""
By: Michael J. Kidd (linuxkidd)
Last Revision: 2026-12-07
Version: 7.0

## Major version change log
v7.0: Index shard scans: '--per-shard [MIN_SHARDS]' scans buckets with at
        least MIN_SHARDS ( default 97 ) bucket index shards one index shard
        at a time, instead of with 'bucket radoslist', so one huge bucket is
        scanned by several threads and processes at once.  Smaller buckets
        are still scanned with 'bucket radoslist'.  Needs ceph-dencoder.
      - IndexShardLister lists a shard's RADOS objects as 'bucket radoslist'
        does: 'bi list --shard-id', each head's manifest decoded by
        ceph-dencoder, versions and OLHs, and the parts of incomplete
        multipart uploads.  DLO / SLO segments are not followed into other
        buckets, and a head that can't be read fails the shard rather than
        being left out
      - '--shard-jobs N' ( default 4 ): index shards scanned at once by one
        process; '-i' still limits the stats in flight across all of them
      - Processes share a bucket's run ( shard-state.<bucket> ): each shard is
        claimed with a lock of its own, and the bucket is finished by whoever
        finds every shard done.  After a failure only the failed shards are
        scanned again; a new run starts after the maximum age ( -a ) or when
        the bucket's index shard count, marker or '-m' prefix changes
      - '-r' shows a run's progress ( shards done / scanning / failed ), and
        the running processes' index shards
      - The per-shard scan's 'bi list --shard-id' asks for every entry ( see
        v6.2 ), and a shard listing that returns that many is an error
      - Exit status 1 ( see v6.2 ) also when an index shard this process
        scanned failed, even if another process finishes the bucket
      - Includes 6.1, 6.2, 6.2.1 and 6.2.2
v6.2.2: More object names that 'bucket radoslist' output was split wrongly
        for ( see v6.2 ): a name starting with a newline failed the bucket's
        scan, and a name holding a newline followed by the bucket's marker
        ( '<marker>_' ) was split into two RADOS object names, a false gap.
        Neither was checked for repeated data, so neither was repaired.  Where
        a record can be split more than one way, the splits of the records
        around it are now chosen together, the way their names fit their
        RADOS objects best: a head is named for its S3 object, and an S3
        object's RADOS objects are listed together ( 20.2.1 lists the tails of
        some objects before their head )
v6.2.1: '-g' and '-x' text output escapes a carriage return or newline in a
        name as '\\r' / '\\n', so each entry stays on one line ( '-j' output
        is unchanged: JSON escapes them already ).
v6.2: Fixes from testing 6.1:
      - The source search of '--source-search' / '--repair' listed only the
        first 1000 index entries: 'radosgw-admin bi list' stops at
        '--max-entries' ( default 1000 ) in Ceph releases where it limits the
        whole listing ( Ceph main; some downstream builds ), so a source
        further on was reported NOT FOUND.  Every 'bi list' now asks for all
        entries ( the most it takes is 2^31 - 1, so a bucket's index is listed
        one index shard at a time ), and a listing that returns that many is
        an error ( possibly incomplete ), not a source NOT FOUND
      - Object names holding 'þ' ( the field separator ), a newline or a
        carriage return were split wrongly from 'bucket radoslist': false
        gaps, a failed scan, and their repeated data missed.  The separator is
        now a 0xff byte ( never in UTF-8 ), the output is read as bytes, and a
        newline ends a name only where the next RADOS object name begins.
        Parts of incomplete multipart uploads, which 'bucket radoslist' lists
        without a name, are skipped instead of failing the scan
      - A source that is an intact null version was checked with the current
        version's layout ( 'object stat' without a version follows the OLH ),
        so it was not found when the two layouts differ.  'object stat' now
        names the version whose head is read ( '--object-version=null' for a
        plain head )
      - Exit status 1, not 0, when a bucket's scan failed, a stored result
        could not be verified ( -x ), a repeated data check or repair failed,
        a -l / -f file can't be read, a pool named with -p doesn't exist ( a
        missing default pool is still skipped with a warning ), or the cluster
        can't be reached.  An invalid command line still exits 2
v6.1: The gap scan and the repeated data check are scheduled on their own
        ( issue #20: '--check-repeat' skipped buckets gap scanned within the
        maximum age, so it checked nothing ).  A bucket's sync state records
        when it was last checked for repeated data ( repeat_scan_time ), and
        each check is due when it never completed, is older than '-a', covered
        a narrower '-m' prefix, or ( repeated data ) used another period.  A
        run makes only the checks due: a repeated data check alone keeps the
        stored gaps, and a gap scan alone keeps the stored repeated data and
        its checks ( which a plain rescan used to remove )
      - Sync state from earlier versions is upgraded in place, without a scan:
        a bucket last scanned with '--check-repeat' counts as checked then
      - Each scan run ends with the buckets scanned ( by checks made ) and
        skipped ( recently scanned, or being scanned elsewhere ); '-r' shows
        when each bucket was last checked for repeated data, and a failed check
v6.0: Repeated data ( issue #16 ) replaces the data check of 5.7 / 5.8,
        which was based on a misreading of the CopyObject bug.  The damaged
        copy keeps the source's size and ETag, but from
        rgw_get_obj_max_req_size bytes on the data of its head RADOS object
        repeats the first rgw_get_obj_max_req_size bytes ( reported on a
        20.2.1 build with rgw_max_chunk_size 16M and rgw_get_obj_max_req_size
        4M ).  The cause is DataProcessorFilter::handle_data ( rgw_op.h )
        ignoring bl_ofs: introduced by 81145b1a129, fixed by dfdbb84a19c.
        Affected upstream releases: 20.2.3, 20.2.4 ( fixed in 20.2.5 ) and
        21.0.0 ( fixed in 21.0.1 ); downstream builds may carry the backport.  It damages single-part objects of up to
        rgw_max_chunk_size.  A larger one is damaged only when the copy
        rewrites its data ( another placement rule, storage class or pool; a
        source head larger than the destination's rgw_max_chunk_size;
        encryption ), and then only its head: tails are never damaged.  Such
        objects have tails, so '--check-repeat' checks them too.
      - '--check-repeat' ( opt-in, it reads data ): while scanning, each
        single-part object whose head is larger than the period has 64 KiB read
        at 0 and at the period; only if those match is the head checked for
        the repeat, and the whole object hashed ( the tails only because the
        ETag covers them ) to compare its MD5 with its ETag.  Damaged objects are listed by '-g'
        and '-x' as REPEATED DATA, and counted by '-r' and '--promexport'
        ( rgw_gap_repeated_data_objects, rgw_gap_repeated_data_checks )
      - '--rgw_get_obj_max_req_size': the period, default 4M; the cluster's
        current value may be a workaround, not the one the copies were made with
      - '-x --source-search' / '-x --repair': a source is an object in the same
        bucket with the same ETag and size whose data matches the ETag ( a
        warning is logged when the bucket has none ); with '-x --repair' and a
        single '-b' bucket, '--source-bucket' searches one more bucket.  The
        repair writes the source's data over the damaged head ( version
        guarded ) and checks the object's MD5 against its ETag, always:
        '--verify-md5' is gone
      - Scan '--repair' needs '--check-repeat' ( and still
        '--yes-i-really-really-mean-it' )
      - Checks are stored in 'repeat-checks.<bucket>'.  Results and checks
        stored by 5.7 / 5.8 are ignored, and removed on the next rescan or '-d'
v5.8.1: False gap fixes:
      - The head of an object whose name starts with '_' is stored by RGW under
        the RADOS locator '<marker>_<name>'; it is now stat'd with it ( scan,
        '-x' ).  Without it the stat looked in the wrong placement group, and
        every such object was reported MISSING
      - 'bucket radoslist' ( seen with 19.2.1 ) lists RADOS objects RGW never
        creates: the head of each delete marker, and, for a versioned object
        whose name starts with '_', its OLH under the index's escaped name
        ( '<marker>___name' ).  Once confirmed ( the delete marker flag in the
        bucket index; the OLH found under its own name ), they are no longer
        recorded as gaps, and '-x' drops those recorded by earlier versions
      - The repairs use the locator too
      - rgw-gap-verify-versioned.sh: reads the object name from the RADOS
        object ( '-g' lists versions as 'name[instance]' ), and looks up a name
        starting with '_' by its escaped index name
v5.8: Checks and RADOS-level repairs built in ( replaced in 6.0 )
v5.7: A data check for the CopyObject bug ( replaced in 6.0 ).
      - Versioned buckets: an object's OLH is no longer counted as an object
        besides its versions ( '-r' showed e.g. 4/2 objects processed )
v5.6: Correctness, coordination and robustness fixes:
        - Recording a gap no longer re-serializes all pending results ( up to
          4mb ) to check their size, which slowed buckets with many gaps
        - Skipping a bucket no longer reads the whole process list: the bucket's
          own state decides, then the lock; the list is read only to name the
          holder of a busy lock
        - Stat results are handled as they complete, via aio callbacks, rather
          than waited on in submission order ( scan and '-x' verify )
        - Fixed a deadlock and lost gaps when an object had to be checked in
          more than one data pool; only ENOENT counts as a gap (other stat
          errors are retried, then mark the bucket scan FAILED)
        - Failed 'radosgw-admin' calls mark a bucket FAILED instead of clean
        - Gaps split across results objects are merged, not overwritten
        - Per-bucket exclusive RADOS locks: a bucket is never scanned twice
        - Startup lock serializes sync object setup / reset / deletion
        - Timer-based heartbeat (every 10s) replaces the every-10k-objects
          status update; status includes objects/s, stored per bucket too
        - Bucket list is streamed (flat memory use), no longer randomized;
          '-n' is accepted but ignored
        - Fixed FQDN hostnames, '-d' without sync objects, '--promexport'
          shard count and format, and time formatting in reports
        - '-N' short option for '--namespace'; empty / whitespace only '-b',
          '-e' and '-p' values mean the default
        - Legacy bucket names ( uppercase, underscores ) accepted in -b / -l /
          -e / -f; invalid names are reported instead of silently dropped
        - Growing the shard count moves bucket scan state to the new shards
          instead of discarding it ( which forced a full rescan )
        - Results objects are deleted by the header's count ( not stopping at
          a missing one ); '-d' removes every results object in the namespace
        - Without --ceph_client_keyring, librados finds the keyring for the
          client name instead of always using the admin keyring path
        - Keyring precheck: a missing keyring, or one without the client's key,
          exits immediately with a clear message instead of retrying until the
          300 s connection timeout
        - '--promexport': HELP text for every metric, and
          rgw_gap_scan_active_processes
v5.3: Add client name/keyring support
v5.2: Added prometheus exporter
v5: Now multi-threaded ( separate submit / process threads )
v4: Now storing results in RADOS
v3: Now using async io
v2: Now in Python, performing RADOS stat on the backing objects
v1: Initial shell script, has performance limitations due to long running
    listing processes.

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
  rgw_get_obj_max_req_size bytes ( see v6.0 ) are listed by '-g' / '-x' as
  "s3://<bucket>/<object> REPEATED DATA <head> <size> period <period>";
  confirm them, find an intact source and plan their repair with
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

VERSION = "7.0"
