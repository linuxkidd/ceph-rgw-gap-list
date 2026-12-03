:orphan:

=============================================================================
 rgw-gap-list -- List bucket entries with missing RADOS backing objects
=============================================================================

.. program:: rgw-gap-list

Synopsis
========

| **rgw-gap-list**

Description
===========

:program:`rgw-gap-list` tool is designed to identify gaps in Ceph 
RADOS Gateway (RGW) bucket data, perform consistency checks across buckets, 
and generate reports on bucket scrub meta‐data. It supports multi-run / 
multi-host environments for large-scale deployments.

This tool helps maintain data integrity in Ceph RGW systems by detecting 
missing or inconsistent objects across buckets. It can operate on all buckets 
or specific buckets, with options to exclude certain buckets from processing.

The head of an object whose name starts with ``_`` is stat'd with its RADOS
locator (``<marker>_<name>``).  RADOS objects that ``bucket radoslist`` lists
but RGW never creates (the head of a delete marker; for a versioned object
whose name starts with ``_``, its OLH under the index's escaped name) are not
recorded as gaps once confirmed, and ``-x`` drops any that earlier versions
recorded.

Options
=======
.. option:: -h, --help

   Show help message and exit.

.. option:: -a MAXAGE, --maxage MAXAGE

   Maximum age (in seconds) of last scan before rescan occurs. Default 7 days.

.. option:: -b BUCKETLIST, --bucketlist BUCKETLIST

   Optional: Bucket(s) to operate on, default is all buckets, quoted space 
   separated list is supported. Supercedes -l. Listed buckets still use the
   synchronized state: buckets scanned within MAXAGE are skipped (use
   ``-a 1`` to force a rescan). Invalid bucket names in -b, -l, -e and -f
   are reported on stderr and skipped; legacy names with uppercase letters or
   underscores are accepted.

.. option:: -e EXCLUDELIST, --excludelist EXCLUDELIST

   Optional: Bucket(s) to skip, default is process all buckets, quoted space 
   separated list is supported. Supercedes -f.

.. option:: -f EXCLUDEFILE, --excludefile EXCLUDEFILE

   Optional: File with list of bucket(s) to skip, should be one bucket name
   per line.

.. option:: -c CONF, --conf CONF

   Ceph conf file to use, default '/etc/ceph/ceph.conf'.

.. option:: --ceph_client_name CLIENT_NAME

   Ceph Client Name to use, default 'client.admin'.

.. option:: --ceph_client_keyring CLIENT_KEYRING

   Ceph Client Keyring file to use. Default: librados' search path for the
   client name, e.g. '/etc/ceph/ceph.client.admin.keyring' for client.admin.
   If no keyring holding the client's key is found, rgw-gap-list exits
   immediately, listing the paths searched.

.. option:: -d, --delete

   Remove all sync, results and leftover lock objects, then Exit. Used to
   clear all synchronized bucket status data and gap results. Refused while
   other processes are active.

.. option:: -g, --gaps

   Dump the gap and short head results from RADOS object contents. All other
   options are ignore ( except -j ).  Short heads are listed as
   ``s3://<bucket>/<object> SHORT HEAD <head> <size> < <tail> <size>``.

.. option:: -i INFLIGHT, --inflight INFLIGHT

   Maximum number of in-flight ops to allow without a response. With -x,
   the number of objects being verified, each with one stat per data pool.
   Default: 15000.

.. option:: -l LISTFILE, --listfile LISTFILE

   Optional: Bucket list file, should be one bucket name per line.

.. option:: -m MATCH, --match MATCH

   Specify a prefix match for the object names. Only objects matching this 
   prefix will be checked for gaps.

.. option:: -N NAMESPACE, --namespace NAMESPACE

   What namespace to use for sync / results objects. Default: rgw-gap-list.

.. option:: -p POOL, --pool POOL

   Bucket Data Pool(s) as a quoted space separated list, default 
   'default.rgw.buckets.data default.rgw.buckets.non-ec'. An empty value
   means the default.

.. option:: --promexport

   Prometheus Export: gap counts per bucket and kind, short heads per bucket
   ( ``rgw_gap_short_head_objects`` ) and the outcomes of their last check
   ( ``rgw_gap_short_head_checks`` ), bucket scan states, last
   completion time, and active hosts / processes.  All other processing and
   output options are ignored if this flag is specified.

.. option:: -s SYNCPOOL, --syncpool SYNCPOOL

   Synchronization / Queuing pool for the script to use, 
   default 'default.rgw.buckets.index'.

.. option:: -r, --report

   Generate bucket scrub metadata report: each running process with its
   progress, queue depth and current rate (objects/s over the last status
   interval), and each bucket's state. Completed buckets show the scan
   duration and whole-bucket rate; buckets whose scan could not be completed
   reliably are shown as FAILED with the reason, and are rescanned on the
   next run.

.. option:: -j, --json

   Use JSON format for bucket scrub metadata report. Only considered with -g,
   -r and -x.

.. option:: -v, --verbosity

   Optional: Verbosity level, multiple -v's are supported for higher 
   verbosity, example: -vvv.

.. option:: -x, --verify

   Used to verify the results from a prior run. Objects that now exist are
   dropped from the output; objects that could not be checked (RADOS errors
   other than "not found") stay listed and are counted in a warning
   (``verify_errors`` in JSON output).  Short heads are stat'd again: those now
   complete or gone are dropped ( ``short_heads_fixed`` in JSON output ).

.. option:: --source-search

   With -x: confirm each short head against the RGW manifest, search the
   bucket holding its tails for an intact source, and plan its repair.  A dry
   run: nothing is written.  Each tail bucket is listed once
   ( ``bucket radoslist`` ).  See `Short heads`_.

.. option:: --repair

   With -x: as --source-search, then repair the READY short heads at the RADOS
   level ( see `Short heads`_ ).  While scanning: repair the short heads the
   scan finds, on a separate thread; this also requires
   --yes-i-really-really-mean-it.

.. option:: --verify-md5

   With --repair: read whole objects from RADOS and check their MD5 against the
   ETag, the source before writing and the repaired object after
   ( single-part, uncompressed, unencrypted objects ).

.. option:: --yes-i-really-really-mean-it

   Confirm --repair while scanning: short heads are repaired without review.

Short heads
===========

With ``rgw_max_chunk_size`` larger than ``rgw_get_obj_max_req_size``, an S3
CopyObject ( or rename ) of a single-part object copies only the first
``rgw_get_obj_max_req_size`` bytes of the head RADOS object, while the tail
RADOS objects are shared with the source and keep their full size.  During the
scan, a single-part object whose head is smaller than its largest tail is
recorded as a short head ( assuming ``rgw_obj_stripe_size`` equals
``rgw_max_chunk_size`` ).  The check uses the sizes from the scan's own stats.
This bug is present only in some Ceph versions: check the RGW version the
cluster runs, and has run in the past, against the Ceph release notes and
tracker.  On unaffected versions the check simply finds no short heads, unless
the same damage came from another cause.

Objects with a missing or failed stat are counted as unchecked ( ``-r`` ).
Each version in a versioned bucket is checked on its own, and is reported as
``<object>[<version id>]``.

Confirm them against the RGW manifest, find an intact source and plan their
repair ( a dry run ) with ``-x --source-search``; repair them with
``-x --repair``::

         $ rgw-gap-list -x --source-search
         $ rgw-gap-list -x --repair --verify-md5

A copy's head holds the same stored bytes as its source's head, so a short
head with an INTACT source ( another object sharing its tails, with a complete
head ) is repaired by writing the first ``expected_head_size`` bytes of the
source's head over the damaged head's data.  The head's xattrs ( manifest,
ETag, ACL, metadata ) are kept; the tails, their refcounts and the bucket index
are not touched.  A short head is NOT REPAIRABLE when no intact source has the
same data ( ETag, size and manifest layout ), when its manifest itself records
the short head size ( re-copy the object through RGW ), or when it is
encrypted.  Before writing, the damaged head is read again and must be
unchanged; the write is guarded by the head's RADOS object version, so an
object RGW rewrites meanwhile is never overwritten ( FAILED ), and the head is
read back afterwards ( REPAIRED ).  Each repair is logged at WARNING.  In a
multisite configuration a RADOS write is not logged for sync: check each zone
on its own.

Each check is printed under its short head and stored with the bucket's
results: ``-g`` shows the last check of each short head, and ``-r`` and
``--promexport`` count their outcomes.  The stored checks are removed when the
bucket is rescanned, and by ``-d``.

A scan can repair what it finds, without review::

         $ rgw-gap-list --repair --yes-i-really-really-mean-it

When a bucket's scan ends, its short heads are handed to a separate thread,
which checks and repairs them while the scan moves on; the process waits for
it at the end.  A process stopped by a signal leaves the queued buckets
unchecked: run ``-x --repair`` for them.

Multi-process operation
=======================

Any number of instances may run at once, on one or several hosts, as long as
they use the same sync pool and namespace. Coordination happens through
objects in the sync namespace:

- Each bucket is claimed with an exclusive RADOS lock (``lock.<bucket>``)
  before it is scanned, so a bucket is never scanned by two processes. Locks
  are renewed every 10 seconds and expire after 120 seconds if their holder
  dies.
- Creating, resizing and deleting the sync objects is serialized by a startup
  lock (``sync-init``), so instances started at the same moment do not race.
- Every 10 seconds while scanning, each process refreshes its status (used by
  ``-r``) and, with ``-vv``, logs a status line including its objects/s rate.
  A process that has not refreshed its status for 120 seconds is considered
  dead.

When scanning all buckets, the bucket list is streamed from
``radosgw-admin bucket list`` (twice: once to count, once to process), so
memory use does not grow with the number of buckets.

Examples
========

Check all buckets with default settings::

         $ rgw-gap-list

Check specific buckets with verbosity::

         $ rgw-gap-list -b "bucket1 bucket2" -v -v

Exclude certain buckets from processing::

         $ rgw-gap-list -e "bucket3 bucket4"

Force a rescan of specific buckets scanned recently::

         $ rgw-gap-list -b "bucket1 bucket2" -a 1

Generate a JSON report for all buckets::

         $ rgw-gap-list -r -j

Check gaps in RADOS object contents::

         $ rgw-gap-list -g

Clear all synchronized bucket status data::

         $ rgw-gap-list -d

Availability
============

:program:`rgw-gap-list` is part of Ceph, a massively scalable, open-source,
distributed storage system.  Please refer to the Ceph documentation at
https://docs.ceph.com for more information.


See also
========

:doc:`radosgw-admin <radosgw-admin>`\(8)
:doc:`rgw-orphan-list <rgw-orphan-list>`\(8)
