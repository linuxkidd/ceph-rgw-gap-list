"""
rgw-gap-list's scanner, reports and command line ( see the package docstring ).
"""

import argparse
import logging
import os
import shutil
import signal
import sys
from typing import List

from .ceph.connection import CephClusterConnection
from .ceph.names import BUCKET_NAME_RE
from .checks.repeat.checker import RepeatChecker
from .checks.repeat.repairer import RepeatedDataRepairer
from .scan.scanner import CephGapScanner
from .util import LOG_LEVELS, logger, parse_size, signal_handler


DEFAULT_POOLS = 'default.rgw.buckets.data default.rgw.buckets.non-ec'


# Index shard scanning ( --per-shard ): list a bucket's RADOS objects one bucket index
# shard at a time, instead of 'bucket radoslist', so several threads and processes can
# scan one huge bucket at once.  IndexShardLister collects a shard's RADOS objects;
# IndexShardScan checks them; CephGapScanner.process_bucket_shards coordinates.


# Repeated data ( issue #16 ): detection ( RepeatChecker ), confirmation, source search
# and RADOS-level repair ( RepeatedDataRepairer )


def main() -> int:
    """
    Main entry point for the rgw-gap-list tool.

    This script performs gap analysis on Ceph RGW S3 buckets by stat'ing
    all RADOS objects which are referenced by bucket index entries to
    identify missing objects.

    The script supports various modes of operation:
    - Gap detection and process state reporting
    - Result reporting and verification

    Command line arguments control the behavior of the gap scanner, including
    which buckets to process, how to filter results, and where to store synchronization
    data.
    """

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    parser = argparse.ArgumentParser(description="Multi-run / Multi-host capable rgw-gap-list tool")
    parser.add_argument("-a", "--maxage",  default = 7*86400, type=int,
                        help="Maximum age (in seconds) of a bucket's last gap scan ( and with --check-repeat, of its last "
                             "repeated data check ) before it is made again.  Default 7 days.")
    parser.add_argument("-b", "--bucketlist",  default = '', help="Optional: Bucket(s) to operate on, default is all buckets, quoted space separated list is supported. Supercedes -l.")
    parser.add_argument("-e", "--excludelist",  default = '', help="Optional: Bucket(s) to skip, default is process all buckets, quoted space separated list is supported. Supercedes -f.")
    parser.add_argument("-f", "--excludefile", default = '', help="Optional: File with list of bucket(s) to skip, should be one bucket name per line.")
    parser.add_argument("-c", "--conf", default = '/etc/ceph/ceph.conf', help="Ceph conf file to use, default '/etc/ceph/ceph.conf'")
    parser.add_argument("--ceph_client_name", default = 'client.admin', help="Ceph client name to use, default 'client.admin'")
    parser.add_argument("--ceph_client_keyring", default = None,
                        help="Ceph client keyring to use.  Default: librados' search path for the client name, "
                             "e.g. '/etc/ceph/ceph.client.admin.keyring' for client.admin")
    parser.add_argument("-d", "--delete",  default = False, action="store_true",
                        help="Remove all sync, results and leftover lock objects, then Exit. Used to clear all synchronized "
                             "bucket status data and gap results.  Refused while other processes are active.")
    parser.add_argument("-g", "--gaps",  default = False, action="store_true", help="Dump the gap and repeated data results from RADOS object contents.  All other options are ignore ( except -j )")
    parser.add_argument("-i", "--inflight",  default = 15000, type=int,
                        help="Maximum number of in-flight ops to allow without a response.  With -x, the number of "
                             "objects being verified, each with one stat per data pool.  Default: 15000")
    parser.add_argument("-l", "--listfile", default = '', help="Optional: Bucket list file, should be one bucket name per line.")
    parser.add_argument("-m", "--match", default = '', help="Specify a prefix match for the object names.  Only objects matching this prefix will be checked for gaps.")
    # Deprecated no-op: buckets are no longer randomized.  Still accepted so existing
    # command lines (e.g. OPTS in /etc/default/rgw-gap-list) keep working.
    parser.add_argument("-n", "--norandom", default = False, action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("-N", "--namespace", default = 'rgw-gap-list', help="What namespace to use for sync / results objects. Default: rgw-gap-list")
    parser.add_argument("-p", "--pool", default = None,
                        help=f"Bucket Data Pool(s), default '{DEFAULT_POOLS}', quoted space separated list is supported.  "
                             "An empty value means the default.  Each pool named must exist; a missing default pool is "
                             "skipped with a warning.")
    parser.add_argument("--promexport",  default = False, action="store_true", help="Prometheus Export.  All other processing and output options are ignored if this flag is specified.")
    parser.add_argument("-s", "--syncpool", default = 'default.rgw.buckets.index', help="Synchronization / Queuing pool for the script to use, default 'default.rgw.buckets.index'.")
    parser.add_argument("-r", "--report",  default = False, action="store_true", help="Generate bucket scrub metadata report.")
    parser.add_argument("-j", "--json",  default = False, action="store_true", help="Use JSON format for bucket scrub metadata report. Only considered with -g, -r and -x")
    parser.add_argument("-v", "--verbosity", default = 0, action="count", help="Optional: Verbosity level, multiple -v's are supported for higher verbosity, example: -vvv")
    parser.add_argument("-x", "--verify", default = False, action="store_true", help="Used to verify the results from a prior run: missing objects are stat'd again, and repeated data re-checked.")
    parser.add_argument("--check-repeat", default = False, action="store_true",
                        help="While scanning, also check the data of each single-part object whose head is larger than the repeat "
                             "period, for the CopyObject damage of issue #16: data repeating its first period bytes, not matching "
                             "its ETag.  Reads 64 KiB twice per such object, and only when those match the head and any "
                             "tails ( the tails for the MD5: only the head is damaged )")
    parser.add_argument("--rgw_get_obj_max_req_size", default = None, type=parse_size, metavar="SIZE",
                        help="With --check-repeat: the repeat period, the rgw_get_obj_max_req_size the damaged copies were made with "
                             "( K / M / G suffixes accepted ).  Default 4M.  Give it explicitly if the cluster's value was changed, "
                             "e.g. as a workaround: the damage follows the value at the time of the copy")
    parser.add_argument("--source-search", default = False, action="store_true",
                        help="With -x: confirm each repeated data object against its manifest and ETag, search its bucket for an "
                             "intact source ( the same ETag and size, its data matching the ETag ) and plan its repair ( dry run: "
                             "nothing is written ).  One 'bi list' per bucket")
    parser.add_argument("--repair", default = False, action="store_true",
                        help="Repair repeated data at the RADOS level: as --source-search, then write an intact source's data over "
                             "the damaged head's data, and check the object's MD5 against its ETag.  With -x, repairs the stored "
                             "results; while scanning ( requires --check-repeat and --yes-i-really-really-mean-it ), repairs what "
                             "the scan finds, on a separate thread")
    parser.add_argument("--source-bucket", default = None, metavar="BUCKET",
                        help="With -x --repair and a single bucket in -b: also search this bucket for sources ( e.g. the bucket "
                             "the damaged objects were copied from )")
    parser.add_argument("--yes-i-really-really-mean-it", default = False, action="store_true",
                        help="Confirm --repair while scanning: repeated data is repaired without review")
    parser.add_argument("--per-shard", default = None, nargs="?", const=97, type=int, metavar="MIN_SHARDS",
                        help="Scan buckets with at least MIN_SHARDS ( default 97 ) bucket index shards one index shard at "
                             "a time, instead of with 'bucket radoslist': several threads and processes scan one bucket at "
                             "once.  Needs ceph-dencoder.")
    parser.add_argument("--shard-jobs", default = 4, type=int, metavar="N",
                        help="With --per-shard, index shards scanned at once by this process.  Default 4.")
    args = parser.parse_args()

    scanning = not (args.promexport or args.gaps or args.report or args.delete or args.verify)
    if args.promexport or args.gaps or args.report or args.delete:
        if args.source_search or args.repair:
            parser.error("--source-search and --repair are used with -x ( or --repair with a scan ), not with -g, -r, -d or --promexport")
    if args.check_repeat and not scanning:
        parser.error("--check-repeat is a scan option ( -x re-checks the stored results with their own period )")
    if args.rgw_get_obj_max_req_size is not None and not args.check_repeat:
        parser.error("--rgw_get_obj_max_req_size is only used with --check-repeat")
    if args.source_search and not args.verify:
        parser.error("--source-search is used with -x ( a scan with --repair always searches )")
    if args.repair and scanning and not args.check_repeat:
        parser.error("--repair while scanning repairs what --check-repeat finds: add --check-repeat")
    if args.repair and scanning and not args.yes_i_really_really_mean_it:
        parser.error("--repair while scanning writes to S3 objects' data without review.  Review first with "
                     "'-x --source-search', repair with '-x --repair', or add --yes-i-really-really-mean-it")
    if args.per_shard is not None:
        if not scanning:
            parser.error("--per-shard is a scan option")
        if args.per_shard < 1:
            parser.error("--per-shard MIN_SHARDS must be at least 1")
        if shutil.which("ceph-dencoder") is None:
            parser.error("--per-shard needs ceph-dencoder ( package ceph-base or ceph-common ), to decode RGW manifests")
    if args.shard_jobs < 1:
        parser.error("--shard-jobs must be at least 1")
    if args.shard_jobs != 4 and args.per_shard is None:
        parser.error("--shard-jobs is used with --per-shard")
    if args.source_bucket is not None:
        if not (args.verify and args.repair):
            parser.error("--source-bucket is only used with -x --repair")
        if len(args.bucketlist.split()) != 1:
            parser.error("--source-bucket needs exactly one bucket in -b: the bucket whose objects are repaired")
        if not BUCKET_NAME_RE.match(args.source_bucket):
            parser.error(f"invalid bucket name {args.source_bucket!r} for --source-bucket")

    debug_level = min([len(LOG_LEVELS)-1,args.verbosity])

    logging.basicConfig(
        level=LOG_LEVELS[debug_level],
        format=f'%(asctime)s {os.getpid()}.{os.uname().nodename} %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler()
        ]
    )

    bucket_list = []
    exclude_bucket_list = []
    def parse_bucket_names(names: List[str], source: str) -> List[str]:
        """
        Validate bucket names from an option or file, warning about each invalid one.
        Empty entries ( e.g. blank lines ) are skipped silently.
        """
        valid = []
        for name in names:
            if not name:
                continue
            if BUCKET_NAME_RE.match(name):
                valid.append(name)
            else:
                # Printed rather than logged: it is feedback on the user's own input and
                # must be visible at the default verbosity (which only logs CRITICAL).
                print(f"WARNING: Ignoring invalid bucket name {name!r} from {source}", file=sys.stderr)
        if not valid:
            logger.critical("%s did not contain any valid bucket names.  Please confirm proper bucket names are present.", source)
            sys.exit(1)
        return valid

    def read_names(path: str, option: str) -> List[str]:
        """The lines of a bucket list file, or exit 1 if it can't be read."""
        try:
            with open(path, encoding="utf-8") as names:
                return [line.strip() for line in names]
        except (OSError, UnicodeDecodeError) as e:
            logger.critical("Unable to read the bucket file %s ( %s ): %s.  Exiting.", path, option, e)
            sys.exit(1)

    if args.excludelist.strip():
        exclude_bucket_list = parse_bucket_names(args.excludelist.split(), "the exclude bucket list (-e)")
    elif args.excludefile:
        exclude_bucket_list = parse_bucket_names(read_names(args.excludefile, "-f"), f"the exclude bucket file {args.excludefile}")

    if args.bucketlist.strip():
        bucket_list = parse_bucket_names(args.bucketlist.split(), "the bucket list (-b)")
    elif args.listfile:
        bucket_list = parse_bucket_names(read_names(args.listfile, "-l"), f"the bucket list file {args.listfile}")

    with CephClusterConnection(
            ceph_conf=args.conf,
            client_name=args.ceph_client_name,
            client_keyring=args.ceph_client_keyring,
            pool_names=((args.pool or "").strip() or DEFAULT_POOLS).split(),  # Empty value = default
            sync_pool=args.syncpool,
            namespace=args.namespace,
            pools_required=bool((args.pool or "").strip())
            ) as ceph:
        with CephGapScanner(ceph) as scanner:
            scanner.max_inflight = max(args.inflight,1)
            scanner.match = args.match
            scanner.max_age = max(0,int(args.maxage))
            scanner.json = args.json
            scanner.per_shard_min = args.per_shard
            scanner.shard_jobs = args.shard_jobs
            repairer = None
            if args.repair or args.source_search:
                repairer = RepeatedDataRepairer(ceph, repair=args.repair, source_bucket=args.source_bucket)
                scanner.repairer = repairer
            if args.check_repeat:
                scanner.repeat_checker = RepeatChecker(ceph, args.rgw_get_obj_max_req_size or 4 << 20)
            try:
                if args.promexport:
                    scanner.prometheus_exporter()
                elif args.gaps:
                    scanner.generate_gap_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list)
                elif args.report:
                    scanner.generate_report()
                elif args.delete:
                    with scanner.startup_lock():
                        scanner.delete_gap_objects()
                        scanner.delete_sync_objects()
                elif args.verify:
                    scanner.generate_gap_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list, verify=True)
                else:
                    if repairer is not None:
                        logger.warning("Repeated data found will be repaired ( --repair --yes-i-really-really-mean-it )")
                        scanner.start_repairs(repairer)
                    scanner.process_list(bucket_list = bucket_list, exclude_bucket_list = exclude_bucket_list)
                    # Only after a normal finish: a signal or error exits without waiting
                    # ( a repair's write is a single atomic RADOS op )
                    scanner.finish_repairs()
                    scanner.report_repairs()
            except BrokenPipeError:
                # Redirect stdout to /dev/null to avoid a second BrokenPipeError at exit
                devnull = os.open(os.devnull, os.O_WRONLY)
                os.dup2(devnull, sys.stdout.fileno())
            finally:
                if repairer is not None:
                    repairer.close()
                if scanner.repeat_checker is not None:
                    scanner.repeat_checker.close()
            return scanner.exit_status()


if __name__ == "__main__":
    sys.exit(main())
