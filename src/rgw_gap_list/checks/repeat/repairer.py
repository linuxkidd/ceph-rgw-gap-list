"""
Confirming and repairing repeated data: the source search and the RADOS level repair.
"""

import hashlib
import json
import re
import subprocess
from collections import defaultdict
from typing import List, Dict, Optional, Tuple
import rados

from ...ceph.connection import CephClusterConnection
from ...ceph.names import head_locator, is_head_object, split_object_key
from ...ceph.radosgw_admin import BI_LIST_LIMIT, bi_list_max_entries, iter_json_array
from .checker import RepeatChecker
from ...util import logger


def data_layout(stat: Dict) -> Dict:
    """What 'object stat' says about where an object's data is."""
    manifest = stat.get("manifest", {})
    attrs = stat.get("attrs", {})
    etag = str(stat.get("etag", "")).strip('"')
    layout = {"obj_size": int(manifest.get("obj_size", stat.get("size", 0))),
              "head_size": int(manifest.get("head_size", 0)),
              "max_head_size": int(manifest.get("max_head_size", 0)),
              "prefix": manifest.get("prefix", ""),
              "rules": [rule.get("val", {}) for rule in manifest.get("rules", [])],
              "tail_instance": manifest.get("tail_instance", ""),
              "tail_marker": manifest.get("tail_placement", {}).get("bucket", {}).get("marker", ""),
              "etag": etag,
              "compressed": "user.rgw.compression" in attrs,
              "encrypted": any(k.startswith("user.rgw.crypt") for k in attrs)}
    layout["multipart"] = any(rule.get("start_part_num", 0) for rule in layout["rules"])
    layout["md5_checkable"] = (bool(re.fullmatch(r"[0-9a-f]{32}", etag)) and not layout["compressed"]
                               and not layout["encrypted"] and not layout["multipart"])
    return layout


class RepeatedDataRepairer:
    """
    Confirms repeated data against the object's manifest and ETag, searches for an
    intact source, and plans or applies a RADOS-level repair.

    The damaged copy shares nothing with its source ( no tails ), so the only link
    is the data itself: a source is an object with the same ETag and size, found by
    listing the bucket index ( one 'bi list' per bucket and batch ), and proven
    intact by the MD5 of its data matching that ETag.  The object's own bucket is
    searched, and with --source-bucket ( -x --repair of a single bucket ) one more.
    A copy made onto itself has no source.

    A repair writes the source's first head_size bytes over the damaged head's data.
    Its xattrs ( manifest, ETag, ACL, metadata ), any tails and the bucket index are
    not touched.  The write is guarded by the head's RADOS object version, so an
    object RGW rewrites meanwhile is never overwritten, and the repaired object's
    MD5 is checked against its ETag.

    Uses its own data pool ioctxs: the version check relies on the ioctx's "last
    version read", which a concurrent scan on a shared ioctx would change.  The head
    of an object whose name starts with '_' is stored under a RADOS locator ( see
    ceph.names.head_locator ), which is ioctx-wide state, and a source and its
    copy can share an ioctx, so every op sets it first ( "" for none ); the
    repairer's ioctxs are only used by the thread running it.
    """

    def __init__(self, ceph: CephClusterConnection, repair: bool = False, source_bucket: Optional[str] = None) -> None:
        self.ioctxs = ceph.open_data_ioctxs()
        self.apply = repair
        self.source_bucket = source_bucket
        self.stats: Dict[str, Optional[Dict]] = {}   # 'bucket stats' by bucket ( None: failed )
        self.layouts: Dict[Tuple[str, str], Dict] = {}   # ( bucket, head object ) -> data layout

    def close(self) -> None:
        """Close the repairer's own ioctxs."""
        for ioctx in self.ioctxs:
            try:
                ioctx.close()
            except Exception:  # pylint: disable=broad-exception-caught  # best effort
                pass
        self.ioctxs = []

    def process(self, items: List[Tuple[str, str, Dict]]) -> List[Dict]:
        """
        Confirm, search the sources of and plan ( or, with repair, apply ) the repair
        of a batch of repeated data objects.

        Args:
            items: ( bucket, object name as recorded, repeated_data entry ) for each object

        Returns:
            List[Dict]: One result record per object
        """
        records = [self.confirm(bucket, name, repeated) for bucket, name, repeated in items]
        self.find_sources(records)
        self.plan_repairs(records)
        if self.apply:
            for rec in records:
                if rec.get("repair", {}).get("status") == "READY":
                    self.repair(rec)
                    if rec["repair"]["status"] == "REPAIRED":
                        logger.warning("Repaired repeated data of s3://%s/%s: wrote %i bytes of %s ( %s ) to %s",
                                       rec["bucket"], rec["object"], rec["repair"]["bytes"], rec["repair"]["source_head"],
                                       rec["repair"]["source"], rec["repair"]["dest_head"])
                    else:
                        logger.error("Repair of the repeated data of s3://%s/%s failed: %s", rec["bucket"], rec["object"],
                                     rec["repair"].get("detail"))
        return records

    @staticmethod
    def name_and_version(head_object: str, object_name: str, bucket_marker: str) -> Tuple[str, Optional[str]]:
        """
        The S3 name and version of the object whose head is head_object, listed by
        'bucket radoslist' as object_name: 'name[instance]' is a version, unless the
        head shows the brackets are part of the name.
        """
        name, instance = split_object_key(object_name)
        if instance is None or not is_head_object(head_object, object_name, bucket_marker) \
                or head_object == f"{bucket_marker}_{'_' + object_name if object_name.startswith('_') else object_name}":
            return object_name, None
        return name, instance

    @staticmethod
    def radosgw_admin(args: List[str]) -> Tuple[Optional[Dict], str]:
        """Run radosgw-admin, returning ( parsed JSON output or None, error text )."""
        proc = subprocess.run(["radosgw-admin"] + args, capture_output=True, check=False)
        if proc.returncode != 0:
            last = (proc.stderr.decode('utf-8', 'replace').strip().splitlines() or [''])[-1]
            return None, f"radosgw-admin {' '.join(args)} exited with code {proc.returncode}: {last}"
        try:
            return json.loads(proc.stdout.decode("utf-8", "surrogateescape")), ""
        except json.JSONDecodeError as e:
            return None, f"radosgw-admin {' '.join(args)} output is not valid JSON: {e}"

    @staticmethod
    def located(ioctx: rados.Ioctx, locator: str) -> rados.Ioctx:
        """The ioctx, with its locator set for the next op ( "" for none )."""
        ioctx.set_locator_key(locator)
        return ioctx

    def locate(self, rados_object: str, locator: str = "") -> Optional[rados.Ioctx]:
        """The data pool ioctx holding an object, or None.  Set the locator again before each op on it."""
        return RepeatChecker.locate(self.ioctxs, rados_object, locator)[0]

    def stat(self, rados_object: str, locator: str = "") -> Tuple[str, int]:
        """( "found", size ), ( "missing", 0 ) or ( "error", 0 ), trying each data pool."""
        for ioctx in self.ioctxs:
            try:
                return "found", self.located(ioctx, locator).stat(rados_object)[0]
            except rados.ObjectNotFound:
                continue
            except rados.Error as e:
                logger.error("Stat of %s failed: %s", rados_object, e)
                return "error", 0
        return "missing", 0

    def bucket_stats(self, bucket: str) -> Optional[Dict]:
        """The bucket's 'bucket stats' ( cached ), or None if it fails."""
        if bucket not in self.stats:
            stats, err = self.radosgw_admin(["bucket", "stats", f"--bucket={bucket}"])
            if stats is None:
                logger.error("%s", err)
            self.stats[bucket] = stats if isinstance(stats, dict) else None
        return self.stats[bucket]

    def bucket_marker(self, bucket: str) -> Optional[str]:
        """The bucket's marker, or None if 'bucket stats' fails."""
        stats = self.bucket_stats(bucket)
        return stats.get("marker") if stats else None

    def object_stat(self, bucket: str, name: str, instance: Optional[str]) -> Tuple[Optional[Dict], str]:
        """
        'radosgw-admin object stat' of the object ( version ) whose head is read.  With
        no instance, the plain head's: '--object-version=null', which RGW reads from
        that head.  Without a version, RGW follows a versioned object's OLH to its
        current version, whose layout another head ( e.g. an older null version's )
        does not share.  ( An unversioned object's head is the same either way. )
        """
        return self.radosgw_admin(["object", "stat", f"--bucket={bucket}", f"--object={name}",
                                   f"--object-version={instance or 'null'}"])

    def read_object(self, head: str, locator: str, layout: Dict, keep: int = 0) -> Tuple[Optional[str], bytes, str]:
        """
        Read a single-part object's data from RADOS: its head, then each tail stripe
        ( '<tail marker>__shadow[:<tail instance>]_<prefix><n>' ).  Only the head
        can be damaged; the tails are read because the ETag, which the MD5 is
        compared with, covers the whole object.

        Returns:
            ( MD5 of the data or None, its first keep bytes, why the MD5 is None )
        """
        ioctx, size = RepeatChecker.locate(self.ioctxs, head, locator)
        if ioctx is None:
            return None, b"", "head object not found"
        head_data = RepeatChecker.read_all(ioctx, head, size)
        md5, kept = hashlib.md5(head_data), head_data[:keep]
        offset, obj_size = len(head_data), layout["obj_size"]
        if offset < obj_size:
            rule = layout["rules"][0] if layout["rules"] else {}
            stripe = int(rule.get("stripe_max_size", 0))
            if stripe <= 0 or offset != int(rule.get("start_ofs", layout["max_head_size"])):
                return None, kept, f"head holds {offset} bytes, its manifest's tails start at {rule.get('start_ofs')}"
            ns = "shadow" + (f":{layout['tail_instance']}" if layout["tail_instance"] else "")
            n = 1
            while offset < obj_size:
                tail = f"{layout['tail_marker']}__{ns}_{layout['prefix']}{n}"
                length = min(stripe, obj_size - offset)
                tail_io, _ = RepeatChecker.locate(self.ioctxs, tail)
                if tail_io is None:
                    return None, kept, f"tail {tail} not found"
                data = RepeatChecker.read_all(tail_io, tail, length)
                if len(data) != length:
                    return None, kept, f"tail {tail} holds {len(data)} bytes, {length} expected"
                md5.update(data)
                if len(kept) < keep:
                    kept += data[:keep - len(kept)]
                offset += length
                n += 1
        elif offset > obj_size:
            return None, kept, f"head holds {offset} bytes, more than the object's {obj_size}"
        return md5.hexdigest(), kept, ""

    def confirm(self, bucket: str, object_name: str, repeated: Dict) -> Dict:
        """Check one object against its manifest and ETag.  Returns its result record."""
        head = repeated["rados_object"]
        period = int(repeated["period"])
        # "key" is the name as recorded ( and listed by 'bucket radoslist' ), "object"
        # the S3 name, with any version in "version"
        rec = {"bucket": bucket, "object": object_name, "key": object_name, "head_object": head,
               "period": period, "status": "ERROR"}
        locator = head_locator(head, object_name)
        if locator:
            rec["head_locator"] = locator

        state, head_size = self.stat(head, locator)
        if state == "missing":
            rec["status"] = "GONE"
            rec["detail"] = "head object no longer exists"
            return rec
        if state == "error":
            rec["detail"] = "unable to stat the head object"
            return rec
        rec["head_size"] = head_size

        marker = self.bucket_marker(bucket)
        if marker is None:
            rec["detail"] = "unable to get the bucket marker"
            return rec
        name, instance = self.name_and_version(head, object_name, marker)
        rec["object"] = name
        if instance:
            rec["version"] = instance
        stat, err = self.object_stat(bucket, name, instance)
        if stat is None:
            # The object may have been deleted since the scan, leaving a head to GC.
            rec["detail"] = err
            if "No such file or directory" in err:   # ENOENT
                rec["status"] = "GONE"
                rec["detail"] = "object no longer exists"
            else:
                logger.error("s3://%s/%s: %s", bucket, name, err)
            return rec
        layout = data_layout(stat)
        self.layouts[(bucket, head)] = layout
        rec.update({"obj_size": layout["obj_size"], "etag": layout["etag"]})
        if not layout["md5_checkable"]:
            rec["status"] = "SKIPPED"
            rec["detail"] = ("multipart" if layout["multipart"] else "compressed" if layout["compressed"]
                             else "encrypted" if layout["encrypted"] else f"not a single-part ETag ( {layout['etag']} )")
            return rec

        md5, head_data, why = self.read_object(head, locator, layout, keep=head_size)
        if md5 is None:
            rec["detail"] = f"unable to read its data: {why}"
            return rec
        rec["md5"] = md5
        if md5 == layout["etag"]:
            rec["status"] = "NOT CONFIRMED"
            rec["detail"] = "its data matches its ETag"
        elif not RepeatChecker.repeats(head_data, period):
            rec["status"] = "NOT CONFIRMED"
            rec["detail"] = f"its data does not match its ETag, but does not repeat every {period} bytes: other damage"
        else:
            rec["status"] = "CONFIRMED"
            rec["head_md5"] = hashlib.md5(head_data).hexdigest()   # Guards the repair's write
        return rec

    def list_candidates(self, bucket: str, wanted: set) -> Tuple[Dict[Tuple[str, int], List[Tuple[str, str]]], str]:
        """
        List a bucket's index ( 'bi list', streamed, one index shard at a time: see
        BI_LIST_LIMIT ) for the objects whose ETag and size are in wanted.

        Returns:
            ( { ( etag, size ): [ ( S3 name, instance ) ] }, error text or "" )
        """
        found: Dict[Tuple[str, int], List[Tuple[str, str]]] = defaultdict(list)
        stats = self.bucket_stats(bucket) or {}
        try:
            num_shards = int(stats.get("num_shards", 0) or 0)
        except (TypeError, ValueError):
            num_shards = 0
        logger.info("Listing the index of bucket %s for sources ( %i shard(s) )", bucket, max(num_shards, 1))
        # An unsharded index ( num_shards 0 or 1 ) is listed whole
        for shard in range(num_shards) if num_shards > 1 else [None]:
            err = self.list_shard_candidates(bucket, shard, wanted, found)
            if err:
                return found, err
        return found, ""

    def list_shard_candidates(self, bucket: str, shard: Optional[int], wanted: set,
                              found: Dict[Tuple[str, int], List[Tuple[str, str]]]) -> str:
        """List one index shard ( or, with shard None, the whole index ) into found; returns error text or ""."""
        cmd = ["radosgw-admin", "bi", "list", f"--bucket={bucket}", bi_list_max_entries()]
        where = bucket
        if shard is not None:
            cmd.append(f"--shard-id={shard}")
            where = f"{bucket} ( index shard {shard} )"
        count = 0
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              encoding="utf-8", errors="surrogateescape") as bil:
            try:
                for e in iter_json_array(bil.stdout):
                    count += 1
                    ent = e.get("entry", {}) if isinstance(e, dict) else {}
                    if e.get("type") != "plain" or not ent.get("exists", True) or int(ent.get("flags") or 0) & 0xc:
                        continue   # Not an object version: a delete marker ( 0x4 ) or version marker ( 0x8 )
                    meta = ent.get("meta", {})
                    index_name = ent.get("name", "")
                    if int(meta.get("category", 0)) != 1 or (index_name.startswith("_") and not index_name.startswith("__")):
                        continue   # Not a plain object ( e.g. a multipart part, '_multipart_...' )
                    key = (str(meta.get("etag", "")).strip('"'), int(meta.get("size", -1)))
                    if key in wanted:
                        found[key].append((index_name[1:] if index_name.startswith("__") else index_name,
                                           ent.get("instance", "")))
            except ValueError as e:
                bil.kill()
                return f"'bi list' of {where}: {e}"
        if bil.returncode != 0:
            return f"'bi list' of {where} exited with code {bil.returncode}"
        if count >= BI_LIST_LIMIT:
            return f"'bi list' of {where} stopped at its limit of {BI_LIST_LIMIT} entries: the listing may be incomplete"
        return ""

    def check_source(self, bucket: str, name: str, instance: str, rec: Dict) -> Optional[Dict]:
        """A candidate source, read and checked: its entry, with "intact", or None if it can't be read."""
        marker = self.bucket_marker(bucket)
        if marker is None:
            return None
        version = instance if instance and instance != "null" else None
        key = f"{name}[{instance}]" if instance else name
        head = f"{marker}__:{version}_{name}" if version else f"{marker}_{'_' + name if name.startswith('_') else name}"
        locator = head_locator(head, key, marker)
        stat, err = self.object_stat(bucket, name, version)
        if stat is None:
            logger.info("Candidate source s3://%s/%s: %s", bucket, key, err)
            return None
        layout = data_layout(stat)
        entry = {"object": f"s3://{bucket}/{name}", "bucket": bucket, "key": name, "head_object": head}
        if version:
            entry["version"] = version
        if locator:
            entry["head_locator"] = locator
        if not layout["md5_checkable"]:
            return None
        md5, _, why = self.read_object(head, locator, layout)
        if md5 is None:
            logger.info("Candidate source s3://%s/%s: %s", bucket, key, why)
            return None
        entry["intact"] = md5 == rec["etag"]
        return entry

    def find_sources(self, records: List[Dict]) -> None:
        """
        For CONFIRMED records, search their own bucket ( and the --source-bucket ) for
        objects with the same ETag and size, and check their data.
        """
        confirmed = [rec for rec in records if rec["status"] == "CONFIRMED"]
        listings: Dict[str, Tuple[Dict, str]] = {}

        def listing(bucket: str) -> Tuple[Dict, str]:
            if bucket not in listings:
                wanted = {(rec["etag"], rec["obj_size"]) for rec in confirmed}
                listings[bucket] = self.list_candidates(bucket, wanted)
            return listings[bucket]

        for rec in confirmed:
            buckets = [rec["bucket"]] + ([self.source_bucket] if self.source_bucket and self.source_bucket != rec["bucket"] else [])
            intact, damaged, errors = [], [], []
            for bucket in buckets:
                found, err = listing(bucket)
                if err:
                    logger.error("%s", err)
                    errors.append(err)
                for name, instance in found.get((rec["etag"], rec["obj_size"]), []):
                    version = instance if instance and instance != "null" else None
                    if bucket == rec["bucket"] and name == rec["object"] and version == rec.get("version"):
                        continue   # The damaged object itself
                    entry = self.check_source(bucket, name, instance, rec)
                    if entry is None:
                        continue
                    (intact if entry.pop("intact") else damaged).append(entry)
                    if intact:
                        break
                if intact:
                    break
                if bucket == rec["bucket"]:
                    logger.warning("No intact source for s3://%s/%s in its bucket ( %i damaged cop%s with the same ETag and size )",
                                   rec["bucket"], rec["key"], len(damaged), "y" if len(damaged) == 1 else "ies")
            if intact:
                rec["source"] = {"status": "INTACT", "objects": intact, "damaged_copies": damaged}
            elif errors:
                rec["source"] = {"status": "ERROR", "detail": "; ".join(errors), "damaged_copies": damaged}
            elif damaged:
                rec["source"] = {"status": "DAMAGED", "damaged_copies": damaged}
            else:
                rec["source"] = {"status": "NOT FOUND"}
            rec["source"]["searched"] = buckets

    def plan_repairs(self, records: List[Dict]) -> None:
        """For each CONFIRMED object with an INTACT source, plan its repair.  Sets rec["repair"]."""
        for rec in records:
            if rec["status"] != "CONFIRMED" or rec.get("source", {}).get("status") != "INTACT":
                continue
            layout = self.layouts.get((rec["bucket"], rec["head_object"]))
            repair = {"status": "NOT REPAIRABLE", "dest_head": rec["head_object"], "bytes": rec["head_size"]}
            if rec.get("head_locator"):
                repair["dest_locator"] = rec["head_locator"]
            rec["repair"] = repair
            if layout is None or layout["head_size"] != rec["head_size"]:
                repair["detail"] = (f"the head holds {rec['head_size']} bytes, its manifest says "
                                    f"{layout['head_size'] if layout else 'nothing'}")
                continue
            src = rec["source"]["objects"][0]
            repair.update({"status": "READY", "source": src["object"], "source_head": src["head_object"],
                           "source_bucket": src["bucket"], "source_key": src["key"]})
            if src.get("version"):
                repair["source_version"] = src["version"]
            if src.get("head_locator"):
                repair["source_locator"] = src["head_locator"]

    def repair(self, rec: Dict) -> None:
        """Write a READY repair, guarded by the head's RADOS object version, and check it."""
        repair = rec["repair"]
        layout = self.layouts[(rec["bucket"], rec["head_object"])]
        size = repair["bytes"]
        dest, dest_loc = repair["dest_head"], repair.get("dest_locator", "")
        repair["status"] = "FAILED"

        # The source again, checked as it is read: the bytes written must come from
        # data whose MD5 matches the ETag.
        stat, err = self.object_stat(repair["source_bucket"], repair["source_key"], repair.get("source_version"))
        if stat is None:
            repair["detail"] = f"source: {err}"
            return
        src_layout = data_layout(stat)
        md5, data, why = self.read_object(repair["source_head"], repair.get("source_locator", ""), src_layout, keep=size)
        if md5 != rec["etag"]:
            repair["detail"] = f"the source's data no longer matches the ETag ( {why or md5} ): not written"
            return
        if len(data) != size:
            repair["detail"] = f"the source holds {len(data)} bytes, {size} needed: not written"
            return

        # Read the damaged head ( for its version ) and check it is still the one checked.
        dst_io = self.locate(dest, dest_loc)
        if dst_io is None:
            repair["detail"] = "damaged head no longer exists"
            return
        current = self.located(dst_io, dest_loc).read(dest, size + 1, 0)
        version = dst_io.get_last_version()
        if hashlib.md5(current).hexdigest() != rec.get("head_md5"):
            repair["detail"] = "damaged head changed since it was checked: not written"
            return
        with rados.WriteOpCtx() as op:
            op.assert_version(version)
            op.write_full(data)
            try:
                self.located(dst_io, dest_loc).operate_write_op(op, dest)
            except rados.Error as e:
                repair["detail"] = f"object changed since it was checked, not written ( {e} )"
                return
        written = self.located(dst_io, dest_loc).read(dest, size + 1, 0)
        if written != data:
            repair["detail"] = f"read back {len(written)} bytes that do not match what was written"
            return
        md5, _, why = self.read_object(dest, dest_loc, layout)
        if md5 != rec["etag"]:
            repair["detail"] = f"written, but the object's data does not match its ETag ( {why or md5} )"
            return
        repair["md5"] = "verified"
        repair["status"] = "REPAIRED"


def format_repeat_check(rec: Dict) -> str:
    """One line describing a RepeatedDataRepairer record ( without the object's name )."""
    line = rec['status']
    if rec["status"] in ("CONFIRMED", "NOT CONFIRMED") and "md5" in rec:
        line += f" {rec['obj_size']} bytes, MD5 {rec['md5']}, ETag {rec['etag']}"
        line += f", repeats every {rec['period']} bytes" if rec["status"] == "CONFIRMED" else f" ({rec['detail']})"
    elif rec.get("detail"):
        line += f" ({rec['detail']})"
    source = rec.get("source")
    if source:
        line += f"; source: {source['status']}"
        if source.get("objects"):
            line += " " + " ".join(s["object"] + (f" (version {s['version']})" if s.get("version") else "")
                                   for s in source["objects"])
        if source.get("damaged_copies"):
            n = len(source["damaged_copies"])
            line += f" (+{n} damaged cop{'y' if n == 1 else 'ies'})"
        if source["status"] != "INTACT" and source.get("searched"):
            line += f" (searched {', '.join(source['searched'])})"
        if source.get("detail"):
            line += f" ({source['detail']})"
    repair = rec.get("repair")
    if repair:
        line += f"; repair: {repair['status']}"
        if repair["status"] == "READY":
            line += f", would write {repair['bytes']} bytes from {repair['source']}" + \
                    (f" (version {repair['source_version']})" if repair.get("source_version") else "") + \
                    f" to {repair['dest_head']}"
        elif repair["status"] == "REPAIRED":
            line += f", {repair['bytes']} bytes from {repair['source']}"
        if repair.get("md5"):
            line += f" (MD5 {repair['md5']})"
        if repair.get("detail"):
            line += f" ({repair['detail']})"
    return line
