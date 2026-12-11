"""
RADOS objects of one bucket index shard, from 'bi list' and the heads' manifests.
"""

import io
import json
import os
import queue
import shutil
import struct
import subprocess
import tempfile
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import Iterator, List, Dict, Optional, Tuple
import rados

from ..ceph.connection import CephClusterConnection
from ..ceph.names import parse_index_key, raw_oid, rgw_key_str, rgw_locator, rgw_oid
from ..ceph.radosgw_admin import BI_LIST_LIMIT, bi_list_max_entries, iter_json_array
from ..util import logger


class ManifestIter:
    """
    A port of RGWObjManifest::obj_iterator ( seek / operator++ / update_location )
    and get_implicit_location, for implicit ( rule based ) manifests decoded by
    ceph-dencoder.  locations() lists the manifest's RADOS objects, with HEAD for its
    head object.  Checked against RGW's own iterator on a cluster ( every manifest's
    first location, and 'radosgw-admin object manifest' for samples ).
    """
    HEAD = object()

    def __init__(self, m: Dict, head_marker: str):
        self.m = m
        self.rules = sorted(((int(r["key"]), r["val"]) for r in m.get("rules", [])), key=lambda kv: kv[0])
        self.obj_size = int(m["obj_size"])
        self.head_size = int(m["head_size"])
        self.max_head_size = int(m["max_head_size"])
        tb = m.get("tail_placement", {}).get("bucket", {})
        self.tail_marker = tb.get("marker", "") if tb.get("name") else head_marker
        self.tail_instance = m.get("tail_instance", "")
        self.part_ofs = self.stripe_ofs = self.ofs = self.stripe_size = 0
        self.cur_part_id = self.cur_stripe = 0
        self.cur_override_prefix = ""
        self.ri: Optional[int] = None     # Index of the current rule ( rule_iter ), None = end()
        self.nri: Optional[int] = None    # next_rule_iter
        self.seek(0)

    def _rule(self, i: Optional[int]) -> Optional[Dict]:
        return None if i is None or i >= len(self.rules) else self.rules[i][1]

    def seek(self, o: int) -> None:
        """obj_iterator::seek."""
        self.ofs = o
        if o < self.head_size:
            self.ri = 0 if self.rules else None
            self.stripe_ofs = 0
            self.stripe_size = self.head_size
            if self.rules:
                self.cur_part_id = int(self.rules[0][1]["start_part_num"])
                self.cur_override_prefix = self.rules[0][1].get("override_prefix", "")
            return
        ub = next((i for i, (k, _) in enumerate(self.rules) if k > self.ofs), len(self.rules))
        self.nri = ub
        self.ri = ub - 1 if ub > 0 else ub
        rule = self._rule(self.ri)
        if rule is None:
            self.ri = None
            return
        start_ofs, start_part = int(rule["start_ofs"]), int(rule["start_part_num"])
        part_size, sms = int(rule["part_size"]), int(rule["stripe_max_size"])
        if self.ofs < start_ofs:
            self.stripe_ofs = self.ofs
            self.stripe_size = 0
            return
        self.cur_part_id = start_part + (self.ofs - start_ofs) // part_size if part_size > 0 else start_part
        self.part_ofs = start_ofs + (self.cur_part_id - start_part) * part_size
        if sms > 0:
            self.cur_stripe = (self.ofs - self.part_ofs) // sms
            self.stripe_ofs = self.part_ofs + self.cur_stripe * sms
            if not self.cur_part_id and self.head_size > 0:
                self.cur_stripe += 1
        else:
            self.cur_stripe = 0
            self.stripe_ofs = self.part_ofs
        if not part_size:
            self.stripe_size = min(self.obj_size - self.stripe_ofs, sms)
        else:
            self.stripe_size = min(self.stripe_ofs + sms, self.part_ofs + part_size) - self.stripe_ofs
        self.cur_override_prefix = rule.get("override_prefix", "")

    def advance(self) -> None:
        """obj_iterator::operator++ ( implicit manifests )."""
        if self.ofs == self.obj_size or not self.rules:
            return
        if self.ofs < self.head_size:
            self.ri = 0
            self.nri = 1      # Not set by the C++ here; only used with part_size > 0
            rule = self.rules[0][1]
            self.ofs = min(self.head_size, self.obj_size)
            self.stripe_ofs = self.ofs
            self.cur_stripe = 1
            self.stripe_size = min(self.obj_size - self.ofs, int(rule["stripe_max_size"]))
            if int(rule["part_size"]) > 0:
                self.stripe_size = min(self.stripe_size, int(rule["part_size"]))
            return
        rule = self.rules[self.ri][1]
        if int(rule["stripe_max_size"]) <= 0:   # A corrupt manifest: its stripes would never advance the offset
            raise ValueError(f"manifest rule has stripe_max_size {rule['stripe_max_size']} at offset {self.ofs}")
        self.stripe_ofs += int(rule["stripe_max_size"])
        self.cur_stripe += 1
        if int(rule["part_size"]) > 0:
            if self.stripe_ofs >= self.part_ofs + int(rule["part_size"]):
                self.cur_stripe = 0
                self.part_ofs += int(rule["part_size"])
                self.stripe_ofs = self.part_ofs
                last_rule = self.nri is None or self.nri >= len(self.rules)
                if not last_rule and self.stripe_ofs >= int(self.rules[self.nri][1]["start_ofs"]):
                    self.ri = self.nri
                    self.nri += 1
                    self.cur_part_id = int(self.rules[self.ri][1]["start_part_num"])
                else:
                    self.cur_part_id += 1
                rule = self.rules[self.ri][1]
            self.stripe_size = min(int(rule["part_size"]) - (self.stripe_ofs - self.part_ofs), int(rule["stripe_max_size"]))
        self.cur_override_prefix = rule.get("override_prefix", "")
        self.ofs = self.stripe_ofs
        if self.ofs > self.obj_size:
            self.ofs = self.stripe_ofs = self.obj_size
            self.stripe_size = 0

    def location(self):
        """update_location / get_implicit_location: HEAD or a RADOS object name."""
        if self.ofs < self.head_size:
            return self.HEAD
        oid = self.cur_override_prefix or self.m.get("prefix", "")
        if not self.cur_part_id:
            if self.ofs < self.max_head_size:
                return self.HEAD
            oid += str(self.cur_stripe)
            ns = "shadow"
        elif self.cur_stripe == 0:
            oid += f".{self.cur_part_id}"
            ns = "multipart"
        else:
            oid += f".{self.cur_part_id}_{self.cur_stripe}"
            ns = "shadow"
        return self.tail_marker + "_" + rgw_oid(oid, ns, self.tail_instance)

    def locations(self, limit: int = 10_000_000) -> List:
        """Every location from obj_begin to obj_end ( the iterators compare by offset )."""
        out = []
        while self.ofs != self.obj_size:
            out.append(self.location())
            before = (self.ofs, self.cur_part_id, self.cur_stripe)
            self.advance()
            if (self.ofs, self.cur_part_id, self.cur_stripe) == before or len(out) > limit:
                raise ValueError(f"manifest iteration made no progress at offset {self.ofs}")
        return out

    @classmethod
    def raw_objects(cls, m: Dict, head_marker: str) -> List[str]:
        """
        A decoded manifest's RADOS objects, in order, as RGW iterates them: the head
        location is the C++ iterator's own ( begin_iter, in the dump ).  An explicit
        manifest ( very old objects ) lists its parts itself.
        """
        if m.get("explicit_objs"):
            objs = m.get("objs", [])     # The dump alternates offset, part
            parts = sorted(((int(objs[i]), objs[i + 1]) for i in range(0, len(objs) - 1, 2)), key=lambda p: p[0])
            return [raw_oid(part["loc"]) for _, part in parts]
        gen = cls(m, head_marker).locations()
        if not gen:
            return []
        begin = raw_oid(m["begin_iter"]["location"]["obj"])
        return [begin if loc is cls.HEAD else loc for loc in gen]


def decode_with_dencoder(type_name: str, blobs: List[bytes], tmpdir: str,
                         batch: int = 2000) -> Tuple[List[Optional[Dict]], Dict[int, str]]:
    """
    Decode encoded RGW structures ( e.g. RGWObjManifest ) with ceph-dencoder, RGW's
    own C++ decoder, many per process ( each start costs ~60ms of plugin loading ).
    'import' appends to one buffer and a decode must end at its end, so each decode
    skips to where its blob starts.  A failed decode stops the process: it is
    recorded and the batch resumes after it.

    Returns:
        ( decoded JSON or None per blob, {index: error} )
    """
    results: List[Optional[Dict]] = [None] * len(blobs)
    errors: Dict[int, str] = {}
    paths = []
    try:
        for j, blob in enumerate(blobs):
            path = os.path.join(tmpdir, f"b{j}")
            with open(path, "wb") as f:
                f.write(blob)
            paths.append(path)
        i = 0
        while i < len(blobs):
            end = min(i + batch, len(blobs))
            args, off = ["ceph-dencoder", "type", type_name], 0
            for j in range(i, end):
                args += ["import", paths[j], "skip", str(off), "decode", "dump_json"]
                off += len(blobs[j])
            proc = subprocess.run(args, capture_output=True, check=False)
            text = proc.stdout.decode("utf-8", "surrogateescape")
            decoder, docs, pos = json.JSONDecoder(), [], 0
            while True:
                while pos < len(text) and text[pos].isspace():
                    pos += 1
                if pos >= len(text):
                    break
                try:
                    doc, pos = decoder.raw_decode(text, pos)
                except json.JSONDecodeError:
                    break
                docs.append(doc)
            for k, doc in enumerate(docs[:end - i]):
                results[i + k] = doc
            if len(docs) < end - i:
                bad = i + len(docs)
                msg = [l for l in proc.stderr.decode("utf-8", "replace").splitlines() if "dlopen" not in l]
                errors[bad] = msg[-1] if msg else f"ceph-dencoder exited with code {proc.returncode}"
                i = bad + 1
            else:
                i = end
    finally:
        for path in paths:
            os.remove(path)
    return results, errors


def upload_part_manifest(blob: bytes) -> Tuple[int, Optional[bytes]]:
    """
    An encoded RGWUploadPartInfo ( an upload meta object's omap 'part.*' value ) ->
    ( part number, its encoded RGWObjManifest, None if it has none ).  The encoding
    ( rgw_basic_types.h ): ENCODE_START header ( version, compat, length ), num
    ( u32 ), size ( u64 ), etag ( u32 length + bytes ), modified ( 8 bytes ), then
    the manifest ( from version 3 ), itself an ENCODE_START block.
    """
    try:
        version, _, length = struct.unpack_from("<BBI", blob, 0)
        if 6 + length > len(blob):
            raise ValueError("truncated")
        num, _ = struct.unpack_from("<IQ", blob, 6)
        etag_len, = struct.unpack_from("<I", blob, 18)
        pos = 22 + etag_len + 8
        if version < 3:
            return num, None
        _, _, m_len = struct.unpack_from("<BBI", blob, pos)
    except struct.error as e:
        raise ValueError(f"not a valid part entry: {e}") from e
    if pos + 6 + m_len > 6 + length:
        raise ValueError("not a valid part entry: manifest overruns it")
    return num, bytes(blob[pos:pos + 6 + m_len])


class IndexShardLister:
    """
    Lists the RADOS objects of one bucket index shard, as 'bucket radoslist' lists
    them for the whole bucket, for an index shard scan ( --per-shard ):

    1. 'radosgw-admin bi list --shard-id=N', streamed, in batches of BATCH entries:
       plain entries, all versions; each versioned name's OLH; no delete markers
       or version markers; a pending entry ( not 'exists' ) only if its head exists
    2. each head's xattrs, on THREADS threads of its own ( with the head's RADOS
       locator for a name starting with '_' )
    3. the manifests, decoded by ceph-dencoder ( one process per batch )
    4. the RADOS objects of each manifest ( ManifestIter )
    5. for an incomplete multipart upload ( its meta object's index entry ), the
       RADOS objects of each uploaded part ( from the meta object's omap )

    Unlike 'bucket radoslist', DLO / SLO segments are not followed into other
    buckets ( they are objects of their own, scanned with their bucket ), and an
    object whose head can't be read is an error, not silently left out.

    items() runs the listing on a thread of its own, a batch ahead of the caller,
    so listing and the caller's stats overlap.  Anything that leaves the listing
    incomplete is recorded in errors.
    """
    THREADS = 16          # Head xattr reads in flight per shard
    BATCH = 1000          # Index entries per batch
    QUEUE_BATCHES = 2     # Batches listed ahead of the caller
    FLAG_DELETE_MARKER = 0x4
    FLAG_VER_MARKER = 0x8
    ATTR_MANIFEST = "user.rgw.manifest"
    ATTR_DLO = "user.rgw.user_manifest"
    ATTR_SLO = "user.rgw.slo_manifest"
    BI_LIST_COMMAND = ["radosgw-admin", "bi", "list"]

    def __init__(self, ceph: CephClusterConnection, bucket: str, marker: str, shard: int, match: str = "",
                 threads: int = THREADS, stop: Optional[threading.Event] = None) -> None:
        self.ceph = ceph
        self.bucket = bucket
        self.marker = marker
        self.shard = shard
        self.match = match
        self.threads = threads
        self.stop = stop or threading.Event()   # Process-wide: set when the process is stopping
        self.abandoned = threading.Event()        # The caller stopped reading
        self.errors: List[str] = []
        self.stats: Dict[str, int] = defaultdict(int)
        self.prev_versioned: Optional[Tuple[str, str]] = None
        self.local = threading.local()
        self.opened: List = []
        self.opened_lock = threading.Lock()

    def error(self, text: str) -> None:
        """Record something that leaves the shard's listing incomplete."""
        if len(self.errors) < 20:
            self.errors.append(text)
        elif len(self.errors) == 20:
            self.errors.append("( more errors not shown )")
        logger.error("Index shard %i of %s: %s", self.shard, self.bucket, text)

    # ---------------------------------------------------------------- RADOS reads

    def ioctxs(self) -> List:
        """This thread's data pool ioctxs ( a RADOS locator is ioctx-wide state )."""
        if not hasattr(self.local, "ioctxs"):
            self.local.ioctxs = []
            for pool, ns in self.ceph.data_targets():
                ioctx = self.ceph.cluster.open_ioctx(pool)
                ioctx.set_namespace(ns)
                self.local.ioctxs.append(ioctx)
            with self.opened_lock:
                self.opened.extend(self.local.ioctxs)
        return self.local.ioctxs

    def close(self) -> None:
        """Close the ioctxs opened by the listing's threads."""
        with self.opened_lock:
            for ioctx in self.opened:
                try:
                    ioctx.close()
                except Exception:  # pylint: disable=broad-exception-caught
                    pass
            self.opened = []

    def read_head(self, oid: str, locator: str) -> Tuple[str, Optional[Dict[str, bytes]]]:
        """A head's xattrs, from whichever data pool holds it: ( "ok" | "enoent" | "error: ...", xattrs )."""
        for ioctx in self.ioctxs():
            ioctx.set_locator_key(locator)
            try:
                return "ok", dict(ioctx.get_xattrs(oid))
            except rados.ObjectNotFound:
                continue
            except rados.Error as e:
                return f"error: {e}", None
        return "enoent", None

    def read_parts(self, meta_oid: str) -> Tuple[str, Dict[str, bytes]]:
        """An upload meta object's part entries ( omap 'part.*' ): ( "ok" | "enoent" | "error: ...", parts )."""
        for ioctx in self.ioctxs():
            ioctx.set_locator_key("")
            parts: Dict[str, bytes] = {}
            after = ""
            try:
                while True:
                    with rados.ReadOpCtx() as op:
                        it, _ = ioctx.get_omap_vals(op, after, "part.", 1000)
                        ioctx.operate_read_op(op, meta_oid)
                        page = dict(it)
                    parts.update(page)
                    if len(page) < 1000:
                        return "ok", parts
                    after = max(page)
            except rados.ObjectNotFound:
                continue
            except rados.Error as e:
                return f"error: {e}", {}
        return "enoent", {}

    # ---------------------------------------------------------------- listing

    def items(self) -> Iterator[Tuple[str, str, bool, str, bool]]:
        """
        Yield ( RADOS object, S3 object key, is head, RADOS locator, counts as an S3
        object ) for every RADOS object of the shard, each S3 object's together.
        """
        out: queue.Queue = queue.Queue(maxsize=self.QUEUE_BATCHES)
        producer = threading.Thread(target=self.produce, args=(out,), name=f"index-shard-{self.shard}-list", daemon=True)
        producer.start()
        try:
            while True:
                batch = out.get()
                if batch is None:
                    return
                yield from batch
        finally:
            # The caller may stop early ( an error ): let the producer finish quickly
            if producer.is_alive():
                self.abandon(out)
            producer.join()
            self.close()

    def stopped(self) -> bool:
        """The listing is to stop: the process is stopping, or its caller left."""
        return self.abandoned.is_set() or self.stop.is_set()

    def abandon(self, out: queue.Queue) -> None:
        """Unblock a producer whose batches are no longer wanted."""
        self.abandoned.set()
        while True:
            try:
                out.get_nowait()
            except queue.Empty:
                break

    def produce(self, out: queue.Queue) -> None:
        """The listing thread: put each batch's items on out, then None."""
        try:
            tmpdir = tempfile.mkdtemp(prefix="rgw-gap-list-", dir="/dev/shm" if os.path.isdir("/dev/shm") else None)
            try:
                with ThreadPoolExecutor(self.threads, thread_name_prefix=f"index-shard-{self.shard}-head") as pool:
                    self.list_entries(out, pool, tmpdir)
            finally:
                shutil.rmtree(tmpdir, ignore_errors=True)
        except Exception as e:  # pylint: disable=broad-exception-caught  # recorded: the scan fails
            self.error(f"listing failed: {type(e).__name__}: {e}")
        finally:
            while True:
                try:
                    out.put(None, timeout=1)
                    break
                except queue.Full:
                    if self.stopped():
                        self.abandon(out)

    def list_entries(self, out: queue.Queue, pool, tmpdir: str) -> None:
        """Stream the shard's index entries and process them a batch at a time."""
        with tempfile.TemporaryFile() as err, \
                subprocess.Popen(self.BI_LIST_COMMAND + [f"--bucket={self.bucket}", f"--shard-id={self.shard}",
                                                         bi_list_max_entries()],
                                 bufsize=1048576, shell=False, stdout=subprocess.PIPE, stderr=err) as proc:
            reader = io.TextIOWrapper(proc.stdout, encoding="utf-8", errors="surrogateescape")
            batch: List[Dict] = []
            count = 0
            try:
                for entry in iter_json_array(reader):
                    if self.stopped():
                        break
                    count += 1
                    batch.append(entry)
                    if len(batch) >= self.BATCH:
                        self.put(out, self.process(batch, pool, tmpdir))
                        batch = []
                if batch and not self.stopped():
                    self.put(out, self.process(batch, pool, tmpdir))
            except ValueError as e:
                self.error(f"'bi list' output is not valid JSON: {e}")
            if count >= BI_LIST_LIMIT:
                # The listing may have been cut short ( see BI_LIST_LIMIT )
                self.error(f"'bi list' stopped at its limit of {BI_LIST_LIMIT} entries: the listing may be incomplete")
            if self.stopped():
                proc.kill()
            rc = proc.wait()
            if rc != 0 and not self.stopped():
                err.seek(0)
                last = err.read().decode("utf-8", "replace").strip().splitlines()[-1:]
                self.error(f"'bi list' exited with code {rc}{': ' + last[0] if last else ''}")

    def put(self, out: queue.Queue, items: List) -> None:
        """Hand a batch to the caller, waiting while it is QUEUE_BATCHES behind."""
        while not self.stopped():
            try:
                out.put(items, timeout=1)
                return
            except queue.Full:
                continue

    def index_keys(self, batch: List[Dict]) -> Tuple[List[Tuple[str, str, str, str]], List[str]]:
        """
        The keys 'bucket radoslist' lists for a batch of index entries, in index order:
        ( name, namespace, instance, kind, index name ), kind "olh" ( a versioned
        name's OLH ), "pending" ( listed only if its head exists ) or "".  Also the
        names of incomplete multipart uploads' meta objects.
        """
        keys, uploads = [], []
        for e in batch:
            self.stats["index entries"] += 1
            if e.get("type") != "plain":
                continue
            ent = e.get("entry", {})
            flags = int(ent.get("flags", 0))
            if flags & self.FLAG_VER_MARKER:
                continue
            name, ns = parse_index_key(ent["name"])
            instance = ent.get("instance", "")
            if self.match and not rgw_key_str(name, instance).startswith(self.match):
                continue
            if instance and (name, ns) != self.prev_versioned:
                # The OLH: radoslist stats the name without its instance, once ( the
                # versions of a name are adjacent in the index )
                self.prev_versioned = (name, ns)
                keys.append((name, ns, "", "olh", name))
            if flags & self.FLAG_DELETE_MARKER:
                continue                     # No RADOS object
            if ns == "multipart" and name.endswith(".meta"):
                uploads.append(name)
            keys.append((name, ns, instance, "" if ent.get("exists", True) else "pending", ent["name"]))
        return keys, uploads

    def process(self, batch: List[Dict], pool, tmpdir: str) -> List[Tuple[str, str, bool, str, bool]]:
        """One batch of index entries -> its RADOS objects."""
        keys, uploads = self.index_keys(batch)

        def head(k):
            name, ns, instance = k[:3]
            oid = self.marker + "_" + rgw_oid(name, ns, instance)
            locator = rgw_locator(self.marker, name, ns)
            return (oid, locator) + self.read_head(oid, locator)
        heads = list(pool.map(head, keys))

        objects = []     # ( key, head oid, locator, RADOS objects or None if the manifest is still to be decoded )
        blobs, blob_objects = [], []
        for (name, _, instance, kind, _), (oid, locator, state, attrs) in zip(keys, heads):
            key = rgw_key_str(name, instance)   # As 'bucket radoslist' prints it ( without its namespace )
            if kind == "pending" and state == "enoent":
                continue                    # As 'bucket radoslist' ( check_disk_state drops it )
            if state.startswith("error"):
                self.error(f"reading the head {oid} of s3://{self.bucket}/{key}: {state[7:]}")
            if state != "ok" or self.ATTR_MANIFEST not in attrs or self.ATTR_DLO in attrs or self.ATTR_SLO in attrs:
                objects.append((key, oid, locator, [oid]))   # Listed as is: a missing head is a gap
                continue
            blob_objects.append(len(objects))
            objects.append((key, oid, locator, None))
            blobs.append(attrs[self.ATTR_MANIFEST])

        decoded, errors = decode_with_dencoder("RGWObjManifest", blobs, tmpdir)
        for n, (i, m) in enumerate(zip(blob_objects, decoded)):
            key, oid, locator, _ = objects[i]
            if m is None:
                self.error(f"decoding the manifest of s3://{self.bucket}/{key}: {errors.get(n, 'failed')}")
                objects[i] = (key, oid, locator, [oid])
                continue
            try:
                oids = set(ManifestIter.raw_objects(m, self.marker))
            except (ValueError, KeyError, TypeError) as e:
                self.error(f"listing the RADOS objects of s3://{self.bucket}/{key}: {e}")
                oids = set()
            if int(m.get("max_head_size", 0)) == 0 or int(m.get("obj_size", 0)) == 0:
                oids.add(oid)               # A multipart head ( no data ) or an empty object: still a RADOS object
            objects[i] = (key, oid, locator, sorted(oids))

        items = [(o, key, o == oid, locator if o == oid else "", True) for key, oid, locator, oids in objects for o in oids]
        self.stats["S3 objects"] += len(objects)
        for upload in uploads:
            items.extend(self.upload_parts(upload, tmpdir))
        return items

    def upload_parts(self, meta_name: str, tmpdir: str) -> List[Tuple[str, str, bool, str, bool]]:
        """
        The RADOS objects of an incomplete multipart upload's parts, under
        '<manifest prefix>.<part number>'.  A part's first RADOS object has an index
        entry of its own ( listed with it, as 'bucket radoslist' lists it ), so only
        its other stripes are listed here, not counted as another S3 object.
        ( 'bucket radoslist' up to 20.2.4 prints these without a bucket or key;
        later versions under the same key. )
        """
        meta_oid = self.marker + "_" + rgw_oid(meta_name, "multipart", "")
        state, parts = self.read_parts(meta_oid)
        if state == "enoent":
            return []                       # Completed or aborted meanwhile
        if state != "ok":
            self.error(f"reading the parts of upload {meta_oid}: {state[7:]}")
            return []
        self.stats["incomplete uploads"] += 1
        # ceph-dencoder doesn't dump a part's manifest ( RGWUploadPartInfo::dump ), so
        # it is cut out of the encoding and decoded on its own
        names, nums, blobs = [], [], []
        for part_key in sorted(parts):
            try:
                num, blob = upload_part_manifest(parts[part_key])
            except ValueError as e:
                self.error(f"reading {part_key} of upload {meta_oid}: {e}")
                continue
            if blob is not None:      # Written before parts had manifests: nothing to list
                names.append(part_key)
                nums.append(num)
                blobs.append(blob)
        decoded, errors = decode_with_dencoder("RGWObjManifest", blobs, tmpdir)
        items = []
        for n, (part_key, num, m) in enumerate(zip(names, nums, decoded)):
            if m is None:
                self.error(f"decoding the manifest of {part_key} of upload {meta_oid}: {errors.get(n, 'failed')}")
                continue
            try:
                oids = ManifestIter.raw_objects(m, self.marker)
            except (ValueError, KeyError, TypeError) as e:
                self.error(f"listing the RADOS objects of {part_key} of upload {meta_oid}: {e}")
                continue
            key = f"{m.get('prefix', '')}.{num}"
            part_head = self.marker + "_" + rgw_oid(key, "multipart", "")
            items.extend((o, key, False, "", False) for o in oids if o != part_head)
        return items
