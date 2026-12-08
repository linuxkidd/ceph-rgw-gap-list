"""
The repeated data check of an object's data ( the CopyObject bug, issue #16 ).
"""

import hashlib
import queue
import re
import threading
from typing import List, Dict, Optional, Tuple
import rados

from ...ceph.connection import CephClusterConnection
from ...scan.inflight import InflightTracker
from ...util import logger


class RepeatChecker:
    """
    Finds S3 objects damaged by a CopyObject bug ( issue #16, seen on Ceph 20.2.1
    with rgw_max_chunk_size 16M and rgw_get_obj_max_req_size 4M ): the copy keeps
    the source's size and ETag, but from rgw_get_obj_max_req_size ( the period ) on,
    its data repeats the first period bytes over and over.  For a 10 MiB source the
    copy is src[0:4M] + src[0:4M] + src[0:2M].  Its head RADOS object is full size;
    only its data is wrong, and a GET returns it without error.

    Only a single-part object whose head is larger than the period can hold it.
    For each one:
    1. Read 64 KiB at 0 and at the period.  If they differ ( nearly every object ),
       the object was not damaged this way.
    2. Otherwise read the whole head: every period-sized block must repeat the
       first one.
    3. Read the rest of the data ( tails, if any ) and compare the MD5 with the
       ETag: data that repeats by itself ( e.g. zeros ) matches its ETag.
    4. Read the ETag again: an object rewritten meanwhile is reported as changed,
       never as damaged.
    Compressed and encrypted objects can't be checked from RADOS ( their stored
    data is not the object's data ).

    With --check-repeat, a scan hands its candidates to THREADS worker threads,
    each with its own data pool ioctxs ( a head's RADOS locator is ioctx-wide state ).
    """
    SAMPLE = 64 * 1024
    THREADS = 8
    READ_CHUNK = 4 << 20

    def __init__(self, ceph: CephClusterConnection, period: int, threads: int = THREADS) -> None:
        self.period = period
        self.queue: queue.Queue = queue.Queue(maxsize=threads * 16)
        self.workers = []
        for i in range(threads):
            worker = threading.Thread(target=self.worker, args=(ceph.open_data_ioctxs(),), name=f"repeat-check-{i}", daemon=True)
            worker.start()
            self.workers.append(worker)

    def submit(self, item: Dict, callback, waiter: Optional[InflightTracker] = None) -> None:
        """
        Queue one object ( blocks while the queue is full ); callback(item, result) runs
        on a worker.  waiter, if given, counts the object until its callback returns,
        so one scan can wait for its own objects ( parallel index shard scans share
        the checker ).
        """
        if waiter is not None:
            waiter.acquire()
        self.queue.put((item, callback, waiter))

    def wait(self, waiter: Optional[InflightTracker] = None) -> None:
        """Wait until every object queued ( with waiter: by that submitter ) is checked and its callback has returned."""
        if waiter is not None:
            waiter.wait_idle()
        else:
            self.queue.join()

    def close(self) -> None:
        """Stop the workers, closing their ioctxs."""
        for _ in self.workers:
            self.queue.put(None)
        for worker in self.workers:
            worker.join()
        self.workers = []

    def worker(self, ioctxs: List) -> None:
        """Check queued objects until told to stop."""
        try:
            while True:
                job = self.queue.get()
                try:
                    if job is None:
                        return
                    item, callback, waiter = job
                    try:
                        result = self.check_data(ioctxs, item["head"], item["locator"], [t for t, _ in item["tails"]],
                                                 self.period)
                    except Exception as e:  # pylint: disable=broad-exception-caught  # recorded as unchecked
                        result = {"status": "error", "detail": str(e)}
                    try:
                        callback(item, result)
                    except Exception as e:  # pylint: disable=broad-exception-caught
                        logger.error("Error recording the repeated data check of %s: %s", item["head"], e)
                    finally:
                        if waiter is not None:
                            waiter.release()
                finally:
                    self.queue.task_done()
        finally:
            for ioctx in ioctxs:
                ioctx.close()

    @staticmethod
    def stripe_number(tail: str) -> int:
        """A single-part tail's stripe number ( '..._<n>' ), to read the tails in order."""
        last = tail.rsplit("_", 1)[-1]
        return int(last) if last.isdigit() else 0

    @staticmethod
    def locate(ioctxs: List, rados_object: str, locator: str = "") -> Tuple[Optional[rados.Ioctx], int]:
        """The ioctx holding an object ( its locator set ) and its size, or ( None, 0 )."""
        for ioctx in ioctxs:
            ioctx.set_locator_key(locator)
            try:
                return ioctx, ioctx.stat(rados_object)[0]
            except rados.ObjectNotFound:
                continue
        return None, 0

    @classmethod
    def read_all(cls, ioctx: rados.Ioctx, rados_object: str, size: int) -> bytes:
        """Read size bytes of an object ( its locator already set ), in READ_CHUNK pieces."""
        parts, offset = [], 0
        while offset < size:
            part = ioctx.read(rados_object, min(cls.READ_CHUNK, size - offset), offset)
            if not part:
                break
            parts.append(part)
            offset += len(part)
        return b"".join(parts)

    @staticmethod
    def repeats(data: bytes, period: int) -> bool:
        """Whether data is longer than period and every period-sized block repeats the first."""
        if len(data) <= period:
            return False
        first = data[:period]
        return all(data[offset:offset + period] == first[:min(period, len(data) - offset)]
                   for offset in range(period, len(data), period))

    @staticmethod
    def xattr(ioctx: rados.Ioctx, rados_object: str, name: str) -> Optional[str]:
        """An RGW xattr as text ( RGW stores a trailing NUL ), or None if it is not set."""
        try:
            return ioctx.get_xattr(rados_object, name).rstrip(b"\0").decode("utf-8", "replace")
        except rados.NoData:
            return None

    @classmethod
    def check_data(cls, ioctxs: List, head: str, locator: str, tails: List[str], period: int) -> Dict:
        """
        Check one object's data ( see the class ).  Returns its result: "status" is
        "repeated" ( with rados_object, size, period, etag, md5 ), "clean", "skipped",
        "gone", "changed" or "error", with a "detail".
        """
        ioctx, size = cls.locate(ioctxs, head, locator)
        if ioctx is None:
            return {"status": "gone", "detail": "head object no longer exists"}
        try:
            if size <= period:
                return {"status": "clean", "detail": f"head of {size} bytes is not larger than the period"}
            sample = min(cls.SAMPLE, size - period)
            if ioctx.read(head, sample, 0) != ioctx.read(head, sample, period):
                return {"status": "clean", "detail": "its data does not repeat"}
            etag = cls.xattr(ioctx, head, "user.rgw.etag")
            if not etag or not re.fullmatch(r"[0-9a-f]{32}", etag):
                return {"status": "skipped", "detail": f"not a single-part ETag ( {etag} )"}
            if cls.xattr(ioctx, head, "user.rgw.compression") is not None or \
                    any(k.startswith("user.rgw.crypt") for k, _ in ioctx.get_xattrs(head)):
                return {"status": "skipped", "detail": "compressed or encrypted: its stored data is not the object's"}
            data = cls.read_all(ioctx, head, size)
            if len(data) != size:
                return {"status": "changed", "detail": f"read {len(data)} of {size} bytes"}
            if not cls.repeats(data, period):
                return {"status": "clean", "detail": "its data does not repeat"}
            md5 = hashlib.md5(data)
            for tail in tails:
                tail_io, tail_size = cls.locate(ioctxs, tail)
                if tail_io is None:
                    return {"status": "error", "detail": f"tail {tail} not found"}
                md5.update(cls.read_all(tail_io, tail, tail_size))
            ioctx.set_locator_key(locator)
            if md5.hexdigest() == etag:
                return {"status": "clean", "detail": "its data repeats, but matches its ETag"}
            if cls.xattr(ioctx, head, "user.rgw.etag") != etag:
                return {"status": "changed", "detail": "rewritten while being checked"}
        except rados.ObjectNotFound:
            return {"status": "changed", "detail": "removed while being checked"}
        except rados.Error as e:
            return {"status": "error", "detail": str(e)}
        return {"status": "repeated", "rados_object": head, "size": size, "period": period, "etag": etag,
                "md5": md5.hexdigest()}
