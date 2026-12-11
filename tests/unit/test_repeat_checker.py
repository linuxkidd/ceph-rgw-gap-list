"""rgw_gap_list.checks.repeat.checker: RepeatChecker, the repeated data check of an object's data."""

import hashlib
import threading
import unittest

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
from support import DATA_POOL, NONEC_POOL
from rgw_gap_list.checks.repeat.checker import RepeatChecker
from rgw_gap_list.scan.inflight import InflightTracker

P = 1024   # A small period, so the data is small
M = "m.1.1"


def damaged(size, period=P):
    """Data as the CopyObject bug leaves it: its first period bytes, repeated."""
    first = bytes((i * 7 + 3) % 251 for i in range(period))
    return (first * (size // period + 1))[:size]


def source(size):
    return bytes((i * 13 + 5) % 253 for i in range(size))


class HelpersTest(unittest.TestCase):
    def test_stripe_number(self):
        self.assertEqual(RepeatChecker.stripe_number(f"{M}__shadow_o.2~x_12"), 12)
        self.assertEqual(RepeatChecker.stripe_number(f"{M}__shadow_o.2~x_y"), 0)
        tails = [f"t_{n}" for n in (10, 2, 1)]
        self.assertEqual(sorted(tails, key=RepeatChecker.stripe_number), ["t_1", "t_2", "t_10"])

    def test_repeats(self):
        self.assertTrue(RepeatChecker.repeats(damaged(3 * P + 100), P))
        self.assertTrue(RepeatChecker.repeats(damaged(P + 1), P))
        self.assertFalse(RepeatChecker.repeats(damaged(P), P))        # Not longer than the period
        self.assertFalse(RepeatChecker.repeats(source(3 * P), P))
        data = bytearray(damaged(3 * P))
        data[-1] ^= 1
        self.assertFalse(RepeatChecker.repeats(bytes(data), P))
        self.assertTrue(RepeatChecker.repeats(b"\0" * (4 * P), P))   # Zeros repeat too ( the ETag tells them apart )


class DataTestCase(support.ClusterTestCase):
    pools = (DATA_POOL, NONEC_POOL)

    def put_object(self, head, data, etag=None, head_size=None, locator="", tails=(), xattrs=None):
        """A single-part object: its head holds head_size bytes ( default all ), tails the rest in order."""
        head_size = len(data) if head_size is None else head_size
        attrs = {"user.rgw.etag": (etag or hashlib.md5(data).hexdigest()).encode() + b"\0"}
        attrs.update(xattrs or {})
        self.data.put(head, data[:head_size], locator=locator, xattrs=attrs)
        offset = head_size
        for tail, size in tails:
            self.data.put(tail, data[offset:offset + size])
            offset += size

    def ioctxs(self):
        ioctxs = self.ceph.open_data_ioctxs()
        self.addCleanup(lambda: [i.close() for i in ioctxs])
        return ioctxs


class CheckDataTest(DataTestCase):
    def check(self, head, tails=(), locator=""):
        return RepeatChecker.check_data(self.ioctxs(), head, locator, list(tails), P)

    def test_repeated(self):
        orig = source(3 * P + 10)
        self.put_object(f"{M}_o", damaged(len(orig)), etag=hashlib.md5(orig).hexdigest())
        result = self.check(f"{M}_o")
        self.assertEqual(result["status"], "repeated")
        self.assertEqual((result["rados_object"], result["size"], result["period"], result["etag"]),
                         (f"{M}_o", 3 * P + 10, P, hashlib.md5(orig).hexdigest()))
        self.assertEqual(result["md5"], hashlib.md5(damaged(len(orig))).hexdigest())

    def test_repeated_with_tails(self):
        orig = source(5 * P)
        bad = damaged(2 * P) + orig[2 * P:]
        tails = [(f"{M}__shadow_o.x_1", 2 * P), (f"{M}__shadow_o.x_2", P)]
        self.put_object(f"{M}_o", bad, etag=hashlib.md5(orig).hexdigest(), head_size=2 * P, tails=tails)
        self.assertEqual(self.check(f"{M}_o", [t for t, _ in tails])["status"], "repeated")

    def test_underscore_name_with_locator(self):
        orig = source(2 * P + 1)
        self.put_object(f"{M}___u", damaged(len(orig)), etag=hashlib.md5(orig).hexdigest(), locator=f"{M}__u")
        self.assertEqual(self.check(f"{M}___u", locator=f"{M}__u")["status"], "repeated")
        self.assertEqual(self.check(f"{M}___u")["status"], "gone")

    def test_head_in_the_second_pool(self):
        orig = source(2 * P + 1)
        self.data = self.cluster.pool(NONEC_POOL)
        self.put_object(f"{M}_o", damaged(len(orig)), etag=hashlib.md5(orig).hexdigest())
        self.assertEqual(self.check(f"{M}_o")["status"], "repeated")

    def test_clean_outcomes(self):
        self.put_object("small", damaged(P))
        self.put_object("differs", source(3 * P))
        self.put_object("zeros", b"\0" * (3 * P))                 # Repeats, matches its ETag
        late = bytearray(damaged(RepeatChecker.SAMPLE + 3 * P))
        late[-1] ^= 1
        self.put_object("late", bytes(late), etag="0" * 32)       # Same sample, differs past it
        for head, detail in (("small", "not larger than the period"), ("differs", "does not repeat"),
                             ("zeros", "matches its ETag"), ("late", "does not repeat")):
            with self.subTest(head=head):
                result = self.check(head)
                self.assertEqual(result["status"], "clean")
                self.assertIn(detail, result["detail"])

    def test_skipped(self):
        self.put_object("multipart", damaged(3 * P), etag="0" * 32 + "-2")
        self.put_object("compressed", damaged(3 * P), etag="0" * 32, xattrs={"user.rgw.compression": b"zlib"})
        self.put_object("encrypted", damaged(3 * P), etag="0" * 32, xattrs={"user.rgw.crypt.mode": b"SSE-C"})
        self.data.put("no-etag", damaged(3 * P))
        for head in ("multipart", "compressed", "encrypted", "no-etag"):
            with self.subTest(head=head):
                self.assertEqual(self.check(head)["status"], "skipped")

    def test_gone_and_errors(self):
        self.assertEqual(self.check("nope")["status"], "gone")
        self.put_object("o", damaged(3 * P), etag="0" * 32)
        self.assertEqual(self.check("o", ["missing-tail"]),
                         {"status": "error", "detail": "tail missing-tail not found"})
        self.data.faults[("get_xattrs", "o")] = rados.Error("EIO")
        self.assertEqual(self.check("o")["status"], "error")
        self.data.faults = {("read", "o"): rados.ObjectNotFound("raced")}
        self.assertEqual(self.check("o")["status"], "changed")

    def test_rewritten_while_checked(self):
        self.put_object("o", damaged(3 * P), etag="0" * 32)
        obj = self.data.get("o")
        real_read = rados.Ioctx.read
        reads = []

        def read(ioctx, key, length=8192, offset=0):
            reads.append(1)
            if len(reads) == 3:   # The whole head: then a new ETag, as if rewritten
                obj.xattrs["user.rgw.etag"] = b"1" * 32 + b"\0"
            return real_read(ioctx, key, length, offset)
        with unittest.mock.patch.object(rados.Ioctx, "read", read):
            self.assertEqual(self.check("o")["status"], "changed")

    def test_short_read(self):
        self.put_object("o", damaged(3 * P), etag="0" * 32)
        real_read = rados.Ioctx.read
        calls = []

        def read(ioctx, key, length=8192, offset=0):
            calls.append(offset)   # The two samples, then the whole head: short, then nothing
            data = real_read(ioctx, key, length, offset)
            return data if len(calls) <= 2 else data[:P] if len(calls) == 3 else b""
        with unittest.mock.patch.object(rados.Ioctx, "read", read):
            result = self.check("o")
        self.assertEqual(result["status"], "changed")

    def test_read_all_in_chunks(self):
        self.data.put("big", source(10 * P))
        ioctx = self.ioctxs()[0]
        old = RepeatChecker.READ_CHUNK
        RepeatChecker.READ_CHUNK = 3 * P
        try:
            self.assertEqual(RepeatChecker.read_all(ioctx, "big", 10 * P), source(10 * P))
            self.assertEqual(RepeatChecker.read_all(ioctx, "big", 20 * P), source(10 * P))   # Stops at its end
        finally:
            RepeatChecker.READ_CHUNK = old

    def test_xattr(self):
        self.data.put("o", xattrs={"user.rgw.etag": b"abc\0"})
        ioctx = self.ioctxs()[0]
        self.assertEqual(RepeatChecker.xattr(ioctx, "o", "user.rgw.etag"), "abc")
        self.assertIsNone(RepeatChecker.xattr(ioctx, "o", "user.rgw.other"))

    def test_locate(self):
        self.cluster.pool(NONEC_POOL).put("o", b"12")
        ioctx, size = RepeatChecker.locate(self.ioctxs(), "o")
        self.assertEqual((ioctx.pool.name, size), (NONEC_POOL, 2))
        self.assertEqual(RepeatChecker.locate(self.ioctxs(), "nope"), (None, 0))


class WorkersTest(DataTestCase):
    def test_submit_wait_close(self):
        orig = source(2 * P + 5)
        self.put_object(f"{M}_bad", damaged(len(orig)), etag=hashlib.md5(orig).hexdigest())
        self.put_object(f"{M}_good", source(2 * P + 5))
        checker = RepeatChecker(self.ceph, P, threads=3)
        results, lock = {}, threading.Lock()

        def record(item, result):
            with lock:
                results[item["object"]] = result["status"]
        waiter = InflightTracker(None)
        for name in ("bad", "good", "gone"):
            checker.submit({"object": name, "head": f"{M}_{name}", "locator": "", "tails": []}, record, waiter)
        checker.wait(waiter)
        self.assertEqual(results, {"bad": "repeated", "good": "clean", "gone": "gone"})
        checker.submit({"object": "late", "head": f"{M}_good", "locator": "", "tails": []}, record)
        checker.wait()
        self.assertEqual(results["late"], "clean")
        checker.close()
        self.assertEqual(checker.workers, [])

    def test_errors_recorded_not_raised(self):
        checker = RepeatChecker(self.ceph, P, threads=1)
        self.addCleanup(checker.close)
        got = []
        with unittest.mock.patch.object(RepeatChecker, "check_data", side_effect=RuntimeError("bad")):
            checker.submit({"head": "h", "locator": "", "tails": []}, lambda item, result: got.append(result))
            checker.wait()
        self.assertEqual(got, [{"status": "error", "detail": "bad"}])

    def test_callback_error_logged(self):
        checker = RepeatChecker(self.ceph, P, threads=1)
        self.addCleanup(checker.close)
        waiter = InflightTracker(None)
        with self.assertLogs("rgw-gap-list", "ERROR") as logs:
            checker.submit({"head": "h", "locator": "", "tails": []}, lambda *_: 1 / 0, waiter)
            checker.wait(waiter)
        self.assertIn("Error recording the repeated data check of h", logs.output[0])
        self.assertEqual(waiter.qsize(), 0)


if __name__ == "__main__":
    unittest.main()
