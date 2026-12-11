"""
Shared fixtures for the unit tests.

Importing this module puts the package ( src/ ) and the fake 'rados' module
( fake/rados.py ) first on the module path, so the tests never need a cluster:

- fake/rados.py stands in for librados: an in-memory cluster of pools.
- Commands fakes the programs the package runs ( radosgw-admin, ceph-dencoder )
  by replacing subprocess.Popen and subprocess.run while installed.
- ClusterTestCase sets up a fake cluster with the default pools, a connection
  ( the package's own CephClusterConnection ) and the fake commands.

Run the tests with:  python3 -m unittest discover -s tests/unit
"""

import contextlib
import io
import json
import logging
import os
import subprocess
import sys
import unittest
from unittest import mock

UNIT = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(UNIT))
SRC = os.path.join(REPO, "src")
FAKE = os.path.join(UNIT, "fake")
for path in (SRC, FAKE):
    if path in sys.path:
        sys.path.remove(path)
    sys.path.insert(0, path)
sys.dont_write_bytecode = True   # Leave no __pycache__ in the package

import rados  # noqa: E402  ( the fake )

if os.path.dirname(os.path.abspath(rados.__file__)) != FAKE:
    raise ImportError(f"the unit tests need their fake rados module, not {rados.__file__}")

from rgw_gap_list import checks as checks_pkg  # noqa: E402
from rgw_gap_list.ceph.connection import CephClusterConnection  # noqa: E402
from rgw_gap_list.scan.scanner import CephGapScanner  # noqa: E402
from rgw_gap_list.util import STOP, logger  # noqa: E402

# Quiet: the tests check what they log with assertLogs
logger.addHandler(logging.NullHandler())
logger.propagate = False

DATA_POOL = "default.rgw.buckets.data"
NONEC_POOL = "default.rgw.buckets.non-ec"
INDEX_POOL = "default.rgw.buckets.index"
NAMESPACE = "rgw-gap-list"
FS = "\xff"   # 'bucket radoslist --rgw-obj-fs' separator, as the fake prints it ( one byte: see radoslist_output )


def radoslist_output(bucket: str, records) -> bytes:
    """'bucket radoslist --rgw-obj-fs=\\xff' output: records of ( RADOS object, S3 object ), or a bare RADOS object."""
    out = b""
    for record in records:
        if isinstance(record, str):
            out += record.encode() + b"\n"
        else:
            oid, key = record
            out += oid.encode() + b"\xff" + bucket.encode() + b"\xff" + key.encode() + b"\n"
    return out


class Commands:
    """
    The programs the package runs, faked: each command line is answered by the
    most specific handler registered with on() ( its words a prefix of the command
    line, and each of its options in it; the latest of equally specific ones ).
    A command line no handler answers exits 1 and is kept in unexpected.
    """

    def __init__(self) -> None:
        self.handlers = []
        self.calls = []
        self.unexpected = []

    def on(self, *argv, out=b"", rc=0, err=b"", fn=None) -> None:
        """
        Answer a command: argv is its leading words and any options ( '--x=y' ) it
        must have; fn(args) -> out, or ( out, rc ) or ( out, rc, err ), computes the answer.
        """
        words = [a for a in argv if not a.startswith("--")]
        opts = [a for a in argv if a.startswith("--")]
        self.handlers.append((words, opts, fn if fn is not None else (out, rc, err)))

    def on_json(self, *argv, data, rc=0) -> None:
        """Answer a command with JSON output."""
        self.on(*argv, out=json.dumps(data).encode(), rc=rc)

    def answer(self, args):
        args = [a.decode("utf-8", "surrogateescape") if isinstance(a, bytes) else str(a) for a in args]
        self.calls.append(args)
        matches = [(len(words), len(opts), n) for n, (words, opts, _) in enumerate(self.handlers)
                   if args[:len(words)] == words and all(o in args for o in opts)]
        if not matches:
            self.unexpected.append(args)
            return b"", 1, b"unexpected command"
        result = self.handlers[max(matches)[2]][2]
        result = result(args) if callable(result) else result
        if not isinstance(result, tuple):
            result = (result,)
        out, rc, err = (tuple(result) + (0, b""))[:3]
        out = out.encode("utf-8", "surrogateescape") if isinstance(out, str) else bytes(out)
        err = err.encode() if isinstance(err, str) else bytes(err)
        return out, rc, err

    def called(self, *words) -> list:
        """The command lines run that start with words."""
        return [c for c in self.calls if c[:len(words)] == list(words)]

    # ---------------------------------------------------------------- subprocess

    def Popen(self, args, stdout=None, stderr=None, encoding=None, errors=None, text=None,  # noqa: N802
              universal_newlines=None, **_kwargs) -> "FakeProcess":
        out, rc, err = self.answer(args)
        return FakeProcess(args, out, rc, err, stdout, stderr, encoding or ("utf-8" if text or universal_newlines else None),
                           errors)

    def run(self, args, capture_output=False, check=False, stdout=None, stderr=None, **_kwargs):
        out, rc, err = self.answer(args)
        result = subprocess.CompletedProcess(args, rc, out if capture_output or stdout == subprocess.PIPE else None,
                                             err if capture_output or stderr == subprocess.PIPE else None)
        if check and rc:
            raise subprocess.CalledProcessError(rc, args, out, err)
        return result

    @contextlib.contextmanager
    def installed(self):
        """Use the fakes for subprocess.Popen, subprocess.run and shutil.which."""
        with mock.patch("subprocess.Popen", self.Popen), mock.patch("subprocess.run", self.run), \
                mock.patch("shutil.which", lambda name, *a, **k: f"/usr/bin/{name}"):
            yield self

    # ---------------------------------------------------------------- ceph-dencoder

    def dencoder(self) -> None:
        """
        Fake ceph-dencoder: each blob it decodes is the JSON it dumps ( tests store
        manifests as JSON, after an optional 6 byte ENCODE_START header ), so 'import
        FILE skip N decode dump_json' prints the JSON that starts N bytes into the
        imported data; a blob that isn't JSON stops it.
        """
        def run(args):
            buf, pos, docs, i = b"", 0, [], 3
            while i < len(args):
                if args[i] == "import":
                    with open(args[i + 1], "rb") as f:
                        buf += f.read()
                    pos, i = 0, i + 2
                elif args[i] == "skip":
                    pos, i = pos + int(args[i + 1]), i + 2
                elif args[i] == "decode":
                    blob = buf[pos:]
                    if blob[:1] != b"{":
                        blob = blob[6:]
                    try:
                        doc = json.loads(blob.decode())
                    except (ValueError, UnicodeDecodeError):
                        return "\n".join(docs), 1, b"error: buffer::end_of_buffer"
                    i += 1
                elif args[i] == "dump_json":
                    docs.append(json.dumps(doc, indent=4))
                    i += 1
                else:
                    return "\n".join(docs), 1, f"unknown argument {args[i]}"
            return "\n".join(docs) + "\n", 0, b"dlopen warnings"
        self.on("ceph-dencoder", fn=run)


class FakeProcess:
    """A finished process: its output, read through the streams the caller asked for."""

    def __init__(self, args, out, rc, err, stdout, stderr, encoding, errors) -> None:
        self.args = args
        self.returncode = None
        self.rc = rc
        self.killed = False
        self.stdout = None
        self.stderr = None
        if stdout == subprocess.PIPE:
            self.stdout = io.BytesIO(out)
            if encoding:
                self.stdout = io.TextIOWrapper(self.stdout, encoding=encoding, errors=errors or "strict")
        if stderr == subprocess.PIPE:
            self.stderr = io.BytesIO(err)
        elif hasattr(stderr, "write"):
            stderr.write(err)

    def communicate(self, input=None, timeout=None):  # pylint: disable=redefined-builtin
        out = self.stdout.read() if self.stdout is not None else None
        err = self.stderr.read() if self.stderr is not None else None
        self.returncode = self.rc
        return out, err

    def wait(self, timeout=None) -> int:
        self.returncode = self.rc
        return self.rc

    def poll(self) -> int:
        return self.wait()

    def kill(self) -> None:
        self.killed = True

    terminate = kill

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.wait()
        return False


@contextlib.contextmanager
def saved_registry():
    """Keep the check registry as it is, whatever the block registers."""
    checks_pkg.check_classes()
    registry, discovered = dict(checks_pkg._registry), checks_pkg._discovered  # pylint: disable=protected-access
    try:
        yield checks_pkg
    finally:
        checks_pkg._registry.clear()  # pylint: disable=protected-access
        checks_pkg._registry.update(registry)  # pylint: disable=protected-access
        checks_pkg._discovered = discovered  # pylint: disable=protected-access


def bucket_stats(name: str, marker: str, num_objects: int, num_shards: int = 1, **extra) -> dict:
    """'radosgw-admin bucket stats' of a bucket."""
    stats = {"bucket": name, "id": marker, "marker": marker, "num_shards": num_shards,
             "usage": {"rgw.main": {"num_objects": num_objects}} if num_objects else {}}
    stats.update(extra)
    return stats


class ClusterTestCase(unittest.TestCase):
    """
    A test with a fake cluster ( self.cluster ): a data pool ( self.data ) and the
    sync pool, a connection to them ( self.ceph ), and the fake commands
    ( self.commands, installed ).
    """

    pools = (DATA_POOL,)

    def setUp(self) -> None:
        super().setUp()
        self.cluster = rados.reset()
        for pool in self.pools:
            self.cluster.pool(pool)
        self.data = self.cluster.pool(self.pools[0])
        self.index = self.cluster.pool(INDEX_POOL)
        self.commands = Commands()
        self.commands.dencoder()
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(self.commands.installed())
        self.ceph = stack.enter_context(CephClusterConnection(
            ceph_conf="/dev/null", client_name="client.admin", pool_names=list(self.pools),
            sync_pool=INDEX_POOL, namespace=NAMESPACE))
        self.addCleanup(STOP.clear)

    def scanner(self, checks=None) -> CephGapScanner:
        """A scanner over self.ceph ( default: each check as before configure, i.e. the gap check )."""
        scanner = CephGapScanner(self.ceph, checks)
        self.addCleanup(scanner.stop_heartbeat)
        return scanner

    # ---------------------------------------------------------------- the sync pool

    def sync_object(self, name: str):
        """A sync pool object ( in the namespace ), or None."""
        return self.index.get(name, ns=NAMESPACE)

    def sync_names(self, prefix: str = "") -> list:
        """The sync pool objects named with prefix."""
        return [n for n in self.index.names(NAMESPACE) if n.startswith(prefix)]

    def omap(self, name: str) -> dict:
        """A sync pool object's omap, its values decoded from JSON."""
        obj = self.sync_object(name)
        return {k: json.loads(v) for k, v in obj.omap.items()} if obj is not None else {}

    def data_of(self, name: str):
        """A sync pool object's data, decoded from JSON."""
        obj = self.sync_object(name)
        return json.loads(obj.data) if obj is not None and obj.data else None

    # ---------------------------------------------------------------- buckets

    def add_bucket(self, name: str, objects, marker: str = "m.1.1", missing=(), sizes=None, num_shards: int = 1,
                   listed=None, radoslist_rc: int = 0, **stats) -> None:
        """
        A bucket for a 'bucket radoslist' scan: objects is [( S3 object key, [RADOS
        objects] )].  Each RADOS object is created in the data pool, but those in
        missing; 'bucket stats' and 'bucket radoslist' answer for it.  listed: other
        'bucket radoslist' records to print ( see radoslist_output ).
        """
        sizes = sizes or {}
        for _, oids in objects:
            for oid in oids:
                if oid not in missing:
                    self.data.put(oid, b"x" * sizes.get(oid, 1))
        self.commands.on_json("radosgw-admin", "bucket", "stats", f"--bucket={name}",
                              data=bucket_stats(name, marker, len(objects), num_shards, **stats))
        records = [(oid, key) for key, oids in objects for oid in oids] if listed is None else listed
        self.commands.on("radosgw-admin", "bucket", "radoslist", f"--bucket={name}",
                         out=radoslist_output(name, records), rc=radoslist_rc)

    def bucket_list(self, *names) -> None:
        """'radosgw-admin bucket list' answers names."""
        self.commands.on_json("radosgw-admin", "bucket", "list", data=list(names))


def capture_stdout():
    """Collect what a block prints: use as 'with capture_stdout() as out: ...; out.getvalue()'."""
    return mock.patch("sys.stdout", new_callable=io.StringIO)
