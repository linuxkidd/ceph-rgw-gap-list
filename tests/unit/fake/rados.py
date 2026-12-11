"""
An in-memory stand-in for the Ceph 'rados' Python bindings ( python3-rados ), for
the unit tests: pools of objects ( data, xattrs, omap, locks, versions ) in one
fake cluster, CLUSTER, which reset() replaces.

An object is stored under ( namespace, locator, name ): like RADOS, an object
written with a locator is only found with that locator.  Faults are injected per
pool and object name ( Pool.faults ): an exception for synchronous ops, its
errno for aio_stat.

Cluster.stat_latency simulates a cluster's round trip, for the performance tests
( tests/perf ): each aio_stat completes that many seconds after it was submitted,
and its callback runs then, in completion order, on one thread ( as librados runs
them, on its finisher thread ).
"""

import errno
import heapq
import itertools
import queue
import random
import threading
import time

LIBRADOS_OP_FLAG_NONE = 0


class Error(Exception):
    """rados.Error"""
    errno = errno.EIO


class ObjectNotFound(Error):
    errno = errno.ENOENT


class NoData(Error):
    errno = errno.ENODATA


class ObjectBusy(Error):
    errno = errno.EBUSY


class ObjectExists(Error):
    errno = errno.EEXIST


class PermissionDeniedError(Error):
    errno = errno.EACCES


class TimedOut(Error):
    errno = errno.ETIMEDOUT


class Object:
    """One RADOS object."""
    def __init__(self) -> None:
        self.data = b""
        self.xattrs = {}
        self.omap = {}
        self.locks = {}   # lock name -> {"exclusive": bool, "cookies": set}
        self.version = 0
        self.mtime = time.time()

    def bump(self) -> None:
        self.version += 1
        self.mtime = time.time()


class Pool:
    """One pool: objects by ( namespace, locator, name ), and injected faults."""
    def __init__(self, name: str) -> None:
        self.name = name
        self.objects = {}
        # ( op, name ) -> an exception ( or errno for "aio_stat" ); op is one of
        # stat, aio_stat, read, get_xattr, get_xattrs, operate_write_op, operate_read_op,
        # or "*" for every op
        self.faults = {}
        self.lock = threading.RLock()

    def fault(self, op: str, name: str):
        return self.faults.get((op, name), self.faults.get(("*", name)))

    def put(self, name: str, data: bytes = b"", ns: str = "", locator: str = "", xattrs=None, omap=None) -> Object:
        """Create or replace an object ( a test helper )."""
        with self.lock:
            obj = Object()
            obj.data = bytes(data)
            obj.xattrs = {k: (v.encode() if isinstance(v, str) else bytes(v)) for k, v in (xattrs or {}).items()}
            obj.omap = {k: (v.encode() if isinstance(v, str) else bytes(v)) for k, v in (omap or {}).items()}
            obj.bump()
            self.objects[(ns, locator, name)] = obj
            return obj

    def get(self, name: str, ns: str = "", locator: str = ""):
        return self.objects.get((ns, locator, name))

    def names(self, ns: str = ""):
        return sorted(n for (s, _, n) in self.objects if s == ns)


class Cluster:
    """The fake cluster: pools, configuration, and how callbacks are run."""
    def __init__(self) -> None:
        self.pools = {}
        self.conf = {}                # Rados.conf_get values ( after the conffile )
        self.connect_error = None     # An exception Rados.connect raises
        self.async_callbacks = False  # aio_stat callbacks on other threads, in no particular order
        self.stat_latency = 0.0       # Seconds from an aio_stat to its callback ( see the module docstring )
        self._due = []                # ( due time, sequence, callback, args ), a heap
        self._due_seq = itertools.count()
        self._due_cond = threading.Condition()
        self._finisher = None
        self.callback_errors = []     # Exceptions raised by aio callbacks ( librados ignores them )
        self.rados = []               # Rados instances made
        self._dispatch = None

    def pool(self, name: str) -> Pool:
        """The pool, created if new."""
        return self.pools.setdefault(name, Pool(name))

    def run_callback(self, fn, *args) -> None:
        if self.stat_latency > 0:
            self._complete_later(fn, args)
            return
        if not self.async_callbacks:
            self._call(fn, *args)
            return
        if self._dispatch is None:
            self._dispatch = queue.Queue()
            for seed in range(4):
                threading.Thread(target=self._worker, args=(self._dispatch, seed), daemon=True).start()
        self._dispatch.put((fn, args))

    def _complete_later(self, fn, args) -> None:
        with self._due_cond:
            heapq.heappush(self._due, (time.monotonic() + self.stat_latency, next(self._due_seq), fn, args))
            self._due_cond.notify()
            if self._finisher is None:
                self._finisher = threading.Thread(target=self._finish, name="fake-finisher", daemon=True)
                self._finisher.start()

    def _finish(self) -> None:
        """The finisher thread: run each callback when its stat is due, in order."""
        while True:
            with self._due_cond:
                while not self._due or self._due[0][0] > time.monotonic():
                    self._due_cond.wait(None if not self._due else self._due[0][0] - time.monotonic())
                _, _, fn, args = heapq.heappop(self._due)
            self._call(fn, *args)

    def _worker(self, dispatch, seed) -> None:
        rnd = random.Random(seed)
        while True:
            fn, args = dispatch.get()
            if rnd.random() < 0.3:
                time.sleep(rnd.random() * 0.002)
            self._call(fn, *args)

    def _call(self, fn, *args) -> None:
        try:
            fn(*args)
        except Exception as e:  # pylint: disable=broad-exception-caught  # as librados: not the caller's
            self.callback_errors.append(e)


CLUSTER = Cluster()


def reset() -> Cluster:
    """A new, empty fake cluster ( every Rados made from now on uses it )."""
    global CLUSTER  # pylint: disable=global-statement
    CLUSTER = Cluster()
    return CLUSTER


class Completion:
    def __init__(self, rv: int) -> None:
        self.rv = rv

    def wait_for_complete(self) -> None:
        return None

    def wait_for_complete_and_cb(self) -> None:
        return None

    def is_complete(self) -> bool:
        return True

    def get_return_value(self) -> int:
        return self.rv


class WriteOpCtx:
    """Records a write op's steps, applied by Ioctx.operate_write_op."""
    def __init__(self) -> None:
        self.ops = []
        self.version = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def assert_version(self, version: int) -> None:
        self.version = version

    def write_full(self, data: bytes) -> None:
        self.ops.append(("write_full", bytes(data)))

    def new(self, exclusive=None) -> None:
        self.ops.append(("create", exclusive))


class ReadOpCtx:
    """Records a read op's omap reads, filled by Ioctx.operate_read_op."""
    def __init__(self) -> None:
        self.reads = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class OmapIterator:
    """The ( key, value ) pairs of an omap read, available once its op ran."""
    def __init__(self) -> None:
        self.items = []

    def __iter__(self):
        return iter(list(self.items))

    def __next__(self):
        raise TypeError("iterate it, don't call next() on it")


class ListedObject:
    def __init__(self, key: str, nspace: str, locator: str) -> None:
        self.key = key
        self.nspace = nspace
        self.locator = locator


class Rados:
    """rados.Rados over CLUSTER."""
    def __init__(self, rados_id=None, name=None, clustername=None, conf_defaults=None, conffile=None, conf=None, flags=0):
        self.cluster = CLUSTER
        self.name = name
        self.conffile = conffile
        self.conf = dict(conf or {})
        self.state = "configuring"
        self.cluster.rados.append(self)

    def conf_get(self, option: str) -> str:
        if option in self.conf:
            return self.conf[option]
        return self.cluster.conf.get(option, "")

    def connect(self, timeout: int = 0) -> None:
        if self.cluster.connect_error is not None:
            raise self.cluster.connect_error
        self.state = "connected"

    def shutdown(self) -> None:
        self.state = "shutdown"

    def pool_exists(self, pool_name: str) -> bool:
        return pool_name in self.cluster.pools

    def open_ioctx(self, pool_name: str) -> "Ioctx":
        if pool_name not in self.cluster.pools:
            raise ObjectNotFound(f"pool {pool_name} does not exist")
        return Ioctx(self.cluster, self.cluster.pools[pool_name])


class Ioctx:
    """rados.Ioctx over one fake pool: its namespace and locator are its own state."""
    def __init__(self, cluster: Cluster, pool: Pool) -> None:
        self.cluster = cluster
        self.pool = pool
        self.nspace = ""
        self.locator_key = ""
        self.closed = False
        self.last_version = 0

    # ---------------------------------------------------------------- state

    def set_namespace(self, nspace: str) -> None:
        self.nspace = nspace

    def get_namespace(self) -> str:
        return self.nspace

    def set_locator_key(self, loc_key: str) -> None:
        self.locator_key = loc_key

    def get_locator_key(self) -> str:
        return self.locator_key

    def close(self) -> None:
        self.closed = True

    def get_last_version(self) -> int:
        return self.last_version

    # ---------------------------------------------------------------- helpers

    def _check_open(self) -> None:
        if self.closed:
            raise Error("ioctx is closed")

    def _key(self, name: str):
        return (self.nspace, self.locator_key, name)

    def _fault(self, op: str, name: str) -> None:
        fault = self.pool.fault(op, name)
        if isinstance(fault, BaseException) or (isinstance(fault, type) and issubclass(fault, BaseException)):
            raise fault

    def _obj(self, op: str, name: str) -> Object:
        self._check_open()
        self._fault(op, name)
        obj = self.pool.objects.get(self._key(name))
        if obj is None:
            raise ObjectNotFound(f"[errno 2] {op} {name}: no such object")
        self.last_version = obj.version
        return obj

    def _create(self, name: str) -> Object:
        obj = self.pool.objects.get(self._key(name))
        if obj is None:
            obj = self.pool.objects[self._key(name)] = Object()
        return obj

    # ---------------------------------------------------------------- data

    def stat(self, key: str):
        with self.pool.lock:
            obj = self._obj("stat", key)
            return len(obj.data), time.localtime(obj.mtime)

    def aio_stat(self, object_name: str, oncomplete):
        self._check_open()
        with self.pool.lock:
            fault = self.pool.fault("aio_stat", object_name)
            obj = self.pool.objects.get(self._key(object_name))
            if fault is not None:
                rv = -abs(fault if isinstance(fault, int) else getattr(fault, "errno", errno.EIO))
            else:
                rv = 0 if obj is not None else -errno.ENOENT
            size = len(obj.data) if rv == 0 else None
            mtime = time.localtime(obj.mtime) if rv == 0 else None
        completion = Completion(rv)
        if oncomplete is not None:
            self.cluster.run_callback(oncomplete, completion, size, mtime)
        return completion

    def read(self, key: str, length: int = 8192, offset: int = 0) -> bytes:
        with self.pool.lock:
            obj = self._obj("read", key)
            return obj.data[offset:offset + length]

    def write_full(self, key: str, data: bytes) -> None:
        self._check_open()
        if isinstance(data, str):
            raise TypeError("write_full takes bytes")
        with self.pool.lock:
            self._fault("write_full", key)
            obj = self._create(key)
            obj.data = bytes(data)
            obj.bump()

    def remove_object(self, key: str) -> bool:
        self._check_open()
        with self.pool.lock:
            self._fault("remove_object", key)
            if self.pool.objects.pop(self._key(key), None) is None:
                raise ObjectNotFound(f"[errno 2] remove {key}: no such object")
        return True

    def list_objects(self):
        self._check_open()
        with self.pool.lock:
            found = [ListedObject(name, ns, loc) for (ns, loc, name) in self.pool.objects if ns == self.nspace]
        return iter(found)

    # ---------------------------------------------------------------- xattrs

    def get_xattr(self, key: str, xattr_name: str) -> bytes:
        with self.pool.lock:
            obj = self._obj("get_xattr", key)
            if xattr_name not in obj.xattrs:
                raise NoData(f"[errno 61] no xattr {xattr_name} on {key}")
            return obj.xattrs[xattr_name]

    def get_xattrs(self, oid: str):
        with self.pool.lock:
            obj = self._obj("get_xattrs", oid)
            return iter(sorted(obj.xattrs.items()))

    def set_xattr(self, key: str, xattr_name: str, xattr_value: bytes) -> bool:
        with self.pool.lock:
            obj = self._create(key)
            obj.xattrs[xattr_name] = bytes(xattr_value)
            obj.bump()
        return True

    # ---------------------------------------------------------------- locks

    def lock_exclusive(self, key, name, cookie, desc="", duration=None, flags=0) -> None:
        self._lock(key, name, cookie, True, flags)

    def lock_shared(self, key, name, cookie, tag, desc="", duration=None, flags=0) -> None:
        self._lock(key, name, cookie, False, flags)

    def _lock(self, key, name, cookie, exclusive, flags) -> None:
        self._check_open()
        with self.pool.lock:
            self._fault("lock", key)
            obj = self._create(key)
            held = obj.locks.get(name)
            renew = bool(flags & 1)
            if held is None:
                obj.locks[name] = {"exclusive": exclusive, "cookies": {cookie}}
                return
            if held["exclusive"] or exclusive:
                if held["cookies"] == {cookie} and held["exclusive"] == exclusive:
                    if renew:
                        return
                    raise ObjectExists(f"[errno 17] {cookie} already holds {name} on {key}")
                raise ObjectBusy(f"[errno 16] {name} on {key} is held by {sorted(held['cookies'])}")
            if cookie in held["cookies"] and not renew:
                raise ObjectExists(f"[errno 17] {cookie} already holds {name} on {key}")
            held["cookies"].add(cookie)

    def unlock(self, key, name, cookie) -> None:
        self._check_open()
        with self.pool.lock:
            obj = self.pool.objects.get(self._key(key))
            held = obj.locks.get(name) if obj is not None else None
            if held is None or cookie not in held["cookies"]:
                raise ObjectNotFound(f"[errno 2] {cookie} doesn't hold {name} on {key}")
            held["cookies"].discard(cookie)
            if not held["cookies"]:
                del obj.locks[name]

    # ---------------------------------------------------------------- omap and ops

    def set_omap(self, write_op: WriteOpCtx, keys, values) -> None:
        keys, values = tuple(keys), tuple(values)
        if len(keys) != len(values):
            raise Error("set_omap: keys and values differ in length")
        write_op.ops.append(("omap_set", keys, tuple(v.encode() if isinstance(v, str) else bytes(v) for v in values)))

    def remove_omap_keys(self, write_op: WriteOpCtx, keys) -> None:
        write_op.ops.append(("omap_rm", tuple(keys)))

    def operate_write_op(self, write_op: WriteOpCtx, oid: str, mtime: int = 0, flags: int = 0) -> None:
        self._check_open()
        with self.pool.lock:
            self._fault("operate_write_op", oid)
            obj = self.pool.objects.get(self._key(oid))
            if write_op.version is not None:
                if obj is None:
                    raise ObjectNotFound(f"[errno 2] {oid}: no such object")
                if obj.version != write_op.version:
                    raise Error(f"[errno 34] {oid}: version {obj.version}, asserted {write_op.version}")
            if obj is None and any(op[0] == "omap_rm" for op in write_op.ops) and \
                    not any(op[0] in ("omap_set", "write_full", "create") for op in write_op.ops):
                raise ObjectNotFound(f"[errno 2] {oid}: no such object")
            obj = self._create(oid)
            for op in write_op.ops:
                if op[0] == "write_full":
                    obj.data = op[1]
                elif op[0] == "omap_set":
                    obj.omap.update(zip(op[1], op[2]))
                elif op[0] == "omap_rm":
                    for k in op[1]:
                        obj.omap.pop(k, None)
            obj.bump()
            self.last_version = obj.version

    def get_omap_vals(self, read_op: ReadOpCtx, start_after: str, filter_prefix: str, max_return: int,
                      omap_key_type=None):
        it = OmapIterator()
        read_op.reads.append(("vals", it, start_after, filter_prefix, max_return))
        return it, 0

    def get_omap_vals_by_keys(self, read_op: ReadOpCtx, keys, omap_key_type=None):
        it = OmapIterator()
        read_op.reads.append(("keys", it, tuple(keys)))
        return it, 0

    def operate_read_op(self, read_op: ReadOpCtx, oid: str, flag: int = 0) -> None:
        with self.pool.lock:
            obj = self._obj("operate_read_op", oid)
            for read in read_op.reads:
                if read[0] == "vals":
                    _, it, start_after, prefix, max_return = read
                    keys = [k for k in sorted(obj.omap) if k > start_after and k.startswith(prefix)]
                    it.items = [(k, obj.omap[k]) for k in itertools.islice(keys, max_return)]
                else:
                    _, it, keys = read
                    it.items = [(k, obj.omap[k]) for k in keys if k in obj.omap]
