"""
The cluster connection: data pool stats, and the sync pool's objects, omaps and locks.
"""

import json
import os
import re
import sys
import threading
from typing import List, Dict, Optional, Tuple, Union
import rados

from ..util import logger


class CephClusterConnection:
    """
    A context manager to handle connecting to and disconnecting from a
    Ceph RADOS cluster, ensuring resources are cleaned up properly.
    """
    def __init__(self, ceph_conf: str = '/etc/ceph/ceph.conf',
                 client_name: str = None,
                 client_keyring: str = None,
                 pool_names: List = None,
                 sync_pool: str = None,
                 namespace: str = None,
                 pools_required: bool = False) -> None:
        self.ceph_conf = ceph_conf
        self.pools_required = pools_required   # Pools named with -p: a missing one is fatal
        self.cluster = None
        self.client_name = client_name
        self.client_keyring = client_keyring
        self.pool_names = pool_names
        self.pool_ioctl = []
        # A second ioctx per data pool, for stats that need a RADOS locator ( see
        # ceph.names.head_locator ).  The locator is ioctx-wide state, captured
        # when an op is submitted, so loc_lock is held from setting it to submitting.
        self.loc_ioctl = []
        self.loc_lock = threading.Lock()
        self.sync_pool = sync_pool
        self.sync_ioctl = None
        self.namespace = namespace

    def check_keyring(self) -> None:
        """
        Confirm a key for the client name can be found before connecting: without
        one, librados does not fail, it retries until client_mount_timeout (300 s by
        default) and then reports only a timeout.  Exits with a clear message instead.

        Uses librados' own resolved settings ( after ceph.conf, metavariables such
        as $name expanded ), so the paths checked are exactly those it would use.
        A binary keyring ( keyring.bin ) can't be parsed here; it is accepted if it
        contains the client's id ( e.g. "admin" for client.admin ), which the binary
        format stores as a plain string.  Skipped when cephx is not required.
        """
        def conf(option: str) -> str:
            try:
                return self.cluster.conf_get(option) or ''
            except (rados.Error, KeyError):
                return ''

        if 'cephx' not in conf('auth_client_required'):
            return
        name = conf('name') or self.client_name or 'client.admin'
        if conf('key'):
            return
        keyfile = conf('keyfile')
        if keyfile:
            if os.access(keyfile, os.R_OK):
                return
            logger.critical("The keyfile %s for %s is missing or not readable.", keyfile, name)
            sys.exit(1)

        section = re.compile(r"^\s*\[\s*" + re.escape(name) + r"\s*\]\s*$", re.M)
        problems = []
        for path in (p.strip() for p in re.split(r"[,;\s]+", conf('keyring')) if p.strip()):
            if not os.path.exists(path):
                continue
            try:
                with open(path, "rb") as kf:
                    data = kf.read()
            except OSError as e:
                problems.append(f"{path} ( not readable: {e.strerror} )")
                continue
            try:
                found = bool(section.search(data.decode("utf-8")))
            except UnicodeDecodeError:
                found = name.split('.', 1)[-1].encode("utf-8") in data   # Binary keyring
            if found:
                return
            problems.append(f"{path} ( no {name} entry )")

        logger.critical("No keyring with a key for %s was found%s.  Searched: %s.  "
                        "Use --ceph_client_keyring to name the keyring file.",
                        name, (": " + "; ".join(problems)) if problems else "", conf('keyring') or '(none)')
        sys.exit(1)

    def __enter__(self):
        """
        Called when entering the 'with' block.

        Establishes connection to the Ceph cluster and opens IO contexts for
        the specified pools.

        Returns:
            CephClusterConnection: The instance itself for use in 'with' statements
        """
        # Without an explicit keyring, librados searches its default locations for
        # this client name (e.g. /etc/ceph/ceph.<name>.keyring, /etc/ceph/ceph.keyring).
        self.cluster = rados.Rados(
            conffile=self.ceph_conf,
            name=self.client_name,
            conf={'keyring': self.client_keyring} if self.client_keyring else {})
        self.check_keyring()
        try:
            self.cluster.connect()
            logger.info("Successfully connected to the Ceph cluster.")
        except rados.Error as e:
            logger.critical("Failed to connect to the Ceph cluster: %s.  Exiting.", e)
            self.__exit__(None, None, None)
            sys.exit(1)

        logger.info("Opening ioctl for sync pool %s", self.sync_pool)
        try:
            self.sync_ioctl = self.cluster.open_ioctx(self.sync_pool)
        except rados.ObjectNotFound:
            logger.critical("Sync Pool %s not present.  Exiting.", self.sync_pool)
            self.__exit__(None, None, None)
            sys.exit(1)
        else:
            if len(self.namespace) > 0:
                self.sync_ioctl.set_namespace(self.namespace)

        for pool_name in self.pool_names:
            logger.info("Opening ioctl for pool %s", pool_name)
            try:
                self.pool_ioctl.append(self.cluster.open_ioctx(pool_name))
            except rados.ObjectNotFound:
                if self.pools_required:
                    # Objects stored in it would be reported as missing
                    logger.critical("Data pool %s ( -p ) not present.  Exiting.", pool_name)
                    self.__exit__(None, None, None)
                    sys.exit(1)
                logger.error("Pool %s not present, skipping.", pool_name)
            else:
                self.loc_ioctl.append(self.cluster.open_ioctx(pool_name))
                if re.search(r"\.non-ec$",pool_name):
                    logger.info("Pool %s, adding namespace 'multipart'", pool_name)
                    for ioctls in (self.pool_ioctl, self.loc_ioctl):
                        ioctls.append(self.cluster.open_ioctx(pool_name))
                        ioctls[-1].set_namespace('multipart')

        if len(self.pool_ioctl)==0:
            logger.critical("None of the listed pools exist!  Exiting!")
            self.__exit__(None, None, None)
            sys.exit(1)

        return self


    def __exit__(self, exc_type, exc_val, exc_tb):
        """
        Called when exiting the 'with' block, ensuring safe shutdown.

        Closes all IO contexts and disconnects from the Ceph cluster.

        Args:
            exc_type: Exception type (if any)
            exc_val: Exception value (if any)
            exc_tb: Exception traceback (if any)
        """
        if self.cluster:
            for ioctx in self.pool_ioctl + self.loc_ioctl:
                try:
                    ioctx.close()
                except Exception:  # pylint: disable=broad-exception-caught  # best effort during shutdown
                    pass
            try:
                self.sync_ioctl.close()
            except Exception:  # pylint: disable=broad-exception-caught  # may never have been opened
                pass
            try:
                self.cluster.shutdown()
            except Exception:  # pylint: disable=broad-exception-caught
                pass
            logger.info("Connection to the Ceph cluster closed.")

    def null_cb(self, *_args) -> None:
        """
        A null callback for aio stat commands. The callback doesn't contain anything
        useful for our purposes.

        Args:
            *_args: Callback arguments (unused)
        """
        return None

    def async_stat_datapool_object(self, object_name: str = "", idx: Optional[int] = None, locator: str = "") -> List:
        """
        Perform an asynchronous stat command to the RADOS data pool(s) to check if the object exists.

        Since there can be many data bearing pools (even by default, `.data` and `.non-ec`)
        Based on the value of the idx variable passed to the function, it will selectively check:
        - None: all data pools
        - 0: First data pool only
        - >=1: Stat all pools from this index and all remaining pools.

        Args:
            object_name (str): Name of the object to stat
            idx (Optional[int]): Index to determine which pools to check (None for all, 0 for first only, >=1 for starting from that index)
            locator (str): RADOS locator of the object, or "" for none

        Returns:
            List: List of asynchronous stat operations
        """
        if not self.cluster:
            logger.critical("Cluster is not connected.")
            raise RuntimeError("Cluster is not connected.")

        idxstart = 0
        idxend = len(self.pool_ioctl)

        # iterate over each pool attempting to stat the object.
        stat_ops = []
        if idx is not None:
            if idx == 0:
                idxend = 1
            elif idx >= 1 and len(self.pool_ioctl) > 1:
                idxstart = idx
            else:
                return stat_ops

        for myidx in range(idxstart,idxend):
            if locator:
                with self.loc_lock:
                    self.loc_ioctl[myidx].set_locator_key(locator)
                    stat_ops.append(self.loc_ioctl[myidx].aio_stat(object_name,self.null_cb))
            else:
                stat_ops.append(self.pool_ioctl[myidx].aio_stat(object_name,self.null_cb))

        return stat_ops

    def aio_stat_pool(self, object_name: str, idx: int, oncomplete, locator: str = "") -> None:
        """
        Asynchronously stat an object in data pool idx, calling
        oncomplete(completion, size, mtime) on a librados thread when it completes.
        completion.get_return_value() is 0 if the object exists, else a negative errno.

        Args:
            object_name (str): Name of the object to stat
            idx (int): Index of the data pool in pool_ioctl
            oncomplete: Completion callback; must not block
            locator (str): RADOS locator of the object, or "" for none
        """
        if locator:
            with self.loc_lock:
                self.loc_ioctl[idx].set_locator_key(locator)
                self.loc_ioctl[idx].aio_stat(object_name, oncomplete)
        else:
            self.pool_ioctl[idx].aio_stat(object_name, oncomplete)

    def aio_stat_first_pool(self, object_name: str, oncomplete, locator: str = "") -> None:
        """
        Asynchronously stat an object in the first data pool; see aio_stat_pool.

        Args:
            object_name (str): Name of the object to stat
            oncomplete: Completion callback; must not block
            locator (str): RADOS locator of the object, or "" for none
        """
        self.aio_stat_pool(object_name, 0, oncomplete, locator)

    def stat_object(self, object_name: str, locator: str = "") -> Tuple[str, int]:
        """
        Synchronously stat an object in each data pool in turn, for its size.

        Args:
            object_name (str): Name of the object to stat
            locator (str): RADOS locator of the object, or "" for none

        Returns:
            Tuple[str, int]: ( "found", size ), ( "missing", 0 ) if no pool has it,
            or ( "error", 0 ) if a stat failed
        """
        for idx, ioctx in enumerate(self.pool_ioctl):
            try:
                if locator:
                    with self.loc_lock:
                        self.loc_ioctl[idx].set_locator_key(locator)
                        return "found", self.loc_ioctl[idx].stat(object_name)[0]
                return "found", ioctx.stat(object_name)[0]
            except rados.ObjectNotFound:
                continue
            except rados.Error as e:
                logger.warning("Stat of %s failed: %s", object_name, e)
                return "error", 0
        return "missing", 0

    def has_xattr(self, object_name: str, xattr: str, locator: str = "") -> Optional[bool]:
        """
        Whether an object exists and has an xattr, trying each data pool.

        Args:
            object_name (str): Name of the object
            xattr (str): Name of the xattr
            locator (str): RADOS locator of the object, or "" for none

        Returns:
            Optional[bool]: True if it has the xattr, False if it doesn't or no pool
            has the object, None if a read failed
        """
        for idx, ioctx in enumerate(self.pool_ioctl):
            try:
                if locator:
                    with self.loc_lock:
                        self.loc_ioctl[idx].set_locator_key(locator)
                        self.loc_ioctl[idx].get_xattr(object_name, xattr)
                else:
                    ioctx.get_xattr(object_name, xattr)
                return True
            except rados.ObjectNotFound:
                continue
            except rados.NoData:
                return False
            except rados.Error as e:
                logger.warning("Reading xattr %s of %s failed: %s", xattr, object_name, e)
                return None
        return False

    def open_data_ioctxs(self) -> List:
        """
        Open a separate ioctx for each data pool ( for the repeated data checker
        and repairer, which need their own: see RepeatChecker, RepeatedDataRepairer ).

        Returns:
            List: rados.Ioctx for each data pool that exists
        """
        ioctxs = []
        for pool_name in self.pool_names:
            try:
                ioctxs.append(self.cluster.open_ioctx(pool_name))
            except rados.ObjectNotFound:
                logger.warning("Pool %s does not exist, skipping it.", pool_name)
        if not ioctxs:
            raise RuntimeError("None of the data pools exist.")
        return ioctxs

    def write_syncpool_object_data(self, object_name: str = "", contents: Union[str,bytes] = "") -> None:
        """
        Write data to an object in the sync pool.

        Args:
            object_name (str): Name of the object to write
            contents (Union[str, bytes]): Contents to write to the object
        """
        try:
            self.sync_ioctl.write_full(object_name, contents.encode("utf-8"))
        except AttributeError:
            self.sync_ioctl.write_full(object_name, contents)

    def read_syncpool_object_data(self, object_name: str = "") -> Union[ Dict, str ]:
        """
        Read data from an object in the sync pool.

        Args:
            object_name (str): Name of the object to read

        Returns:
            Union[Dict, str]: The decoded JSON data or raw string if not valid JSON
        """
        size, _ = self.sync_ioctl.stat(object_name)
        data = self.sync_ioctl.read(object_name, size).decode("utf-8")
        try:
            return json.loads(data)
        except json.JSONDecodeError:
            return data

    def stat_syncpool_object(self, object_name: str = "") ->  bool:
        """
        Synchronous stat of an object in the sync pool.

        Args:
            object_name (str): Name of the object to stat

        Returns:
            bool: True if object exists, False otherwise
        """
        try:
            self.sync_ioctl.stat(object_name)
            logger.debug("[STAT] Object exists: %s", object_name)
            return True
        except rados.ObjectNotFound:
            logger.debug("[STAT] Object does not exist: %s", object_name)
            return False

    def remove_syncpool_object(self, object_name: str = "") -> None:
        """
        Remove an object in the sync pool.

        Args:
            object_name (str): Name of the object to remove
        """
        try:
            self.sync_ioctl.remove_object(object_name)
            logger.debug("Removed %s", object_name)
        except rados.ObjectNotFound:
            logger.debug("Removal unnecessary, object %s not present.", object_name)

    def lock_syncpool_object(self, object_name: str, lock_name: str, cookie: str, duration: int, renew: bool = False,
                             shared: bool = False) -> bool:
        """
        Take (or renew) a lock on an object in the sync pool.  The object is created
        if it does not exist.

        Args:
            object_name (str): Object to lock
            lock_name (str): Name of the lock
            cookie (str): Identifies this holder
            duration (int): Seconds until the lock expires unless renewed
            renew (bool): Renew if this holder already has it (also acquires it if free)
            shared (bool): Take it shared ( with others holding it shared ), not exclusive

        Returns:
            bool: True if held by this holder, False if held by someone else
        """
        try:
            if shared:
                self.sync_ioctl.lock_shared(object_name, lock_name, cookie, "per-shard", "rgw-gap-list per-shard scan",
                                            duration, 1 if renew else 0)
            else:
                self.sync_ioctl.lock_exclusive(object_name, lock_name, cookie, "rgw-gap-list bucket scan",
                                               duration, 1 if renew else 0)  # 1 = LOCK_FLAG_MAY_RENEW
        except rados.ObjectBusy:
            return False
        return True

    def unlock_syncpool_object(self, object_name: str, lock_name: str, cookie: str) -> None:
        """Release this holder's lock on an object in the sync pool ( the object is kept )."""
        try:
            self.sync_ioctl.unlock(object_name, lock_name, cookie)
        except rados.ObjectNotFound:
            pass

    def data_targets(self) -> List[Tuple[str, str]]:
        """
        The ( pool, namespace ) of each data pool ioctx, in stat order: each existing
        data pool, and a '.non-ec' pool again in its 'multipart' namespace.
        """
        targets = []
        for pool_name in self.pool_names:
            if self.cluster.pool_exists(pool_name):
                targets.append((pool_name, ""))
                if re.search(r"\.non-ec$", pool_name):
                    targets.append((pool_name, "multipart"))
        return targets

    def list_syncpool_objects(self, prefix: str = "") -> List[str]:
        """
        List object names in the sync pool namespace, optionally filtered by prefix.

        Args:
            prefix (str): Only return names starting with this

        Returns:
            List[str]: Matching object names
        """
        return [obj.key for obj in self.sync_ioctl.list_objects() if obj.key.startswith(prefix)]

    def write_syncpool_omap(self, object_name: str = "", key_name: str = "", contents: str = "") -> None:
        """
        Write omap to an object in the sync pool.

        Args:
            object_name (str): Name of the object to write omap data to
            key_name (str): Name of the omap key
            contents (str): Contents to store with the key
        """
        with rados.WriteOpCtx() as write_op:
            self.sync_ioctl.set_omap(write_op,(key_name, ),( contents, ))
            self.sync_ioctl.operate_write_op(write_op, object_name)

    def write_syncpool_omap_multi(self, object_name: str, entries: Dict[str, Dict], batch_size: int = 1000) -> None:
        """
        Write several omap key/value pairs (values JSON-encoded) to an object in the
        sync pool, in batches.

        Args:
            object_name (str): Name of the object to write omap data to
            entries (Dict[str, Dict]): Keys and values to write
            batch_size (int): Keys per write operation
        """
        items = list(entries.items())
        for start in range(0, len(items), batch_size):
            batch = items[start:start + batch_size]
            with rados.WriteOpCtx() as write_op:
                self.sync_ioctl.set_omap(write_op, tuple(k for k, _ in batch), tuple(json.dumps(v) for _, v in batch))
                self.sync_ioctl.operate_write_op(write_op, object_name)

    def read_syncpool_omap_vals(self, object_name: str) -> Dict:
        """
        Read all omap key/value pairs from an object in the sync pool

        Args:
            object_name (str): Name of the object to read omap data from

        Returns:
            Dict: Dictionary of key, value pairs
        """
        kvdata = {}
        last_omap_key = ""
        batch_size = 5000

        with rados.ReadOpCtx() as read_op:
            while True:
                omap_iterator, ret = self.sync_ioctl.get_omap_vals(
                    read_op,
                    start_after=last_omap_key,
                    filter_prefix="",
                    max_return=batch_size
                )

                if not ret==0:
                    logger.critical("Failed to setup omap data read.")
                    sys.exit(1)

                try:
                    self.sync_ioctl.operate_read_op(read_op, object_name)
                except rados.ObjectNotFound:
                    logger.error("Missing Object %s", object_name)
                    break

                omap_batch = list(omap_iterator)

                if not omap_batch:
                    break

                for k,v in omap_batch:
                    try:
                        kvdata[k] = json.loads(v)
                    except (json.JSONDecodeError, TypeError):
                        kvdata[k] = v

                last_omap_key = omap_batch[-1][0]

                # If we received fewer keys than max_return, we've reached the end
                if len(omap_batch) < batch_size:
                    break

        return kvdata

    def read_syncpool_omap_vals_by_keys(self, object_name: str = "", key_list: Tuple = () ) -> Dict:
        """
        Read the omap key, value pair(s) for a given object and key(s) in the sync pool

        Args:
            object_name (str): Name of the object to write omap data to
            key_list (tuple): Name(s) of the omap key(s) to return

        Returns:
            Dict: Dictionary of the key, value pair(s)
        """
        results = {}
        with rados.ReadOpCtx() as read_op:
            omap_iterator, _ret = self.sync_ioctl.get_omap_vals_by_keys(read_op, key_list)
            try:
                self.sync_ioctl.operate_read_op(read_op,object_name)
            except rados.ObjectNotFound:
                logger.debug("Object %s not found.", object_name)
            else:
                results = {key: json.loads(val.decode("utf-8")) for key, val in dict(omap_iterator).items()}

        return results

    def remove_syncpool_omap_keys(self, object_name: str = "", key_list: List = None) -> None:
        """
        Remove omap key, value pair(s) from a given object in the sync pool

        Args:
            object_name (str): Name of the object to write omap data to
            key_list (list): Name of the omap key(s) to remove
        """
        if not isinstance(key_list,List):
            return

        with rados.WriteOpCtx() as write_op:
            self.sync_ioctl.remove_omap_keys(write_op, tuple(key_list))
            try:
                self.sync_ioctl.operate_write_op(write_op, object_name)
            except rados.ObjectNotFound:
                logger.info("Primary results object not found: %s", object_name)

# End class CephClusterConnection
