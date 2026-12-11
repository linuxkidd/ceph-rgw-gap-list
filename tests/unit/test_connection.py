"""rgw_gap_list.ceph.connection: CephClusterConnection over the fake librados."""

import errno
import json
import os
import tempfile
import unittest
from unittest import mock

import support  # noqa: I100  ( first: the module path )
import rados  # noqa: E402  ( the fake )
from support import DATA_POOL, INDEX_POOL, NAMESPACE, NONEC_POOL
from rgw_gap_list.ceph.connection import CephClusterConnection


def connection(pools=(DATA_POOL,), required=False, **kw):
    return CephClusterConnection(ceph_conf="/dev/null", client_name="client.admin", pool_names=list(pools),
                                 sync_pool=kw.pop("sync_pool", INDEX_POOL), namespace=kw.pop("namespace", NAMESPACE),
                                 pools_required=required, **kw)


class ConnectTest(unittest.TestCase):
    def setUp(self):
        self.cluster = rados.reset()
        self.cluster.pool(DATA_POOL)
        self.cluster.pool(INDEX_POOL)

    def test_opens_pools(self):
        with connection() as ceph:
            self.assertEqual(len(ceph.pool_ioctl), 1)
            self.assertEqual(len(ceph.loc_ioctl), 1)
            self.assertEqual(ceph.sync_ioctl.get_namespace(), NAMESPACE)
        self.assertTrue(all(i.closed for i in ceph.pool_ioctl + ceph.loc_ioctl + [ceph.sync_ioctl]))
        self.assertEqual(self.cluster.rados[-1].state, "shutdown")

    def test_keyring_passed_to_librados(self):
        with connection(client_keyring="/etc/ceph/k"):
            pass
        self.assertEqual(self.cluster.rados[-1].conf, {"keyring": "/etc/ceph/k"})

    def test_empty_namespace_not_set(self):
        with connection(namespace="") as ceph:
            self.assertEqual(ceph.sync_ioctl.get_namespace(), "")

    def test_non_ec_pool_gets_multipart_namespace(self):
        self.cluster.pool(NONEC_POOL)
        with connection(pools=(DATA_POOL, NONEC_POOL)) as ceph:
            self.assertEqual([i.get_namespace() for i in ceph.pool_ioctl], ["", "", "multipart"])
            self.assertEqual([i.pool.name for i in ceph.pool_ioctl], [DATA_POOL, NONEC_POOL, NONEC_POOL])
            self.assertEqual(len(ceph.loc_ioctl), 3)
            self.assertEqual(ceph.data_targets(), [(DATA_POOL, ""), (NONEC_POOL, ""), (NONEC_POOL, "multipart")])

    def test_missing_default_pool_skipped(self):
        with self.assertLogs("rgw-gap-list", "ERROR") as logs, connection(pools=(DATA_POOL, NONEC_POOL)) as ceph:
            self.assertEqual(len(ceph.pool_ioctl), 1)
            self.assertEqual(ceph.data_targets(), [(DATA_POOL, "")])
        self.assertIn("not present, skipping", logs.output[0])

    def test_missing_required_pool_exits(self):
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit) as exit_:
            with connection(pools=(DATA_POOL, "nope"), required=True):
                pass
        self.assertEqual(exit_.exception.code, 1)

    def test_no_pools_exits(self):
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            with connection(pools=("nope",)):
                pass

    def test_missing_sync_pool_exits(self):
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs, self.assertRaises(SystemExit):
            with connection(sync_pool="nope"):
                pass
        self.assertIn("Sync Pool nope not present", logs.output[0])

    def test_connect_failure_exits(self):
        self.cluster.connect_error = rados.TimedOut("timed out")
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            with connection():
                pass


    def test_close_errors_ignored(self):
        with mock.patch.object(rados.Ioctx, "close", side_effect=rados.Error("x")), \
                mock.patch.object(rados.Rados, "shutdown", side_effect=rados.Error("y")), \
                self.assertLogs("rgw-gap-list", "INFO") as logs:
            with connection():
                pass
        self.assertIn("Connection to the Ceph cluster closed.", logs.output[-1])

class KeyringTest(unittest.TestCase):
    """check_keyring: fail fast, rather than let librados retry for 300s."""

    def setUp(self):
        self.cluster = rados.reset()
        self.cluster.pool(DATA_POOL)
        self.cluster.pool(INDEX_POOL)
        self.cluster.conf["auth_client_required"] = "cephx"
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def keyring(self, text, name="keyring"):
        path = os.path.join(self.tmp.name, name)
        with open(path, "wb") as f:
            f.write(text if isinstance(text, bytes) else text.encode())
        return path

    def assert_connects(self):
        with connection() as ceph:
            self.assertEqual(len(ceph.pool_ioctl), 1)

    def assert_exits(self, pattern):
        with self.assertLogs("rgw-gap-list", "CRITICAL") as logs, self.assertRaises(SystemExit):
            with connection():
                pass
        self.assertRegex(logs.output[0], pattern)

    def test_no_cephx(self):
        self.cluster.conf["auth_client_required"] = "none"
        self.assert_connects()

    def test_key_in_conf(self):
        self.cluster.conf["key"] = "AQ..."
        self.assert_connects()

    def test_keyring_with_the_client(self):
        self.cluster.conf["keyring"] = "/nonexistent/k, " + self.keyring("[client.admin]\n\tkey = AQ==\n")
        self.assert_connects()

    def test_keyring_without_the_client(self):
        path = self.keyring("[client.other]\n\tkey = AQ==\n")
        self.cluster.conf["keyring"] = path
        self.assert_exits(rf"No keyring with a key for client.admin was found: {path} \( no client.admin entry \)")

    def test_no_keyring_found(self):
        self.cluster.conf["keyring"] = "/nonexistent/a,/nonexistent/b"
        self.assert_exits("Searched: /nonexistent/a,/nonexistent/b")

    def test_binary_keyring(self):
        self.cluster.conf["keyring"] = self.keyring(b"\x01\x02\xffadmin\x00\x9f", "keyring.bin")
        self.assert_connects()

    def test_keyfile(self):
        self.cluster.conf["keyfile"] = self.keyring("AQ==", "keyfile")
        self.assert_connects()

    def test_missing_keyfile(self):
        self.cluster.conf["keyfile"] = "/nonexistent/keyfile"
        self.assert_exits("keyfile /nonexistent/keyfile for client.admin is missing")

    def test_name_from_conf(self):
        self.cluster.conf["name"] = "client.rgw"
        self.cluster.conf["keyring"] = self.keyring("[client.rgw]\nkey = AQ==\n")
        self.assert_connects()


    def test_unreadable_conf_option(self):
        # An option librados can't give is read as unset: here, no cephx
        with mock.patch.object(rados.Rados, "conf_get", side_effect=rados.Error("x")):
            self.assert_connects()

    def test_unreadable_keyring(self):
        directory = os.path.join(self.tmp.name, "a-directory")
        os.mkdir(directory)
        self.cluster.conf["keyring"] = directory
        self.assert_exits(rf"{directory} \( not readable: Is a directory \)")

class DataPoolTest(support.ClusterTestCase):
    pools = (DATA_POOL, NONEC_POOL)

    def stat_rvs(self, ops):
        return [op.get_return_value() for op in ops]

    def test_async_stat_pool_selection(self):
        self.data.put("obj")
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("obj")), [0, -errno.ENOENT, -errno.ENOENT])
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("obj", 0)), [0])
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("obj", 1)), [-errno.ENOENT, -errno.ENOENT])
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("obj", 2)), [-errno.ENOENT])

    def test_async_stat_multipart_namespace(self):
        self.cluster.pool(NONEC_POOL).put("part", ns="multipart")
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("part")), [-errno.ENOENT, -errno.ENOENT, 0])

    def test_async_stat_with_locator(self):
        self.data.put("m___obj", locator="m__obj")
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("m___obj", 0)), [-errno.ENOENT])
        self.assertEqual(self.stat_rvs(self.ceph.async_stat_datapool_object("m___obj", 0, "m__obj")), [0])

    def test_async_stat_later_pools_of_one(self):
        self.ceph.pool_ioctl = self.ceph.pool_ioctl[:1]
        self.assertEqual(self.ceph.async_stat_datapool_object("obj", 1), [])

    def test_async_stat_needs_a_connection(self):
        self.ceph.cluster = None
        with self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(RuntimeError):
            self.ceph.async_stat_datapool_object("obj")

    def test_aio_stat_callback(self):
        self.data.put("obj", b"12345")
        got = []
        self.ceph.aio_stat_first_pool("obj", lambda c, size, mtime: got.append((c.get_return_value(), size)))
        self.ceph.aio_stat_pool("nope", 1, lambda c, size, mtime: got.append((c.get_return_value(), size)))
        self.data.put("m___o", b"1", locator="m__o")
        self.ceph.aio_stat_pool("m___o", 0, lambda c, size, mtime: got.append((c.get_return_value(), size)), "m__o")
        self.assertEqual(got, [(0, 5), (-errno.ENOENT, None), (0, 1)])

    def test_stat_object(self):
        self.cluster.pool(NONEC_POOL).put("obj", b"123")
        self.assertEqual(self.ceph.stat_object("obj"), ("found", 3))
        self.assertEqual(self.ceph.stat_object("nope"), ("missing", 0))
        self.data.put("m___o", b"12", locator="m__o")
        self.assertEqual(self.ceph.stat_object("m___o", "m__o"), ("found", 2))
        self.assertEqual(self.ceph.stat_object("m___o"), ("missing", 0))
        self.data.faults[("stat", "bad")] = rados.Error("EIO")
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.assertEqual(self.ceph.stat_object("bad"), ("error", 0))

    def test_has_xattr(self):
        self.data.put("obj", xattrs={"user.rgw.olh.info": b"x"})
        self.data.put("m___o", locator="m__o", xattrs={"a": b"1"})
        self.assertTrue(self.ceph.has_xattr("obj", "user.rgw.olh.info"))
        self.assertFalse(self.ceph.has_xattr("obj", "other"))
        self.assertFalse(self.ceph.has_xattr("nope", "user.rgw.olh.info"))
        self.assertTrue(self.ceph.has_xattr("m___o", "a", "m__o"))
        self.data.faults[("get_xattr", "bad")] = rados.Error("EIO")
        with self.assertLogs("rgw-gap-list", "WARNING"):
            self.assertIsNone(self.ceph.has_xattr("bad", "a"))

    def test_open_data_ioctxs(self):
        ioctxs = self.ceph.open_data_ioctxs()
        self.assertEqual([i.pool.name for i in ioctxs], [DATA_POOL, NONEC_POOL])
        self.ceph.pool_names = ["nope"]
        with self.assertLogs("rgw-gap-list", "WARNING"), self.assertRaises(RuntimeError):
            self.ceph.open_data_ioctxs()

    def test_null_cb(self):
        self.assertIsNone(self.ceph.null_cb(1, 2, 3))


class SyncPoolTest(support.ClusterTestCase):
    def test_write_read_stat_remove(self):
        self.ceph.write_syncpool_object_data("obj", json.dumps({"a": 1}))
        self.assertTrue(self.ceph.stat_syncpool_object("obj"))
        self.assertEqual(self.ceph.read_syncpool_object_data("obj"), {"a": 1})
        self.assertEqual(self.sync_names(), ["obj"])   # In the namespace
        self.ceph.write_syncpool_object_data("raw", b"not json")
        self.assertEqual(self.ceph.read_syncpool_object_data("raw"), "not json")
        self.ceph.remove_syncpool_object("obj")
        self.assertFalse(self.ceph.stat_syncpool_object("obj"))
        self.ceph.remove_syncpool_object("obj")   # Already gone: fine

    def test_omap_read_setup_failure_exits(self):
        with mock.patch.object(rados.Ioctx, "get_omap_vals", return_value=(None, -5)), \
                self.assertLogs("rgw-gap-list", "CRITICAL"), self.assertRaises(SystemExit):
            self.ceph.read_syncpool_omap_vals("o")

    def test_read_missing_raises(self):
        with self.assertRaises(rados.ObjectNotFound):
            self.ceph.read_syncpool_object_data("nope")

    def test_list_with_prefix(self):
        for name in ("results", "results.b.1", "results.c.1", "sync"):
            self.ceph.write_syncpool_object_data(name, "")
        self.assertEqual(sorted(self.ceph.list_syncpool_objects("results.")), ["results.b.1", "results.c.1"])
        self.assertEqual(len(self.ceph.list_syncpool_objects()), 4)

    def test_omap(self):
        self.ceph.write_syncpool_omap("o", "k1", json.dumps({"v": 1}))
        self.ceph.write_syncpool_omap_multi("o", {f"k{i}": {"v": i} for i in range(2, 7)}, batch_size=2)
        vals = self.ceph.read_syncpool_omap_vals("o")
        self.assertEqual(vals, {f"k{i}": {"v": i} for i in range(1, 7)})
        self.assertEqual(self.ceph.read_syncpool_omap_vals_by_keys("o", ("k2", "k9")), {"k2": {"v": 2}})
        self.ceph.remove_syncpool_omap_keys("o", ["k1", "k2"])
        self.assertNotIn("k1", self.ceph.read_syncpool_omap_vals("o"))
        self.ceph.remove_syncpool_omap_keys("o", ("k3",))   # Not a list: ignored
        self.assertIn("k3", self.ceph.read_syncpool_omap_vals("o"))

    def test_omap_read_in_batches(self):
        entries = {f"key{i:05d}": {"i": i} for i in range(5003)}
        self.ceph.write_syncpool_omap_multi("big", entries)
        self.assertEqual(self.ceph.read_syncpool_omap_vals("big"), entries)

    def test_omap_non_json_value_kept(self):
        self.index.put("o", ns=support.NAMESPACE, omap={"k": b"plain"})
        self.assertEqual(self.ceph.read_syncpool_omap_vals("o"), {"k": b"plain"})

    def test_omap_of_missing_object(self):
        with self.assertLogs("rgw-gap-list", "ERROR"):
            self.assertEqual(self.ceph.read_syncpool_omap_vals("nope"), {})
        self.assertEqual(self.ceph.read_syncpool_omap_vals_by_keys("nope", ("k",)), {})
        with self.assertLogs("rgw-gap-list", "INFO"):
            self.ceph.remove_syncpool_omap_keys("nope", ["k"])

    def test_exclusive_lock(self):
        self.assertTrue(self.ceph.lock_syncpool_object("lock.b", "n", "me", 120))
        self.assertTrue(self.sync_object("lock.b") is not None)   # Created by the lock
        self.assertFalse(self.ceph.lock_syncpool_object("lock.b", "n", "other", 120))
        self.assertTrue(self.ceph.lock_syncpool_object("lock.b", "n", "me", 120, renew=True))
        self.ceph.unlock_syncpool_object("lock.b", "n", "me")
        self.assertTrue(self.ceph.lock_syncpool_object("lock.b", "n", "other", 120))
        self.ceph.unlock_syncpool_object("lock.b", "n", "me")   # Not held: fine

    def test_shared_lock(self):
        self.assertTrue(self.ceph.lock_syncpool_object("lock.b", "n", "a", 120, shared=True))
        self.assertTrue(self.ceph.lock_syncpool_object("lock.b", "n", "b", 120, shared=True))
        self.assertFalse(self.ceph.lock_syncpool_object("lock.b", "n", "c", 120))
        self.assertTrue(self.ceph.lock_syncpool_object("lock.b", "n", "a", 120, renew=True, shared=True))


if __name__ == "__main__":
    unittest.main()
