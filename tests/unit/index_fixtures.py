"""
Bucket index entries and RGW manifests for the index shard tests ( --per-shard ):
the JSON 'radosgw-admin bi list' prints, and manifests as ceph-dencoder dumps them
( the fake ceph-dencoder decodes a manifest stored as that JSON: see support.Commands.dencoder ).
"""

import json
import struct

import support  # noqa: F401  ( module path )  # pylint: disable=unused-import
from rgw_gap_list.ceph.names import rgw_locator, rgw_oid

M = "m.1.1"


def rule(start_ofs, start_part_num=0, part_size=0, stripe=4):
    return {"start_part_num": start_part_num, "start_ofs": start_ofs, "part_size": part_size,
            "stripe_max_size": stripe, "override_prefix": ""}


def location(marker, name, ns="", instance=""):
    """A manifest's begin_iter location: an rgw_obj."""
    return {"location": {"obj": {"bucket": {"name": "b", "marker": marker},
                                 "key": {"name": name, "instance": instance, "ns": ns}}}}


def single_part(name, size, head=4, stripe=4, prefix=None, marker=M, instance=""):
    """
    A single-part object's manifest: head bytes in its head, the rest in stripes of
    '<prefix><n>'.  RGW gives every implicit manifest its rule, even with no tails.
    """
    return {"obj_size": size, "head_size": min(size, head), "max_head_size": head,
            "prefix": prefix or f".pfx_{name}_", "rules": [{"key": head, "val": rule(head, stripe=stripe)}],
            "tail_instance": "", "tail_placement": {"bucket": {"name": "b", "marker": marker}},
            "begin_iter": location(marker, name, instance=instance)}


def multipart(prefix, parts, part_size=6, stripe=4, marker=M):
    """A multipart object's manifest ( its head holds no data ): parts of part_size bytes."""
    return {"obj_size": parts * part_size, "head_size": 0, "max_head_size": 0, "prefix": prefix,
            "rules": [{"key": 0, "val": rule(0, 1, part_size, stripe)}], "tail_instance": "",
            "tail_placement": {"bucket": {"name": "b", "marker": marker}},
            "begin_iter": location(marker, f"{prefix}.1", "multipart")}


def upload_part(num, manifest, version=4):
    """An encoded RGWUploadPartInfo ( an upload meta object's 'part.N' omap value ), its manifest as JSON."""
    etag = b"0123456789abcdef0123456789abcdef"
    body = struct.pack("<IQ", num, manifest["obj_size"] if manifest else 0) + struct.pack("<I", len(etag)) + etag + b"\0" * 8
    if version >= 3:
        payload = json.dumps(manifest).encode()
        body += struct.pack("<BBI", 10, 6, len(payload)) + payload
    return struct.pack("<BBI", version, 2, len(body)) + body


def entry(name, instance="", flags=0, exists=True, kind="plain"):
    """A 'bi list' entry ( name as the index stores it, e.g. '_multipart_...' )."""
    return {"type": kind, "idx": name + ("\0v" + instance if instance else ""),
            "entry": {"name": name, "instance": instance, "flags": flags, "exists": exists,
                      "meta": {"category": 1, "size": 0, "etag": ""}}}


class IndexMixin:
    """For a ClusterTestCase: index shards and the RADOS objects behind them."""

    def put_object(self, name, size, marker=M, instance="", manifest=None, missing=(), ns=""):
        """An object's head ( with its manifest ) and tails in the data pool; returns its RADOS objects."""
        manifest = manifest or single_part(name, size, marker=marker, instance=instance)
        head = f"{marker}_{rgw_oid(name, ns, instance)}"
        locator = rgw_locator(marker, name, ns)
        oids = [head]
        if head not in missing:
            self.data.put(head, b"h" * manifest["head_size"], ns="", locator=locator,
                          xattrs={"user.rgw.manifest": json.dumps(manifest).encode()})
        n, offset = 1, manifest["max_head_size"]
        while manifest["rules"] and not manifest["rules"][0]["val"]["start_part_num"] and offset < size:
            tail = f"{marker}__shadow_{manifest['prefix']}{n}"
            oids.append(tail)
            if tail not in missing:
                self.data.put(tail, b"t" * min(manifest["rules"][0]["val"]["stripe_max_size"], size - offset))
            n, offset = n + 1, offset + manifest["rules"][0]["val"]["stripe_max_size"]
        return oids

    def shard(self, bucket, shard, entries, rc=0):
        """'bi list --shard-id' of an index shard answers entries."""
        self.commands.on("radosgw-admin", "bi", "list", f"--bucket={bucket}", f"--shard-id={shard}",
                         out=json.dumps(entries).encode(), rc=rc, err=b"some\nERROR: last line")
