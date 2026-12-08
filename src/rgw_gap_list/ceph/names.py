"""
RGW naming: bucket names, RADOS object names, locators and index keys of S3 objects.
"""

import re
from typing import Dict, Optional, Tuple


# RGW bucket names, including legacy names created before strict S3 naming
# (uppercase letters and underscores, up to 255 characters), with an optional
# "tenant/" prefix.  Names that don't fit are reported, not silently dropped.
BUCKET_NAME_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*/)?[A-Za-z0-9._-]{1,255}$")


def parse_index_key(key: str) -> Tuple[str, str]:
    """rgw_obj_key::parse_index_key: a bucket index key -> ( name, namespace )."""
    if not key.startswith("_"):
        return key, ""
    if key[1:2] == "_":
        return key[1:], ""
    pos = key.find("_", 1)
    if pos < 0:
        return key, ""
    return key[pos + 1:], key[1:pos]


def rgw_oid(name: str, ns: str, instance: str) -> str:
    """rgw_obj_key::get_oid: the RADOS object name of a key, without the bucket marker."""
    encode_instance = bool(instance) and instance != "null"
    if not ns and not encode_instance:
        return "_" + name if name.startswith("_") else name
    oid = "_" + ns
    if encode_instance:
        oid += ":" + instance
    return oid + "_" + name


def rgw_locator(marker: str, name: str, ns: str) -> str:
    """The RADOS locator of a head: '<marker>_<name>' for a name starting with '_' outside a namespace."""
    return marker + "_" + name if name.startswith("_") and not ns else ""


def rgw_key_str(name: str, instance: str) -> str:
    """An object key as 'bucket radoslist' prints it."""
    return f"{name}[{instance}]" if instance else name


def raw_oid(obj: Dict) -> str:
    """An rgw_obj ( ceph-dencoder JSON ) -> its RADOS object name."""
    key = obj["key"]
    return obj["bucket"]["marker"] + "_" + rgw_oid(key["name"], key.get("ns", ""), key.get("instance", ""))


def split_object_key(object_name: str) -> Tuple[str, Optional[str]]:
    """
    Split a 'bucket radoslist' object name into ( name, instance ): a version
    of an object in a versioned bucket is listed as 'name[instance]'.

    Args:
        object_name (str): Object name field from 'bucket radoslist'

    Returns:
        Tuple[str, Optional[str]]: The name and the instance, or ( object_name, None )
    """
    if object_name.endswith("]") and "[" in object_name:
        name, instance = object_name[:-1].rsplit("[", 1)
        if instance:
            return name, instance
    return object_name, None


def is_head_object(rados_object: str, object_name: str, bucket_marker: str) -> bool:
    """
    Whether a RADOS object is the head of an S3 object: '<marker>_<name>' ( a name
    starting with '_' gets one more '_' ), or for a version, listed as
    'name[instance]', '<marker>__:<instance>_<name>' ( the 'null' version uses the
    plain form ).  Anything else ( '__shadow_', '__multipart_', or a tail named for
    the source bucket of a copy ) is a tail.

    Args:
        rados_object (str): RADOS object name, from 'bucket radoslist'
        object_name (str): S3 object name, from 'bucket radoslist'
        bucket_marker (str): The bucket's marker

    Returns:
        bool: True for a head object
    """
    def plain(name: str) -> str:
        return f"{bucket_marker}_{'_' + name if name.startswith('_') else name}"

    if rados_object == plain(object_name):
        return True
    name, instance = split_object_key(object_name)
    if instance is None:
        return False
    if instance == "null":
        return rados_object == plain(name)
    return rados_object == f"{bucket_marker}__:{instance}_{name}"


def head_locator(rados_object: str, object_name: str, bucket_marker: Optional[str] = None) -> str:
    """
    The RADOS locator of a head object.  RGW stores the head of an object whose
    name starts with '_' under the locator '<marker>_<name>' ( rgw_obj_key::get_loc,
    get_obj_bucket_and_oid_loc ), so it is placed by that, not by its own name,
    and a stat without it looks in the wrong placement group.  Tails ( in a
    namespace ) and other heads have no locator.

    Args:
        rados_object (str): RADOS object name, from 'bucket radoslist'
        object_name (str): S3 object name, from 'bucket radoslist'
        bucket_marker (Optional[str]): The bucket's marker; None to take it from
            the head's name ( for recorded gaps )

    Returns:
        str: The locator, or "" for none
    """
    name, instance = split_object_key(object_name)
    forms = [(object_name, f"__{object_name}")]   # The plain head of a name starting with '_'
    if instance is not None:
        forms.append((name, f"__{name}" if instance == "null" else f"__:{instance}_{name}"))
    for s3_name, suffix in forms:
        if not s3_name.startswith("_") or not rados_object.endswith(suffix):
            continue
        marker = rados_object[:-len(suffix)]
        if marker and (bucket_marker is None or marker == bucket_marker):
            return f"{marker}_{s3_name}"
    return ""
