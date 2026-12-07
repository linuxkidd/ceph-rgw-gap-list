# Gaps (missing RADOS objects)

[⬆ Contents](../README.md#contents) · [← Scanning](scanning.md) · [Repeated data: detection →](repeated-data.md)

A **gap** is a RADOS object that RGW's manifest of an S3 object names, as listed by `radosgw-admin bucket radoslist`, but that doesn't exist in any of the configured data pools: reading the object fails. Each is recorded under its S3 object, and `-g` lists it as:

```
s3://<bucket>/<object> MISSING <RADOS object>
```

`-x` stats each one again and lists those still missing (`STILL MISSING`). See [Reports and verification](reports.md).

## What is not a gap

The head of an object whose name starts with `_` is stored under a RADOS locator (`<marker>_<name>`), so it is stat'd (and, when checking or repairing repeated data, read and written) with that locator. `bucket radoslist` (seen with Ceph 19.2.1) also lists RADOS objects that RGW never creates: the head of each delete marker, and for a versioned object whose name starts with `_`, its OLH under the index's escaped name. Once confirmed (from the bucket index, or by finding the OLH under its own name), these are not recorded as gaps, and `-x` drops any that earlier versions recorded. So `rgw-gap-verify-versioned.sh` is needed only for `-g` output of results from earlier versions.

## Delete markers in results from earlier versions

`usr/bin/rgw-gap-verify-versioned.sh` drops the delete markers that versions before 5.8.1 recorded as gaps, from text output:

```bash
rgw-gap-list -g | rgw-gap-verify-versioned.sh
```

A version head with no index entry, or a head of an unversioned object, is printed with the prefix `Not Versioned Instance: `: a real gap. A tail object (`__multipart_`, `__shadow_`) is printed with the prefix `Unverified Tail Object: `: its name doesn't say which version it belongs to, so treat it as a real gap.

## What to do about a gap

The tool doesn't repair gaps: the data is gone from RADOS. Restore the object from a backup or upload it again, then check with `-x`.

## Limitations and known issues

- A gap is found by `stat`: only an object's existence is checked, not its size or data (see [Repeated data: detection](repeated-data.md) for one kind of data damage that is checked).
- Results are as of the bucket's last scan. Run `-x` to check them again before acting on them.
- `rgw-gap-verify-versioned.sh` reads text output only (not `-j`), and can't verify tail objects.

---

[⬆ Contents](../README.md#contents) · [← Scanning](scanning.md) · [Repeated data: detection →](repeated-data.md)
