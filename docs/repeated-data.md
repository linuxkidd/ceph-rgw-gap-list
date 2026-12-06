# Repeated data: detection

[⬆ Contents](../README.md#contents) · [← Gaps (missing RADOS objects)](gaps.md) · [Repeated data: source search and repair →](repeated-data-repair.md)

## The bug (issue #16)

On some Ceph versions an S3 CopyObject writes a damaged copy: from `rgw_get_obj_max_req_size` bytes on (the **period**, 4 MiB by default), the data of its head RADOS object repeats its first period bytes over and over. For a 10 MiB source, with `rgw_max_chunk_size` 16M, the copy is `src[0:4M] + src[0:4M] + src[0:2M]`. The copy keeps the source's size and ETag, and RGW serves the wrong data without an error (a client that checks a checksum stored at upload, such as a recent AWS CLI, fails the GET). It was reported (issue #16) on a cluster running 20.2.1 with `rgw_max_chunk_size` 16M and `rgw_get_obj_max_req_size` 4M; upstream 20.2.1 does not have the bug, so that is likely a build carrying the backport below.

The cause is `DataProcessorFilter::handle_data` (`src/rgw/rgw_op.h`), which copied each read from the start of its buffer (`bl.begin()`) instead of from its offset in it (`bl.begin(bl_ofs)`). It came in with Ceph commit 81145b1a129 (`rgw: introduce DataProcessorFilter`; Tentacle backport 37695c70d5b) and was fixed in dfdbb84a19c (Tentacle backport 1be6f3a596e). A copy that goes through this filter reads the source's head from a single prefetched buffer, `rgw_get_obj_max_req_size` bytes at a time, so each read after the first copies the first period again. Tail RADOS objects are read into buffers of their own and are never damaged. So:

- Damage needs `rgw_max_chunk_size` larger than `rgw_get_obj_max_req_size`. With both at their 4M default, no head is larger than the period.
- A single-part object larger than the period and no larger than `rgw_max_chunk_size` (all head, no tail) is damaged from the period to its end. A copy onto itself damages the original.
- A larger single-part object (a head and tails) is normally copied by copying its head directly and sharing its tails, and is not damaged. But `RGWRados::copy_obj` rewrites the whole object through the faulty filter when:
  - the copy changes the placement rule or storage class (for example a CopyObject with `x-amz-storage-class`, often used to move an object to another storage class), or the data pool;
  - the source's head is larger than the destination's `rgw_max_chunk_size` (for example after the chunk size was lowered);
  - the source is encrypted, or the copy requests encryption (SSE-C, SSE-S3, SSE-KMS). Encrypted objects can't be checked from RADOS, so these copies are not detected.

  Such a copy gets new tails, intact, and a head damaged from the period to `rgw_max_chunk_size`. That is why `--check-repeat` also checks objects with tails, and why a hit can be an object with tails: it is only listed when its head repeats and its MD5 differs from its ETag, so a hit is real damage. An intact object costs two 64 KiB reads.
- Multipart objects are not affected: their head holds no data.

Affected upstream releases:

| Release | Status |
|---|---|
| 19.x (Squid), 20.0.0 – 20.2.2 | not affected |
| **20.2.3, 20.2.4** (Tentacle) | **affected** |
| 20.2.5 and later | fixed |
| **21.0.0** (development) | **affected** |
| 21.0.1 and later | fixed |

Downstream builds may carry the backports under other version numbers. Copies made while the cluster ran an affected version stay damaged after an upgrade: check the RGW versions your cluster has run, not only the current one.

## Checking for it: `--check-repeat`

The check reads data, so it is opt-in:

```bash
rgw-gap-list --check-repeat
rgw-gap-list --check-repeat --rgw_get_obj_max_req_size 4M
```

- Each single-part object whose head is larger than the period is checked on separate threads while the scan goes on. 64 KiB is read at offset 0 and at the period. If they differ (nearly every object), the object is fine. Only if they match is the head checked: every period-sized block of the head must repeat the first. Then the whole object (head and any tails) is hashed, and its MD5 must differ from the ETag. The tails are read only because the ETag covers them; they are not damaged. Data that repeats by itself (such as zeros) matches its ETag and is not reported. The ETag is read again afterwards, so an object rewritten meanwhile is never reported.
- `--rgw_get_obj_max_req_size` sets the period. If the cluster's value has since been changed (for example as a workaround), give the value the copies were made with.
- Compressed and encrypted objects (including SSE-C) can't be checked from RADOS, because their stored data is not the object's data.
- `-g` lists damaged objects as `s3://<bucket>/<object> REPEATED DATA <head> <size> period <period>`, and `-x` checks them again (dropping those whose data now matches the ETag, or that are gone). See the [Worked example](example.md) for what each command prints.
- `-r` shows, per bucket scanned with `--check-repeat`, how many objects were found and how many were checked (and any that couldn't be read), and when it was last checked. Each version in a versioned bucket is checked on its own, and is reported as `<object>[<version id>]`.
- `--promexport` exports `rgw_gap_repeated_data_objects` per bucket.

Each bucket's repeated data check is scheduled on its own, apart from the gap scan: see [When buckets are checked](scanning.md#when-buckets-are-checked).

Damaged objects can be confirmed and repaired: see [Repeated data: source search and repair](repeated-data-repair.md).

## Limitations and known issues

- Compressed and encrypted objects (including SSE-C) are not checked, and copies made with encryption are not detected.
- Only the repeat pattern of this bug is detected (the head repeating its first period). Other damage of the data is not.
- The period must be the `rgw_get_obj_max_req_size` the copies were made with. Copies made under several values need a run with each.
- Data that repeats by itself and matches its ETag (such as zeros) is never reported, damaged or not, because it is identical to the source.
- The check reads data: two 64 KiB reads for each single-part object larger than the period, and the whole object for each that repeats.

---

[⬆ Contents](../README.md#contents) · [← Gaps (missing RADOS objects)](gaps.md) · [Repeated data: source search and repair →](repeated-data-repair.md)
