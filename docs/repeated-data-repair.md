# Repeated data: source search and repair

[⬆ Contents](../README.md#contents) · [← Repeated data: detection](repeated-data.md) · [Reports and verification →](reports.md)

Once a scan with `--check-repeat` has found objects with [repeated data](repeated-data.md), `-x --source-search` confirms each one and looks for an intact source, and `-x --repair` writes the repair. See the [Worked example](example.md) for the output of each step.

## Source search (dry run)

`-x --source-search` confirms each one and looks for an intact copy of the data. It writes nothing:

```bash
rgw-gap-list -x --source-search
rgw-gap-list -x --source-search -j > repeated-data.json
```

- It reads the object's manifest (`radosgw-admin object stat`) and its data. The object is **CONFIRMED** if the MD5 of its data differs from its ETag and its head repeats every period. It is **NOT CONFIRMED** if its data matches the ETag, or doesn't repeat (other damage). The other outcomes are **GONE**, **SKIPPED** (multipart, compressed or encrypted) and **ERROR**.
- A damaged copy shares nothing with its source, so the source is found through the data. The object's bucket index is listed once per batch (`bi list`, one index shard at a time) for objects with the same ETag and size, and each one's data is read. If a listing can't be completed, the source is reported as ERROR rather than NOT FOUND. **INTACT** names one whose MD5 matches the ETag. **DAMAGED** means only other damaged copies were found. **NOT FOUND** means none was found, as for a copy made onto itself. When the bucket holds no intact source, a warning is logged.
- Each result is printed under its object (`  check <time>: CONFIRMED ...; source: INTACT ...; repair: READY ...`) and stored with the bucket's results: `-g` shows each object's last check, and `-r` and `--promexport` (`rgw_gap_repeated_data_checks`) count the outcomes. Stored checks are removed when the bucket is checked for repeated data again, and by `-d`.

## Repairing repeated data (RADOS level)

`rgw-gap-list` can repair a damaged object without S3 access. It writes the first head-size bytes of an INTACT source's data over the damaged head's data. Only the head is written: the head's xattrs (manifest, ETag, ACL, metadata) are kept, and the tails (intact) and the bucket index are not touched.

```bash
rgw-gap-list -x --source-search                                    # dry run: shows each planned repair
rgw-gap-list -x --repair                                           # writes them
rgw-gap-list -x --repair -b dst-bucket --source-bucket src-bucket   # also search the bucket they were copied from
rgw-gap-list -x                                                    # repaired objects are dropped
```

- Every confirmed object with an INTACT source is planned as **READY** (showing the source and the exact write) or **NOT REPAIRABLE**, with the reason.
- `--source-bucket` searches one more bucket for sources, for copies made from another bucket. It is accepted only with `-x --repair` and a single bucket in `-b`.
- Nothing is written without `--repair`. Before writing, the source's data is read again and must still match the ETag, and the damaged head must be unchanged since it was checked.
- The write is guarded by the head's RADOS object version, so an object that RGW rewrites in the meantime is never overwritten (**FAILED**, not written). After the write, the head is read back and the whole object's MD5 is checked against its ETag (**REPAIRED**, MD5 verified).
- Each repair is logged at WARNING (shown with `-v`) and stored with the bucket's results like any check.
- Stop new damage first. In a multisite configuration a RADOS write is not logged for sync, so check each zone on its own.

## Repairing while scanning

A scan can repair what it finds, without review, so it needs `--check-repeat` and `--yes-i-really-really-mean-it`:

```bash
rgw-gap-list --check-repeat --repair --yes-i-really-really-mean-it
```

When a bucket's scan ends, its damaged objects are handed to a separate thread, which checks, searches and repairs them as above while the scan moves on to the next bucket. The scan never waits for it. At the end, the process waits for the thread to finish the queued buckets. If it is stopped (a signal), queued buckets are left unchecked: run `-x --repair` for them.

Results and checks stored by 5.7 / 5.8 are ignored, and removed when the bucket is rescanned or by `-d`.

## Limitations and known issues

- **Only an identical source helps.** A source must have the same ETag and size and be intact. Without one (for example a copy made onto itself), the object is reported `NOT FOUND` and can't be repaired here: restore it from a backup or upload it again.
- **Which buckets are searched.** The source search covers the object's own bucket, plus one more with `--source-bucket` (with `-x --repair` and a single `-b` bucket). A copy made from another bucket needs a run for each source bucket.
- **2³¹ − 1 index entries per index shard.** In newer Ceph builds (Ceph `main`, and some downstream 20.2 builds), `radosgw-admin bi list` stops at `--max-entries`, and 2,147,483,647 is the most it takes. The source search lists the index one shard at a time, so this applies to each shard; an unsharded index is listed whole, so it applies to the whole bucket. A listing that returns that many entries is reported as a source search **ERROR** (possibly incomplete), never as `NOT FOUND`. Older releases have no such limit.
- **Multisite.** A RADOS write is not logged for sync: repair each zone on its own.
- **Compressed and encrypted objects** are `SKIPPED`: their stored data is not the object's data.
- **Repairing while scanning** is stopped by a signal: buckets still queued are left unchecked. Run `-x --repair` for them.
- **Stop new damage first** (upgrade RGW to a fixed release): a repaired object copied again with an affected build is damaged again.

---

[⬆ Contents](../README.md#contents) · [← Repeated data: detection](repeated-data.md) · [Reports and verification →](reports.md)
