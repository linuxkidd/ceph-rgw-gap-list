# Worked example

[⬆ Contents](../README.md#contents) · [← Reports and verification](reports.md) · [Prometheus exporter →](prometheus.md)

These samples come from a bucket `media` with three damaged copies (10 MiB objects, the default 4 MiB period) and one gap:

- `videos/intro-copy.mp4` was copied from `videos/intro.mp4`, which is still in the bucket and intact: **a source is available**.
- `archive/2025/report.pdf` was copied onto itself, so no intact copy exists anywhere: **no source is available**.
- `branding/logo.png` was copied from `logo.png` in another bucket, `assets`: no source is found in its own bucket, but one is found with `--source-bucket assets`.
- `docs/manual.pdf` has a missing RADOS object (a gap).

The commands are run in the order shown. Log lines go to stderr; reports go to stdout. Without `-v` only the run summary (CRITICAL) is logged.

## The scan

```
$ rgw-gap-list --check-repeat -b media
2026-12-04 10:25:30,703 48213.rgw-node1 CRITICAL - Run complete: 1 bucket(s) scanned ( gaps and repeated data: 1 ), 0 skipped
```

`-r` shows how many objects were found with repeated data, how many were checked, and when the bucket was last checked:

```
$ rgw-gap-list -r
No active hosts.

Bucket State:
  media:: Object Count: (6/6), Rados Count: 8, Last Scan Completed: 2026-12-04 10:25:30 in 00:00:00.080 (100.0 obj/s), found 1 S3 / 1 rados gaps, 3 repeated data of 5 checked. Repeated data checked: 2026-12-04 10:25:30.
```

## `-g`: the stored results

Each damaged object is listed as `REPEATED DATA <head RADOS object> <size> period <period>`; each gap as `MISSING <RADOS object>`:

```
$ rgw-gap-list -g
s3://media/docs/manual.pdf MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/videos/intro-copy.mp4 REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4 10485760 period 4194304
s3://media/archive/2025/report.pdf REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
s3://media/branding/logo.png REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png 10485760 period 4194304
Missing 1 rados objects
Repeated data: 3 S3 objects
```

## `-x`: check again

Each listed object is checked again. One whose data now matches its ETag, or that is gone, is dropped; those still damaged are listed as `STILL REPEATED DATA`:

```
$ rgw-gap-list -x
s3://media/docs/manual.pdf STILL MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/videos/intro-copy.mp4 STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4 10485760 period 4194304
s3://media/archive/2025/report.pdf STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
s3://media/branding/logo.png STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png 10485760 period 4194304
Verified Missing 1 rados objects
Verified Repeated data: 3 S3 objects
```

## `-x --source-search`: confirm and plan, writing nothing

Each object gets a `check` line: whether the damage is CONFIRMED, the source search (INTACT, DAMAGED or NOT FOUND, and the buckets searched) and, when there is an intact source, the planned repair (READY):

```
$ rgw-gap-list -x --source-search
s3://media/docs/manual.pdf STILL MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/videos/intro-copy.mp4 STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 33819138b6f0b670f6c6274fa28180d9, ETag 2a0754c35a75dcc0735d9147780c7939, repeats every 4194304 bytes; source: INTACT s3://media/videos/intro.mp4; repair: READY, would write 10485760 bytes from s3://media/videos/intro.mp4 to 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4
s3://media/archive/2025/report.pdf STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 d5f682eb3fb5a03157b8fdf310f7bfd0, ETag f3e24b482b7937e8d895e0a04af1593e, repeats every 4194304 bytes; source: NOT FOUND (searched media)
s3://media/branding/logo.png STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 4b82f5a12989a275c4128b63fbae0391, ETag dc597a88fb3bc3b70c1abe15793f3e74, repeats every 4194304 bytes; source: NOT FOUND (searched media)
Verified Missing 1 rados objects
Verified Repeated data: 3 S3 objects
Repeated data checked: 3, CONFIRMED: 3
Repairs: READY: 1  ( dry run: add --repair to write )
```

With `-j`, each object's check is under `repeated_data.check` (excerpt):

```json
{
  "repeated_data_checks": {
    "counts": {
      "CONFIRMED": 3
    },
    "repairs": {
      "READY": 1
    },
    "repaired": []
  },
  "gap_results": {
    "media": {
      "videos/intro-copy.mp4": {
        "repeated_data": {
          "...": "...",
          "check": {
            "...": "...",
            "status": "CONFIRMED",
            "source": {
              "status": "INTACT",
              "objects": [
                {
                  "object": "s3://media/videos/intro.mp4",
                  "bucket": "media",
                  "key": "videos/intro.mp4",
                  "head_object": "9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro.mp4"
                }
              ],
              "damaged_copies": [],
              "searched": [
                "media"
              ]
            },
            "repair": {
              "status": "READY",
              "dest_head": "9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4",
              "bytes": 10485760,
              "source": "s3://media/videos/intro.mp4",
              "source_head": "9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro.mp4",
              "source_bucket": "media",
              "source_key": "videos/intro.mp4"
            }
          }
        }
      },
      "archive/2025/report.pdf": {
        "repeated_data": {
          "...": "...",
          "check": {
            "...": "...",
            "status": "CONFIRMED",
            "source": {
              "status": "NOT FOUND",
              "searched": [
                "media"
              ]
            }
          }
        }
      }
    }
  }
}
```

## `-x --repair`: repair those with an intact source

Only `videos/intro-copy.mp4` has an intact source in its bucket, so only it is written. It is listed as `REPAIRED REPEATED DATA`, and is dropped from the count of damaged objects. With `-v` each repair, and each object without an intact source, is logged at WARNING:

```
$ rgw-gap-list -x --repair -v
2026-12-04 10:25:31,558 48213.rgw-node1 WARNING - No intact source for s3://media/archive/2025/report.pdf in its bucket ( 0 damaged copies with the same ETag and size )
2026-12-04 10:25:31,558 48213.rgw-node1 WARNING - No intact source for s3://media/branding/logo.png in its bucket ( 0 damaged copies with the same ETag and size )
2026-12-04 10:25:31,609 48213.rgw-node1 WARNING - Repaired repeated data of s3://media/videos/intro-copy.mp4: wrote 10485760 bytes of 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro.mp4 ( s3://media/videos/intro.mp4 ) to 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4
s3://media/docs/manual.pdf STILL MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/archive/2025/report.pdf STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 d5f682eb3fb5a03157b8fdf310f7bfd0, ETag f3e24b482b7937e8d895e0a04af1593e, repeats every 4194304 bytes; source: NOT FOUND (searched media)
s3://media/branding/logo.png STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 4b82f5a12989a275c4128b63fbae0391, ETag dc597a88fb3bc3b70c1abe15793f3e74, repeats every 4194304 bytes; source: NOT FOUND (searched media)
s3://media/videos/intro-copy.mp4 REPAIRED REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 33819138b6f0b670f6c6274fa28180d9, ETag 2a0754c35a75dcc0735d9147780c7939, repeats every 4194304 bytes; source: INTACT s3://media/videos/intro.mp4; repair: REPAIRED, 10485760 bytes from s3://media/videos/intro.mp4 (MD5 verified)
Verified Missing 1 rados objects
Verified Repeated data: 2 S3 objects, 1 repaired
Repeated data checked: 3, CONFIRMED: 3
Repairs: REPAIRED: 1
```

## `-x --repair --source-bucket`: search another bucket too

`branding/logo.png` is found intact in `assets` and repaired. `videos/intro-copy.mp4` was repaired above, so it is counted as no longer repeated. `archive/2025/report.pdf` has no source anywhere, so it stays as it is: restore it from a backup, or upload it again:

```
$ rgw-gap-list -x --repair -v -b media --source-bucket assets
2026-12-04 10:25:31,775 48213.rgw-node1 WARNING - No intact source for s3://media/archive/2025/report.pdf in its bucket ( 0 damaged copies with the same ETag and size )
2026-12-04 10:25:31,797 48213.rgw-node1 WARNING - No intact source for s3://media/branding/logo.png in its bucket ( 0 damaged copies with the same ETag and size )
2026-12-04 10:25:31,917 48213.rgw-node1 WARNING - Repaired repeated data of s3://media/branding/logo.png: wrote 10485760 bytes of 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24160.2_logo.png ( s3://assets/logo.png ) to 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png
s3://media/docs/manual.pdf STILL MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/archive/2025/report.pdf STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 d5f682eb3fb5a03157b8fdf310f7bfd0, ETag f3e24b482b7937e8d895e0a04af1593e, repeats every 4194304 bytes; source: NOT FOUND (searched media, assets)
s3://media/branding/logo.png REPAIRED REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 4b82f5a12989a275c4128b63fbae0391, ETag dc597a88fb3bc3b70c1abe15793f3e74, repeats every 4194304 bytes; source: INTACT s3://assets/logo.png; repair: REPAIRED, 10485760 bytes from s3://assets/logo.png (MD5 verified)
Verified Missing 1 rados objects
Verified Repeated data: 1 S3 objects, 1 no longer repeated or present, 1 repaired
Repeated data checked: 2, CONFIRMED: 2
Repairs: REPAIRED: 1
```

## Afterwards

`-x` lists only what is still damaged:

```
$ rgw-gap-list -x
s3://media/docs/manual.pdf STILL MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/archive/2025/report.pdf STILL REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 d5f682eb3fb5a03157b8fdf310f7bfd0, ETag f3e24b482b7937e8d895e0a04af1593e, repeats every 4194304 bytes; source: NOT FOUND (searched media, assets)
Verified Missing 1 rados objects
Verified Repeated data: 1 S3 objects, 2 no longer repeated or present
```

`-g` shows the stored results of the last scan, unchanged by `-x`, with each object's latest check, until the bucket is next checked for repeated data:

```
$ rgw-gap-list -g
s3://media/docs/manual.pdf MISSING 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1__multipart_docs/manual.pdf.2~kV9xQe3LmT0pRz7Yw1sJ4bNc8.3
s3://media/videos/intro-copy.mp4 REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_videos/intro-copy.mp4 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 33819138b6f0b670f6c6274fa28180d9, ETag 2a0754c35a75dcc0735d9147780c7939, repeats every 4194304 bytes; source: INTACT s3://media/videos/intro.mp4; repair: REPAIRED, 10485760 bytes from s3://media/videos/intro.mp4 (MD5 verified)
s3://media/archive/2025/report.pdf REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_archive/2025/report.pdf 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 d5f682eb3fb5a03157b8fdf310f7bfd0, ETag f3e24b482b7937e8d895e0a04af1593e, repeats every 4194304 bytes; source: NOT FOUND (searched media, assets)
s3://media/branding/logo.png REPEATED DATA 9f1c2a7e-4b3d-4e8a-a1f0-6c2d8e5b7a41.24157.1_branding/logo.png 10485760 period 4194304
  check 2026-12-04 10:25:31: CONFIRMED 10485760 bytes, MD5 4b82f5a12989a275c4128b63fbae0391, ETag dc597a88fb3bc3b70c1abe15793f3e74, repeats every 4194304 bytes; source: INTACT s3://assets/logo.png; repair: REPAIRED, 10485760 bytes from s3://assets/logo.png (MD5 verified)
Missing 1 rados objects
Repeated data: 3 S3 objects
```

## Limitations and known issues

- The samples are from a test bucket; times, markers and RADOS object names differ on each cluster.

---

[⬆ Contents](../README.md#contents) · [← Reports and verification](reports.md) · [Prometheus exporter →](prometheus.md)
