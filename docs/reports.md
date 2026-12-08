# Reports and verification

[⬆ Contents](../README.md#contents) · [← Repeated data: source search and repair](repeated-data-repair.md) · [Worked example →](example.md)

All reports read the results stored in the cluster, so they can be run from any host with access to it.

## The reports

- `-r` shows each running process (progress, queue depth, current objects/s) and each bucket's state: completed (with scan duration and whole-bucket objects/s), FAILED (with the reason), or started but not completed. An index shard run in progress (`--per-shard`) is shown as `index shards: <done>/<total> done, <n> scanning, <n> failed`, and each running process lists the index shards it is scanning.
- `-g` lists the recorded gaps; `-x` re-checks them against RADOS and lists those still missing, warning about any that could not be checked.
- `--promexport` prints Prometheus metrics: gap counts per bucket and kind, repeated data objects per bucket and their check outcomes, bucket scan states, last completion time, and active hosts / processes.
- `-j` switches `-g`, `-r` and `-x` to JSON output.
- In the text output of `-g` and `-x`, a carriage return or newline in an object name is printed as `\r` / `\n`, so each entry stays on one line. `-j` output gives names unchanged.
- `-x --source-search` and `-x --repair` check repeated data further: see [Repeated data: source search and repair](repeated-data-repair.md).
- `-d` is not a report: it removes all sync, results and leftover lock objects (refused while other processes are active).

See the [Worked example](example.md) for the output of each.

## Exit status

- **0**: the run completed: every bucket due was scanned (or skipped as recently scanned or being scanned elsewhere), and, with `-x` or `--repair`, every result was verified and every repeated data check and repair was made. Damage found is reported, not an error: use `-g` / `-x` or `--promexport` for it.
- **1**: something failed. A bucket's scan or one of its index shard scans (`--per-shard`) failed (the run summary counts it, and `-r` shows why), a stored result could not be verified (`-x`), a repeated data check or repair failed (ERROR / FAILED, shown by `-g`), a `-l` / `-f` file can't be read, a pool named with `-p` or the sync pool doesn't exist, the cluster can't be reached, or a check module can't be loaded (see [Writing a check](writing-a-check.md)).
- **2**: the command line is invalid (an unknown option, or options that can't be used together).

## Limitations and known issues

- `-g` shows the results of each bucket's last scan, unchanged by `-x`. Only `-x --source-search` and `-x --repair` store anything (their checks), until the bucket is next checked for repeated data.
- `-x` checks only what was recorded: it finds no new gaps or damage. Run a scan for that.
- `-j` covers `-g`, `-r` and `-x` only.
- In `-g` / `-x` text output, a name holding a real newline looks the same as one holding a backslash followed by `n` (and likewise for `\r`). Use `-j` where that matters, for example to act on the names.

---

[⬆ Contents](../README.md#contents) · [← Repeated data: source search and repair](repeated-data-repair.md) · [Worked example →](example.md)
