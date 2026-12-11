# Unit test coverage

Statement and branch coverage of `src/rgw_gap_list` by the unit tests ( `tests/unit` ),
measured at commit `f5ce815` on 2026-12-11 with coverage.py 7.18.0 on Python 3.15.2.
630 tests, all passing, with hypothesis installed; without it, 610 pass and the property-based
tests are skipped ( see README.md ).  Coverage is the same either way.

To make this report again ( with the `coverage` package installed ):

    python3 -m coverage run --branch --source=src/rgw_gap_list -m unittest discover -s tests/unit
    python3 -m coverage report --skip-empty --show-missing --format=markdown

| Name                                             |    Stmts |     Miss |   Branch |   BrPart |    Cover |   Missing |
|------------------------------------------------- | -------: | -------: | -------: | -------: | -------: | --------: |
| src/rgw\_gap\_list/\_\_init\_\_.py               |        1 |        0 |        0 |        0 |     100% |           |
| src/rgw\_gap\_list/\_\_main\_\_.py               |        3 |        0 |        0 |        0 |     100% |           |
| src/rgw\_gap\_list/ceph/connection.py            |      292 |        0 |       76 |        0 |     100% |           |
| src/rgw\_gap\_list/ceph/names.py                 |       56 |        0 |       28 |        0 |     100% |           |
| src/rgw\_gap\_list/ceph/radosgw\_admin.py        |       37 |        0 |       16 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/\_\_init\_\_.py        |       94 |        0 |       56 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/base.py                |       86 |        0 |        4 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/gaps.py                |      235 |        0 |       72 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/repeat/\_\_init\_\_.py |        2 |        0 |        0 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/repeat/check.py        |      373 |        0 |      160 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/repeat/checker.py      |      128 |        0 |       44 |        0 |     100% |           |
| src/rgw\_gap\_list/checks/repeat/repairer.py     |      374 |        0 |      164 |        0 |     100% |           |
| src/rgw\_gap\_list/cli.py                        |      130 |        0 |       52 |        0 |     100% |           |
| src/rgw\_gap\_list/listing/index\_shard.py       |      453 |        0 |      148 |        0 |     100% |           |
| src/rgw\_gap\_list/listing/radoslist.py          |      154 |        0 |       64 |        0 |     100% |           |
| src/rgw\_gap\_list/reports/gap\_list.py          |       55 |        0 |       40 |        0 |     100% |           |
| src/rgw\_gap\_list/reports/prometheus.py         |       50 |        0 |       16 |        0 |     100% |           |
| src/rgw\_gap\_list/reports/report.py             |       88 |        0 |       40 |        0 |     100% |           |
| src/rgw\_gap\_list/scan/bucket.py                |      378 |        0 |      128 |        0 |     100% |           |
| src/rgw\_gap\_list/scan/inflight.py              |       36 |        0 |       10 |        0 |     100% |           |
| src/rgw\_gap\_list/scan/scanner.py               |       60 |        0 |        6 |        0 |     100% |           |
| src/rgw\_gap\_list/scan/scheduler.py             |      219 |        0 |       84 |        0 |     100% |           |
| src/rgw\_gap\_list/scan/shards.py                |      269 |        0 |       94 |        0 |     100% |           |
| src/rgw\_gap\_list/state/coordination.py         |      175 |        0 |       52 |        0 |     100% |           |
| src/rgw\_gap\_list/state/store.py                |      231 |        0 |      108 |        0 |     100% |           |
| src/rgw\_gap\_list/util.py                       |       24 |        0 |        4 |        0 |     100% |           |
| **TOTAL**                                        | **4003** |    **0** | **1466** |    **0** | **100%** |           |


Five empty `__init__.py` files are skipped.  Excluded ( `# pragma: no cover` ) are only two blocks of
`listing/radoslist.py`, lines 148 and 214: bare RADOS objects between two records, which the parser's
scores never choose ( see the comment there ).
