# Unit tests

The tests need only the Python standard library ( Python 3.9 or later ), with no Ceph cluster:

    python3 -m unittest discover -s tests/unit

One file or one test:

    python3 -m unittest discover -s tests/unit -p test_shards.py
    cd tests/unit && python3 -m unittest test_shards.RunTest.test_whole_run

## Coverage

With the `coverage` package installed ( e.g. in a virtual environment ), statements and branches:

    python3 -m coverage run --branch --source=src/rgw_gap_list -m unittest discover -s tests/unit
    python3 -m coverage report --show-missing

The package is covered in full ( see [COVERAGE.md](COVERAGE.md) ).  Code that can't run today is marked `# pragma: no cover`, with the reason.

## Fakes

- `fake/rados.py`: an in-memory librados ( pools, namespaces, locators, data, xattrs, omap, locks,
  object versions, aio stat ).  `Pool.faults[( op, name )]` makes an operation fail.
- `support.Commands`: answers `radosgw-admin`, `ceph-dencoder` and the other commands the tool runs,
  in place of `subprocess`.  A command no handler answers exits 1 and is recorded in `unexpected`.
- `support.ClusterTestCase`: a fresh fake cluster, a connection to it and the commands, per test;
  `add_bucket()` gives a bucket its `bucket stats`, `bucket radoslist` and RADOS objects.
- `index_fixtures.py`: index entries, manifests and upload parts, for the `--per-shard` listing.

Import `support` before `rados` or `rgw_gap_list`: it puts `fake/` and `src/` first on the module path.
