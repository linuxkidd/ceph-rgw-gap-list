"""
Property-based tests, with hypothesis ( see hypothesis_properties.py ).  Without
hypothesis installed they are skipped, with a notice of what they need.
"""

import sys
import unittest

import support  # noqa: F401  ( module path )  # pylint: disable=unused-import

REQUIRES = ("needs the 'hypothesis' package: install it with 'python3 -m pip install hypothesis' "
            "( or the python3-hypothesis package, where the distribution has one )")

try:
    import hypothesis  # noqa: F401  # pylint: disable=unused-import
except ImportError:
    hypothesis = None

if hypothesis is None:
    print(f"NOTICE: skipping the property-based tests ( test_properties.py ): {REQUIRES}", file=sys.stderr)

    @unittest.skip(REQUIRES)
    class PropertyTestsSkipped(unittest.TestCase):
        """Stands in for the property-based tests, so the skip is counted and its reason shown."""

        def test_properties(self):
            """The property-based tests ( hypothesis_properties.py )."""
else:
    from hypothesis_properties import *  # noqa: F401,F403  # pylint: disable=wildcard-import,unused-wildcard-import


if __name__ == "__main__":
    unittest.main()
