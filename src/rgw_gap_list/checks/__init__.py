"""
The checks made of each bucket's objects ( scan types ): each is a Check subclass
( see base.py ) in a module of this package.
"""

from typing import List, Type

from .base import BucketCheck, Check
from .gaps import GapCheck
from .repeat import RepeatCheck

CHECK_CLASSES: List[Type[Check]] = sorted([GapCheck, RepeatCheck], key=lambda cls: cls.order)


def new_checks() -> List[Check]:
    """One instance of each check, in order, not yet configured."""
    return [cls() for cls in CHECK_CLASSES]


__all__ = ["BucketCheck", "Check", "CHECK_CLASSES", "new_checks"]
