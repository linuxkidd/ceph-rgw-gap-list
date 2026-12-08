"""
The checks made of each bucket's objects ( scan types ).  A check is a Check
subclass ( see base.py ) in a module, or a package, of this package: it is found
there, and nothing else names it ( see docs/writing-a-check.md ).

The checks are found when first asked for ( check_classes ), not on import.  A
module that fails to import, or a check that breaks the rules below, stops the
run: going on without it would drop its stored results the next time a bucket is
scanned ( a scan keeps only the results of the checks it knows ).
"""

import importlib
import inspect
import pkgutil
import re
import threading
from typing import Dict, List, Optional, Type

from .base import BucketCheck, Check

# A bucket's own counts ( a check's COUNTS can't use them ), and the carry-over's
# own ( a check's CARRY names can't )
RESERVED_COUNTS = ("rados_obj_count", "bucket_objects_processed", "results_obj_count")
RESERVED_CARRY = ("obj_count",)

# Sync pool objects that are the scanner's own ( a check's stored_prefixes can't
# overlap them ): results.*, sync, sync.<n>, sync-init, shard-state.*, lock.*, lock-shard.*
RESERVED_PREFIXES = ("results", "sync", "shard-state.", "lock")

NAME_RE = re.compile(r"[a-z][a-z0-9_]*\Z")

_lock = threading.Lock()
_registry: Dict[str, Type[Check]] = {}
_discovered = False


class CheckError(Exception):
    """A check module that can't be imported, or a check that breaks the rules of base.py."""


def _overlap(a: str, b: str) -> bool:
    """Whether one name prefix is a prefix of the other ( so their names may clash )."""
    return a.startswith(b) or b.startswith(a)


def _validate(cls: Type[Check], others: List[Type[Check]]) -> None:
    """Raise CheckError unless cls can be used beside the checks in others."""
    where = f"check {cls.__module__}.{cls.__qualname__}"
    if not NAME_RE.match(cls.name or ""):
        raise CheckError(f"{where}: name {cls.name!r} must be lower case letters, digits and '_'")
    for attr in ("title", "result_key", "completed_field", "match_field"):
        if not getattr(cls, attr, ""):
            raise CheckError(f"{where}: {attr} is not set")
    if not (inspect.isclass(cls.bucket_check_class) and issubclass(cls.bucket_check_class, BucketCheck)):
        raise CheckError(f"{where}: bucket_check_class is not a BucketCheck subclass")
    for attr in ("completed_field", "match_field"):
        if not getattr(cls, attr).startswith(cls.state_prefix):
            raise CheckError(f"{where}: {attr} {getattr(cls, attr)!r} doesn't start with state_prefix {cls.state_prefix!r}")
    bcc = cls.bucket_check_class
    for count in bcc.COUNTS:
        if not count.startswith(cls.state_prefix) or count in RESERVED_COUNTS:
            raise CheckError(f"{where}: count {count!r} must start with state_prefix {cls.state_prefix!r}, "
                             f"and not be one of {RESERVED_COUNTS}")
    if not set(bcc.RESULT_COUNTS) <= set(bcc.CARRY) <= set(bcc.COUNTS):
        raise CheckError(f"{where}: each of RESULT_COUNTS must be in CARRY, and each of CARRY in COUNTS")
    if set(bcc.CARRY.values()) & set(RESERVED_CARRY):
        raise CheckError(f"{where}: CARRY can't use the names {RESERVED_CARRY}")
    for prefix in cls.stored_prefixes:
        if not prefix or any(_overlap(prefix, r) for r in RESERVED_PREFIXES):
            raise CheckError(f"{where}: stored prefix {prefix!r} overlaps the scanner's own objects {RESERVED_PREFIXES}")
    for other in others:
        clash = None
        if other.name == cls.name:
            clash = f"name {cls.name!r}"
        elif other.result_key == cls.result_key:
            clash = f"result_key {cls.result_key!r}"
        elif not (cls.state_prefix and other.state_prefix):
            if not (cls.state_prefix or other.state_prefix):   # One check owns the bucket's own fields
                clash = "an empty state_prefix"
        elif _overlap(cls.state_prefix, other.state_prefix):
            clash = f"state_prefix {cls.state_prefix!r} and {other.state_prefix!r}"
        if clash is None:   # Each count is a field of the same sync state, and of the same carry-over
            clash = next((f"count {c!r}" for c in other.bucket_check_class.COUNTS if c in bcc.COUNTS), None) or \
                next((f"CARRY name {n!r}" for n in other.bucket_check_class.CARRY.values() if n in bcc.CARRY.values()), None)
        if clash is None:
            clash = next((f"stored prefix {p!r} and {q!r}" for p in cls.stored_prefixes for q in other.stored_prefixes
                          if _overlap(p, q)), None)
        if clash:
            raise CheckError(f"{where} and check {other.__module__}.{other.__qualname__} share {clash}")


def _add(cls: Type[Check]) -> None:
    _validate(cls, list(_registry.values()))
    _registry[cls.name] = cls


def _module_checks(module) -> List[Type[Check]]:
    """The checks a module ( or package, with its modules ) defines: not those it imports."""
    own = module.__name__
    return [obj for obj in vars(module).values()
            if inspect.isclass(obj) and issubclass(obj, Check) and obj is not Check and obj.name
            and (obj.__module__ == own or obj.__module__.startswith(own + "."))]


def _discover() -> None:
    """Import every module and package of this package but base, and register the checks they define."""
    for info in sorted(pkgutil.iter_modules(__path__), key=lambda info: info.name):
        if info.name == "base" or info.name.startswith("_"):
            continue
        name = f"{__name__}.{info.name}"
        try:
            module = importlib.import_module(name)
        except Exception as e:  # pylint: disable=broad-exception-caught
            raise CheckError(f"check module {name} can't be imported: {type(e).__name__}: {e}") from e
        found = _module_checks(module)
        if not found:
            raise CheckError(f"check module {name} defines no check ( a Check subclass with a name )")
        for cls in found:
            if _registry.get(cls.name) is not cls:
                _add(cls)


def register(cls: Type[Check]) -> Type[Check]:
    """
    Add a check defined outside this package ( e.g. by a program that runs
    rgw_gap_list.cli.main with checks of its own ).  Usable as a class decorator.
    """
    with _lock:
        if _registry.get(cls.name) is not cls:
            _add(cls)
    return cls


def check_classes() -> List[Type[Check]]:
    """Every check, in order ( by order, then name ): found on the first call."""
    global _discovered  # pylint: disable=global-statement
    with _lock:
        if not _discovered:
            _discover()
            _discovered = True
        return sorted(_registry.values(), key=lambda cls: (cls.order, cls.name))


def get_check_class(name: str) -> Optional[Type[Check]]:
    """The check of that name, if any."""
    return next((cls for cls in check_classes() if cls.name == name), None)


def new_checks() -> List[Check]:
    """One instance of each check, in order, not yet configured."""
    return [cls() for cls in check_classes()]


__all__ = ["BucketCheck", "Check", "CheckError", "check_classes", "get_check_class", "new_checks", "register"]
