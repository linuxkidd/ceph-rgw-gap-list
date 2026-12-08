"""
Shared helpers: the logger, process stop flag and signal handler, option parsing helpers.
"""

import argparse
import logging
import re
import sys
import threading
from types import FrameType
from typing import Optional


# Configured by main(); module level so the classes can log when imported too.
logger = logging.getLogger('rgw-gap-list')

LOG_LEVELS = [ 50, 30, 20, 10 ]

STOP = threading.Event()   # Set when the process is stopping


def signal_handler(sig: int, _frame: Optional[FrameType]) -> None:
    """
    A handler for SIGINT and SIGTERM signals.
    """
    print(f'Received {sig}, Terminating')
    STOP.set()   # Stops index shard listings ( their threads would otherwise hold up the exit )
    sys.exit(1)


def text_line(line: str) -> str:
    """
    A line of '-g' / '-x' text output with each carriage return or newline ( in
    an object name ) escaped as '\\r' / '\\n', so every entry is one line.
    """
    return line.replace("\r", "\\r").replace("\n", "\\n")


def parse_size(text: str) -> int:
    """A size in bytes, with an optional K, M or G suffix ( powers of 1024; 'KiB' etc. accepted too )."""
    match = re.fullmatch(r"\s*(\d+)\s*([KMG]?)(?:i?B)?\s*", str(text), re.IGNORECASE)
    if not match:
        raise argparse.ArgumentTypeError(f"invalid size {text!r}: use bytes, or a number with K, M or G")
    value = int(match.group(1)) << {"": 0, "K": 10, "M": 20, "G": 30}[match.group(2).upper()]
    if value <= 0:
        raise argparse.ArgumentTypeError(f"invalid size {text!r}: must be more than 0")
    return value
