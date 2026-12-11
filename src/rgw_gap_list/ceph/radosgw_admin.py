"""
Running radosgw-admin: 'bi list' limits, 'bucket list' errors, streamed JSON arrays.
"""

import json
from typing import Iterator


# 'radosgw-admin bi list' stops after --max-entries entries ( default 1000 ) in
# Ceph releases with the change that made it a limit on the whole listing ( Ceph
# main; some downstream builds ), and earlier ones use it as each call's page
# size ( capped at 1000 by the OSD ).  Every listing passes the largest value it
# takes ( an int ), so it is the whole index ( or shard ) either way, unless that
# has more entries: a bucket's index is listed one shard at a time, and a listing
# that returns BI_LIST_LIMIT entries is taken as cut short.
BI_LIST_LIMIT = 2147483647


def bi_list_max_entries() -> str:
    """The --max-entries argument of every 'bi list'."""
    return f"--max-entries={BI_LIST_LIMIT}"


class BucketListError(Exception):
    """
    Raised when 'radosgw-admin bucket list' fails or its output cannot be parsed.
    """


def iter_json_array(stream) -> Iterator:
    """Yield the elements of a JSON array read from a text stream, without holding the whole array."""
    decoder = json.JSONDecoder()
    buf, pos, started = "", 0, False
    while True:
        chunk = stream.read(1 << 20)
        buf = buf[pos:] + chunk
        pos = 0
        while True:
            while pos < len(buf) and buf[pos] in " \t\r\n,":
                pos += 1
            if not started:
                if pos < len(buf):
                    if buf[pos] != "[":
                        raise ValueError("not a JSON array")
                    started, pos = True, pos + 1
                    continue
                break
            if pos < len(buf) and buf[pos] == "]":
                return
            try:
                item, end = decoder.raw_decode(buf, pos)
            except json.JSONDecodeError:
                break   # Incomplete: read more
            if chunk and isinstance(item, (int, float)) and not isinstance(item, bool) \
                    and not buf[end:].strip("0123456789.eE+-"):
                break   # A number may go on in the next read ( '1' of '10', '1' of '1.5' ): read more first
            yield item
            pos = end
        if not chunk:
            if started:
                raise ValueError("truncated JSON array")
            return
