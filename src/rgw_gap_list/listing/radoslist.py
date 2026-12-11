"""
RADOS objects of a bucket from 'radosgw-admin bucket radoslist'.
"""

import re
from typing import Iterator, List, Optional, Tuple


# 'bucket radoslist --rgw-obj-fs=<fs>' prints '<RADOS object><fs><bucket><fs><S3 object>\n'
# per RADOS object, and each part of an incomplete multipart upload as a bare
# '<RADOS object>\n' ( after the bucket's objects ).  Both names can hold any
# character of the S3 object's name, so the separator is a byte that UTF-8 never
# uses, and a record is not a line: a newline ends a name only where the next
# RADOS object name, which starts with a bucket marker, begins.
RADOSLIST_FS = b"\xff"
MARKER_RE = re.compile(rb"[0-9A-Za-z-]+\.[0-9]+\.[0-9]+_")


def iter_radoslist(stream, bucket_marker: str) -> Iterator[Tuple[str, bytes, Optional[bytes]]]:
    """
    Parse 'bucket radoslist' output ( see RADOSLIST_FS ), read from a binary stream.

    Between two separators is '<S3 object>\\n<next RADOS object>', and either name
    may hold newlines, even ones followed by a bucket marker, so such a segment can
    often be split more than one way.  The splits of a run of such segments are
    chosen together, the way that fits best ( see fit ): a head is named for its S3
    object, and the RADOS objects of one S3 object are listed together ( its tails
    before or after its head ).  A segment that splits only one way ends the run,
    so with ordinary names each record is parsed as soon as it is read.

    Yields:
        ( "object", RADOS object, S3 object ), ( "bare", RADOS object, None ) for a
        RADOS object listed without a name, or ( "malformed", output, None )
    """
    marker = bucket_marker.encode("utf-8", "surrogateescape") + b"_" if bucket_marker else None

    def marker_len(data: bytes) -> int:
        """The length of the bucket marker and '_' data starts with, or 0."""
        if marker and data.startswith(marker):
            return len(marker)
        match = MARKER_RE.match(data)
        return match.end() if match else 0

    def namespaced(data: bytes) -> bool:
        """Whether data starts with a RADOS object name in a namespace ( '<marker>__' )."""
        start = marker_len(data)
        return start > 0 and data[start:start + 1] == b"_"

    def split_names(data: bytes) -> List[bytes]:
        """
        Newline separated bare RADOS object names, which may hold newlines themselves:
        they are the parts of incomplete multipart uploads, so in a namespace
        ( '<marker>__multipart_', '<marker>__shadow_' ).
        """
        names: List[bytes] = []
        for part in data.split(b"\n"):
            if names and not namespaced(part):
                names[-1] += b"\n" + part
            else:
                names.append(part)
        return names

    def fit(rados_object: bytes, key: bytes) -> int:
        """
        How well an S3 object name fits a RADOS object listed with it: 3 for its head
        ( see ceph.names.is_head_object ), 1 for a multipart part or tail named
        for it, else 0.
        """
        start = marker_len(rados_object)
        if not start:
            return 0
        oid = rados_object[start:]
        name, instance = key, None
        if key.endswith(b"]") and b"[" in key:
            name, instance = key[:-1].rsplit(b"[", 1)
        def plain(s3_name: bytes) -> bytes:
            return b"_" + s3_name if s3_name.startswith(b"_") else s3_name
        if oid == plain(key) or (instance and oid == (plain(name) if instance == b"null"
                                                       else b"_:" + instance + b"_" + name)):
            return 3
        if oid.startswith(b"_multipart_" + name + b".") or oid.startswith(b"_shadow_" + name + b"."):
            return 1
        return 0

    Choice = Tuple[Optional[int], Optional[int]]

    def choices(seg: bytes, first: bool, final: bool) -> List[Choice]:
        """
        The ways to split a segment: ( end of the S3 object name, start of the next
        RADOS object ), in order of preference.  None for no name ( the first
        segment ) or no RADOS object ( the last ); RADOS objects listed bare may come
        between them.
        """
        names: List[int] = []
        n = seg.find(b"\n")
        while n >= 0:
            if marker_len(seg[n + 1:n + 1 + len(marker or b"") + 64]):   # Enough for any marker
                names.append(n)
            n = seg.find(b"\n", n + 1)
        if first:
            return [(None, 0)] + [(None, n + 1) for n in names if namespaced(seg)]
        ends = [n for n in names if n > 0]
        if final:
            return [(e, None) for e in ends if namespaced(seg[e + 1:])] + [(len(seg), None)]
        out: List[Choice] = []
        for e in ends:
            out.append((e, e + 1))
            if e != names[-1] and namespaced(seg[e + 1:]):
                out.extend((e, n + 1) for n in names if n > e)
        if not out and seg.count(b"\n") == 1 and not seg.startswith(b"\n"):
            out.append((seg.index(b"\n"), seg.index(b"\n") + 1))   # Not followed by a RADOS object name
        return out

    def unary(choice: Choice) -> int:
        """Bare RADOS objects come after a bucket's objects: one between them is unlikely."""
        e, p = choice
        return -4 if p is not None and p > (0 if e is None else e + 1) else 0

    def score(prev_seg: bytes, prev: Choice, seg: bytes, choice: Choice) -> int:
        """
        How well a split fits: the RADOS object before it with this S3 object name,
        the two names the same, no bare RADOS objects; and a RADOS object that fits
        no name but holds another RADOS object name after a newline is unlikely.
        """
        key, rados_object = seg[:choice[0]], prev_seg[prev[1]:]
        same = 2 if prev[0] is not None and prev_seg[:prev[0]] == key else 0
        fits = fit(rados_object, key)
        if not fits and any(marker_len(part) for part in rados_object.split(b"\n")[1:]):
            fits = -1
        return fits + same + unary(choice)

    # A run of segments: ( segment, its choices, the best score of each, the choice before it )
    Run = List[Tuple[bytes, List[Choice], List[int], List[int]]]

    def decide(run: Run, end: int) -> Iterator[Tuple[str, bytes, Optional[bytes]]]:
        """The records of a run, split the best way that ends with choice end of its last segment."""
        path = [end]
        for n in range(len(run) - 1, 0, -1):
            path.append(run[n][3][path[-1]])
        path.reverse()
        for n in range(1, len(run)):
            prev_seg, (pe, pp) = run[n - 1][0], run[n - 1][1][path[n - 1]]
            seg, (e, _) = run[n][0], run[n][1][path[n]]
            start = 0 if pe is None else pe + 1
            # Bare RADOS objects between two records: with unary's -4, no split that has
            # them scores above the one that doesn't ( and a tie goes to the first, without ),
            # so they are kept for a change of the scores rather than reached today.
            if pp > start:  # pragma: no cover
                for name in split_names(prev_seg[start:pp - 1]):
                    yield "bare", name, None
            yield "object", prev_seg[pp:], seg[:e]

    def best(run: Run) -> int:
        scores = run[-1][2]
        return scores.index(max(scores))

    def cut(run: Run, end: int) -> Run:
        """A new run, from the last segment of run with its choice end."""
        seg, segment_choices = run[-1][0], run[-1][1]
        return [(seg, [segment_choices[end]], [0], [0])]

    def tail(run: Run, end: int) -> bytes:
        """The text after the S3 object name of the last segment: the RADOS object."""
        seg, (e, p) = run[-1][0], run[-1][1][end]
        start = 0 if e is None else e + 1
        return seg[start:] if p is None else seg[p:]

    state, run, buf = "first", [], b""
    while True:
        chunk = stream.read(1 << 20)
        pieces = (buf + chunk).split(RADOSLIST_FS)
        buf = pieces.pop()
        if not chunk:
            pieces.append(buf)
        for n, piece in enumerate(pieces):
            last = not chunk and n == len(pieces) - 1
            if state == "bucket":
                if last:   # Ended without the object's name
                    end = best(run)
                    yield from decide(run, end)
                    yield "malformed", tail(run, end) + RADOSLIST_FS + piece, None
                    return
                state = "key"
                continue
            if state == "first":
                if last:   # No objects: only bare names, if any
                    rest = piece[:-1] if piece.endswith(b"\n") else piece
                    for name in split_names(rest) if rest else []:
                        yield "bare", name, None
                    return
                segment_choices = choices(piece, True, False)
                run = [(piece, segment_choices, [unary(c) for c in segment_choices], [0] * len(segment_choices))]
                state = "bucket"
                continue
            if last:
                if not piece.endswith(b"\n") or len(piece) < 2:
                    end = best(run)
                    yield from decide(run, end)
                    yield "malformed", tail(run, end) + RADOSLIST_FS + piece, None
                    return
                piece = piece[:-1]
            segment_choices = choices(piece, False, last)
            if not segment_choices:
                end = best(run)
                yield from decide(run, end)
                yield "malformed", tail(run, end) + RADOSLIST_FS + piece, None
                run, state = [(b"", [(None, 0)], [0], [0])], "bucket"
                continue
            prev_seg, prev_choices, prev_scores, _ = run[-1]
            if len(segment_choices) == 1 and len(prev_choices) == 1 and len(run) == 1 and not last:
                # The usual case: this segment and the one before split only one way
                (pe, pp), = prev_choices
                start = 0 if pe is None else pe + 1
                if pp > start:  # pragma: no cover  ( as in decide )
                    for name in split_names(prev_seg[start:pp - 1]):
                        yield "bare", name, None
                yield "object", prev_seg[pp:], piece[:segment_choices[0][0]]
                run, state = [(piece, segment_choices, [0], [0])], "bucket"
                continue
            scores, back = [], []
            for choice in segment_choices:
                options = [prev_scores[i] + score(prev_seg, prev, piece, choice) for i, prev in enumerate(prev_choices)]
                back.append(options.index(max(options)))
                scores.append(max(options))
            run.append((piece, segment_choices, scores, back))
            if last:
                end = best(run)
                yield from decide(run, end)
                e = segment_choices[end][0]
                for name in split_names(piece[e + 1:]) if e < len(piece) else []:
                    yield "bare", name, None
                return
            if len(segment_choices) == 1 or len(run) > 4096:   # The end of a run ( or a bound on its length )
                end = 0 if len(segment_choices) == 1 else best(run)
                yield from decide(run, end)
                run = cut(run, end)
            state = "bucket"
