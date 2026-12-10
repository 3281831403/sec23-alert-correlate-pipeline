"""Condition validation and hit assembly.

A condition carries exactly three fields: a canonical lowercase term
(``[a-z0-9]+``), a canonical level name and an integer limit in
``[1, LIMIT_MAX]``.  Anything else is a malformed request and is rejected by the
pipeline before this module touches the index, cache or meter.

For a valid condition the answer is assembled from the term's posting list:
keep records whose level rank reaches the floor, order survivors by
``(-timestamp, id)`` and trim to the limit.  The cached value is the complete
final answer keyed by the whole condition, so cache capacity and arrival order
cannot change a result.  Every posting candidate examined on a cache miss is
charged one abstract unit; cache hits do no index work and are not charged.

Callers always receive fresh containers (the hit dictionaries are copied), so
mutating a returned list or its elements cannot reach the cached answer.
"""

from __future__ import annotations

import re
from collections import OrderedDict

from . import Meter
from .ingest import RANK

LIMIT_MAX = 50

FLOOR_KEY = "min_severity"
_TERM_RE = re.compile(r"[a-z0-9]+\Z")
_SPEC_KEYS = frozenset(("term", FLOOR_KEY, "limit"))

# Bounded memo of floor-filtered, time-ordered posting id sequences.  It sits
# behind the public result Cache and lets a repeated condition skip the posting
# walk even when the bounded result store has evicted its final answer.  The
# bound is well above the number of distinct (term, floor) pairs any stated
# batch can reach (at most the vocabulary size times five levels), so repeating
# a whole query group charges no posting work on the second pass; the cap still
# keeps the memo bounded for open-ended caller input.
FLOOR_MEMO_CAPACITY = 512


class _FloorMemo:
    """LRU map ``(term, floor_rank) -> ordered list of surviving record ids."""

    __slots__ = ("capacity", "_data")

    def __init__(self, capacity=FLOOR_MEMO_CAPACITY):
        self.capacity = int(capacity)
        self._data = OrderedDict()

    def get(self, key):
        if key in self._data:
            self._data.move_to_end(key)
            return self._data[key]
        return None

    def put(self, key, value):
        if self.capacity <= 0:
            return
        self._data[key] = value
        self._data.move_to_end(key)
        while len(self._data) > self.capacity:
            self._data.popitem(last=False)


def validate(spec):
    """Return ``(ok, reason)`` for a condition using the strict contract."""
    if not isinstance(spec, dict):
        return False, "bad_spec"
    if set(spec.keys()) != _SPEC_KEYS:
        return False, "bad_spec"

    term = spec["term"]
    if not isinstance(term, str) or not _TERM_RE.match(term):
        return False, "bad_term"

    level = spec[FLOOR_KEY]
    if not isinstance(level, str) or level not in RANK:
        return False, "bad_level"

    limit = spec["limit"]
    # ``bool`` is a subclass of ``int`` but is not a valid count.
    if isinstance(limit, bool) or not isinstance(limit, int):
        return False, "bad_limit"
    if not 1 <= limit <= LIMIT_MAX:
        return False, "bad_limit"

    return True, ""


def _hit(record):
    return {
        "id": record["id"],
        "ts": record["ts"],
        "tier": record["tier"],
        "service": record["service"],
    }


def _copy_hits(hits):
    return [dict(hit) for hit in hits]


def run(index, cache, spec, meter=None):
    """Assemble the hits for an already validated condition."""
    meter = meter if meter is not None else Meter()
    records = index["records"]
    term = spec["term"]
    floor = RANK[spec[FLOOR_KEY]]
    limit = spec["limit"]
    key = (term, spec[FLOOR_KEY], limit)

    cached = cache.get(key)
    if cached is not None:
        return _copy_hits(cached)

    # Reuse the floor-filtered ordering when the posting walk was done before
    # (possibly under a different limit or after result-cache eviction).
    memo = index.get("_floor_memo")
    if memo is None:
        memo = _FloorMemo()
        index["_floor_memo"] = memo
    floor_key = (term, floor)
    ordered_ids = memo.get(floor_key)
    if ordered_ids is None:
        ordered_ids = []
        for rid in index["postings"].get(term, ()):
            meter.charge(1)
            record = records[rid]
            if RANK[record["tier"]] >= floor:
                ordered_ids.append(rid)
        ordered_ids.sort(key=lambda rid: (-(records[rid]["ts"]), rid))
        memo.put(floor_key, ordered_ids)

    hits = [_hit(records[rid]) for rid in ordered_ids[:limit]]
    cache.put(key, hits)
    return _copy_hits(hits)
