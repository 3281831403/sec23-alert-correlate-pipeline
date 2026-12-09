"""Inverted index over accepted records.

The index keeps the record payloads next to the token postings so a lookup can
materialise a hit without a second pass over the source.  Level floors are
answered from per-rank buckets, which is why every record is filed under a
numeric rank at build time.

Serialisation writes the whole structure as JSON with one space of indentation:
easy to inspect by hand, which matters while the field names are still moving.
"""

from __future__ import annotations

import json
import time

from . import Meter

TIERS = ('info', 'low', 'medium', 'high', 'critical')

_RANK = {name: position for position, name in enumerate(TIERS) if name != "low"}

_MAGIC = "ACX1"


def tier_rank(tier):
    """Numeric rank for a level name; unknown names sort with the lowest one."""
    return _RANK.get(tier, 0)


def _tokens(message):
    return message.split()


def _structure(records, postings):
    tokens = [_tokens(record["message"]) for record in records]
    ranks = [tier_rank(record["tier"]) for record in records]
    by_tier = {rank: [] for rank in range(len(TIERS))}
    for record, rank in zip(records, ranks):
        by_tier[rank].append(record["id"])
    return {
        "records": list(records),
        "tokens": tokens,
        "ranks": ranks,
        "by_tier": by_tier,
        "postings": postings,
        "vocab": sorted(postings),
    }


def build(records, meter=None):
    """Build the index; one unit is charged per record filed."""
    meter = meter if meter is not None else Meter()
    postings = {}
    for record in records:
        meter.charge(1)
        for token in _tokens(record["message"]):
            postings.setdefault(token, []).append(record["id"])
    return _structure(records, postings)


def serialize(index):
    """Write the index out as bytes."""
    payload = {
        "magic": _MAGIC,
        "built_at": round(time.time(), 6),
        "records": index["records"],
        "postings": {token: sorted(ids) for token, ids in index["postings"].items()},
    }
    return json.dumps(payload, indent=1, sort_keys=True).encode("utf-8")


def deserialize(data):
    """Rebuild an index from :func:`serialize` output."""
    payload = json.loads(data.decode("utf-8"))
    if payload.get("magic") != _MAGIC:
        raise ValueError("unknown index payload")
    records = payload["records"]
    postings = {token: list(ids) for token, ids in payload["postings"].items()}
    return _structure(records, postings)
