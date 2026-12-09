"""Inverted index over accepted records.

The index files every accepted record under the canonical ``[a-z0-9]+`` tokens
of its lower-cased message (the same tokenisation the ground-truth reader uses,
so capitalisation and attached punctuation never hide a term).  Posting lists
hold each record id at most once and are kept sorted; the query stage walks a
posting list, applies the level floor and orders the survivors newest first.

Serialization writes a small canonical columnar JSON envelope (no clock, no
randomness, sorted keys) so two builds of the same batch produce byte identical
files and ``deserialize(serialize(index))`` re-creates an index that answers the
same queries identically.
"""

from __future__ import annotations

import json
import re

from . import Meter
from .ingest import RANK, TIERS

_TOKEN_RE = re.compile(r"[a-z0-9]+")

_MAGIC = "ACX1"
_FORMAT = 2


def tier_rank(tier):
    """Numeric rank for a canonical level name; unknown names rank lowest."""
    return RANK.get(tier, 0)


def tokenize(message):
    """Canonical search tokens of a message."""
    return _TOKEN_RE.findall(message.lower())


def _structure(records, postings):
    """Assemble the index dict shared by builds and deserialisation."""
    return {
        "records": records,
        "postings": postings,
        "vocab": sorted(postings),
        "ranks": [RANK.get(record["tier"], 0) for record in records],
    }


def build(records, meter=None):
    """Build the inverted index.

    One abstract unit is charged per record filed.  Each distinct token of a
    record contributes its id to the corresponding posting list exactly once.
    """
    meter = meter if meter is not None else Meter()
    postings = {}
    for record in records:
        meter.charge(1)
        seen = set()
        for token in tokenize(record["message"]):
            if token in seen:
                continue
            seen.add(token)
            postings.setdefault(token, []).append(record["id"])
    for ids in postings.values():
        ids.sort()
    return _structure(list(records), postings)


def serialize(index):
    """Write the index out as deterministic UTF-8 bytes."""
    records = index["records"]
    services = sorted({record["service"] for record in records})
    service_index = {service: i for i, service in enumerate(services)}

    # Compact row: [id, timestamp, tier rank, service index].  The row order is
    # acceptance order and the id equals the row position.
    rows = [
        [record["id"], record["ts"], RANK.get(record["tier"], 0),
         service_index[record["service"]]]
        for record in records
    ]
    postings = {
        token: list(ids)
        for token, ids in sorted(index["postings"].items())
    }
    payload = {
        "magic": _MAGIC,
        "format": _FORMAT,
        "services": services,
        "rows": rows,
        "postings": postings,
    }
    return json.dumps(
        payload, separators=(",", ":"), sort_keys=True, ensure_ascii=False
    ).encode("utf-8")


def deserialize(data):
    """Rebuild an index from :func:`serialize` output."""
    payload = json.loads(data.decode("utf-8"))
    if payload.get("magic") != _MAGIC:
        raise ValueError("unknown index payload")
    services = list(payload["services"])
    records = []
    for row in payload["rows"]:
        rid, ts, rank, service_pos = row
        records.append(
            {
                "id": int(rid),
                "ts": int(ts),
                "tier": TIERS[int(rank)],
                "service": services[int(service_pos)],
            }
        )
    postings = {
        str(token): [int(rid) for rid in ids]
        for token, ids in payload["postings"].items()
    }
    return _structure(records, postings)
