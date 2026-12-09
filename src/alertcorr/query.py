"""Condition validation and hit assembly.

A condition carries a term, a level name and a limit.  Validation is kept
shallow on purpose: the caller is the search entry point, the segments are
already typed there, and a deep check would duplicate the work.  What validation
does guarantee is that a condition reaching :func:`run` carries a term, a level
name and an integer limit.

Assembly walks the payload list, keeps the records whose message holds the term,
orders the result newest first and trims to the limit before the level floor is
applied, so a floor never has to look at more entries than the caller asked for.
"""

from __future__ import annotations

from . import Meter

TIERS = ('info', 'low', 'medium', 'high', 'critical')
LIMIT_MAX = 50


def validate(spec):
    """Return ``(ok, reason)`` for a condition."""
    if not isinstance(spec, dict):
        return False, "bad_spec"
    term = spec.get("term")
    if not isinstance(term, str) or not term:
        return False, "bad_term"
    level = spec.get("min_severity")
    if not isinstance(level, str):
        return False, "bad_level"
    limit = spec.get("limit")
    if isinstance(limit, bool) or not isinstance(limit, int):
        return False, "bad_limit"
    return True, ""


def _hit(record):
    return {
        "id": record["id"],
        "ts": record["ts"],
        "tier": record["tier"],
        "service": record["service"],
    }


def run(index, cache, spec, meter=None):
    """Assemble the hits for an already validated condition."""
    meter = meter if meter is not None else Meter()
    term = spec["term"]
    limit = spec["limit"]
    floor = spec["min_severity"]
    key = "%s|%d" % (term, limit)
    hits = cache.get(key)
    if hits is None:
        hits = []
        tokens = index["tokens"]
        for record in index["records"]:
            meter.charge(1)
            if term in tokens[record["id"]]:
                hits.append(_hit(record))
        cache.put(key, hits)
    hits.sort(key=lambda item: (-item["ts"], item["id"]))
    del hits[limit:]
    return [item for item in hits if item["tier"] >= floor]
