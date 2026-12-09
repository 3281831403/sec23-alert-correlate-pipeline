"""Run summary.

The summary is the fixed eleven-section contract consumed by operators and by
the acceptance checks::

    accepted, rejected, reject_reasons, records, terms, requests, hits,
    cache_hits, cache_misses, top_services, version

It is pure over the run state: it carries no clock, randomness or wall reading,
so two builds of the same batch render byte-identical text and rejecting a
malformed request (which never mutates state) leaves the summary untouched.
"""

from __future__ import annotations

import json

from . import __version__


def _top_services(records, limit=3):
    """Most frequent services, count descending; ties by first appearance."""
    counts = {}
    first_seen = {}
    for position, record in enumerate(records):
        service = record["service"]
        if service not in counts:
            counts[service] = 0
            first_seen[service] = position
        counts[service] += 1
    ranked = sorted(counts, key=lambda service: (-counts[service], first_seen[service]))
    return ranked[:limit]


def build(state):
    """Collect the counters for a run."""
    stats = state["stats"]
    records = state.get("records") or state.get("index", {}).get("records", [])
    index = state.get("index") or {}
    cache = state.get("cache")
    cache_stats = cache.stats() if cache is not None and hasattr(cache, "stats") else {
        "hits": 0,
        "misses": 0,
    }
    reject_reasons = stats.get("reject_reasons", {})
    return {
        "accepted": int(stats.get("accepted", 0)),
        "rejected": int(stats.get("rejected", 0)),
        "reject_reasons": dict(reject_reasons),
        "records": int(len(records)),
        "terms": int(len(index.get("vocab", []))),
        "requests": int(stats.get("requests", 0)),
        "hits": int(stats.get("hits", 0)),
        "cache_hits": int(cache_stats.get("hits", 0)),
        "cache_misses": int(cache_stats.get("misses", 0)),
        "top_services": _top_services(records),
        "version": __version__,
    }


def render(report):
    """Render a summary as deterministic JSON text."""
    return json.dumps(report, indent=1, ensure_ascii=False)
