"""End to end wiring.

``build`` turns a batch of raw lines into the state every later call works
against; ``search`` answers one condition (a malformed condition is rejected
with ``{"ok": False, ...}`` and never touches counters, cache or meters);
``summarize`` and ``text`` expose the run summary.

The intake is fed one line at a time so a very large batch never has to be
materialised twice by the pipeline, which keeps peak memory flat when the
collector replays a busy hour.

Accounting wiring follows the package contract: a meter passed to ``build``
receives the ingest+index work and is the object the caller measures for the
build target; the state owns a fresh meter that receives query work, so query
budgets are read from ``state["meter"].ops`` exactly as the bench harness does.
"""

from __future__ import annotations

from . import Meter
from . import cache as cache_mod
from . import index as index_mod
from . import ingest as ingest_mod
from . import query as query_mod
from . import report as report_mod

DEFAULT_CAPACITY = 8


def build(lines, capacity=DEFAULT_CAPACITY, meter=None):
    """Build the state for a batch of raw lines."""
    build_meter = meter if meter is not None else Meter()
    records = []
    reasons = {}
    for line in lines:
        kept, dropped = ingest_mod.parse_lines([line], meter=build_meter)
        records.extend(kept)
        for code, count in dropped.items():
            reasons[code] = reasons.get(code, 0) + count

    # Ids are global acceptance-order positions, matching the independent
    # ground-truth reader's numbering.
    for position, record in enumerate(records):
        record["id"] = position

    index_obj = index_mod.build(records, meter=build_meter)
    rejected = sum(reasons.values())
    return {
        "capacity": int(capacity),
        "records": records,
        "index": index_obj,
        "cache": cache_mod.Cache(capacity),
        "meter": Meter(),
        "stats": {
            "accepted": len(records),
            "rejected": rejected,
            "reject_reasons": reasons,
            "requests": 0,
            "hits": 0,
        },
    }


def search(state, spec):
    """Answer one condition.

    Returns ``{"ok": True, "hits": [...]}`` for a valid condition and
    ``{"ok": False, "error": <code>, "hits": []}`` for a malformed one.
    Malformed requests are rejected before any accounting or state change.
    The returned hit list is owned by the caller and safe to mutate.
    """
    try:
        ok, reason = query_mod.validate(spec)
        if not ok:
            return {"ok": False, "error": reason, "hits": []}
        hits = query_mod.run(
            state["index"], state["cache"], spec, meter=state["meter"]
        )
        state["stats"]["requests"] += 1
        state["stats"]["hits"] += len(hits)
        return {"ok": True, "hits": hits}
    except Exception as exc:  # never let a bad caller input escape as a crash
        return {"ok": False, "error": "bad_spec", "hits": []}


def summarize(state):
    """Return the run summary for a state."""
    return report_mod.build(state)


def text(state):
    """Return the rendered run summary for a state."""
    return report_mod.render(report_mod.build(state))
