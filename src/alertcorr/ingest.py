"""Intake for raw collector output.

The collector hands over one text line per event, four pipe separated segments:
timestamp, level, service and message.  The collector already drops most junk
upstream, so intake stays forgiving: a line that splits into four segments is
kept, and a timestamp that does not parse becomes 0 rather than costing the
whole event.  Downstream stages assume the four documented segments are present.

Each accepted line is charged one unit for the split plus two units per segment
normalised, so a normal line costs five units.
"""

from __future__ import annotations

import re

from . import Meter

TIERS = ('info', 'low', 'medium', 'high', 'critical')

_SHAPE = re.compile(r"^[^|]+\|[^|]+\|[^|]+\|.+$")


def clean_message(message):
    """Collapse runs of whitespace inside a message."""
    return " ".join(message.split())


def parse_lines(lines, meter=None):
    """Split raw lines into records.

    Returns ``(records, reasons)``.  ``reasons`` maps a short code to the number
    of lines dropped for it; ids are assigned in acceptance order starting at 0.
    """
    meter = meter if meter is not None else Meter()
    records = []
    reasons = {}
    for line in lines:
        meter.charge(1)
        text = line.strip()
        if not _SHAPE.match(text):
            reasons["bad_fields"] = reasons.get("bad_fields", 0) + 1
            continue
        ts_text, tier, entity, message = text.split("|", 3)
        meter.charge(2)
        try:
            ts = int(ts_text)
        except ValueError:
            ts = 0
        records.append(
            {
                "id": len(records),
                "ts": ts,
                "tier": tier,
                "service": entity,
                "message": clean_message(message),
            }
        )
        meter.charge(2)
    return records, reasons
