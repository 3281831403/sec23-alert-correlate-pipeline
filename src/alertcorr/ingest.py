"""Intake for raw collector output.

The collector hands over one text line per event, four pipe separated segments:
timestamp, level, service and message.  Intake is strict and mirrors the
independent ground-truth reader used by the acceptance checks:

* exactly four segments after ``strip().split("|")`` -> ``bad_fields``;
* timestamp must be exactly ten digits in [1600000000, 1900000000]
  -> ``bad_ts``;
* level must be one of ``info/low/medium/high/critical`` (compared case
  insensitively, the stored canonical form is lowercase) -> ``bad_tier``;
* service must match ``[a-z][a-z0-9_-]{1,15}`` -> ``bad_service``;
* the whitespace-normalised message must be non-empty and at most 120
  characters -> ``empty_text`` / ``long_text``.

Every input line is charged one abstract unit (the item touched).  Validation
itself is constant-work regular expression matching, so a normal accepted line
and a rejected line cost the same single intake unit; the record filed with the
index is charged there.

Each accepted record is assigned an id in acceptance order starting at 0.
"""

from __future__ import annotations

import re

from . import Meter

TIERS = ("info", "low", "medium", "high", "critical")
RANK = {name: position for position, name in enumerate(TIERS)}

TS_MIN = 1_600_000_000
TS_MAX = 1_900_000_000
MESSAGE_MAX = 120

# Reason codes are part of the run-summary contract.
REASON_CODES = (
    "bad_fields",
    "bad_ts",
    "bad_tier",
    "bad_service",
    "empty_text",
    "long_text",
)

_TS_RE = re.compile(r"[0-9]{10}\Z")
_ENTITY_RE = re.compile(r"[a-z][a-z0-9_-]{1,15}\Z")


def clean_message(message):
    """Collapse runs of whitespace inside a message."""
    return " ".join(message.split())


def classify_line(line):
    """Validate one raw line.

    Returns ``(record, reason)``: exactly one of the two is ``None``.  When the
    line is accepted the record carries ``id=-1`` until the caller assigns ids
    in acceptance order.
    """
    if not isinstance(line, str):
        return None, "bad_fields"
    text = line.strip()
    parts = text.split("|")
    if len(parts) != 4:
        return None, "bad_fields"

    ts_text, tier_text, entity, message_text = parts

    if not _TS_RE.match(ts_text):
        return None, "bad_ts"
    ts = int(ts_text)
    if not TS_MIN <= ts <= TS_MAX:
        return None, "bad_ts"

    tier = tier_text.lower()
    if tier not in RANK:
        return None, "bad_tier"

    if not _ENTITY_RE.match(entity):
        return None, "bad_service"

    message = clean_message(message_text)
    if not message:
        return None, "empty_text"
    if len(message) > MESSAGE_MAX:
        return None, "long_text"

    record = {
        "id": -1,
        "ts": ts,
        "tier": tier,
        "service": entity,
        "message": message,
    }
    return record, None


def parse_lines(lines, meter=None):
    """Split and validate raw lines into records.

    Returns ``(records, reasons)``.  ``reasons`` maps a short code to the number
    of lines dropped for it.  Ids are assigned in acceptance order starting at
    0 for this call; the pipeline re-numbers the concatenated stream so ids are
    global across per-line calls.
    """
    meter = meter if meter is not None else Meter()
    records = []
    reasons = {}
    for line in lines:
        meter.charge(1)
        record, reason = classify_line(line)
        if record is None:
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        record["id"] = len(records)
        records.append(record)
    return records, reasons
