"""Public checks for the Alert correlation pipeline.

The batch below is generated deterministically so a failure is reproducible.
Nothing here measures a budget; it pins the contract that the counted targets
are built on: what a batch reports about itself, what a hit looks like, how the
level floor narrows a result, and that a malformed segment never reaches the
payload list.
"""

from __future__ import annotations

import json
import random
import re

from alertcorr import pipeline


VOCAB = ('timeout', 'retry', 'connection', 'refused', 'quota', 'expired', 'token', 'login', 'failed', 'slow', 'rebuild', 'miss', 'stale', 'disk', 'full', 'killed', 'restart', 'deploy', 'rollback', 'canary', 'latency', 'spike', 'panic', 'trace', 'span', 'pool', 'write', 'read', 'lock', 'deadlock', 'queue', 'backlog', 'drop', 'throttle', 'rotate', 'denied', 'leaked', 'orphan', 'corrupt', 'saturated')
ENTITIES = ('api', 'auth', 'billing', 'catalog', 'checkout', 'search', 'ship', 'web')
TIERS = ('info', 'low', 'medium', 'high', 'critical')
WEIGHTS = (0.3, 0.35, 0.2, 0.1, 0.05)
RANK = {name: position for position, name in enumerate(TIERS)}
FLOOR_KEY = "min_severity"
ENTITY_KEY = "service"

CORPUS = 400
BAD = 20
QUERIES = 40
CAPACITY = 8

LARGE_CORPUS = 4000
LARGE_BAD = 200
LARGE_QUERIES = 400

ACCEPTED_EXPECT = CORPUS - BAD

EXPECTED_FIELDS = {
    "accepted",
    "rejected",
    "reject_reasons",
    "records",
    "terms",
    "requests",
    "hits",
    "cache_hits",
    "cache_misses",
    "top_services",
    "version",
}
REASON_CODES = {
    "bad_fields",
    "bad_ts",
    "bad_tier",
    "bad_service",
    "empty_text",
    "long_text",
}

_TS = re.compile(r"[0-9]{10}\Z")
_ENTITY = re.compile(r"[a-z][a-z0-9_-]{1,15}\Z")
_WORD = re.compile(r"[a-z0-9]+")


# --------------------------------------------------------------------------- #
# batch construction
# --------------------------------------------------------------------------- #
def make_lines(seed, n):
    """Deterministic batch of well formed segments."""
    rng = random.Random(seed)
    stamp = 1700000000
    lines = []
    for _ in range(n):
        stamp += rng.randint(17, 57)
        tier = rng.choices(TIERS, weights=WEIGHTS)[0]
        if rng.random() < 0.15:
            tier = tier.upper()
        entity = rng.choice(ENTITIES)
        words = rng.choices(VOCAB, k=3)
        shown = [word.capitalize() if rng.random() < 0.3 else word for word in words]
        lines.append("%d|%s|%s|%s: %s %s." % (stamp, tier, entity, shown[0], shown[1], shown[2]))
    return lines


def bad_lines():
    """Ten malformed segments, one or more per reason code."""
    t0 = TIERS[0]
    e0 = ENTITIES[0]
    return [
        "not-a-log-line",
        "1700000000|%s|%s" % (t0, e0),
        "1700000000|%s|%s|extra|segments" % (t0, e0),
        "170000000|%s|%s|timeout" % (t0, e0),
        "1500000000|%s|%s|timeout" % (t0, e0),
        "1700000000|fatal|%s|timeout" % e0,
        "1700000000|%s|API|timeout" % t0,
        "1700000000|%s|a|timeout" % t0,
        "1700000000|%s|%s|" % (t0, e0),
        "1700000000|%s|%s|%s" % (t0, e0, "x" * 130),
    ]


def malformed_24():
    """Twenty four malformed segments, four per reason code."""
    t0 = TIERS[0]
    e0 = ENTITIES[0]
    return [
        "not-a-log-line",
        "1700000000|%s|%s" % (t0, e0),
        "1700000000|%s|%s|a|b" % (t0, e0),
        "no-separator-at-all",
        "170000000|%s|%s|timeout" % (t0, e0),
        "1500000000|%s|%s|timeout" % (t0, e0),
        "1950000000|%s|%s|timeout" % (t0, e0),
        "1600000000x|%s|%s|timeout" % (t0, e0),
        "1700000000|fatal|%s|timeout" % e0,
        "1700000000||%s|timeout" % e0,
        "1700000000|warning|%s|timeout" % e0,
        "1700000000|INFO2|%s|timeout" % e0,
        "1700000000|%s|API|timeout" % t0,
        "1700000000|%s|a|timeout" % t0,
        "1700000000|%s|1%s|timeout" % (t0, e0),
        "1700000000|%s|%s!|timeout" % (t0, e0),
        "1700000000|%s|%s|" % (t0, e0),
        "1700000000|%s|%s|   " % (t0, e0),
        "1700000000|%s|%s|\t" % (t0, e0),
        "1700000000|%s|%s| " % (t0, e0),
        "1700000000|%s|%s|%s" % (t0, e0, "x" * 130),
        "1700000000|%s|%s|%s" % (t0, e0, "y" * 121),
        "1700000000|%s|%s|%s" % (t0, e0, "z" * 200),
        "1700000000|%s|%s|%s" % (t0, e0, "word " * 40),
    ]


def malformed_7():
    """Seven malformed segments, one per reason code plus two extras."""
    t0 = TIERS[0]
    e0 = ENTITIES[0]
    return [
        "broken-line-without-separators",
        "1700000000|%s|%s|a|b" % (t0, e0),
        "170000000|%s|%s|timeout" % (t0, e0),
        "1700000000|fatal|%s|timeout" % e0,
        "1700000000|%s|API|timeout" % t0,
        "1700000000|%s|%s|" % (t0, e0),
        "1700000000|%s|%s|%s" % (t0, e0, "q" * 140),
    ]


def batch_with_rejects(seed, total, bad):
    """A batch of ``total`` segments that carries ``bad`` malformed ones."""
    good = make_lines(seed, total - bad)
    half = len(good) // 2
    noisy = bad_lines() * (bad // len(bad_lines()))
    return good[:half] + noisy + good[half:]


# --------------------------------------------------------------------------- #
# ground truth
# --------------------------------------------------------------------------- #
def parse_reference(lines):
    """Independent reading of a batch, used as ground truth."""
    records = []
    for line in lines:
        parts = line.strip().split("|")
        if len(parts) != 4:
            continue
        ts_text, tier, entity, message = parts
        if not _TS.match(ts_text):
            continue
        if not 1600000000 <= int(ts_text) <= 1900000000:
            continue
        tier = tier.lower()
        if tier not in RANK:
            continue
        if not _ENTITY.match(entity):
            continue
        message = " ".join(message.split())
        if not message or len(message) > 120:
            continue
        records.append(
            {
                "id": len(records),
                "ts": int(ts_text),
                "tier": tier,
                ENTITY_KEY: entity,
                "message": message,
                "tokens": _WORD.findall(message.lower()),
            }
        )
    return records


def reference_hits(records, spec):
    floor = RANK[spec[FLOOR_KEY]]
    hits = [
        {"id": r["id"], "ts": r["ts"], "tier": r["tier"], ENTITY_KEY: r[ENTITY_KEY]}
        for r in records
        if spec["term"] in r["tokens"] and RANK[r["tier"]] >= floor
    ]
    hits.sort(key=lambda item: (-item["ts"], item["id"]))
    return hits[: spec["limit"]]


def make_specs(seed, n, limit=5):
    rng = random.Random(seed)
    return [
        {"term": rng.choice(VOCAB), FLOOR_KEY: rng.choice(TIERS), "limit": limit}
        for _ in range(n)
    ]


def busiest_term(records):
    counts = {}
    for record in records:
        for token in record["tokens"]:
            counts[token] = counts.get(token, 0) + 1
    return max(sorted(counts), key=lambda token: counts[token])


def f1(got, want):
    got_ids = {hit["id"] for hit in got}
    want_ids = {hit["id"] for hit in want}
    if not want_ids:
        return 1.0 if not got_ids else 0.0
    if not got_ids:
        return 0.0
    common = len(got_ids & want_ids)
    if not common:
        return 0.0
    precision = common / len(got_ids)
    recall = common / len(want_ids)
    return 2 * precision * recall / (precision + recall)


def ids(hits):
    return [hit["id"] for hit in hits]


def key_of(spec):
    return (spec["term"], spec[FLOOR_KEY], spec["limit"])


def test_batch_counts_clean_and_malformed():
    lines = make_lines(11, 46) + bad_lines()
    state = pipeline.build(lines)
    report = pipeline.summarize(state)
    assert report["accepted"] == 46
    assert report["rejected"] == 10
    assert report["records"] == 46
    assert sum(report["reject_reasons"].values()) == 10


def test_hit_shape_and_order():
    lines = make_lines(12, 120)
    reference = parse_reference(lines)
    state = pipeline.build(lines)
    spec = {"term": busiest_term(reference), FLOOR_KEY: TIERS[0], "limit": 5}
    answer = pipeline.search(state, spec)
    assert answer["ok"] is True
    hits = answer["hits"]
    assert isinstance(hits, list)
    assert len(hits) == 5
    for hit in hits:
        assert set(hit) == {"id", "ts", "tier", "service"}
        assert isinstance(hit["id"], int) and not isinstance(hit["id"], bool)
        assert hit["tier"] in RANK
    order = [(-hit["ts"], hit["id"]) for hit in hits]
    assert order == sorted(order)


def test_floor_narrows_result():
    lines = make_lines(13, 140)
    reference = parse_reference(lines)
    state = pipeline.build(lines)
    spec = {"term": busiest_term(reference), FLOOR_KEY: TIERS[1], "limit": 10}
    got = [hit["id"] for hit in pipeline.search(state, spec)["hits"]]
    want = [hit["id"] for hit in reference_hits(reference, spec)]
    assert got == want
    assert all(RANK[hit["tier"]] >= RANK[TIERS[1]] for hit in pipeline.search(state, spec)["hits"])


def test_malformed_segments_do_not_reach_payload():
    good = make_lines(14, 24)
    lines = good[:12] + bad_lines() + good[12:]
    state = pipeline.build(lines)
    report = pipeline.summarize(state)
    assert report["accepted"] == 24
    assert report["rejected"] == 10
    assert report["records"] == 24


def test_summary_schema_complete():
    lines = make_lines(15, 40)
    state = pipeline.build(lines)
    report = pipeline.summarize(state)
    assert set(report) == EXPECTED_FIELDS
    assert report["version"] == "1"
    assert report["accepted"] == 40
    assert isinstance(report["top_services"], list)
    assert len(report["top_services"]) <= 3
    rendered = pipeline.text(state)
    assert json.loads(rendered)["accepted"] == 40
