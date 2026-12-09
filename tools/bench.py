"""Print the current value of every counted target next to its threshold.

Run from the repository root::

    python tools/bench.py

The batch is generated here, so the numbers move only when the implementation
moves.  Every line is one target: current value, comparison, threshold, verdict.
"""

from __future__ import annotations

import gc
import random
import re
import sys
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from alertcorr import Meter, index, pipeline  # noqa: E402

VOCAB = ('timeout', 'retry', 'connection', 'refused', 'quota', 'expired', 'token', 'login', 'failed', 'slow', 'rebuild', 'miss', 'stale', 'disk', 'full', 'killed', 'restart', 'deploy', 'rollback', 'canary', 'latency', 'spike', 'panic', 'trace', 'span', 'pool', 'write', 'read', 'lock', 'deadlock', 'queue', 'backlog', 'drop', 'throttle', 'rotate', 'denied', 'leaked', 'orphan', 'corrupt', 'saturated')
ENTITIES = ('api', 'auth', 'billing', 'catalog', 'checkout', 'search', 'ship', 'web')
TIERS = ('info', 'low', 'medium', 'high', 'critical')
WEIGHTS = (0.3, 0.35, 0.2, 0.1, 0.05)
RANK = {name: position for position, name in enumerate(TIERS)}
FLOOR_KEY = "min_severity"

CORPUS = 400
BATCH_BAD = 20
QUERIES = 40
CAPACITY = 8

LARGE_CORPUS = 4000
LARGE_BAD = 200
LARGE_QUERIES = 400

ACC_MIN = 0.95
QUERY_OPS_MAX = 1220
QUERY_OPS_ONE_MAX = 1145
WARM_RATIO_MAX = 0.05
INDEX_BYTES_MAX = 27610
BUILD_OPS_MAX = 819
LARGE_QUERY_OPS_MAX = 114945
LARGE_MEMORY_MAX = 2866454
ACCEPTED_EXPECT = CORPUS - BATCH_BAD

_TS = re.compile(r"[0-9]{10}\Z")
_ENTITY = re.compile(r"[a-z][a-z0-9_-]{1,15}\Z")
_WORD = re.compile(r"[a-z0-9]+")


def make_lines(seed, n):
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


def parse_reference(lines):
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
                "service": entity,
                "message": message,
                "tokens": _WORD.findall(message.lower()),
            }
        )
    return records


def reference_hits(records, spec):
    floor = RANK[spec[FLOOR_KEY]]
    hits = [
        {"id": r["id"], "ts": r["ts"], "tier": r["tier"], "service": r["service"]}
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


def batch_with_rejects(seed, total, bad):
    good = make_lines(seed, total - bad)
    half = len(good) // 2
    noisy = bad_lines() * (bad // len(bad_lines()))
    return good[:half] + noisy + good[half:]


def rows():
    out = []
    random.seed(20261119)
    lines = batch_with_rejects(21, CORPUS, BATCH_BAD)
    reference = parse_reference(lines)

    build_meter = Meter()
    state = pipeline.build(lines, capacity=CAPACITY, meter=build_meter)
    out.append(("ingest+build ops", build_meter.ops, "<=", BUILD_OPS_MAX))

    report = pipeline.summarize(state)
    out.append(("accepted count", report["accepted"], "==", ACCEPTED_EXPECT))

    data = index.serialize(state["index"])
    out.append(("serialized bytes", len(data), "<=", INDEX_BYTES_MAX))

    specs = make_specs(31, QUERIES)
    scores = []
    for spec in specs:
        got = pipeline.search(state, spec)["hits"]
        scores.append(f1(got, reference_hits(reference, spec)))
    out.append(("mean f1", round(sum(scores) / len(scores), 4), ">=", ACC_MIN))

    state2 = pipeline.build(lines, capacity=CAPACITY)
    for spec in specs:
        pipeline.search(state2, spec)
    out.append(("query ops (40)", state2["meter"].ops, "<=", QUERY_OPS_MAX))

    state3 = pipeline.build(lines, capacity=CAPACITY)
    for spec in make_specs(32, QUERIES, limit=1):
        pipeline.search(state3, spec)
    out.append(("query ops (limit 1)", state3["meter"].ops, "<=", QUERY_OPS_ONE_MAX))

    large_lines = batch_with_rejects(71, LARGE_CORPUS, LARGE_BAD)
    large_reference = parse_reference(large_lines)
    large_state = pipeline.build(large_lines, capacity=CAPACITY)
    large_specs = make_specs(201, LARGE_QUERIES)
    large_scores = [
        f1(pipeline.search(large_state, spec)["hits"], reference_hits(large_reference, spec))
        for spec in large_specs
    ]
    out.append(("10x mean f1", round(sum(large_scores) / len(large_scores), 4), ">=", ACC_MIN))
    out.append(("10x query ops", large_state["meter"].ops, "<=", LARGE_QUERY_OPS_MAX))

    memory_lines = batch_with_rejects(72, LARGE_CORPUS, LARGE_BAD)
    memory_specs = make_specs(202, LARGE_QUERIES)
    gc.collect()
    tracemalloc.start()
    memory_state = pipeline.build(memory_lines, capacity=CAPACITY)
    for spec in memory_specs[:100]:
        pipeline.search(memory_state, spec)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    out.append(("10x peak memory", peak, "<=", LARGE_MEMORY_MAX))

    state4 = pipeline.build(lines, capacity=CAPACITY)
    warm_specs = [
        {"term": VOCAB[index % 4], FLOOR_KEY: TIERS[index % len(TIERS)], "limit": 5}
        for index in range(8)
    ]
    before = state4["meter"].ops
    first = [pipeline.search(state4, spec)["hits"] for spec in warm_specs]
    first_cost = state4["meter"].ops - before
    before = state4["meter"].ops
    second = [pipeline.search(state4, spec)["hits"] for spec in warm_specs]
    second_cost = state4["meter"].ops - before
    ratio = 1.0 if not first_cost else second_cost / first_cost
    out.append(("warm/cold ops ratio", round(ratio, 3), "<=", WARM_RATIO_MAX))
    warm_wrong = sum(
        1
        for spec, hits in zip(warm_specs, second)
        if f1(hits, reference_hits(reference, spec)) < 1.0
    )
    out.append(("warm answers wrong", warm_wrong, "==", 0))

    cold = pipeline.build(lines, capacity=CAPACITY)
    mismatches = 0
    for spec in specs[:12]:
        want = reference_hits(reference, spec)
        a = pipeline.search(cold, spec)["hits"]
        b = pipeline.search(cold, spec)["hits"]
        if a != b or f1(a, want) < 1.0:
            mismatches += 1
    out.append(("consistency mismatches", mismatches, "==", 0))

    malformed_state = pipeline.build(bad_lines())
    bad_report = pipeline.summarize(malformed_state)
    out.append(("malformed rejected", bad_report["rejected"], "==", 10))

    probe = pipeline.build(make_lines(22, 60), capacity=CAPACITY)
    snapshot = (pipeline.text(probe), index.serialize(probe["index"]))
    leaked = 0
    for spec in (
        {"term": "Timeout", FLOOR_KEY: TIERS[0], "limit": 5},
        {"term": "timeout", FLOOR_KEY: "fatal", "limit": 5},
        {"term": "timeout", FLOOR_KEY: TIERS[0], "limit": 0},
        {"term": "timeout", FLOOR_KEY: TIERS[0], "limit": 99},
        {"term": "", FLOOR_KEY: TIERS[0], "limit": 5},
        {"term": 7, FLOOR_KEY: TIERS[0], "limit": 5},
        {"term": "timeout", FLOOR_KEY: TIERS[0]},
        {"term": "timeout", FLOOR_KEY: TIERS[0], "limit": 5, "extra": 1},
        {"term": "timeout", FLOOR_KEY: TIERS[0], "limit": True},
        "not a condition",
    ):
        try:
            answer = pipeline.search(probe, spec)
            if answer.get("ok"):
                leaked += 1
        except Exception:
            leaked += 1
    if (pipeline.text(probe), index.serialize(probe["index"])) != snapshot:
        leaked += 1
    out.append(("bad requests accepted", leaked, "==", 0))

    one = pipeline.build(make_lines(23, CORPUS), capacity=CAPACITY)
    two = pipeline.build(make_lines(23, CORPUS), capacity=CAPACITY)
    same_bytes = index.serialize(one["index"]) == index.serialize(two["index"])
    out.append(("identical bytes", 1 if same_bytes else 0, "==", 1))
    same_text = pipeline.text(one) == pipeline.text(two)
    out.append(("identical summary", 1 if same_text else 0, "==", 1))
    return out


def main():
    print("%-24s %14s %5s %-10s %s" % ("target", "value", "", "threshold", "verdict"))
    failures = 0
    try:
        measured = rows()
    except Exception as exc:  # pragma: no cover - the initial build can raise
        print("measurement failed: %r" % (exc,))
        return 1
    for name, value, op, limit in measured:
        if op == "<=":
            ok = value <= limit
        elif op == ">=":
            ok = value >= limit
        else:
            ok = value == limit
        failures += 0 if ok else 1
        print(
            "%-24s %14s %5s %-10s %s"
            % (name, value, "", op + " " + str(limit), "PASS" if ok else "FAIL")
        )
    print("\n%d/%d targets met" % (len(measured) - failures, len(measured)))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
