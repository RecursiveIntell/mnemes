#!/usr/bin/env python3
"""Judged retrieval evaluation for Mnemes — metric exactness, not retrieval quality.

There are two separate retrieval questions:

1. Does sparse shard routing agree with exhaustive retrieval? ->
   `benchmark-shard-routing.py` (existing).
2. Does a ranking return the judged relevant items and keep judged-irrelevant
   items out? -> this script.

The existing benchmark treats exhaustive search as the reference, so it cannot
catch the case where both sparse and exhaustive miss the judged answer. This
script measures judged relevance directly.

Modes:

* `--self-check`: run the metric code over a fixed ranking that contains
  deliberate misses, a stale leak and a no-answer error, and fail unless the
  reported numbers match hand-computed expectations. This proves the metric
  math (and that it can fail) with no embedder.

* real: substitute a real embedding/BM25 ranking over the fixture store (see
  judged-set-v1.md) and call evaluate() identically. The judged fixture would
  be seeded by a store where each fact's id is known.

No raw query text or fact content is written to output; queries are keyed by
SHA-256, facts by fixture label.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path


def recall_at_k(found: set[str], relevant: set[str]) -> float:
    if not relevant:
        return 1.0
    return len(found & relevant) / len(relevant)


def precision_at_k(found: list[str], relevant: set[str], k: int) -> float:
    return len(set(found[:k]) & relevant) / k if k else 0.0


def evaluate(query: dict, returned: list[str], k: int) -> dict:
    relevant = set(query.get("relevant", []))
    irrelevant = set(query.get("irrelevant_never", []))
    found = set(returned[:k])
    # A no-answer query is disciplined only if it surfaced no judged fact at
    # all — surfacing an "irrelevant_never" item is still an error.
    no_answer_ok = query["kind"] == "no_answer" and not (found & (relevant | irrelevant))
    return {
        "recall_at_k": recall_at_k(found, relevant),
        "precision_at_k": precision_at_k(returned, relevant, k),
        "stale_included": bool(irrelevant & found),
        "no_answer_ok": no_answer_ok,
    }


def load_judged(path: Path) -> list[dict]:
    return json.loads(path.read_text())["queries"]


# Fixed ranking engineered to hit every failure mode. Labels match judged-set-v1.json.
SELF_CHECK_RANKING = {
    "q_para_01": ["fact_mint", "other_a", "other_b"],          # full recall
    "q_para_02": ["other_c", "other_d"],                       # total miss
    "q_noanswer_01": ["fact_mint"],                            # answers when it shouldn't
    "q_temporal_01": ["fact_reactor_v2", "fact_reactor_v1"],   # stale leak
    "q_superseded_01": ["fact_policy_v2"],                     # correct suppression
    "q_scoped_01": ["fact_password"],                          # correct
    "q_missing_01": [],                                        # nothing surfaced
}


def self_check(queries: list[dict], k: int) -> bool:
    metrics = {q["id"]: evaluate(q, SELF_CHECK_RANKING.get(q["id"], []), k) for q in queries}
    expect = {
        "q_para_01": {"recall_at_k": 1.0, "stale_included": False},
        "q_para_02": {"recall_at_k": 0.0},
        "q_noanswer_01": {"no_answer_ok": False},
        "q_temporal_01": {"recall_at_k": 1.0, "stale_included": True},
        "q_superseded_01": {"recall_at_k": 1.0, "stale_included": False},
        "q_scoped_01": {"recall_at_k": 1.0},
        "q_missing_01": {"recall_at_k": 0.0},  # a real answer exists and is missed
    }
    ok = True
    for qid, e in expect.items():
        got = metrics[qid]
        for field, want in e.items():
            if abs(got[field] - want) > 1e-9:
                print(f"  FAIL {qid}.{field}: got {got[field]} want {want}", file=sys.stderr)
                ok = False
    print("self-check PASS" if ok else "self-check FAIL")
    return ok


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--judged-set", default="judged-set-v1.json")
    ap.add_argument("--out")
    ap.add_argument("--top-k", type=int, default=5)
    ap.add_argument("--self-check", action="store_true")
    args = ap.parse_args()
    base = Path(__file__).resolve().parent
    queries = load_judged(base / args.judged_set)
    if args.self_check:
        return 0 if self_check(queries, args.top_k) else 1
    sys.stderr.write(
        "real run: inject a ranking over the fixture store and call evaluate(); "
        "metric math is proven by --self-check\n"
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())