"""Combine actual alternate-query result lists, enforce grouping, and materialize matched pools."""

import argparse
import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path


def rows(path):
    return map(json.loads, path.open())


def squared_overlap(a, b):
    return len(a & b) / max(1, len(a | b))


def fuse(pages):
    """All rules use the same list membership and caller-provided wordings."""
    heads = [{d for d, _ in page[:10]} for page in pages]
    duplicate = {}
    weights = []
    for i, page in enumerate(pages):
        ids = tuple(d for d, _ in page)
        duplicate.setdefault(ids, []).append(i)
        weights.append(
            1
            / (
                1
                + sum(
                    squared_overlap(heads[i], head)
                    for j, head in enumerate(heads)
                    if i != j
                )
            )
        )
    scores = defaultdict(lambda: defaultdict(float))
    votes = defaultdict(int)
    for j, page in enumerate(pages):
        if not page:
            continue
        low = min(v for _, v in page)
        high = max(v for _, v in page)
        for rank, (d, v) in enumerate(page, 1):
            r = 1 / (60 + rank)
            normalized = (v - low) / max(1e-10, high - low)
            scores["rrf60"][d] += r
            scores["rrf10"][d] += 1 / (10 + rank)
            scores["combsum"][d] += normalized
            scores["raw-sum"][d] += v
            scores["prioritize-primary"][d] += normalized * (2 if j == 0 else 1)
            scores["overlap-discount"][d] += normalized * weights[j]
            scores["deduplicated-rrf"][d] += r / len(
                duplicate[tuple(x for x, _ in page)]
            )
            votes[d] += 1
    scores["combmnz"] = {d: v * votes[d] for d, v in scores["combsum"].items()}
    # A single list passes through intact including score ties.
    return {
        name: (
            [d for d, _ in pages[0]]
            if len(pages) == 1
            else sorted(values, key=lambda d: (-values[d], d))
        )
        for name, values in scores.items()
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("scratch", type=Path)
    p.add_argument(
        "--replicate", action="store_true", help="Keep the four replication methods"
    )
    args = p.parse_args()
    root = args.scratch
    cases = {c["id"]: c for c in json.loads((root / "cases.json").read_text())}
    docs = {d["doc_id"]: d for d in rows(root / "records.jsonl")}
    arms = {k: {"served": [d for d, _ in v]} for k, v in rows(root / "native.jsonl")}
    sources = (
        ["dependence", "fields"]
        if args.replicate
        else ["archive-scores", "dependence", "fields", "feedback"]
    )
    for name in sources:
        for k, views in rows(root / (name + ".jsonl")):
            names = set().union(*(view.keys() for view in views))
            for method in sorted(names):
                if args.replicate and method not in {
                    "bm25",
                    "minimum-distance",
                    "bm25f",
                }:
                    continue
                orders = fuse([v.get(method, []) for v in views])
                arms[k][method] = orders.get("rrf60", [])
                if not args.replicate and method == "bm25" and len(views) > 1:
                    arms[k].update({"fusion-" + m: o for m, o in orders.items()})
    if not args.replicate:
        for k, methods, _ in rows(root / "iterative.jsonl"):
            arms[k].update(methods)
    out = root / "open-pools" / "pool"
    out.mkdir(exist_ok=True, parents=True)
    for k, methods in arms.items():
        c = cases[k]
        for method, page in list(methods.items()):
            seen = set()
            filtered = []
            for d in page:
                candidate = docs[d]
                assert candidate["ts_ms"] <= c["cut"]
                session = candidate["session_id"]
                if c["unique"] and session in seen:
                    continue
                seen.add(session)
                filtered.append(d)
            methods[method] = filtered
        if not k.startswith(("new-cli", "call-mcp")):
            continue
        pool = sorted(
            {
                d
                for m, page in methods.items()
                for d in page[: (20 if m == "served" else 8)]
            }
        )
        enriched = []
        for d in pool:
            rec = dict(docs[d])
            rec["text"] = rec["text"][:2400]
            rec["ts"] = datetime.fromtimestamp(rec["ts_ms"] / 1000, UTC).isoformat()
            enriched.append(rec)
        (out / (k + ".json")).write_text(
            json.dumps(
                {
                    "id": k,
                    "query": c["views"][0],
                    "alts": c["views"][1:],
                    "until_ms": c["cut"],
                    "project": c.get("project"),
                    "unique": c["unique"],
                    "limit": c["limit"],
                    "candidates": enriched,
                }
            )
        )
    (root / "rankings.json").write_text(json.dumps(arms))
    if args.replicate:
        (root / "all-rankings.json").write_text(json.dumps(arms))
    print(
        "Actual-call candidate counts",
        sum(len(json.loads(p.read_text())["candidates"]) for p in out.glob("*.json")),
    )


if __name__ == "__main__":
    main()
