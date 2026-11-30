# /// script
# dependencies = ["numpy"]
# ///
"""Score adjacent ordered/unordered SDM cliques and closest matched terms on the full index."""

import argparse
import json
from collections import Counter
from itertools import combinations, pairwise
from pathlib import Path

import numpy as np
from archive import top


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scratch", type=Path)
    parser.add_argument("--include-baseline", action="store_true")
    args = parser.parse_args()
    root = args.scratch
    meta = np.memmap(root / "collection.bin", dtype="<u8", mode="r").reshape(-1, 4)
    ids, ts, length, skip = meta.T
    mass = length.sum(dtype=np.float64)
    avg = length.mean()
    n = len(ids)
    terms, views = json.loads((root / "terms.json").read_text())
    posts = {
        t: np.fromfile(root / f"term-{i}.bin", dtype="<u4").reshape(-1, 2)
        for i, t in enumerate(terms)
    }
    pairs = {
        tuple(p): i for i, p in enumerate(json.loads((root / "pairs.json").read_text()))
    }
    with (root / "dependence.jsonl").open("w", buffering=1) as output:
        for c in json.loads((root / "cases.json").read_text()):
            if c["id"].startswith("recall"):
                continue
            rankings = []
            for q in views[c["id"]]:
                q = q[:12]
                eligible = (ts <= c["cut"]) & (skip == 0)
                matched = np.zeros(n, dtype=bool)
                ql = np.zeros(n, dtype=np.float32)
                bm = np.zeros_like(ql)
                bon = np.zeros_like(ql)
                valid = 0
                for term, k in Counter(q).items():
                    p = posts[term]
                    if not len(p):
                        continue
                    d = p[:, 0]
                    tf = p[:, 1].astype(float)
                    cf = tf.sum()
                    matched[d] = True
                    ql[d] += k * np.log1p(tf * mass / (1500 * cf))
                    bm[d] += (
                        k
                        * np.log((n + 1) / (len(p) + 0.5))
                        * 2.2
                        * tf
                        / (tf + 1.2 * (0.25 + 0.75 * length[d] / avg))
                    )
                    valid += k
                matched &= eligible
                penalty = np.log1p(length[matched].astype(float) / 1500)
                ql[matched] -= valid * penalty
                adjacent = Counter(pairwise(q))
                sdm = 0.8 * ql
                for a, b in {tuple(sorted(p)) for p in combinations(q, 2)}:
                    pi = pairs[a, b]
                    p = np.fromfile(root / f"pair-{pi}.bin", dtype="<u4").reshape(-1, 5)
                    if not len(p):
                        continue
                    d = p[:, 0]
                    if a != b:
                        bon[d] = np.maximum(bon[d], 1 / np.maximum(1, p[:, 4]))
                    order_fields = [
                        (1, adjacent[a, b]),
                        (2, adjacent[b, a] if a != b else 0),
                    ]
                    total = sum(k for _, k in order_fields)
                    for field, k in [*order_fields, (3, total)]:
                        cf = p[:, field].sum(dtype=np.float64)
                        if k and cf:
                            sdm[d] += (
                                0.1
                                * k
                                * np.log1p(
                                    p[:, field].astype(float) * mass / (1500 * cf)
                                )
                            )
                            sdm[matched] -= 0.1 * k * penalty
                rankings.append(
                    {
                        "sdm": top(sdm, matched, ids, 100),
                        "minimum-distance": top(bm + 2 * bon, matched, ids, 100),
                    }
                )
                if args.include_baseline:
                    rankings[-1]["bm25"] = top(bm, matched, ids, 100)
            output.write(json.dumps([c["id"], rankings]) + "\n")


if __name__ == "__main__":
    main()
