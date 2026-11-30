# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["numpy"]
# ///
"""Run classical rankers over matching postings across the entire restored index."""

import argparse
import json
from collections import Counter
from pathlib import Path

import numpy as np
from bm25_family import adaptive_saturation, variants


def top(scores, matched, ids, limit):
    # Include cutoff ties before applying a stable document ID tie-break.
    indices = np.flatnonzero(matched)
    if not len(indices):
        return []
    values = scores[indices]
    if len(indices) > limit:
        boundary = np.partition(values, -limit)[-limit]
        indices = indices[values >= boundary]
    order = np.lexsort((ids[indices], -scores[indices]))[:limit]
    return [(int(ids[i]), float(scores[i])) for i in indices[order]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scratch", type=Path)
    args = parser.parse_args()
    root = args.scratch
    meta = np.memmap(root / "collection.bin", dtype="<u8", mode="r").reshape(-1, 4)
    ids, time, length, excluded = meta.T
    n = len(ids)
    average = length.mean()
    mass = length.sum(dtype=np.float64)
    terms, queries = json.loads((root / "terms.json").read_text())
    postings = {}
    for i, term in enumerate(terms):
        path = root / f"term-{i}.bin"
        postings[term] = np.fromfile(path, dtype="<u4").reshape(-1, 2)
    exact = np.fromfile(root / "lengths.bin", dtype="<u4")
    assert len(exact) == n and np.mean(exact == length) > 0.45, (
        "length export must use the same segment generation"
    )
    exact_avg = exact.mean()
    adapt = {}
    for term, post in postings.items():
        if len(post):
            doc = post[:, 0]
            adapt[term] = adaptive_saturation(
                post[:, 1] / (0.6 + 0.4 * exact[doc] / exact_avg), n
            )
    with (root / "archive-scores.jsonl").open("w", buffering=1) as output:
        for case in json.loads((root / "cases.json").read_text()):
            key = case["id"]
            eligible = (time <= case["cut"]) & (excluded == 0)
            views = []
            for query in queries[key]:
                qtf = Counter(query)
                matched = np.zeros(n, dtype=bool)
                arms = {
                    name: np.zeros(n, dtype=np.float32)
                    for name in [
                        "bm25",
                        "atire",
                        "robertson",
                        "bm25l",
                        "bm25plus",
                        "tfidf",
                        "dirichlet",
                        "jm",
                        "query-tf",
                        "pl2",
                    ]
                }
                for term, count in qtf.items():
                    post = postings[term]
                    if not len(post):
                        continue
                    doc = post[:, 0]
                    tf = post[:, 1].astype(float)
                    dl = length[doc].astype(float)
                    dl = np.maximum(dl, 1)
                    df = len(doc)
                    cf = tf.sum()
                    ratio = 0.25 + 0.75 * dl / average
                    saturation = 2.2 * tf / (tf + 1.2 * ratio)
                    normalized = tf / ratio
                    idf = np.log((n + 1) / (df + 0.5))
                    arms["bm25"][doc] += count * idf * saturation
                    arms["atire"][doc] += count * np.log(n / df) * saturation
                    arms["robertson"][doc] += (
                        count * np.log((n - df + 0.5) / (df + 0.5)) * saturation
                    )
                    arms["bm25l"][doc] += (
                        count
                        * idf
                        * 2.2
                        * ((normalized + 0.5) / (1.7 + normalized) - 0.5 / 1.7)
                    )
                    arms["bm25plus"][doc] += (
                        count * np.log((n + 1) / df) * (1 + saturation)
                    )
                    arms["tfidf"][doc] += (
                        count
                        * idf
                        * (1 + np.log1p(np.log(tf)))
                        / (0.8 + 0.2 * dl / average)
                    )
                    arms["query-tf"][doc] += 9 * count / (8 + count) * idf * saturation
                    arms["dirichlet"][doc] += count * np.log1p(tf / (1500 * cf / mass))
                    arms["jm"][doc] += count * np.log1p(4 * tf / dl / (cf / mass))
                    normtf = tf * np.log2(1 + average / dl)
                    mean = cf / n
                    arms["pl2"][doc] += (
                        count
                        * (
                            normtf * np.log2(normtf / mean)
                            + (mean - normtf) / np.log(2)
                            + 0.5 * np.log2(2 * np.pi * normtf)
                        )
                        / (normtf + 1)
                    )
                    for name, values in variants(
                        tf, exact[doc], dl, n, df, exact_avg, adapt[term]
                    ).items():
                        if name not in arms:
                            arms[name] = np.zeros(n, dtype=np.float32)
                        arms[name][doc] += count * values
                    matched[doc] = True
                matched &= eligible
                valid_terms = sum(count for t, count in qtf.items() if len(postings[t]))
                arms["dirichlet"][matched] -= valid_terms * np.log1p(
                    length[matched].astype(float) / 1500
                )
                views.append(
                    {
                        name: top(values, matched, ids, 100)
                        for name, values in arms.items()
                    }
                )
            output.write(json.dumps([key, views]) + "\n")


if __name__ == "__main__":
    main()
