# /// script
# dependencies = ["numpy"]
# ///
"""Exploratory matched-pool comparisons trained only on the historical development split."""

import argparse
import csv
import json
import re
from collections import Counter
from pathlib import Path

import numpy as np
from scoring import Collection, norm, ranking, words
from split_search import SplitSearch

ROUTES = ["lucene", "whole-and-parts", "passage-150-sum", "uni", "splade", "sparseup"]


def fit(x, y):
    x = np.array(x)
    return np.linalg.solve(x.T @ x + np.eye(x.shape[1]), x.T @ np.array(y))


def query_features(q):
    return [
        1,
        min(len(words(q)), 12) / 12,
        bool(re.search(r"\w[-./_:]\w", q)),
        bool(re.search(r"\d", q)),
        '"' in q,
        len(q) / max(1, len(words(q))) / 12,
    ]


def views(case, stats):
    docs = case["candidates"]
    tokens = [words(d["text"]) for d in docs]

    def score(q):
        qw = Counter(words(q))
        return [stats.bm25(qw, Counter(t), len(t)) for t in tokens]

    values = [score(q) for q in [case["query"], *case["alts"]]]
    positions = np.vstack([np.argsort(ranking(v, docs)) + 1 for v in values])
    norms = np.array([norm(v) for v in values])
    features = np.vstack(
        [
            np.ones(len(docs)),
            norms[0],
            norms.max(axis=0),
            norms.mean(axis=0),
            norms.std(axis=0),
            (positions <= 5).mean(axis=0),
            (1 / positions).mean(axis=0),
        ]
    ).T
    # Copeland scores count pairwise majority wins over the supplied views.
    votes = np.sign(positions[:, None, :] - positions[:, :, None]).sum(axis=0)
    return features, np.sign(votes).sum(axis=1), score


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("historic", type=Path)
    p.add_argument("--dictionary", type=Path, default="/usr/share/dict/words")
    args = p.parse_args()
    r = args.root
    rows = list(csv.DictReader((r / "pools.csv").open()))
    outcomes = {}
    for row in rows:
        if (
            row["split"] == "development"
            and row["method"] in ROUTES
            and row["views"] == "primary"
        ):
            outcomes.setdefault(row["case"], {})[row["method"]] = int(
                row["first_useful"]
            )
    x = []
    y = []
    rx = []
    ry = []
    for k, target in outcomes.items():
        c = json.loads((args.historic / "pool" / (k + ".json")).read_text())
        labels = json.loads((args.historic / "judgments" / (k + ".json")).read_text())[
            "grades"
        ]
        rx.append(query_features(c["query"]))
        ry.append([target[m] for m in ROUTES])
        stats = Collection([words(d["text"]) for d in c["candidates"]])
        features, _, _ = views(c, stats)
        x.extend(features)
        y.extend(g >= 2 for g in labels)
    fuser, router = fit(x, y), fit(rx, ry)
    rankings = json.loads((r / "all-rankings.json").read_text())
    generated = json.loads((r / "generated-queries.json").read_text())
    cases = [
        json.loads(p.read_text())
        for p in sorted((r / "open-pools/pool").glob("*.json"))
    ]
    splitter = SplitSearch(
        {d["text"] for c in cases for d in c["candidates"]}, args.dictionary
    )
    for c in cases:
        k = c["id"]
        docs = c["candidates"]

        def order(scores, docs=docs, unique=c["unique"]):
            result = []
            seen = set()
            for i in ranking(scores, docs):
                d = docs[i]
                if not unique or d["session_id"] not in seen:
                    result.append(d["doc_id"])
                seen.add(d["session_id"])
            return result

        tokens = [splitter.tokenize(d["text"]) for d in docs]
        stats = Collection(tokens)
        qw = Counter(splitter.tokenize(c["query"]))
        rankings[k]["matched-generate-test-local"] = order(
            [stats.bm25(qw, Counter(t), len(t)) for t in tokens]
        )
        features, copeland, score = views(
            c, Collection([words(d["text"]) for d in docs])
        )
        if c["alts"]:
            rankings[k]["matched-learned-view-fusion"] = order(features @ fuser)
            rankings[k]["matched-condorcet"] = order(copeland)
        route = ROUTES[np.argmax(query_features(c["query"]) @ router)]
        rankings[k]["matched-learned-router"] = rankings[k]["matched-" + route]
        for name, query in generated[k].items():
            rankings[k]["matched-" + name + "-only"] = order(score(query))
    (r / "all-rankings.json").write_text(json.dumps(rankings))


if __name__ == "__main__":
    main()
