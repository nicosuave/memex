"""Evaluate against existing blinded 0–3 grades, keeping every candidate in the pool."""

import argparse
import csv
import json
from collections import Counter
from math import log2
from pathlib import Path

from scoring import Collection, blend, ranking, score_case, views_fusion, words


def measure(order, grades):
    ranked = [grades[i] for i in order]

    def dcg(values):
        return sum((2**g - 1) / log2(i + 2) for i, g in enumerate(values[:10]))

    ideal = dcg(sorted(grades, reverse=True))
    return (
        int(ranked[0] >= 2),
        int(any(g >= 2 for g in ranked[:5])),
        dcg(ranked) / ideal if ideal else 0,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("scores", type=Path)
    parser.add_argument("splits", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    pools = [
        json.loads(p.read_text()) for p in sorted((args.cases / "pool").glob("*.json"))
    ]
    docs = {d["record_id"]: d["text"] for c in pools for d in c["candidates"]}
    corpus = Collection([words(d) for d in docs.values()])
    split = {
        v["case"]: v["split"]
        for v in csv.DictReader(args.splits.open())
        if v["corpus"] == "primary"
    }
    learned = {
        f.stem: json.loads(f.read_text())
        for f in args.scores.glob("*.json")
        if f.stem
        in (
            "uni",
            "uni-noexp",
            "sparseup",
            "splade",
            "deepimpact",
            "lilsr",
            "splade-doc",
            "splade-lexical",
        )
    }
    expansions = json.loads((args.scores / "d2q.json").read_text())
    with args.output.open("w") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(
            [
                "case",
                "split",
                "cohort",
                "words",
                "candidate_count",
                "known_useful",
                "views",
                "method",
                "first_useful",
                "five_useful",
                "ndcg10",
            ]
        )
        for case in pools:
            cid = case["id"]
            records = case["candidates"]
            grade = json.loads(
                (args.cases / "judgments" / (cid + ".json")).read_text()
            )["grades"]
            assert len(records) == len(grade)
            arms = score_case(case, corpus, expansions)
            for name, values in learned.items():
                arms[name] = values[cid]
                arms[name + "+bm25"] = blend((0.5, arms["lucene"]), (0.5, values[cid]))
            text = [words(d["text"]) for d in records]
            extra = [
                [corpus.bm25(Counter(words(q)), Counter(t), len(t)) for t in text]
                for q in case["alts"]
            ]
            fusions = views_fusion([arms["lucene"], *extra], records)
            for view, strategies in [
                ("primary", arms),
                ("assessor-alternates", fusions),
            ]:
                for arm, values in strategies.items():
                    hit, five, ndcg = measure(ranking(values, records), grade)
                    writer.writerow(
                        [
                            cid,
                            split.get(cid, "unassigned"),
                            cid.split("-")[0],
                            len(case["query"].split()),
                            len(records),
                            sum(g >= 2 for g in grade),
                            view,
                            arm,
                            hit,
                            five,
                            round(ndcg, 6),
                        ]
                    )


if __name__ == "__main__":
    main()
