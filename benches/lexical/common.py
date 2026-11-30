"""Rank exactly the same open-archive candidates with lexical aggregation and learned methods."""

import json
import re
import sys
from collections import Counter
from pathlib import Path

from controls import add_controls
from scoring import Collection, blend, ranking, score_case, views_fusion, words


def main(root):
    base = json.loads((root / "rankings.json").read_text())
    cases = [
        json.loads(p.read_text())
        for p in sorted((root / "open-pools/pool").glob("*.json"))
    ]
    corpus = Collection(
        [words(t) for t in {d["text"] for c in cases for d in c["candidates"]}]
    )
    expansions = json.loads((root / "open-scores/d2q.json").read_text())
    models = {
        p.stem: json.loads(p.read_text())
        for p in (root / "open-scores").glob("*.json")
        if p.stem != "d2q"
    }
    alternates = {
        p.stem: json.loads(p.read_text())
        for p in (root / "alt-scores").glob("*.json")
        if p.stem != "d2q"
    }
    assert set(models) == set(alternates)
    contexts = {
        tuple(k): v
        for k, v in map(json.loads, (root / "generated-context.jsonl").open())
    }
    neighbors = {
        d: (p, l) for d, p, l in map(json.loads, (root / "neighbors.jsonl").open())
    }
    split_path = root / "split-terms.json"
    identifiers = json.loads(split_path.read_text()) if split_path.exists() else {}
    for c in cases:
        k = c["id"]
        records = c["candidates"]
        arms = score_case(c, corpus, expansions)
        qw = Counter(words(c["query"]))
        for name, values in models.items():
            arms[name] = values[k]
            arms[name + "+bm25"] = blend((0.5, arms["lucene"]), (0.5, values[k]))
        if c["alts"]:
            for name, values in models.items():
                pages = [
                    values[k],
                    *(alternates[name][f"{k}-alt{i}"] for i in range(len(c["alts"]))),
                ]
                for policy, score in views_fusion(pages, records).items():
                    arms[name + "-views-" + policy] = score
        augmented = []
        parents = []
        segmented = []
        evidence = []
        for d in records:
            user, near = neighbors[d["doc_id"]]
            raw = d["text"]
            u = user[2] if user and user[1] <= c["until_ms"] else ""
            context = contexts.get((k, d["doc_id"]))
            if context is not None:
                augmented.append(words(context + " " + raw))
            parents.append(words(u + " " + raw))
            body = set(words(raw))
            related = []
            for _, ts, role, part in near:
                tokens = set(words(part))
                if (
                    ts <= c["until_ms"]
                    and len(tokens & body) / max(1, len(tokens | body)) >= 0.075
                ):
                    related.append(part)
            segmented.append(words(" ".join([raw, *related])))
            # Prefer original action/result evidence when the candidate is a quotation of a search.
            echo = "memex" in raw[:500].lower() and (
                '"snippet"' in raw or "memex search " in raw[:250]
            )
            evidence.append(0 if echo else 1)
        for name, docs in [
            ("contextual-bm25", augmented),
            ("parent-bm25", parents),
            ("topic-segment", segmented),
        ]:
            if len(docs) != len(records):
                continue
            stats = Collection(docs)
            arms[name] = [stats.bm25(qw, Counter(t), len(t)) for t in docs]
        arms["original-evidence"] = blend((0.85, arms["lucene"]), (0.15, evidence))
        for name, table in identifiers.items():

            def tokenize(text, table=table):
                return [
                    s
                    for w in re.findall(r"[a-zA-Z0-9_]+", text)
                    for s in table.get(w, [w.lower()])
                ]

            docs = [tokenize(d["text"]) for d in records]
            stats = Collection(docs)
            query = Counter(tokenize(c["query"]))
            arms[name] = [stats.bm25(query, Counter(t), len(t)) for t in docs]
        eligible = add_controls(arms, c, records, corpus)
        for name, score in arms.items():
            seen = set()
            order = []
            for i in ranking(score, records):
                d = records[i]
                sid = d["session_id"]
                if c["unique"] and sid in seen:
                    continue
                seen.add(sid)
                order.append(d["doc_id"])
            base[k]["matched-" + name] = order
        base[k]["matched-hard-date"] = [
            d for d in base[k]["matched-lucene"] if eligible is None or d in eligible
        ]
        if len(augmented) == len(records):
            base[k]["contextual-bm25"] = base[k]["matched-contextual-bm25"]
    (root / "all-rankings.json").write_text(json.dumps(base))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
