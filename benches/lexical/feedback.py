"""Build RM3 query models from each wording's own first-pass documents."""

import json
import sys
from collections import Counter
from math import exp
from pathlib import Path

from scoring import words


def main(root):
    cases = {c["id"]: c for c in json.loads((root / "cases.json").read_text())}
    records = {
        d["doc_id"]: d["text"] for d in map(json.loads, (root / "records.jsonl").open())
    }
    output = []
    for k, views in map(json.loads, (root / "archive-scores.jsonl").open()):
        models = []
        for view, q in zip(views, cases[k]["views"]):
            ranked = view["dirichlet"][:10]
            if not ranked:
                models.append({})
                continue
            assert all(d in records for d, _ in ranked)
            weights = [exp(score - ranked[0][1]) for _, score in ranked]
            total = sum(weights)
            rm = Counter()
            for (doc, _), w in zip(ranked, weights):
                tokens = words(records[doc])
                for t, f in Counter(tokens).items():
                    if len(t) > 2 and len(t) <= 48:
                        rm[t] += w / total * f / max(1, len(tokens))
            model = Counter()
            tokens = words(q)
            for token, w in Counter(tokens).items():
                model[token] += 0.5 * w / max(1, len(tokens))
            top = rm.most_common(10)
            for token, w in top:
                model[token] += 0.5 * w / sum(v for _, v in top)
            models.append(model)
        output.append({"id": k, "cut": cases[k]["cut"], "models": models})
    (root / "weighted.json").write_text(json.dumps(output))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
