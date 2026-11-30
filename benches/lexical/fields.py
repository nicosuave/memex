# /// script
# dependencies = ["numpy"]
# ///
"""Full-archive BM25F versus weighted independent field scores, with identical fields."""

import json
import sys
from collections import Counter
from pathlib import Path

import numpy as np
from archive import top


def main(root):
    meta = np.memmap(root / "collection.bin", dtype="<u8", mode="r").reshape(-1, 4)
    ids, time, _, excluded = meta.T
    length = np.fromfile(root / "lengths.bin", dtype="<u4")
    column = np.fromfile(root / "field-rows.bin", dtype="<u4")
    assert len(meta) == len(length) == len(column)
    n = len(ids)
    avg = length.mean()
    alternatives = json.loads((root / "field-values.json").read_text())
    occurrences = np.bincount(column, minlength=len(alternatives))
    frequencies = [[Counter(tokens) for tokens in row] for row in alternatives]
    field_lengths = np.array(
        [[len(tokens) for tokens in row] for row in alternatives], dtype=float
    )
    field_means = (field_lengths * occurrences[:, None]).sum(axis=0) / n
    terms, queries = json.loads((root / "terms.json").read_text())
    postings = {
        t: np.fromfile(root / f"term-{i}.bin", dtype="<u4").reshape(-1, 2)
        for i, t in enumerate(terms)
    }
    with (root / "fields.jsonl").open("w", buffering=1) as out:
        for case in json.loads((root / "cases.json").read_text()):
            ranked = []
            for q in queries[case["id"]]:
                shared = np.zeros(n, dtype=np.float32)
                independent = np.zeros_like(shared)
                matched = np.zeros(n, dtype=bool)
                for term, weight in Counter(q).items():
                    data = postings[term]
                    body_ids = data[:, 0]
                    body_tf = data[:, 1] / (0.25 + 0.75 * length[body_ids] / avg)
                    per_alt = np.array(
                        [[f.get(term, 0) for f in row] for row in frequencies],
                        dtype=float,
                    )
                    any_meta = per_alt.any(axis=1)[column]
                    relevant = any_meta.copy()
                    relevant[body_ids] = True
                    matched |= relevant
                    norm = per_alt / (
                        0.25 + 0.75 * field_lengths / np.maximum(1, field_means)
                    )
                    tf = (norm @ [2.0, 2.0, 0.5])[column].astype(np.float32)
                    tf[body_ids] += body_tf
                    shared += (
                        weight
                        * np.log((n + 1) / (relevant.sum() + 0.5))
                        * 2.2
                        * tf
                        / (1.2 + tf)
                    )
                    independent[body_ids] += (
                        weight
                        * np.log((n + 1) / (len(body_ids) + 0.5))
                        * 2.2
                        * body_tf
                        / (1.2 + body_tf)
                    )
                    df = (per_alt.astype(bool) * occurrences[:, None]).sum(axis=0)
                    values = (
                        np.log((n + 1) / (df + 0.5)) * 2.2 * norm / (1.2 + norm)
                    ) @ [2.0, 2.0, 0.5]
                    independent += weight * values[column]
                matched &= (time <= case["cut"]) & (excluded == 0)
                ranked.append(
                    {
                        name: top(value, matched, ids, 100)
                        for name, value in [
                            ("bm25f", shared),
                            ("independent-fields", independent),
                        ]
                    }
                )
            out.write(json.dumps([case["id"], ranked]) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
