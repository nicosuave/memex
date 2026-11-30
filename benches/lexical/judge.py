"""Construct a deduplicated blind packet and export per-case grades after adjudication."""

import argparse
import csv
import hashlib
import json
from pathlib import Path

PAGE_ARMS = {
    "served",
    "paper-loglog-idf",
    "iterative-four",
    "contextual-bm25",
    "matched-sparseup",
    "bm25f",
    "sdm",
    "rm3",
}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("scratch", type=Path)
    p.add_argument("--output", type=Path)
    p.add_argument("--replicate", action="store_true")
    args = p.parse_args()
    root = args.scratch
    calls = json.loads((root / "all-rankings.json").read_text())
    prompts = json.loads((root / "prompts.json").read_text())
    packets = {}
    rows = []
    for path in sorted((root / "open-pools/pool").glob("*.json")):
        c = json.loads(path.read_text())
        k = c["id"]
        rankings = calls[k]
        expected = (
            {"served", "bm25", "minimum-distance", "bm25f"}
            if args.replicate
            else PAGE_ARMS
        )
        assert expected <= rankings.keys()
        docs = {d["doc_id"]: d for d in c["candidates"]}

        depth = min(c["limit"], 5)
        required = {d for page in rankings.values() for d in page[:depth]}
        by_text = {}
        for d in required:
            rec = docs[d]
            identity = (rec["text"], rec["project"], rec["role"])
            by_text.setdefault(identity, []).append(d)
        ordered = sorted(
            by_text, key=lambda key: hashlib.sha256(repr((k, key)).encode()).digest()
        )
        aliases = {d: i for i, key in enumerate(ordered) for d in by_text[key]}
        packets[k] = {
            "query": c["query"],
            "alts": c["alts"],
            "prompt": prompts.get(k),
            "items": ordered,
        }
        if args.output:
            grades = json.loads((root / "judgments.json").read_text())[k]
            if grades is not None:
                assert len(grades) == len(ordered) and set(grades) <= set("0123"), k
            for method, page in rankings.items():
                selection = page[:depth]
                judged = (
                    [int(grades[aliases[d]]) for d in selection]
                    if grades is not None
                    else []
                )
                first = (
                    int(bool(judged) and judged[0] >= 2) if grades is not None else ""
                )
                five = int(any(g >= 2 for g in judged)) if grades is not None else ""
                rows.append(
                    [
                        k,
                        len(c["query"].split()),
                        len(c["alts"]) + 1,
                        c["limit"],
                        method,
                        len(selection),
                        " ".join(str(aliases[d]) for d in selection),
                        " ".join(map(str, judged)),
                        first,
                        five,
                    ]
                )
    (root / "blind.json").write_text(json.dumps(packets))
    if args.output:
        with args.output.open("w") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(
                [
                    "case",
                    "words",
                    "views",
                    "limit",
                    "method",
                    "depth_returned",
                    "blind_item_ids",
                    "grades",
                    "first_useful",
                    "page_useful",
                ]
            )
            w.writerows(rows)
    print("Blind records", sum(len(p["items"]) for p in packets.values()))


if __name__ == "__main__":
    main()
