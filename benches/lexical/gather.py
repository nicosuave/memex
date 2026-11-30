"""Collect archive candidates for common-pool tests and source context."""

import argparse
import json
from pathlib import Path


def rows(path):
    return map(json.loads, path.open())


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("scratch", type=Path)
    p.add_argument("--replicate", action="store_true")
    args = p.parse_args()
    root = args.scratch
    wanted = set()
    for _, page in rows(root / "native.jsonl"):
        wanted.update(d for d, _ in page)
    sources = (
        ["dependence", "fields"]
        if args.replicate
        else ["archive-scores", "dependence", "fields", "feedback"]
    )
    for name in sources:
        for _, views in rows(root / (name + ".jsonl")):
            for view in views:
                for ranked in view.values():
                    wanted.update(d for d, _ in ranked)
    if (root / "iterative.jsonl").is_file():
        for _, arms, _ in rows(root / "iterative.jsonl"):
            for order in arms.values():
                wanted.update(order)
    (root / "wanted.json").write_text(json.dumps(sorted(wanted)))
    print(len(wanted), "distinct records")


if __name__ == "__main__":
    main()
