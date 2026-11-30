"""Attach existing judgments only when the restored record matches the retained evidence."""

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path


def filename(path):
    return Path(path.removesuffix(".zst")).name


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("scratch", type=Path)
    p.add_argument("cases", type=Path)
    p.add_argument("splits", type=Path)
    p.add_argument("output", type=Path)
    a = p.parse_args()
    split = {
        v["case"]: v["split"]
        for v in csv.DictReader(a.splits.open())
        if v["corpus"] == "primary"
    }
    docs = defaultdict(list)
    for d in map(json.loads, (a.scratch / "records.jsonl").open()):
        key = (
            filename(d["source_path"]),
            d["session_id"],
            d["role"],
            d["ts_ms"] // 1000,
        )
        docs[key].append(d)
    rank = json.loads((a.scratch / "rankings.json").read_text())
    with a.output.open("w") as out:
        w = csv.writer(out, lineterminator="\n")
        w.writerow(
            [
                "case",
                "split",
                "cohort",
                "words",
                "method",
                "first_grade",
                "known_five",
                "unjudged_five",
                "known_twenty",
            ]
        )
        total = 0
        for f in sorted((a.cases / "pool").glob("*.json")):
            c = json.loads(f.read_text())
            grades = json.loads((a.cases / "judgments" / f.name).read_text())["grades"]
            labels = {}
            for saved, g in zip(c["candidates"], grades, strict=True):
                sec = int(datetime.fromisoformat(saved["ts"]).timestamp())
                key = (
                    filename(saved["source_path"]),
                    saved["session_id"],
                    saved["role"],
                    sec,
                )
                text = saved["text"]
                prefix = text.rstrip("…").rstrip()
                for d in docs.get(key, []):
                    if (
                        d["record_id"] == saved["record_id"]
                        or d["text"] == text
                        or (
                            len(prefix) > 100
                            and text.endswith("…")
                            and d["text"].startswith(prefix)
                        )
                    ):
                        prev = labels.get(d["doc_id"], g)
                        if prev != g:
                            continue
                        labels[d["doc_id"]] = g
            total += sum(g >= 2 for g in labels.values())
            for method, page in rank[c["id"]].items():
                vals = [labels.get(i, -1) for i in page[:20]]
                w.writerow(
                    [
                        c["id"],
                        split.get(c["id"], "unassigned"),
                        c["id"].split("-")[0],
                        len(c["query"].split()),
                        method,
                        vals[0] if vals else -1,
                        int(any(g >= 2 for g in vals[:5])),
                        sum(g < 0 for g in vals[:5]),
                        int(any(g >= 2 for g in vals)),
                    ]
                )
        print(
            "Recovered useful case-record appearances in evaluated candidate export",
            total,
        )


if __name__ == "__main__":
    main()
