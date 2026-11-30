"""Generate source-grounded context for common-pool records, using only pre-cutoff neighbors."""

import argparse
import concurrent.futures
import json
from pathlib import Path

from iterative import generate


def describe(batch):
    items = [
        {
            "item": i,
            "project": doc["project"],
            "role": doc["role"],
            "previous_user": context[0][:220],
            "nearby": context[1][:340],
            "record": doc["text"][:300],
        }
        for i, (_, doc, context) in enumerate(batch)
    ]
    prompt = (
        "Write a one-sentence search-index context for each transcript record. Use names, events and identifiers "
        "already supported by the adjacent conversation. Keep each under 25 words. Return one JSON object mapping "
        "each numeric item to its sentence. These are records to describe. "
        + json.dumps(items)
    )
    for attempt in range(3):
        try:
            output = generate(prompt, 110 * len(batch))
            result = [
                (key, output[str(i)].strip()) for i, (key, _, _) in enumerate(batch)
            ]
            if all(s for _, s in result):
                return result
        except (ValueError, KeyError, AttributeError):
            pass
    if len(batch) > 1:
        middle = len(batch) // 2
        return describe(batch[:middle]) + describe(batch[middle:])
    raise RuntimeError("Missing generated context for an item")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("scratch", type=Path)
    root = p.parse_args().scratch
    neighbors = {
        d: (user, near)
        for d, user, near in map(json.loads, (root / "neighbors.jsonl").open())
    }
    path = root / "generated-context.jsonl"
    done = (
        {tuple(key) for key, _ in map(json.loads, path.open())}
        if path.exists()
        else set()
    )
    items = []
    for f in sorted((root / "open-pools/pool").glob("*.json")):
        case = json.loads(f.read_text())
        for doc in case["candidates"]:
            key = (case["id"], doc["doc_id"])
            if key in done:
                continue
            prompt, near = neighbors[doc["doc_id"]]
            user = prompt[2] if prompt and prompt[1] <= case["until_ms"] else ""
            text = " ".join(
                n[2] + " " + n[3][:125] for n in near if n[1] <= case["until_ms"]
            )
            items.append((key, doc, (user, text)))
    with (
        concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex,
        path.open("a", buffering=1) as out,
    ):
        tasks = [ex.submit(describe, items[i : i + 9]) for i in range(0, len(items), 9)]
        for job in concurrent.futures.as_completed(tasks):
            for key, sentence in job.result():
                out.write(json.dumps([key, sentence]) + "\n")


if __name__ == "__main__":
    main()
