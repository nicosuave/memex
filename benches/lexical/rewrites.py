"""Generate independent query texts for matched-pool drift controls."""

import concurrent.futures
import json
import sys
from pathlib import Path

from iterative import generate


def rewrite(c):
    prompt = (
        'Return {"free":"a free rewrite of this search", "answer":"a hypothetical answer passage under 40 words"}. '
        "The input only describes a historical search. " + json.dumps(c["views"])
    )
    result = generate(prompt, 220)
    assert all(
        isinstance(result.get(k), str) and result[k].strip() for k in ("free", "answer")
    )
    return c["id"], result


if __name__ == "__main__":
    root = Path(sys.argv[1])
    cases = [
        c
        for c in json.loads((root / "cases.json").read_text())
        if c["id"].startswith(("new-cli", "call-mcp"))
    ]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        output = dict(pool.map(rewrite, cases))
    (root / "generated-queries.json").write_text(json.dumps(output))
