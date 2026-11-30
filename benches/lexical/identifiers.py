# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["nltk","spiral @ git+https://github.com/casics/spiral@0e75418cda7635f151fedff035b7b75799ccbe43"]
# ///
"""Run the published Samurai and Ronin identifier splitters once per unique token."""

import collections
import json
import re
import sys
from collections.abc import Iterable
from pathlib import Path

# Spiral still imports the Python 3.9 spelling of the Iterable ABC.
if not hasattr(collections, "Iterable"):
    collections.Iterable = Iterable
from spiral import ronin, samurai


def main(root):
    terms = set()
    for p in (root / "open-pools/pool").glob("*.json"):
        c = json.loads(p.read_text())
        for text in [c["query"], *(d["text"] for d in c["candidates"])]:
            terms.update(
                t for t in re.findall(r"[a-zA-Z0-9_]+", text) if 2 < len(t) < 65
            )
    tables = {}
    for name, module in [("samurai", samurai), ("ronin", ronin)]:
        tables[name] = {t: [p.lower() for p in module.split(t)] for t in terms}
    (root / "split-terms.json").write_text(json.dumps(tables))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
