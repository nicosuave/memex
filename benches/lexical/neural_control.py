# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["numpy", "onnxruntime", "tokenizers"]
# ///
"""Run the previously selected page-only MiniLM control on the same saved native pages."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "support"))
from rerank_search_page import PageReranker


def main(root):
    reranker = PageReranker(root / "models/minilm")
    ranked = json.loads((root / "all-rankings.json").read_text())
    for p in (root / "open-pools/pool").glob("*.json"):
        c = json.loads(p.read_text())
        docs = {d["doc_id"]: d for d in c["candidates"]}
        original = ranked[c["id"]]["served"]
        hits = reranker.rerank([docs[i] for i in original], [c["query"], *c["alts"]])
        ranked[c["id"]]["page-minilm"] = [h["doc_id"] for h in hits]
    (root / "all-rankings.json").write_text(json.dumps(ranked))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
