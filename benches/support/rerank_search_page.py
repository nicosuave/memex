# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["numpy", "onnxruntime", "tokenizers"]
# ///
"""Read a Memex lexical JSON page with a text field on stdin and emit reranked JSON."""

import argparse
import json
from pathlib import Path
import sys

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer


class PageReranker:
    def __init__(self, model_dir):
        self.tokenizer = Tokenizer.from_file(str(model_dir / "tokenizer.json"))
        options = ort.SessionOptions()
        options.intra_op_num_threads = 5
        self.model = ort.InferenceSession(
            str(model_dir / "model.onnx"), options, providers=["CPUExecutionProvider"]
        )

    def scores(self, query, documents):
        encode = self.tokenizer.encode
        query_tokens = encode(query, add_special_tokens=False).ids[:80]
        prefix = [101, *query_tokens, 102]  # BERT CLS and SEP.
        chunks = []
        for index, document in enumerate(documents):
            last_start = max(0, len(document) - 160)
            for start in [*range(0, last_start, 112), last_start]:
                chunks.append((index, [*prefix, *document[start : start + 160], 102]))
        chunks.sort(key=lambda chunk: len(chunk[1]))
        scores = np.full(len(documents), -np.inf)
        for start in range(0, len(chunks), 24):
            batch = chunks[start : start + 24]
            ids = np.zeros((len(batch), len(batch[-1][1])), dtype=np.int64)
            mask = np.zeros_like(ids)
            types = np.zeros_like(ids)
            for row, (_, tokens) in enumerate(batch):
                ids[row, : len(tokens)] = tokens
                mask[row, : len(tokens)] = 1
                types[row, len(prefix) : len(tokens)] = 1
            logits = self.model.run(
                None, {"input_ids": ids, "attention_mask": mask, "token_type_ids": types}
            )[0].ravel()
            for (index, _), logit in zip(batch, logits, strict=True):
                scores[index] = max(scores[index], logit)
        return scores

    def rerank(self, hits, queries):
        page = hits[:20]
        if len(page) < 2:
            return hits
        documents = [
            encoding.ids for encoding in self.tokenizer.encode_batch(
                [hit["text"][:2000] for hit in page], add_special_tokens=False
            )
        ]
        combined = np.zeros(len(page))
        for query in queries:
            scores = self.scores(query, documents)
            combined += (scores - scores.min()) / max(1e-7, np.ptp(scores))
        return [page[i] for i in np.argsort(-combined, kind="stable")] + hits[20:]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", required=True, type=Path)
    parser.add_argument("query", nargs="+", help="Primary query followed by alternate wordings")
    args = parser.parse_args()
    json.dump(PageReranker(args.model_dir).rerank(json.load(sys.stdin), args.query), sys.stdout)


if __name__ == "__main__":
    main()
