# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["numpy", "onnxruntime", "sentencepiece", "torch", "transformers>=5,<6"]
# ///
"""Score historical Memex candidate pools locally with pinned learned sparse models.

The output contains private record IDs. Write it in the disposable benchmark root.
"""

import argparse
import json
from pathlib import Path

import numpy as np
import onnxruntime as ort
import torch
from tokenizers import BertWordPieceTokenizer
from transformers import (
    AutoConfig,
    AutoModel,
    AutoModelForSeq2SeqLM,
    AutoTokenizer,
    BertModel,
)


def batches(values, size):
    for start in range(0, len(values), size):
        yield values[start : start + size]


def top_weights(values, count):
    weights, indices = values.float().topk(count, dim=-1)
    return [
        {i: w for i, w in zip(ids, row) if w > 0}
        for ids, row in zip(indices.tolist(), weights.tolist())
    ]


def document_queries(path, documents, device):
    tokenizer = AutoTokenizer.from_pretrained(path)
    model = AutoModelForSeq2SeqLM.from_pretrained(path).eval().to(device)
    output = {}
    for batch in batches(documents, 12):
        encoded = tokenizer(
            batch, return_tensors="pt", padding=True, truncation=True, max_length=192
        ).to(device)
        ids = model.generate(
            **encoded,
            max_new_tokens=28,
            num_beams=3,
            num_return_sequences=2,
            do_sample=False,
        )
        queries = tokenizer.batch_decode(ids, skip_special_tokens=True)
        for i, text in enumerate(batch):
            output[text] = " ".join(queries[2 * i : 2 * i + 2])
    return output


def splade_v3(path, texts):
    tokenizer = BertWordPieceTokenizer(
        str(path / "splade-v3-vocab.txt"), lowercase=True
    )
    tokenizer.enable_truncation(max_length=192)
    options = ort.SessionOptions()
    options.intra_op_num_threads = 5
    model = ort.InferenceSession(str(path / "splade-v3-8bit.onnx"), options)
    vectors = []
    for text in texts:
        ids = np.array([tokenizer.encode(text).ids], dtype=np.int64)
        indices, weights = model.run(
            None,
            {
                "input_ids": ids,
                "attention_mask": np.ones_like(ids),
                "token_type_ids": np.zeros_like(ids),
            },
        )
        vectors.append(dict(zip(indices.ravel().tolist(), weights.ravel().tolist())))
    return vectors


def unicoil(path, texts, device):
    tokenizer = AutoTokenizer.from_pretrained(path)
    weights = torch.load(
        path / "pytorch_model.bin", map_location="cpu", weights_only=True
    )
    model = BertModel(AutoConfig.from_pretrained(path))
    state = {
        k.removeprefix("coil_encoder.bert."): v
        for k, v in weights.items()
        if k.startswith("coil_encoder.bert.") and not k.endswith("position_ids")
    }
    model.load_state_dict(state)
    model.eval().to(device)
    projection = torch.nn.Linear(model.config.hidden_size, 1)
    projection.load_state_dict(
        {
            k.removeprefix("coil_encoder.tok_proj."): v
            for k, v in weights.items()
            if k.startswith("coil_encoder.tok_proj.")
        }
    )
    projection.to(device)
    vectors = []
    special = set(tokenizer.all_special_ids) | {tokenizer.convert_tokens_to_ids(".")}
    for batch in batches(texts, 16):
        tokens = tokenizer(
            batch, return_tensors="pt", padding=True, truncation=True, max_length=256
        ).to(device)
        hidden = model(**tokens).last_hidden_state
        values = projection(hidden).squeeze(-1).relu().cpu().tolist()
        for ids, row in zip(tokens.input_ids.tolist(), values):
            vector = {}
            for token, weight in zip(ids, row):
                if token not in special and weight > 0:
                    vector[token] = max(vector.get(token, 0), weight)
            vectors.append(vector)
    return vectors


def sparseup(path, texts, kind, device):
    model = (
        AutoModel.from_pretrained(
            path,
            trust_remote_code=True,
            attn_implementation="eager",
            dtype=torch.float32,
        )
        .eval()
        .to(device)
    )
    prefix, length = model._encode_args(kind, 192)
    result = []
    for batch in batches(texts, 8):
        ids, mask, pool, _ = model._tokenize(batch, prefix, length)
        values = model(
            input_ids=ids.to(device),
            attention_mask=mask.to(device),
            pooling_mask=pool.to(device),
        )
        result.extend(top_weights(values.cpu(), 64 if kind == "query" else 256))
    return result


@torch.inference_mode()
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("models", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "arm", choices=["splade", "sparseup", "uni", "uni-noexp", "d2q"]
    )
    args = parser.parse_args()
    torch.set_num_threads(5)
    device = "mps" if torch.backends.mps.is_available() else "cpu"
    cases = [
        json.loads(p.read_text()) for p in sorted((args.cases / "pool").glob("*.json"))
    ]
    documents = sorted({doc["text"] for case in cases for doc in case["candidates"]})
    queries = sorted({case["query"] for case in cases})
    if args.arm == "d2q":
        expansions = document_queries(args.models / "d2q", documents, device)
        args.output.write_text(json.dumps(expansions))
        return
    inputs = documents
    if args.arm == "uni":
        expansions = json.loads((args.output.parent / "d2q.json").read_text())
        # Reserve input space for the generated queries even on a long record.
        inputs = [expansions[d] + " " + d for d in documents]
    path = args.models / args.arm
    if args.arm == "sparseup":
        qvectors = sparseup(path, queries, "query", device)
        dvectors = sparseup(path, inputs, "document", device)
    else:
        vectors = (
            splade_v3(path, queries + inputs)
            if args.arm == "splade"
            else unicoil(path, queries + inputs, device)
        )
        qvectors, dvectors = vectors[: len(queries)], vectors[len(queries) :]
    query_lookup = dict(zip(queries, qvectors))
    document_lookup = dict(zip(documents, dvectors))
    output = {}
    for case in cases:
        query = query_lookup[case["query"]]
        output[case["id"]] = [
            sum(w * document_lookup[d["text"]].get(t, 0) for t, w in query.items())
            for d in case["candidates"]
        ]
    args.output.write_text(json.dumps(output))


if __name__ == "__main__":
    main()
