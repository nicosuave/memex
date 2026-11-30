# /// script
# requires-python = ">=3.11,<3.15"
# dependencies = ["numpy","torch","transformers>=5,<6","safetensors"]
# ///
"""Evaluate expanded-document DeepImpact and the asymmetric SPLADE-v3 configurations."""

import argparse
import csv
import json
import re
from pathlib import Path

import torch
from safetensors.torch import load_file
from transformers import AutoTokenizer, BertConfig, BertForMaskedLM, BertModel


def document_model(path):
    model = BertForMaskedLM(BertConfig())
    source = load_file(str(path / "weights.safetensors"))
    stems = {
        "attention.query": "attention.self.query",
        "attention.key": "attention.self.key",
        "attention.value": "attention.self.value",
        "attention.out": "attention.output.dense",
        "attention_norm": "attention.output.LayerNorm",
        "mlp_up": "intermediate.dense",
        "mlp_down": "output.dense",
        "mlp_norm": "output.LayerNorm",
    }
    state = {}
    for key, value in source.items():
        if key.startswith("embeddings."):
            target = "bert." + key.replace("layer_norm", "LayerNorm")
        elif key.startswith("encoder.layers."):
            _, _, number, *part = key.split(".")
            target = (
                f"bert.encoder.layer.{number}."
                + stems[".".join(part[:-1])]
                + "."
                + part[-1]
            )
        else:
            name = key.removeprefix("mlm_head.")
            target = (
                "cls.predictions." + name
                if name.startswith("decoder.")
                else "cls.predictions.transform."
                + name.replace("layer_norm", "LayerNorm")
            )
        state[target] = value
    state["cls.predictions.bias"] = state["cls.predictions.decoder.bias"]
    model.load_state_dict(state)
    return model


@torch.inference_mode()
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("scratch", type=Path)
    parser.add_argument(
        "arm", choices=["deepimpact", "splade-doc", "splade-lexical", "lilsr"]
    )
    parser.add_argument("--splits", type=Path)
    parser.add_argument("--scores", type=Path)
    parser.add_argument(
        "--lookup", type=Path, help="Previously fitted query table for unseen calls"
    )
    args = parser.parse_args()
    root = args.scratch / "models"
    scores = args.scores or args.scratch
    device = "mps" if torch.backends.mps.is_available() else "cpu"
    torch.set_num_threads(5)
    pools = [
        json.loads(p.read_text()) for p in sorted((args.cases / "pool").glob("*.json"))
    ]
    queries = sorted({c["query"] for c in pools})
    docs = sorted({d["text"] for c in pools for d in c["candidates"]})
    deep = args.arm == "deepimpact"
    tokenizer = AutoTokenizer.from_pretrained(root / "uni-noexp")
    if deep:
        weights = torch.load(
            root / "deepimpact.pt", map_location="cpu", weights_only=True
        )["model_state_dict"]
        model = BertModel(BertConfig())
        model.load_state_dict(
            {
                k[5:]: v
                for k, v in weights.items()
                if k.startswith("bert.") and not k.endswith("position_ids")
            }
        )
        projection = torch.nn.Sequential(
            torch.nn.Linear(768, 768),
            torch.nn.ReLU(),
            torch.nn.Dropout(),
            torch.nn.Linear(768, 1),
            torch.nn.ReLU(),
        )
        projection.load_state_dict(
            {
                k.removeprefix("impact_score_encoder."): v
                for k, v in weights.items()
                if k.startswith("impact_score_encoder.")
            }
        )
        projection.eval().to(device)
        expansions = json.loads((scores / "d2q.json").read_text())
    elif args.arm in {"splade-doc", "lilsr"}:
        model = document_model(root / "splade-doc")
    else:
        model = BertForMaskedLM.from_pretrained(root / args.arm)
    model.eval().to(device)
    vectors = {}
    for is_query, items in [(True, queries), (False, docs)]:
        for start in range(0, len(items), 8):
            batch = items[start : start + 8]
            content = (
                [expansions[t] + " " + t for t in batch]
                if deep and not is_query
                else batch
            )
            if deep:
                clean = [re.findall(r"[a-z0-9]+", s.lower()) for s in content]
                if is_query:
                    vectors.update(
                        {
                            (True, t): dict.fromkeys(ws, 1.0)
                            for t, ws in zip(batch, clean)
                        }
                    )
                    continue
                tokens = tokenizer(
                    clean,
                    is_split_into_words=True,
                    padding=True,
                    truncation=True,
                    max_length=300,
                    return_tensors="pt",
                ).to(device)
                weights = (
                    projection(model(**tokens).last_hidden_state).squeeze(-1).tolist()
                )
                for i, t in enumerate(batch):
                    v = {}
                    for j, word in enumerate(tokens.word_ids(i)):
                        if word is not None:
                            v.setdefault(clean[i][word], weights[i][j])
                    vectors[False, t] = v
                continue
            tokens = tokenizer(
                content,
                padding=True,
                truncation=True,
                max_length=192,
                return_tensors="pt",
            ).to(device)
            if is_query and args.arm in {"splade-doc", "lilsr"}:
                for t, ids in zip(batch, tokens.input_ids.tolist()):
                    vectors[True, t] = {
                        w: 1.0 for w in ids if w not in tokenizer.all_special_ids
                    }
                continue
            logits = model(**tokens).logits
            values = (
                torch.log1p(torch.relu(logits)) * tokens.attention_mask.unsqueeze(-1)
            ).amax(1)
            if is_query:
                mask = torch.zeros_like(values).scatter_(1, tokens.input_ids, 1.0)
                mask[:, tokenizer.all_special_ids] = 0.0
                values *= mask
            for t, row in zip(batch, values.cpu()):
                nd = torch.nonzero(row, as_tuple=True)[0]
                vectors[is_query, t] = dict(zip(nd.tolist(), row[nd].tolist()))
    if args.arm == "lilsr" and not args.lookup:
        # Learn the token lookup projection on development judgments. The document
        # encoder is frozen. No reserved labels enter training.
        split = {
            r["case"]: r["split"]
            for r in csv.DictReader(args.splits.open())
            if r["corpus"] == "primary"
        }
        embedding = model.get_input_embeddings().weight.detach().cpu().float()
        samples = []
        for case in pools:
            if split.get(case["id"]) != "development":
                continue
            grades = json.loads(
                (args.cases / "judgments" / (case["id"] + ".json")).read_text()
            )["grades"]
            ids = list(vectors[True, case["query"]])
            if not ids:
                continue
            weights = [
                [vectors[False, d["text"]].get(t, 0.0) for t in ids]
                for d in case["candidates"]
            ]
            delta = [
                torch.tensor(a) - torch.tensor(b)
                for i, a in enumerate(weights)
                for j, b in enumerate(weights)
                if grades[i] >= 2 and grades[j] < 2
            ]
            if delta:
                samples.append((embedding[ids], torch.stack(delta)))
        torch.manual_seed(29)
        with torch.inference_mode(False), torch.enable_grad():
            # Inference tensors must be cloned before an autograd operation saves them.
            head = torch.nn.Linear(embedding.shape[1], 1)
            torch.nn.init.zeros_(head.weight)
            torch.nn.init.ones_(head.bias)
            optimizer = torch.optim.AdamW(head.parameters(), lr=0.01)
            samples = [(e.clone(), d.clone()) for e, d in samples]
            for _ in range(30):
                loss = torch.stack(
                    [
                        torch.nn.functional.softplus(
                            -(diff @ torch.log1p(head(e).relu()).flatten())
                        ).mean()
                        for e, diff in samples
                    ]
                ).mean()
                optimizer.zero_grad()
                loss.backward()
                optimizer.step()
            lookup = (
                torch.log1p(head(embedding.clone()).relu()).flatten().detach().tolist()
            )
        (scores / "lookup.json").write_text(json.dumps(lookup))
    if args.arm == "lilsr":
        if args.lookup:
            lookup = json.loads(args.lookup.read_text())
        for q in queries:
            vectors[True, q] = {t: lookup[t] for t in vectors[True, q]}
    out = {}
    for c in pools:
        q = vectors[True, c["query"]]
        out[c["id"]] = [
            sum(w * vectors[False, d["text"]].get(t, 0.0) for t, w in q.items())
            for d in c["candidates"]
        ]
    (scores / (args.arm + ".json")).write_text(json.dumps(out))


if __name__ == "__main__":
    main()
