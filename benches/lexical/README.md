# Lexical retrieval experiments

From the repository root, run the following to summarize all published configurations, including paired gains and losses against native search.

```sh
duckdb -csv < benches/lexical/results.sql
```

## Repeat the four-method comparison

Raw transcripts, search terms, prompts, full candidate lists and model weights are private or large. The public CSVs contain the data needed to reproduce the reported outcome counts. To rerun retrieval, supply a private frozen Memex root and the historical case bundle described in the [archive report](../../docs/search-ranking-archive.md). Use an isolated root with `auto_index_on_search = false` and a stable compacted index generation. Changing segment order invalidates the exported row offsets.

The commands below assume the repository root as the working directory and `set -e`. Set `scratch` to a new private scratch directory, `frozen` to the frozen Memex root, and `cases` to the case bundle containing `pool/`, `queries.jsonl` and `mined_agent.json`. The full investigation used about 44 GiB including the source archive and model files. The four-method comparison needs neither model weights nor a running inference service.

The native research control included the tool-result passage patch but preceded alternate-query proximity routing. The parent revision `0082cba4` lacks that passage patch, while this branch's binary enables the treatment. Neither is the research control. The original scratch binary is no longer retained. Reconstruct the control from pinned source by keeping the passage-enabled index implementation at `3b2076e6` and disabling the collector's `multi_query` treatment flag. This restores the original candidate budget, scorer routing and tie ordering. It is a source reconstruction, not a byte-identical copy of the historical binary; rebuilding the frozen index can also change results.

Build that control in a disposable source directory, without changing the current checkout. The retained executable goes in the supplied scratch directory. Run these commands from the repository root before the replay:

```sh
control_source=$(mktemp -d "${TMPDIR:-/tmp}/memex-native-control.XXXXXX")
trap 'rm -rf "$control_source"' EXIT
git archive 3b2076e6c6eb63d723f10fbcaa51a68e8c66bb72 | tar -x -C "$control_source"
git show 3b2076e6c6eb63d723f10fbcaa51a68e8c66bb72:src/search.rs |
    sed 's/let multi_query = queries.len() > 1 && spec.mode == crate::machine::SearchMode::Lexical;/let multi_query = false;/' > "$control_source/src/search.rs"
mkdir -p "$scratch"
(cd "$control_source" && mbx build --release --bin memex)
cp "$control_source/target/release/memex" "$scratch/memex-native-control"
rm -rf "$control_source"
trap - EXIT
```

```sh
mbx build --release --example lexical_eval_postings
mkdir -p "$scratch/initial" "$scratch/repeat"
ln -s "$frozen" "$scratch/initial/db"
ln -s "$frozen" "$scratch/repeat/db"
exporter=target/release/examples/lexical_eval_postings
scripts=benches/lexical
index="$frozen/index"
"$exporter" "$index" "$scratch/initial" calls
ln -s "$scratch/initial/calls.jsonl" "$scratch/repeat/calls.jsonl"
uv run "$scripts/select_cases.py" "$cases" "$scratch/initial"
run="$scratch/repeat"
uv run "$scripts/select_cases.py" "$cases" "$run" --replicate "$scratch/initial/cases.json"
for export_kind in postings pairs lengths fields; do
    "$exporter" "$index" "$run" "$export_kind"
done
uv run "$scripts/native.py" "$run" "$scratch/memex-native-control"
uv run "$scripts/dependence.py" "$run" --include-baseline
uv run "$scripts/fields.py" "$run"
uv run "$scripts/gather.py" "$run" --replicate
"$exporter" "$index" "$run" records
"$exporter" "$index" "$run" context
uv run "$scripts/pages.py" "$run" --replicate
uv run "$scripts/judge.py" "$run" --replicate
```

Assess each case in `blind.json` against its query, supplied alternates and available pre-call prompt. Record one grade per item in order, as a string of digits in `judgments.json` keyed by case. Use 0 for unrelated, 1 for topical or echoed, 2 for useful concrete evidence and 3 for a direct evidenced answer. Use JSON null for indeterminate intent. Export the graded results with the following command.

```sh
uv run "$scripts/judge.py" "$run" --replicate --output "$run/results.csv"
```

## Other experiments

- `archive.py`, `bm25_family.py`, `fields.py` and `dependence.py` use postings exported by the Rust example. `feedback.py` builds expansion models from fetched first-pass records. The example's `feedback` mode scores the weighted queries. `iterative.py` uses a local Qwen server to generate and run additional lexical searches.
- `scoring.py`, `controls.py`, `split_search.py` and `identifiers.py` implement lexical candidate reranking. `contextualize.py` generates record context from pre-cutoff source records. `rewrites.py` generates the independent drift controls.
- `sparse.py` and `impact.py` apply learned sparse models to candidate text. `pools.py` evaluates the historical graded pools. `history.py` joins existing grades to archive records by source identity. `common.py` scores the candidate union, `adaptive.py` applies development-trained routing and fusion, and `neural_control.py` reranks the original returned page.
- `pages.py` handles per-wording fusion, original output grouping and candidate selection. `judge.py` deduplicates identical text/project/role within a case, shuffles the presentation by a stable hash, and exports the individual grades at each rank. Item numbers are meaningful only within a case and sample.
