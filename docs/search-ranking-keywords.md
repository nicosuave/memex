# Evidence quality on actual Memex keyword searches

This was the six-finalist comparison. The [subsequent lexical comparison and replication](search-ranking-lexical.md) tested the broader set of methods and revised the recommendation for calls with alternate queries.

Keep Memex’s native lexical retrieval, including its existing fusion of alternate queries. On 31 fresh calls, native search returned useful evidence in the first five on 25. Explicitly adding passages and identifiers reached 24, caller context reached 22, and blending in learned sparse retrieval reached 20. The best practical improvement was to **rerank the page already returned by Memex with best-chunk MiniLM**. This put useful evidence first on 18 calls, up from 14, and within five on 26. It requires no additional searchable index.

For the 24 calls whose primary query had four words or fewer, the improvement was larger. Useful first results rose from 9 to 14. Across all 31 calls, seven first results became useful and three lost that distinction. A 10,000-draw query-paired percentile bootstrap gives a 95% interval of −6.5 to +32.3 percentage points around the observed +12.9 points. Treat these results as a choice among tested strategies on this sample. They leave substantial uncertainty about a default for all traffic.

## Confirmation on disjoint calls

Each cell counts calls with at least one useful record, **first / within five**. The short-primary column overlaps the CLI and MCP columns.

| Ranking | 16 single-query CLI | 15 MCP with actual alternates | 24 short primaries | All 31 |
|---|---:|---:|---:|---:|
| Native lexical page | 7 / 12 | 7 / 13 | 9 / 18 | 14 / 25 |
| Native plus project and previous prompt | 8 / 12 | 7 / 10 | 10 / 16 | 15 / 22 |
| Native plus dependence-scored passages and identifiers | 6 / 11 | 7 / 13 | 9 / 17 | 13 / 24 |
| Native plus SPLADE++ round retrieval | 6 / 9 | 8 / 11 | 10 / 15 | 14 / 20 |
| MiniLM on native candidates, calibrated across two pages | 8 / 13 | 11 / 13 | 15 / 19 | 19 / 26 |
| MiniLM on context candidates, calibrated across two pages | 8 / 14 | 10 / 12 | 14 / 19 | 18 / 26 |
| **MiniLM on the native page alone** | **8 / 13** | **10 / 13** | **14 / 19** | **18 / 26** |

The two-page experiment scored the union of up to 20 native and 20 context candidates per query wording. It min-max scaled each wording’s scores across the union, summed the normalized scores, then restricted the result to the indicated candidate list. The final row repeats the test directly on JSON from the regular lexical CLI, scaling each wording over its returned page alone. Calibration changed three multi-query first results. One SQLNB release result crossed the usefulness threshold. The simpler implementation changed the native first record on 20/31 calls. Its median incremental reranking time was 192 ms with the model already loaded on this host. The 90th percentile was 361 ms. These times exclude retrieval, process startup and model loading.

### What moved

- **A two-word DSQL backfill query** originally surfaced an assignment to investigate. The page-only reranker promoted the staging deployment status and how to run the backfill. Adding caller context independently promoted a description of the backfill jobs.
- **A Codex app-modding search** with an alternate mentioning the packaged application archive surfaced an explanation of where the UI was bundled. Native retrieval already had useful evidence further down.
- **An ACP initialization failure** was the additional top-five success. MiniLM moved the earlier fix for the failing startup path into the first five. Neither method placed useful evidence first.
- **An iOS release lookup** lost useful first place. The native first result described the distribution pipeline. The reranked first result did not explain how to submit the build. Queue-handling and Trino workbench searches also lost useful first place.
- **Context produced new evidence and displaced good pages.** Its first result was outside the native returned page on four calls and useful on two. Its first-five losses were a simulator path error, SQLNB extension publishing and Codex app modding. The passage/identifier blend brought two useful new records to first place, yet had one fewer useful first result overall. SPLADE fusion brought three useful new records to first place, yet lost five top-five successes in aggregate.
- **Some failures survived every strategy.** Results for an initial spreadsheet parser’s implementation time described later parser architecture and tests. A request for the last working version retrieved green builds from other projects. The latter needs both project identity and evidence that a specific version worked.

## Lexical development

A November 14 backup yielded 3,653,280 records. A separate 16,450,521-passage index used 96 lexical tokens with stride 72. Alternatives included pure passage BM25, proximity bonuses for adjacent query terms within slop four, rare-prefix and typo matching, literal technical identifiers, salient-term weighting, cross-session feedback, field and role evidence, duplicate suppression, protected native result slots, and learned combinations of lexical features. Previous runs also tested whole-query term coverage and blanket search-call demotion. [Earlier lexical and reranking experiments](search-ranking-comparison.md)

Selected historical results below are **known useful first / within five**. The historical pools contain incomplete labels, particularly for independent retrievers. The held-out counts are descriptive. Strategy selection used the development cases.

| Method | 23 agent development | 15 agent reserved |
|---|---:|---:|
| Native | 6 / 9 | 5 / 7 |
| Passage BM25 alone | 3 / 5 | 3 / 5 |
| Passage dependence alone | 2 / 4 | 3 / 4 |
| Native + passages + identifiers | 6 / 9 | 6 / 10 |
| Native + independent-session feedback features (PRF) | 1 / 3 | 1 / 3 |
| Caller context | 7 / 11 | 5 / 9 |
| Caller context + passages and native scores | 6 / 11 | 6 / 11 |
| Native + SPLADE++ | 6 / 11 | 4 / 6 |
| Native + BGE-M3 dense | 6 / 9 | 5 / 8 |
| Native + BGE-M3 late interaction | 6 / 9 | 5 / 8 |

The passage/identifier blend used normalized native, dependence-passage and identifier scores with weights .55/.30/.15. Within each component, actual supplied wordings got equal weight. Caller context used .46 native, .30 primary plus project name, and .24 primary plus up to four rare terms from the preceding user message. It excluded opaque SSH and subagent project names. No assessor-written alternate was supplied to any fresh-call arm. Missing prior context could reduce the extra view to another vote for the primary query.

For the learned first stages, we indexed 105,565 user-delimited rounds using excerpts of the opening and ending records, deduplicating identical encoder inputs. Each arm retrieved 30 time-eligible rounds, then used BM25 to select their member records. SPLADE++ used up to 128 learned terms per document. BGE-M3 tested a dense vector and token-level MaxSim with per-token quantization to signed 8-bit precision. The neural round search used the primary query. Its .60/.40 native/round blend incorporated actual alternate wordings on the native side. These experiments cover round representations. Full-record learned indexing at archive scale remains unmeasured. [SPLADE++ checkpoint](https://huggingface.co/prithivida/Splade_PP_en_v1/tree/762be6a7206e2f299182705972a65e5c46e62be2) · [BGE-M3 checkpoint](https://huggingface.co/BAAI/bge-m3/tree/5617a9f61b028005a4858fdac845db406aefb181)

## Sampling and judgment

- **Traffic basis.** Of 609 distinct queries in the prior mined CLI file, 500 contained at most four whitespace-separated words. Separately, the restored source yielded 835 parseable literal MCP search calls, 176 supplying alternates. These counts describe different samples. Repeat calls and dynamically assembled arguments prevent extrapolation to a combined traffic percentage.
- **Fresh confirmation.** We selected 16 mined CLI queries and 16 literal MCP calls from distinct originating sessions, using deterministic hash order before scoring. One MCP case about credential recovery was excluded before judgment. CLI selection used the mined wording and historical cutoff. The CLI export lacks the complete original argument vector. MCP replay preserved supplied wordings, result limits and grouping, restricted evaluation to local results, and used the lexical branch of two originally hybrid calls. Score-sorted calls with unsupported filters were excluded during sampling. Historical cutoffs exclude later evidence. In this reconstructed archive, earlier records can contain repeated prompts and quoted tool output.
- **Grading.** The investigator graded shuffled records against the search wording, actual alternates, project and available pre-call intent. Grade 0 means irrelevant, 1 means topical or a restatement, 2 means useful concrete evidence and 3 means direct evidence. Grades 2 and 3 count as successes. First results for the six frozen methods and native/context pages for a preselected six-call subset were judged with method and rank hidden. The six-page native/context result was 6/6 and 5/6 respectively. After inspecting first-place outcomes, we extended assessment to every first-five success indicator and the independently executable page-only variant. Additional excerpts were shuffled and method labels hidden. Every reported failure had all its available first five inspected. This was one investigator using excerpts, with no independent agreement estimate. The confirmation CSV leaves indeterminate results blank.
- **User recall guard.** Three separate fresh conversational prompts were preselected. One had insufficient context to identify the requested changes. On the two interpretable prompts, every method scored 0/2 useful first. Caller context and the lexical passage/identifier blend found relevant evidence within five on one. Native and both native-page MiniLM variants scored 0/2 within five. The earlier, larger recall sample favored listwise reranking and remains the better source for that workload.
- **Reconciliation with earlier benchmarks.** On the same 47 previously answerable queries, native returned 22 useful first results in both historical comparisons, MiniLM went from 28 to 25 and Qwen from 30 to 25. The earlier evaluation ranked judged records, while the later one included complete pages from a reconstructed archive. An additional 15 answerable cases yielded zero useful first results for native and MiniLM and one for Qwen. Differences in candidate availability, case mix and grading explain why the larger historical counts cannot stand in for this keyword-call test. [Restored-archive comparison](search-ranking-archive.md)

## Reproduce the page-only ranking

The benchmark helper consumes actual Memex JSON, preserves fields and candidate membership, and reranks the first 20 or fewer rows. Pass the same primary and alternate wordings to Memex and the helper. The locally loaded model uses the first 2,000 characters of each record, overlapping 160-wordpiece windows with stride 112 and the maximum window score. The example expects the pinned checkpoint’s tokenizer and its ONNX file under the indicated directory as `tokenizer.json` and `model.onnx`. [MiniLM checkpoint](https://huggingface.co/cross-encoder/ms-marco-MiniLM-L6-v2/tree/233902d25c440f23af6f7d6e94d2946bac0bee0a) · [Benchmark helper](../benches/support/rerank_search_page.py)

```sh
memex search --mode lexical --limit 20 --format json --fields record_id,text \
  --query 'backfill staging' -- 'dsql backfill' |
  uv run benches/support/rerank_search_page.py --model-dir "$MODEL_DIR" \
    'dsql backfill' 'backfill staging'
```

The anonymized measurements contain case IDs, cohort, method and outcomes. Raw prompts, transcripts, rankings with archive IDs and the restored search databases were disposable. [Fresh confirmation measurements](../benches/reports/keyword-search-confirmation.csv) · [Historical lexical development measurements](../benches/reports/keyword-search-development.csv)
