# Search ranking on the restored archive

Native lexical search recovered the most previously judged evidence at a fixed result budget. Independent indexes did find relevant records that native search missed. The dedicated identifier index contributed 26 such records across 11 searches. Giving its results equal weight cost more known evidence than it added. The clearest improvement to interactive latency came from compacting the restored index.

## Corpus and judgments

The November 14, 2026 backup for `nicbook` contained Claude projects, active Codex sessions and archived Codex sessions. Rebuilding those sources with the worktree parser produced 3,653,280 conversation records. The original November 9 evaluation index is gone. This restore has different source coverage, parser output and corpus statistics.

All 38 original agent queries and 32 user recall prompts searched the whole restored corpus, with their individual historical cutoffs and original wording. Each retrieval family could introduce records outside the old judgment pools. The lexical comparator used the native record search with the worktree passage patch. The experiment used one machine, ungrouped records, all roles, and no origin or project filter.

The original pools contained 2,750 judged appearances, including 436 useful appearances. After deduplicating canonical IDs within each case, there were 2,600 case–record pairs and 406 known useful pairs. Duplicate grades agreed. The restore matched 2,403 pairs, including 390 useful pairs in 62 searches. Two previously answerable searches had no recovered positive. Each match required the same logical session, role, source basename, timestamp to the second, canonical ID computed with the original path, and matching text from the archived excerpt. The match accepts a moved source directory or a change in compression. The separate graded export confirmed all original positive identities. Metrics below count a retrieved identity once per case.

The original assessors pooled Memex results from multiple query wordings. This favors native lexical retrieval when counting known evidence. A new record without a historical grade has unknown utility. The known-recall results measure recovery of identified evidence. They cannot measure complete archive recall.

## First-stage retrieval

The first two columns count searches with at least one known useful record at the specified depth. Known recall averages the proportion of each search's recovered positives found at 100. The last column counts distinct known useful pairs absent from native's first 100 and present in the alternative's first 100. It describes the value of taking the union before enforcing a result budget.

| Method | Searches hit at 20 / 62 | At 100 / 62 | Known pairs at 100 / 390 | Mean known recall | Additional pairs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native lexical with passages | 47 | 54 | 248 | .585 | — |
| Plain BM25 | 36 | 45 | 180 | .443 | 22 |
| Identifier and path components | 21 | 30 | 110 | .247 | 26 |
| SPLADE++ query expansion over lexical postings | 15 | 25 | 71 | .198 | 11 |
| Potion dense search across all records | 21 | 32 | 66 | .181 | 14 |
| Lexical round retrieval, then member BM25 | 36 | 43 | 161 | .426 | 17 |
| UniXcoder round retrieval, then member BM25 | 22 | 25 | 46 | .158 | 8 |
| Lexical user prompts | 18 | 22 | 53 | .138 | 7 |
| First subsequent assistant reply or tool result | 3 | 4 | 5 | .008 | 0 |

**Fixed-budget fusion.** Equal-weight reciprocal-rank fusion used the top 100 of each input and returned 100. Native plus identifiers gained 21 known pairs and lost 31. Native plus lexical rounds gained 13 and lost 29. It reached 56 searches with known evidence at 100, two more than native, while reducing known hits at 20 from 47 to 43. Native plus code-trained rounds matched native's 47 searches hit at 20, with three gains and three losses. Its known recall at 100 fell from .585 to .559. Paired per-query bootstrap intervals for changes in mean known recall at 100 were [−.081, +.029] for identifiers, [−.067, +.052] for lexical rounds and [−.076, +.020] for code-trained rounds.

**Inspection of new first hits.** Among queries where the alternative's first record was absent from native's top 100, the investigator read shuffled pairs from six identifier cases and six code-round cases. Each arm had three agent queries and three recall prompts, selected by a fixed hash. Judgments used the visible record excerpt and the historical intent. Identifiers had two useful first hits and native one on those six. The identifier index found the Swift package condition that enables meeting recording, while native described building an earlier app. Code-trained rounds and native each had one useful first hit on their six. Code-trained retrieval found the requested Hex plugin client. On a wiki-ingestion query it returned a web search where native found the completed ingestion. These are examples of newly retrieved evidence and failure, with too few cases to estimate a population effect.

## Retrieval implementations and costs

- The identifier index examined every record and indexed 3,317,199 containing technical tokens. It recognized punctuation, mixed letters and digits, and camel case. It indexed a whole-token hash plus lowercase components and camel-case parts. User queries could match ordinary words against those components. Building the index and collecting evaluation metadata took 120 seconds. The index occupied 3.1 GiB.
- SPLADE++ expanded each original query with up to 32 positive-weight alphanumeric terms. Memex's text analyzer converted those terms into weighted BM25 clauses over its complete native index. Median model inference was 7.6 ms. This tests learned query expansion with lexical document postings. A symmetric learned sparse document index would require separate document encoding and would have different scores. [SPLADE++ ONNX checkpoint](https://huggingface.co/Qdrant/Splade_PP_en_v1/tree/600ce23fd7611e71694fcf724f46778f1ad24c1c)
- Potion encoded every record using up to the first 480 characters and 96 wordpieces. Exact cosine retrieval applied the cutoff before top-100 selection. Building 3,653,280 normalized 256-dimensional float32 vectors took 109 seconds and 3.48 GiB plus 56 MiB of IDs and timestamps. Median warm single-query exhaustive scan was 38 ms on this machine. That measurement excludes query encoding and record hydration. [Potion model](https://huggingface.co/minishlab/potion-base-8M)
- Round builders ordered records within each source path and session. A user record started a new round. A run preceding the first user record formed its own round. Only rounds whose latest member met the cutoff could enter results. The lexical round indexed text from the first and last twelve records of each round, with bounded head and tail excerpts per member. Building 105,565 rounds took 14 seconds and 55 MiB. Both round retrievers selected 30 rounds, then ranked the original member records with BM25 and the original wording.
- UniXcoder represented each round with excerpts from the opening record and final assistant response, falling back to a tool result or final record. It used the encoder-only input format, up to 44 opening and 47 closing wordpieces, attention-masked mean pooling and normalized vectors. It encoded 88,358 unique model inputs using FP16 on the Apple GPU. Encoding and preparing vectors took 30 seconds after loading the model. The 105,565 float32 vectors occupied 309 MiB. Median warm query encoding was 7.6 ms and exact round scanning plus gathering member IDs was 1.6 ms. This tests code-trained retrieval over round summaries. It leaves full-record code embeddings and token-level neural indexes unmeasured. [UniXcoder checkpoint](https://huggingface.co/microsoft/unixcoder-base/tree/5604afdc964f6c53782a6813140ade5216b99006)
- The neighbor arm retrieved up to 100 user prompts, then checked the next twelve records in the same source/session for the first assistant or tool result before another user prompt. All candidates had to satisfy the case cutoff. This simple rule frequently found acknowledgments and intermediate actions.

Pooling the independent top-100 lists from native retrieval, identifiers, learned query expansion, Potion, lexical and code-trained rounds, and prompt neighbors recovered 303 of the 390 known useful pairs across 58 searches. Native alone found 248 across 54. The larger pool recovered 55 additional pairs and answered four additional cases. It used a larger candidate budget. Equal-weight fusion into 100 slots did not preserve those gains.

## Reranking complete archive pages

Earlier results in the [ranking comparison](search-ranking-comparison.md) used the judged subset of historical pages. This replay gave each reranker the complete up-to-20 native candidates at the historical cutoff, including unjudged records. All models ran locally. A record could only be promoted if the first stage retrieved it.

| Method | Useful first result / 62 | Agent / 33 | User recall / 29 | First-hit gains / losses vs native | Searches with historical useful evidence in first five |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native | 22 | 12 | 10 | — | 33 |
| Best-chunk MiniLM | 25 | 15 | 10 | 7 / 4 | 42 |
| Listwise Qwen | 26 | 12 | 14 | 11 / 7 | 38 |

The first-hit columns start with historical judgments. The investigator read the 16 unique unjudged first hits from these three arms in shuffled order with method identities hidden and credited three as useful. Known grades were retained even where a model disagreed. The first-five column counts only historical judgments. A query-paired bootstrap gave 95% intervals for the change in useful-first rate of −4.8 to +16.1 percentage points for MiniLM and −6.5 to +19.4 points for Qwen. Both intervals include zero. The number of top-five successes for MiniLM is a lower bound because unjudged results were left ungraded below first place.

MiniLM scored up to the first 1,750 characters of each actual record in overlapping 160-wordpiece chunks at stride 112, including an end-aligned chunk. Each candidate received its maximum chunk score. The median incremental time was 217 ms for native pages on the same twelve cases as the CLI benchmark. A second arm reranked the union of the top 20 from native, identifier, lexical-round and UniXcoder-round retrieval. Its median pool was 67 distinct records and median reranking cost was 1.11 s. It put a historically useful result first on 15 of 62 cases, with 32 previously unjudged first results. The wider pool therefore has no reliable first-hit utility estimate. [MiniLM checkpoint](https://huggingface.co/cross-encoder/ms-marco-MiniLM-L6-v2/tree/233902d25c440f23af6f7d6e94d2946bac0bee0a)

Qwen received the original query and the first 1,000 characters per candidate, shuffled with a fixed case-specific seed. It emitted a parseable ordering on all 69 nonempty pages and a complete permutation on 62. Missing candidates retained their original relative order after the valid model choices. Median local request time was 1.12 s. An exploratory attempt to grade new first hits automatically with Qwen agreed on only 33 of 63 historically useful hits in the checked subset. The first-hit table above uses the historical and investigator judgments. [Qwen checkpoint](https://huggingface.co/ddalcu/Qwen3.6-35B-A3B-MLX-Serve-4bit)

## Interactive latency

The table gives local CLI wall-clock p50 / approximate p90 in milliseconds on Apple M5 Ultra, returning 20 records. Each of twelve real queries ran three paired repetitions per setting, alternating the passage treatment order. The first pair warmed the index. The remaining 24 timings per column include process startup, retrieval, result selection and output. Automatic indexing was disabled. Both index layouts contained the same restored records. The compact copy used the normal Memex compactor.

| Index layout and query scope | Passage scoring off | Passage scoring on |
| --- | ---: | ---: |
| 435 segments, no date filter | 699 / 1,126 | 705 / 1,111 |
| 435 segments, historical cutoff | 768 / 1,143 | 759 / 1,216 |
| 4 segments, no date filter | 102 / 176 | 104 / 166 |
| 4 segments, historical cutoff | 123 / 308 | 130 / 326 |

The large fragmented restore is a concrete case where search can take over a second. Compaction reduced unrestricted median CLI latency by about 600 ms. Median passage overhead on the compact copy was about 2 ms unrestricted and 7 ms with a cutoff. The previous 42 ms replay used a different local index and query mix.

On the compact layout, in-process top-100 retrieval with historical cutoffs had medians of 64 ms for native lexical, 22 ms for plain BM25 and 44 ms for lexical rounds plus member selection. Learned expansion took 34 ms of retrieval plus 7.6 ms of query inference. UniXcoder took 36 ms for member selection in addition to query encoding and round scanning. The identifier side index took 32 ms. These measurements exclude CLI startup, first model load and cross-machine fusion. Vector throughput assumes resident models or warmed files. The bench ran on a shared machine.

## Comparison with the declined rerankers

The earlier local PR reordered up to 30 existing candidates per machine using one selected 1,500-character window per record. Its 85 prompt-style queries showed no clear session-ranking improvement. Its author reported a lexical identifier gain with appropriate window selection and an extra 150 ms to 2 s on a shared GPU depending on the model. The hosted PR sent candidates to a rerank endpoint. Its lexical session gain was +.020 nDCG with a 95% interval of [−.034, +.074] and median extra latency of about 400 ms. The earlier evaluations used proxy labels for the target session or identifier. The prior Memex review also identified interaction costs from transmitting excerpts and from applying reranking repeatedly in interactive surfaces. [Local PR #238](https://github.com/nicosuave/memex/pull/238) and [hosted PR #239](https://github.com/nicosuave/memex/pull/239)

Best-chunk MiniLM is a variant of that same second-stage approach. Listwise Qwen compares candidates together. The identifier, learned-query, dense and round experiments change the candidates available to either reranker. Testing on actual archive pages reduced the apparent first-hit advantage from the earlier judged-page comparison. The new evidence supports preserving fast lexical search as the default. The per-query results show a reason to consider optional deeper search for evidence retrieval, with a measurable latency cost.

The survey still contains methods with no full-archive result here, including learned sparse document expansion, compressed token-level ColBERT retrieval, a learned routing policy, temporal intent extraction and tracing quoted evidence to its original tool event. No remote federation or new production ranking policy was evaluated. The [per-case measurements](../benches/reports/open-retrieval-cases.csv) contain the 70 cases × 19 methods. The `first_grade_source` column distinguishes a historical grade, a new investigator grade, unjudged text and an empty list. Depth counts use historical labels only.

The [fresh keyword-call comparison](search-ranking-keywords.md) measures useful first results and first-five success for actual short searches and supplied alternate wordings, including a directly executable native-page reranker.
