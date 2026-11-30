# Memex ranking comparison

November 29, 2026 · Memex worktree based on `0082cba4` · local CPU inference on Apple M5 Ultra

Comparing candidates side by side with a local listwise model produced the most useful first results on the original wordings. On a broad judged pool it returned 35 useful first hits in 64 searches, compared with 32 for ColBERT and 20 for lexical search. On the judged portion of actual archive pages it returned 31 in 48 searches, compared with 28 for either best-chunk MiniLM or best-chunk ColBERT and 22 in served order. Given several judge-written reformulations, adding normalized lexical scores across views recovered 48 useful first hits, compared with 40 for reciprocal-rank fusion (RRF). Actual agent reformulations gave a much smaller and less decisive comparison.

Passage BM25 addressed a specific failure. A short search invocation had outranked a long result containing the wanted SSH command. Positional passage scoring moved that command from fourth to first in the full local index at the historical cutoff. Its pooled first-hit count stayed at 20 of 64. A change that fixes the command lookup and a change that improves typical first hits have different evidence behind them.

## Three comparisons

1. **Same judged candidates.** The retained evaluation has 38 genuine agent query strings and 32 user recall prompts. Historical assessors pooled candidates from original and reformulated searches, read the originating task and graded each result from 0 to 3. Grade 2 means useful evidence, grade 3 a direct answer. All 2,750 candidate appearances precede their case cutoff. There were 436 useful appearances across 64 answerable cases (34 agent, 30 recall). The remaining six had no useful candidate and are excluded from quality denominators. Abstention was not evaluated. The lexical fixture indexed the saved text, role, source and session. A synthetic project per case restricted each search to its original candidates. BM25 collection statistics came from the combined fixture. Text windows were at most 2,002 characters. Identical evidence can occur in several transcripts. Gold membership and grades were cross-checked using the original record ID, document ID and source path.
2. **Candidates surfaced by the historical archive.** Of 1,246 original served hits for the 64 answerable cases, 949 could be joined to a judged candidate. Only 48 cases had useful evidence among those joined hits. Those cases contained 736 judged hits. We compared their preserved served order with reranking precisely those records. Lexical combinations use the original served scores, normalized within the reduced list. This is conditional on judged first-stage recall. Unjudged hits have unknown utility. The original 1.78M-record snapshot was deleted before this comparison.
3. **Queries agents actually sent together.** On a pinned local generation, we replayed original wordings, alternate queries and time cutoffs from 16 recent multi-query calls in distinct sessions. Fourteen returned candidates. Each view contributed up to 100 lexical hits. There were 36 views and 2,291 per-case candidate appearances. Six calls originally requested hybrid retrieval. We evaluated the local lexical candidate stage for all calls and fed the same returned text windows to each neural comparator. Model fusion used RRF across views. We checked the actual multi-query CLI as a separate reference. Its first hit differed from the independent per-view RRF reconstruction three times. The native path fuses before final selection and transcript-copy handling. This replay used ungrouped records and a snapshot without the live analytics database.

The 64 answerable cases split into 40 development and 24 reserved cases by a hash of the originating task group. The reserved set contained 15 agent queries and nine recall prompts from 20 groups. It was held back from parameter choice in this comparison. These historical queries had appeared in earlier evaluations. The later best-chunk, listwise and generated-query comparisons were exploratory. The recent replay was graded by the investigator and can overlap prior ungraded replays. None of these is a random sample of all future searches.

## All ranking arms

Each cell gives **record nDCG@10 / count of useful first results**. nDCG discounts lower ranks and gives a direct answer more credit than supporting evidence. The first two columns use the same 64 cases and candidates. The third uses the 48 historical result pages with judged useful material. Each arm received the same view inputs within its column. The saved alternates were written by assessors who understood the need and helped build the pool. Their value can exceed what an agent could have supplied unaided.

| Ranking method | Original wording, /64 | With assessor alternates, /64 | Historical page, /48 |
| --- | ---: | ---: | ---: |
| Lexical BM25 and existing Memex boosts | 0.402 / 20 | 0.693 / 40 | 0.643 / 22 |
| Lexical plus tool-output passages | 0.401 / 20 | 0.692 / 40 | — |
| Exact string and identifier bonus | 0.406 / 22 | 0.687 / 39 | 0.659 / 24 |
| Ordered term-pair proximity bonus | 0.403 / 20 | 0.688 / 40 | 0.663 / 24 |
| Direct search invocation discount | 0.402 / 20 | 0.693 / 40 | 0.643 / 22 |
| Session evidence boost | 0.438 / 24 | 0.715 / 43 | 0.635 / 23 |
| Recency for explicit cue words | 0.403 / 20 | 0.691 / 39 | 0.643 / 22 |
| Penalty for repeated sessions | 0.343 / 20 | 0.606 / 35 | 0.581 / 22 |
| Potion 8M | 0.438 / 20 | 0.599 / 34 | 0.642 / 18 |
| SPLADE BERT-tiny NQ | 0.411 / 20 | 0.510 / 27 | 0.641 / 20 |
| BGE-small | 0.527 / 30 | 0.660 / 42 | 0.664 / 22 |
| AnswerAI ColBERT-small | 0.551 / 32 | 0.731 / 49 | 0.692 / 24 |
| MiniLM-L6 cross-encoder | 0.525 / 28 | 0.711 / 44 | 0.709 / 26 |
| BGE-small, best chunk | 0.551 / 25 | 0.678 / 44 | 0.730 / 26 |
| ColBERT-small, best chunk | 0.550 / 29 | 0.741 / 42 | 0.756 / 28 |
| MiniLM-L6, best chunk | 0.538 / 30 | 0.728 / 47 | 0.763 / 28 |
| Lexical + Potion | 0.430 / 20 | 0.669 / 40 | 0.658 / 19 |
| Lexical + SPLADE | 0.437 / 24 | 0.630 / 38 | 0.686 / 25 |
| Lexical + BGE | 0.475 / 25 | 0.697 / 42 | 0.699 / 23 |
| Lexical + ColBERT | 0.478 / 26 | 0.729 / 46 | 0.684 / 20 |
| Lexical + MiniLM | 0.465 / 24 | 0.724 / 46 | 0.705 / 21 |
| Lexical + chunk BGE | 0.498 / 25 | 0.704 / 39 | 0.719 / 24 |
| Lexical + chunk ColBERT | 0.495 / 25 | 0.733 / 45 | 0.705 / 22 |
| Lexical + chunk MiniLM | 0.490 / 25 | 0.734 / 47 | 0.723 / 23 |
| Passage lexical + MiniLM | 0.466 / 24 | 0.721 / 45 | — |
| Lexical + BGE + MiniLM | 0.507 / 27 | 0.715 / 47 | 0.712 / 23 |
| Lexical for ≤4 words, else lexical + BGE | 0.460 / 23 | 0.696 / 41 | 0.688 / 23 |
| Lexical RRF, double primary weight | — | 0.649 / 37 | — |
| Lexical, equal normalized scores | — | 0.731 / 48 | — |
| Lexical normalized scores, double primary weight | — | 0.674 / 44 | — |
| Local Qwen listwise | 0.597 / 35 | 0.722 / 49 | 0.790 / 31 |
| Two generated rewrites + original, RRF | 0.504 / 27 | — | — |
| Two generated rewrites + original, normalized scores | 0.499 / 28 | — | — |
| Generated answer passage + original, RRF | 0.461 / 24 | — | — |
| Generated answer passage + original, normalized scores | 0.450 / 22 | — | — |


## What changed at rank one

The historical pages show why the aggregate can select the wrong method for an agent. MiniLM's gain came from agent searches. Seven of Qwen's nine net gains came from human recall prompts.

| Historical query type | Cases | Served order | Best-chunk MiniLM | Best-chunk ColBERT | Listwise Qwen |
| --- | ---: | ---: | ---: | ---: | ---: |
| Agent searches | 27 | 11 | 17 | 16 | 13 |
| Of those, four words or fewer | 20 | 9 | 12 | 11 | 9 |
| User recall prompts | 21 | 11 | 11 | 12 | 18 |

**The first-stage candidate set matters.** On the original wordings, ColBERT converted 17 lexical misses into useful first hits and lost five useful first hits. On 26 agent searches of four words or fewer, BGE and MiniLM each returned 12 useful first hits, ColBERT 11, literal boosting nine, and native lexical eight. The improvement was not confined to long natural-language prompts. A model can rank a candidate surfaced by an assessor's alternate even when the original lexical search cannot retrieve it. That explains part of the difference between this experiment and the historical-page rerank.

**Scanning long records can help and hurt.** The 2,750 saved appearances produced 9,677 overlapping neural windows. On historical pages, best-chunk MiniLM and best-chunk ColBERT each raised useful first hits from 22 to 28. MiniLM gained ten and lost four, and ColBERT gained eleven and lost five. Both found useful evidence in the first five on 42 of 48 pages, up from 35. On the broader original-wording pool, best-chunk ColBERT fell from 32 useful first hits to 29 compared with its prefix version. The best matching window in a distractor can also be compelling.

**Preserve both the literal command and its context.** For the historical SSH lookup the wanted item was a long Bash result quoting the actual key-generation command. The top 30 local lexical candidates were held fixed. The rankings below give that specific record's position. The 20-candidate listwise arm used the first 20 from the same page.

| Scoring method | Rank of wanted SSH record |
| --- | ---: |
| Earlier whole-record lexical replay | 4 |
| Native positional passage BM25 | 1 |
| Potion | 5 |
| SPLADE BERT-tiny | 19 |
| BGE, prefix / best chunk | 12 / 4 |
| ColBERT, prefix / best chunk | 12 / 1 |
| MiniLM, prefix / best chunk | 17 / 5 |
| Local listwise model, first 1,000 characters | 19 |

**Assessor alternates and actual agent alternates behaved differently.** Equal normalized lexical score fusion gained nine useful first hits and lost one against RRF on assessor alternates. Doubling the primary view was worse on both ranking metrics. On actual agent views the normalized-score arm traded one useful first hit for another against the same per-view RRF reconstruction. For the iPhone companion install it surfaced the install instructions. For the Postbirch upload it surfaced an unrelated app's TestFlight feedback. Several methods echoed the user's treemap question or retrieved an unrelated folder hierarchy. None supplied the old treemap implementation at rank one.

| Recent multi-query replay | Useful first hits /14 | Direct first answers /14 |
| --- | ---: | ---: |
| Actual multi-query CLI, lexical RRF | 6 | 2 |
| Same CLI, normalized lexical scores inside native fusion | 6 | 3 |
| RRF over the independent result lists | 8 | 2 |
| Equal normalized lexical scores | 8 | 3 |
| BGE, prefix / best chunk | 6 / 6 | 4 / 2 |
| ColBERT, prefix / best chunk | 7 / 7 | 3 / 3 |
| MiniLM, prefix / best chunk | 8 / 7 | 6 / 6 |
| Local listwise model on the CLI top 20 | 7 | 2 |

A scratch build also replaced RRF with normalized scores inside the native fusion function, preserving candidate retrieval and final selection. With the switch off it exactly reproduced all 14 reference pages. With it on, one useful first hit was gained and one lost.

The investigator read the calling task and graded the union of first results from the first five independently reconstructed arms in shuffled order with method names hidden. The actual CLI, best-chunk and listwise follow-ups used the same rubric and reused grades for previously seen results. New follow-up judgments were made after the method was known or could be inferred. This sample can distinguish failure modes. Its size and grading do not establish a default policy.

## Uncertainty and selection

Query-group bootstrap intervals below are paired, with 10,000 draws resampling the originating task group and retaining all its queries. They describe variation in this sample. Examining many arms and reporting particularly interesting ones introduces selection bias. The intervals have no multiple-comparison adjustment.

| Contrast | Mean difference in nDCG@10 | 95% interval |
| --- | ---: | ---: |
| ColBERT prefix vs lexical, original wording | +.150 | +.091 to +.211 |
| BGE prefix vs lexical, original wording | +.126 | +.064 to +.189 |
| Session evidence vs lexical, original wording | +.037 | +.015 to +.058 |
| Normalized lexical scores vs RRF, assessor alternates | +.038 | +.002 to +.074 |
| MiniLM prefix vs served, historical page | +.066 | −.011 to +.142 |
| MiniLM best chunk vs served, historical page | +.120 | +.057 to +.186 |
| ColBERT best chunk vs served, historical page | +.113 | +.045 to +.187 |

In the first comparison round, the development winner on pooled original wording was BGE (.560 nDCG); its margin over lexical on the 24 reserved cases was +.067 [−.027, +.167]. ColBERT's reserved margin was +.164 [+.065, +.272]. The development winner with assessor alternates was lexical passages combined with MiniLM. Its reserved margin over RRF was +.021 [−.047, +.088]. The development winner on historical pages was the prefix MiniLM cross-encoder. Its reserved margin was +.003 [−.117, +.128] across 19 cases. Development selection alone would have hidden important alternatives.

## Local scoring cost

Warm CPU medians on nine timed cases after one warm-up, using 20 saved records and one original query per case. The models were resident. Tokenization and the relevant vector or pair scoring were included. Search, disk access, CLI startup, model loading, ANN indexing and generating an answer were outside this timing. Each model ran separately with four ONNX intra-op threads. Prefix lengths were the same as in the quality experiment.

| Model | Encode 20 records | Encode query and score 20 pre-encoded records | Score 20 query–record pairs |
| --- | ---: | ---: | ---: |
| Potion | 0.32 ms | 0.008 ms | — |
| SPLADE BERT-tiny | 57.7 ms | 0.98 ms | — |
| BGE-small | 289 ms | 2.54 ms | — |
| ColBERT-small | 324 ms | 4.51 ms | — |
| MiniLM cross-encoder | — | — | 135 ms |

MiniLM took 315 ms to score the same 20 records by best chunk, including tokenization, splitting and maximum-score aggregation. The median case had 76 chunks.

ColBERT's warm query time assumes stored vectors for every selected token. For scale, a 256-position document with 96 float32 values per position requires up to 96 KiB before compression or overhead. A single 384-dimensional float32 BGE vector requires 1.5 KiB. The earlier full local CLI benchmark for the native BM25 passage patch was 41.58 → 42.14 ms across 12 queries with six alternating warm runs per version. These are different boundaries of measurement.

**Listwise and query-generation costs buy different things.** The listwise model made twelve useful-first gains and three losses on the historical pages relative to served order. The mean nDCG gain was +.147 [+.070, +.228]. On the wider primary pools it gained seventeen and lost two, with a +.196 [+.117, +.273] nDCG difference. Its median local call took 604 ms on a historical page (about 15 judged candidates) and 1.83 seconds on the broader primary pool. It emitted a complete permutation on 31/48 and 28/64 cases respectively. All archive calls and 63/64 broad primary calls emitted at least one parseable candidate. These were warm local-model runs; some broad-pool calls shared the local server with query rewriting.

Two model-generated short reformulations increased useful first hits from 20/64 to 28/64 with normalized lexical fusion. Searching for a generated hypothetical answer alongside the original gave 22/64 with normalized fusion and 24/64 with RRF. The assessor-authored alternates were substantially more effective. The cost and quality of supplying the views belong in a comparison of fusion strategies.


## Implementation and interpretation

- The native lexical comparator ran the current Rust query builder, analyzer, phrase tier and role weights with the positional passage pass disabled or enabled on the same index. It scored every matching record in the case. Only 93 of the 2,750 appearances had the tool-result role. The passage pass applies to sufficiently long tool results in the lexical top 100.
- The literal arm multiplied native score by one plus 0.4 times the sum of two features, a full-query substring match and the fraction of punctuated/numeric query terms present. The proximity multiplier added at most 50%, split equally between adjacent query bigrams and ordered bigrams within eight token positions. Search invocation discount halved scores for direct Memex calls. The session boost added 0.3 times the sum of the best three session scores divided by three. The diversity arm reweighted reciprocal ranks with a penalty increasing by 0.5 per earlier hit from that session. These two session policies pursue different goals. Repeated-session penalties can remove useful nearby evidence.
- The recency arm used a 30-day half-life and at most a 50% boost, relative to the newest candidate, for explicit English recency cues. Very few prompts exercised it. The routing arm used ordinary lexical scoring up to four words and equal-weight lexical/BGE scores above four. The experiment provides little evidence about learned routing or general temporal search.
- Independent view RRF used 1/(60 + one-based rank) for retrieved records. Score fusion min–max normalized each view over matched candidates and summed the views; missing contributed zero. A constant nonempty view assigned one to matches. Hybrid scores averaged normalized lexical and model scores. The primary-weighted arms doubled the original view. Scoring and numeric tie handling were held constant across comparisons. A model can score pool members that yield no lexical hit on the primary view.
- Potion used the cached normalized Model2Vec embeddings. BGE used normalized CLS embeddings, the retrieval query instruction and cosine similarity. SPLADE used the small Natural Questions checkpoint, max log-ReLU pooling and sparse dot products. ColBERT used the model's query/document markers, 32 query positions with mask expansion, document punctuation masking, normalized token vectors and sum of query-token maximum similarities. MiniLM scored each query–document pair directly. The main contextual encoders saw up to 256 positions including special tokens (MiniLM query capped at 96). The follow-up split the same text into 160-wordpiece windows at stride 112 plus an end-aligned window. It took the maximum chunk score independently for each view.
- Public checkpoints were pinned for local inference. [Potion 8M](https://huggingface.co/minishlab/potion-base-8M), [BGE-small ONNX](https://huggingface.co/Xenova/bge-small-en-v1.5/tree/ea104dacec62c0de699686887e3f920caeb4f3e3), [SPLADE BERT-tiny NQ ONNX](https://huggingface.co/sparse-encoder-testing/splade-bert-tiny-nq-onnx/tree/11c9da118ef1c0428f660c4f979da0582c72d916), [AnswerAI ColBERT-small](https://huggingface.co/answerdotai/answerai-colbert-small-v1/tree/934fa8bb4ce2284f4c2baa232d81aca4d076fa5e), [MS MARCO MiniLM-L6](https://huggingface.co/cross-encoder/ms-marco-MiniLM-L6-v2/tree/233902d25c440f23af6f7d6e94d2946bac0bee0a).
- The literature review also covers larger sparse checkpoints, late chunking inside a session encoder, iterative retrieval and temporal parsing. The implementations here test named instances of each reported family. There is no measured result here for a full-corpus neural index, a learned router, or an answer-generating agent loop. A model that finds more useful records in a supplied pool can still miss them in an approximate nearest-neighbor index.

- The listwise comparator used a local 4-bit Qwen3.6-35B-A3B model via MLX-Serve, temperature zero, thinking disabled, with no tools. Its prompt asked for all candidate numbers ordered by usefulness and called out question echoes. Each record supplied its role and text. Raw query wording was the only intent information in the primary and historical-page runs. The multi-view run supplied all assessor views in one prompt. Candidate order was independently shuffled per case with a fixed seed. Archive excerpts were capped at 1,000 characters each. For the broader pool the cap was the lesser of 1,000 and 24,000 divided by pool size. Valid unique returned indices were retained in model order, followed by any missing candidates in the original input list order (served order for the historical page, record-ID order for the broad pool). This handles partial and malformed permutations without dropping hard cases. The live follow-up reranked the actual CLI top 20. [Qwen checkpoint](https://huggingface.co/ddalcu/Qwen3.6-35B-A3B-MLX-Serve-4bit)
- A separate query-expansion run gave that same model only the original query, requesting two complementary short technical searches and a 20–45-word hypothetical answer passage. We searched each generated text independently with the native lexical baseline, then combined the two rewrites with the original or combined the answer passage with the original. Fallback on malformed generation repeated the original. One of 70 outputs yielded only the original wording. No assessor or candidate text was supplied to the generator. The generated arms appear in the original-wording column because the system starts with that input alone.


## Ranking decision

Keep positional passage scoring as a narrow lexical improvement for commands and errors buried in tool output. It added about half a millisecond in the earlier local CLI replay and recovered the SSH example without changing any of the 46 earlier conversational top-20 lists. Its pooled results provide little evidence of a general first-hit gain.

For an agent reranking a bounded lexical result page, best-chunk MiniLM is the strongest first-hit candidate in the agent breakdown. It works without stored document vectors. ColBERT can shift encoding offline and recovered the exact SSH command when it scored whole records in chunks. For a user's conversational recall prompt, listwise Qwen has the clearest result on historical pages. Its SSH miss and seven useful first hits on fourteen actual multi-query calls argue for preserving access to literal evidence. Choosing a method at request time would itself be a new policy requiring evaluation.

Keep native RRF as the reference for agent-supplied views. Normalized lexical scores work well on assessor-written views, but changing only native fusion on actual agent calls produced one gain and one loss. This experiment supports a targeted passage change and several credible rerankers. It does not establish a universally superior default for an open archive.

The accompanying [per-case measurements](../benches/reports/search-ranking-cases.csv) preserve paired outcomes, including losses. The case, first-candidate and originating-task identifiers are local evaluation labels. The file contains no queries or transcript text. Session nDCG scores each distinct session once, with its best judged record grade inside the evaluated candidate set. A useful session can therefore score well even when the first record from it is weak. Recent cases have only first-hit grades. The [literature survey](search-ranking-research.md) retains the prior published evidence separately.

The [restored-archive comparison](search-ranking-archive.md) tests independent first-stage retrieval and reranks complete result pages from 3.65 million records. It also measures CLI latency before and after compaction and compares the results with the earlier declined reranker PRs.
