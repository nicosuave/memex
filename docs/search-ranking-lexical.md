# Lexical ranking on real Memex calls

Keep native lexical ranking for single-query keyword searches. For searches with caller-supplied alternates, the best-supported candidate is BM25 with a closest-term bonus on each wording, followed by reciprocal-rank fusion. On two sets of 16 alternate-query calls it put useful evidence first 13 and 12 times. Native search did so 9 and 8 times. Both methods found useful evidence within five on 14 calls in each set. The production replay below measures the implemented change and local CLI latency.

## Production implementation

The before/after CLI replay on the 32 alternate-query calls found useful first results on **18/32 with the prior binary and 23/32 with the implementation**, a gain of 15.6 percentage points. Seven first results improved and two regressed. At least one useful result appeared within the first five on 26/32 and 28/32, respectively. The first 16 calls went from 10 to 12 useful first results. The second 16 went from 8 to 11. All 16 single-query CLI calls returned identical record IDs in identical order through their requested limit.

For example, a search about Boxington and `libduckdb-sys` previously surfaced a note that the library was compiling. The new first result recorded why replaying its build script could leave a linker path pointing outside the restored outputs. On the SQLNB HTML-cell search, the new first result showed the editor's HTML-cell implementation. The old result offered to show it later. One regression was the Modex `read_thread` search, where a generic tool description displaced the diagnosis of missing desktop tools.

These measurements use the two release-mode binaries on a new compacted reconstruction of the same November 14 archive. Both binaries used the same generation, original wordings, time cutoffs, grouping and page limits. One assessor graded 262 deduplicated case/excerpt/role/project combinations with rank and binary hidden. The measurement uses fresh judgments of actual CLI pages. The 17/32 and 25/32 research counts below came from the earlier index build and assessment. Production retains query-language constraints, conversation rollups and transcript-copy deduplication.

Across 96 warm, paired local CLI runs (three per alternate-query call, alternating binary order), median wall time fell from **84.4 to 57.8 ms** and p95 from **191.7 to 132.8 ms**. The timing includes process startup, scoring and JSON output. The production scorer uses existing postings and requires no index migration. [Case-level production results and timings](../benches/reports/lexical-production.csv)

## What changed the decision

Counts below are **useful first / useful within five**. Each row uses the original call’s output limit and grouping. A useful result supplies concrete evidence for the caller’s task. A topical hit, echoed query, or promise to do the work earns at most 1 on the 0–3 scale. A 2 or 3 counts as useful.

| Ranking | 15 single-query CLI | 16 alternate-query MCP | Initial 31 combined | 16 further alternate-query MCP |
|---|---:|---:|---:|---:|
| Native Memex | **8 / 8** | 9 / 14 | 17 / 22 | 8 / 14 |
| BM25 + RRF | 4 / 9 | 12 / 14 | 16 / 23 | 9 / 14 |
| BM25 + closest-term bonus + RRF | 4 / 9 | **13 / 14** | 17 / 23 | **12 / 14** |
| BM25F + RRF | 5 / 9 | 12 / 14 | 17 / 23 | 8 / 14 |
| Whole identifier and components on pooled excerpts | 6 / **11** | 8 / 13 | 14 / **24** | — |
| Best-chunk MiniLM on the native page | 6 / 9 | 12 / 13 | **18 / 22** | — |

The extra replication used different originating sessions and query wordings. Against native, the proximity arm gained five first hits and lost one in **each** set. Against the plain BM25 control it gained one first hit in the initial set and three in replication, with zero losses. The replication control uses identical analyzed terms, candidate depth, grouping, and fusion. In the initial test the dependence scorer capped each wording at 12 analyzed terms, while plain BM25 used the full wording. The largest replication wording had seven analyzed terms.

The native-to-proximity difference includes a first-stage and fusion change. For each wording the experiment ranks documents by BM25 plus twice the reciprocal of the smallest positional distance between distinct query terms. It takes the top 100 per wording, fuses with RRF at 60, then applies the call’s session grouping. A one-term wording receives no proximity bonus. Simply adding a proximity boost to the native page would be a different treatment.

Of 31 interpretable initial calls, 28 had primaries of four words or fewer. Native and MiniLM both scored **15 / 19** on those 28. Closest-term ranking scored **14 / 20**. The [earlier six-finalist comparison](search-ranking-keywords.md) found 14 / 25 native versus 18 / 26 MiniLM on another 31 calls. The new measurements weaken the case for a general MiniLM default. On the new sample, an interim native tally of 18 / 23 included a promise to show HTML notebook cells. Inspection of the record showed it did not contain that evidence. The corrected tally is 17 / 22.

## What was tested

The initial comparison contains 172 labeled configurations. Of these, 114 apply to all 32 selected calls and 58 require alternate wordings. The count includes shared first stages, fusion settings, a neural control, and equivalent outputs on some calls. There are 4,576 case–configuration rows and 1,231 distinct judged case–excerpt–project–role combinations. One CLI call had indeterminate intent from the pre-call evidence and has blank outcomes throughout. The replication contributes 64 rows and 155 distinct judgments. Grading used deduplicated excerpts with method and rank hidden. One investigator made the judgments. The multi-query pattern was selected after inspecting the initial comparison, so the independent replication is the more informative test of that pattern.

| Research question | Implemented comparisons and scope |
|---|---|
| Do lexical scoring formulas matter? | Full-archive BM25, Robertson, ATIRE, BM25L, BM25+, pivoted term weighting, query-TF saturation, PL2, Dirichlet and Jelinek–Mercer. A second parameterization compared the eight Kamphuis formulations, including exact vs quantized lengths, BM25-adpt and log-logistic scoring. |
| Do fields and term dependencies help? | Full-archive BM25F with body, project, tool name and role, versus separately scored fields. Ordered and unordered sequential-dependence windows versus the minimum pair distance. On the initial sample sequential dependence scored 12 / 17 and BM25F 17 / 23. |
| Which identifiers and passages carry the evidence? | Common-pool whole tokens, split components, whole plus parts, Samurai, Ronin, local generate-and-test segmentation, verified substrings and verified trigrams. BM25 first, maximum, best-two and sum aggregation at 50, 150, 300 and 600 tokens, whole plus best passage, whole plus best sentences, passage language modeling and pivoted cosine. Stack-frame scoring was also compared. The native control includes the existing tool-result passage scorer. |
| Can feedback or rewriting find a better source? | Full-archive RM3, independent actual wordings, a minimal rewrite, decomposition, five generated evidence passages, feedback from a retrieved sentence, and up to three refinement rounds after initial retrieval. Matched-pool controls included protected RM3, sentence feedback, free rewrite only and hypothetical answer only. RM3 scored 10 / 15 and iterative search 12 / 22 on the initial calls. |
| How should alternate wordings vote? | Full-archive lists combined by raw sum, normalized sum, CombMNZ, two RRF constants, primary weighting, overlap discount and duplicate-list discount. Common-pool controls included Condorcet voting, learned score fusion and per-view fusion of learned sparse scores. Plain BM25 with RRF at 60 scored 12 / 14 on the initial alternate calls. Primary-weighted normalized fusion scored 8 / 13. |
| Does learned lexical matching transfer? | SPLADE-v3, lexical and document-only variants, SPARSEUP-v2, uniCOIL with and without document expansion, DeepImpact, a locally trained lookup-weight query encoder, doc2query-T5, and score blends with BM25. All document-side learned scores here use bounded candidate excerpts. On the reserved, answerable historical pools uniCOIL put a useful result first on 13/24. On the initial organic calls it scored 12 / 21, against native 17 / 22. |
| Do context, provenance, dates or diversity help? | Common-pool generated contextual BM25, previous user turn, neighboring records, local topic grouping, session expansion, preference for original evidence, shingle containment, MMR, chronological order, explicit date filtering and temporal intent. Generated contextual BM25 scored 15 / 21. |
| Can a router choose the method? | Fixed identifier and sparse routing plus a ridge-trained selector among six lexical methods. The learned router scored 14 / 18. Learned view fusion scored 10 / 14 on the initial alternate calls. Training used the historical development split. These exploratory methods have no separate replication. |

The benchmark implements the retrieval ideas at the scopes above. GenTest uses local vocabulary and a subset of published features. The lookup encoder uses local training. Iterative retrieval, topic grouping, provenance, date parsing and routing are Memex-specific treatments. These counts cannot establish the performance of the original authors’ complete systems. The trigram arm tests ranking after verification within a pool. Building Blackbird’s index or a full-archive learned document index would answer a separate cost and candidate-recall question.

## Data and replay

The reconstructed November 14 index contains 3,653,280 records. Each call has a historical visibility cutoff. Collection statistics come from the frozen index, so this is a retrospective replay. The 16 initial MCP queries used their actual alternate wordings. On the CLI side, selection was restricted to one-to-four-word queries. The sample supports the workload split above, but cannot distinguish the effect of alternate wordings from every other difference between MCP and CLI callers.

The historical comparisons use 70 cases. The closed pools have grades for the retained candidates. For open-archive replay, only matching historical evidence inherits a grade. Novel archive hits remain unjudged. On the organic calls, every returned position through five or the requested limit was adjudicated. Pool rerankers receive the union of the first eight from experimental rankings and the first twenty native records, truncated to 2,400 characters per record. Thus a matched-pool result measures ordering given those candidates. It cannot measure how many new records a whole-archive index for that method would retrieve.

| Evidence | Contents |
|---|---|
| [Initial comparison](../benches/reports/lexical-confirmation.csv) | Per-call method, original page limit, blind item IDs, individual grades and both success flags |
| [Alternate-query replication](../benches/reports/lexical-replication.csv) | Four methods on 16 further calls; case and blind IDs are local to this file |
| [Historical candidate pools](../benches/reports/lexical-pools.csv) | 4,900 case–configuration rows with split, known positives and nDCG@10 |
| [Historical open archive](../benches/reports/lexical-archive.csv) | 1,844 rows with known and unjudged results kept distinct |
| [Replay instructions and scoring code](../benches/lexical/README.md) | Recompute the public totals or repeat the four-method evaluation on private data |
| [Research sources](search-ranking-research.md) | Primary references and scope of the original research |
