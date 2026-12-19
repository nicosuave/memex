# Token usage and cost estimates

[Back to Memex](../README.md)

## Token usage

Token tracking is disabled by default because it scans and caches local agent logs. Enable it in `~/.memex/config.toml`:

```toml
token_usage = true
```

Then reconstruct historical token usage from local Claude Code, Codex, Cursor, OpenCode, Pi, Oh My Pi, OpenClaw, Copilot, Grok, Hermes, Jcode, Muse, IBM Bob, KiloCode, Kimi Code, and goose records:

```
memex usage
memex usage --source codex --since 2026-07-01
memex usage --source grok --since 2026-07-01
memex usage --source hermes --since 2026-07-01
memex usage --format json --events
```

Coverage depends on the counters saved by each engine. Cursor usage is read from
local databases, separately from its searchable agent transcripts. Copilot usage
is read from local OpenTelemetry JSONL exports under `~/.copilot/otel` (or
`COPILOT_HOME/otel`) and `COPILOT_OTEL_FILE_EXPORTER_PATH`; its session transcripts
alone are insufficient. Antigravity history is searchable, but its token buckets
are not yet validated and Memex does not report usage for it. goose reports one
ledger row per model request; it stores prompt tokens inclusive of the cache
subsets, and Memex splits them so cached tokens are not billed twice. Rows goose
carries forward without a model name (schema upgrades, edited conversations)
count toward the totals and stay unpriced.

`--cost auto` prefers the stored cost, including an explicit zero, and uses the bundled `genai-prices` catalog when the source allows estimation. `--cost source` uses only stored costs. `--cost reprice` applies the catalog to all events with token usage. The report identifies the offline catalog version in `price_catalog`.

Calculated costs estimate what the recorded tokens would cost at API rates, including for subscription usage. Memex uses the recorded time and prompt length. Aggregate rows use base rates because their individual prompt lengths are unknown. An explicit provider must match the catalog. When the provider is missing, Memex lets the catalog infer it from the model. Unmatched models and consumed input or output with no positive catalog charge stay in token totals as unpriced. This includes free models whose catalog entries have empty price cards.

Each source also reports prompt-cache efficiency: the cache hit rate, plus an estimate of cache waste — prompt tokens that were in the previous request's prompt but were re-billed at input rates instead of read from cache, priced at catalog rates and attributed to idle gaps past the cache TTL or model switches where those apply. Waste is estimated per transcript file chain and errs toward undercounting: subagent sidechains, ambiguous dedupe deltas, and prompts that shrink past compaction are not counted.

Local token history is reconstructed usage. It is deliberately kept separate from authoritative subscription quota percentages and reset windows. Hermes usage is read from `state.db` in the Hermes root and immediate profile directories (`HERMES_PROFILE_ROOTS`, `HERMES_HOME`, or `HERMES_STATE_DIR`, with safe local defaults), opened read-only and WAL-compatible. The `sessions` aggregate is used for legacy databases; newer `session_model_usage` delta rows are emitted by model/task and reconciled against the session aggregate so historical seeded rows count once and positive residuals are retained. Snapshots, backups, arbitrary nested databases, JSON/JSONL transcripts, and auth, config, memory, skills, plugins, and cron paths are excluded. Hermes queries never read message, system-prompt, tool, reasoning-text, or credential tables. Usage output contains counters and metadata only. Any API-equivalent cost estimate is analytical and is not a Hermes subscription quota measurement; source-stored API costs are not quota percentages. Hermes parser-version changes invalidate only Hermes usage cache rows.

When token tracking is enabled, press `Ctrl+T` on the TUI home screen to toggle the 30-day activity chart between session count and token volume. Token activity is loaded lazily and cached when first shown.

Set `tui_show_chart = false` in `~/.memex/config.toml` to hide the chart and give the session list more room. The timeframe selector moves beside the other filters. With the chart hidden, `Ctrl+T` does nothing and `memex usage` still works as before.
