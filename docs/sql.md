# SQL over local transcripts

`memex sql` runs one DuckDB SELECT or EXPLAIN statement against a committed
local index. It loads a DuckDB 2.0.1 or 2.0.0 shared library on demand. With
Homebrew, Memex uses the library from the `duckdb` formula. Run
`brew install duckdb` if it is missing.

Use `--library <path>` or `MEMEX_DUCKDB_LIBRARY` to select a specific copy.
Download the shared-library archive for your platform and architecture from the
[DuckDB release assets](https://github.com/duckdb/duckdb/releases/tag/v2.0.1).

- **Linux**. Extract `libduckdb.so` and pass its path with `--library`, or
  make it available on the system's library search path.
- **Nix**. Point `--library` at a compatible DuckDB library for your system.
  The Memex flake does not install or expose DuckDB automatically. Its pinned
  nixpkgs revision provides DuckDB 1.5.5, which is outside the supported range.
- **Windows x64**. Extract `duckdb.dll` from the Windows AMD64 shared-library
  archive and pass its full path with `--library`.

```sh
memex sql "select project, count(*) as events from memex.events group by project order by events desc limit 10"
memex sql "select record_id, session_id, text from memex_search('"deployment rollback"') where project = 'my-project' limit 20"
memex sql --file query.sql --format csv
```

Results default to JSONL. Use `--format json` for a JSON array or `--format csv`
for CSV with headers. JSON outputs preserve booleans, regular integers, finite
floats, strings, and nulls. Decimal, wide integer, and other DuckDB values use
their text representations. Pipe SQL into the command to read it from stdin.

Each invocation pins one index reader for all scans, including self-joins. It
queries the committed records for this root and uses an in-memory DuckDB
connection with external data access disabled. Use `--root` for another local
Memex root. `memex_search(query)` applies Tantivy's lexical query before the
remaining SQL. It returns the same columns as `memex.events`, without ranking.
Use `order by` whenever the row order matters.

| Columns | Meaning |
| --- | --- |
| `ts_ms`, `turn_id`, `doc_id` | Unix milliseconds, ordered record position within a transcript, and local index document ID |
| `record_id`, `event_id`, `parent_event_id`, `parent_tool_use_id` | Memex evidence ID, provider event ID, and available event and tool-call links |
| `source`, `source_path`, `session_id`, `project`, `conversation_kind` | Indexed transcript identity and metadata |
| `role`, `tool`, `text`, `tool_input`, `tool_output` | Indexed content and optional tool fields |

Filter on `ts_ms` to restrict an exact time range at the index. Equality filters
on indexed fields such as `project`, `source`, `role`, `session_id`, and `tool`
also narrow the Tantivy scan. DuckDB evaluates remaining predicates and performs
joins and aggregates. `--no-pushdown` runs the same SQL with WHERE filtering in
DuckDB for comparison. Broad predicates over stored text can read much of the
index. Use `memex_search` when the criteria can be expressed as full-text search.

### Optional substring index

Run `memex index trigrams` to build the substring index for an existing Memex
root. Both SQL adapters use these files automatically when available. The
command reuses sidecars for unchanged segments and builds missing ones. Queries
scan newly added segments until their sidecars are built. The sidecars live
under `sql-trigrams` in the chosen Memex root.

```sh
memex index trigrams
memex sql "select count(*) from memex.events where contains(lower(text), 'deployment rollback')"
memex sql "select count(*) as events, count(*) filter (where contains(lower(text), 'deployment rollback')) as hits from memex.events"
```

The index selects candidates for positive `contains` predicates and simple
`LIKE '%literal%'` patterns on `text`. Matching needs three indexed bytes.
Predicates on `lower(text)` need a literal run of at least three ASCII bytes.
The SQL engine checks the original predicate on every candidate. Candidate
selection also applies to aliased filtered `count(*)` expressions in a plain,
ungrouped SELECT of counts from `memex.events`. Use `--no-pushdown` to measure
the same query with SQL filtering alone.

DuckDB 2.0.0 and 2.0.1 use a private connection with the common-subplan and CTE
inlining optimizers disabled to keep separately filtered scans independent.
See [DuckDB #27753](https://github.com/duckdb/duckdb/issues/27753).
