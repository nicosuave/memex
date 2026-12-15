# SQL over transcripts

`memex sql` runs one DuckDB SELECT or EXPLAIN statement against one or more
committed indexes. It loads a DuckDB 2.0.1 or 2.0.0 shared library on demand. The
Homebrew build uses the `duckdb` dependency and includes the filter adapter.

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

Each invocation pins one index reader per machine for all scans, including
self-joins. It uses an in-memory DuckDB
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
| `message_origin` | [Who supplied the text](search.md#finding-human-prompts), or NULL for unknown origins and older peers |
| `machine`, `origin_machine` | Serving index ID and original execution machine when explicitly mapped |

To find the most recent human prompts matching a term across selected machines, run

```sh
memex sql "select ts_ms, machine, session_id, text from memex_search('migration')
  where message_origin = 'human' order by ts_ms desc limit 20"
```

Filter on `ts_ms` to restrict an exact time range at the index. Equality,
constant string `IN` lists, and disjunctions of equalities on the same indexed
field can narrow the Tantivy scan. DuckDB evaluates remaining predicates and
performs joins and final aggregation. `--no-pushdown` disables Memex predicate
and aggregate pushdown for comparison. Broad predicates over stored text can read much of the
index. Use `memex_search` when the criteria can be expressed as full-text search.

New indexes and indexes rebuilt with `memex index rebuild` use Tantivy fast
fields for `project`, `role`, `tool`, and `conversation_kind` projections.
Older indexes read those projections from stored records, but grouped counts
can use the existing inverted index without a rebuild.

### Aggregate pushdown

Plain `count(*)` over `memex.events` or `memex.sessions` uses the pinned row
counts. For `memex.events` and literal `memex_search(...)` queries, Memex can
also count matches on each machine and return one count per group. Supported
keys are `machine`, `source`, `role`, and `project`. Supported filters include
integer ranges, indexed string equality and string `IN` lists joined by `AND`.
DuckDB combines the counts before applying the final ordering and limit.

```sh
memex sql "
  select role, count(*) as events from memex.events
  where ts_ms >= 1796083200000 and ts_ms < 1796688000000
  group by role order by events desc"
```

With a remote reader, ungrouped `min`, `max` and `sum` of numeric event columns
and `sum(length(text))` can also return one partial row per machine. For
example, a text-length sum still reads the matching text on each peer, but
only the totals cross SSH.

Joins, distinct counts, unsupported aggregates or predicates and large
group dictionaries use the regular scan. `EXPLAIN` shows the scan plan.

### Multiple machines

SQL uses the same [default machines](machines.md) as search. A nonempty
`multi_machine.default` list selects the machines to query. Otherwise Memex
queries the local index and all enabled peers. Use `--machine local` for this
machine only or repeat `--machine` to override the defaults. Repeated IDs are
queried once. A remote-only query needs no local index.

```sh
memex sql --machine mini "select count(*) from memex.sessions"
memex sql --machine local --machine mini "
  select machine, count(*) as hits from memex_search('rollback')
  group by machine order by hits desc"
memex sql "
  select s.repo_project, count(*) as tool_calls
  from memex.events e
  join memex.sessions s using (machine, source, session_id, source_path)
  where e.role = 'tool_use'
  group by s.repo_project order by tool_calls desc limit 10"
```

DuckDB runs on the coordinator. Each peer needs a Memex binary that supports
`rpc --sql-stream`. It opens its committed index and read-only session catalog
once per query, without refreshing them or contacting other machines. Machines
pin their snapshots independently. They need not reflect the same instant.

The coordinator sends projected column IDs, lexical expressions and supported
filters, including join keys when available. Peers stream matching rows in
bounded pages over SSH. Broad scans that select text can still transfer large
amounts of data. Joins, distinct counts, windows, ordering and limits apply to
the combined rows. A missing peer, incompatible protocol or timeout fails the
query. Discard any output on a nonzero exit. The configured `timeout_seconds`
applies separately to the handshake, aggregate request and each page. A missing catalog prevents
session queries but leaves event queries available.

Each row carries the configured `machine` ID (`local` for the coordinator).
Include it in joins to avoid matching copies of the same session on other
machines. Replicated events remain separate rows. Use `count(distinct record_id)`
to count unique Memex record IDs. Some IDs include the source path, such as
records identified by file offset or without a native event identity. A copy
at a different path can therefore count separately.

For imported transcripts, the coordinator can assign `origin_machine` from
known paths in its `config.toml`. The longest literal prefix for the serving
machine wins. Unmapped rows have a null origin. Profile names alone do not
establish where a session ran.

```toml
[[multi_machine.transcript_origins]]
machine = "local"
path_prefix = "/archive/previous-laptop/"
origin = "previous-laptop"
```

### Session catalog

`memex.sessions` is available on both supported DuckDB releases. Memex reads
`state/analytics.sqlite` through its own read-only SQLite connection. A
DuckDB SQLite extension is unnecessary.

Memex streams the requested session columns from SQLite and pushes supported
equality, membership, integer range, and null predicates into that scan.
DuckDB checks the original predicates and performs joins and aggregation.

```sh
memex sql "
  select s.repo_project, count(*) as tool_calls
  from memex.events e
  join memex.sessions s using (machine, source, session_id, source_path)
  where e.role = 'tool_use'
  group by s.repo_project
  order by tool_calls desc
"
```

The columns include the catalog's stored label, working directory, resolved
repository, parent session ID, and session counts and times. The command pins
both snapshots under the ingest lease, then releases the lease before running
the query. Retry session queries after active ingest finishes. If ingest recovery
is pending, run `memex index` first. For a missing or incomplete catalog, run
`memex analytics-backfill` for the same root.

### Runtime join filters with stock DuckDB

The Memex filter adapter lets stock DuckDB 2.0.1 send equality and
small `IN` join-key sets to Tantivy before it reads event bodies. The adapter
registers a native DuckDB table function around the existing Memex scanner.
It evaluates any required scan predicates with DuckDB's expression evaluator,
and DuckDB still evaluates the full join. It can pass key sets to the SQLite
session scan when DuckDB builds the join from events. Use the same SQL with
or without the adapter.

Homebrew installs the adapter and Memex finds it automatically. For other
builds, use the headers from the DuckDB `v2.0.1` source tree and link the
adapter to the stock library you use for `memex sql`.

```sh
cmake -S packaging/duckdb/filter-bridge -B build/duckdb-filter-bridge \
  -DCMAKE_BUILD_TYPE=Release \
  -DDUCKDB_SOURCE_DIR=/absolute/path/to/duckdb-v2.0.1 \
  -DDUCKDB_LIBRARY=/absolute/path/to/libduckdb.dylib
cmake --build build/duckdb-filter-bridge
export MEMEX_DUCKDB_LIBRARY=/absolute/path/to/libduckdb.dylib
export MEMEX_DUCKDB_FILTER_BRIDGE="$PWD/build/duckdb-filter-bridge/libmemex_duckdb_filter_bridge.dylib"
```

The adapter checks the release and library identity before registering a scan.
Its native C++ interface is tied to the DuckDB release, so qualify and rebuild
the adapter for new DuckDB versions. `--no-pushdown` bypasses the adapter for
comparison.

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
