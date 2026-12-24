# Multiple machines

[Back to Memex](../README.md)

## Multiple machines over SSH

This page covers federated search, which queries other machines live, so they must be on and
reachable. To search machines that are off, or sandboxes that are gone, use [sync](sync.md).
You can use both at once.

Each machine keeps and updates its own index. The coordinating memex queries configured
machines concurrently over SSH, merges their rankings, and keeps the originating machine
attached to every result. The TUI uses the same backend for search, history previews,
sharing, token charts, and interactive resume.

Install a protocol-compatible memex binary on each machine and configure SSH normally in
`~/.ssh/config`. Then add machines to `~/.memex/config.toml`:

```toml
[multi_machine]
default = ["local", "mini"]
timeout_seconds = 10

[[machines]]
id = "mini"
label = "Mac mini"

[machines.control]
type = "ssh"
host = "mini" # SSH config alias

[machines.index]
type = "remote"
```

The `ssh = "mini"` field is a shorthand for the `machines.control` table. Set
`command = "/path/to/memex"` when `memex` is not on the non-interactive SSH `PATH`.
SSH keys, users, ports, jump hosts, and host-key policy remain in `~/.ssh/config`.

Memex reuses one SSH connection per host: the first request opens a shared connection
through a control socket in a private directory under the state directory
(`~/.memex/state/ssh`), and that connection stays open for 5 minutes after the last
request, so later queries skip the SSH handshake. The shared connection checks the peer
every 5 seconds while it is silent and closes after two unanswered checks, so a peer that
sleeps or drops off the network stops costing requests within about 15 seconds. A new
connection must connect and finish the handshake within `timeout_seconds` or 5 seconds,
whichever is shorter. These settings override `ControlMaster`, `ControlPath`,
`ControlPersist`, `ServerAliveInterval`, `ServerAliveCountMax`, and `ConnectTimeout` from
`~/.ssh/config` for memex's own connections. When the state directory's path is too
long for a Unix socket or contains characters other than letters, digits, `/`, `.`, `_`,
and `-`, memex connects without sharing.

```sh
memex search "tantivy corruption"             # configured defaults
memex search "tantivy corruption" --machine mini
memex usage --machine local --machine mini
memex sessions --machine local --machine mini --limit 20
memex sql --machine local --machine mini "select machine, count(*) from memex.sessions group by machine"
```

Lexical search, the default, merges machines by relevance score: every machine scores with
the same ranking, so a strong match on one machine ranks above a weak match on another. Keep
peers on the same memex version, since a ranking change alters the score scale. Each machine
computes term rarity over its own index, so a very rare term cannot score as high in a small
index as in a large one. Semantic and hybrid search fuse each machine's ranks instead,
because a machine without embeddings answers with lexical scores.

`memex sessions` uses the configured default machines, merges sessions by latest activity,
and includes `machine` in every row. The limit applies across the merged results; exact
`--source`, `--session-id`, `--source-path`, and `--profile` selectors apply on each machine.
A machine too old to filter by profile has its rows filtered locally, after its own limit,
so its list can be short. Use
`--machine local` for only this machine. Each machine resolves `--cwd` against its own
filesystem. `sessions --count` retains its single-machine
behavior and defaults to local. Both peers need a version supporting federated session lists.

[Federated SQL](sql.md#multiple-machines) uses the same default machines and SSH
settings as search. Use `--machine local` for this machine only or repeat
`--machine` to choose a specific set. A failed peer aborts the query.

For search and session lists, unavailable machines produce partial results with a warning. Remote token usage requires
`token_usage = true` in that machine's memex config. The index backend is intentionally
separate from the control transport so an immutable S3 split backend can replace
`type = "remote"` later while SSH continues to handle indexing and resume.

In the TUI, use the `machines` dropdown (or press `m` while the session list is focused)
to select the configured default set, `local`, or one remote machine. The machine, source,
project, and query filters are shared by the session results and token chart; the range
dropdown bounds the chart. Repository project mode groups linked checkouts and worktrees
under their repository name. Sessions without repository metadata appear under `Unfiled`
instead of turning arbitrary working-directory or standalone-task names into projects.
Without a query, each machine lists the sessions matching these filters from its own
session catalog, as `memex sessions` does; until this machine has a catalog, its sessions
come from its newest index records. A machine too old for federated session lists
sends its newest records instead, grouped into sessions locally; one too old to filter by
flat project is asked for its unfiltered session list, which is filtered locally.

### Opening federated results

Search results include the originating machine. Use it when opening a document or
session from another machine:

~~~sh
memex show 123 --machine mini
memex show --record-id rid1_example --machine mini
memex session SESSION_ID --machine mini --source-path /path/on/mini/session.jsonl
memex session SESSION_ID --machine mini --offset 50
memex context --record-id rid1_example --machine mini --before 5 --after 5
~~~

`memex context` selects a source/session/path neighborhood around a stable record ID,
document ID, or native event ID. It accepts `--offset` into that neighborhood and returns
`offset`, `total`, and `next_offset`, while applying the same shared content budget and
per-record continuation metadata as `session`. Bounded pages use `order: "anchor_first"`
so the requested record cannot be crowded out by preceding content; remaining records
stay chronological. `--full` uses `order: "chronological"`. Keep the same mode when
following `next_offset`. `--expand-interactions` adds only directly
owned tool calls/results; it does not follow conversation ancestry. Expansion is capped at
100 additional records and reports an actionable error when the cap is exceeded.

New indexes provide exact canonical record-ID lookup plus indexed document/event lookup.
Bounded remote reads require a peer with the new read RPC operations. If a peer is older,
update it. Legacy document-ID `show` and `session` reads can explicitly use
`--full` for complete-content reads; remote context and stable-ID reads need an updated
peer in either mode. Memex does not silently fetch unbounded bodies as a fallback. Character limits apply before the peer
serializes content. They are not limits on JSON metadata or total network bytes.

Existing indexes remain readable: canonical record IDs fall back to a stored-record scan
until the index is rebuilt. Neighborhood reads use indexed session, source, and source-path
scope.

Session and batch pages are limited to 500 records. To fetch several sessions in one
bounded request, provide JSONL on stdin or as a file:

~~~json
{"machine":"mini","session_id":"SESSION_ID","source_path":"/path/on/mini/session.jsonl","offset":0,"limit":500}
~~~

~~~sh
memex session batch requests.jsonl
cat requests.jsonl | memex session batch
~~~

The batch input accepts at most 32 requests and returns one JSONL response per request in
input order, including machine provenance, `offset`, `total`, `next_offset`, stable
`record_id` values, and per-record content metadata. One 16,000-character budget is shared
across all requests in input order. Use `--max-chars N` to change it or `--full` for full
record content; `--full` conflicts with `--max-chars`. The request envelope's
`next_offset` resumes later records.
