# memex

Search, browse, and revisit your agent history across every coding tool and every
machine you use. Memex indexes conversations from coding tools so you and your agents
can find previous work, read the original transcripts, and resume sessions in their
original tool where supported.

Keyword search uses BM25. Optional local embeddings add semantic and hybrid search.
You can also search saved Claude and Codex memories, pull in ChatGPT and Claude.ai
conversations, trace commits back to the prompts behind them, query history with SQL,
and track token usage from local logs.

**Search all your machines from one place.** [Sync](docs/sync.md) uploads each machine's
index to a depot you host (Cloudflare, your own server, or a container), so a laptop, a
desktop, and short-lived sandboxes all show up in one search, even when they are off or
gone. Machines that are online can also be searched live
[over SSH](docs/machines.md). See [multiple machines](#multiple-machines).

![Memex terminal session browser](docs/tui.png?raw=1&v=4)

## Install

```bash
brew install memex
```

Or use the installer:

```bash
curl -fsSL https://raw.githubusercontent.com/nicosuave/memex/main/scripts/setup.sh | sh
```

See [installation and updates](docs/installation.md) for Windows x64, Arch Linux,
Nix, Cargo, source builds, and upgrade behavior.

## Quickstart

```bash
memex index                              # Index local agent history
memex                                    # Browse sessions in the terminal
memex search "deployment rollback" --format text
memex session SESSION_ID                 # Read a transcript page
```

**Transcript retention.** Memex removes records when it confirms a transcript was
deleted. Claude Code cleans up inactive CLI sessions after 30 days by default.
For longer history, [adjust `cleanupPeriodDays`](docs/search.md#transcript-retention)
before the files expire.

In the TUI, select a session to read it or use its resume action to continue in the
original agent. Resume requires that agent to be installed and its session data to
remain available. See the [engine support table](#engine-support) for exceptions.

Indexing discovers supported sources automatically. To select specific engines:

```bash
memex index --only-source claude --only-source codex
memex search "deployment rollback" --source codex --project my-project
```

Search defaults to conversations and JSONL output. Embeddings, plaintext reasoning,
and token tracking are off by default. Searches refresh stale indexes automatically;
for background indexing, run `memex daemon enable --continuous`.

To include your other machines and sandboxes, connect them with
[sync](#multiple-machines), then search with `--machine sync`.

Use [`memex sql`](docs/sql.md) to query committed events and sessions with DuckDB.
SQL uses the same machines as search by default. Use `--machine local` for this machine only.

## Engine support

Support varies by capability. **History** means indexing, searching, and reading
locally available conversations. **Resume** opens an existing session in its original
tool. **Import into** creates a conversation in another tool using the
[experimental transfer feature](#experimental-session-transfers).

| Engine | History | Token usage | Resume | Saved memories | Import into |
| --- | --- | --- | --- | --- | --- |
| Claude Code | Yes | Yes | Yes | Yes | Experimental |
| Codex | Yes | Yes | Yes | Yes | Experimental |
| Cursor | Yes | Yes | CLI sessions | No | Experimental |
| OpenCode | Yes | Yes | Yes | No | Experimental |
| Pi | Yes | Yes | Yes | No | Experimental |
| Oh My Pi | Yes | Yes | Yes | No | No |
| OpenClaw | Yes | Yes | No | No | No |
| GitHub Copilot CLI | Yes | Yes | Yes | No | Experimental |
| Grok | Yes | Yes | Yes | No | No |
| Jcode | Yes | Yes | Yes | No | No |
| Muse | Yes | Yes | Yes | No | No |
| Antigravity | Yes | No | Yes | No | No |
| IBM Bob | Yes | Yes | Yes | No | No |
| ZCode | Yes | Yes | No | No | No |
| KiloCode CLI | Yes | Yes | Yes | No | No |
| Kimi Code | Yes | Yes | Yes | No | No |
| Kiro CLI | Yes | Credits, tokens when recorded | No | No | No |
| Hermes | Yes | Yes | No | No | No |
| goose | Yes | Yes | Yes | No | No |

- **History coverage depends on the local records a tool saves.** Cursor history
  comes from agent transcripts; its usage data comes from local databases.
  Antigravity reads available transcript, SQLite, and overview projections; it
  does not decrypt encrypted trajectories. Its token counters are not yet supported.
  ZCode reads `~/.zcode/cli/db/db.sqlite`, which its SSH-attached runtimes also
  write on remote hosts; `ZCODE_HOME` (comma-separated) indexes extra stores.
  OpenClaw reads each agent's `agent/openclaw-agent.sqlite` and legacy JSONL
  sessions under `~/.openclaw/agents/`, including cold transcript archives.
  Kiro reads V2 and V3 transcripts in `~/.kiro/sessions`. Set
  `KIRO_SESSIONS_DIR` for copied sessions.
  KiloCode CLI reads `~/.local/share/kilo/kilo.db` (`$XDG_DATA_HOME/kilo/kilo.db`);
  set `KILO_DATA_DIR` (comma-separated) to index extra stores.
  Kimi Code reads `~/.kimi-code/sessions` (`KIMI_CODE_HOME` relocates it); every
  agent journal, subagents included, is indexed as its own session with the parent recorded.
  goose keeps every session in one SQLite store under its data directory
  (`~/.local/share/goose/sessions/sessions.db`), relocatable with `GOOSE_PATH_ROOT`;
  per-turn context messages and `hidden` CLI sessions are skipped.
- **Token usage is opt-in and depends on recorded counters.** Cost estimates are
  not subscription charges or quota balances. Hermes history and usage are read from
  its local `state.db`; plaintext reasoning is indexed only with `--include-reasoning`.
  Copilot usage requires local OpenTelemetry
  export files; session transcripts alone do not supply its usage data.
  Kiro reports credits separately. Some V2 sessions also record token counts.
- **Resume uses per-engine commands**, configurable in Memex. Cursor uses
  `cursor-agent`; Antigravity uses `agy` or `antigravity`. A supported command does
  not guarantee every historical session remains resumable in newer tool versions.
- **Saved memories are separate from transcripts.** Only Claude project memories
  and Codex memory files are discovered. Search them with `--content memories`, or
  combine them with conversations using `--content all`.
- **Web chats are opt-in.** ChatGPT and Claude.ai conversations sync through a Chrome
  extension in the profile that is already signed in, with
  `memex browser-history setup`; search them with `--source chatgpt` or
  `--source claude-ai`. See [browser history](docs/browser-history.md).
- **Dreaming is opt-in and model-driven.** `memex dream` sends redacted excerpts of recent
  sessions and saved memories to the `claude` or `codex` CLI and stores what it concludes,
  as cited dreams, under `~/.memex/dreams/`. Nothing runs and search returns no dreams
  until you set `[dream] enabled = true`.

See [source discovery and memory retrieval](docs/search.md) and
[usage details](docs/usage.md) for formats, paths, and limitations.

## Ways to use Memex

| Interface | Use it for |
| --- | --- |
| CLI | Search, bounded transcript reads, indexing, usage reports, and scripts |
| TUI | Browse, search, preview, and resume sessions; view activity |
| Web UI | Browse and search from a local authenticated browser |
| [macOS app](apps/macos/README.md) | Native project and session browsing, lexical search, and local resume |
| [Qt app](apps/qt/README.md) | Native desktop browsing, lexical search, and conversation reading |
| [MCP server](docs/mcp.md) | Give agents structured search and transcript retrieval tools |
| [Search skill](#agent-integration) | Teach agents to use the Memex CLI for source-backed recall |
| [herdr plugin](docs/herdr.md) | Browse and resume sessions from a herdr pane |
| [Rex module](docs/rex.md) | Browse and resume sessions from a Rex pane |

The interfaces share Memex's data, but expose different workflows. The native app
READMEs describe their capabilities and platform requirements.

For the macOS app:

```bash
brew install nicosuave/tap/memex-app
```

The [native macOS app](apps/macos/README.md):

<img width="1876" height="1146" alt="Memex native macOS app" src="https://github.com/user-attachments/assets/6e112c96-5b1c-4de3-80bc-c06939dac18a" />

The [Qt companion](apps/qt/README.md):

<img width="1178" height="768" alt="Memex Qt companion" src="https://github.com/user-attachments/assets/1de09c11-e432-4613-9928-a32b39be204a" />

For the browser:

```bash
memex web serve
```

To keep indexing and the browser running in the background:

```bash
memex daemon enable --web-ui
memex web open
```

See [background indexing and Web UI authentication](docs/daemon.md).

## Search and read

```bash
memex search "migration failure" --format text
memex search "migration failure" --source claude --limit 10
memex search "deployment decision" --content all
memex search "project conventions" --content memories
memex sessions --cwd . --limit 5
memex session SESSION_ID
memex show --record-id RECORD_ID --machine local
```

Search results identify the session, source, and machine so you can retrieve the
original records. Transcript reads are bounded by default and return continuation
information for longer content.

Assign sessions to projects or tag them; both survive reindexing and rebuilds:

```bash
memex session set-project SESSION_ID ProjectA
memex session tag add SESSION_ID tooling
memex sessions --tag tooling
```

See [projects and tags](docs/projects.md).

Find the recorded agent work behind a commit or a range of lines:

```bash
memex why --commit 0123456
memex why src/main.rs:20-35
```

See [commit provenance](docs/why.md).

For semantic or hybrid search, first generate local embeddings:

```bash
memex index --embeddings
memex search "how we handled retries" --mode hybrid --format text
```

## Dream

Consolidate recent history across agents into a small set of dreams: single statements,
each citing the transcript records it rests on, such as corrections you keep giving,
recurring mistakes, and saved memories that recent work contradicts. Opt in first with
`[dream] enabled = true` in `config.toml`.

```bash
memex dream --dry-run
memex dream
memex dream show
memex search "package manager" --content all
```

Dreams come back from `--content all` beside the conversations and memories they were drawn
from, so an agent recalling prior decisions gets them without a separate query. Each run
publishes a new generation with a diff, and Claude and Codex memory files are never
written. See [dreaming](docs/dreaming.md).

See [search and reading](docs/search.md) for filters, output formats, pagination,
reasoning inclusion, and memory retrieval; see [embeddings and configuration](docs/configuration.md)
for models and CPU, CoreML, or CUDA execution. Embeddings can also come from an
OpenAI-compatible API such as OpenAI or Ollama; see
[remote embeddings](docs/configuration.md#remote-embeddings). Remote embeddings send
transcript text and memory documents to that API.

## Agent integration

Install the shared search skill for Codex, OpenCode, Pi, and Oh My Pi:

```bash
memex skill install --target shared
```

For Claude Code:

```bash
memex skill install --target claude
```

Restart the agent after installing or updating its skill. The skill guides it to
search progressively and verify relevant source records.

For MCP clients that launch a local process:

```json
{
  "mcpServers": {
    "memex": { "command": "memex", "args": ["mcp", "--transport", "stdio"] }
  }
}
```

Memex also serves authenticated Streamable HTTP with `memex mcp`, or alongside
background indexing with `memex daemon enable --mcp`. See the [MCP guide](docs/mcp.md)
for client setup, OAuth, remote access, and the retrieval tool contracts.

## Multiple machines

There are two ways to search history from other machines, and you can use both at once:

| | Federated search over SSH | Sync |
| --- | --- | --- |
| How it works | Queries each machine's own index live | Each machine uploads its index to a depot you host |
| Other machines | Must be on and reachable over SSH | Can be off or gone, such as a finished sandbox |
| You need | Memex and SSH access on each machine | Cloudflare, your own server, a container host, or Modal |
| SQL and memory search | Yes | No |
| Setup | [Multiple machines](docs/machines.md) | [Sync](docs/sync.md) |

```bash
memex search "deployment rollback" --machine mini   # over SSH
memex search "deployment rollback" --machine sync   # everything in the depot
```

With sync, each machine gets a token from the depot's key. Give your own machines `full`
tokens and sandboxes `push` tokens, so a sandbox can add its history without reading yours.
The [daemon](docs/daemon.md) uploads new sessions every five minutes, or run
`memex sync push`. Folders and projects listed under `[sync] exclude` are never published.

Results name the machine they came from. If a machine is unavailable, search returns
partial results with a warning. SQL fails instead, so an aggregate cannot silently omit
a machine.

## Token usage

Enable local usage tracking in `~/.memex/config.toml`:

```toml
token_usage = true
```

```bash
memex usage
memex usage --source codex --since 2026-09-01
```

Usage is reconstructed from each engine's local records. Costs prefer recorded
request prices and otherwise use a built-in price catalog; calculated values are
API-equivalent estimates, not subscription charges. Missing prices remain visibly
unpriced. See [usage and cost estimates](docs/usage.md) for details.

## Experimental session transfers

`memex transfer` imports an indexed conversation into Codex, Claude Code, Copilot
CLI, Cursor, OpenCode, or Pi. This is **experimental**, and compatibility depends on
the destination tool's version and storage format.

Transfers reconstruct conversation content; they do not migrate the complete
agent runtime, workspace files, permissions, or executable tool state. Use native
resume when you want to continue the original session in the same tool.

```bash
# Generate an intermediate transcript without importing into the destination
memex transfer SESSION_ID --source claude --to codex --dry-run

# Import the conversation into the destination tool
memex transfer SESSION_ID --source claude --to codex
```

- `--mode compact` (default) imports cleaned user and assistant text.
- `--mode strict` also includes tool activity **as text notes**. It does not provide
  a lossless native-session migration.
- `--turns N` limits the history included. Pi defaults to the last 60 user turns
  and caps imports at 400.
- `--source` disambiguates session IDs present in more than one engine.

The command reads the local Memex index. A dry run still writes a generated
transcript file, but does not import it into the target. A successful import prints
the destination information and a resume command; it does not validate that the
destination can reproduce the original session's behavior.

## Reference

| Guide | Contents |
| --- | --- |
| [Installation and updates](docs/installation.md) | Package managers, source builds, Nix, skill updates, daemon upgrade migration |
| [Indexing, search, and reading](docs/search.md) | Sources, memories, filters, formats, record budgets, pagination |
| [Browser history](docs/browser-history.md) | Opt-in ChatGPT and Claude.ai sync through an existing Chrome session |
| [Commit provenance](docs/why.md) | Recorded commit commands, preceding prompts, line blame, and unmatched evidence |
| [Dreaming](docs/dreaming.md) | Cited dreams from history, executors, citations, lint, scheduling |
| [Configuration and embeddings](docs/configuration.md) | Config file, models, execution providers, exclusions, resume templates |
| [Projects and tags](docs/projects.md) | Project assignments, tags, inheritance, storage |
| [Background indexing and Web UI](docs/daemon.md) | Services, browser authentication, index cleanup |
| [Multiple machines](docs/machines.md) | Search other machines live over SSH (federated search), read and resume their sessions |
| [Sync](docs/sync.md) | Search other machines and sandboxes through a depot on Cloudflare, your own server or any container host |
| [MCP server](docs/mcp.md) | Transports, authentication, client setup, retrieval tools |
| [Token usage](docs/usage.md) | Counters, pricing, cache estimates, Hermes coverage |
| [herdr integration](docs/herdr.md) | Installation, actions, key bindings |
| [Rex integration](docs/rex.md) | Installation, actions, key bindings |
| [Developer profiling](docs/profiling.md) | Index/search traces and flamegraphs |
