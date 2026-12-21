# Remote sync (`memex sync`)

`memex sync` gives your workstations and ephemeral sandboxes one shared, searchable session archive — **no external database (no Postgres/Neon/Supabase) required**.

Run one **`memex sync serve`** process on a Mac, home server, or VM (backed by Memex's own Tantivy + SQLite + zstd blob store, with optional S3/R2 mirroring), **or** point directly at an S3/R2/`file://` bucket.

## Mode 1: Running Memex Hub (`memex sync serve`) — Recommended for many sandboxes

Start the hub process on your Mac or host box:

```bash
memex sync serve --listen 0.0.0.0:7742
# Optional off-box S3/R2 mirror for raw blobs + manifests:
memex sync serve --listen 0.0.0.0:7742 --mirror s3://my-bucket/memex
```

On first startup, the hub mints and prints a bootstrap admin token (`mmx_...`). Create per-sandbox or per-machine revocable tokens anytime:

```bash
memex sync token create --name runner-42 --role sandbox --group sandboxes
memex sync token create --name readonly-ci --role read
memex sync token list
memex sync token revoke runner-42   # instant 401 on next request; zero impact on other machines
```

### Ephemeral sandboxes (2 env vars, zero setup)

```bash
export MEMEX_SYNC_URL="http://mac-mini.tailnet:7742"
export MEMEX_SYNC_TOKEN="mmx_..."
export MEMEX_SYNC_GROUP="sandboxes"
export MEMEX_SYNC_EPHEMERAL=1

# Search your Mac + every other sandbox immediately on boot (1 RTT, < 15 ms, 0 MB download):
# `MEMEX_SYNC_URL=http://...` auto-federates the hub into every Memex command and MCP!
memex search "migration"
memex sessions --machine hub
memex session <session-id> --machine hub
memex show <record-id> --machine hub
memex context <record-id> --machine hub
memex mcp   # all MCP tools see the hub automatically

# Push raw transcripts + parsed records before exiting (batched commits, immediately searchable):
memex sync push
```

### Daemon integration (`~/.memex/config.toml`)

```toml
[sync]
url = "http://mac-mini.tailnet:7742"
token = "mmx_..."
auto_push = true          # daemon pushes incrementally in background
push_interval_secs = 300
auto_federate = true      # auto-registers "hub" in search, sessions, show, context, MCP
# Optional: run the hub directly inside `memex daemon`:
# serve_listen = "0.0.0.0:7742"
```

### Pull or restore a session

```bash
# Restore byte-verified raw transcripts to a directory:
memex sync restore <session-id> --to ./restored

# Pull a Claude or Codex session straight into the local harness store to continue it:
memex sync pull <session-id>
# Divergent local copy? --fork mints a fresh session ID and rewrites the JSONL cleanly:
memex sync pull <session-id> --fork
```

## Mode 2: Direct Object Store (`s3://` / `file://`)

If you prefer no running process, point `MEMEX_SYNC_URL` (or `[sync] url` in `~/.memex/config.toml`) at `s3://my-bucket/memex` or `file:///Volumes/Backup/memex`.

- Unchanged index generations short-circuit via `<root>/sync/push-state.json` (0 bytes hashed, 0 PUTs).
- Manifests, blob checks, and raw uploads run concurrently on the async runtime.
- Recorded Tantivy open slices (`RecordingDirectory`) are bundled into a single-GET zstd `hotcache` for range-read mode, with LRU page caching and RRF cross-machine score fusion.
- SQLite-backed session sources are captured safely via SQLite's online backup API.

## Commands

| Command | Purpose |
| --- | --- |
| `memex sync serve [--listen ADDR] [--mirror URL] [--no-auth]` | Run the unified Memex sync & search hub process |
| `memex sync token create \| list \| revoke` | Manage per-sandbox revocable bearer tokens |
| `memex sync push [--ephemeral] [--group G] [--raw-only] [--no-index] [--dry-run] [--json]` | Push raw files/SQLite snapshots + records/index |
| `memex sync search <query>` or `memex search <query> --remote` | Search across workstations and sandboxes |
| `memex sync sessions [--machine M] [--group G] [--source S] [--project P]` | List remote sessions |
| `memex sync machines [--group G] [--expand]` | List machines and folded ephemeral sandbox groups |
| `memex sync restore [<session> \| --all] --to <dir>` | Byte-verified raw restore |
| `memex sync pull <session> [--fork \| --force] [--dry-run]` | Pull Claude/Codex session into local harness store |
| `memex sync status` | Show local identity, backend, and remote counts |
| `memex sync prune [--machine M \| --group G \| --older-than-days N \| --sweep-orphans] --yes` | Delete expired sandboxes or sweep orphan blobs |
