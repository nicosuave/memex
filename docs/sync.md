# Memex Remote Sync (`memex sync`)

Memex syncs sessions across workstations and ephemeral cloud sandboxes through one lightweight, self-hosted **`memex sync serve`** hub process (zero external database) with an optional `--mirror s3://...` backup mirror.

## Architecture

- **One running hub (`memex sync serve` or `[sync] serve_listen` in `memex daemon`)**
  - Holds one unified Tantivy search index (`open_or_create_for_continuous_ingest` + tiered small-segment compaction), SQLite WAL catalog (`hub.sqlite` + append-only `record_log`), and content-addressed zstd chunk/blob store (`blobs/<aa>/<sha256>.zst`).
  - Batches concurrent sandbox pushes (`memex-hub-writer`) into a single Tantivy commit + `AnalyticsWriter` flush.
  - Authenticates every request with per-sandbox revocable bearer tokens (`admin`, `sandbox`, `read`, optionally scoped by `--group` or `--machine-id`).
  - Optional `--mirror s3://bucket/prefix` (or `file:///path`) mirrors compressed blobs and manifests for off-box durability.
- **Append-only byte-chunk + incremental record deltas (`memex sync push`)**
  - For `.jsonl`/`.ndjson` transcripts (Claude Code, Codex, Pi, etc.), an O(1) tail-hash check verifies pure appends and uploads **only newly appended bytes** as an immutable chunk (compacting back to 1 blob after 64 chunks) and indexes **only new records** (`incremental: true`, zero delete-and-reindex).
  - For SQLite-backed sources (Cursor, OpenCode, Antigravity, etc.), a combined `db + -wal + -shm` stat cache skips unchanged databases with 0 `/tmp` backups, and changed DBs use SQLite's online backup API.
  - Background daemon pushes use a 60s settle window (`settle_secs = 60`) for actively streaming files and short-circuit idle ticks with **0 HTTP calls and 0 disk writes**.
  - Rewrites/truncations transparently fall back to a clean full upload and auto-reclaim superseded chunks/blobs on the hub.
- **Two client modes**
  1. **Thin / ephemeral sandboxes (default: `pull_replica = false`, `auto_federate = true`):** 0 bytes downloaded on startup. Setting `MEMEX_SYNC_URL` + `MEMEX_SYNC_TOKEN` automatically federates `"hub"` into `memex search`, `sessions`, `session`, `show`, `context`, `mcp`, `web`, and `tui`.
  2. **Persistent offline workstations (`pull_replica = true` / `MEMEX_SYNC_PULL_REPLICA=1`):** Pulls incremental entries from `GET /v1/records?since=<seq>` (`memex sync pull-replica` or `memex daemon`) into the local index under `hub://<machine_id>/...` for instant 0 ms offline search across the entire fleet.

## Quickstart

### 1. Start the hub (standalone or inside `memex daemon`)

```bash
# Standalone hub (optionally mirror blobs & manifests to S3/R2):
memex sync serve --listen 0.0.0.0:7742 --mirror s3://my-bucket/memex

# Or host it directly inside `memex daemon` via ~/.memex/config.toml:
# [sync]
# serve_listen = "0.0.0.0:7742"
# serve_mirror = "s3://my-bucket/memex"
```

### 2. Mint scoped tokens

```bash
# Scoped token for ephemeral cloud sandboxes:
memex sync token create --name sandboxes-fleet --role sandbox --group sandboxes

# Read-only CI/search token:
memex sync token create --name ci-reader --role read

# Revoke immediately at any time:
memex sync token revoke sandboxes-fleet
```

### 3. Ephemeral sandbox (2 env vars, zero `config.toml`)

```bash
export MEMEX_SYNC_URL="http://hub.tailnet.ts.net:7742"
export MEMEX_SYNC_TOKEN="mmx_..."
export MEMEX_SYNC_GROUP="sandboxes"
export MEMEX_SYNC_EPHEMERAL=1

# Search the whole fleet immediately with 0 local downloads:
memex search "connection pool deadlock"

# Push this sandbox's session before exit:
memex sync push
```

### 4. Persistent offline workstation (`~/.memex/config.toml`)

```toml
[sync]
url = "http://hub.tailnet.ts.net:7742"
token = "mmx_..."
label = "macbook-pro"
group = "workstations"
pull_replica = true
auto_push = true
push_interval_secs = 300
```

Run `memex daemon` (or `memex sync push` / `memex sync pull-replica`) to keep local and hub state synced while searching 100% offline.

### 5. Restore or pull a session into your local harness

```bash
# Pull a Claude or Codex session straight into ~/.claude or ~/.codex to continue it:
memex sync pull <session-id>

# Divergent local copy? Mint a fresh UUIDv7 fork (rewrites sessionId / session_meta.id):
memex sync pull <session-id> --fork

# Restore raw files byte-verified into an export directory:
memex sync restore <session-id> --to ./restored-sessions
```
