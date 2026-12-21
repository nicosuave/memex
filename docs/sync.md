# Memex Remote Sync (`memex sync`)

Memex supports **two first-class SQLite-backed deployment modes** sharing the same HTTP protocol, append-only byte/record deltas, content-addressed vector shards, and full SQLite metadata sync:

1. **Cloudflare (Worker + SQLite Durable Object + R2) + optional Modal** (`https://...`)
2. **Self-hosted Rust Hub (`memex sync serve`)** (`http://...` or `https://...`, with optional `--mirror s3://...` backup)

---

## Mode 1: Cloudflare (Worker + SQLite Durable Object + R2) + Modal

Scale-to-zero cloud stack with zero always-on VPS and zero R2 keys in sandboxes:

- **`deploy/cloudflare/`**: Cloudflare Worker + 1 SQLite Durable Object (`MemexHubDO`, up to 10 GB native ACID SQLite per tenant) + R2 bucket ($0 egress, strictly tenant-prefixed).
  - Holds all relational metadata (`machines` with incarnation + revision, `sessions`, `session_projects` LWW overrides + deletion tombstones, `session_tags` + deletion tombstones, `usage_rollups`, `artifacts` for memories & dreams, revocable `tokens`, `cas_segments` + `cas_tombstones` + `cas_retired_segments`, `vector_shards`, `applied_ops`, `blob_reservations`, and `record_log`).
  - Proxies authenticated HTTP `Range` GETs (`206 Partial Content`) to R2 at `/v1/r2/*`, `/v1/blobs/*`, and `/v1/vectors/shards/*`.
  - Triggers optional Modal webhooks non-blockingly when `small_segments > 8` or new records need embeddings.
- **`deploy/modal/memex_worker.py`**: Scale-to-zero Modal functions for tiered Tantivy compaction (`compact_index` webhook + 15-min cron), GPU/CPU embedding backfill (`backfill_embeddings`), and nightly cross-machine `memex dream` (`run_dream`).

```bash
# 1. Deploy Cloudflare Worker + SQLite DO + R2:
(cd deploy/cloudflare && npx wrangler deploy && npx wrangler secret put BOOTSTRAP_ADMIN_TOKEN)

# 2. Deploy optional Modal burst compute (compaction, embeddings, dreaming):
MEMEX_LINUX_BIN=./target/x86_64-unknown-linux-gnu/release/memex modal deploy deploy/modal/memex_worker.py
```

---

## Mode 2: Self-Hosted Rust Hub (`memex sync serve`)

One lightweight Rust binary (~50 MB RAM) holding a unified Tantivy index, authoritative SQLite WAL journal (`record_log` + recoverable Tantivy/analytics checkpoints), content-addressed zstd chunks & vector shards, per-sandbox revocable bearer tokens, native federation (`POST /v1/rpc`), and optional `--mirror s3://...` backup.

- **Best when you want:** ~10 ms search latency, self-hosted data sovereignty, scoped revocable per-sandbox bearer tokens (`memex sync token create|list|revoke`), full Memex native federation (`memex search`, `sessions`, `session`, `show`, `context`, `mcp`, `web`, `tui`), and optional offline workstation replicas (`[sync] pull_replica = true` / `memex sync pull-replica` via `GET /v1/records?since=<seq>`).
- **Non-blocking hub compaction:** Batched commits reply to pushing sandboxes *before* running background tiered small-segment compaction.

```bash
# Start hub (standalone or embedded inside `memex daemon` via `[sync] serve_listen`):
memex sync serve --listen 0.0.0.0:7742 --mirror s3://my-bucket/memex

# Mint a scoped revocable sandbox token:
memex sync token create --name sandboxes-fleet --role sandbox --group sandboxes

# Ephemeral sandbox (2 env vars, zero config.toml):
export MEMEX_SYNC_URL="http://hub.tailnet.ts.net:7742"
export MEMEX_SYNC_TOKEN="mmx_..."
memex search "connection pool deadlock"
MEMEX_SYNC_GROUP=sandboxes MEMEX_SYNC_EPHEMERAL=1 memex sync push
```

---

## Shared Efficiency, Metadata & Restore Guarantees (Both Modes)

- **Full SQLite metadata sync:** Syncs user-owned `state/session-metadata.sqlite` (`session_projects` LWW + `session_tags`, including durable `clear-project` / `remove-tags` deletion tombstones), `analytics.sqlite` fields, `usage-cache.sqlite3` rollups, `memory/documents.json`, and current `dreams` generations.
- **Append-only byte-chunk + incremental record deltas:** Pure appends to `.jsonl`/`.ndjson` verify the full prefix SHA-256, upload only appended bytes as a chunk (auto-compacting after 64 chunks), and index only newly added records.
- **Zero-write idle ticks & SQLite stat cache:** Idle pushes check backend/state freshness (`/v1/health` + `/v1/push/state`) and perform 0 local disk writes to `push-state.json`; unchanged SQLite harnesses (`db + -wal + -shm`) do 0 `/tmp` backups; daemon ticks use a 60s settle window on streaming files.
- **Byte-verified restore & harness pull (`--fork`):**
  ```bash
  memex sync pull <session-id> [--fork]
  memex sync restore <session-id> --to ./restored-sessions
  ```
