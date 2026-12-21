# Memex Remote Sync (`memex sync`)

Memex remote sync supports **three independent, standalone deployment options** sharing the same CLI, bearer token auth, append-only byte/record deltas, vector shards, full SQLite metadata sync, and offline `pull-replica`:

1. **Self-hosted (`memex sync serve`)** — run the Rust hub binary on your own VPS, Mac Mini, Docker, or homelab (with optional `--mirror s3://...` backup).
2. **Modal (`deploy/modal/memex_hub.py`)** — run the **exact same Rust `memex sync serve` binary** scale-to-zero on Modal with Modal Volumes v2 (native SQLite + Tantivy, zero Cloudflare needed).
3. **Cloudflare (`deploy/cloudflare/`)** — standalone Cloudflare Worker + SQLite Durable Object + R2 bucket using Range-read Tantivy segments (zero always-on server, zero Modal needed).

Pick whichever one you want — none of them require another.

---

## Option 1: Self-Hosted (`memex sync serve`)

One lightweight Rust binary (~50 MB RAM) holding a unified Tantivy index, authoritative SQLite WAL journal (`record_log` + recoverable Tantivy/analytics checkpoints), content-addressed zstd chunks & vector shards, per-sandbox revocable bearer tokens, native federation (`POST /v1/rpc`), and optional `--mirror s3://...` backup.

```bash
# Start hub (standalone or embedded inside `memex daemon` via `[sync] serve_listen`):
memex sync serve --listen 0.0.0.0:7742 --mirror s3://my-bucket/memex

# Mint a scoped revocable sandbox token:
memex sync token create --name sandboxes-fleet --role sandbox --group sandboxes

# Connect any laptop or ephemeral sandbox (2 env vars, zero config.toml):
export MEMEX_SYNC_URL="http://hub.tailnet.ts.net:7742"
export MEMEX_SYNC_TOKEN="mmx_..."
memex search "connection pool deadlock"
MEMEX_SYNC_GROUP=sandboxes MEMEX_SYNC_EPHEMERAL=1 memex sync push
```

---

## Option 2: Modal Standalone (`deploy/modal/memex_hub.py`)

Runs the exact same Rust `memex sync serve` binary inside a single-writer scale-to-zero Modal container (`max_containers=1`, `scaledown_window=300`) backed by **Modal Volumes v2**. Sets `MEMEX_SYNC_VOLUME_SYNC=1` so SQLite WAL is truncated (`PRAGMA wal_checkpoint(TRUNCATE)`) after writes and on `SIGTERM` before Modal commits the volume.

```bash
# 1. Create a Modal secret with your bootstrap admin token (and optional MEMEX_SYNC_MIRROR):
modal secret create memex-hub \
  MEMEX_HUB_BOOTSTRAP_TOKEN="mmx_$(openssl rand -hex 24)"

# 2. Deploy the standalone Rust hub to Modal:
MEMEX_LINUX_BIN=./target/x86_64-unknown-linux-gnu/release/memex \
  modal deploy deploy/modal/memex_hub.py

# 3. Point any laptop or sandbox at the deployed Modal URL:
export MEMEX_SYNC_URL="https://<your-workspace>--memex-hub-memexhub-serve.modal.run"
export MEMEX_SYNC_TOKEN="mmx_..."
memex sync push
memex search "connection pool deadlock"
```

---

## Option 3: Cloudflare Standalone (`deploy/cloudflare/`)

Scale-to-zero Cloudflare Worker + SQLite Durable Object (`MemexHubDO`) + R2 bucket ($0 egress, tenant-prefixed). Clients upload standalone Tantivy segments + hotcaches to R2 and search directly via authenticated HTTP `Range` GETs (`206 Partial Content`) — zero always-on server and zero Modal required.

```bash
# 1. Deploy Cloudflare Worker + SQLite DO + R2:
(cd deploy/cloudflare && npx wrangler deploy && npx wrangler secret put BOOTSTRAP_ADMIN_TOKEN)

# 2. Point any laptop or sandbox at the Worker URL:
export MEMEX_SYNC_URL="https://memex-sync-edge.<your-subdomain>.workers.dev"
export MEMEX_SYNC_TOKEN="mmx_..."
memex sync push
memex search "connection pool deadlock"

# Compact small segments & reclaim expired retired segments whenever needed:
memex sync compact
```

---

## Shared Client Modes & Guarantees (All Three Deployments)

- **Thin / ephemeral sandboxes (default):** 0 bytes downloaded; `memex search`, `sessions`, `session`, `show`, `context`, `mcp`, `web`, and `tui` natively federate to the remote backend.
- **Offline workstations (`[sync] pull_replica = true` / `memex sync pull-replica`):** Pull incremental entries from `GET /v1/records?since=<seq>` into the local index for instant 0 ms offline search.
- **Full SQLite metadata & vector shard sync:** Syncs `session-metadata.sqlite` (`session_projects` LWW + `session_tags` with deletion tombstones), `analytics.sqlite`, `usage-cache.sqlite3`, `memory/documents.json`, `dreams`, and content-addressed vector shards (`memex sync push-vectors`).
- **Append-only byte-chunk + incremental record deltas:** Pure appends to `.jsonl`/`.ndjson` verify prefix SHA-256, upload only appended bytes as chunks (auto-compacting after 64 chunks), and index only newly added records; unchanged SQLite stores cache `db + -wal + -shm` stat stamps; idle ticks do 0 local disk writes.
- **Byte-verified restore & harness pull (`--fork`):**
  ```bash
  memex sync pull <session-id> [--fork]
  memex sync restore <session-id> --to ./restored-sessions
  ```
