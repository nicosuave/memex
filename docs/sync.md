# Memex Remote Sync (`memex sync`)

Memex remote sync supports **three independent, standalone deployment options** sharing the same CLI, bearer token auth, append-only byte/record deltas, vector shards, metadata sync, and offline `pull-replica`:

1. **Self-hosted (`memex sync serve`)** — run the Rust hub binary on your own VPS, Mac Mini, Docker, or homelab (with optional `--mirror s3://...` backup).
2. **Modal (`deploy/modal/memex_hub.py`)** — run the **exact same Rust `memex sync serve` binary** scale-to-zero on Modal with Modal Volumes v2 + an atomic `modal.Dict` writer lease (native SQLite + Tantivy, zero Cloudflare needed).
3. **Cloudflare (`deploy/cloudflare/`)** — standalone Cloudflare Worker + SQLite Durable Object + R2 bucket using Range-read Tantivy segments (zero always-on server, zero Modal needed).

Pick whichever one you want — none of them require another.

---

## Option 1: Self-Hosted (`memex sync serve`)

One lightweight Rust binary (~50 MB RAM) holding a unified Tantivy index, authoritative SQLite WAL journal (`record_log` + recoverable Tantivy/analytics checkpoints), content-addressed zstd chunks & vector shards, per-sandbox revocable bearer tokens (CLI + HTTP `/v1/tokens`), native federation (`POST /v1/rpc`), and optional `--mirror s3://...` backup.

```bash
# Start hub (standalone or embedded inside `memex daemon` via `[sync] serve_listen`):
memex sync serve --listen 0.0.0.0:7742 --mirror s3://my-bucket/memex

# Mint a scoped revocable sandbox token (CLI or HTTP POST /v1/tokens):
memex sync token create --name sandboxes-fleet --role sandbox --group sandboxes

# Connect any laptop or ephemeral sandbox (2 env vars, zero config.toml):
export MEMEX_SYNC_URL="http://hub.tailnet.ts.net:7742"
export MEMEX_SYNC_TOKEN="mmx_..."
memex search "connection pool deadlock"
MEMEX_SYNC_GROUP=sandboxes MEMEX_SYNC_EPHEMERAL=1 memex sync push
```

---

## Option 2: Modal Standalone (`deploy/modal/memex_hub.py`)

Runs the exact same Rust `memex sync serve` binary inside a single-writer scale-to-zero Modal container (`max_containers=1`, `@modal.concurrent(max_inputs=100)`, `scaledown_window=300`) backed by **Modal Volumes v2** and an atomic **`modal.Dict` distributed writer lease**.

How Modal state persistence works:
- **Single-writer fencing:** Deploy with `--strategy recreate` so old containers stop before new ones start, backed by immutable append-only epoch slots in `modal.Dict` (`slot:<e>` created atomically with `skip_if_exists=True`, isolated per-epoch heartbeats `hb:<e>` and releases `released:<e>`). Note that Modal Volumes v2 does not enforce storage-layer fencing tokens natively; always deploy with `--strategy recreate` and optionally configure `--mirror s3://...` for an independent off-Modal backup.
- **Synchronous durable commit before HTTP 200:** Sets `MEMEX_SYNC_VOLUME_SYNC=1` and a container-local loopback commit hook (`MEMEX_HUB_VOLUME_COMMIT_URL`). Every durable write (push, prune, vector registration, token create/revoke, startup recovery) truncates ALL SQLite WALs (`hub.sqlite`, `analytics.sqlite`, `session-metadata.sqlite`) with verified `(busy == 0, log == 0)` and synchronously completes `HUB_VOLUME.commit()` under the active writer lease **before** advancing replica visibility (`durable_record_seq`), exposing receipts, or returning `200 OK`.
- **Clean shutdown:** On `@modal.exit()`, Python sends `SIGTERM`, Rust drains and joins the commit worker and runs a verified final checkpoint, and Python commits the volume only on clean exit (`returncode == 0`) with an active lease before marking its epoch released.

```bash
# 1. Generate and save a bootstrap admin token, then create the Modal secret:
export MEMEX_HUB_BOOTSTRAP_TOKEN="mmx_$(openssl rand -hex 24)"
modal secret create memex-hub \
  MEMEX_HUB_BOOTSTRAP_TOKEN="$MEMEX_HUB_BOOTSTRAP_TOKEN"

# 2. Deploy the standalone Rust hub to Modal (ALWAYS use `--strategy recreate`):
MEMEX_LINUX_BIN=./target/x86_64-unknown-linux-gnu/release/memex \
  modal deploy --strategy recreate deploy/modal/memex_hub.py

# 3. Mint scoped sandbox/read tokens over HTTPS using the bootstrap admin token:
curl -fsS -X POST "https://<your-workspace>--memex-hub-memexhub-serve.modal.run/v1/tokens" \
  -H "Authorization: Bearer $MEMEX_HUB_BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"laptop","role":"sandbox"}'

# 4. Point any laptop or sandbox at the deployed Modal URL:
export MEMEX_SYNC_URL="https://<your-workspace>--memex-hub-memexhub-serve.modal.run"
export MEMEX_SYNC_TOKEN="mmx_..."
memex sync push
memex search "connection pool deadlock"
```

---

## Option 3: Cloudflare Standalone (`deploy/cloudflare/`)

Scale-to-zero Cloudflare Worker + SQLite Durable Object (`MemexHubDO`) + R2 bucket ($0 egress, tenant-prefixed). Clients upload immutable Tantivy segments + hotcaches to R2 and search directly via authenticated HTTP `Range` GETs (`206 Partial Content`) — zero always-on server and zero Modal required.

```bash
# 1. Deploy Cloudflare Worker + SQLite DO + R2:
(cd deploy/cloudflare && npx wrangler deploy && npx wrangler secret put BOOTSTRAP_ADMIN_TOKEN)

# 2. Point any laptop or sandbox at the Worker URL:
export MEMEX_SYNC_URL="https://memex-sync-edge.<your-subdomain>.workers.dev"
export MEMEX_SYNC_TOKEN="mmx_..."
memex sync push
memex search "connection pool deadlock"

# Standalone maintenance (run on demand or from cron on any workstation/CI runner):
memex sync compact         # merge small segments & reclaim expired retired segments
memex sync push-vectors    # export & upload content-addressed embedding shards
```

---

## Shared Client Modes & Guarantees (All Three Deployments)

- **Thin / ephemeral sandboxes (default):** No full corpus mirror on disk; `memex search`, `sessions`, `session`, `show`, `context`, `mcp`, `web`, and `tui` query the remote backend on demand (fetching only matching results/slices).
- **Offline workstations (`[sync] pull_replica = true` / `memex sync pull-replica`):** Incrementally pull entries from `GET /v1/records?since=<seq>` (plus session metadata and vector shards) into the local Tantivy/Analytics store for local offline search.
- **Metadata & vector shard sync:** Uploads `session-metadata.sqlite` (`session_projects` LWW + `session_tags` with deletion tombstones), `usage-cache.sqlite3` rollups, `memory` / `dreams` snapshots, and content-addressed vector shards (`memex sync push-vectors`). `pull-replica` automatically imports replicated records into local Tantivy + `analytics.sqlite`, merges `session-metadata.sqlite`, and imports compatible vector shards.
- **Append-only byte-chunk + incremental record deltas:** Pure appends to `.jsonl`/`.ndjson` verify prefix SHA-256, upload only appended bytes as chunks (auto-compacting after 64 chunks), and index only newly added records; unchanged SQLite stores cache `db + -wal + -shm` stat stamps; idle ticks do 0 local disk writes.
- **Byte-verified restore & harness pull (`--fork`):**
  ```bash
  memex sync pull <session-id> [--fork]
  memex sync restore <session-id> --to ./restored-sessions
  ```
