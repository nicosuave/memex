# Memex Remote Sync (`memex sync`)

Memex supports **two clean deployment modes** using the same CLI, append-only byte/record deltas, and SQLite stat caching — pick **Zero-Server S3/R2 CAS** (`s3://` / `file://`) or a **Running Hub** (`http://` / `https://`):

---

## Mode 1: Zero-Server S3/R2 CAS Unified Tantivy Index (`s3://` or `file://`)

No server to run or babysit — just one S3 or Cloudflare R2 bucket (~$0.02/GB/month).

```text
index/CURRENT.json                      CAS-protected pointer (If-Match: <etag> / If-None-Match: *)
index/segments/<seg_id>/<filename>      immutable Tantivy segment files (exact raw bytes w/ footers)
index/hotcache/<seg_id>.zst             immutable per-segment open slices (cached locally forever)
blobs/<sha256>.zst                      content-addressed zstd transcript chunks & SQLite snapshots
sessions/<machine_id>.json              per-machine session catalog (zero CAS contention)
```

- **Multi-writer CAS without a server:** Any sandbox builds **1 tiny standalone Tantivy segment** for *only* its newly added records (never downloading the existing index), uploads `<seg_id>/*` + its immutable hotcache, and atomically appends it to `index/CURRENT.json` via S3/R2 conditional `If-Match` CAS (with jittered retry on `412 Precondition Failed`).
- **Single-index Range-read search:** Fresh sandboxes fetch `index/CURRENT.json`, load any uncached per-segment hotcaches in parallel (cached permanently on disk by immutable `seg_id`), synthesize `meta.json` in memory, and open **one unified Tantivy index** over 128 KiB paged HTTP Range GETs + bounded LRU `PageCache`.
- **Byte-size-tiered compaction + 15-minute grace-window GC (`memex sync compact` / auto in `memex daemon`):**
  - Never touches the **3 largest segments** or any segment ≥ 5% of total corpus bytes.
  - Waits until `> 8` small segments exist, picks the densest factor-of-2 byte-size window of `4..=32` peers (capped at 128 MiB per pass), downloads only those small peers, physically drops tombstoned docs, builds 1 merged segment, and CAS-swaps them while preserving any concurrent sandbox appends.
  - Moves replaced segments into `retired_segments` for a **15-minute grace window** before physical deletion so active Range-read queries never hit a 404.

```bash
export MEMEX_SYNC_URL="s3://my-bucket/memex"

# Ephemeral sandbox push + instant unified Range-read search (0 server, 0 full download):
MEMEX_SYNC_GROUP=sandboxes MEMEX_SYNC_EPHEMERAL=1 memex sync push
memex search "connection pool deadlock" --remote

# Explicit compaction / GC (also runs automatically from persistent machines & `memex daemon`):
memex sync compact
```

---

## Mode 2: Running Hub (`memex sync serve` / `http://` or `https://`)

One lightweight Rust binary (~50 MB RAM) holding a unified Tantivy index, SQLite WAL catalog + `record_log`, content-addressed zstd chunks, per-sandbox revocable bearer tokens, native federation (`POST /v1/rpc`), and optional `--mirror s3://...` backup.

- **Best when you want:** ~10 ms search latency, scoped revocable per-sandbox bearer tokens (`memex sync token create|list|revoke`), full Memex native federation (`memex search`, `sessions`, `session`, `show`, `context`, `mcp`, `web`, `tui`), and optional offline workstation replicas (`[sync] pull_replica = true` / `memex sync pull-replica` via `GET /v1/records?since=<seq>`).
- **Non-blocking hub compaction:** Batched commits reply to pushing sandboxes *before* running background blob reclamation and tiered small-segment compaction.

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

## Shared Efficiency & Restore Guarantees (Both Modes)

- **Append-only byte-chunk + incremental record deltas:** Pure appends to `.jsonl`/`.ndjson` verify the tail in O(1), upload only appended bytes as a chunk (auto-compacting after 64 chunks), and index only newly added records.
- **Zero-write idle ticks & SQLite stat cache:** Idle ticks do 0 network calls and 0 disk writes to `push-state.json`; unchanged SQLite harnesses (`db + -wal + -shm`) do 0 `/tmp` backups; daemon ticks use a 60s settle window on streaming files.
- **Byte-verified restore & harness pull (`--fork`):**
  ```bash
  memex sync pull <session-id> [--fork]
  memex sync restore <session-id> --to ./restored-sessions
  ```
