# Remote sync (`memex sync`)

`memex sync` stores raw session transcripts and published Tantivy search indexes in an S3-compatible bucket (AWS S3, Cloudflare R2, MinIO, RustFS, Tigris) or a local/NAS directory (`file:///...`).

It is designed for **zero-ceremony multi-machine and multi-sandbox workflows**:

- **No server to run** — just a private S3/R2 bucket or directory.
- **No `init` / `join` ceremony or shared keyfile** — sandboxes configure purely via environment variables.
- **Per-sandbox credential scoping & revocation** — every machine writes only under `machines/<machine-id>/`, so you can issue prefix-scoped IAM/R2 tokens and revoke a sandbox without touching your Mac or other sandboxes.
- **Instant search on boot** — small sandbox indexes auto-download into the local cache in milliseconds; multi-GB workstation indexes open in **range-read mode** (1 GET for the zstd hotcache + concurrent ranged GETs with retries and a local page cache), so sandboxes search your full history without downloading gigabytes.
- **Durable raw archives & session pull** — restore byte-verified raw transcripts anywhere, or `memex sync pull` a Claude/Codex session directly into the local harness store to continue it.

## Configuration

### Long-lived machine (`~/.memex/config.toml`)

```toml
[sync]
url = "s3://my-bucket/memex"       # or "file:///Volumes/Backup/memex"
label = "macbook"                  # optional; defaults to hostname
group = "workstations"             # optional fleet group
publish_index = true               # default true
auto_download_max_mib = 32         # <= 32 MiB auto-downloads; larger uses range reads
manifest_cache_ttl_secs = 60       # manifest listing cache TTL
```

Standard AWS/S3 environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT_URL`) configure credentials and S3-compatible endpoints such as Cloudflare R2.

### Ephemeral sandboxes (environment variables only)

```bash
export MEMEX_SYNC_URL="s3://my-bucket/memex"
export MEMEX_SYNC_GROUP="sandboxes"
export MEMEX_SYNC_EPHEMERAL=1
# Optional: MEMEX_SYNC_LABEL="runner-42", MEMEX_SYNC_MACHINE_ID="runner-42"

# Search your Mac + other sandboxes right on boot (no multi-GB download):
memex sync search "migration"

# Before the sandbox shuts down, push its raw sessions + search index:
memex sync push
```

## Commands

| Command | Purpose |
| --- | --- |
| `memex sync push [--ephemeral] [--group G] [--raw-only] [--no-index] [--dry-run] [--json]` | Incrementally upload changed raw session files and publish the Tantivy search index |
| `memex sync search <query> [--machine M] [--group G] [--mode auto\|range\|download] [--refresh] [--json]` | Search across all machines and sandboxes in parallel |
| `memex sync sessions [--machine M] [--group G] [--source S] [--project P] [--json]` | List sessions across all machines/sandboxes from manifests (zero blob/index downloads) |
| `memex sync machines [--group G] [--expand] [--json]` | List machines and folded ephemeral sandbox groups |
| `memex sync restore [<session> \| --all] --to <dir> [--machine M] [--group G]` | Byte-verified restore of raw transcripts to a directory (never overwrites) |
| `memex sync pull <session> [--machine M] [--source claude\|codex] [--fork \| --force] [--dry-run]` | Pull a Claude or Codex session into the local harness store to continue it |
| `memex sync status [--json]` | Show local machine ID, remote URL, and remote sync state |
| `memex sync prune [--machine M \| --group G \| --older-than-days N \| --sweep-orphans] [--dry-run] [--yes]` | Delete expired sandbox prefixes or sweep unreferenced blobs under this machine's prefix |

## Bucket layout

```text
machines/<machine-id>/manifest.json                 Machine metadata, session catalog, published index pointer
machines/<machine-id>/blobs/<sha256>.zst            Zstd-compressed raw session files (content-addressed)
machines/<machine-id>/index/files/<sha256>          Immutable Tantivy segment files (content-addressed)
machines/<machine-id>/index/hotcache/<sha256>.zst   Single-GET zstd bundle of small index files & footers
```

Each `push` uploads blobs, index files, and the hotcache first, then updates `manifest.json` last so a crash or interruption leaves the previous remote state intact.
