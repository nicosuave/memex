"""
Modal scale-to-zero burst compute worker for Memex Sync (pairs with Cloudflare DO + R2 or S3 CAS).

Runs ONLY when needed (scales to $0 when idle):
1. `compact_index` — byte-size-tiered Tantivy segment compaction + 15-min grace-window GC
   (triggered via webhook from Cloudflare DO when small_segments > 8, plus 15-min safety cron).
2. `backfill_embeddings` — GPU/CPU burst to pull unembedded records from `GET /v1/records`
   and compute embeddings off-laptop without touching your Mac's battery or SSD.
3. `run_dream` — nightly scheduled cross-machine `memex dream` pass.

Deploy:
    modal secret create memex-sync \
        MEMEX_SYNC_URL=s3://memex-sync/memex \
        MEMEX_HUB_URL=https://memex-sync-edge.<your-subdomain>.workers.dev \
        MEMEX_SYNC_TOKEN=mmx_... \
        AWS_ACCESS_KEY_ID=... \
        AWS_SECRET_ACCESS_KEY=... \
        AWS_ENDPOINT_URL=https://<account_id>.r2.cloudflarestorage.com \
        AWS_REGION=auto
    modal deploy deploy/modal/memex_worker.py
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import modal

app = modal.App("memex-worker")

# Build a minimal container with the prebuilt `memex` Rust binary.
image = (
    modal.Image.debian_slim(python_version="3.12")
    .apt_install("ca-certificates", "curl")
    .run_commands(
        # Swap this URL for your release artifact or copy from local target/release/memex
        "mkdir -p /usr/local/bin",
    )
    .pip_install("fastapi[standard]")
)

MEMEX_SECRET = modal.Secret.from_name("memex-sync")


def _run_memex(args: list[str], extra_env: dict[str, str] | None = None) -> dict:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    root = Path("/tmp/memex-modal-root")
    root.mkdir(parents=True, exist_ok=True)
    proc = subprocess.run(
        ["memex", *args, "--root", str(root)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"memex {' '.join(args)} failed ({proc.returncode}): {proc.stderr}")
    stdout = proc.stdout.strip()
    try:
        return json.loads(stdout) if stdout else {"ok": True}
    except json.JSONDecodeError:
        return {"ok": True, "stdout": stdout}


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    timeout=300,
    cpu=2.0,
    memory=2048,
    schedule=modal.Period(minutes=15),
)
def compact_index_cron() -> dict:
    """Periodic 15-minute tiered compaction & retired-segment GC on R2/S3."""
    return _run_memex(["sync", "compact", "--json"])


@app.function(image=image, secrets=[MEMEX_SECRET], timeout=300, cpu=2.0, memory=2048)
@modal.fastapi_endpoint(method="POST")
def compact_index(payload: dict) -> dict:
    """Webhook triggered by Cloudflare DO when `small_segments > 8`."""
    args = ["sync", "compact", "--json"]
    if payload.get("force"):
        args.append("--force")
    return _run_memex(args)


@app.function(image=image, secrets=[MEMEX_SECRET], timeout=600, cpu=4.0, memory=4096)
@modal.fastapi_endpoint(method="POST")
def backfill_embeddings(payload: dict) -> dict:
    """Pull incremental records from the hub/DO, compute embeddings on Modal, and export."""
    hub_url = os.environ.get("MEMEX_HUB_URL") or os.environ["MEMEX_SYNC_URL"]
    pull = _run_memex(
        ["sync", "pull-replica", "--url", hub_url, "--json"],
        extra_env={"MEMEX_SYNC_PULL_REPLICA": "1"},
    )
    if pull.get("records_applied", 0) == 0:
        return {"skipped": True, "pull": pull}
    # Compute embeddings locally inside Modal burst container
    embed = _run_memex(["index", "--backfill-embeddings"])
    return {"pull": pull, "embed": embed}


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    timeout=900,
    cpu=2.0,
    memory=2048,
    schedule=modal.Cron("0 4 * * *"),
)
def run_dream() -> dict:
    """Nightly cross-machine `memex dream` pass: pull replica -> dream -> push new generation."""
    hub_url = os.environ.get("MEMEX_HUB_URL") or os.environ["MEMEX_SYNC_URL"]
    pull = _run_memex(
        ["sync", "pull-replica", "--url", hub_url, "--json"],
        extra_env={"MEMEX_SYNC_PULL_REPLICA": "1"},
    )
    dream = _run_memex(["dream", "run"])
    push = _run_memex(["sync", "push", "--no-index", "--url", hub_url, "--json"])
    return {"pull": pull, "dream": dream, "push": push}
