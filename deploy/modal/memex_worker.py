"""
Modal scale-to-zero burst compute worker for Memex Sync (pairs with Cloudflare DO + R2 or S3 CAS).

Runs ONLY when needed (scales to $0 when idle):
1. `compact_index` — byte-size-tiered Tantivy segment compaction + 15-min grace-window GC
   (triggered via authenticated webhook from Cloudflare DO when small_segments > 8, plus 15-min cron).
2. `backfill_embeddings` — GPU/CPU burst to pull incremental records from `GET /v1/records`
   into a persistent Modal Volume, run `memex index embed`, and upload/register a content-addressed
   vector shard back to R2/DO via `memex sync push-vectors`.
3. `run_dream` — nightly scheduled cross-machine `memex dream run` pass + metadata artifact push.

Packaging the Linux `memex` binary:
- Set `MEMEX_LINUX_BIN=/path/to/linux/memex` before `modal deploy` to bundle a local binary, OR
- Set `MEMEX_RELEASE_URL=https://github.com/<org>/memex/releases/download/<tag>/memex-x86_64-unknown-linux-gnu.tar.gz`
  to fetch the release binary during image build.

Deploy:
    modal secret create memex-sync \
        MEMEX_SYNC_URL=https://memex-sync-edge.<your-subdomain>.workers.dev \
        MEMEX_SYNC_TOKEN=mmx_... \
        MODAL_WEBHOOK_SECRET=<shared-random-secret>
    MEMEX_LINUX_BIN=./target/x86_64-unknown-linux-gnu/release/memex modal deploy deploy/modal/memex_worker.py
"""

from __future__ import annotations

import hmac
import json
import os
import subprocess
from pathlib import Path

import modal
from fastapi import Header, HTTPException

app = modal.App("memex-worker")

_LOCAL_BIN = os.environ.get("MEMEX_LINUX_BIN")
_RELEASE_URL = os.environ.get("MEMEX_RELEASE_URL")

image = (
    modal.Image.debian_slim(python_version="3.12")
    .apt_install("ca-certificates", "curl", "tar")
    .pip_install("fastapi[standard]")
)
if _LOCAL_BIN and Path(_LOCAL_BIN).is_file():
    image = image.add_local_file(_LOCAL_BIN, "/usr/local/bin/memex", copy=True).run_commands(
        "chmod +x /usr/local/bin/memex && memex --version"
    )
elif _RELEASE_URL:
    image = image.run_commands(
        f"curl -fsSL '{_RELEASE_URL}' | tar -xz -C /usr/local/bin && chmod +x /usr/local/bin/memex && memex --version"
    )

MEMEX_SECRET = modal.Secret.from_name("memex-sync")
STATE_VOLUME = modal.Volume.from_name("memex-worker-state", create_if_missing=True)
STATE_DIR = "/data/memex"


def _verify_webhook_auth(authorization: str | None) -> None:
    expected = os.environ.get("MODAL_WEBHOOK_SECRET", "").strip()
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="MODAL_WEBHOOK_SECRET is not configured in memex-sync Modal secret",
        )
    prefix = "Bearer "
    provided = authorization[len(prefix) :].strip() if authorization and authorization.startswith(prefix) else ""
    if not provided or not hmac.compare_digest(provided, expected):
        raise HTTPException(status_code=401, detail="unauthorized webhook request")


def _run_memex(
    args: list[str],
    root_dir: str = "/tmp/memex-modal-root",
    extra_env: dict[str, str] | None = None,
) -> dict:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    root = Path(root_dir)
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
    """Periodic 15-minute tiered compaction & retired-segment GC against Cloudflare DO+R2 or S3 CAS."""
    return _run_memex(["sync", "compact", "--json"])


@app.function(image=image, secrets=[MEMEX_SECRET], timeout=300, cpu=2.0, memory=2048)
@modal.fastapi_endpoint(method="POST")
def compact_index(
    payload: dict,
    authorization: str | None = Header(default=None),
) -> dict:
    """Authenticated webhook triggered by Cloudflare DO when `small_segments > 8`."""
    _verify_webhook_auth(authorization)
    args = ["sync", "compact", "--json"]
    if payload.get("force"):
        args.append("--force")
    return _run_memex(args)


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    volumes={STATE_DIR: STATE_VOLUME},
    timeout=600,
    cpu=4.0,
    memory=4096,
)
@modal.fastapi_endpoint(method="POST")
def backfill_embeddings(
    payload: dict,
    authorization: str | None = Header(default=None),
) -> dict:
    """Pull incremental records into persistent Modal Volume, embed, and publish content-addressed vector shard."""
    _verify_webhook_auth(authorization)
    STATE_VOLUME.reload()
    pull = _run_memex(
        ["sync", "pull-replica", "--json"],
        root_dir=STATE_DIR,
        extra_env={"MEMEX_SYNC_PULL_REPLICA": "1"},
    )
    if pull.get("records_applied", 0) == 0 and not payload.get("force"):
        return {"skipped": True, "pull": pull}
    embed = _run_memex(["index", "embed"], root_dir=STATE_DIR)
    published = _run_memex(["sync", "push-vectors", "--json"], root_dir=STATE_DIR)
    STATE_VOLUME.commit()
    return {"pull": pull, "embed": embed, "vector_shard": published}


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    volumes={STATE_DIR: STATE_VOLUME},
    timeout=900,
    cpu=2.0,
    memory=2048,
    schedule=modal.Cron("0 4 * * *"),
)
def run_dream() -> dict:
    """Nightly cross-machine `memex dream run` pass: pull incremental replica -> dream -> push dream artifact."""
    STATE_VOLUME.reload()
    pull = _run_memex(
        ["sync", "pull-replica", "--json"],
        root_dir=STATE_DIR,
        extra_env={"MEMEX_SYNC_PULL_REPLICA": "1"},
    )
    dream = _run_memex(["dream", "run"], root_dir=STATE_DIR)
    push = _run_memex(
        ["sync", "push", "--no-index", "--label", "modal-dream", "--json"],
        root_dir=STATE_DIR,
    )
    STATE_VOLUME.commit()
    return {"pull": pull, "dream": dream, "push": push}
