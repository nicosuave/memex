"""
Modal scale-to-zero burst compute worker for Memex Sync (pairs with Cloudflare DO + R2).

Concurrency & durability guarantees:
1. All mutations to the persistent replica `modal.Volume("memex-worker-state")` run inside ONE
   serialized single-writer worker (`run_replica_job`, `max_containers=1`) so embedding backfill
   and nightly `dream` jobs NEVER concurrently modify/commit `/data/memex`.
2. Both FastAPI webhook endpoints (`compact_index`, `backfill_embeddings`) enforce constant-time
   `Authorization: Bearer <MODAL_WEBHOOK_SECRET>` auth and dispatch asynchronously via `.spawn()`
   (returning HTTP 202 in <100 ms, safely within Cloudflare's 30 s `waitUntil` ceiling).
3. Packaging requires an explicit Linux `memex` binary (`MEMEX_LINUX_BIN` or `MEMEX_RELEASE_URL`)
   and fails fast at deploy time if neither is set.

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
import re
import subprocess
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import modal
from fastapi import Header, HTTPException
from fastapi.responses import JSONResponse

app = modal.App("memex-worker")

_LOCAL_BIN = os.environ.get("MEMEX_LINUX_BIN")
_RELEASE_URL = os.environ.get("MEMEX_RELEASE_URL")
_TENANT_RE = re.compile(r"^[a-zA-Z0-9._-]{1,64}$")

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
elif modal.is_local():
    raise RuntimeError(
        "Refusing to deploy memex_worker without a Linux `memex` binary: "
        "set MEMEX_LINUX_BIN=/path/to/linux-memex or MEMEX_RELEASE_URL=https://.../memex.tar.gz"
    )

MEMEX_SECRET = modal.Secret.from_name("memex-sync")
STATE_VOLUME = modal.Volume.from_name("memex-worker-state", create_if_missing=True)
STATE_DIR = "/data/memex"


def _sanitize_tenant(raw: str | None) -> str:
    t = (raw or "default").strip()
    if not t or not _TENANT_RE.match(t) or t in (".", ".."):
        raise HTTPException(status_code=400, detail=f"invalid tenant name: {raw!r}")
    return t


def _configured_url_tenant() -> str | None:
    base = os.environ.get("MEMEX_SYNC_URL", "").strip()
    if not base:
        return None
    pairs = parse_qsl(urlparse(base).query, keep_blank_values=True)
    tenant_vals = [v for k, v in pairs if k == "tenant"]
    if len(tenant_vals) > 1:
        raise HTTPException(status_code=400, detail="duplicate tenant query parameters in MEMEX_SYNC_URL")
    if len(tenant_vals) == 1:
        if not tenant_vals[0].strip():
            raise HTTPException(status_code=400, detail="blank tenant query parameter in MEMEX_SYNC_URL")
        return _sanitize_tenant(tenant_vals[0])
    return None


def _effective_tenant(tenant: str | None) -> str:
    """Resolve the active tenant consistently for both state-dir and sync-URL routing.

    Explicit non-None tenant overrides win; when scheduled jobs pass `tenant=None`, preserve any
    `?tenant=...` configured on `MEMEX_SYNC_URL` instead of collapsing it to `"default"`!
    """
    if tenant is not None:
        return _sanitize_tenant(tenant)
    return _configured_url_tenant() or "default"


def _tenant_state_dir(tenant: str | None) -> str:
    # Isolate EVERY tenant (including "default") under sibling directories so a tenant named
    # "state", "index", or "vectors" can never collide with default's Memex root directories!
    safe = _effective_tenant(tenant)
    return f"{STATE_DIR}/tenants/{safe}"


def _verify_webhook_auth(authorization: str | None) -> None:
    expected = os.environ.get("MODAL_WEBHOOK_SECRET", "").strip()
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="MODAL_WEBHOOK_SECRET is not configured in memex-sync Modal secret",
        )
    prefix = "Bearer "
    provided = (
        authorization[len(prefix) :].strip()
        if authorization and authorization.startswith(prefix)
        else ""
    )
    if not provided or not hmac.compare_digest(provided, expected):
        raise HTTPException(status_code=401, detail="unauthorized webhook request")


def _sync_url_for_tenant(tenant: str | None) -> str | None:
    base = os.environ.get("MEMEX_SYNC_URL", "").strip()
    if not base:
        return None
    safe = _effective_tenant(tenant)
    parsed = urlparse(base)
    pairs = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k != "tenant"]
    if safe != "default":
        pairs.append(("tenant", safe))
    return urlunparse(parsed._replace(query=urlencode(pairs)))


def _run_memex(
    args: list[str],
    root_dir: str = "/tmp/memex-modal-root",
    tenant: str | None = None,
    extra_env: dict[str, str] | None = None,
) -> dict:
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    tenant_url = _sync_url_for_tenant(tenant)
    if tenant_url:
        env["MEMEX_SYNC_URL"] = tenant_url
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
    max_containers=1,
)
def run_compact_job(force: bool = False, tenant: str | None = None) -> dict:
    """Serialized compaction + grace-window GC job (never races another compactor)."""
    args = ["sync", "compact", "--json"]
    if force:
        args.append("--force")
    effective_tenant = _effective_tenant(tenant)
    return _run_memex(args, tenant=effective_tenant)


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    volumes={STATE_DIR: STATE_VOLUME},
    timeout=900,
    cpu=4.0,
    memory=4096,
    max_containers=1,
)
def run_replica_job(action: str, tenant: str | None = None) -> dict:
    """
    Single-writer serialized worker (`max_containers=1`) for ALL mutations to `/data/memex`
    (prevents concurrent LWW volume conflicts between embedding backfill and nightly dream runs).
    """
    STATE_VOLUME.reload()
    safe_tenant = _effective_tenant(tenant)
    tenant_dir = _tenant_state_dir(safe_tenant)
    pull = _run_memex(
        ["sync", "pull-replica", "--json"],
        root_dir=tenant_dir,
        tenant=safe_tenant,
        extra_env={"MEMEX_SYNC_PULL_REPLICA": "1"},
    )
    if action == "embed":
        # Always run idempotent embed + push-vectors even if pull-replica returned 0 new rows,
        # so any previously interrupted embedding work finishes and publishes cleanly!
        embed = _run_memex(["index", "embed"], root_dir=tenant_dir, tenant=safe_tenant)
        published = _run_memex(
            ["sync", "push-vectors", "--json"],
            root_dir=tenant_dir,
            tenant=safe_tenant,
        )
        STATE_VOLUME.commit()
        return {"action": "embed", "pull": pull, "embed": embed, "vector_shard": published}
    if action == "dream":
        dream = _run_memex(["dream", "run"], root_dir=tenant_dir, tenant=safe_tenant)
        push = _run_memex(
            ["sync", "push", "--no-index", "--label", "modal-dream", "--json"],
            root_dir=tenant_dir,
            tenant=safe_tenant,
        )
        STATE_VOLUME.commit()
        return {"action": "dream", "pull": pull, "dream": dream, "push": push}
    raise ValueError(f"unknown replica job action: {action!r}")


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    timeout=60,
    schedule=modal.Period(minutes=15),
)
def compact_index_cron() -> dict:
    """Periodic 15-minute safety net for tiered compaction & retired-segment GC."""
    call = run_compact_job.spawn(force=False, tenant=None)
    return {"enqueued": True, "call_id": call.object_id}


@app.function(
    image=image,
    secrets=[MEMEX_SECRET],
    timeout=60,
    schedule=modal.Cron("0 4 * * *"),
)
def run_dream_cron() -> dict:
    """Nightly cross-machine `memex dream run` pass via the single-writer replica worker."""
    call = run_replica_job.spawn(action="dream", tenant=None)
    return {"enqueued": True, "call_id": call.object_id}


@app.function(image=image, secrets=[MEMEX_SECRET], timeout=30)
@modal.fastapi_endpoint(method="POST")
def compact_index(
    payload: dict,
    authorization: str | None = Header(default=None),
) -> JSONResponse:
    """Authenticated webhook triggered by Cloudflare DO; returns 202 immediately via `.spawn()`."""
    _verify_webhook_auth(authorization)
    tenant = _effective_tenant(payload.get("tenant"))
    call = run_compact_job.spawn(
        force=bool(payload.get("force", False)),
        tenant=tenant,
    )
    return JSONResponse({"enqueued": True, "call_id": call.object_id}, status_code=202)


@app.function(image=image, secrets=[MEMEX_SECRET], timeout=30)
@modal.fastapi_endpoint(method="POST")
def backfill_embeddings(
    payload: dict,
    authorization: str | None = Header(default=None),
) -> JSONResponse:
    """Authenticated webhook triggered by Cloudflare DO; returns 202 immediately via `.spawn()`."""
    _verify_webhook_auth(authorization)
    tenant = _effective_tenant(payload.get("tenant"))
    call = run_replica_job.spawn(action="embed", tenant=tenant)
    return JSONResponse({"enqueued": True, "call_id": call.object_id}, status_code=202)
