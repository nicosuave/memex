"""
Standalone scale-to-zero Modal deployment for Memex Sync Hub (`memex sync serve`).

Runs the EXACT same Rust `memex sync serve` binary as self-hosted deployments — full native
Tantivy search, SQLite catalog + record_log, content-addressed zstd chunks & vector shards,
revocable bearer tokens (`/v1/tokens`), native federation (`POST /v1/rpc`), and optional
`--mirror s3://...` — inside ONE single-writer scale-to-zero Modal container backed by
Modal Volumes v2 and an atomic `modal.Dict` writer lease.

Durability model:
- Exclusive single writer enforced by BOTH `modal deploy --strategy recreate` AND an atomic
  `modal.Dict` distributed writer lease (`skip_if_exists=True`, epoch-fenced reclamation,
  pre-commit lease verification).
- Every durable Hub mutation (push, prune, vector shard registration, token create/revoke,
  startup/push-state recovery) commits SQLite, publishes projections, truncates ALL SQLite
  WALs (`hub.sqlite`, `analytics.sqlite`, `session-metadata.sqlite`) with verified
  `(busy == 0, log == 0)`, and invokes the container's loopback `/commit` hook which verifies
  the active writer lease and synchronously completes `HUB_VOLUME.commit()` BEFORE returning
  HTTP 200 to the client.
- No blind background `HUB_VOLUME.commit()` thread racing with live writes, and no
  SIGKILL-then-commit on shutdown.

Zero Cloudflare dependency. Zero duplicate protocol.

Deploy (ALWAYS use `--strategy recreate` so old containers stop before new ones start):
    # 1. Create a Modal secret with your bootstrap admin token (and optional S3 mirror creds):
    modal secret create memex-hub \\
        MEMEX_HUB_BOOTSTRAP_TOKEN="mmx_$(openssl rand -hex 24)"

    # 2. Build or point to a Linux x86_64 `memex` binary and deploy with recreate strategy:
    MEMEX_LINUX_BIN=./target/x86_64-unknown-linux-gnu/release/memex \\
        modal deploy --strategy recreate deploy/modal/memex_hub.py

    # 3. Mint scoped sandbox/read tokens over HTTPS using the bootstrap admin token:
    curl -fsS -X POST "https://<your-workspace>--memex-hub-memexhub-serve.modal.run/v1/tokens" \\
        -H "Authorization: Bearer $MEMEX_HUB_BOOTSTRAP_TOKEN" \\
        -H "Content-Type: application/json" \\
        -d '{"name":"laptop","role":"sandbox"}'

    # 4. Point any laptop or ephemeral sandbox at the deployed Modal URL:
    export MEMEX_SYNC_URL="https://<your-workspace>--memex-hub-memexhub-serve.modal.run"
    export MEMEX_SYNC_TOKEN="<scoped-token>"
    memex sync push
    memex search "connection pool deadlock"
"""

from __future__ import annotations

import hmac
import json
import os
import secrets
import signal
import subprocess
import threading
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import modal

app = modal.App("memex-hub")

_LOCAL_BIN = os.environ.get("MEMEX_LINUX_BIN")
_RELEASE_URL = os.environ.get("MEMEX_RELEASE_URL")
_RELEASE_SHA256 = os.environ.get("MEMEX_RELEASE_SHA256", "").strip()

image = modal.Image.debian_slim(python_version="3.12").apt_install("ca-certificates", "curl", "tar")
if _LOCAL_BIN and Path(_LOCAL_BIN).is_file():
    image = image.add_local_file(_LOCAL_BIN, "/usr/local/bin/memex", copy=True).run_commands(
        "chmod +x /usr/local/bin/memex && memex --version && memex sync serve --help >/dev/null"
    )
elif _RELEASE_URL:
    verify_cmd = (
        f"echo '{_RELEASE_SHA256}  /tmp/memex.tar.gz' | sha256sum -c - && "
        if _RELEASE_SHA256
        else ""
    )
    image = image.run_commands(
        f"curl -fsSL '{_RELEASE_URL}' -o /tmp/memex.tar.gz && "
        f"{verify_cmd}"
        "tar -xzf /tmp/memex.tar.gz -C /usr/local/bin && rm -f /tmp/memex.tar.gz && "
        "chmod +x /usr/local/bin/memex && memex --version && memex sync serve --help >/dev/null"
    )
elif modal.is_local():
    raise RuntimeError(
        "Refusing to deploy memex_hub without a Linux `memex` binary: "
        "set MEMEX_LINUX_BIN=/path/to/linux-memex or MEMEX_RELEASE_URL=https://.../memex.tar.gz"
    )

HUB_SECRET = modal.Secret.from_name("memex-hub", required_keys=["MEMEX_HUB_BOOTSTRAP_TOKEN"])
HUB_VOLUME = modal.Volume.from_name("memex-hub", create_if_missing=True, version=2)
HUB_LEASE_DICT = modal.Dict.from_name("memex-hub-lease", create_if_missing=True)

STATE_DIR = "/data/memex"
HUB_PORT = 8080
HEALTH_TIMEOUT_SECS = 55.0

LEASE_KEY = "writer_lease"
LEASE_TTL_SECS = 30.0
LEASE_RENEW_INTERVAL_SECS = 8.0
LEASE_ACQUIRE_TIMEOUT_SECS = 45.0
SHUTDOWN_WAIT_SECS = 12.0


def _build_serve_cmd(root_dir: str = STATE_DIR, port: int = HUB_PORT) -> list[str]:
    cmd = ["memex", "sync", "serve", "--listen", f"0.0.0.0:{port}", "--root", root_dir]
    mirror = os.environ.get("MEMEX_SYNC_MIRROR", "").strip()
    if mirror:
        cmd.extend(["--mirror", mirror])
    return cmd


def _require_bootstrap_token(env: dict[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    token = source.get("MEMEX_HUB_BOOTSTRAP_TOKEN", "").strip()
    if not token:
        raise RuntimeError(
            "MEMEX_HUB_BOOTSTRAP_TOKEN is missing or blank in the `memex-hub` Modal secret"
        )
    return token


def _acquire_writer_lease(
    lease_dict: Any,
    owner_id: str,
    ttl_secs: float = LEASE_TTL_SECS,
    timeout_secs: float = LEASE_ACQUIRE_TIMEOUT_SECS,
    poll_secs: float = 0.25,
) -> int:
    """Acquire an exclusive, epoch-fenced writer lease in `modal.Dict`."""
    deadline = time.monotonic() + timeout_secs
    while time.monotonic() < deadline:
        now = time.time()
        initial = {"owner": owner_id, "epoch": 1, "expires_at": now + ttl_secs}
        if lease_dict.put(LEASE_KEY, initial, skip_if_exists=True):
            return 1

        existing = lease_dict.get(LEASE_KEY)
        if existing is None:
            continue
        if isinstance(existing, dict) and existing.get("owner") == owner_id:
            epoch = int(existing.get("epoch", 1))
            if _renew_writer_lease(lease_dict, owner_id, epoch, ttl_secs=ttl_secs):
                return epoch

        expires_at = float(existing.get("expires_at", 0.0)) if isinstance(existing, dict) else 0.0
        if expires_at <= now:
            old_epoch = int(existing.get("epoch", 0)) if isinstance(existing, dict) else 0
            old_owner = str(existing.get("owner", "")) if isinstance(existing, dict) else ""
            claim_key = f"reclaim:{old_epoch}:{old_owner}"
            if lease_dict.put(claim_key, owner_id, skip_if_exists=True):
                try:
                    cur = lease_dict.get(LEASE_KEY)
                    if cur is None or (
                        isinstance(cur, dict)
                        and cur.get("owner") == old_owner
                        and int(cur.get("epoch", 0)) == old_epoch
                    ):
                        new_epoch = old_epoch + 1
                        lease_dict.put(
                            LEASE_KEY,
                            {
                                "owner": owner_id,
                                "epoch": new_epoch,
                                "expires_at": time.time() + ttl_secs,
                            },
                        )
                        verify = lease_dict.get(LEASE_KEY)
                        if (
                            isinstance(verify, dict)
                            and verify.get("owner") == owner_id
                            and int(verify.get("epoch", -1)) == new_epoch
                        ):
                            return new_epoch
                finally:
                    try:
                        lease_dict.pop(claim_key, None)
                    except Exception:  # noqa: BLE001
                        pass

        time.sleep(poll_secs)

    raise RuntimeError(
        f"Timed out after {timeout_secs:.0f}s waiting for exclusive Modal writer lease "
        "(another MemexHub container still holds the lease; deploy with `--strategy recreate`)"
    )


def _renew_writer_lease(
    lease_dict: Any,
    owner_id: str,
    epoch: int,
    ttl_secs: float = LEASE_TTL_SECS,
) -> bool:
    """Renew an owned, unexpired writer lease; returns False if ownership was lost or expired."""
    cur = lease_dict.get(LEASE_KEY)
    if (
        not isinstance(cur, dict)
        or cur.get("owner") != owner_id
        or int(cur.get("epoch", -1)) != epoch
    ):
        return False
    if float(cur.get("expires_at", 0.0)) <= time.time():
        return False
    lease_dict.put(
        LEASE_KEY,
        {"owner": owner_id, "epoch": epoch, "expires_at": time.time() + ttl_secs},
    )
    after = lease_dict.get(LEASE_KEY)
    return (
        isinstance(after, dict)
        and after.get("owner") == owner_id
        and int(after.get("epoch", -1)) == epoch
    )


def _release_writer_lease(lease_dict: Any, owner_id: str, epoch: int) -> None:
    """Release the writer lease if and only if we still own the exact `(owner_id, epoch)`."""
    try:
        cur = lease_dict.get(LEASE_KEY)
        if (
            isinstance(cur, dict)
            and cur.get("owner") == owner_id
            and int(cur.get("epoch", -1)) == epoch
        ):
            lease_dict.pop(LEASE_KEY, None)
    except Exception as exc:  # noqa: BLE001
        print(f"memex-hub failed to release writer lease cleanly: {exc}", flush=True)


def _start_commit_hook_server(
    volume: Any,
    lease_dict: Any,
    owner_id: str,
    epoch: int,
    secret: str,
    commit_lock: threading.Lock,
    on_lease_lost: Any,
) -> tuple[ThreadingHTTPServer, threading.Thread, str]:
    """Start a localhost-only synchronous volume commit endpoint called by Rust before HTTP 200."""

    class _CommitHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            # Silence routine per-request access logs on loopback.
            return

        def _send_json(self, code: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/commit":
                self._send_json(404, {"error": "not found"})
                return
            auth = self.headers.get("Authorization", "")
            expected = f"Bearer {secret}"
            if not hmac.compare_digest(auth.encode("utf-8"), expected.encode("utf-8")):
                self._send_json(401, {"error": "unauthorized"})
                return

            with commit_lock:
                try:
                    if not _renew_writer_lease(lease_dict, owner_id, epoch):
                        on_lease_lost()
                        self._send_json(503, {"error": "modal writer lease lost before commit"})
                        return
                    volume.commit()
                    cur = lease_dict.get(LEASE_KEY)
                    if (
                        not isinstance(cur, dict)
                        or cur.get("owner") != owner_id
                        or int(cur.get("epoch", -1)) != epoch
                        or float(cur.get("expires_at", 0.0)) <= time.time()
                    ):
                        on_lease_lost()
                        self._send_json(503, {"error": "modal writer lease lost during commit"})
                        return
                except Exception as exc:  # noqa: BLE001
                    self._send_json(500, {"error": f"volume commit failed: {exc}"})
                    return

            self._send_json(200, {"ok": True, "epoch": epoch})

    server = ThreadingHTTPServer(("127.0.0.1", 0), _CommitHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://127.0.0.1:{port}/commit"


def _wait_for_health(
    proc: subprocess.Popen[Any],
    port: int = HUB_PORT,
    timeout_secs: float = HEALTH_TIMEOUT_SECS,
) -> None:
    url = f"http://127.0.0.1:{port}/v1/health"
    deadline = time.monotonic() + timeout_secs
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            raise RuntimeError(f"memex sync serve exited prematurely with code {rc}")
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(0.1)
    raise RuntimeError(f"memex sync serve failed to become healthy on port {port}: {last_err}")


@app.cls(
    image=image,
    secrets=[HUB_SECRET],
    volumes={STATE_DIR: HUB_VOLUME},
    max_containers=1,
    scaledown_window=300,
    cpu=2.0,
    memory=4096,
)
@modal.concurrent(max_inputs=100)
class MemexHub:
    """Single-writer scale-to-zero `memex sync serve` container backed by Modal Volumes v2."""

    proc: subprocess.Popen[Any] | None = None
    _owner_id: str | None = None
    _lease_epoch: int | None = None
    _commit_lock: threading.Lock | None = None
    _commit_server: ThreadingHTTPServer | None = None
    _commit_thread: threading.Thread | None = None
    _stop_heartbeat: threading.Event | None = None
    _heartbeat_thread: threading.Thread | None = None
    _lease_lost: threading.Event | None = None

    def _on_lease_lost(self) -> None:
        if self._lease_lost is not None:
            self._lease_lost.set()
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.send_signal(signal.SIGTERM)
            except Exception:  # noqa: BLE001
                pass

    @modal.enter()
    def start_hub(self) -> None:
        _require_bootstrap_token()
        self._owner_id = f"{os.environ.get('MODAL_TASK_ID', 'local')}-{uuid.uuid4().hex[:12]}"
        self._commit_lock = threading.Lock()
        self._lease_lost = threading.Event()
        self._lease_epoch = _acquire_writer_lease(HUB_LEASE_DICT, self._owner_id)

        try:
            HUB_VOLUME.reload()
            Path(STATE_DIR).mkdir(parents=True, exist_ok=True)

            commit_secret = secrets.token_hex(24)
            (
                self._commit_server,
                self._commit_thread,
                commit_url,
            ) = _start_commit_hook_server(
                HUB_VOLUME,
                HUB_LEASE_DICT,
                self._owner_id,
                self._lease_epoch,
                commit_secret,
                self._commit_lock,
                self._on_lease_lost,
            )

            self._stop_heartbeat = threading.Event()

            def _heartbeat_loop() -> None:
                assert self._stop_heartbeat is not None
                assert self._owner_id is not None
                assert self._lease_epoch is not None
                assert self._commit_lock is not None
                while not self._stop_heartbeat.wait(LEASE_RENEW_INTERVAL_SECS):
                    try:
                        with self._commit_lock:
                            ok = _renew_writer_lease(
                                HUB_LEASE_DICT, self._owner_id, self._lease_epoch
                            )
                        if not ok:
                            print("memex-hub lost writer lease; terminating Hub", flush=True)
                            self._on_lease_lost()
                            return
                    except Exception as exc:  # noqa: BLE001
                        print(f"memex-hub lease renewal error: {exc}", flush=True)

            self._heartbeat_thread = threading.Thread(target=_heartbeat_loop, daemon=True)
            self._heartbeat_thread.start()

            env = os.environ.copy()
            env["MEMEX_SYNC_VOLUME_SYNC"] = "1"
            env["MEMEX_HUB_VOLUME_COMMIT_URL"] = commit_url
            env["MEMEX_HUB_VOLUME_COMMIT_SECRET"] = commit_secret

            self.proc = subprocess.Popen(_build_serve_cmd(STATE_DIR, HUB_PORT), env=env)
            _wait_for_health(self.proc, HUB_PORT, timeout_secs=HEALTH_TIMEOUT_SECS)
        except Exception:
            self.stop_hub()
            raise

    @modal.web_server(HUB_PORT, startup_timeout=60)
    def serve(self) -> None:
        if self._lease_lost is not None and self._lease_lost.is_set():
            raise RuntimeError("memex-hub writer lease lost")
        if self.proc is None or self.proc.poll() is not None:
            raise RuntimeError("memex sync serve exited before handling traffic")

    @modal.exit()
    def stop_hub(self) -> None:
        if self._stop_heartbeat is not None:
            self._stop_heartbeat.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=2.0)

        clean_exit = False
        if self.proc is not None:
            if self.proc.poll() is None:
                try:
                    self.proc.send_signal(signal.SIGTERM)
                    self.proc.wait(timeout=SHUTDOWN_WAIT_SECS)
                except subprocess.TimeoutExpired:
                    print(
                        "memex-hub: Rust process did not exit within shutdown budget; "
                        "killing without committing potentially partial volume state",
                        flush=True,
                    )
                    self.proc.kill()
                    self.proc.wait(timeout=3.0)
            clean_exit = self.proc.returncode == 0

        if (
            clean_exit
            and self._owner_id is not None
            and self._lease_epoch is not None
            and self._commit_lock is not None
            and (self._lease_lost is None or not self._lease_lost.is_set())
        ):
            with self._commit_lock:
                if _renew_writer_lease(HUB_LEASE_DICT, self._owner_id, self._lease_epoch):
                    try:
                        HUB_VOLUME.commit()
                    except Exception as exc:  # noqa: BLE001
                        print(f"memex-hub final volume commit failed: {exc}", flush=True)

        if self._commit_server is not None:
            try:
                self._commit_server.shutdown()
                self._commit_server.server_close()
            except Exception:  # noqa: BLE001
                pass
        if self._commit_thread is not None:
            self._commit_thread.join(timeout=2.0)

        if self._owner_id is not None and self._lease_epoch is not None:
            _release_writer_lease(HUB_LEASE_DICT, self._owner_id, self._lease_epoch)
            self._lease_epoch = None
