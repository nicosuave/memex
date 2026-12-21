"""
Standalone scale-to-zero Modal deployment for Memex Sync Hub (`memex sync serve`).

Runs the EXACT same Rust `memex sync serve` binary as self-hosted deployments — full native
Tantivy search, SQLite catalog + record_log, content-addressed zstd chunks & vector shards,
revocable bearer tokens (`/v1/tokens`), native federation (`POST /v1/rpc`), and optional
`--mirror s3://...` — inside ONE single-writer scale-to-zero Modal container backed by
Modal Volumes v2 and an append-only `modal.Dict` epoch-slot writer lease.

Durability & fencing model:
- Exclusive single writer across restarts/deploys via BOTH `modal deploy --strategy recreate`
  AND immutable append-only epoch slots in `modal.Dict` (`slot:<e>` created strictly via
  atomic `put(..., skip_if_exists=True)` and never overwritten or deleted; per-epoch
  heartbeats `hb:<e>` and clean releases `released:<e>` prevent any delayed old container
  from overwriting or deleting a newer epoch's lease).
- Every durable Hub mutation (push, prune, vector shard registration, token create/revoke,
  startup/push-state recovery) commits SQLite, publishes projections, truncates ALL SQLite
  WALs (`hub.sqlite`, `analytics.sqlite`, `session-metadata.sqlite`) with verified
  `(busy == 0, log == 0)`, and invokes the container's loopback `/commit` hook which verifies
  the active epoch lease and synchronously completes `HUB_VOLUME.commit()` BEFORE advancing
  durable publication visibility or returning HTTP 200 to the client.
- Note: Modal Volumes v2 does not enforce storage-layer fencing tokens natively; always deploy
  with `--strategy recreate` and configure `--mirror s3://...` if you want an independent
  off-Modal backup.

Zero Cloudflare dependency. Zero duplicate protocol.

Deploy (ALWAYS use `--strategy recreate` so old containers stop before new ones start):
    # 1. Generate and save a bootstrap admin token, then create the Modal secret:
    export MEMEX_HUB_BOOTSTRAP_TOKEN="mmx_$(openssl rand -hex 24)"
    modal secret create memex-hub \\
        MEMEX_HUB_BOOTSTRAP_TOKEN="$MEMEX_HUB_BOOTSTRAP_TOKEN"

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

LEASE_TIP_KEY = "lease_tip_epoch"
LEASE_TTL_SECS = 30.0
LEASE_RENEW_INTERVAL_SECS = 6.0
WATCHDOG_POLL_SECS = 2.0
LEASE_SAFETY_MARGIN_SECS = 5.0
LEASE_RECLAIM_GRACE_SECS = 5.0
LEASE_ACQUIRE_TIMEOUT_SECS = 45.0
# Safely larger than Rust's 8s volume commit hook timeout while leaving headroom inside Modal's
# 30s `@modal.exit()` grace window for final volume commit and lease release.
SHUTDOWN_WAIT_SECS = 14.0


def _slot_key(epoch: int) -> str:
    return f"slot:{epoch}"


def _hb_key(epoch: int) -> str:
    return f"hb:{epoch}"


def _released_key(epoch: int) -> str:
    return f"released:{epoch}"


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


def _highest_allocated_epoch(lease_dict: Any) -> int:
    """Walk forward from the cached tip hint to find the exact highest immutable `slot:<e>`."""
    tip_raw = lease_dict.get(LEASE_TIP_KEY)
    epoch = int(tip_raw) if isinstance(tip_raw, int) and tip_raw > 0 else 0
    # If tip hint somehow jumped ahead of existing slots (or dict expired), scan down until found.
    while epoch > 0 and lease_dict.get(_slot_key(epoch)) is None:
        epoch -= 1
    while lease_dict.get(_slot_key(epoch + 1)) is not None:
        epoch += 1
    return epoch


def _acquire_writer_lease(
    lease_dict: Any,
    owner_id: str,
    ttl_secs: float = LEASE_TTL_SECS,
    timeout_secs: float = LEASE_ACQUIRE_TIMEOUT_SECS,
    poll_secs: float = 0.25,
    reclaim_grace_secs: float = LEASE_RECLAIM_GRACE_SECS,
) -> int:
    """Acquire an exclusive, strictly monotonic writer epoch using ONLY immutable `skip_if_exists` slots.

    Because `slot:<e>` is created atomically once and never overwritten or deleted, and heartbeats
    (`hb:<e>`) and releases (`released:<e>`) are isolated per epoch, a delayed old owner from
    epoch `e` can NEVER overwrite or delete a newer owner's `slot:<e+1>` or `hb:<e+1>`.
    """
    deadline = time.monotonic() + timeout_secs
    while time.monotonic() < deadline:
        cur_epoch = _highest_allocated_epoch(lease_dict)
        now = time.time()

        if cur_epoch > 0:
            slot_val = lease_dict.get(_slot_key(cur_epoch))
            if isinstance(slot_val, dict) and slot_val.get("owner") == owner_id:
                if _renew_writer_lease(lease_dict, owner_id, cur_epoch, ttl_secs=ttl_secs):
                    return cur_epoch

            released = lease_dict.get(_released_key(cur_epoch)) is not None
            if not released:
                hb_raw = lease_dict.get(_hb_key(cur_epoch))
                hb_expires = float(hb_raw) if isinstance(hb_raw, (int, float)) else 0.0
                # If an owner claimed `slot:<e>` and crashed before writing `hb:<e>`, allow
                # reclamation once `created_at + reclaim_grace_secs` passes (or immediately if
                # `hb_expires > 0` and expired past `reclaim_grace_secs`).
                if hb_expires > 0.0:
                    if hb_expires + reclaim_grace_secs > now:
                        time.sleep(poll_secs)
                        continue
                else:
                    created_at = (
                        float(slot_val.get("created_at", 0.0))
                        if isinstance(slot_val, dict)
                        else 0.0
                    )
                    if created_at + reclaim_grace_secs > now:
                        time.sleep(poll_secs)
                        continue

                # Re-verify expiry right before attempting atomic slot creation so a concurrent
                # renewal by `cur_epoch` is respected.
                hb_recheck = lease_dict.get(_hb_key(cur_epoch))
                if (
                    lease_dict.get(_released_key(cur_epoch)) is None
                    and isinstance(hb_recheck, (int, float))
                    and float(hb_recheck) + reclaim_grace_secs > time.time()
                ):
                    time.sleep(poll_secs)
                    continue

        next_epoch = cur_epoch + 1
        claimed = lease_dict.put(
            _slot_key(next_epoch),
            {"owner": owner_id, "epoch": next_epoch, "created_at": time.time()},
            skip_if_exists=True,
        )
        if claimed:
            # Publish our per-epoch heartbeat immediately, update the tip hint, and verify no
            # higher epoch superseded us while we wrote `hb:<next_epoch>`.
            lease_dict.put(_hb_key(next_epoch), time.time() + ttl_secs)
            try:
                cur_tip = lease_dict.get(LEASE_TIP_KEY)
                if not isinstance(cur_tip, int) or cur_tip < next_epoch:
                    lease_dict.put(LEASE_TIP_KEY, next_epoch)
            except Exception:  # noqa: BLE001
                pass
            if lease_dict.get(_slot_key(next_epoch + 1)) is None:
                return next_epoch

        time.sleep(poll_secs)

    raise RuntimeError(
        f"Timed out after {timeout_secs:.0f}s waiting for exclusive Modal writer lease "
        "(another MemexHub container still holds the lease; deploy with `--strategy recreate`)"
    )


def _check_writer_lease(
    lease_dict: Any,
    owner_id: str,
    epoch: int,
    min_remaining_secs: float = 0.0,
) -> bool:
    """Verify `(owner_id, epoch)` is still the highest un-released, unexpired epoch."""
    if lease_dict.get(_slot_key(epoch + 1)) is not None:
        return False
    if lease_dict.get(_released_key(epoch)) is not None:
        return False
    slot_val = lease_dict.get(_slot_key(epoch))
    if not isinstance(slot_val, dict) or slot_val.get("owner") != owner_id:
        return False
    hb_raw = lease_dict.get(_hb_key(epoch))
    if not isinstance(hb_raw, (int, float)):
        return False
    return float(hb_raw) > time.time() + min_remaining_secs


def _renew_writer_lease(
    lease_dict: Any,
    owner_id: str,
    epoch: int,
    ttl_secs: float = LEASE_TTL_SECS,
) -> bool:
    """Renew an owned, unexpired, non-superseded epoch lease without touching any other epoch."""
    if not _check_writer_lease(lease_dict, owner_id, epoch, min_remaining_secs=0.0):
        return False
    lease_dict.put(_hb_key(epoch), time.time() + ttl_secs)
    # Refresh the cached tip hint so long-lived containers (>7 days) do not lose `LEASE_TIP_KEY`
    # to Modal Dict TTL expiration while still holding `epoch`.
    try:
        cur_tip = lease_dict.get(LEASE_TIP_KEY)
        if not isinstance(cur_tip, int) or cur_tip <= epoch:
            lease_dict.put(LEASE_TIP_KEY, epoch)
    except Exception:  # noqa: BLE001
        pass
    # Re-verify no successor slot appeared during our heartbeat write!
    return (
        lease_dict.get(_slot_key(epoch + 1)) is None
        and lease_dict.get(_released_key(epoch)) is None
    )


def _release_writer_lease(lease_dict: Any, owner_id: str, epoch: int) -> None:
    """Mark ONLY our own immutable epoch `released:<epoch>` without touching any successor epoch."""
    try:
        slot_val = lease_dict.get(_slot_key(epoch))
        if isinstance(slot_val, dict) and slot_val.get("owner") == owner_id:
            lease_dict.put(_released_key(epoch), owner_id, skip_if_exists=True)
    except Exception as exc:  # noqa: BLE001
        print(f"memex-hub failed to release writer lease epoch {epoch}: {exc}", flush=True)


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
                    if not _check_writer_lease(
                        lease_dict,
                        owner_id,
                        epoch,
                        min_remaining_secs=LEASE_SAFETY_MARGIN_SECS,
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
                last_good = time.monotonic()
                next_renew = last_good + LEASE_RENEW_INTERVAL_SECS
                while not self._stop_heartbeat.wait(WATCHDOG_POLL_SECS):
                    # Watchdog: if the Rust `memex sync serve` child exits unexpectedly while the
                    # container is supposed to be serving, release the writer lease and exit the
                    # container so Modal immediately recycles `max_containers=1` instead of
                    # stranding a dead container with an active heartbeat!
                    if self.proc is not None:
                        rc = self.proc.poll()
                        if rc is not None:
                            print(
                                f"memex-hub child process exited unexpectedly (code {rc}); "
                                "releasing lease and terminating container for restart",
                                flush=True,
                            )
                            _release_writer_lease(HUB_LEASE_DICT, self._owner_id, self._lease_epoch)
                            os._exit(1)

                    now_mono = time.monotonic()
                    if now_mono < next_renew:
                        continue
                    next_renew = now_mono + LEASE_RENEW_INTERVAL_SECS
                    # Heartbeat renewal is decoupled from `_commit_lock` so a slow volume commit
                    # can NEVER starve lease renewal.
                    try:
                        ok = _renew_writer_lease(
                            HUB_LEASE_DICT, self._owner_id, self._lease_epoch
                        )
                        if not ok:
                            print("memex-hub lost writer lease; terminating Hub", flush=True)
                            self._on_lease_lost()
                            os._exit(1)
                        last_good = time.monotonic()
                    except Exception as exc:  # noqa: BLE001
                        print(f"memex-hub lease renewal error: {exc}", flush=True)
                        if time.monotonic() - last_good >= (
                            LEASE_TTL_SECS - LEASE_SAFETY_MARGIN_SECS
                        ):
                            print(
                                "memex-hub lease renewal failed past safety margin; terminating Hub",
                                flush=True,
                            )
                            self._on_lease_lost()
                            os._exit(1)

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
                    try:
                        self.proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        print("memex-hub: killed process did not reap within 2s", flush=True)
            clean_exit = self.proc.returncode == 0

        if (
            clean_exit
            and self._owner_id is not None
            and self._lease_epoch is not None
            and self._commit_lock is not None
            and (self._lease_lost is None or not self._lease_lost.is_set())
        ):
            if self._commit_lock.acquire(timeout=4.0):
                try:
                    if _renew_writer_lease(HUB_LEASE_DICT, self._owner_id, self._lease_epoch):
                        try:
                            HUB_VOLUME.commit()
                        except Exception as exc:  # noqa: BLE001
                            print(f"memex-hub final volume commit failed: {exc}", flush=True)
                finally:
                    self._commit_lock.release()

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
