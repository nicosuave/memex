"""
Standalone scale-to-zero Modal deployment for Memex Sync Hub (`memex sync serve`).

Runs the EXACT same Rust `memex sync serve` binary as self-hosted deployments — full native
Tantivy search, SQLite catalog + record_log, content-addressed zstd chunks & vector shards,
revocable bearer tokens, native federation (`POST /v1/rpc`), and optional `--mirror s3://...` —
inside ONE single-writer scale-to-zero Modal container backed by Modal Volumes v2.

Zero Cloudflare dependency. Zero duplicate protocol.

Deploy:
    # 1. Create a Modal secret with your bootstrap admin token (and optional S3 mirror creds):
    modal secret create memex-hub \\
        MEMEX_HUB_BOOTSTRAP_TOKEN="mmx_$(openssl rand -hex 24)"

    # 2. Build or point to a Linux x86_64 `memex` binary and deploy:
    MEMEX_LINUX_BIN=./target/x86_64-unknown-linux-gnu/release/memex \\
        modal deploy deploy/modal/memex_hub.py

    # 3. Point any laptop or ephemeral sandbox at the deployed Modal URL:
    export MEMEX_SYNC_URL="https://<your-workspace>--memex-hub-memexhub-serve.modal.run"
    export MEMEX_SYNC_TOKEN="<your-token>"
    memex sync push
    memex search "connection pool deadlock"
"""

from __future__ import annotations

import os
import signal
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

import modal

app = modal.App("memex-hub")

_LOCAL_BIN = os.environ.get("MEMEX_LINUX_BIN")
_RELEASE_URL = os.environ.get("MEMEX_RELEASE_URL")

image = modal.Image.debian_slim(python_version="3.12").apt_install("ca-certificates", "curl", "tar")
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
        "Refusing to deploy memex_hub without a Linux `memex` binary: "
        "set MEMEX_LINUX_BIN=/path/to/linux-memex or MEMEX_RELEASE_URL=https://.../memex.tar.gz"
    )

HUB_SECRET = modal.Secret.from_name("memex-hub")
HUB_VOLUME = modal.Volume.from_name("memex-hub", create_if_missing=True, version=2)
STATE_DIR = "/data/memex"
HUB_PORT = 8080
VOLUME_COMMIT_INTERVAL_SECS = 10.0


def _build_serve_cmd(root_dir: str = STATE_DIR, port: int = HUB_PORT) -> list[str]:
    cmd = ["memex", "sync", "serve", "--listen", f"0.0.0.0:{port}", "--root", root_dir]
    mirror = os.environ.get("MEMEX_SYNC_MIRROR", "").strip()
    if mirror:
        cmd.extend(["--mirror", mirror])
    return cmd


def _wait_for_health(port: int = HUB_PORT, timeout_secs: float = 30.0) -> None:
    url = f"http://127.0.0.1:{port}/v1/health"
    deadline = time.monotonic() + timeout_secs
    last_err: Exception | None = None
    while time.monotonic() < deadline:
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

    proc: subprocess.Popen | None = None
    _stop_flusher: threading.Event | None = None
    _flusher_thread: threading.Thread | None = None

    @modal.enter()
    def start_hub(self) -> None:
        HUB_VOLUME.reload()
        Path(STATE_DIR).mkdir(parents=True, exist_ok=True)
        env = os.environ.copy()
        # Checkpoint SQLite WAL (`PRAGMA wal_checkpoint(TRUNCATE)`) after writes & on SIGTERM so
        # Modal Volume commits always capture clean, self-contained SQLite files.
        env["MEMEX_SYNC_VOLUME_SYNC"] = "1"
        self.proc = subprocess.Popen(_build_serve_cmd(STATE_DIR, HUB_PORT), env=env)
        _wait_for_health(HUB_PORT)

        self._stop_flusher = threading.Event()

        def _commit_loop() -> None:
            assert self._stop_flusher is not None
            while not self._stop_flusher.wait(VOLUME_COMMIT_INTERVAL_SECS):
                try:
                    HUB_VOLUME.commit()
                except Exception as exc:  # noqa: BLE001
                    print(f"memex-hub background volume commit failed: {exc}", flush=True)

        self._flusher_thread = threading.Thread(target=_commit_loop, daemon=True)
        self._flusher_thread.start()

    @modal.web_server(HUB_PORT, startup_timeout=60)
    def serve(self) -> None:
        # Process is already started and verified healthy in `@modal.enter()`.
        if self.proc is None or self.proc.poll() is not None:
            raise RuntimeError("memex sync serve exited before handling traffic")

    @modal.exit()
    def stop_hub(self) -> None:
        if self._stop_flusher is not None:
            self._stop_flusher.set()
        if self._flusher_thread is not None:
            self._flusher_thread.join(timeout=5.0)
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=20.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5.0)
        HUB_VOLUME.commit()
