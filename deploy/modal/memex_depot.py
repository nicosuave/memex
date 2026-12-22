"""Host a Memex depot on Modal: the self-hosted server over a Volume.

    modal secret create memex-depot MEMEX_DEPOT_SECRET=$(openssl rand -hex 32)
    modal deploy deploy/modal/memex_depot.py
"""

import os
import subprocess

# Workspaces that default to an older image builder are refused by current clients.
os.environ.setdefault("MODAL_IMAGE_BUILDER_VERSION", "2025.06")

import modal  # noqa: E402

MEMEX_VERSION = os.environ.get("MEMEX_VERSION", "0.42.0")
DATA = "/data"
PORT = 4711

app = modal.App("memex-depot")
# Version 2 Volumes support hard links and persist on `sync`, both of which the server uses.
volume = modal.Volume.from_name("memex-depot", create_if_missing=True, version=2)
release = (
    "https://github.com/nicosuave/memex/releases/download/"
    f"v{MEMEX_VERSION}/memex-{MEMEX_VERSION}-linux-x86_64.tar.gz"
)
# The release is built on Ubuntu 24.04, and Modal's own Debian image has an older glibc.
image = (
    modal.Image.from_registry("python:3.12-slim-trixie")
    .apt_install("curl", "ca-certificates", "libssl3t64", "libstdc++6")
    .run_commands(f"curl -fsSL {release} | tar -xz -C /usr/local/bin memex", "memex --version")
)


# One container, because containers see each other's Volume writes only after a reload.
@app.function(
    image=image,
    volumes={DATA: volume},
    secrets=[modal.Secret.from_name("memex-depot", required_keys=["MEMEX_DEPOT_SECRET"])],
    max_containers=1,
    scaledown_window=300,
    timeout=3600,
)
@modal.concurrent(max_inputs=100)
@modal.web_server(PORT, startup_timeout=60)
def depot():
    subprocess.Popen(
        ["memex", "sync", "serve", "--data", DATA, "--listen", f"0.0.0.0:{PORT}"]
        + ["--persist-command", f"sync {DATA}"]
    )
