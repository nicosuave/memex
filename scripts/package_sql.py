#!/usr/bin/env python3
"""Build and smoke-test a Memex SQL release archive on its target platform."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import zipfile

DUCKDB_VERSION = "2.0.1"
DUCKDB_RELEASE = f"https://github.com/duckdb/duckdb/releases/download/v{DUCKDB_VERSION}"
DUCKDB_LICENSE = f"https://raw.githubusercontent.com/duckdb/duckdb/v{DUCKDB_VERSION}/LICENSE"
LICENSE_SHA256 = "075c33400ffcb0c586dd106a029d3e733e9da3693f8fcb9cebfc651c8a2f14e3"
LIBRARIES = {
    "macos-arm64": (
        "osx-arm64",
        "libduckdb.dylib",
        "d71e4800350f1135bc3f80a2e5cbcc01e199ca03759edf5a376db308b514b341",
    ),
    "linux-x86_64": (
        "linux-amd64",
        "libduckdb.so",
        "e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e",
    ),
    "linux-arm64": (
        "linux-arm64",
        "libduckdb.so",
        "811e8b4d0226f5e531f583aadc798070ffb33b350e3823be563a2ebeb2c68593",
    ),
    "windows-x86_64": (
        "windows-amd64",
        "duckdb.dll",
        "d51f23831423b82418ee1d5bae324484f9fbe4a2c2424fa5b6be3392453c62ce",
    ),
}


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def dependency(directory, cache, name, url, expected_sha256):
    path = (cache or directory) / name
    if cache is None:
        subprocess.run(
            ["curl", "--fail", "--silent", "--show-error", "--location",
             "--retry", "3", "--output", str(path), url],
            check=True,
        )
    if sha256(path) != expected_sha256:
        raise ValueError(f"SHA-256 mismatch for {name}")
    return path


def copy_tar_member(archive, destination):
    with tarfile.open(archive, "r:gz") as source:
        member = source.getmember(destination.name)
        if not member.isfile():
            raise ValueError(f"Expected a regular file in {archive}: {member.name}")
        with source.extractfile(member) as body, destination.open("wb") as target:
            shutil.copyfileobj(body, target)


def stage_binary(source, destination):
    if source.name.endswith(".tar.gz"):
        copy_tar_member(source, destination)
    elif source.suffix == ".zip":
        with zipfile.ZipFile(source) as archive:
            with archive.open(destination.name) as body, destination.open("wb") as target:
                shutil.copyfileobj(body, target)
    else:
        shutil.copyfile(source, destination)
    destination.chmod(0o755)


def smoke_test(archive, directory, executable):
    unpacked = directory / "unpacked"
    # The archive came from our own staging directory.
    shutil.unpack_archive(archive, unpacked)
    binary = unpacked / executable
    env = os.environ.copy()
    env.pop("MEMEX_DUCKDB_LIBRARY", None)
    index_root = directory / "memex-root"
    transcripts = directory / "claude" / "project"
    transcripts.mkdir(parents=True)
    with (transcripts / "bundle-smoke.jsonl").open("w", encoding="utf-8") as transcript:
        for number, text in enumerate(["an ORCHID", "orc rch chi hid", "unrelated"], 1):
            transcript.write(json.dumps({
                "type": "user",
                "sessionId": "bundle-smoke",
                "uuid": f"bundle-{number}",
                "timestamp": f"2026-01-01T00:00:0{number}Z",
                "message": {"role": "user", "content": text},
            }) + "\n")

    def memex(*args):
        return subprocess.run(
            [str(binary), "--non-interactive", "--no-update-check", *args],
            cwd=directory,
            env=env,
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        ).stdout

    memex("index", "--root", str(index_root), "--only-source", "claude",
          "--claude-path", str(transcripts.parent), "--no-embeddings")
    memex("index", "trigrams", "--root", str(index_root), "--threads", "2")
    # The aggregate rewrite requires count-only projections, so check version
    # separately and use the same query shape as the documented fast path.
    command = ("sql", "--root", str(index_root))
    version = json.loads(memex(*command, "select version() as version"))
    expected = {"events": 3, "hits": 1}
    count_sql = "select count(*) as events, count(*) filter (where contains(lower(text), 'orchid')) as hits from memex.events"
    for flags in [(), ("--no-pushdown",)]:
        if json.loads(memex(*command, *flags, count_sql)) != expected:
            raise ValueError("Unexpected SQL bundle count")
    if version != {"version": f"v{DUCKDB_VERSION}"}:
        raise ValueError(f"Unexpected DuckDB version: {version}")
    plan = json.loads(memex(
        *command, "explain analyze select count(*) from memex.events where contains(lower(text), 'orchid')"
    ))
    if "2 rows" not in plan["explain_value"]:
        raise ValueError("Expected two trigram candidates in the packaged DuckDB plan")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("platform", choices=LIBRARIES)
    parser.add_argument("memex", type=Path, help="Memex executable or standard release archive")
    parser.add_argument("output", type=Path, help="Destination archive")
    parser.add_argument("--duckdb-dir", type=Path, help="Reuse downloaded DuckDB files after verifying their digests")
    args = parser.parse_args()
    upstream, library, digest = LIBRARIES[args.platform]
    windows = args.platform.startswith("windows-")
    executable = "memex.exe" if windows else "memex"
    suffix = ".zip" if windows else ".tar.gz"
    output = args.output.resolve()
    if not output.name.endswith(suffix):
        parser.error(f"{args.platform} bundles must use {suffix}")

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".memex-sql-", dir=output.parent) as scratch:
        directory = Path(scratch)
        stage = directory / "stage"
        libraries = stage / "lib"
        libraries.mkdir(parents=True)
        stage_binary(args.memex, stage / executable)
        upstream_archive = f"duckdb-shared-libs-{upstream}.tar.gz"
        duckdb = dependency(directory, args.duckdb_dir, upstream_archive,
                            f"{DUCKDB_RELEASE}/{upstream_archive}", digest)
        copy_tar_member(duckdb, libraries / library)
        license_file = dependency(directory, args.duckdb_dir, "DuckDB-LICENSE", DUCKDB_LICENSE, LICENSE_SHA256)
        shutil.copyfile(license_file, libraries / "DuckDB-LICENSE")
        shutil.copyfile(Path(__file__).resolve().parent.parent / "LICENSE", stage / "LICENSE")

        archive = directory / output.name
        members = [executable, "LICENSE", f"lib/{library}", "lib/DuckDB-LICENSE"]
        if windows:
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
                for name in members:
                    bundle.write(stage / name, name)
        else:
            with tarfile.open(archive, "w:gz") as bundle:
                for name in members:
                    bundle.add(stage / name, arcname=name)
        smoke_test(archive, directory, executable)

        checksum = directory / f"{output.name}.sha256"
        checksum.write_text(f"{sha256(archive)}  {output.name}\n", encoding="ascii", newline="\n")
        archive.replace(output)
        checksum.replace(output.with_name(checksum.name))
        print(f"Verified {output}")


if __name__ == "__main__":
    main()
