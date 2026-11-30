"""Replay the normal CLI with the same cutoffs, grouping and original query wordings."""

import argparse
import json
import subprocess
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scratch", type=Path)
    parser.add_argument("memex", type=Path)
    args = parser.parse_args()
    with (args.scratch / "native.jsonl").open("w", buffering=1) as f:
        for case in json.loads((args.scratch / "cases.json").read_text()):
            cmd = [
                str(args.memex),
                "--no-update-check",
                "search",
                "--root",
                str(args.scratch / "db"),
                "--machine",
                "local",
                "--mode",
                "lexical",
                "--origin",
                "regular",
                "--format",
                "json",
                "--fields",
                "doc_id,score",
                "--until",
                str(case["cut"]),
                "--limit",
                str(case["limit"]),
            ]
            if case["unique"]:
                cmd.append("--unique-session")
            for q in case["views"][1:]:
                cmd.extend(["--query", q])
            rows = json.loads(
                subprocess.check_output(
                    cmd + ["--", case["views"][0]], stderr=subprocess.PIPE
                )
            )
            f.write(
                json.dumps([case["id"], [(z["doc_id"], z["score"]) for z in rows]])
                + "\n"
            )


if __name__ == "__main__":
    main()
