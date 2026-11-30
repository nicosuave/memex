# /// script
# dependencies = ["json5"]
# ///
"""Select historical and organic cases without inspecting rankings or grades."""

import argparse
import hashlib
import json
import re
import sqlite3
from datetime import datetime
from pathlib import Path

import json5


def digest(value):
    return hashlib.sha256(value.encode()).digest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("scratch", type=Path)
    parser.add_argument(
        "--replicate",
        type=Path,
        help="Draw another set of alternate calls excluding these prior cases",
    )
    args = parser.parse_args()
    read = lambda p: json.loads(p.read_text())
    seen = set()
    sessions = set()
    cases = []
    for p in sorted((args.cases / "pool").glob("*.json")):
        case = read(p)
        seen.update(s.casefold() for s in [case["query"], *case["alts"]])
        cases.append(
            {
                "id": case["id"],
                "views": [case["query"]],
                "cut": case["until_ms"],
                "limit": 20,
                "unique": False,
            }
        )
    for row in map(json.loads, (args.cases / "queries.jsonl").open()):
        if row.get("origin"):
            sessions.add(row["origin"]["session_id"])
    mined = read(args.cases / "mined_agent.json")
    recent = sorted(
        mined, key=lambda x: digest("quality-fresh-v1" + x["origin"]["record_id"])
    )
    # Exclude the previous deterministic sample and draw other short CLI searches.
    recent_count = 0
    for row in recent:
        q = row["query"].strip()
        if (
            row["root_session_id"] in sessions
            or q.casefold() in seen
            or not 7 <= len(q) <= 300
        ):
            continue
        if len(re.findall(r"[A-Za-z0-9]{2,}", q)) < 2 or re.search(
            r"[|{}]|eyJ[A-Za-z0-9_-]{15}|/Users/|^use memex[.!]?$", q, re.IGNORECASE
        ):
            continue
        seen.add(q.casefold())
        sessions.add(row["root_session_id"])
        # The original sample was the first 16 eligible cases.
        recent_count += 1
        if recent_count == 16:
            break
    for row in sorted(
        mined, key=lambda x: digest("lexical-coverage-v1" + x["origin"]["record_id"])
    ):
        q = row["query"].strip()
        if (
            row["root_session_id"] in sessions
            or q.casefold() in seen
            or not 1 <= len(q.split()) <= 4
        ):
            continue
        if not 4 <= len(q) <= 110 or re.search(
            r"(?i)passw|credential|api.key|secret|keychain|[|{}]|/Users/|\$\(", q
        ):
            continue
        n = sum(x["id"].startswith("new-cli") for x in cases)
        cases.append(
            {
                "id": f"new-cli-{n:02}",
                "views": [q],
                "cut": row["until_ms"] - 1,
                "asked_at": int(
                    1000 * datetime.fromisoformat(row["origin"]["ts"]).timestamp()
                ),
                "origin": row["origin"]["session_id"],
                "project": row["origin"]["project"],
                "limit": 20,
                "unique": False,
            }
        )
        seen.add(q.casefold())
        sessions.add(row["root_session_id"])
        if n == 15:
            break
    if args.replicate:
        for previous in read(args.replicate):
            sessions.add(previous.get("origin"))
            seen.update(q.casefold() for q in previous["views"])
        cases.clear()
    candidates = []
    for session, ts, doc, proj, tool, text in map(
        json.loads, (args.scratch / "calls.jsonl").open()
    ):
        if tool == "exec":
            objects = []
            for match in re.finditer(
                r"\b(?:tools\.)?(?:mcp__\w*memex(?:__|_)search|mcp__memex__search)\s*\(\s*(\{)",
                text,
            ):
                start = match.start(1)
                end = text.find("}", start)
                try:
                    objects.append(json5.loads(text[start : end + 1]))
                except ValueError:
                    pass
        elif tool and tool.endswith(("__memex_search", "__memex__search")):
            try:
                objects = [json.loads(text)]
            except ValueError:
                continue
        else:
            continue
        for obj in objects:
            q = obj.get("query")
            alts = obj.get("additional_queries")
            if (
                not isinstance(q, str)
                or not alts
                or not all(isinstance(a, str) for a in alts)
            ):
                continue
            if any(
                obj.get(k)
                for k in (
                    "project",
                    "source",
                    "role",
                    "session",
                    "since",
                    "until",
                    "tags",
                    "cwd",
                    "tool",
                    "min_score",
                    "top_n_per_session",
                    "recency_weight",
                )
            ):
                continue
            if (
                obj.get("sort", "score") != "score"
                or obj.get("mode", "lexical") != "lexical"
                or obj.get("origin", "regular") != "regular"
            ):
                continue
            if any(m != "local" for m in obj.get("machines") or []):
                continue
            if proj == "memex" or re.search(
                r"(?i)passw|credential|secret|api.key|keychain",
                q + " " + " ".join(alts),
            ):
                continue
            candidates.append((session, ts, proj, q, alts, obj))
    analytics = sqlite3.connect(
        f"file:{args.scratch}/db/state/analytics.sqlite?mode=ro", uri=True
    )
    for session, ts, proj, q, alts, obj in sorted(
        candidates, key=lambda r: digest("lexical-coverage-alt-v1" + r[0] + str(r[1]))
    ):
        if args.replicate and any(a.casefold() in seen for a in alts):
            continue
        if session in sessions or q.casefold() in seen or len(q) > 140:
            continue
        n = sum(x["id"].startswith("call-mcp") for x in cases)
        starts = analytics.execute(
            "select min(started_at) from sessions where session_id=?", (session,)
        ).fetchone()
        at = starts[0] if starts and isinstance(starts[0], int) else ts
        if at and at < 100000000000:
            at *= 1000
        cases.append(
            {
                "id": f"call-mcp-{n:02}",
                "views": [q, *alts],
                "cut": min(at or ts, ts) - 1,
                "asked_at": ts,
                "origin": session,
                "project": proj,
                "limit": obj.get("limit", 20),
                "unique": obj.get("unique_session", True),
            }
        )
        sessions.add(session)
        if args.replicate:
            seen.update(a.casefold() for a in alts)
        seen.add(q.casefold())
        if n == 15:
            break
    (args.scratch / "cases.json").write_text(json.dumps(cases))
    print("Selected", len(cases), "cases")


if __name__ == "__main__":
    main()
