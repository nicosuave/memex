# Commit provenance

`memex why` connects Git commits to recorded Claude Code and Codex commit
operations and their nearest preceding real user prompts. It reports evidence,
not inferred intent or authorship of individual lines.

```sh
memex why --commit 0123456
memex why src/main.rs:20-35
memex why --repo /path/to/repository src/main.rs:20 --machine local
memex why --commit 0123456 --format text
```

Both forms use a local Git checkout (the current directory, or `--repo`).
`--commit` accepts a full SHA or an unambiguous hexadecimal prefix, not symbolic
revisions. File ranges are one-based and inclusive; paths are relative to
`--repo`. Git blame uses the current working tree. Changed or added lines appear
in `uncommitted_lines` and receive no historical session attribution.

Evidence is searched on the configured machines, or those selected with repeatable
`--machine` flags. The command reads existing indexes; run `memex index` on the
owning machine to include new history. It does not modify the repository.

JSON is the default. Each commit includes `sha`, selected `lines`, a `status`, and
`links`. Each link contains the exact machine ID, provider, session ID, source
path, project, available session/command cwd, tool-use ID, recorded SHA, and canonical
record IDs for the command, Git result, and preceding prompt. Use those IDs with
`memex show --record-id RECORD_ID --machine MACHINE` or
`memex context --record-id RECORD_ID --machine MACHINE`.
The prompt can be absent; it is never synthesized from assistant text, tool
results, compaction summaries, or injected system context.
Evidence text is previewed up to 4,000 characters per record, with `truncated`
set when shortened; use the record IDs to read the full text.

Statuses:

- `matched`: one recorded command/result pair was found.
- `ambiguous`: several pairs were found, or the recorded abbreviated SHA cannot
  be verified in the recorded command's repository. Every candidate remains visible.
- `unmatched`: no supported pair was found in the searched index.
- `incomplete`: a machine/read failed or a candidate limit prevented a complete
  search. Top-level `complete` and `warnings` also expose partial results.

Matching requires a recognized shell tool that ran `git commit`, its result
linked by the provider's tool-call ID, and a Git commit-success header containing
the SHA. An arbitrary SHA mention, commit-message trailer, or timestamp proximity
is insufficient. Standard Claude `Bash` and Codex shell tools are supported,
including direct argument arrays, shell `-c`/`-lc` argument arrays, and a Codex
`functions.exec` wrapper containing one literal JSON
`tools.exec_command` call. Computed JavaScript, multiple wrapped calls, heredocs,
shell substitutions, indirect scripts, delayed/polled command results, and
unlinked historical tool results are not inferred. A missing match does not prove
that an agent was uninvolved. A match describes the recorded commit operation;
that session may have committed changes authored elsewhere.

A full recorded SHA identifies the commit directly. An abbreviated SHA is
verified only in the recorded local command cwd (an explicit tool `workdir` or
`cwd` overrides session cwd). A prefix resolving there to another commit is
excluded. Remote, missing-cwd, unavailable-repository, and directory-switching
commands remain ambiguous; uniqueness in the queried checkout alone cannot
establish provenance across repositories.

Search defaults to 200 matching commit headers per commit (`--limit`, up to 10,000).
Ordinary SHA mentions are discarded before session retrieval and do not consume
this limit. Search deepens through noisy results up to a 20,000-result raw search
budget; an unexhausted search at that budget is explicitly incomplete. Exactly
`--limit` matching headers is complete when the underlying search is exhausted.
Search previews use 512 characters per content field. Inconclusive truncated
outputs are read in 64 Ki-character pages before retrieving any session, with
at most 64 pages per commit and one Mi-character per candidate. Reaching those
budgets or a peer lacking bounded record reads is explicitly incomplete.
Older peers may not bound the duplicated `source_content` field in search
responses; update those peers to also bound that transport payload.
Sessions over 50,000 records or 16 MiB of indexed content are reported as incomplete,
only one candidate session is retained at a time, and a line selection
spanning more than 100 commits must be narrowed. Indexed content truncation,
redaction, missing transcripts, and historical parser coverage can leave evidence
unavailable. An older remote peer must support existing session-page retrieval.
The report retains up to one million evidence-text characters; omitted links make
the report incomplete and add a warning to narrow the selection.
