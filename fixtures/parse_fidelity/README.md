# Parser version baselines

The ingestion test `parser_version_baselines` parses the Claude and Codex fixtures
through the production ingestion adapters and `RecordSender`, with reasoning both
disabled and enabled. The `*.index.json` baselines retain every emitted record
field, replacing only the temporary source-path root. Document IDs start at 1.
Each sample includes a plain-text reasoning event. The test independently requires
that event to produce exactly one record with the reasoning role when enabled and
zero records when disabled. Redaction is disabled, as in the other ingestion tests.

When an intentional parser change alters these records, bump the source's
`VERSIONS.index` (or `VERSIONS.identity` for an identity change), then regenerate:

```sh
mbx test --lib update_parser_version_baselines -- --ignored
mbx test --lib parser_version_tests
```

Review and commit the baseline diff with the parser change. The updater refuses
changed output unless that source's index-state version increased; changing only
the usage version does not qualify. A failure prints the actual output for review.
These fixtures guard representative index output, not every parser input or the
separate usage projection.
