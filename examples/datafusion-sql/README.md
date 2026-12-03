# Memex SQL with DataFusion

This standalone example registers the committed Tantivy index as a DataFusion
table provider. It shares the index reader, field schema, and term and range
scans with `memex sql`. Build it with its own Cargo manifest.

```sh
cargo build --release --locked --manifest-path examples/datafusion-sql/Cargo.toml

examples/datafusion-sql/target/release/memex-datafusion-sql \
  "select project, count(*) as n from memex.events where ts_ms >= 1795593600000 group by project order by n desc limit 10"

examples/datafusion-sql/target/release/memex-datafusion-sql \
  "select record_id, text from memex_search('deployment rollback') where project = 'my-project' limit 10"
```

The command reads `~/.memex/index` by default. Use `--root` to select another
local Memex root, `--threads` to set worker counts, and `--file` or stdin to
supply a statement. Results stream as JSONL. The supported SQL functions follow
the [DataFusion SQL reference](https://datafusion.apache.org/user-guide/sql/index.html).

The provider advertises exact pushdown for indexed string equality and numeric
comparisons and ranges. Use `memex index trigrams` for optional substring
pushdown. DataFusion checks exact matches on the returned candidates. The
[Memex SQL guide](../../docs/sql.md#optional-substring-index) covers supported
predicates. Each partition reads projected Arrow batches of up to 2,048 rows.
`EXPLAIN` displays the projection and counts of pushed filters and trigram
segments. Use `--no-pushdown` to compare results with DataFusion filtering alone.

```sh
cargo test --locked --manifest-path examples/datafusion-sql/Cargo.toml
```
