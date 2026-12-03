mod table;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use datafusion::arrow::json::writer::{LineDelimited, WriterBuilder};
use datafusion::catalog::memory::MemorySchemaProvider;
use datafusion::execution::context::SQLOptions;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use memex::config::Paths;
use memex::index::SearchIndex;
use memex::sql_index::{Snapshot, push_substring_counts};
use std::io::{self, BufWriter, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use table::Events;

#[derive(Parser)]
#[command(about = "Query a committed local Memex Tantivy index with DataFusion")]
struct Args {
    /// One SELECT or EXPLAIN statement. Omit to read SQL from stdin.
    #[arg(value_name = "SQL", conflicts_with = "file")]
    statement: Option<String>,
    /// Read SQL from a file.
    #[arg(short, long)]
    file: Option<PathBuf>,
    /// Path to the Memex data directory [default: ~/.memex].
    #[arg(long)]
    root: Option<PathBuf>,
    /// Number of DataFusion workers [default: up to eight].
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..))]
    threads: Option<u16>,
    /// Leave WHERE predicates to DataFusion for query comparison.
    #[arg(long)]
    no_pushdown: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let sql = match (args.statement, args.file) {
        (Some(sql), _) => sql,
        (_, Some(file)) => {
            std::fs::read_to_string(&file).with_context(|| format!("reading {}", file.display()))?
        }
        _ => {
            ensure!(
                !io::stdin().is_terminal(),
                "pass SQL, --file, or pipe a statement into the example"
            );
            let mut sql = String::new();
            io::stdin().read_to_string(&mut sql)?;
            sql
        }
    };
    let paths = Paths::new(args.root)?;
    ensure!(
        paths.index.join("CURRENT").is_file() || paths.index.join("meta.json").is_file(),
        "no committed Memex index in {}",
        paths.index.display()
    );
    let mut snapshot = Snapshot::new(SearchIndex::open_or_create(&paths.index)?)?;
    if !args.no_pushdown {
        snapshot = snapshot.with_trigrams(&paths);
    }
    let threads = args
        .threads
        .map(usize::from)
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get().min(8)));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    let mut out = BufWriter::new(io::stdout().lock());
    runtime.block_on(query(snapshot, threads, !args.no_pushdown, &sql, &mut out))?;
    out.flush()?;
    Ok(())
}

async fn query(
    snapshot: Snapshot,
    threads: usize,
    pushdown: bool,
    sql: &str,
    out: impl Write,
) -> Result<()> {
    let rewritten = (pushdown && snapshot.has_trigrams())
        .then(|| push_substring_counts(sql, false))
        .flatten();
    let sql = rewritten.as_deref().unwrap_or(sql);
    let context = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(threads)
            .with_batch_size(2048),
    );
    context
        .catalog("datafusion")
        .context("missing default DataFusion catalog")?
        .register_schema("memex", Arc::new(MemorySchemaProvider::new()))?;
    let events = Arc::new(Events::new(snapshot, pushdown));
    context.register_table("memex.events", events.clone())?;
    context.register_udtf("memex_search", events);
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_copy(false)
        .with_allow_statements(false);
    let mut stream = context
        .sql_with_options(sql, options)
        .await?
        .execute_stream()
        .await?;
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, LineDelimited>(out);
    while let Some(batch) = stream.try_next().await? {
        writer.write(&batch)?;
    }
    writer.finish()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use memex::types::{Record, RecordLinks, SourceKind};
    use serde_json::{Value, json};

    fn fixture() -> (tempfile::TempDir, Snapshot) {
        let tmp = tempfile::tempdir().unwrap();
        let index = SearchIndex::open_or_create(&tmp.path().join("index")).unwrap();
        let mut writer = index.writer().unwrap();
        for (i, (project, role, id, parent, text)) in [
            ("alpha", "tool_use", "r1", None, "an orchid request"),
            ("alpha", "tool_use", "r2", None, "a different request"),
            ("beta", "tool_result", "p1", Some("r1"), "an orchid reply"),
            ("beta", "tool_result", "p2", Some("r2"), "a different reply"),
            (
                "beta",
                "user",
                "u1",
                None,
                "an independent note: orc rch chi hid",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            index
                .add_record(
                    &mut writer,
                    &Record {
                        source: SourceKind::Codex,
                        doc_id: i as u64 + 1,
                        ts: i as u64 + 1000,
                        session_id: "test".into(),
                        project: project.into(),
                        role: role.into(),
                        turn_id: i as u32,
                        text: text.into(),
                        tool_name: (role != "user").then(|| "test-tool".into()),
                        tool_input: None,
                        tool_output: None,
                        source_path: "/fixture/test.jsonl".into(),
                        links: RecordLinks {
                            event_id: Some(id.into()),
                            parent_tool_use_id: parent.map(String::from),
                            ..Default::default()
                        },
                    },
                )
                .unwrap();
            if i == 1 {
                writer.commit().unwrap();
            }
        }
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        (tmp, Snapshot::new(index).unwrap())
    }

    async fn rows(snapshot: &Snapshot, sql: &str, pushdown: bool) -> Vec<Value> {
        let mut bytes = Vec::new();
        query(snapshot.clone(), 2, pushdown, sql, &mut bytes)
            .await
            .unwrap();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn independent_scans_keep_their_filters() {
        let (_tmp, snapshot) = fixture();
        for pushdown in [true, false] {
            let join = rows(
                &snapshot,
                "select a.event_id as request, b.event_id as reply
                 from memex.events a join memex.events b on a.event_id = b.parent_tool_use_id
                 where a.project='alpha' and b.project='beta'
                   and a.role='tool_use' and b.role='tool_result' order by request",
                pushdown,
            )
            .await;
            assert_eq!(
                join,
                vec![
                    json!({"request":"r1","reply":"p1"}),
                    json!({"request":"r2","reply":"p2"})
                ]
            );

            let subqueries = rows(
                &snapshot,
                "select (select count(*) from memex.events where project='alpha') as a,
                        (select count(*) from memex.events where project='beta') as b",
                pushdown,
            )
            .await;
            assert_eq!(subqueries, vec![json!({"a":2,"b":3})]);
        }
    }

    #[tokio::test]
    async fn ranges_residuals_full_text_and_projection_are_correct() {
        let (_tmp, snapshot) = fixture();
        for pushdown in [true, false] {
            let filtered = rows(
                &snapshot,
                "select doc_id, tool from memex.events
                 where ts_ms between 1002 and 1004 and (contains(text, 'orchid') or tool is null)
                 order by doc_id",
                pushdown,
            )
            .await;
            assert_eq!(
                filtered,
                vec![
                    json!({"doc_id":3,"tool":"test-tool"}),
                    json!({"doc_id":5,"tool":null})
                ]
            );

            let lexical = rows(
                &snapshot,
                "select event_id from memex_search('orchid') where project='beta'",
                pushdown,
            )
            .await;
            assert_eq!(lexical, vec![json!({"event_id":"p1"})]);
        }
        let plan = rows(
            &snapshot,
            "explain select count(*) from memex.events where project='alpha' and 1000 <= ts_ms",
            true,
        )
        .await;
        assert!(
            plan.iter()
                .any(|line| line.to_string().contains("pushed_filters=2"))
        );
    }

    #[tokio::test]
    async fn trigram_counts_and_filters_recheck_candidates() {
        let (tmp, snapshot) = fixture();
        let paths = Paths::new(Some(tmp.path().into())).unwrap();
        let (built, total) = memex::sql_index::build_trigrams(&paths, 2).unwrap();
        assert_eq!(built, total);
        assert!(total > 0);
        let snapshot = snapshot.with_trigrams(&paths);
        let aggregate = "select count(*) as events,
            count(*) filter (where contains(lower(text), 'orchid')) as hits from memex.events";
        for pushdown in [true, false] {
            assert_eq!(
                rows(&snapshot, aggregate, pushdown).await,
                [json!({"events":5,"hits":2})]
            );
            assert_eq!(
                rows(
                    &snapshot,
                    "select event_id from memex.events
                where text like '%orchid%' order by event_id",
                    pushdown
                )
                .await,
                [json!({"event_id":"p1"}), json!({"event_id":"r1"})]
            );
        }
        let plan = rows(&snapshot, &format!("explain {aggregate}"), true).await;
        let marker = format!("trigram_segments={total}");
        assert!(
            plan.iter().any(|row| row.to_string().contains(&marker)),
            "{plan:?}"
        );
    }
}
