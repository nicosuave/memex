mod catalog;
mod duckdb;
mod federation;
mod rewrite;
mod scan;

pub(crate) use federation::serve;
use federation::{Binding, Local};

use crate::analytics::analytics_path;
use crate::config::Paths;
use crate::index::SearchIndex;
use crate::lease::{IngestLease, LeaseAttempt};
use crate::sql_index::Snapshot;
use crate::state::PendingIngest;
use anyhow::{Context, Result, ensure};
use clap::{Parser, ValueEnum};
use duckdb::{Handle, Owned, Str, api, call};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::ffi::CString;
use std::io::{self, BufWriter, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::ptr;

#[derive(Parser, Debug)]
pub(crate) struct Args {
    /// One SELECT or EXPLAIN statement. Omit to read SQL from stdin
    #[arg(value_name = "SQL", conflicts_with = "file")]
    statement: Option<String>,
    /// Read SQL from a file
    #[arg(short = 'f', long, value_name = "PATH")]
    file: Option<PathBuf>,
    /// Path to the Memex data directory [default: ~/.memex]
    #[arg(long)]
    root: Option<PathBuf>,
    /// Override the same default machines as search (repeatable, use local for this machine only)
    #[arg(long = "machine", value_name = "ID")]
    machines: Vec<String>,
    /// Path to a DuckDB 2.0.1 or 2.0.0 shared library
    #[arg(long, value_name = "PATH")]
    library: Option<PathBuf>,
    /// Number of DuckDB workers [default: up to eight]
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..))]
    threads: Option<u16>,
    /// Output encoding
    #[arg(long, value_enum, default_value = "jsonl")]
    format: Format,
    /// Disable Memex predicate and aggregate pushdown for query comparison
    #[arg(long)]
    no_pushdown: bool,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Format {
    Jsonl,
    Json,
    Csv,
}

pub(crate) fn run(args: Args) -> Result<()> {
    let sql = match (args.statement, args.file) {
        (Some(sql), _) => sql,
        (_, Some(path)) => std::fs::read_to_string(&path)
            .with_context(|| format!("reading SQL file {}", path.display()))?,
        _ => {
            ensure!(
                !io::stdin().is_terminal(),
                "pass SQL, --file, or pipe a statement into memex sql"
            );
            let mut sql = String::new();
            io::stdin().read_to_string(&mut sql)?;
            sql
        }
    };
    let paths = Paths::new(args.root)?;
    duckdb::initialize(args.library.as_deref())?;
    let threads = args.threads.map(u64::from).unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, |n| n.get().min(8) as u64)
    });
    let sources = federation::connect(&paths, &args.machines, !args.no_pushdown, threads)?;
    let trigrams = sources.iter().any(|b| b.source.has_trigrams());
    let catalog_errors = sources
        .iter()
        .filter_map(|b| {
            b.source
                .catalog_error()
                .map(|error| format!("{}: {error}", b.machine))
        })
        .collect::<Vec<_>>();
    let connection = Connection::new(
        &sources,
        threads,
        !args.no_pushdown,
        catalog_errors.is_empty(),
    )?;
    let result = connection
        .execute_user(&sql, trigrams, &sources, !args.no_pushdown)
        .map_err(|error| {
            let message = format!("{error:#}").to_ascii_lowercase();
            if !catalog_errors.is_empty()
                && (message.contains("table with name sessions does not exist")
                    || message.contains("function with name memex_session_catalog does not exist"))
            {
                return error.context(format!(
                    "memex.sessions is unavailable: {}",
                    catalog_errors.join(", ")
                ));
            }
            error
        })?;
    let mut out = BufWriter::new(io::stdout().lock());
    write_rows(&result, args.format, &mut out)?;
    out.flush()?;
    Ok(())
}

impl Local {
    fn open(paths: &Paths, pushdown: bool) -> Result<Self> {
        let catalog = pin_catalog(paths);
        let mut snapshot = Snapshot::new(SearchIndex::open_existing(&paths.index)?)?;
        // Both snapshots are pinned before releasing the ingest lease.
        let catalog = catalog.map(|(catalog, _lease)| catalog);
        if pushdown {
            snapshot = snapshot.with_trigrams(paths);
        }
        Ok(Self { snapshot, catalog })
    }
}

fn pin_catalog(paths: &Paths) -> Result<(catalog::Catalog, IngestLease)> {
    let catalog = analytics_path(&paths.state);
    ensure!(
        catalog.is_file(),
        "session catalog is missing; run memex analytics-backfill"
    );
    let LeaseAttempt::Acquired(lease) = IngestLease::try_acquire(paths, "pin SQL session catalog")?
    else {
        anyhow::bail!("the index is being updated; retry the session query after ingest finishes");
    };
    ensure!(
        PendingIngest::load(&crate::ingest::pending_ingest_path(paths))?.is_none(),
        "session catalog has pending ingest recovery; run memex index"
    );
    Ok((catalog::Catalog::pin(&catalog)?, lease))
}

struct Connection {
    // Drop order matters: the connection borrows the instance and the instance uses the environment.
    connection: Owned,
    _instance: Owned,
    _environment: Owned,
}

impl Connection {
    fn new(sources: &[Binding], threads: u64, pushdown: bool, catalog: bool) -> Result<Self> {
        let mut environment = Owned::new(api().environment_destroy);
        call!(environment_create(environment.slot()))?;
        let mut instance = Owned::new(api().instance_destroy);
        call!(instance_create(environment.raw(), instance.slot()))?;
        let mut connection = Owned::new(api().connection_destroy);
        call!(connection_create(instance.raw(), connection.slot()))?;
        let session = Self {
            connection,
            _instance: instance,
            _environment: environment,
        };
        session.configure("ATTACH ':memory:' AS memex_local")?;
        session.configure("USE memex_local")?;
        session.configure("SET autoinstall_known_extensions = false")?;
        session.configure("SET autoload_known_extensions = false")?;
        session.configure("SET enable_external_access = false")?;
        // #27753: scans that consume different predicates can otherwise share the same subplan.
        // Materialized CTEs also keep a single scan when DuckDB copies opaque bind data.
        session.configure("SET disabled_optimizers = 'common_subplan,cte_inlining'")?;
        session.configure(&format!("SET threads = {threads}"))?;
        session.configure("SET lock_configuration = true")?;
        session.configure("CREATE SCHEMA memex")?;
        let mut events = Vec::new();
        let mut searches = Vec::new();
        let mut sessions = Vec::new();
        for (n, binding) in sources.iter().enumerate() {
            // Machine IDs are validated before connection. Use numeric function suffixes
            // so even case-distinct IDs have distinct DuckDB registrations.
            let suffix = format!("_{n}");
            scan::register(session.connection.raw(), binding, pushdown, &suffix)?;
            // Keep the same columns across machines without asking older peers
            // to decode a projection they don't recognize.
            let events_projection = if binding.source.supports_message_origin() {
                "*"
            } else {
                "* REPLACE (NULL::VARCHAR AS message_origin)"
            };
            let select = |projection: &str, call: String| {
                format!(
                    "SELECT {projection}, '{}'::VARCHAR AS machine, {} AS origin_machine FROM {call}",
                    binding.machine, binding.origin_expression
                )
            };
            events.push(select(events_projection, format!("memex_events{suffix}()")));
            searches.push(select(
                events_projection,
                format!("memex_search{suffix}(search_query)"),
            ));
            if catalog {
                let name = format!("memex_session_catalog{suffix}");
                catalog::register(session.connection.raw(), binding, pushdown, &name)?;
                sessions.push(select("*", format!("{name}()")));
            }
        }
        session.configure(&format!(
            "CREATE VIEW memex.events AS {}",
            events.join(" UNION ALL ")
        ))?;
        session.configure("CREATE MACRO memex_events() AS TABLE SELECT * FROM memex.events")?;
        session.configure(&format!(
            "CREATE MACRO memex_search(search_query) AS TABLE {}",
            searches.join(" UNION ALL ")
        ))?;
        if catalog {
            session.configure(&format!(
                "CREATE VIEW memex.sessions AS {}",
                sessions.join(" UNION ALL ")
            ))?;
            session.configure(
                "CREATE MACRO memex_session_catalog() AS TABLE SELECT * FROM memex.sessions",
            )?;
        }
        Ok(session)
    }

    fn configure(&self, sql: &str) -> Result<()> {
        let statement = self.parse_statement(sql)?;
        let result = self.execute_statement(&statement, &[])?;
        let mut rows = 0;
        call!(result_drain(result.raw(), &mut rows))
    }

    fn execute_user(
        &self,
        sql: &str,
        trigrams: bool,
        sources: &[Binding],
        pushdown: bool,
    ) -> Result<Owned> {
        let statement = self.parse_statement(sql)?;
        let mut kind = 0;
        call!(sql_statement_get_type(statement.raw(), &mut kind))?;
        ensure!(
            matches!(kind, duckdb::SELECT | duckdb::EXPLAIN),
            "memex sql accepts SELECT and EXPLAIN statements"
        );
        if pushdown
            && kind == duckdb::SELECT
            && let Some(result) = rewrite::partial_aggregates(self, sql, sources)?
        {
            return Ok(result);
        }
        if trigrams && let Some(rewritten) = rewrite::push_substring_counts(self, sql) {
            let rewritten = self.parse_statement(&rewritten)?;
            return self.execute_statement(&rewritten, &[]);
        }
        if let Some(rewritten) = rewrite::table_aliases(self, sql) {
            let rewritten = self.parse_statement(&rewritten)?;
            return self.execute_statement(&rewritten, &[]);
        }
        self.execute_statement(&statement, &[])
    }

    fn parse_statement(&self, sql: &str) -> Result<Owned> {
        let sql = CString::new(sql).context("SQL contains a NUL byte")?;
        let mut statements = Owned::new(api().statement_iterator_destroy);
        duckdb::parse(self.connection.raw(), &sql, &mut statements)?;
        let mut statement = Owned::new(api().sql_statement_destroy);
        call!(statement_iterator_next(statements.raw(), statement.slot()))?;
        ensure!(!statement.raw().is_null(), "pass one SQL statement");
        let mut extra = Owned::new(api().sql_statement_destroy);
        call!(statement_iterator_next(statements.raw(), extra.slot()))?;
        ensure!(extra.raw().is_null(), "pass one SQL statement");
        Ok(statement)
    }

    fn execute_statement(&self, statement: &Owned, parameters: &[Handle]) -> Result<Owned> {
        let mut result = Owned::new(api().result_destroy);
        call!(statement_execute(
            self.connection.raw(),
            statement.raw(),
            ptr::null(),
            if parameters.is_empty() {
                ptr::null()
            } else {
                parameters.as_ptr()
            },
            parameters.len() as u64,
            result.slot()
        ))?;
        Ok(result)
    }

    fn execute_text(&self, sql: &str, input: &str) -> Result<Owned> {
        let mut factory = ptr::null_mut();
        call!(connection_get_factory(self.connection.raw(), &mut factory))?;
        let mut parameter = Owned::new(api().value_destroy);
        call!(value_create_varchar(
            factory,
            &Str::new(input),
            parameter.slot()
        ))?;
        let statement = self.parse_statement(sql)?;
        self.execute_statement(&statement, &[parameter.raw()])
    }

    fn scalar_text(&self, sql: &str, input: &str) -> Result<String> {
        let result = self.execute_text(sql, input)?;
        let mut chunk = Owned::new(api().data_chunk_destroy);
        call!(result_fetch_chunk(result.raw(), chunk.slot()))?;
        ensure!(!chunk.raw().is_null(), "missing DuckDB scalar result");
        let mut rows = 0;
        call!(data_chunk_get_size(chunk.raw(), &mut rows))?;
        ensure!(rows == 1, "expected a single DuckDB scalar result");
        let mut vector = ptr::null_mut();
        call!(data_chunk_get_vector(chunk.raw(), 0, &mut vector))?;
        let Value::String(text) = cell(vector, 0, duckdb::VARCHAR)? else {
            anyhow::bail!("expected a DuckDB text result");
        };
        Ok(text)
    }
}

struct Column {
    name: String,
    kind: u32,
}

fn columns(result: Handle) -> Result<Vec<Column>> {
    let mut schema = Owned::new(api().schema_destroy);
    call!(result_get_schema(result, schema.slot()))?;
    let mut count = 0;
    call!(schema_get_count(schema.raw(), &mut count))?;
    let mut seen = HashSet::new();
    (0..count)
        .map(|i| {
            let mut name = Str::empty();
            let mut kind = ptr::null_mut();
            call!(schema_get_field(schema.raw(), i, &mut name, &mut kind))?;
            let stem = unsafe { name.copy()? };
            let mut name = stem.clone();
            let mut suffix = 1;
            while !seen.insert(name.clone()) {
                name = format!("{stem}_{suffix}");
                suffix += 1;
            }
            let mut id = 0;
            call!(logical_type_get_id(kind, &mut id))?;
            Ok(Column { name, kind: id })
        })
        .collect()
}

fn write_rows(result: &Owned, format: Format, out: &mut impl Write) -> Result<()> {
    // Fetch the first chunk before retrieving schema so expanding queries are bound.
    let mut chunk = Owned::new(api().data_chunk_destroy);
    call!(result_fetch_chunk(result.raw(), chunk.slot()))?;
    let cols = columns(result.raw())?;
    if matches!(format, Format::Json) {
        write!(out, "[")?;
    } else if matches!(format, Format::Csv) {
        write_csv(out, cols.iter().map(|column| Some(column.name.as_str())))?;
    }
    let mut first = true;
    while !chunk.raw().is_null() {
        let mut rows = 0;
        call!(data_chunk_get_size(chunk.raw(), &mut rows))?;
        let vectors = (0..cols.len())
            .map(|i| {
                let mut vector = ptr::null_mut();
                call!(data_chunk_get_vector(chunk.raw(), i as u64, &mut vector))?;
                Ok(vector)
            })
            .collect::<Result<Vec<_>>>()?;
        for row in 0..rows {
            let values = cols
                .iter()
                .zip(&vectors)
                .map(|(column, &vector)| cell(vector, row, column.kind))
                .collect::<Result<Vec<_>>>()?;
            match format {
                Format::Csv => {
                    let values = values
                        .iter()
                        .map(|value| match value {
                            Value::Null => None,
                            Value::String(text) => Some(std::borrow::Cow::Borrowed(text.as_str())),
                            other => Some(std::borrow::Cow::Owned(other.to_string())),
                        })
                        .collect::<Vec<_>>();
                    write_csv(out, values.iter().map(|value| value.as_deref()))?;
                }
                Format::Json | Format::Jsonl => {
                    if matches!(format, Format::Json) && !first {
                        write!(out, ",")?;
                    }
                    let object = cols
                        .iter()
                        .map(|column| column.name.clone())
                        .zip(values)
                        .collect::<Map<_, _>>();
                    serde_json::to_writer(&mut *out, &object)?;
                    if matches!(format, Format::Jsonl) {
                        writeln!(out)?;
                    }
                }
            }
            first = false;
        }
        chunk = Owned::new(api().data_chunk_destroy);
        call!(result_fetch_chunk(result.raw(), chunk.slot()))?;
    }
    if matches!(format, Format::Json) {
        writeln!(out, "]")?;
    }
    Ok(())
}

fn cell(vector: Handle, row: u64, kind: u32) -> Result<Value> {
    let mut value = Owned::new(api().value_destroy);
    call!(vector_get_value(vector, row, value.slot()))?;
    let mut null = false;
    call!(value_is_null(value.raw(), &mut null))?;
    if null {
        return Ok(Value::Null);
    }
    if kind == duckdb::BOOLEAN {
        let mut boolean = false;
        call!(value_get_bool(value.raw(), &mut boolean))?;
        return Ok(Value::Bool(boolean));
    }
    if kind == duckdb::VARCHAR {
        let mut text = Str::empty();
        call!(value_get_varchar(value.raw(), &mut text))?;
        return Ok(Value::String(unsafe { text.copy()? }));
    }
    let mut length = 0;
    call!(value_to_string(
        value.raw(),
        ptr::null_mut(),
        0,
        &mut length
    ))?;
    let mut buffer = vec![0u8; length as usize + 1];
    call!(value_to_string(
        value.raw(),
        buffer.as_mut_ptr().cast(),
        buffer.len() as u64,
        &mut length
    ))?;
    buffer.truncate(length as usize);
    let text = String::from_utf8(buffer)?;
    // Preserve exact integers. Wide integers, decimals, and non-finite floats use lossless text.
    let number = match kind {
        11..=14 => text.parse::<i64>().ok().map(serde_json::Number::from),
        28..=31 => text.parse::<u64>().ok().map(serde_json::Number::from),
        22 | 23 => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64),
        _ => None,
    };
    Ok(number.map_or(Value::String(text), Value::Number))
}

fn write_csv<'a>(
    out: &mut impl Write,
    values: impl Iterator<Item = Option<&'a str>>,
) -> Result<()> {
    for (i, value) in values.enumerate() {
        if i != 0 {
            write!(out, ",")?;
        }
        if let Some(text) = value {
            write!(out, "\"{}\"", text.replace('"', "\"\""))?;
        }
    }
    writeln!(out)?;
    Ok(())
}
