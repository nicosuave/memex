//! One query owns a pinned reader on each selected machine. DuckDB binds a
//! UNION ALL of scans or combines exact partial aggregates from the readers.
mod server;
mod transport;
pub(crate) use server::serve;

use super::catalog::{Catalog, Predicate};
use super::duckdb::{Handle, VARCHAR, api};
use super::scan::Output;
use crate::config::{Capability, Paths, UserConfig};
use crate::machine::MAX_RPC_REQUEST_BYTES;
use crate::machine::{self, LOCAL_MACHINE_ID};
use crate::sql_index::{AggregatePlan, COLUMNS, Column, Partial, Scope, Snapshot};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use transport::Channel;

const PROTOCOL: u32 = 2;
const MAX_ROWS: usize = 32768;
const MAX_FRAME: usize = 64 * 1024 * 1024;

// Reserve space for the request tag, projection and fixed-width ranges
// added after filter acceptance. Size the encoded values, including escaping.
pub(super) fn fits_request(value: &impl Serialize) -> Result<bool> {
    Ok(serde_json::to_vec(value)?.len() <= MAX_RPC_REQUEST_BYTES - 2048)
}

#[derive(Serialize, Deserialize)]
pub(super) enum Request {
    Pin {
        version: u32,
        pushdown: bool,
    },
    Events {
        scope: Scope,
        fts: Option<String>,
        projection: Vec<Column>,
    },
    Sessions {
        projection: Vec<u64>,
        predicates: Vec<Predicate>,
    },
    Aggregate(AggregatePlan),
    Next(u64),
}

#[derive(Serialize, Deserialize)]
enum Response {
    Pinned(Metadata),
    Partials(Option<Vec<Partial>>),
    Page {
        #[serde(deserialize_with = "Deserialize::deserialize")]
        next: Option<u64>,
        cells: Vec<Value>,
    },
    Error(String),
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    version: u32,
    events: u64,
    sessions: Result<u64, String>,
    trigrams: bool,
    indexed: Vec<Column>,
    #[serde(default)]
    message_origin: bool,
}

pub(super) struct Local {
    pub snapshot: Snapshot,
    pub catalog: Result<Catalog>,
}

impl Local {
    pub fn sessions(&self) -> Result<&Catalog> {
        self.catalog
            .as_ref()
            .map_err(|error| anyhow::anyhow!("{error:#}"))
    }

    fn metadata(&self) -> Metadata {
        Metadata {
            version: PROTOCOL,
            events: self.snapshot.live_rows(),
            sessions: self
                .sessions()
                .and_then(Catalog::count)
                .map_err(|e| format!("{e:#}")),
            trigrams: self.snapshot.has_trigrams(),
            message_origin: true,
            indexed: COLUMNS
                .iter()
                .map(|&(_, col)| col)
                .filter(|&col| self.snapshot.supports_text_equality(col))
                .collect(),
        }
    }
}

pub(super) struct Binding {
    pub machine: String,
    pub origin_expression: String,
    pub source: Source,
    pub threads: u64,
}

pub(super) enum Source {
    Local(Box<Local>),
    Remote(Peer),
}

impl Source {
    pub fn supports_message_origin(&self) -> bool {
        match self {
            Self::Local(_) => true,
            Self::Remote(peer) => peer.metadata.message_origin,
        }
    }

    pub fn aggregate(&self, plan: &AggregatePlan) -> Result<Option<Vec<Partial>>> {
        if plan.groups.is_empty() && plan.measures.is_empty() && plan.unfiltered() {
            return Ok(Some(vec![Partial::count(self.live_rows())]));
        }
        match self {
            Self::Local(local) => plan.execute(&local.snapshot),
            Self::Remote(peer) => {
                if !fits_request(plan)? {
                    return Ok(None);
                }
                let Response::Partials(partials) =
                    peer.channel.request(Request::Aggregate(plan.clone()))?
                else {
                    bail!("expected partial SQL aggregates");
                };
                if let Some(rows) = &partials {
                    if plan.groups.is_empty() {
                        ensure!(rows.len() == 1, "expected one partial SQL aggregate");
                    }
                    let mut remaining = self.live_rows();
                    for partial in rows {
                        ensure!(
                            partial.keys.len() == plan.groups.len()
                                && partial.values.len() == plan.measures.len(),
                            "invalid partial SQL aggregate shape"
                        );
                        remaining = remaining
                            .checked_sub(partial.rows)
                            .context("invalid partial SQL count")?;
                    }
                }
                Ok(partials)
            }
        }
    }

    pub fn has_trigrams(&self) -> bool {
        match self {
            Self::Local(local) => local.snapshot.has_trigrams(),
            Self::Remote(peer) => peer.metadata.trigrams,
        }
    }

    pub fn supports_text_equality(&self, column: Column) -> bool {
        match self {
            Self::Local(local) => local.snapshot.supports_text_equality(column),
            Self::Remote(peer) => peer.metadata.indexed.contains(&column),
        }
    }

    pub fn live_rows(&self) -> u64 {
        match self {
            Self::Local(local) => local.snapshot.live_rows(),
            Self::Remote(peer) => peer.metadata.events,
        }
    }

    pub fn catalog_error(&self) -> Option<String> {
        match self {
            Self::Local(local) => local.catalog.as_ref().err().map(|e| format!("{e:#}")),
            Self::Remote(peer) => peer.metadata.sessions.as_ref().err().cloned(),
        }
    }

    pub fn session_count(&self) -> Result<u64> {
        match self {
            Self::Local(local) => local.sessions()?.count(),
            Self::Remote(peer) => peer.metadata.sessions.clone().map_err(anyhow::Error::msg),
        }
    }
}

pub(super) fn connect(
    paths: &Paths,
    requested: &[String],
    pushdown: bool,
    threads: u64,
) -> Result<Vec<Binding>> {
    let config = UserConfig::load(paths)?;
    let ids = machine::machines_supporting(&config, requested, Capability::Sql)?;
    let open = |id: String| -> Result<Binding> {
        let origin_expression = origin_expression(&config, &id)?;
        let source = if id == LOCAL_MACHINE_ID {
            Source::Local(Box::new(Local::open(paths, pushdown)?))
        } else {
            let machine = machine::machine_by_id(&config, &id).context("missing SQL machine")?;
            let timeout = Duration::from_secs(config.multi_machine.timeout_seconds());
            let channel = Arc::new(Channel::new(paths, &machine, timeout)?);
            let response = channel
                .request(Request::Pin { version: PROTOCOL, pushdown })
                .with_context(|| format!(
                    "could not pin SQL snapshot on '{id}'; check SSH and upgrade the peer for federated SQL"
                ))?;
            let Response::Pinned(metadata) = response else {
                bail!("invalid SQL handshake from '{id}'");
            };
            ensure!(
                metadata.version == PROTOCOL,
                "incompatible SQL protocol on '{id}'; upgrade the peer"
            );
            Source::Remote(Peer { channel, metadata })
        };
        Ok(Binding {
            machine: id,
            origin_expression,
            source,
            threads,
        })
    };
    if ids.len() == 1 {
        return Ok(vec![open(ids[0].clone())?]);
    }
    std::thread::scope(|scope| {
        let peers = ids
            .into_iter()
            .map(|id| scope.spawn(|| open(id)))
            .collect::<Vec<_>>();
        peers
            .into_iter()
            .map(|task| {
                task.join()
                    .map_err(|_| anyhow::anyhow!("SQL connection worker panicked"))?
            })
            .collect()
    })
}

// A serving machine can hold imports from many hosts. Never infer execution
// provenance from a profile name, host alias or the current filesystem.
fn origin_expression(config: &UserConfig, machine: &str) -> Result<String> {
    let mut rules = config
        .multi_machine
        .transcript_origins
        .iter()
        .filter(|rule| rule.machine == machine)
        .collect::<Vec<_>>();
    if rules.is_empty() {
        return Ok("NULL::VARCHAR".into());
    }
    rules.sort_by_key(|rule| std::cmp::Reverse(rule.path_prefix.len()));
    let mut sql = String::from("CASE");
    for rule in rules {
        ensure!(
            !rule.path_prefix.is_empty() && !rule.origin.is_empty(),
            "empty transcript origin or path prefix for '{machine}'"
        );
        let prefix = rule.path_prefix.replace('\'', "''");
        let origin = rule.origin.replace('\'', "''");
        sql.push_str(&format!(
            " WHEN starts_with(source_path, '{prefix}') THEN '{origin}'"
        ));
    }
    sql.push_str(" ELSE NULL::VARCHAR END");
    Ok(sql)
}

pub(super) struct Peer {
    channel: Arc<Channel>,
    metadata: Metadata,
}

impl Peer {
    pub fn scan(&self, request: Request, types: Vec<u32>) -> Result<RemoteScan> {
        let (remaining, exact) = match &request {
            Request::Events { scope, fts, .. } => (
                self.metadata.events,
                fts.is_none() && *scope == Scope::default(),
            ),
            Request::Sessions { predicates, .. } => (
                *self
                    .metadata
                    .sessions
                    .as_ref()
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
                predicates.is_empty(),
            ),
            _ => bail!("expected SQL scan request"),
        };
        Ok(RemoteScan {
            channel: self.channel.clone(),
            remaining,
            exact,
            types,
            request: Some(request),
            cells: Vec::new().into_iter(),
        })
    }
}

pub(super) struct RemoteScan {
    channel: Arc<Channel>,
    remaining: u64,
    exact: bool,
    types: Vec<u32>,
    request: Option<Request>,
    cells: std::vec::IntoIter<Value>,
}

impl RemoteScan {
    pub fn fill(&mut self, chunk: Handle) -> Result<()> {
        let width = self.types.len();
        ensure!(width > 0, "missing remote projection");
        if self.cells.len() == 0
            && let Some(request) = self.request.take()
        {
            let previous = match &request {
                Request::Next(cursor) => *cursor,
                _ => 0,
            };
            let Response::Page { next, cells } = self.channel.request(request)? else {
                bail!("expected SQL scan page");
            };
            let rows = (cells.len() / width) as u64;
            self.remaining = self
                .remaining
                .checked_sub(rows)
                .context("SQL peer returned more rows than its pinned snapshot")?;
            ensure!(
                cells.len().is_multiple_of(width)
                    && cells.len() / width <= MAX_ROWS
                    && next.is_none_or(|id| id > previous && rows != 0),
                "invalid SQL scan page"
            );
            // An exact multiple of the page size can end with an empty
            // terminal page. Only check completeness at natural EOF.
            ensure!(
                !self.exact || next.is_some() || self.remaining == 0,
                "SQL peer ended an unfiltered scan before the pinned row count"
            );
            self.cells = cells.into_iter();
            self.request = next.map(Request::Next);
        }
        let rows = api().vector_size.min(self.cells.len() / width);
        let outputs = self
            .types
            .iter()
            .enumerate()
            .map(|(i, &kind)| Output::open(chunk, i, kind == VARCHAR, api().vector_size))
            .collect::<Result<Vec<_>>>()?;
        for row in 0..rows {
            for (out, &kind) in outputs.iter().zip(&self.types) {
                let value = self.cells.next().context("short SQL scan row")?;
                match (kind, value) {
                    (VARCHAR, Value::Null) => out.text(row, None)?,
                    (VARCHAR, Value::String(s)) => out.text(row, Some(&s))?,
                    (VARCHAR, _) => bail!("expected text from SQL peer"),
                    (_, Value::Null) => out.integer(row, None),
                    // SQLite signed values travel as their exact 64-bit representation.
                    (_, n) => out.integer(
                        row,
                        Some(n.as_u64().context("expected integer from SQL peer")?),
                    ),
                }
            }
        }
        outputs[0].finish(rows)
    }
}
