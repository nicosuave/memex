//! Peer side. This requires neither DuckDB nor network access to other peers.
use super::{Local, MAX_FRAME, MAX_ROWS, PROTOCOL, Request, Response, transport};
use crate::config::Paths;
use crate::machine::MAX_RPC_REQUEST_BYTES;
use crate::sql::catalog::CatalogScan;
use crate::sql_index::{Cell, Cursor, ScanPlan};
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::collections::HashMap;
use std::io;

// Keep small projected rows together to amortize network latency. Never split
// a row across pages. The transport additionally enforces a hard frame limit.
const PAGE_BYTES: usize = 1024 * 1024;

struct Events {
    plan: ScanPlan,
    cursor: Cursor,
    jobs: std::ops::Range<usize>,
}

enum Reader {
    Events(Box<Events>),
    Sessions(CatalogScan),
}

impl Reader {
    fn page(&mut self) -> Result<(Vec<Value>, bool)> {
        let mut cells = Vec::new();
        let mut bytes = 0;
        for _ in 0..MAX_ROWS {
            let write = |_: usize, _: usize, cell: Cell<'_>| {
                let value = match cell {
                    Cell::Integer(Some(n)) => Value::from(n),
                    Cell::Text(Some(text)) => {
                        bytes += text.len();
                        Value::String(text.to_owned())
                    }
                    _ => Value::Null,
                };
                bytes += 8;
                cells.push(value);
                Ok(())
            };
            let rows = match self {
                Self::Events(events) => {
                    events
                        .plan
                        .read(&mut events.cursor, 1, || events.jobs.next(), write)?
                }
                Self::Sessions(scan) => scan.read(1, write)?,
            };
            if rows == 0 {
                return Ok((cells, true));
            }
            if bytes >= PAGE_BYTES {
                break;
            }
        }
        Ok((cells, false))
    }
}

#[derive(Default)]
struct Server {
    local: Option<Local>,
    scans: HashMap<u64, Reader>,
    next_id: u64,
}

impl Server {
    fn handle(&mut self, paths: &Paths, request: Request) -> Result<Response> {
        if let Request::Pin { version, pushdown } = request {
            ensure!(version == PROTOCOL, "unsupported SQL protocol {version}");
            ensure!(self.local.is_none(), "already pinned");
            let local = Local::open(paths, pushdown)?;
            let metadata = local.metadata();
            self.local = Some(local);
            return Ok(Response::Pinned(metadata));
        }
        let local = self.local.as_ref().context("pin SQL snapshots first")?;
        let mut scan = match request {
            Request::Aggregate(plan) => {
                return Ok(Response::Partials(plan.execute(&local.snapshot)?));
            }
            Request::Events {
                scope,
                fts,
                projection,
            } => {
                ensure!(
                    !projection.is_empty() && projection.len() <= super::COLUMNS.len(),
                    "invalid event projection"
                );
                let plan = ScanPlan::new(&local.snapshot, &scope, fts.as_deref(), projection)?;
                Reader::Events(Box::new(Events {
                    jobs: 0..plan.job_count(),
                    plan,
                    cursor: Cursor::default(),
                }))
            }
            Request::Sessions {
                projection,
                predicates,
            } => {
                ensure!(
                    !projection.is_empty()
                        && projection.len() <= crate::sql::catalog::COLUMNS.len(),
                    "invalid session projection"
                );
                Reader::Sessions(local.sessions()?.open(&projection, &predicates)?)
            }
            Request::Next(id) => self.scans.remove(&id).context("unknown SQL cursor")?,
            Request::Pin { .. } => bail!("duplicate pin"),
        };
        let (cells, done) = scan.page()?;
        let next = if done {
            None
        } else {
            self.next_id += 1;
            self.scans.insert(self.next_id, scan);
            Some(self.next_id)
        };
        Ok(Response::Page { next, cells })
    }
}

pub(crate) fn serve(paths: Paths) -> Result<()> {
    let mut server = Server::default();
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    while let Some(request) = transport::receive(&mut input, MAX_RPC_REQUEST_BYTES)? {
        let response = server
            .handle(&paths, request)
            .unwrap_or_else(|error| Response::Error(format!("{error:#}")));
        transport::send(&mut output, &response, MAX_FRAME)?;
    }
    Ok(())
}
