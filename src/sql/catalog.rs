use super::duckdb::{BIGINT, Handle, Opaque, Owned, Str, VARCHAR, api, call};
use super::federation::{Binding, RemoteScan, Request, Source};
use super::scan::{
    BETWEEN, COLUMN_REF, CONSTANT, EQUAL, GE, GREATER, IN, LE, LESS, OR, callback, child,
    column_comparison, constant, expr_type, filter_column_index, logical_type, string_literal,
    transfer,
};
use crate::analytics::AnalyticsStore;
use anyhow::{Context, Result, anyhow, ensure};
use once_cell::sync::OnceCell;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;
use std::ptr;
use std::sync::{Arc, Mutex};

pub(super) const COLUMNS: &[(&str, u32)] = &[
    ("source", VARCHAR),
    ("session_id", VARCHAR),
    ("source_path", VARCHAR),
    ("project", VARCHAR),
    ("cwd", VARCHAR),
    ("git_root", VARCHAR),
    ("repo_project", VARCHAR),
    ("started_at", BIGINT),
    ("last_at", BIGINT),
    ("message_count", BIGINT),
    ("label", VARCHAR),
    ("conversation_kind", VARCHAR),
    ("parent_session_id", VARCHAR),
];

mod cursor;
pub(super) use cursor::Scan as CatalogScan;

const IS_NULL: u32 = 14;
const IS_NOT_NULL: u32 = 15;
const AND: u32 = 50;

// SQLite before 3.32 defaults to 999 bind variables.
const MAX_SQLITE_PARAMETERS: usize = 999;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) enum Parameter {
    Text(String),
    Integer(i64),
}

// Only structured predicates cross SSH. Identifiers and operators come from the
// peer's own schema and all values are bound with SQLite parameters.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) enum Predicate {
    Compare(usize, u32, Parameter),
    Null(usize, bool),
    In(usize, Vec<Parameter>),
    Between(usize, Parameter, Parameter),
    Group { any: bool, clauses: Vec<Predicate> },
}

impl Predicate {
    fn render(&self, values: &mut Vec<Parameter>) -> Result<String> {
        let column = |index: usize| -> Result<String> {
            let &(name, kind) = COLUMNS
                .get(index)
                .context("invalid catalog predicate column")?;
            Ok(if kind == VARCHAR {
                format!("{name} COLLATE BINARY")
            } else {
                name.to_owned()
            })
        };
        Ok(match self {
            Self::Compare(index, op, value) => {
                let operator = match *op {
                    EQUAL => "=",
                    LESS => "<",
                    LE => "<=",
                    GREATER => ">",
                    GE => ">=",
                    _ => anyhow::bail!("invalid catalog comparison"),
                };
                values.push(value.clone());
                format!("{} {operator} ?", column(*index)?)
            }
            Self::Null(index, negated) => format!(
                "{} IS {}NULL",
                column(*index)?,
                if *negated { "NOT " } else { "" }
            ),
            Self::In(index, keys) => {
                values.extend_from_slice(keys);
                format!(
                    "{} IN ({})",
                    column(*index)?,
                    vec!["?"; keys.len()].join(", ")
                )
            }
            Self::Between(index, lo, hi) => {
                values.extend([lo.clone(), hi.clone()]);
                format!("{} BETWEEN ? AND ?", column(*index)?)
            }
            Self::Group { any, clauses } => {
                let terms = clauses
                    .iter()
                    .map(|p| p.render(values))
                    .collect::<Result<Vec<_>>>()?;
                format!("({})", terms.join(if *any { " OR " } else { " AND " }))
            }
        })
    }
}

fn column(index: u64) -> Result<(&'static str, u32)> {
    if index == u64::MAX {
        return Ok(("rowid", BIGINT));
    }
    COLUMNS
        .get(usize::try_from(index)?)
        .copied()
        .context("invalid session catalog column")
}

pub(super) struct Catalog {
    snapshot: Arc<Mutex<Connection>>,
    count: OnceCell<u64>,
}

impl Catalog {
    pub fn pin(path: &Path) -> Result<Self> {
        Ok(Self {
            snapshot: Arc::new(Mutex::new(AnalyticsStore::pin_sql_catalog(path)?)),
            count: OnceCell::new(),
        })
    }

    pub(super) fn open(&self, projection: &[u64], predicates: &[Predicate]) -> Result<CatalogScan> {
        let projection = projection
            .iter()
            .copied()
            .map(column)
            .collect::<Result<Vec<_>>>()?;
        ensure!(!projection.is_empty(), "empty session projection");
        let mut sql = format!(
            "SELECT {} FROM main.sessions",
            projection
                .iter()
                .map(|&(name, _)| name)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut values = Vec::new();
        let mut terms = Vec::new();
        for predicate in predicates {
            let before = values.len();
            let term = predicate.render(&mut values)?;
            if values.len() > MAX_SQLITE_PARAMETERS {
                // DuckDB rechecks everything. A large key set can safely be skipped.
                values.truncate(before);
            } else {
                terms.push(term);
            }
        }
        if !terms.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&terms.join(" AND "));
        }
        CatalogScan::open(self.snapshot.clone(), &sql, &values, projection)
    }

    pub(super) fn count(&self) -> Result<u64> {
        self.count
            .get_or_try_init(|| {
                let snapshot = self
                    .snapshot
                    .lock()
                    .map_err(|_| anyhow!("Memex session catalog lock poisoned"))?;
                Ok(snapshot
                    .query_row("select count(*) from main.sessions", [], |row| row.get(0))?)
            })
            .copied()
    }
}

#[derive(Default)]
struct BindData {
    predicates: Mutex<BTreeSet<Predicate>>,
}

/// The registered function borrows the catalog until its DuckDB connection is destroyed.
pub(super) fn register(
    connection: Handle,
    catalog: &Binding,
    pushdown: bool,
    name: &str,
) -> Result<()> {
    let mut factory = ptr::null_mut();
    call!(connection_get_factory(connection, &mut factory))?;
    let mut function = Owned::new(api().table_function_destroy);
    call!(table_function_create(factory, function.slot()))?;
    call!(table_function_set_name(function.raw(), &Str::new(name)))?;
    let mut userdata = Opaque {
        ptr: ptr::from_ref(catalog).cast_mut().cast(),
        destroy: None,
        equals: None,
    };
    call!(table_function_set_user_data(function.raw(), &mut userdata))?;
    call!(table_function_set_bind_callback(function.raw(), bind))?;
    call!(table_function_set_init_global_callback(
        function.raw(),
        init
    ))?;
    call!(table_function_set_exec_callback(function.raw(), execute))?;
    call!(table_function_set_projection_pushdown(function.raw(), true))?;
    if pushdown {
        call!(table_function_set_filter_pushdown_callback(
            function.raw(),
            push_filters
        ))?;
        if let Some(filters) = &api().runtime_string_filters {
            filters.enable(function.raw())?;
        }
    }
    call!(connection_register_table_function(
        connection,
        function.raw()
    ))?;
    if pushdown && let Some(filters) = &api().runtime_string_filters {
        filters.wrap_registered(connection, name)?;
    }
    Ok(())
}

unsafe extern "C" fn bind(info: Handle, out: Handle, context: Handle, error: *mut Handle) {
    callback(error, || {
        let mut factory = ptr::null_mut();
        call!(context_get_factory(context, &mut factory))?;
        let text = logical_type(factory, VARCHAR)?;
        let integer = logical_type(factory, BIGINT)?;
        for &(name, kind) in COLUMNS {
            let ty = if kind == VARCHAR { &text } else { &integer };
            call!(table_function_bind_add_result_column(
                out,
                &Str::new(name),
                ty.raw()
            ))?;
        }
        let mut catalog = ptr::null_mut();
        call!(function_bind_get_user_data(info, &mut catalog))?;
        let catalog = unsafe { &*catalog.cast::<Binding>() };
        call!(table_function_bind_set_cardinality(
            out,
            catalog.source.session_count()?,
            true
        ))?;
        transfer(BindData::default(), |ptr| {
            call!(function_bind_set_bind_data(info, ptr))
        })
    });
}

unsafe extern "C" fn push_filters(info: Handle, context: Handle, error: *mut Handle) {
    callback(error, || {
        let mut data = ptr::null_mut();
        call!(table_function_filter_pushdown_get_bind_data(
            info, &mut data
        ))?;
        let data = unsafe { &*data.cast::<BindData>() };
        let mut predicates = data
            .predicates
            .lock()
            .map_err(|_| anyhow!("Memex session filters poisoned"))?;
        let mut factory = ptr::null_mut();
        call!(context_get_factory(context, &mut factory))?;
        let text = logical_type(factory, VARCHAR)?;
        let integer = logical_type(factory, BIGINT)?;
        let mut count = 0;
        call!(table_function_filter_pushdown_get_filter_count(
            info, &mut count
        ))?;
        for index in 0..count {
            let mut expr = ptr::null_mut();
            call!(table_function_filter_pushdown_get_filter(
                info, index, &mut expr
            ))?;
            if let Some(predicate) = translate(info, expr, &text, &integer, 0)? {
                predicates.insert(predicate);
            }
        }
        // DuckDB still evaluates the original expressions on the rows returned by SQLite.
        Ok(())
    });
}

fn plain_type(expr: Handle, expected: &Owned) -> Result<bool> {
    let mut ty = Owned::new(api().logical_type_destroy);
    call!(expression_get_return_type(expr, ty.slot()))?;
    let mut equal = false;
    call!(logical_type_is_equal(ty.raw(), expected.raw(), &mut equal))?;
    Ok(equal)
}

fn literal(expr: Handle, kind: u32, text: &Owned, integer: &Owned) -> Result<Option<Parameter>> {
    if expr_type(expr)? != CONSTANT {
        return Ok(None);
    }
    if kind == VARCHAR {
        if !plain_type(expr, text)? {
            return Ok(None);
        }
        return Ok(string_literal(expr)?
            .filter(|s| !s.contains('\0'))
            .map(Parameter::Text));
    }
    if !plain_type(expr, integer)? {
        return Ok(None);
    }
    let value = constant(expr)?;
    let mut null = false;
    call!(value_is_null(value.raw(), &mut null))?;
    if null {
        return Ok(None);
    }
    let mut number = 0;
    call!(value_get_bigint(value.raw(), &mut number))?;
    Ok(Some(Parameter::Integer(number)))
}

fn translate(
    info: Handle,
    expr: Handle,
    text: &Owned,
    integer: &Owned,
    depth: usize,
) -> Result<Option<Predicate>> {
    // Retain deeply nested expressions in DuckDB. Both SQLite and the
    // peer JSON decoder have finite stacks for nested boolean groups.
    if depth >= 16 {
        return Ok(None);
    }
    let op = expr_type(expr)?;
    if let Some((index, op, value)) = column_comparison(info, expr, op)? {
        let index = index as usize;
        let Some(&(_, kind)) = COLUMNS.get(index) else {
            return Ok(None);
        };
        if op != EQUAL && kind != BIGINT {
            return Ok(None);
        }
        let Some(value) = literal(value, kind, text, integer)? else {
            return Ok(None);
        };
        if kind == VARCHAR {
            let left = child(expr, 0)?;
            let right = child(expr, 1)?;
            let reference = if expr_type(left)? == COLUMN_REF {
                left
            } else {
                right
            };
            if !plain_type(reference, text)? {
                return Ok(None);
            }
        }
        return Ok(Some(Predicate::Compare(index, op, value)));
    }
    if !matches!(op, IN | OR | AND | BETWEEN | IS_NULL | IS_NOT_NULL) {
        return Ok(None);
    }
    let mut count = 0;
    call!(expression_get_child_count(expr, &mut count))?;
    if matches!(op, OR | AND) {
        if count < 2 {
            return Ok(None);
        }
        let mut clauses = Vec::new();
        for index in 0..count {
            let Some(predicate) = translate(info, child(expr, index)?, text, integer, depth + 1)?
            else {
                return Ok(None);
            };
            clauses.push(predicate);
        }
        return Ok(Some(Predicate::Group {
            any: op == OR,
            clauses,
        }));
    }
    let reference = child(expr, 0)?;
    if expr_type(reference)? != COLUMN_REF {
        return Ok(None);
    }
    let index = filter_column_index(info, reference)? as usize;
    let Some(&(_, kind)) = COLUMNS.get(index) else {
        return Ok(None);
    };
    if matches!(op, IS_NULL | IS_NOT_NULL) {
        return Ok(Some(Predicate::Null(index, op == IS_NOT_NULL)));
    }
    if count < 2 || count > MAX_SQLITE_PARAMETERS as u64 + 1 || (op == BETWEEN && count != 3) {
        return Ok(None);
    }
    if (op == BETWEEN && kind != BIGINT) || (kind == VARCHAR && !plain_type(reference, text)?) {
        return Ok(None);
    }
    let mut values = Vec::new();
    for index in 1..count {
        let Some(value) = literal(child(expr, index)?, kind, text, integer)? else {
            return Ok(None);
        };
        values.push(value);
    }
    Ok(Some(if op == BETWEEN {
        // DuckDB retains the original inclusivity checks.
        Predicate::Between(index, values[0].clone(), values[1].clone())
    } else {
        Predicate::In(index, values)
    }))
}

enum Scan {
    Local(CatalogScan),
    Remote(RemoteScan),
}

unsafe extern "C" fn init(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        let mut catalog = ptr::null_mut();
        call!(table_function_init_global_get_user_data(info, &mut catalog))?;
        let catalog = unsafe { &*catalog.cast::<Binding>() };
        let mut data = ptr::null_mut();
        call!(table_function_init_global_get_bind_data(info, &mut data))?;
        let data = unsafe { &*data.cast::<BindData>() };
        let predicates = data
            .predicates
            .lock()
            .map_err(|_| anyhow!("Memex session filters poisoned"))?;
        let mut count = 0;
        call!(table_function_init_global_get_column_count(
            info, &mut count
        ))?;
        let projection = (0..count)
            .map(|position| {
                let mut index = 0;
                call!(table_function_init_global_get_column_index(
                    info, position, &mut index
                ))?;
                Ok(index)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut filters_to_apply = predicates.iter().cloned().collect::<Vec<_>>();
        drop(predicates);
        if let Some(filters) = &api().runtime_string_filters {
            for (index, &(_, kind)) in COLUMNS.iter().enumerate() {
                if kind != VARCHAR {
                    continue;
                }
                let keys = unsafe { filters.values(info, index as u64)? };
                if keys.is_empty()
                    || keys.iter().any(|key| key.contains('\0'))
                    || keys.len() > MAX_SQLITE_PARAMETERS
                {
                    continue;
                }
                filters_to_apply.push(Predicate::In(
                    index,
                    keys.into_iter().map(Parameter::Text).collect(),
                ));
            }
        }
        let scan = match &catalog.source {
            Source::Local(local) => {
                Scan::Local(local.sessions()?.open(&projection, &filters_to_apply)?)
            }
            Source::Remote(peer) => {
                if !super::federation::fits_request(&filters_to_apply)? {
                    filters_to_apply.clear();
                }
                let types = projection
                    .iter()
                    .map(|&i| Ok(column(i)?.1))
                    .collect::<Result<Vec<_>>>()?;
                Scan::Remote(peer.scan(
                    Request::Sessions {
                        projection,
                        predicates: filters_to_apply,
                    },
                    types,
                )?)
            }
        };
        transfer(scan, |ptr| {
            call!(table_function_init_global_set_global_state(info, ptr))
        })
    });
}

unsafe extern "C" fn execute(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        let mut scan = ptr::null_mut();
        let mut chunk = ptr::null_mut();
        call!(table_function_exec_get_global_state(info, &mut scan))?;
        call!(table_function_exec_get_output_chunk(info, &mut chunk))?;
        // The table function uses DuckDB's default of one worker per scan.
        match unsafe { &mut *scan.cast::<Scan>() } {
            Scan::Local(scan) => scan.fill(chunk),
            Scan::Remote(scan) => scan.fill(chunk),
        }
    });
}
