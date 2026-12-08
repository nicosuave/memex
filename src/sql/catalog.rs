use super::duckdb::{BIGINT, Handle, Opaque, Owned, Str, VARCHAR, api, call};
use super::scan::{
    BETWEEN, COLUMN_REF, CONSTANT, EQUAL, GE, GREATER, IN, LE, LESS, OR, callback, child,
    column_comparison, constant, expr_type, filter_column_index, logical_type, string_literal,
    transfer,
};
use crate::analytics::AnalyticsStore;
use anyhow::{Context, Result, anyhow, ensure};
use once_cell::sync::OnceCell;
use rusqlite::Connection;
use std::collections::BTreeSet;
use std::path::Path;
use std::ptr;
use std::sync::{Arc, Mutex};

const COLUMNS: &[(&str, u32)] = &[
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

const IS_NULL: u32 = 14;
const IS_NOT_NULL: u32 = 15;
const AND: u32 = 50;
const FUNCTION_NAME: &str = "memex_session_catalog";
// SQLite before 3.32 defaults to 999 bind variables.
const MAX_SQLITE_PARAMETERS: usize = 999;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Parameter {
    Text(String),
    Integer(i64),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Predicate {
    sql: String,
    values: Vec<Parameter>,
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

    fn count(&self) -> Result<u64> {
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
pub(super) fn register(connection: Handle, catalog: &Catalog, pushdown: bool) -> Result<()> {
    let mut factory = ptr::null_mut();
    call!(connection_get_factory(connection, &mut factory))?;
    let mut function = Owned::new(api().table_function_destroy);
    call!(table_function_create(factory, function.slot()))?;
    call!(table_function_set_name(
        function.raw(),
        &Str::new(FUNCTION_NAME)
    ))?;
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
        filters.wrap_registered(connection, FUNCTION_NAME)?;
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
        let catalog = unsafe { &*catalog.cast::<Catalog>() };
        call!(table_function_bind_set_cardinality(
            out,
            catalog.count()?,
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
            if let Some(predicate) = translate(info, expr, &text, &integer)? {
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
) -> Result<Option<Predicate>> {
    let op = expr_type(expr)?;
    if let Some((index, op, value)) = column_comparison(info, expr, op)? {
        let Some(&(name, kind)) = COLUMNS.get(index as usize) else {
            return Ok(None);
        };
        let operator = match op {
            EQUAL => "=",
            LESS if kind == BIGINT => "<",
            LE if kind == BIGINT => "<=",
            GREATER if kind == BIGINT => ">",
            GE if kind == BIGINT => ">=",
            _ => return Ok(None),
        };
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
        let collation = if kind == VARCHAR {
            " COLLATE BINARY"
        } else {
            ""
        };
        return Ok(Some(Predicate {
            sql: format!("{name}{collation} {operator} ?"),
            values: vec![value],
        }));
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
        let mut values = Vec::new();
        for index in 0..count {
            let Some(predicate) = translate(info, child(expr, index)?, text, integer)? else {
                return Ok(None);
            };
            clauses.push(predicate.sql);
            values.extend(predicate.values);
        }
        let separator = if op == OR { " OR " } else { " AND " };
        return Ok(Some(Predicate {
            sql: format!("({})", clauses.join(separator)),
            values,
        }));
    }
    let reference = child(expr, 0)?;
    if expr_type(reference)? != COLUMN_REF {
        return Ok(None);
    }
    let Some(&(name, kind)) = COLUMNS.get(filter_column_index(info, reference)? as usize) else {
        return Ok(None);
    };
    if matches!(op, IS_NULL | IS_NOT_NULL) {
        let operator = if op == IS_NULL {
            "IS NULL"
        } else {
            "IS NOT NULL"
        };
        return Ok(Some(Predicate {
            sql: format!("{name} {operator}"),
            values: Vec::new(),
        }));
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
    let sql = if op == BETWEEN {
        // DuckDB retains the original inclusivity checks.
        format!("{name} BETWEEN ? AND ?")
    } else {
        let collation = if kind == VARCHAR {
            " COLLATE BINARY"
        } else {
            ""
        };
        let placeholders = vec!["?"; values.len()].join(", ");
        format!("{name}{collation} IN ({placeholders})")
    };
    Ok(Some(Predicate { sql, values }))
}

unsafe extern "C" fn init(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        let mut catalog = ptr::null_mut();
        call!(table_function_init_global_get_user_data(info, &mut catalog))?;
        let catalog = unsafe { &*catalog.cast::<Catalog>() };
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
                if index == u64::MAX {
                    return Ok(("rowid", BIGINT));
                }
                COLUMNS
                    .get(index as usize)
                    .copied()
                    .context("invalid session catalog column")
            })
            .collect::<Result<Vec<_>>>()?;
        let mut sql = format!(
            "SELECT {} FROM main.sessions",
            projection
                .iter()
                .map(|&(name, _)| name)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let mut parameter_count = predicates.iter().map(|p| p.values.len()).sum::<usize>();
        let mut where_clauses = Vec::new();
        let mut values = Vec::new();
        if parameter_count <= MAX_SQLITE_PARAMETERS {
            where_clauses.extend(predicates.iter().map(|p| p.sql.clone()));
            values.extend(predicates.iter().flat_map(|p| p.values.iter().cloned()));
        } else {
            parameter_count = 0;
        }
        drop(predicates);
        if let Some(filters) = &api().runtime_string_filters {
            for (index, &(name, kind)) in COLUMNS.iter().enumerate() {
                if kind != VARCHAR {
                    continue;
                }
                let keys = unsafe { filters.values(info, index as u64)? };
                if keys.is_empty()
                    || keys.iter().any(|key| key.contains('\0'))
                    || keys.len() > MAX_SQLITE_PARAMETERS - parameter_count
                {
                    continue;
                }
                let placeholders = vec!["?"; keys.len()].join(", ");
                where_clauses.push(format!("{name} COLLATE BINARY IN ({placeholders})"));
                parameter_count += keys.len();
                values.extend(keys.into_iter().map(Parameter::Text));
            }
        }
        if !where_clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_clauses.join(" AND "));
        }
        ensure!(
            !projection.is_empty(),
            "the session scan requires a DuckDB output vector"
        );
        let scan = cursor::Scan::open(catalog.snapshot.clone(), &sql, &values, projection)?;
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
        let scan = unsafe { &mut *scan.cast::<cursor::Scan>() };
        scan.fill(chunk)
    });
}
