use super::duckdb::{Handle, Opaque, Owned, Str, UBIGINT, VARCHAR, api, call};
use super::federation::{Binding, RemoteScan, Request, Source};
use crate::sql_index::{
    COLUMNS, Cell, Column, Cursor, ScanPlan, Scope, literal_like, substring_grams,
};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn register(
    connection: Handle,
    binding: &Binding,
    pushdown: bool,
    suffix: &str,
) -> Result<()> {
    let mut factory = ptr::null_mut();
    call!(connection_get_factory(connection, &mut factory))?;
    for (name, full_text) in [("memex_events", false), ("memex_search", true)] {
        let name = &format!("{name}{suffix}");
        let mut function = Owned::new(api().table_function_destroy);
        call!(table_function_create(factory, function.slot()))?;
        call!(table_function_set_name(function.raw(), &Str::new(name)))?;
        let mut userdata = Opaque {
            ptr: ptr::from_ref(binding).cast_mut().cast(),
            destroy: None,
            equals: None,
        };
        call!(table_function_set_user_data(function.raw(), &mut userdata))?;
        if full_text {
            let mut signature = ptr::null_mut();
            call!(table_function_get_signature(function.raw(), &mut signature))?;
            let text = logical_type(factory, VARCHAR)?;
            call!(function_signature_add_parameter(
                signature,
                &Str::new("query"),
                text.raw(),
                ptr::null_mut(),
                0
            ))?;
            call!(table_function_set_bind_callback(
                function.raw(),
                bind_search
            ))?;
        } else {
            call!(table_function_set_bind_callback(
                function.raw(),
                bind_events
            ))?;
        }
        call!(table_function_set_init_global_callback(
            function.raw(),
            init_global
        ))?;
        call!(table_function_set_init_local_callback(
            function.raw(),
            init_local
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
    }
    Ok(())
}

pub(super) fn logical_type(factory: Handle, id: u32) -> Result<Owned> {
    let mut ty = Owned::new(api().logical_type_destroy);
    call!(factory_create_type_from_id(
        factory,
        id,
        ptr::null(),
        ptr::null(),
        0,
        ty.slot()
    ))?;
    Ok(ty)
}

pub(super) fn callback(error: *mut Handle, operation: impl FnOnce() -> Result<()>) {
    let message = match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => return,
        Ok(Err(error)) => format!("{error:#}"),
        Err(_) => "Memex SQL callback panicked".into(),
    };
    unsafe {
        super::duckdb::set_callback_error(error, &message);
    }
}

pub(super) fn transfer<T>(value: T, setter: impl FnOnce(*mut Opaque) -> Result<()>) -> Result<()> {
    unsafe extern "C" fn destroy<T>(ptr: Handle) {
        drop(unsafe { Box::from_raw(ptr.cast::<T>()) });
    }
    let value = Box::into_raw(Box::new(value)).cast();
    let mut data = Opaque {
        ptr: value,
        destroy: Some(destroy::<T>),
        equals: None,
    };
    let result = setter(&mut data);
    if result.is_err() {
        unsafe {
            destroy::<T>(value);
        }
    }
    result
}

struct BindData {
    scope: Mutex<Scope>,
    fts: Option<String>,
    string_columns: Vec<Column>,
    trigrams: bool,
    remote: bool,
}

impl BindData {
    fn try_filter(&self, scope: &mut Scope, apply: impl FnOnce(&mut Scope)) -> Result<bool> {
        if self.remote {
            let mut narrowed = scope.clone();
            apply(&mut narrowed);
            if !super::federation::fits_request(&(&narrowed, &self.fts))? {
                return Ok(false);
            }
            *scope = narrowed;
        } else {
            apply(scope);
        }
        Ok(true)
    }

    fn try_terms(
        &self,
        scope: &mut Scope,
        column: Column,
        values: BTreeSet<String>,
    ) -> Result<bool> {
        if !values.iter().all(|value| Scope::indexable_term(value)) {
            return Ok(false);
        }
        self.try_filter(scope, |scope| scope.narrow_strings(column, values))
    }
}

unsafe extern "C" fn bind_events(info: Handle, out: Handle, context: Handle, error: *mut Handle) {
    callback(error, || bind(info, out, context, false));
}

unsafe extern "C" fn bind_search(info: Handle, out: Handle, context: Handle, error: *mut Handle) {
    callback(error, || bind(info, out, context, true));
}

fn bind(info: Handle, out: Handle, context: Handle, full_text: bool) -> Result<()> {
    let mut factory = ptr::null_mut();
    call!(context_get_factory(context, &mut factory))?;
    let bigint = logical_type(factory, UBIGINT)?;
    let text = logical_type(factory, VARCHAR)?;
    for &(name, col) in COLUMNS {
        let ty = if col.number().is_some() {
            bigint.raw()
        } else {
            text.raw()
        };
        call!(table_function_bind_add_result_column(
            out,
            &Str::new(name),
            ty
        ))?;
    }
    let fts = if full_text {
        let mut value = Owned::new(api().value_destroy);
        call!(function_bind_get_arg_value(info, 0, value.slot()))?;
        let query = string_value(value.raw())?;
        ensure!(
            !query.trim().is_empty(),
            "memex_search requires a non-empty search expression"
        );
        Some(query)
    } else {
        None
    };
    let mut binding = ptr::null_mut();
    call!(function_bind_get_user_data(info, &mut binding))?;
    let binding = unsafe { &*binding.cast::<Binding>() };
    if !full_text {
        // Give DuckDB the size of the pinned index for join ordering.
        call!(table_function_bind_set_cardinality(
            out,
            binding.source.live_rows(),
            false
        ))?;
    }
    let string_columns = COLUMNS
        .iter()
        .map(|&(_, col)| col)
        .filter(|col| binding.source.supports_text_equality(*col))
        .collect();
    let data = BindData {
        scope: Mutex::new(Scope::default()),
        fts,
        string_columns,
        trigrams: binding.source.has_trigrams(),
        remote: matches!(binding.source, Source::Remote(_)),
    };
    transfer(data, |ptr| call!(function_bind_set_bind_data(info, ptr)))
}

pub(super) const EQUAL: u32 = 25;
pub(super) const LESS: u32 = 27;
pub(super) const GREATER: u32 = 28;
pub(super) const LE: u32 = 29;
pub(super) const GE: u32 = 30;
pub(super) const IN: u32 = 35;
pub(super) const BETWEEN: u32 = 38;
pub(super) const OR: u32 = 51;
pub(super) const CONSTANT: u32 = 75;
const FUNCTION: u32 = 141;
pub(super) const COLUMN_REF: u32 = 228;

pub(super) fn expr_type(expr: Handle) -> Result<u32> {
    let mut kind = 0;
    call!(expression_get_type(expr, &mut kind))?;
    Ok(kind)
}

pub(super) fn child(expr: Handle, n: u64) -> Result<Handle> {
    let mut child = ptr::null_mut();
    call!(expression_get_child(expr, n, &mut child))?;
    Ok(child)
}

fn function_name(expr: Handle) -> Result<String> {
    let mut name = Str::empty();
    call!(expression_function_get_name(expr, &mut name))?;
    unsafe { name.copy() }
}

fn substring_filter(info: Handle, expr: Handle) -> Result<Option<Vec<String>>> {
    let name = function_name(expr)?;
    if !matches!(name.as_str(), "contains" | "~~") {
        return Ok(None);
    }
    let mut args = 0;
    call!(expression_get_child_count(expr, &mut args))?;
    if args != 2 {
        return Ok(None);
    }
    let mut text = child(expr, 0)?;
    let value = child(expr, 1)?;
    if expr_type(value)? != CONSTANT {
        return Ok(None);
    }
    let lower = expr_type(text)? == FUNCTION && function_name(text)? == "lower";
    if lower {
        text = child(text, 0)?;
    }
    if expr_type(text)? != COLUMN_REF || filter_column(info, text)? != Some(Column::Text) {
        return Ok(None);
    }
    let value = constant(value)?;
    let mut null = false;
    call!(value_is_null(value.raw(), &mut null))?;
    if null {
        return Ok(None);
    }
    let literal = string_value(value.raw())?;
    let literal = if name == "~~" {
        literal_like(&literal)
    } else {
        Some(literal.as_str())
    };
    Ok(literal.and_then(|literal| substring_grams(literal, lower)))
}

pub(super) fn constant(expr: Handle) -> Result<Owned> {
    let mut value = Owned::new(api().value_destroy);
    call!(expression_constant_get_value(expr, value.slot()))?;
    Ok(value)
}

fn numeric(expr: Handle) -> Result<u64> {
    let value = constant(expr)?;
    let mut null = false;
    call!(value_is_null(value.raw(), &mut null))?;
    ensure!(!null, "NULL cannot narrow a Tantivy range");
    let mut output = 0;
    call!(value_get_ubigint(value.raw(), &mut output))?;
    Ok(output)
}

fn string_value(value: Handle) -> Result<String> {
    let mut text = Str::empty();
    call!(value_get_varchar(value, &mut text))?;
    unsafe { text.copy() }
}

pub(super) fn filter_column_index(info: Handle, expr: Handle) -> Result<u64> {
    let mut index = 0;
    call!(expression_column_ref_get_index(expr, &mut index))?;
    let mut column = 0;
    call!(table_function_filter_pushdown_get_column_index(
        info,
        index,
        &mut column
    ))?;
    Ok(column)
}

fn filter_column(info: Handle, expr: Handle) -> Result<Option<Column>> {
    Ok(COLUMNS
        .get(filter_column_index(info, expr)? as usize)
        .map(|entry| entry.1))
}

unsafe extern "C" fn push_filters(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        let mut data = ptr::null_mut();
        call!(table_function_filter_pushdown_get_bind_data(
            info, &mut data
        ))?;
        let data = unsafe { &*data.cast::<BindData>() };
        let mut scope = data
            .scope
            .lock()
            .map_err(|_| anyhow::anyhow!("Memex scan predicates poisoned"))?;
        let mut count = 0;
        call!(table_function_filter_pushdown_get_filter_count(
            info, &mut count
        ))?;
        for i in 0..count {
            let mut expr = ptr::null_mut();
            call!(table_function_filter_pushdown_get_filter(
                info, i, &mut expr
            ))?;
            let op = expr_type(expr)?;
            if op == BETWEEN {
                narrow_between(info, expr, &mut scope)?;
            } else if matches!(op, IN | OR) {
                if let Some((column, values)) = string_terms(info, expr, op, &data.string_columns)?
                    && data.try_terms(&mut scope, column, values)?
                {
                    call!(table_function_filter_pushdown_accept(info, i))?;
                }
            } else if op == FUNCTION && data.trigrams {
                if let Some(grams) = substring_filter(info, expr)? {
                    // DuckDB retains the exact predicate over the candidates.
                    data.try_filter(&mut scope, |scope| scope.narrow_substring(grams))?;
                }
            } else if let Some((column, op, value)) = comparison(info, expr, op)? {
                if column.number().is_some() {
                    if let Ok(value) = numeric(value) {
                        match op {
                            EQUAL => scope.narrow(column, value, value),
                            LE => scope.narrow(column, 0, value),
                            GE => scope.narrow(column, value, u64::MAX),
                            LESS if value != 0 => scope.narrow(column, 0, value - 1),
                            GREATER if value != u64::MAX => {
                                scope.narrow(column, value + 1, u64::MAX)
                            }
                            LESS | GREATER => scope.exclude_all(),
                            _ => unreachable!(),
                        }
                        call!(table_function_filter_pushdown_accept(info, i))?;
                    }
                } else if op == EQUAL
                    && data.string_columns.contains(&column)
                    && let Some(value) = string_literal(value)?
                    && data.try_terms(&mut scope, column, BTreeSet::from([value]))?
                {
                    call!(table_function_filter_pushdown_accept(info, i))?;
                }
            }
        }
        Ok(())
    });
}

fn string_terms(
    info: Handle,
    expr: Handle,
    op: u32,
    supported: &[Column],
) -> Result<Option<(Column, BTreeSet<String>)>> {
    let mut count = 0;
    call!(expression_get_child_count(expr, &mut count))?;
    if count < 2 {
        return Ok(None);
    }
    let mut values = BTreeSet::new();
    let column = if op == IN {
        let input = child(expr, 0)?;
        if expr_type(input)? != COLUMN_REF {
            return Ok(None);
        }
        let Some(column) = filter_column(info, input)?.filter(|column| supported.contains(column))
        else {
            return Ok(None);
        };
        for i in 1..count {
            let Some(value) = string_literal(child(expr, i)?)? else {
                return Ok(None);
            };
            values.insert(value);
        }
        column
    } else {
        let Some((column, first)) = string_equality(info, child(expr, 0)?)?
            .filter(|(column, _)| supported.contains(column))
        else {
            return Ok(None);
        };
        values.insert(first);
        for i in 1..count {
            let Some((candidate, value)) = string_equality(info, child(expr, i)?)? else {
                return Ok(None);
            };
            if candidate != column {
                return Ok(None);
            }
            values.insert(value);
        }
        column
    };
    Ok(Some((column, values)))
}

fn string_equality(info: Handle, expr: Handle) -> Result<Option<(Column, String)>> {
    if expr_type(expr)? != EQUAL {
        return Ok(None);
    }
    let Some((column, _, value)) = comparison(info, expr, EQUAL)? else {
        return Ok(None);
    };
    Ok(string_literal(value)?.map(|value| (column, value)))
}

pub(super) fn string_literal(expr: Handle) -> Result<Option<String>> {
    if expr_type(expr)? != CONSTANT {
        return Ok(None);
    }
    let value = constant(expr)?;
    let mut null = false;
    call!(value_is_null(value.raw(), &mut null))?;
    if null {
        return Ok(None);
    }
    Ok(string_value(value.raw()).ok())
}

fn comparison(info: Handle, expr: Handle, op: u32) -> Result<Option<(Column, u32, Handle)>> {
    Ok(
        column_comparison(info, expr, op)?.and_then(|(column, op, value)| {
            COLUMNS
                .get(column as usize)
                .map(|entry| (entry.1, op, value))
        }),
    )
}

pub(super) fn column_comparison(
    info: Handle,
    expr: Handle,
    op: u32,
) -> Result<Option<(u64, u32, Handle)>> {
    if !matches!(op, EQUAL | LESS | GREATER | LE | GE) {
        return Ok(None);
    }
    let mut count = 0;
    call!(expression_get_child_count(expr, &mut count))?;
    if count != 2 {
        return Ok(None);
    }
    let left = child(expr, 0)?;
    let right = child(expr, 1)?;
    let (column, value, op) = match (expr_type(left)?, expr_type(right)?) {
        (COLUMN_REF, CONSTANT) => (left, right, op),
        (CONSTANT, COLUMN_REF) => (
            right,
            left,
            match op {
                LESS => GREATER,
                GREATER => LESS,
                LE => GE,
                GE => LE,
                _ => op,
            },
        ),
        _ => return Ok(None),
    };
    Ok(Some((filter_column_index(info, column)?, op, value)))
}

fn narrow_between(info: Handle, expr: Handle, scope: &mut Scope) -> Result<()> {
    let mut count = 0;
    call!(expression_get_child_count(expr, &mut count))?;
    if count != 3 {
        return Ok(());
    }
    let input = child(expr, 0)?;
    let lower = child(expr, 1)?;
    let upper = child(expr, 2)?;
    if expr_type(input)? == COLUMN_REF
        && expr_type(lower)? == CONSTANT
        && expr_type(upper)? == CONSTANT
        && let Some(column) = filter_column(info, input)?
        && column.number().is_some()
        && let (Ok(lo), Ok(hi)) = (numeric(lower), numeric(upper))
    {
        // The v2 API does not expose endpoint inclusivity. Apply a superset and
        // keep the original predicate in DuckDB, including at the boundaries.
        scope.narrow(column, lo, hi);
    }
    Ok(())
}

enum Scan {
    Local(LocalScan),
    Remote(Mutex<RemoteScan>),
}

struct LocalScan {
    plan: ScanPlan,
    next: AtomicUsize,
}

unsafe extern "C" fn init_global(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        let mut binding = ptr::null_mut();
        call!(table_function_init_global_get_user_data(info, &mut binding))?;
        let binding = unsafe { &*binding.cast::<Binding>() };
        let mut data = ptr::null_mut();
        call!(table_function_init_global_get_bind_data(info, &mut data))?;
        let data = unsafe { &*data.cast::<BindData>() };
        let mut count = 0;
        call!(table_function_init_global_get_column_count(
            info, &mut count
        ))?;
        let projection = (0..count)
            .map(|i| {
                let mut index = 0;
                call!(table_function_init_global_get_column_index(
                    info, i, &mut index
                ))?;
                if index == u64::MAX {
                    return Ok(Column::Doc);
                }
                COLUMNS
                    .get(index as usize)
                    .map(|entry| entry.1)
                    .context("invalid Memex projection")
            })
            .collect::<Result<Vec<_>>>()?;
        // Runtime join filters belong to this scan execution.
        let mut scope = data
            .scope
            .lock()
            .map_err(|_| anyhow::anyhow!("Memex scan predicates poisoned"))?
            .clone();
        if let Some(filters) = &api().runtime_string_filters {
            for (index, &(_, column)) in COLUMNS.iter().enumerate() {
                if data.string_columns.contains(&column) {
                    let values = unsafe { filters.values(info, index as u64)? };
                    if !values.is_empty() {
                        data.try_terms(&mut scope, column, values.into_iter().collect())?;
                    }
                }
            }
        }
        let (scan, threads) = match &binding.source {
            Source::Local(local) => {
                let plan = ScanPlan::new(&local.snapshot, &scope, data.fts.as_deref(), projection)?;
                let threads = binding.threads.min(plan.job_count().max(1) as u64);
                (
                    Scan::Local(LocalScan {
                        plan,
                        next: AtomicUsize::new(0),
                    }),
                    threads,
                )
            }
            Source::Remote(peer) => {
                let types = projection
                    .iter()
                    .map(|col| {
                        if col.number().is_some() {
                            UBIGINT
                        } else {
                            VARCHAR
                        }
                    })
                    .collect();
                let request = Request::Events {
                    scope,
                    fts: data.fts.clone(),
                    projection,
                };
                (Scan::Remote(Mutex::new(peer.scan(request, types)?)), 1)
            }
        };
        call!(table_function_init_global_set_max_threads(info, threads))?;
        transfer(scan, |ptr| {
            call!(table_function_init_global_set_global_state(info, ptr))
        })
    });
}

unsafe extern "C" fn init_local(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        transfer(Cursor::default(), |ptr| {
            call!(table_function_init_local_set_local_state(info, ptr))
        })
    });
}

unsafe extern "C" fn execute(info: Handle, _: Handle, error: *mut Handle) {
    callback(error, || {
        let mut scan = ptr::null_mut();
        let mut local = ptr::null_mut();
        let mut chunk = ptr::null_mut();
        call!(table_function_exec_get_global_state(info, &mut scan))?;
        call!(table_function_exec_get_local_state(info, &mut local))?;
        call!(table_function_exec_get_output_chunk(info, &mut chunk))?;
        let scan = unsafe { &*scan.cast::<Scan>() };
        let local = unsafe { &mut *local.cast::<Cursor>() };
        match scan {
            Scan::Local(scan) => scan.fill(local, chunk),
            Scan::Remote(scan) => scan
                .lock()
                .map_err(|_| anyhow::anyhow!("remote scan poisoned"))?
                .fill(chunk),
        }
    });
}

// DuckDB v2's documented 16-byte duckdb_v2_bytes slot in a VARCHAR vector.
#[repr(C)]
union StringSlot {
    inline: InlineString,
    indirect: IndirectString,
}
#[repr(C)]
#[derive(Clone, Copy)]
struct InlineString {
    len: u32,
    bytes: [u8; 12],
}
#[repr(C)]
#[derive(Clone, Copy)]
struct IndirectString {
    len: u32,
    prefix: [u8; 4],
    data: *const u8,
}
const _: () = assert!(std::mem::size_of::<StringSlot>() == 16);

pub(super) struct Output {
    vector: Handle,
    data: Handle,
    validity: *mut u64,
    arena: Handle,
}

impl Output {
    pub(super) fn open(chunk: Handle, index: usize, text: bool, capacity: usize) -> Result<Self> {
        let mut vector = ptr::null_mut();
        call!(data_chunk_get_vector(chunk, index as u64, &mut vector))?;
        call!(vector_set_size(vector, capacity as u64))?;
        let mut data = ptr::null_mut();
        let mut validity = ptr::null_mut();
        let mut arena = ptr::null_mut();
        call!(vector_get_data_mutable(vector, &mut data))?;
        call!(vector_flat_get_validity_mutable(vector, &mut validity))?;
        unsafe {
            for word in 0..capacity.div_ceil(64) {
                validity.add(word).write(u64::MAX);
            }
        }
        if text {
            call!(vector_get_arena(vector, &mut arena))?;
        }
        Ok(Self {
            vector,
            data,
            validity,
            arena,
        })
    }

    fn flag_null(&self, row: usize) {
        unsafe {
            *self.validity.add(row / 64) &= !(1 << (row % 64));
        }
    }

    pub(super) fn integer(&self, row: usize, value: Option<u64>) {
        if let Some(value) = value {
            unsafe {
                self.data.cast::<u64>().add(row).write(value);
            }
        } else {
            self.flag_null(row);
        }
    }

    pub(super) fn text(&self, row: usize, value: Option<&str>) -> Result<()> {
        let Some(value) = value else {
            self.flag_null(row);
            return Ok(());
        };
        let bytes = value.as_bytes();
        let len = u32::try_from(bytes.len()).context("event text exceeds a DuckDB VARCHAR")?;
        let slot = if bytes.len() <= 12 {
            let mut inline = InlineString {
                len,
                bytes: [0; 12],
            };
            inline.bytes[..bytes.len()].copy_from_slice(bytes);
            StringSlot { inline }
        } else {
            let mut data = ptr::null_mut();
            call!(arena_allocate(self.arena, u64::from(len), &mut data))?;
            unsafe {
                ptr::copy_nonoverlapping(bytes.as_ptr(), data, bytes.len());
            }
            let prefix = bytes[..4]
                .try_into()
                .expect("non-inline strings have four prefix bytes");
            StringSlot {
                indirect: IndirectString { len, prefix, data },
            }
        };
        unsafe {
            self.data.cast::<StringSlot>().add(row).write(slot);
        }
        Ok(())
    }

    pub(super) fn finish(&self, rows: usize) -> Result<()> {
        call!(vector_set_size(self.vector, rows as u64))
    }
}

impl LocalScan {
    fn fill(&self, local: &mut Cursor, chunk: Handle) -> Result<()> {
        let capacity = api().vector_size;
        let outputs = self
            .plan
            .projection()
            .iter()
            .enumerate()
            .map(|(i, &column)| Output::open(chunk, i, column.number().is_none(), capacity))
            .collect::<Result<Vec<_>>>()?;
        let row = self.plan.read(
            local,
            capacity,
            || Some(self.next.fetch_add(1, Ordering::Relaxed)),
            |row, column, value| match value {
                Cell::Integer(value) => {
                    outputs[column].integer(row, value);
                    Ok(())
                }
                Cell::Text(value) => outputs[column].text(row, value),
            },
        )?;
        if let Some(first) = outputs.first() {
            first.finish(row)?;
        }
        Ok(())
    }
}
