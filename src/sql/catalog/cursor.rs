use super::super::duckdb::{Handle, VARCHAR, api};
use super::super::scan::Output;
use super::Parameter;
use crate::sql_index::Cell;
use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, ffi};
use std::ffi::{CStr, CString, c_int};
use std::ptr::{self, NonNull};
use std::slice;
use std::str;
use std::sync::{Arc, Mutex};

pub(in crate::sql) struct Scan {
    // Statements share the catalog transaction. Every use of SQLite is serialized through
    // this mutex, and the Arc keeps the connection alive until after statement finalization.
    snapshot: Arc<Mutex<Connection>>,
    statement: NonNull<ffi::sqlite3_stmt>,
    projection: Vec<(&'static str, u32)>,
    finished: bool,
}

impl Scan {
    pub fn open(
        snapshot: Arc<Mutex<Connection>>,
        sql: &str,
        values: &[Parameter],
        projection: Vec<(&'static str, u32)>,
    ) -> Result<Self> {
        let statement = {
            let connection = snapshot
                .lock()
                .map_err(|_| anyhow!("Memex session catalog lock poisoned"))?;
            let sql = CString::new(sql)?;
            let mut statement = ptr::null_mut();
            // The generated SQL has no data values. SQLite owns the statement and copies SQL as needed.
            let status = unsafe {
                ffi::sqlite3_prepare_v2(
                    connection.handle(),
                    sql.as_ptr(),
                    -1,
                    &mut statement,
                    ptr::null_mut(),
                )
            };
            if status != ffi::SQLITE_OK {
                return Err(sqlite_error(&connection, status))
                    .context("preparing Memex session scan");
            }
            NonNull::new(statement).context("SQLite returned no session scan statement")?
        };
        let scan = Self {
            snapshot,
            statement,
            projection,
            finished: false,
        };
        scan.bind(values)?;
        Ok(scan)
    }

    fn bind(&self, values: &[Parameter]) -> Result<()> {
        let connection = self
            .snapshot
            .lock()
            .map_err(|_| anyhow!("Memex session catalog lock poisoned"))?;
        let statement = self.statement.as_ptr();
        for (offset, value) in values.iter().enumerate() {
            let index = c_int::try_from(offset + 1)?;
            // SQLite copies text parameters before returning, including embedded suffix bytes.
            let status = unsafe {
                match value {
                    Parameter::Integer(value) => ffi::sqlite3_bind_int64(statement, index, *value),
                    Parameter::Text(value) => ffi::sqlite3_bind_text(
                        statement,
                        index,
                        value.as_ptr().cast(),
                        c_int::try_from(value.len())?,
                        ffi::SQLITE_TRANSIENT(),
                    ),
                }
            };
            if status != ffi::SQLITE_OK {
                return Err(sqlite_error(&connection, status))
                    .context("binding Memex session scan parameters");
            }
        }
        Ok(())
    }

    pub fn fill(&mut self, chunk: Handle) -> Result<()> {
        let capacity = api().vector_size;
        let outputs = self
            .projection
            .iter()
            .enumerate()
            .map(|(index, &(_, kind))| Output::open(chunk, index, kind == VARCHAR, capacity))
            .collect::<Result<Vec<_>>>()?;
        let rows = self.read(capacity, |row, column, value| match value {
            Cell::Text(value) => outputs[column].text(row, value),
            Cell::Integer(value) => {
                outputs[column].integer(row, value);
                Ok(())
            }
        })?;
        outputs[0].finish(rows)
    }

    pub fn read(
        &mut self,
        capacity: usize,
        mut write: impl FnMut(usize, usize, Cell<'_>) -> Result<()>,
    ) -> Result<usize> {
        let mut rows = 0;
        if !self.finished {
            let connection = self
                .snapshot
                .lock()
                .map_err(|_| anyhow!("Memex session catalog lock poisoned"))?;
            let statement = self.statement.as_ptr();
            while rows < capacity {
                match unsafe { ffi::sqlite3_step(statement) } {
                    ffi::SQLITE_ROW => {}
                    ffi::SQLITE_DONE => {
                        self.finished = true;
                        break;
                    }
                    status => {
                        return Err(sqlite_error(&connection, status))
                            .context("reading Memex session scan");
                    }
                }
                for (index, &(name, kind)) in self.projection.iter().enumerate() {
                    let column = c_int::try_from(index)?;
                    // SQLite's text view is valid on this row. DuckDB copies it before the next step.
                    let storage_class = unsafe { ffi::sqlite3_column_type(statement, column) };
                    match (kind, storage_class) {
                        (VARCHAR, ffi::SQLITE_NULL) => write(rows, index, Cell::Text(None))?,
                        (VARCHAR, ffi::SQLITE_TEXT) => {
                            let ptr = unsafe { ffi::sqlite3_column_text(statement, column) };
                            let len =
                                unsafe { ffi::sqlite3_column_bytes(statement, column) } as usize;
                            let ptr = NonNull::new(ptr.cast_mut())
                                .context("SQLite returned no session text")?;
                            let bytes = unsafe { slice::from_raw_parts(ptr.as_ptr(), len) };
                            write(rows, index, Cell::Text(Some(str::from_utf8(bytes)?)))?;
                        }
                        (_, ffi::SQLITE_NULL) => write(rows, index, Cell::Integer(None))?,
                        (_, ffi::SQLITE_INTEGER) => {
                            let value = unsafe { ffi::sqlite3_column_int64(statement, column) };
                            write(rows, index, Cell::Integer(Some(value.cast_unsigned())))?;
                        }
                        _ => bail!("unexpected SQLite storage type for session column {name}"),
                    }
                }
                rows += 1;
            }
        }
        Ok(rows)
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        let _connection = self
            .snapshot
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        unsafe {
            ffi::sqlite3_finalize(self.statement.as_ptr());
        }
    }
}

fn sqlite_error(connection: &Connection, code: c_int) -> rusqlite::Error {
    // The caller holds the connection lock. The error message is copied before any other SQLite call.
    let message = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(connection.handle())) };
    rusqlite::Error::SqliteFailure(
        ffi::Error::new(code),
        Some(message.to_string_lossy().into_owned()),
    )
}
