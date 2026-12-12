//! Subset of the DuckDB 2.0 C v2 ABI used by the local SQL connection.
//! Signatures follow the public duckdb_v2.h header. Its opaque pointer handles
//! share one representation here. The loader checks the supported releases
//! before resolving v2 symbols. The local runtime-filter extension is optional.
use anyhow::{Context, Result, ensure};
use libloading::Library;
use once_cell::sync::OnceCell;
use std::ffi::{CStr, OsStr, c_char, c_void};
use std::path::PathBuf;
use std::ptr;

pub(super) type Handle = *mut c_void;
type Bind = unsafe extern "C" fn(Handle, Handle, Handle, *mut Handle);
type Callback = unsafe extern "C" fn(Handle, Handle, *mut Handle);
pub(super) type Destroy = unsafe extern "C" fn(*mut Handle) -> u32;
type Parse200 = unsafe extern "C" fn(Handle, *const c_char, *mut Handle, *mut Handle) -> u32;
type Parse201 = unsafe extern "C" fn(Handle, *const c_char, bool, *mut Handle, *mut Handle) -> u32;
type LibraryVersion = unsafe extern "C" fn() -> *const c_char;
type EnableRuntimeStringFilters = unsafe extern "C" fn(Handle, bool, *mut Handle) -> u32;
type WrapTableFunction = unsafe extern "C" fn(Handle, *const Str, *mut Handle) -> u32;
type GetRuntimeStringFilter =
    unsafe extern "C" fn(Handle, u64, *mut *const Str, *mut u64, *mut Handle) -> u32;

enum Parser {
    V200(Parse200),
    V201(Parse201),
}

pub(super) struct RuntimeStringFilters {
    registration: RuntimeFilterRegistration,
    get: GetRuntimeStringFilter,
}

enum RuntimeFilterRegistration {
    Patched(EnableRuntimeStringFilters),
    Bridge {
        wrap: WrapTableFunction,
        _library: Library,
    },
}

fn packaged_filter_bridge() -> Option<PathBuf> {
    // Resolve Homebrew's bin symlink to the installed keg.
    let executable = std::env::current_exe().ok()?.canonicalize().ok()?;
    let prefix = executable.parent()?.parent()?;
    let name = format!(
        "{}memex_duckdb_filter_bridge{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    );
    let library = prefix.join("libexec").join(name);
    library.is_file().then_some(library)
}

impl RuntimeStringFilters {
    unsafe fn load_patched(library: &Library) -> Option<Self> {
        Some(Self {
            registration: RuntimeFilterRegistration::Patched(unsafe {
                *library
                    .get(b"duckdb_v2_table_function_set_runtime_string_filter_pushdown\0")
                    .ok()?
            }),
            get: unsafe {
                *library
                    .get(b"duckdb_v2_table_function_init_global_get_runtime_string_filter\0")
                    .ok()?
            },
        })
    }

    fn load_bridge(path: &OsStr, runtime_version: LibraryVersion) -> Result<Self> {
        let library = unsafe { Library::new(path) }
            .with_context(|| format!("loading DuckDB filter bridge {}", path.to_string_lossy()))?;
        let (compatible, wrap, get) = unsafe {
            (
                *library.get::<unsafe extern "C" fn(LibraryVersion) -> bool>(
                    b"memex_duckdb_bridge_compatible\0",
                )?,
                *library.get(b"memex_duckdb_wrap_table_function\0")?,
                *library.get(b"memex_duckdb_get_runtime_string_filter\0")?,
            )
        };
        ensure!(
            unsafe { compatible(runtime_version) },
            "the DuckDB filter bridge must be linked to the selected stock DuckDB 2.0.1 library"
        );
        Ok(Self {
            registration: RuntimeFilterRegistration::Bridge {
                wrap,
                _library: library,
            },
            get,
        })
    }

    pub fn enable(&self, function: Handle) -> Result<()> {
        if let RuntimeFilterRegistration::Patched(enable) = self.registration {
            let mut error = ptr::null_mut();
            let status = unsafe { enable(function, true, &mut error) };
            check(status, error, "enable runtime string filters")?;
        }
        Ok(())
    }

    pub fn wrap_registered(&self, connection: Handle, name: &str) -> Result<()> {
        if let RuntimeFilterRegistration::Bridge { wrap, .. } = self.registration {
            let mut error = ptr::null_mut();
            let status = unsafe { wrap(connection, &Str::new(name), &mut error) };
            check(status, error, "register native DuckDB scan adapter")?;
        }
        Ok(())
    }

    /// `info` is borrowed from the current global initialization callback.
    pub unsafe fn values(&self, info: Handle, column: u64) -> Result<Vec<String>> {
        let mut values = ptr::null();
        let mut count = 0;
        let mut error = ptr::null_mut();
        let status = unsafe { (self.get)(info, column, &mut values, &mut count, &mut error) };
        check(status, error, "get runtime string filter")?;
        if count == 0 {
            return Ok(Vec::new());
        }
        ensure!(!values.is_null(), "DuckDB returned a null filter array");
        let values = unsafe { std::slice::from_raw_parts(values, usize::try_from(count)?) };
        // Ignore the hint if any value cannot be represented as a Tantivy string.
        Ok(values
            .iter()
            .map(|value| unsafe { value.copy() })
            .collect::<Result<Vec<_>>>()
            .unwrap_or_default())
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Str {
    pub ptr: *const c_char,
    pub len: u64,
}

impl Str {
    pub fn new(value: &str) -> Self {
        Self {
            ptr: value.as_ptr().cast(),
            len: value.len() as u64,
        }
    }

    pub fn empty() -> Self {
        Self {
            ptr: ptr::null(),
            len: 0,
        }
    }

    /// The DuckDB owner of this view must still be live.
    pub unsafe fn copy(self) -> Result<String> {
        if self.len == 0 {
            return Ok(String::new());
        }
        ensure!(!self.ptr.is_null(), "DuckDB returned a null string pointer");
        let bytes = unsafe { std::slice::from_raw_parts(self.ptr.cast(), self.len as usize) };
        Ok(std::str::from_utf8(bytes)?.to_owned())
    }
}

#[repr(C)]
pub(super) struct Opaque {
    pub ptr: Handle,
    pub destroy: Option<unsafe extern "C" fn(Handle)>,
    pub equals: Option<unsafe extern "C" fn(Handle, Handle) -> bool>,
}

macro_rules! api {
    ($(fn $name:ident($($arg:ty),*);)+) => {
        pub(super) struct Api {
            $(pub $name: unsafe extern "C" fn($($arg),*) -> u32,)+
            parser: Parser,
            pub vector_size: usize,
            pub runtime_string_filters: Option<RuntimeStringFilters>,
            _library: Library,
        }

        impl Api {
            fn load(path: &OsStr) -> Result<Self> {
                // v2 symbols are unstable. Check the legacy version symbol first.
                let library = unsafe { Library::new(path) }
                    .with_context(|| format!("opening DuckDB library {}", path.to_string_lossy()))?;
                let get_version = unsafe { *library.get::<LibraryVersion>(b"duckdb_library_version\0")? };
                let version = unsafe {
                    let value = get_version();
                    ensure!(!value.is_null(), "DuckDB returned no version");
                    CStr::from_ptr(value).to_str()?.to_owned()
                };
                ensure!(
                    matches!(version.as_str(), "v2.0.0" | "v2.0.1"),
                    "unsupported DuckDB version {version}; memex sql supports 2.0.0 and 2.0.1"
                );
                Ok(Self {
                    $($name: unsafe {
                        *library.get(concat!("duckdb_v2_", stringify!($name), "\0").as_bytes())
                            .with_context(|| concat!("loading duckdb_v2_", stringify!($name)))?
                    },)+
                    // 2.0.1 added apply_invalidation_policy before the output arguments.
                    parser: unsafe {
                        if version == "v2.0.1" {
                            Parser::V201(*library.get(b"duckdb_v2_parse_sql\0")?)
                        } else {
                            Parser::V200(*library.get(b"duckdb_v2_parse_sql\0")?)
                        }
                    },
                    vector_size: unsafe {
                        let size = library.get::<unsafe extern "C" fn() -> u64>(b"duckdb_vector_size\0")?;
                        usize::try_from(size())?
                    },
                    runtime_string_filters: if let Some(path) = std::env::var_os("MEMEX_DUCKDB_FILTER_BRIDGE") {
                        ensure!(version == "v2.0.1", "the DuckDB filter bridge requires DuckDB 2.0.1");
                        Some(RuntimeStringFilters::load_bridge(&path, get_version)?)
                    } else if version == "v2.0.1" {
                        unsafe { RuntimeStringFilters::load_patched(&library) }
                            .or_else(|| {
                                let path = packaged_filter_bridge()?;
                                RuntimeStringFilters::load_bridge(path.as_os_str(), get_version).ok()
                            })
                    } else {
                        None
                    },
                    _library: library,
                })
            }
        }
    };
}

api! {
    fn environment_create(*mut Handle, *mut Handle);
    fn environment_destroy(*mut Handle);
    fn instance_create(Handle, *mut Handle, *mut Handle);
    fn instance_destroy(*mut Handle);
    fn connection_create(Handle, *mut Handle, *mut Handle);
    fn connection_destroy(*mut Handle);
    fn connection_get_factory(Handle, *mut Handle, *mut Handle);
    fn connection_register_table_function(Handle, Handle, *mut Handle);
    fn context_get_factory(Handle, *mut Handle, *mut Handle);
    fn statement_iterator_next(Handle, *mut Handle, *mut Handle);
    fn statement_iterator_destroy(*mut Handle);
    fn sql_statement_get_type(Handle, *mut u32, *mut Handle);
    fn sql_statement_destroy(*mut Handle);
    fn statement_execute(Handle, Handle, *const Str, *const Handle, u64, *mut Handle, *mut Handle);
    fn result_drain(Handle, *mut u64, *mut Handle);
    fn result_destroy(*mut Handle);
    fn result_get_schema(Handle, *mut Handle, *mut Handle);
    fn result_fetch_chunk(Handle, *mut Handle, *mut Handle);
    fn schema_destroy(*mut Handle);
    fn schema_get_count(Handle, *mut u64, *mut Handle);
    fn schema_get_field(Handle, u64, *mut Str, *mut Handle, *mut Handle);
    fn logical_type_get_id(Handle, *mut u32, *mut Handle);
    fn logical_type_destroy(*mut Handle);
    fn factory_create_type_from_id(Handle, u32, *const Str, *const Handle, u64, *mut Handle, *mut Handle);
    fn table_function_create(Handle, *mut Handle, *mut Handle);
    fn table_function_destroy(*mut Handle);
    fn table_function_set_name(Handle, *const Str, *mut Handle);
    fn table_function_set_user_data(Handle, *mut Opaque, *mut Handle);
    fn table_function_get_signature(Handle, *mut Handle, *mut Handle);
    fn function_signature_add_parameter(Handle, *const Str, Handle, Handle, u32, *mut Handle);
    fn function_bind_get_arg_value(Handle, u64, *mut Handle, *mut Handle);
    fn table_function_set_bind_callback(Handle, Bind, *mut Handle);
    fn table_function_set_init_global_callback(Handle, Callback, *mut Handle);
    fn table_function_set_init_local_callback(Handle, Callback, *mut Handle);
    fn table_function_set_exec_callback(Handle, Callback, *mut Handle);
    fn table_function_set_projection_pushdown(Handle, bool, *mut Handle);
    fn table_function_set_filter_pushdown_callback(Handle, Callback, *mut Handle);
    fn function_bind_get_user_data(Handle, *mut *mut c_void, *mut Handle);
    fn function_bind_set_bind_data(Handle, *mut Opaque, *mut Handle);
    fn table_function_bind_add_result_column(Handle, *const Str, Handle, *mut Handle);
    fn table_function_bind_set_cardinality(Handle, u64, bool, *mut Handle);
    fn table_function_filter_pushdown_get_bind_data(Handle, *mut *mut c_void, *mut Handle);
    fn table_function_filter_pushdown_get_filter_count(Handle, *mut u64, *mut Handle);
    fn table_function_filter_pushdown_get_filter(Handle, u64, *mut Handle, *mut Handle);
    fn table_function_filter_pushdown_get_column_index(Handle, u64, *mut u64, *mut Handle);
    fn table_function_filter_pushdown_accept(Handle, u64, *mut Handle);
    fn expression_get_type(Handle, *mut u32, *mut Handle);
    fn expression_get_return_type(Handle, *mut Handle, *mut Handle);
    fn expression_get_child_count(Handle, *mut u64, *mut Handle);
    fn expression_get_child(Handle, u64, *mut Handle, *mut Handle);
    fn expression_function_get_name(Handle, *mut Str, *mut Handle);
    fn expression_column_ref_get_index(Handle, *mut u64, *mut Handle);
    fn expression_constant_get_value(Handle, *mut Handle, *mut Handle);
    fn table_function_init_global_get_user_data(Handle, *mut *mut c_void, *mut Handle);
    fn table_function_init_global_get_bind_data(Handle, *mut *mut c_void, *mut Handle);
    fn table_function_init_global_get_column_count(Handle, *mut u64, *mut Handle);
    fn table_function_init_global_get_column_index(Handle, u64, *mut u64, *mut Handle);
    fn table_function_init_global_set_max_threads(Handle, u64, *mut Handle);
    fn table_function_init_global_set_global_state(Handle, *mut Opaque, *mut Handle);
    fn table_function_init_local_set_local_state(Handle, *mut Opaque, *mut Handle);
    fn table_function_exec_get_global_state(Handle, *mut *mut c_void, *mut Handle);
    fn table_function_exec_get_local_state(Handle, *mut *mut c_void, *mut Handle);
    fn table_function_exec_get_output_chunk(Handle, *mut Handle, *mut Handle);
    fn data_chunk_destroy(*mut Handle);
    fn data_chunk_get_size(Handle, *mut u64, *mut Handle);
    fn data_chunk_get_vector(Handle, u64, *mut Handle, *mut Handle);
    fn vector_set_size(Handle, u64, *mut Handle);
    fn vector_get_value(Handle, u64, *mut Handle, *mut Handle);
    fn value_create_varchar(Handle, *const Str, *mut Handle, *mut Handle);
    fn vector_get_data_mutable(Handle, *mut *mut c_void, *mut Handle);
    fn vector_flat_get_validity_mutable(Handle, *mut *mut u64, *mut Handle);
    fn vector_get_arena(Handle, *mut Handle, *mut Handle);
    fn arena_allocate(Handle, u64, *mut *mut u8, *mut Handle);
    fn value_destroy(*mut Handle);
    fn value_is_null(Handle, *mut bool, *mut Handle);
    fn value_get_varchar(Handle, *mut Str, *mut Handle);
    fn value_get_ubigint(Handle, *mut u64, *mut Handle);
    fn value_get_bigint(Handle, *mut i64, *mut Handle);
    fn logical_type_is_equal(Handle, Handle, *mut bool, *mut Handle);
    fn value_get_bool(Handle, *mut bool, *mut Handle);
    fn value_to_string(Handle, *mut c_char, u64, *mut u64, *mut Handle);
    fn error_info_get_text(Handle, *mut Str);
    fn error_info_destroy(*mut Handle);
    fn error_info_set_code(Handle, u32);
    fn error_info_set_text(Handle, *const Str);
}

pub(super) fn parse(connection: Handle, sql: &CStr, iterator: &mut Owned) -> Result<()> {
    let mut error = ptr::null_mut();
    let status = unsafe {
        match api().parser {
            Parser::V200(parse) => parse(connection, sql.as_ptr(), iterator.slot(), &mut error),
            Parser::V201(parse) => {
                parse(connection, sql.as_ptr(), true, iterator.slot(), &mut error)
            }
        }
    };
    check(status, error, "parse_sql")
}

static API: OnceCell<Api> = OnceCell::new();

fn library_setup() -> String {
    #[cfg(target_os = "macos")]
    let install = "Run brew install duckdb, or download DuckDB's macOS shared library.";
    #[cfg(target_os = "windows")]
    let install = "Download DuckDB's Windows shared-library archive and extract duckdb.dll.";
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    let install =
        "Download DuckDB's shared-library archive for your architecture and extract libduckdb.so.";
    format!(
        "Could not load a DuckDB shared library compatible with memex sql (2.0.1 or 2.0.0).\n\
         {install}\n\
         https://github.com/duckdb/duckdb/releases/tag/v2.0.1\n\
         Use --library <path> or set MEMEX_DUCKDB_LIBRARY to the full path of the shared library."
    )
}

pub(super) fn initialize(path: Option<&std::path::Path>) -> Result<&'static Api> {
    API.get_or_try_init(|| {
        if let Some(path) = path {
            return Api::load(path.as_os_str()).with_context(library_setup);
        }
        if let Some(path) = std::env::var_os("MEMEX_DUCKDB_LIBRARY") {
            return Api::load(&path).with_context(library_setup);
        }
        #[cfg(target_os = "macos")]
        let candidates = [
            "libduckdb.dylib",
            "/opt/homebrew/opt/duckdb/lib/libduckdb.dylib",
            "/usr/local/opt/duckdb/lib/libduckdb.dylib",
        ]
        .as_slice();
        #[cfg(target_os = "windows")]
        let candidates = ["duckdb.dll", "libduckdb.dll"].as_slice();
        #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
        let candidates = ["libduckdb.so", "libduckdb.so.2.0", "libduckdb.so.2"].as_slice();

        let mut errors = Vec::new();
        if let Some(path) = option_env!("MEMEX_DUCKDB_DYLIB_PATH") {
            match Api::load(OsStr::new(path)) {
                Ok(api) => return Ok(api),
                Err(error) => errors.push(format!("{error:#}")),
            }
        }
        for candidate in candidates {
            match Api::load(OsStr::new(candidate)) {
                Ok(api) => return Ok(api),
                Err(error) => errors.push(format!("{error:#}")),
            }
        }
        Err(anyhow::anyhow!(errors.join("\n"))).with_context(library_setup)
    })
}

pub(super) fn api() -> &'static Api {
    API.get()
        .expect("the DuckDB ABI is loaded before its callbacks run")
}

pub(super) struct Owned {
    handle: Handle,
    destroy: Destroy,
}

impl Owned {
    pub fn new(destroy: Destroy) -> Self {
        Self {
            handle: ptr::null_mut(),
            destroy,
        }
    }

    pub fn slot(&mut self) -> *mut Handle {
        &mut self.handle
    }

    pub fn raw(&self) -> Handle {
        self.handle
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe {
                (self.destroy)(&mut self.handle);
            }
        }
    }
}

pub(super) fn check(status: u32, mut error: Handle, operation: &str) -> Result<()> {
    if error.is_null() {
        ensure!(status == 0, "DuckDB {operation} failed (code {status})");
        return Ok(());
    }
    let api = api();
    let mut message = Str::empty();
    unsafe {
        (api.error_info_get_text)(error, &mut message);
    }
    let message = unsafe { message.copy() };
    unsafe {
        (api.error_info_destroy)(&mut error);
    }
    ensure!(status == 0, "DuckDB {operation}: {}", message?);
    Ok(())
}

pub(super) unsafe fn set_callback_error(error: *mut Handle, text: &str) {
    if !error.is_null() && !unsafe { (*error).is_null() } {
        let api = api();
        unsafe {
            // DUCKDB_V2_ERROR_IO_GENERAL. A failed reader (e.g. SSH timeout)
            // is not a DuckDB internal assertion.
            (api.error_info_set_code)(*error, 1004);
            (api.error_info_set_text)(*error, &Str::new(text));
        }
    }
}

macro_rules! call {
    ($name:ident($($arg:expr),* $(,)?)) => {{
        let mut error = std::ptr::null_mut();
        let status = unsafe { ($crate::sql::duckdb::api().$name)($($arg,)* &mut error) };
        $crate::sql::duckdb::check(status, error, stringify!($name))
    }};
}

pub(super) use call;

pub(super) const BOOLEAN: u32 = 10;
pub(super) const BIGINT: u32 = 14;
pub(super) const VARCHAR: u32 = 25;
pub(super) const UBIGINT: u32 = 31;
pub(super) const SELECT: u32 = 1;
pub(super) const EXPLAIN: u32 = 14;
