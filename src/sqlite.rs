//! Read-only SQLite helpers that tolerate WAL databases whose `-wal`/`-shm`
//! sidecars were removed on clean close.
//!
//! Apple's system `libsqlite3.dylib` (linked by Homebrew builds via
//! `uses_from_macos "sqlite"`) refuses to create a `-shm` index on
//! `SQLITE_OPEN_READ_ONLY` connections and fails the first statement with
//! `SQLITE_CANTOPEN` (14) whenever a WAL-mode database has no sidecars.
//! Standard SQLite fails with `SQLITE_READONLY_DIRECTORY` (1544) when opening
//! such a database inside a read-only directory.
//!
//! To preserve SQLite's WAL locking and snapshot guarantees:
//! - Never probe the database file itself through `std::fs::File` (closing a
//!   separate descriptor in the same process cancels POSIX `fcntl` advisory
//!   locks held by other SQLite connections).
//! - Try a plain read-only open first, independently for the main database and
//!   any attached database, so a hot rollback journal on either database fails
//!   with `SQLITE_READONLY_ROLLBACK` without running recovery.
//! - On `SQLITE_CANTOPEN`, retry with `SQLITE_OPEN_READ_WRITE` (never
//!   `SQLITE_OPEN_CREATE`), `SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE`, and
//!   `PRAGMA query_only = ON` so normal WAL locking works without writing or
//!   checkpointing on close. When an attached database requires a writable
//!   retry while `main` opened read-only, reopen `main` read-write first so
//!   SQLite permits `ATTACH ...?mode=rw`.
//! - Only when a database's file or parent directory is verified read-only (or
//!   SQLite reports `SQLITE_READONLY_DIRECTORY`) and no `-wal`/`-shm`/`-journal`
//!   sidecars exist beside its canonicalized path do we open that specific
//!   database with `immutable=1`.

use rusqlite::{Connection, Error, ErrorCode, OpenFlags, OptionalExtension, config::DbConfig};
use std::path::Path;
use std::time::Duration;

const NO_MUTEX: OpenFlags = OpenFlags::SQLITE_OPEN_NO_MUTEX;

/// Open a SQLite database for read-only queries with `PRAGMA query_only = ON`.
pub(crate) fn open_read_only(
    path: &Path,
    busy_timeout: Option<Duration>,
) -> rusqlite::Result<Connection> {
    open_read_only_with_attach(path, None, busy_timeout, true)
}

/// Open a SQLite database (and optionally attach a second database under
/// `schema`) for read-only queries.
///
/// When `query_only` is `false`, the caller must enable `PRAGMA query_only = ON`
/// itself once any post-attach `TEMP` schema setup has completed.
pub(crate) fn open_read_only_with_attach(
    path: &Path,
    attach: Option<(&Path, &str)>,
    busy_timeout: Option<Duration>,
    query_only: bool,
) -> rusqlite::Result<Connection> {
    let has_attach = attach.is_some();
    let (mut conn, mut main_mode) = open_main_with_fallback(path, has_attach, busy_timeout)?;

    if let Some((attach_path, schema)) = attach {
        // Always probe the attached database read-only first, even if `main`
        // required a writable fallback, so a hot rollback journal on the
        // attached database is never recovered.
        match try_attach(&conn, attach_path, schema, OpenMode::ReadOnly) {
            Ok(()) => {}
            Err(err) if is_readonly_directory(&err) => {
                if can_open_immutable(attach_path, true) {
                    try_attach(&conn, attach_path, schema, OpenMode::Immutable)?;
                } else {
                    return Err(err);
                }
            }
            Err(err) if is_attach_cantopen(&err) && attach_path.is_file() => {
                // If `main` opened read-only, SQLite forbids `ATTACH ...?mode=rw`
                // on that connection; upgrade `main` to read-write first if the
                // main database is writable. An `Immutable` main connection is
                // already opened with `SQLITE_OPEN_READ_WRITE` + `mode=ro&immutable=1`
                // so it can attach a writable database directly.
                if main_mode == OpenMode::ReadOnly {
                    match open_main_configured(path, true, OpenMode::ReadWrite, busy_timeout) {
                        Ok(upgraded) => {
                            conn = upgraded;
                            main_mode = OpenMode::ReadWrite;
                        }
                        Err(upgrade_err) if is_rw_permission_failure(&upgrade_err, true) => {
                            // `main` is in a read-only location; keep the working
                            // `ReadOnly` main connection and only try immutable
                            // attach if `attach_path` itself qualifies.
                        }
                        Err(upgrade_err) => return Err(upgrade_err),
                    }
                }

                if main_mode != OpenMode::ReadOnly {
                    match try_attach(&conn, attach_path, schema, OpenMode::ReadWrite) {
                        Ok(()) => {}
                        Err(rw_err) if is_rw_permission_failure(&rw_err, true) => {
                            let explicit_ro = is_readonly_directory(&rw_err)
                                || is_explicit_readonly_code(&rw_err);
                            if can_open_immutable(attach_path, explicit_ro) {
                                try_attach(&conn, attach_path, schema, OpenMode::Immutable)?;
                            } else {
                                return Err(rw_err);
                            }
                        }
                        Err(rw_err) => return Err(rw_err),
                    }
                } else if can_open_immutable(attach_path, false) {
                    try_attach(&conn, attach_path, schema, OpenMode::Immutable)?;
                } else {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    }

    if query_only {
        conn.pragma_update(None, "query_only", true)?;
    }
    Ok(conn)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenMode {
    ReadOnly,
    ReadWrite,
    Immutable,
}

fn open_main_with_fallback(
    path: &Path,
    has_attach: bool,
    busy_timeout: Option<Duration>,
) -> rusqlite::Result<(Connection, OpenMode)> {
    let err = match open_main_configured(path, has_attach, OpenMode::ReadOnly, busy_timeout) {
        Ok(conn) => return Ok((conn, OpenMode::ReadOnly)),
        Err(err) => err,
    };

    if !path.is_file() {
        return Err(err);
    }

    if is_readonly_directory(&err) {
        if can_open_immutable(path, true) {
            return open_main_configured(path, has_attach, OpenMode::Immutable, busy_timeout)
                .map(|conn| (conn, OpenMode::Immutable));
        }
        return Err(err);
    }

    if !is_wal_cantopen(&err) {
        return Err(err);
    }

    match open_main_configured(path, has_attach, OpenMode::ReadWrite, busy_timeout) {
        Ok(conn) => Ok((conn, OpenMode::ReadWrite)),
        Err(rw_err) if is_rw_permission_failure(&rw_err, false) => {
            let explicit_ro = is_readonly_directory(&rw_err) || is_explicit_readonly_code(&rw_err);
            if can_open_immutable(path, explicit_ro) {
                return open_main_configured(path, has_attach, OpenMode::Immutable, busy_timeout)
                    .map(|conn| (conn, OpenMode::Immutable));
            }
            Err(rw_err)
        }
        Err(rw_err) => Err(rw_err),
    }
}

fn open_main_configured(
    path: &Path,
    has_attach: bool,
    mode: OpenMode,
    busy_timeout: Option<Duration>,
) -> rusqlite::Result<Connection> {
    let conn = open_main(path, has_attach, mode)?;
    if let Some(timeout) = busy_timeout {
        conn.busy_timeout(timeout)?;
    }
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    probe_readable(&conn, "main")?;
    Ok(conn)
}

fn open_main(path: &Path, has_attach: bool, mode: OpenMode) -> rusqlite::Result<Connection> {
    match (mode, has_attach) {
        (OpenMode::ReadOnly, false) => {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | NO_MUTEX)
        }
        (OpenMode::ReadWrite, false) => {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE | NO_MUTEX)
        }
        (OpenMode::ReadOnly, true) => {
            let uri = file_uri(path, "mode=ro").ok_or_else(|| cant_open(path))?;
            Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_ONLY | NO_MUTEX | OpenFlags::SQLITE_OPEN_URI,
            )
        }
        (OpenMode::ReadWrite, true) => {
            let uri = file_uri(path, "mode=rw").ok_or_else(|| cant_open(path))?;
            Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_WRITE | NO_MUTEX | OpenFlags::SQLITE_OPEN_URI,
            )
        }
        (OpenMode::Immutable, true) => {
            let uri = file_uri(path, "mode=ro&immutable=1").ok_or_else(|| cant_open(path))?;
            // Keep connection-level READ_WRITE so `ATTACH ...?mode=rw` remains
            // permitted when the attached database lives in a writable location
            // (e.g. via symlink), while `mode=ro&immutable=1` keeps `main`
            // read-only and immutable.
            Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_WRITE | NO_MUTEX | OpenFlags::SQLITE_OPEN_URI,
            )
        }
        (OpenMode::Immutable, false) => {
            let uri = file_uri(path, "mode=ro&immutable=1").ok_or_else(|| cant_open(path))?;
            Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_ONLY | NO_MUTEX | OpenFlags::SQLITE_OPEN_URI,
            )
        }
    }
}

fn try_attach(
    conn: &Connection,
    path: &Path,
    schema: &str,
    mode: OpenMode,
) -> rusqlite::Result<()> {
    let query = match mode {
        OpenMode::ReadOnly => "mode=ro",
        OpenMode::ReadWrite => "mode=rw",
        OpenMode::Immutable => "mode=ro&immutable=1",
    };
    let uri = file_uri(path, query).ok_or_else(|| cant_open(path))?;
    conn.execute(&format!("ATTACH DATABASE ?1 AS {schema}"), [uri])?;
    match probe_readable(conn, schema) {
        Ok(()) => Ok(()),
        Err(err) => {
            conn.execute(&format!("DETACH DATABASE {schema}"), [])?;
            Err(err)
        }
    }
}

/// Whether `path` may safely fall back to `immutable=1`: the location must be
/// verified non-writable (either via an explicit SQLite read-only error or an
/// OS writability check) and no `-wal`, `-shm`, or `-journal` sidecars may
/// exist beside the canonicalized path.
fn can_open_immutable(path: &Path, explicit_sqlite_readonly: bool) -> bool {
    let Ok(canonical) = std::fs::canonicalize(path) else {
        return false;
    };
    if !(explicit_sqlite_readonly || is_read_only_location(&canonical)) {
        return false;
    }
    matches!(sidecars_absent_canonical(&canonical), Ok(true))
}

/// Confirm that no `-wal`, `-shm`, or `-journal` sidecar exists beside the
/// already-canonicalized database path, without opening the database file.
fn sidecars_absent_canonical(canonical: &Path) -> std::io::Result<bool> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = canonical.as_os_str().to_owned();
        sidecar.push(suffix);
        if Path::new(&sidecar).try_exists()? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(unix)]
fn is_read_only_location(canonical: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let lacks_write = |target: &Path| {
        let Ok(cstr) = CString::new(target.as_os_str().as_bytes()) else {
            return false;
        };
        // Check effective process write access without opening the file.
        if unsafe { libc::access(cstr.as_ptr(), libc::W_OK) } == 0 {
            return false;
        }
        matches!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EACCES | libc::EROFS | libc::EPERM)
        )
    };

    lacks_write(canonical) || canonical.parent().is_some_and(lacks_write)
}

#[cfg(not(unix))]
fn is_read_only_location(canonical: &Path) -> bool {
    std::fs::metadata(canonical)
        .map(|meta| meta.permissions().readonly())
        .unwrap_or(false)
}

fn probe_readable(conn: &Connection, schema: &str) -> rusqlite::Result<()> {
    conn.query_row(
        &format!("SELECT 1 FROM {schema}.sqlite_master LIMIT 1"),
        [],
        |_| Ok(()),
    )
    .optional()?;
    Ok(())
}

fn is_wal_cantopen(error: &Error) -> bool {
    matches!(
        error,
        Error::SqliteFailure(err, _) if err.code == ErrorCode::CannotOpen
    )
}

fn is_readonly_directory(error: &Error) -> bool {
    matches!(
        error,
        Error::SqliteFailure(err, _)
            if err.extended_code.get() == rusqlite::ffi::SQLITE_READONLY_DIRECTORY
    )
}

fn is_explicit_readonly_code(error: &Error) -> bool {
    matches!(
        error,
        Error::SqliteFailure(err, _)
            if err.extended_code.get() == rusqlite::ffi::SQLITE_READONLY
                || err.extended_code.get() == rusqlite::ffi::SQLITE_READONLY_CANTINIT
    )
}

fn is_attach_cantopen(error: &Error) -> bool {
    is_wal_cantopen(error)
        || matches!(
            error,
            Error::SqliteFailure(err, Some(message))
                if err.extended_code.get() == rusqlite::ffi::SQLITE_ERROR
                    && message.contains("unable to open database")
        )
}

fn is_rw_permission_failure(error: &Error, has_attach: bool) -> bool {
    if is_readonly_directory(error) || is_explicit_readonly_code(error) {
        return true;
    }
    if has_attach {
        is_attach_cantopen(error)
    } else {
        is_wal_cantopen(error)
    }
}

fn cant_open(path: &Path) -> Error {
    Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
        Some(format!("unable to open database file: {}", path.display())),
    )
}

fn file_uri(path: &Path, query: &str) -> Option<String> {
    let absolute = std::path::absolute(path).ok()?;
    if let Ok(mut uri) = url::Url::from_file_path(&absolute) {
        if let Some(host) = uri.host_str()
            && !host.is_empty()
        {
            // SQLite rejects `file://server/share/...` unless compiled with
            // SQLITE_ALLOW_URI_AUTHORITY (and strips `localhost` authority,
            // losing UNC semantics); encode UNC paths with an empty authority
            // (`file://///server/share/...`) instead.
            return Some(format!("file://///{host}{}?{query}", uri.path()));
        }
        uri.set_query(Some(query));
        return Some(uri.into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let mut out = String::from("file://");
        for &byte in absolute.as_os_str().as_bytes() {
            match byte {
                b'/' | b'-' | b'.' | b'_' | b'~' | b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' => {
                    out.push(byte as char)
                }
                _ => out.push_str(&format!("%{byte:02X}")),
            }
        }
        out.push('?');
        out.push_str(query);
        Some(out)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn sidecars_absent(path: &Path) -> std::io::Result<bool> {
        sidecars_absent_canonical(&std::fs::canonicalize(path)?)
    }

    fn remove_wal_sidecars(path: &Path) {
        for suffix in ["-wal", "-shm"] {
            let mut sidecar = path.as_os_str().to_owned();
            sidecar.push(suffix);
            let _ = fs::remove_file(Path::new(&sidecar));
        }
    }

    fn create_wal_db(path: &Path, table: &str, value: i64) {
        let conn = Connection::open(path).expect("create db");
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE {table} (v INTEGER NOT NULL);
             INSERT INTO {table} VALUES ({value});"
        ))
        .expect("populate wal db");
        drop(conn);
        // Simulate standard SQLite's clean-close sidecar removal even when
        // tests run against Apple's SQLite (which retains empty sidecars).
        remove_wal_sidecars(path);
        assert!(sidecars_absent(path).unwrap());
    }

    fn create_hot_journal_db(path: &Path, table: &str) -> std::path::PathBuf {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE {table} (v INTEGER NOT NULL); INSERT INTO {table} VALUES (1);"
        ))
        .unwrap();
        drop(conn);

        let mut journal = path.as_os_str().to_owned();
        journal.push("-journal");
        let journal = std::path::PathBuf::from(journal);
        let mut header = vec![0u8; 512];
        header[..8].copy_from_slice(&[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]);
        fs::write(&journal, &header).unwrap();
        journal
    }

    #[test]
    fn open_read_only_reads_wal_without_sidecars_and_rejects_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        create_wal_db(&db, "items", 42);

        let conn = open_read_only(&db, Some(Duration::from_secs(1))).expect("open ro store");
        let value: i64 = conn
            .query_row("SELECT v FROM items", [], |row| row.get(0))
            .expect("query wal store");
        assert_eq!(value, 42);
        assert!(
            conn.execute("INSERT INTO items VALUES (99)", []).is_err(),
            "read-only store must reject writes"
        );
    }

    #[test]
    fn open_read_only_with_attach_reads_wal_without_sidecars_and_rejects_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let main_db = tmp.path().join("main.sqlite");
        let meta_db = tmp.path().join("session-metadata.sqlite");
        create_wal_db(&main_db, "items", 1);
        create_wal_db(&meta_db, "meta", 7);

        let conn = open_read_only_with_attach(
            &main_db,
            Some((&meta_db, "user_meta")),
            Some(Duration::from_secs(1)),
            true,
        )
        .expect("open attached wal");

        let value: i64 = conn
            .query_row("SELECT v FROM user_meta.meta", [], |row| row.get(0))
            .expect("query attached wal");
        assert_eq!(value, 7);
        assert!(
            conn.execute("INSERT INTO user_meta.meta VALUES (8)", [])
                .is_err(),
            "attached read-only store must reject writes"
        );
    }

    #[test]
    fn mixed_sidecar_attach_observes_subsequent_commits() {
        let tmp = tempfile::tempdir().unwrap();
        let main_db = tmp.path().join("analytics.sqlite");
        let meta_db = tmp.path().join("session-metadata.sqlite");
        create_wal_db(&main_db, "items", 1);
        create_wal_db(&meta_db, "meta", 7);

        // Hold `main_db` open with an uncheckpointed WAL commit so its sidecars
        // exist while `meta_db` has none. Opening must not fall back to
        // `immutable=1` for `meta_db`: later commits to `meta_db` must appear.
        let main_writer = Connection::open(&main_db).unwrap();
        main_writer
            .execute_batch("PRAGMA wal_autocheckpoint = 0; INSERT INTO items VALUES (2);")
            .unwrap();
        assert!(!sidecars_absent(&main_db).unwrap());
        assert!(sidecars_absent(&meta_db).unwrap());

        let reader = open_read_only_with_attach(
            &main_db,
            Some((&meta_db, "user_meta")),
            Some(Duration::from_secs(1)),
            true,
        )
        .expect("open mixed-sidecar attached wal");
        let initial: i64 = reader
            .query_row("SELECT count(*) FROM user_meta.meta", [], |row| row.get(0))
            .unwrap();
        assert_eq!(initial, 1);

        let meta_writer = Connection::open(&meta_db).unwrap();
        meta_writer
            .execute("INSERT INTO meta VALUES (8)", [])
            .unwrap();

        let after: i64 = reader
            .query_row("SELECT count(*) FROM user_meta.meta", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            after, 2,
            "attached metadata must use normal WAL locking, not immutable=1"
        );
        drop(meta_writer);
        drop(main_writer);
    }

    #[test]
    fn open_read_only_with_attach_handles_uri_metacharacters_and_missing_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("state#100%");
        fs::create_dir_all(&dir).unwrap();
        #[cfg(unix)]
        let (db, meta) = (
            dir.join("analytics?v1.sqlite"),
            dir.join("meta?v1#%.sqlite"),
        );
        #[cfg(not(unix))]
        let (db, meta) = (
            dir.join("analytics_v1.sqlite"),
            dir.join("meta_v1#%.sqlite"),
        );
        create_wal_db(&db, "items", 5);
        create_wal_db(&meta, "meta", 9);

        let conn = open_read_only(&db, Some(Duration::from_secs(1))).unwrap();
        let value: i64 = conn
            .query_row("SELECT v FROM items", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, 5);

        let attached = open_read_only_with_attach(
            &db,
            Some((&meta, "user_meta")),
            Some(Duration::from_secs(1)),
            true,
        )
        .unwrap();
        let pair: (i64, i64) = (
            attached
                .query_row("SELECT v FROM items", [], |row| row.get(0))
                .unwrap(),
            attached
                .query_row("SELECT v FROM user_meta.meta", [], |row| row.get(0))
                .unwrap(),
        );
        assert_eq!(pair, (5, 9));

        let missing = dir.join("does-not-exist.sqlite");
        assert!(open_read_only(&missing, Some(Duration::from_secs(1))).is_err());
        assert!(!missing.exists(), "read-only open must never create a file");
    }

    #[test]
    fn corrupt_database_preserves_error() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("corrupt.sqlite");
        fs::write(&db, b"this is definitely not a sqlite database").unwrap();

        let err = open_read_only(&db, Some(Duration::from_secs(1))).unwrap_err();
        assert!(
            matches!(
                err,
                Error::SqliteFailure(code, _) if code.code == ErrorCode::NotADatabase
            ),
            "expected NotADatabase, got {err:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlink_to_active_wal_database_observes_wal_commits() {
        use std::os::unix::fs::symlink;

        let target_dir = tempfile::tempdir().unwrap();
        let link_dir = tempfile::tempdir().unwrap();
        let target_db = target_dir.path().join("live.sqlite");
        let link_db = link_dir.path().join("live-link.sqlite");
        create_wal_db(&target_db, "items", 1);
        symlink(&target_db, &link_db).unwrap();

        let writer = Connection::open(&target_db).unwrap();
        writer
            .execute_batch("PRAGMA wal_autocheckpoint = 0; INSERT INTO items VALUES (2);")
            .unwrap();
        assert!(
            !sidecars_absent(&link_db).unwrap(),
            "sidecar check must follow symlink to target database"
        );

        let reader = open_read_only(&link_db, Some(Duration::from_secs(1))).unwrap();
        let count: i64 = reader
            .query_row("SELECT count(*) FROM items", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
        drop(writer);
    }

    #[cfg(unix)]
    #[test]
    fn open_read_only_with_attach_reads_wal_without_sidecars_in_read_only_directory() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("analytics.sqlite");
        let meta = tmp.path().join("session-metadata.sqlite");
        create_wal_db(&db, "items", 11);
        create_wal_db(&meta, "meta", 22);

        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o555)).unwrap();
        let result = (|| -> rusqlite::Result<(i64, i64)> {
            let conn = open_read_only_with_attach(
                &db,
                Some((&meta, "user_meta")),
                Some(Duration::from_secs(1)),
                true,
            )?;
            let a: i64 = conn.query_row("SELECT v FROM items", [], |row| row.get(0))?;
            let b: i64 = conn.query_row("SELECT v FROM user_meta.meta", [], |row| row.get(0))?;
            Ok((a, b))
        })();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o755)).unwrap();

        assert_eq!(result.expect("read WAL stores in read-only dir"), (11, 22));
    }

    #[cfg(unix)]
    #[test]
    fn mixed_sidecars_in_read_only_directory_work_in_both_directions() {
        use std::os::unix::fs::PermissionsExt;

        // Direction A: `main` has live WAL sidecars, `meta` has none.
        {
            let tmp = tempfile::tempdir().unwrap();
            let db = tmp.path().join("analytics.sqlite");
            let meta = tmp.path().join("session-metadata.sqlite");
            create_wal_db(&db, "items", 1);
            create_wal_db(&meta, "meta", 10);

            let writer = Connection::open(&db).unwrap();
            writer
                .execute_batch("PRAGMA wal_autocheckpoint = 0; INSERT INTO items VALUES (2);")
                .unwrap();
            fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o555)).unwrap();
            let result = (|| -> rusqlite::Result<(i64, i64)> {
                let conn = open_read_only_with_attach(
                    &db,
                    Some((&meta, "user_meta")),
                    Some(Duration::from_secs(1)),
                    true,
                )?;
                let a: i64 = conn.query_row("SELECT count(*) FROM items", [], |row| row.get(0))?;
                let b: i64 =
                    conn.query_row("SELECT v FROM user_meta.meta", [], |row| row.get(0))?;
                Ok((a, b))
            })();
            fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o755)).unwrap();
            drop(writer);
            assert_eq!(result.expect("main with sidecars + meta without"), (2, 10));
        }

        // Direction B: `main` has no sidecars, `meta` has live WAL sidecars.
        {
            let tmp = tempfile::tempdir().unwrap();
            let db = tmp.path().join("analytics.sqlite");
            let meta = tmp.path().join("session-metadata.sqlite");
            create_wal_db(&db, "items", 1);
            create_wal_db(&meta, "meta", 10);

            let writer = Connection::open(&meta).unwrap();
            writer
                .execute_batch("PRAGMA wal_autocheckpoint = 0; INSERT INTO meta VALUES (20);")
                .unwrap();
            fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o555)).unwrap();
            let result = (|| -> rusqlite::Result<(i64, i64)> {
                let conn = open_read_only_with_attach(
                    &db,
                    Some((&meta, "user_meta")),
                    Some(Duration::from_secs(1)),
                    true,
                )?;
                let a: i64 = conn.query_row("SELECT v FROM items", [], |row| row.get(0))?;
                let b: i64 =
                    conn.query_row("SELECT count(*) FROM user_meta.meta", [], |row| row.get(0))?;
                Ok((a, b))
            })();
            fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o755)).unwrap();
            drop(writer);
            assert_eq!(result.expect("main without sidecars + meta with"), (1, 2));
        }
    }

    #[cfg(unix)]
    #[test]
    fn hot_rollback_journal_is_not_recovered_on_main_or_attached() {
        use std::os::unix::fs::PermissionsExt;

        // Standalone main DB with hot rollback journal.
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("rollback.sqlite");
        let journal = create_hot_journal_db(&db, "items");

        let err = open_read_only(&db, Some(Duration::from_secs(1))).unwrap_err();
        assert!(
            matches!(
                err,
                Error::SqliteFailure(code, _)
                    if code.extended_code.get() == rusqlite::ffi::SQLITE_READONLY_ROLLBACK
            ),
            "expected SQLITE_READONLY_ROLLBACK without mutating DB, got {err:?}"
        );
        assert!(
            journal.exists(),
            "read-only open must not run hot-journal recovery"
        );

        // Read-only directory must also not bypass a hot journal via immutable=1.
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o555)).unwrap();
        let dir_err = open_read_only(&db, Some(Duration::from_secs(1)));
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            dir_err.is_err(),
            "must not open a database with a hot rollback journal immutably"
        );

        // Sidecarless WAL `main` + hot rollback journal on `attached` DB:
        // even if `main` retries read-write (on Apple SQLite), `attached` must
        // be probed read-only first and must not run hot-journal recovery.
        let main_db = tmp.path().join("analytics.sqlite");
        let meta_db = tmp.path().join("session-metadata.sqlite");
        create_wal_db(&main_db, "items", 1);
        let meta_journal = create_hot_journal_db(&meta_db, "meta");

        let attach_err = open_read_only_with_attach(
            &main_db,
            Some((&meta_db, "user_meta")),
            Some(Duration::from_secs(1)),
            true,
        )
        .unwrap_err();
        assert!(
            matches!(
                attach_err,
                Error::SqliteFailure(code, _)
                    if code.extended_code.get() == rusqlite::ffi::SQLITE_READONLY_ROLLBACK
            ),
            "expected SQLITE_READONLY_ROLLBACK on attached DB, got {attach_err:?}"
        );
        assert!(
            meta_journal.exists(),
            "attached read-only open must not recover a hot rollback journal"
        );
    }

    #[cfg(unix)]
    #[test]
    fn immutable_main_can_attach_writable_sidecarless_wal_via_symlink() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let ro_dir = tempfile::tempdir().unwrap();
        let rw_dir = tempfile::tempdir().unwrap();
        let main_db = ro_dir.path().join("analytics.sqlite");
        let meta_target = rw_dir.path().join("session-metadata.sqlite");
        let meta_link = ro_dir.path().join("session-metadata.sqlite");
        create_wal_db(&main_db, "items", 1);
        create_wal_db(&meta_target, "meta", 10);
        symlink(&meta_target, &meta_link).unwrap();

        fs::set_permissions(ro_dir.path(), fs::Permissions::from_mode(0o555)).unwrap();
        let result = (|| -> rusqlite::Result<(i64, i64, i64, bool)> {
            let conn = open_read_only_with_attach(
                &main_db,
                Some((&meta_link, "user_meta")),
                Some(Duration::from_secs(1)),
                true,
            )?;
            let main_val: i64 = conn.query_row("SELECT v FROM items", [], |row| row.get(0))?;
            let before: i64 =
                conn.query_row("SELECT count(*) FROM user_meta.meta", [], |row| row.get(0))?;

            let meta_writer = Connection::open(&meta_target)?;
            meta_writer.execute("INSERT INTO meta VALUES (20)", [])?;
            drop(meta_writer);

            let after: i64 =
                conn.query_row("SELECT count(*) FROM user_meta.meta", [], |row| row.get(0))?;
            let write_rejected = conn
                .execute("INSERT INTO user_meta.meta VALUES (30)", [])
                .is_err();
            Ok((main_val, before, after, write_rejected))
        })();
        fs::set_permissions(ro_dir.path(), fs::Permissions::from_mode(0o755)).unwrap();

        assert_eq!(
            result.expect("immutable main attaching writable symlinked WAL meta"),
            (1, 1, 2, true)
        );
    }

    #[cfg(unix)]
    #[test]
    fn failed_immutable_fallback_preserves_final_error() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("corrupt-wal.sqlite");
        create_wal_db(&db, "items", 1);

        // Corrupt the page-1 b-tree header (bytes 100..108) while preserving the
        // 100-byte SQLite WAL header so the initial open fails on WAL sidecar
        // creation and the immutable fallback surfaces the real corruption error.
        let mut bytes = fs::read(&db).unwrap();
        bytes[100] = 0xff;
        fs::write(&db, bytes).unwrap();

        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o555)).unwrap();
        let err = open_read_only(&db, Some(Duration::from_secs(1))).unwrap_err();
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o755)).unwrap();

        assert!(
            matches!(
                err,
                Error::SqliteFailure(code, _)
                    if matches!(code.code, ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)
            ),
            "expected corruption error from immutable fallback, got {err:?}"
        );
    }
}
