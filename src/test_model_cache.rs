//! Where tests keep downloaded embedding models: one copy for the machine, outside every
//! checkout. Unit tests and `tests/daemon_cli.rs` both compile this file.

use std::ffi::OsString;
use std::fs::File;
use std::path::{Path, PathBuf};

/// `MEMEX_BUILD_CACHE_ROOT` moves this and the Mac app's build output together. The
/// default, `memex-build` in the user cache directory, can be a link to another drive. The
/// rule matches `apps/macos/scripts/swiftpm.sh`.
fn build_cache_root(setting: Option<OsString>, caches: Option<&Path>) -> Option<PathBuf> {
    let root = match setting.filter(|root| !root.is_empty()) {
        Some(root) => {
            let root = PathBuf::from(root);
            assert!(
                root.is_absolute(),
                "MEMEX_BUILD_CACHE_ROOT must be an absolute path: {}",
                root.display()
            );
            root
        }
        None => caches?.join("memex-build"),
    };
    // A link to a drive that is not connected stops the tests instead of writing elsewhere.
    assert!(
        !root.is_symlink() || root.is_dir(),
        "The build cache {} links to a missing directory. Connect its drive.",
        root.display()
    );
    Some(root)
}

pub fn directory() -> PathBuf {
    let base = directories::BaseDirs::new();
    build_cache_root(
        std::env::var_os("MEMEX_BUILD_CACHE_ROOT"),
        base.as_ref().map(|base| base.cache_dir()),
    )
    .map(|root| root.join("memex-test-models"))
    // Without a home directory, the checkout is the only known place to write.
    .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join(".fastembed_cache"))
}

/// Hold this while a model may download. hf-hub gives up on another process's download
/// after about five seconds, and test runs in other checkouts share the directory.
pub fn lock() -> File {
    let directory = directory();
    std::fs::create_dir_all(&directory).expect("create the shared test model cache");
    let lock = File::create(directory.join(".download.lock")).expect("open the model cache lock");
    lock.lock().expect("lock the shared test model cache");
    lock
}

#[test]
fn one_setting_or_the_user_cache_directory_holds_test_models() {
    let caches = tempfile::tempdir().unwrap();
    let root = |setting: Option<&str>| {
        build_cache_root(setting.map(OsString::from), Some(caches.path())).unwrap()
    };
    assert_eq!(root(None), caches.path().join("memex-build"));
    assert_eq!(root(Some("")), caches.path().join("memex-build"));
    #[cfg(unix)]
    {
        let drive = caches.path().join("drive");
        std::os::unix::fs::symlink(&drive, caches.path().join("memex-build")).unwrap();
        let missing = std::panic::catch_unwind(|| root(None));
        assert!(missing.is_err(), "used a link to a missing drive");
        assert!(!drive.exists());
        std::fs::create_dir(&drive).unwrap();
        assert_eq!(root(None), caches.path().join("memex-build"));
        std::fs::remove_file(caches.path().join("memex-build")).unwrap();
    }
    let moved = caches.path().join("other drive");
    assert_eq!(root(moved.to_str()), moved);
    assert_eq!(build_cache_root(None, None), None);
    assert!(!directory().starts_with(env!("CARGO_MANIFEST_DIR")));
}
