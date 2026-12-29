use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, GetDiskFreeSpaceExW, GetFileInformationByHandle,
    LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx, UnlockFileEx,
};
use windows_sys::Win32::System::Console::{
    CTRL_BREAK_EVENT, CTRL_C_EVENT, CTRL_CLOSE_EVENT, CTRL_LOGOFF_EVENT, CTRL_SHUTDOWN_EVENT,
    SetConsoleCtrlHandler,
};
use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};

// Windows locks deny access through other handles, even in the same process.
// Lock a byte 4 GiB beyond the start so the small metadata record stays readable.
fn metadata_lock_range() -> OVERLAPPED {
    OVERLAPPED {
        Anonymous: OVERLAPPED_0 {
            Anonymous: OVERLAPPED_0_0 {
                Offset: 0,
                OffsetHigh: 1,
            },
        },
        ..Default::default()
    }
}

pub(crate) fn try_lock_with_metadata(file: &File) -> Result<(), TryLockError> {
    let mut range = metadata_lock_range();
    // SAFETY: the handle is live and synchronous, and the range is initialized.
    let locked = unsafe {
        LockFileEx(
            file.as_raw_handle(),
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut range,
        )
    };
    if locked != 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Err(TryLockError::WouldBlock)
    } else {
        Err(TryLockError::Error(error))
    }
}

pub(crate) fn unlock_with_metadata(file: &File) -> io::Result<()> {
    let mut range = metadata_lock_range();
    // SAFETY: the range matches the lock taken on this live handle.
    if unsafe { UnlockFileEx(file.as_raw_handle(), 0, 1, 0, &mut range) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn file_identity(path: &Path) -> io::Result<(u64, u64)> {
    let file = OpenOptions::new().access_mode(0).open(path)?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the handle is live and info is writable for the duration of the call.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((
        u64::from(info.dwVolumeSerialNumber),
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}

pub(crate) fn available_bytes(path: &Path) -> io::Result<u64> {
    let directory = path.canonicalize()?;
    let name: Vec<_> = directory.as_os_str().encode_wide().chain([0]).collect();
    let mut available = 0;
    // SAFETY: name is NUL-terminated and available is writable. The other outputs are optional.
    if unsafe {
        GetDiskFreeSpaceExW(
            name.as_ptr(),
            &mut available,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(available)
}

pub(crate) fn console_shutdown_flag() -> io::Result<Arc<AtomicBool>> {
    // SAFETY: the callback has the system ABI and remains valid for the life of the process.
    if unsafe { SetConsoleCtrlHandler(Some(console_control), 1) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Arc::clone(&CONSOLE_SHUTDOWN))
}

static CONSOLE_SHUTDOWN: LazyLock<Arc<AtomicBool>> =
    LazyLock::new(|| Arc::new(AtomicBool::new(false)));

unsafe extern "system" fn console_control(event: u32) -> i32 {
    match event {
        CTRL_C_EVENT | CTRL_BREAK_EVENT | CTRL_CLOSE_EVENT | CTRL_LOGOFF_EVENT
        | CTRL_SHUTDOWN_EVENT => {
            CONSOLE_SHUTDOWN.store(true, Ordering::Relaxed);
            1
        }
        _ => 0,
    }
}
