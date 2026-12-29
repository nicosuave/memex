use super::{TuiTerminal, TuiWriter};
use anyhow::Result;
use crossterm::event::{DisableMouseCapture, EnableMouseCapture};
use crossterm::{cursor, execute, terminal};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use std::io::Write;
use std::panic;
use std::sync::{Arc, Mutex};

#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, OwnedFd};

#[cfg(unix)]
struct StdIoRedirect {
    stdout: OwnedFd,
    stderr: OwnedFd,
    null: std::fs::File,
}

#[cfg(unix)]
impl StdIoRedirect {
    fn new() -> std::io::Result<Self> {
        Ok(Self {
            stdout: std::io::stdout().as_fd().try_clone_to_owned()?,
            stderr: std::io::stderr().as_fd().try_clone_to_owned()?,
            null: std::fs::OpenOptions::new().write(true).open("/dev/null")?,
        })
    }

    fn replace(fd: &impl AsRawFd, target: i32) -> std::io::Result<()> {
        // SAFETY: The source remains owned by the guard throughout dup2.
        if unsafe { libc::dup2(fd.as_raw_fd(), target) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    fn enable(&self) -> std::io::Result<()> {
        Self::replace(&self.null, libc::STDOUT_FILENO)?;
        Self::replace(&self.null, libc::STDERR_FILENO)
    }

    fn restore(&self) -> std::io::Result<()> {
        let stderr = Self::replace(&self.stderr, libc::STDERR_FILENO);
        stderr.and(Self::replace(&self.stdout, libc::STDOUT_FILENO))
    }
}

#[cfg(unix)]
fn open_tty(control: bool) -> std::io::Result<TuiWriter> {
    use std::os::unix::fs::OpenOptionsExt;
    // Only mode changes use the independent nonblocking descriptor. Even if
    // the display writer is stalled, a termination signal can restore termios
    // and exit without waiting for the terminal to drain its output queue.
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(if control { libc::O_NONBLOCK } else { 0 })
        .open("/dev/tty")
}

#[cfg(not(unix))]
fn open_tty(_control: bool) -> std::io::Result<TuiWriter> {
    Ok(std::io::stdout())
}

// Allow a briefly congested terminal to drain without letting a stalled
// display block shutdown indefinitely. write_all retains any partial progress.
struct ModeWriter(TuiWriter);

impl Write for ModeWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let result = self.0.write(buf);
        #[cfg(unix)]
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock)
        {
            // Darwin's poll reports POLLNVAL for /dev/tty, even when
            // select can wait for the same descriptor to become writable.
            let fd = self.0.as_raw_fd();
            if (fd as usize) < libc::FD_SETSIZE {
                let mut timeout = libc::timeval {
                    tv_sec: 0,
                    tv_usec: 250_000,
                };
                // SAFETY: fd is live and in range. select borrows the
                // initialized set and timeout only for this call.
                let ready = unsafe {
                    let mut writes: libc::fd_set = std::mem::zeroed();
                    libc::FD_SET(fd, &mut writes);
                    libc::select(
                        fd + 1,
                        std::ptr::null_mut(),
                        &mut writes,
                        std::ptr::null_mut(),
                        &mut timeout,
                    )
                };
                if ready > 0 {
                    return self.0.write(buf);
                }
            }
        }
        result
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

// Keep a writer independent of the backend: setup may fail before Ratatui
// exists, or a panic may occur while it is borrowed for drawing.
struct TerminalState {
    writer: ModeWriter,
    #[cfg(unix)]
    redirect: StdIoRedirect,
    active: bool,
}

impl TerminalState {
    fn restore(&mut self) -> std::io::Result<()> {
        if !self.active {
            return Ok(());
        }
        // Attempt every step, even after a partial redirect or a lost tty.
        #[cfg(unix)]
        let stdio = self.redirect.restore();
        #[cfg(not(unix))]
        let stdio = Ok(());
        // On Windows disabling mouse capture reinstates the console mode
        // saved *after* enabling raw input. Undo the modes in reverse order.
        let mouse = execute!(self.writer, DisableMouseCapture);
        let raw = terminal::disable_raw_mode();
        let screen = execute!(self.writer, terminal::LeaveAlternateScreen, cursor::Show);
        stdio.and(raw).and(mouse).and(screen)?;
        self.active = false;
        Ok(())
    }
}

pub(super) struct TerminalSession {
    state: Mutex<TerminalState>,
}

impl TerminalSession {
    pub(super) fn enter(&self) -> Result<TuiTerminal> {
        let writer = open_tty(false)?;
        {
            let mut state = self.state.lock().unwrap();
            terminal::enable_raw_mode()?;
            state.active = true;
            execute!(
                state.writer,
                terminal::EnterAlternateScreen,
                EnableMouseCapture
            )?;
        }
        let mut terminal = Terminal::new(CrosstermBackend::new(writer))?;
        terminal.clear()?;
        #[cfg(unix)]
        self.state.lock().unwrap().redirect.enable()?;
        Ok(terminal)
    }

    pub(super) fn restore(&self) -> std::io::Result<()> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .restore()
    }
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

pub(super) fn with_terminal(
    run: impl FnOnce(&Arc<TerminalSession>, &mut TuiTerminal) -> Result<()>,
) -> Result<()> {
    let session = Arc::new(TerminalSession {
        state: Mutex::new(TerminalState {
            writer: ModeWriter(open_tty(true)?),
            #[cfg(unix)]
            redirect: StdIoRedirect::new()?,
            active: false,
        }),
    });

    // The reader may be blocked in terminal setup or an external command.
    // Perform cleanup on an ordinary thread, never inside a signal handler.
    #[cfg(unix)]
    let (handle, listener) = {
        use signal_hook::consts::{SIGHUP, SIGTERM};
        let mut signals = signal_hook::iterator::Signals::new([SIGTERM, SIGHUP])?;
        let handle = signals.handle();
        let session = session.clone();
        let listener = std::thread::Builder::new().spawn(move || {
            if let Some(signal) = signals.forever().next() {
                if session
                    .restore()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock)
                {
                    // A session leader on macOS can wait in exit for the PTY
                    // to drain. Only on termination, discard the stuck frame
                    // (never input) and make one last attempt to leave the TUI.
                    let mut state = session.state.lock().unwrap_or_else(|e| e.into_inner());
                    let fd = state.writer.0.as_raw_fd();
                    // SAFETY: the locked state owns the control descriptor.
                    unsafe {
                        libc::tcflush(fd, libc::TCOFLUSH);
                        libc::tcflow(fd, libc::TCOON);
                    }
                    let _ = state.restore();
                }
                let _ = signal_hook::low_level::emulate_default_handler(signal);
            }
        })?;
        (handle, listener)
    };

    // The panic hook runs before Drop, while stderr may still point at /dev/null.
    let previous = Arc::new(panic::take_hook());
    let report = previous.clone();
    let cleanup = session.clone();
    let owner = std::thread::current().id();
    panic::set_hook(Box::new(move |info| {
        // Worker failures are handled at the thread boundary. A background
        // hook cannot tell a caught panic from an escaping one.
        if std::thread::current().id() == owner
            && let Ok(mut state) = cleanup.state.try_lock()
        {
            let _ = state.restore();
        }
        report(info);
    }));
    let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        let mut terminal = session.enter()?;
        run(&session, &mut terminal)
    }));
    let restored = session.restore();
    drop(panic::take_hook());
    if let Some(hook) = Arc::into_inner(previous) {
        panic::set_hook(hook);
    }
    #[cfg(unix)]
    {
        handle.close();
        let _ = listener.join();
    }
    match result {
        Ok(result) => result.and(restored.map_err(Into::into)),
        Err(payload) => panic::resume_unwind(payload),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::super::{SearchUpdate, spawn_worker};
    use super::*;
    use std::fs::File;
    use std::io::{Read, Write};
    use std::os::fd::FromRawFd;
    use std::os::unix::process::{CommandExt, ExitStatusExt};
    use std::process::{Command, Stdio};
    use std::time::Duration;

    fn flags(tty: &File) -> libc::tcflag_t {
        let mut attrs = std::mem::MaybeUninit::uninit();
        assert_eq!(
            unsafe { libc::tcgetattr(tty.as_raw_fd(), attrs.as_mut_ptr()) },
            0
        );
        unsafe { attrs.assume_init().c_lflag }
    }

    #[test]
    fn terminal_cleanup_on_panic_error_and_signals() {
        // Isolate process-wide hooks, descriptors and the controlling terminal.
        const CASE: &str = "MEMEX_TEST_TERMINAL_CASE";
        if let Ok(case) = std::env::var(CASE) {
            let result = with_terminal(|session, terminal| {
                assert!(terminal::is_raw_mode_enabled()?);
                eprintln!("suppressed while drawing");
                match case.as_str() {
                    "panic" => panic!("visible TUI panic"),
                    "worker" => {
                        let (tx, rx) = std::sync::mpsc::channel();
                        spawn_worker(tx, || {
                            let _ = panic::catch_unwind(|| panic!("isolated parser panic"));
                            assert!(terminal::is_raw_mode_enabled().unwrap());
                            panic!("worker failed");
                        });
                        let SearchUpdate::WorkerPanic(message) =
                            rx.recv_timeout(Duration::from_secs(2))?
                        else {
                            panic!("unexpected update");
                        };
                        assert_eq!(message, "worker failed");
                        assert!(terminal::is_raw_mode_enabled()?);
                        anyhow::bail!("TUI worker panicked: {message}");
                    }
                    "error" | "failed-entry" => {
                        session.restore()?;
                        assert!(!terminal::is_raw_mode_enabled()?);
                        if case == "failed-entry" {
                            // The mode change succeeds but writing EnterAlternateScreen fails.
                            session.state.lock().unwrap().writer =
                                ModeWriter(File::open("/dev/null")?);
                        }
                        *terminal = session.enter()?;
                        anyhow::ensure!(case == "error", "unexpectedly reentered");
                        anyhow::bail!("error after reentry");
                    }
                    "stall" | "congestion" => {
                        // Stop output and fill the PTY queue. Cleanup must not
                        // wait on writes before restoring raw mode and exiting.
                        assert_eq!(unsafe { libc::tcflow(0, libc::TCOOFF) }, 0);
                        let mut writer = open_tty(true)?;
                        loop {
                            match writer.write(&[b'x'; 4096]) {
                                Ok(0) => panic!("empty write"),
                                Ok(_) => continue,
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(e) => return Err(e.into()),
                            }
                        }
                        if case == "congestion" {
                            let resume = std::thread::spawn(|| {
                                std::thread::sleep(Duration::from_millis(40));
                                assert_eq!(unsafe { libc::tcflow(0, libc::TCOON) }, 0);
                            });
                            let restored = session.restore();
                            resume.join().unwrap();
                            restored?;
                            return Ok(());
                        }
                        signal_hook::low_level::raise(libc::SIGTERM)?;
                        std::thread::park_timeout(Duration::from_secs(3));
                        panic!("stalled termination");
                    }
                    _ => {
                        signal_hook::low_level::raise(case.parse().unwrap())?;
                        std::thread::park_timeout(std::time::Duration::from_secs(3));
                        panic!("termination signal ignored");
                    }
                }
            });
            if case == "congestion" {
                result.unwrap();
                eprintln!("stderr restored");
                return;
            }
            let error = result.unwrap_err();
            match case.as_str() {
                "worker" => assert_eq!(error.to_string(), "TUI worker panicked: worker failed"),
                "failed-entry" => assert_eq!(
                    error
                        .downcast_ref::<std::io::Error>()
                        .unwrap()
                        .raw_os_error(),
                    Some(libc::EBADF)
                ),
                _ => assert_eq!(error.to_string(), "error after reentry"),
            }
            assert!(!terminal::is_raw_mode_enabled().unwrap());
            eprintln!("stderr restored: {error}");
            return;
        }

        for case in [
            "panic".into(),
            "error".into(),
            "worker".into(),
            "failed-entry".into(),
            "stall".into(),
            "congestion".into(),
            libc::SIGTERM.to_string(),
            libc::SIGHUP.to_string(),
        ] {
            let (mut master, mut slave) = (-1, -1);
            let mut size = libc::winsize {
                ws_row: 24,
                ws_col: 80,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            unsafe {
                assert_eq!(
                    libc::openpty(
                        &mut master,
                        &mut slave,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        &raw mut size
                    ),
                    0
                );
            }
            let master = unsafe { File::from_raw_fd(master) };
            let slave = unsafe { File::from_raw_fd(slave) };
            let before = flags(&master);
            let mut child = Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "tui::terminal_session::tests::terminal_cleanup_on_panic_error_and_signals",
                    "--nocapture",
                ])
                .env(CASE, &case)
                .env("RUST_BACKTRACE", "0")
                .stdin(slave.try_clone().unwrap())
                .stdout(slave.try_clone().unwrap());
            unsafe {
                child.pre_exec(|| {
                    if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            // Drain the master during exit (macOS waits for it) and answer
            // cursor position queries on both entry and reentry.
            let mut reader = master.try_clone().unwrap();
            let (drained, receiver) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let mut tty = Vec::new();
                let mut chunk = [0; 4096];
                let mut start = 0;
                loop {
                    match reader.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            tty.extend_from_slice(&chunk[..n]);
                            if tty[start..].windows(4).any(|w| w == b"\x1b[6n") {
                                reader.write_all(b"\x1b[1;1R").unwrap();
                                start = tty.len();
                            }
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) if e.raw_os_error() == Some(libc::EIO) => break,
                        Err(e) => panic!("{e}"),
                    }
                }
                let _ = drained.send(String::from_utf8(tty).unwrap());
            });
            let mut process = child.stderr(Stdio::piped()).spawn().unwrap();
            drop(child);
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while process.try_wait().unwrap().is_none() {
                if std::time::Instant::now() >= deadline {
                    unsafe {
                        libc::tcflow(slave.as_raw_fd(), libc::TCOON);
                    }
                    let _ = process.kill();
                    let _ = process.wait();
                    panic!("PTY case {case} timed out");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let output = process.wait_with_output().unwrap();
            drop(slave);
            let tty = receiver
                .recv_timeout(Duration::from_secs(2))
                .expect("PTY did not drain");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(flags(&master), before, "{case}: {stderr}");
            assert!(!stderr.contains("suppressed while drawing"));
            match case.as_str() {
                "panic" => assert!(stderr.contains("visible TUI panic"), "{stderr}"),
                "stall" => {
                    assert_eq!(output.status.signal(), Some(libc::SIGTERM), "{stderr}");
                    continue;
                }
                "error" | "failed-entry" | "worker" | "congestion" => assert!(
                    output.status.success() && stderr.contains("stderr restored"),
                    "{stderr}"
                ),
                _ => assert_eq!(
                    output.status.signal(),
                    Some(case.parse().unwrap()),
                    "{stderr}"
                ),
            }
            for mode in ["1049", "1003", "1006"] {
                let enabled = tty.matches(&format!("\x1b[?{mode}h")).count();
                assert!(enabled > 0, "{case}: {tty:?}");
                assert_eq!(
                    tty.matches(&format!("\x1b[?{mode}l")).count(),
                    enabled,
                    "{case}: {tty:?}"
                );
            }
            assert!(tty.contains("\x1b[?25h"), "{case}: {tty:?}");
        }
    }
}
