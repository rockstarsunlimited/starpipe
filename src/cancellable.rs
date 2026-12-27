//! Spawn a subprocess with piped stdout/stderr, stream stdout into memory, and honour cancellation.

use crate::drain::{ChildFdDrain, DrainController};
use std::io::{ErrorKind, Read};
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use thiserror::Error;

const READ_CHUNK: usize = 262_144;
const STDERR_TAIL_LINES: usize = 30;

/// Errors returned by [`run_command_capture_stdout_cancellable`],
/// [`run_command_capture_stdout_with_controller`], and
/// [`run_command_capture_stdout_with_spawner`].
#[derive(Debug, Error)]
pub enum StarpipeError {
    /// The caller's cancellation predicate returned `true`.
    #[error("Subprocess cancelled")]
    Cancelled,
    /// Spawning the child process failed.
    #[error("Failed to spawn subprocess: {0}")]
    Spawn(#[source] std::io::Error),
    /// An I/O error occurred while reading stdout or waiting for the child.
    #[error("Subprocess I/O error: {0}")]
    Io(#[source] std::io::Error),
    /// The child exited with a non-zero status or was terminated by a signal.
    #[error("Subprocess failed ({}):\n{stderr_tail}", format_exit_status(*.status))]
    NonZeroExit {
        /// Exit status reported by the operating system.
        status: ExitStatus,
        /// Tail of the child's stderr (up to 30 non-empty lines, or `"(no stderr)"`).
        stderr_tail: String,
    },
}

fn format_exit_status(status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        return format!("exit code {code}");
    }
    #[cfg(unix)]
    if let Some(signal) = status.signal() {
        return format!("signal {signal}");
    }
    "unknown exit status".to_string()
}

/// Returns up to the last 30 non-empty lines of `stderr_buf`, or `"(no stderr)"` if empty.
pub fn stderr_tail_snippet(stderr_buf: &[u8]) -> String {
    let stderr = String::from_utf8_lossy(stderr_buf);
    let lines: Vec<&str> = stderr
        .lines()
        .map(str::trim_end)
        .filter(|line| !line.is_empty())
        .collect();
    if lines.is_empty() {
        return "(no stderr)".to_string();
    }
    let start = lines.len().saturating_sub(STDERR_TAIL_LINES);
    lines[start..].join("\n")
}

fn kill_and_wait(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

/// Runs `command`, capturing **stdout** fully into a `Vec<u8>` while draining **stderr**
/// concurrently and honouring `should_cancel`.
///
/// - Forces `stdout` and `stderr` to pipes; drains stderr with a standalone [`ChildFdDrain`] so
///   the child cannot block on a full stderr pipe.
/// - Checks `should_cancel()` before spawning, while waiting for stdout (polling every 50 ms on
///   Unix so even a silent, hung child cancels promptly), and after exit; if true, kills and
///   reaps the child and returns [`StarpipeError::Cancelled`].
/// - On non-zero exit, returns [`StarpipeError::NonZeroExit`] with the exit status and the
///   tail of stderr.
pub fn run_command_capture_stdout_cancellable(
    command: Command,
    should_cancel: impl Fn() -> bool,
) -> Result<Vec<u8>, StarpipeError> {
    run_command_capture_stdout_with_spawner(command, None, Command::spawn, should_cancel)
}

/// Runs `command` like [`run_command_capture_stdout_cancellable`], registering its stderr drain
/// with `controller` so it participates in dedicated/shared mode switching.
pub fn run_command_capture_stdout_with_controller(
    command: Command,
    controller: &DrainController,
    should_cancel: impl Fn() -> bool,
) -> Result<Vec<u8>, StarpipeError> {
    run_command_capture_stdout_with_spawner(
        command,
        Some(controller),
        Command::spawn,
        should_cancel,
    )
}

/// Runs `command` like [`run_command_capture_stdout_cancellable`], delegating process creation to
/// `spawn` so callers can apply custom setup (such as process groups or PID registration) while
/// reusing the pipe-draining, cancellation polling, and stderr-tail error handling loop.
///
/// `stdout` and `stderr` are configured to [`Stdio::piped()`] before `spawn` is invoked. If
/// `should_cancel()` is already `true`, `spawn` is not called. When `controller` is `Some`,
/// stderr is drained through it; otherwise a standalone [`ChildFdDrain`] is used.
pub fn run_command_capture_stdout_with_spawner(
    command: Command,
    controller: Option<&DrainController>,
    spawn: impl FnOnce(&mut Command) -> std::io::Result<Child>,
    should_cancel: impl Fn() -> bool,
) -> Result<Vec<u8>, StarpipeError> {
    run_inner(command, controller, spawn, should_cancel)
}

fn run_inner(
    mut command: Command,
    controller: Option<&DrainController>,
    spawn: impl FnOnce(&mut Command) -> std::io::Result<Child>,
    should_cancel: impl Fn() -> bool,
) -> Result<Vec<u8>, StarpipeError> {
    if should_cancel() {
        return Err(StarpipeError::Cancelled);
    }

    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = spawn(&mut command).map_err(StarpipeError::Spawn)?;

    let stderr_pipe = match child.stderr.take() {
        Some(pipe) => pipe,
        None => {
            kill_and_wait(&mut child);
            return Err(StarpipeError::Io(std::io::Error::other(
                "Subprocess stderr pipe missing",
            )));
        }
    };

    let drain_result = match controller {
        Some(ctrl) => ctrl.start(stderr_pipe),
        None => ChildFdDrain::start(stderr_pipe),
    };
    let stderr_drain = match drain_result {
        Ok(drain) => drain,
        Err(error) => {
            kill_and_wait(&mut child);
            return Err(StarpipeError::Io(error));
        }
    };

    let mut stdout = match child.stdout.take() {
        Some(pipe) => pipe,
        None => {
            kill_and_wait(&mut child);
            let _ = stderr_drain.finish();
            return Err(StarpipeError::Io(std::io::Error::other(
                "Subprocess stdout pipe missing",
            )));
        }
    };

    let mut raw: Vec<u8> = Vec::new();
    let mut buf = vec![0u8; READ_CHUNK];

    loop {
        if should_cancel() {
            kill_and_wait(&mut child);
            let _ = stderr_drain.finish();
            return Err(StarpipeError::Cancelled);
        }

        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let mut pfd = libc::pollfd {
                fd: stdout.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: `pfd` is a valid single `pollfd` struct for `stdout`.
            let ready = unsafe { libc::poll(&mut pfd, 1, 50) };
            if ready == 0 {
                continue;
            }
            if ready < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == ErrorKind::Interrupted {
                    continue;
                }
                kill_and_wait(&mut child);
                let _ = stderr_drain.finish();
                if should_cancel() {
                    return Err(StarpipeError::Cancelled);
                }
                return Err(StarpipeError::Io(err));
            }
        }

        match stdout.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => {
                kill_and_wait(&mut child);
                let _ = stderr_drain.finish();
                if should_cancel() {
                    return Err(StarpipeError::Cancelled);
                }
                return Err(StarpipeError::Io(e));
            }
        }
    }

    drop(stdout);

    let status = match child.wait() {
        Ok(status) => status,
        Err(error) => {
            let _ = stderr_drain.finish();
            return Err(StarpipeError::Io(error));
        }
    };
    let stderr_buf = stderr_drain.finish();

    if should_cancel() {
        return Err(StarpipeError::Cancelled);
    }
    if !status.success() {
        return Err(StarpipeError::NonZeroExit {
            status,
            stderr_tail: stderr_tail_snippet(&stderr_buf),
        });
    }

    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    #[test]
    fn stderr_tail_snippet_keeps_last_non_empty_lines_or_placeholder() {
        assert_eq!(stderr_tail_snippet(b""), "(no stderr)");
        assert_eq!(stderr_tail_snippet(b"\n   \n\t\n"), "(no stderr)");

        let many = (1..=45).map(|n| format!("line-{n}\n")).collect::<String>();
        let tail = stderr_tail_snippet(many.as_bytes());
        let lines: Vec<&str> = tail.lines().collect();
        assert_eq!(lines.len(), STDERR_TAIL_LINES);
        assert_eq!(lines.first().copied(), Some("line-16"));
        assert_eq!(lines.last().copied(), Some("line-45"));
    }

    #[cfg(unix)]
    #[test]
    fn failing_subprocess_reports_exit_code_and_stderr_tail() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            "echo 'first error' >&2; echo 'final reason' >&2; exit 7",
        ]);
        let err = run_command_capture_stdout_cancellable(cmd, || false).unwrap_err();
        match &err {
            StarpipeError::NonZeroExit {
                status,
                stderr_tail,
            } => {
                assert_eq!(status.code(), Some(7));
                assert!(stderr_tail.contains("final reason"), "{stderr_tail}");
            }
            other => panic!("expected NonZeroExit, got {other:?}"),
        }
        let message = err.to_string();
        assert!(
            message.contains("Subprocess failed (exit code 7):"),
            "{message}"
        );
        assert!(message.contains("final reason"), "{message}");
    }

    #[cfg(unix)]
    #[test]
    fn cancellation_kills_running_child() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancelled_for_thread = Arc::clone(&cancelled);
        let cancel_trigger = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(120));
            cancelled_for_thread.store(true, Ordering::Release);
        });

        let start = Instant::now();
        let mut cmd = Command::new("/bin/sh");
        // Emit periodic output so the read loop wakes and checks `should_cancel`.
        cmd.args(["-c", "while true; do echo tick; sleep 0.05; done"]);
        let err = run_command_capture_stdout_cancellable(cmd, || cancelled.load(Ordering::Acquire))
            .unwrap_err();
        cancel_trigger.join().unwrap();

        assert!(
            matches!(err, StarpipeError::Cancelled),
            "expected Cancelled, got {err:?}"
        );
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "cancellation took too long: {:?}",
            start.elapsed()
        );
    }

    #[cfg(unix)]
    #[test]
    fn cancellation_kills_silent_hung_child() {
        let flag = Arc::new(AtomicBool::new(false));
        let flag_for_thread = Arc::clone(&flag);
        let cancel_trigger = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            flag_for_thread.store(true, Ordering::Release);
        });

        let mut cmd = Command::new("/bin/sh");
        // `exec` replaces `/bin/sh` with `sleep` so `child.kill()` terminates it directly
        // without leaving an orphaned grandchild holding the stderr pipe open on Linux.
        cmd.args(["-c", "exec sleep 30"]);
        let start = Instant::now();
        let err = run_command_capture_stdout_cancellable(cmd, || flag.load(Ordering::Acquire))
            .unwrap_err();
        cancel_trigger.join().unwrap();
        assert!(matches!(err, StarpipeError::Cancelled));
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "silent child cancellation took too long: {:?}",
            start.elapsed()
        );
    }
}
