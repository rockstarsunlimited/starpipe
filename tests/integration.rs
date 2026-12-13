//! Integration tests for `starpipe`.

use starpipe::{run_command_capture_stdout_cancellable, StarpipeError};
#[cfg(target_os = "macos")]
use starpipe::{run_command_capture_stdout_with_controller, DrainController, DrainOptions};
use std::process::Command;
#[cfg(target_os = "macos")]
use std::time::{Duration, Instant};

#[cfg(unix)]
#[test]
fn captures_stdout_and_drains_stderr() {
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "echo 'log line' >&2; printf 'payload-bytes'"]);
    let out = run_command_capture_stdout_cancellable(cmd, || false).unwrap();
    assert_eq!(out, b"payload-bytes");
}

#[cfg(unix)]
#[test]
fn pre_cancelled_command_does_not_spawn() {
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "exit 99"]);
    let err = run_command_capture_stdout_cancellable(cmd, || true).unwrap_err();
    assert!(matches!(err, StarpipeError::Cancelled));
}

#[cfg(target_os = "macos")]
#[test]
fn descendant_holding_stderr_does_not_hang_finish() {
    let controller = DrainController::with_options(
        DrainOptions::new().with_finish_timeout(Duration::from_millis(150)),
    );
    let start = Instant::now();
    let mut cmd = Command::new("/bin/sh");
    // Spawn a background descendant that inherits stderr (but closes stdout so the
    // direct child's stdout reaches EOF promptly).
    cmd.args([
        "-c",
        "(sleep 10 >/dev/null) & echo 'direct-stderr' >&2; printf 'done'",
    ]);
    let out = run_command_capture_stdout_with_controller(cmd, &controller, || false).unwrap();
    assert_eq!(out, b"done");
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "finish hung waiting for descendant pipe holder: {:?}",
        start.elapsed()
    );
}

#[cfg(target_os = "macos")]
#[test]
fn controller_switches_live_drains_between_modes() {
    use starpipe::DrainMode;
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    let controller = DrainController::with_observed(false);
    let (reader, mut writer) = UnixStream::pair().unwrap();
    let drain = controller.start(reader).unwrap();

    assert_eq!(drain.mode(), DrainMode::Shared);
    writer.write_all(b"part1-").unwrap();

    controller.set_observed(true);
    let deadline = Instant::now() + Duration::from_secs(2);
    while drain.mode() != DrainMode::Dedicated && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(drain.mode(), DrainMode::Dedicated);
    writer.write_all(b"part2").unwrap();

    drop(writer);
    assert_eq!(drain.finish(), b"part1-part2");
}
