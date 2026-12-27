//! Integration tests for `starpipe`.

use starpipe::{
    run_command_capture_stdout_cancellable, run_command_capture_stdout_with_spawner, ChildFdDrain,
    DrainController, DrainRetention, StarpipeError,
};
#[cfg(target_os = "macos")]
use starpipe::{run_command_capture_stdout_with_controller, DrainOptions};
use std::process::Command;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
#[cfg(unix)]
use std::sync::{Arc, Mutex};
#[cfg(unix)]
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

#[cfg(unix)]
#[test]
fn discard_drains_over_one_mib_without_buffering_or_deadlock() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    #[cfg(target_os = "macos")]
    let modes = [true, false];
    #[cfg(not(target_os = "macos"))]
    let modes = [true];

    let total = 1024 * 1024 + 128 * 1024;
    for observed in modes {
        let controller = DrainController::with_observed(observed);
        let (reader, mut writer) = UnixStream::pair().unwrap();
        let drain = controller
            .start_with_retention(reader, DrainRetention::Discard)
            .unwrap();

        let producer = std::thread::spawn(move || {
            let chunk = vec![0x42u8; 64 * 1024];
            let mut remaining = total;
            while remaining > 0 {
                let n = remaining.min(chunk.len());
                writer.write_all(&chunk[..n]).unwrap();
                remaining -= n;
            }
        });

        producer.join().unwrap();
        let output = drain.finish_output();
        assert!(output.bytes.is_empty());
        assert_eq!(output.bytes_seen, total);
        assert!(output.truncated);
    }
}

#[cfg(unix)]
#[test]
fn bounded_caps_bytes_sets_truncated_and_drains_to_eof() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    #[cfg(target_os = "macos")]
    let modes = [true, false];
    #[cfg(not(target_os = "macos"))]
    let modes = [true];

    let total = 512 * 1024;
    let cap = 4096;
    for observed in modes {
        let controller = DrainController::with_observed(observed);
        let (reader, mut writer) = UnixStream::pair().unwrap();
        let drain = controller
            .start_with_retention(
                reader,
                DrainRetention::Bounded {
                    max_bytes: cap,
                    shared_budget: None,
                },
            )
            .unwrap();

        let producer = std::thread::spawn(move || {
            let chunk = vec![0x7au8; 32 * 1024];
            let mut remaining = total;
            while remaining > 0 {
                let n = remaining.min(chunk.len());
                writer.write_all(&chunk[..n]).unwrap();
                remaining -= n;
            }
        });

        producer.join().unwrap();
        let output = drain.finish_output();
        assert_eq!(output.bytes.len(), cap);
        assert!(output.bytes.iter().all(|&b| b == 0x7a));
        assert_eq!(output.bytes_seen, total);
        assert!(output.truncated);
    }
}

#[cfg(unix)]
#[test]
fn bounded_shared_budget_enforced_across_concurrent_drains() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    let shared_cap = 10_000;
    let per_stream_total = 256 * 1024;
    let budget = Arc::new(AtomicUsize::new(shared_cap));

    let retention = || DrainRetention::Bounded {
        max_bytes: per_stream_total,
        shared_budget: Some(Arc::clone(&budget)),
    };

    let (r1, mut w1) = UnixStream::pair().unwrap();
    let (r2, mut w2) = UnixStream::pair().unwrap();
    let d1 = ChildFdDrain::start_with_retention(r1, retention()).unwrap();
    let d2 = ChildFdDrain::start_with_retention(r2, retention()).unwrap();

    let p1 = std::thread::spawn(move || {
        let chunk = vec![b'a'; 16 * 1024];
        for _ in 0..(per_stream_total / chunk.len()) {
            w1.write_all(&chunk).unwrap();
        }
    });
    let p2 = std::thread::spawn(move || {
        let chunk = vec![b'b'; 16 * 1024];
        for _ in 0..(per_stream_total / chunk.len()) {
            w2.write_all(&chunk).unwrap();
        }
    });

    p1.join().unwrap();
    p2.join().unwrap();

    let out1 = d1.finish_output();
    let out2 = d2.finish_output();

    assert_eq!(out1.bytes_seen, per_stream_total);
    assert_eq!(out2.bytes_seen, per_stream_total);
    assert_eq!(out1.bytes.len() + out2.bytes.len(), shared_cap);
    assert_eq!(budget.load(Ordering::Acquire), 0);
    assert!(out1.truncated || out2.truncated);
}

#[cfg(unix)]
#[test]
fn line_callback_drain_handles_multi_chunk_lines_and_unterminated_tail() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    let (reader, mut writer) = UnixStream::pair().unwrap();
    let collected = Arc::new(Mutex::new(Vec::new()));
    let collected_cb = Arc::clone(&collected);

    let drain = ChildFdDrain::start_lines(reader, move |line| {
        collected_cb.lock().unwrap().push(line.to_string());
    })
    .unwrap();

    let producer = std::thread::spawn(move || {
        writer.write_all(b"first ").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        writer.write_all(b"line\r\nsec").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        writer.write_all(b"ond\ncaf\xc3").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        writer.write_all(b"\xa9\nfinal without newline").unwrap();
    });

    producer.join().unwrap();
    let output = drain.finish_output();
    assert!(output.bytes.is_empty());
    assert!(!output.truncated);
    assert_eq!(
        *collected.lock().unwrap(),
        vec!["first line", "second", "café", "final without newline"]
    );
}

#[cfg(unix)]
#[test]
fn spawner_variant_invokes_custom_spawner_and_captures_stdout() {
    let spawner_called = Arc::new(AtomicBool::new(false));
    let spawner_flag = Arc::clone(&spawner_called);
    let spawned_pid = Arc::new(AtomicUsize::new(0));
    let pid_slot = Arc::clone(&spawned_pid);

    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "echo 'warn' >&2; printf 'custom-ok'"]);
    let out = run_command_capture_stdout_with_spawner(
        cmd,
        None,
        |c| {
            spawner_flag.store(true, Ordering::Release);
            let child = c.spawn()?;
            pid_slot.store(child.id() as usize, Ordering::Release);
            Ok(child)
        },
        || false,
    )
    .unwrap();

    assert!(spawner_called.load(Ordering::Acquire));
    assert!(spawned_pid.load(Ordering::Acquire) > 0);
    assert_eq!(out, b"custom-ok");
}

#[cfg(unix)]
#[test]
fn spawner_variant_cancels_silent_hung_child() {
    let spawner_called = Arc::new(AtomicBool::new(false));
    let spawner_flag = Arc::clone(&spawner_called);
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancelled_for_thread = Arc::clone(&cancelled);
    let trigger = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        cancelled_for_thread.store(true, Ordering::Release);
    });

    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "exec sleep 30"]);
    let start = Instant::now();
    let err = run_command_capture_stdout_with_spawner(
        cmd,
        None,
        |c| {
            spawner_flag.store(true, Ordering::Release);
            c.spawn()
        },
        || cancelled.load(Ordering::Acquire),
    )
    .unwrap_err();
    trigger.join().unwrap();

    assert!(spawner_called.load(Ordering::Acquire));
    assert!(matches!(err, StarpipeError::Cancelled));
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "silent child cancellation took too long: {:?}",
        start.elapsed()
    );
}

#[cfg(unix)]
#[test]
fn pre_cancelled_spawner_variant_does_not_call_spawner() {
    let spawner_called = Arc::new(AtomicBool::new(false));
    let spawner_flag = Arc::clone(&spawner_called);
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "exit 99"]);
    let err = run_command_capture_stdout_with_spawner(
        cmd,
        None,
        |c| {
            spawner_flag.store(true, Ordering::Release);
            c.spawn()
        },
        || true,
    )
    .unwrap_err();
    assert!(matches!(err, StarpipeError::Cancelled));
    assert!(!spawner_called.load(Ordering::Acquire));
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
