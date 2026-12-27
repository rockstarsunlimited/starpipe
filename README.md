# starpipe

[![crates.io](https://img.shields.io/crates/v/starpipe.svg)](https://crates.io/crates/starpipe)
[![docs.rs](https://docs.rs/starpipe/badge.svg)](https://docs.rs/starpipe)
[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

Drain child-process pipes without deadlocking or hanging on descendant pipe holders.

`starpipe` provides two-mode child-process pipe draining and cancellable stdout capture for synchronous Rust applications. When a foreground client is actively observing work, each pipe gets a dedicated reader thread; when work runs in the background on macOS, pipes are multiplexed onto a single shared `kqueue` poller. Switching between modes happens live without losing or duplicating bytes.

## The problem

Spawning subprocesses with piped stdout and stderr has two classic failure modes:

1. **Pipe deadlock**: reading stdout while ignoring stderr stalls the child as soon as its stderr buffer fills.
2. **Descendant pipe-holder hang**: after the direct child exits, a grandchild process may still hold the write end of a pipe open. A naive `read_to_end` blocks forever waiting for EOF.

`starpipe` drains stderr concurrently while streaming stdout, and bounds `ChildFdDrain::finish()` to a configurable timeout (250 ms by default) so buffered tail output is captured without waiting on inherited writers.

## Example

```rust
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use starpipe::{run_command_capture_stdout_cancellable, StarpipeError};

fn main() -> Result<(), StarpipeError> {
    let cancelled = AtomicBool::new(false);
    let mut cmd = Command::new("echo");
    cmd.arg("hello from starpipe");

    let stdout = run_command_capture_stdout_cancellable(cmd, || {
        cancelled.load(Ordering::Acquire)
    })?;

    assert_eq!(stdout, b"hello from starpipe\n");
    Ok(())
}
```

### Controlling dedicated vs. shared draining

Use `DrainController` to switch live drains between dedicated reader threads and the shared macOS `kqueue` poller without process-wide globals:

```rust
use std::os::unix::net::UnixStream;
use std::io::Write;
use starpipe::{DrainController, DrainOptions};
use std::time::Duration;

fn main() -> std::io::Result<()> {
    let controller = DrainController::with_options(
        DrainOptions::new().with_finish_timeout(Duration::from_millis(250)),
    );

    let (reader, mut writer) = UnixStream::pair()?;
    let drain = controller.start(reader)?;

    // Promote live drains to dedicated threads when a UI is observing.
    controller.set_observed(true);
    writer.write_all(b"progress\n")?;

    // Demote back to the shared kqueue poller when backgrounded.
    controller.set_observed(false);
    drop(writer);

    let captured = drain.finish();
    assert_eq!(captured, b"progress\n");
    Ok(())
}
```

### Bounded and discard retention

Use `DrainRetention` with `start_with_retention` or `start_with_options_and_retention` to keep
draining pipes to EOF without unbounded memory growth:

- `DrainRetention::Collect`: retains all bytes (the default).
- `DrainRetention::Discard`: drains to EOF without buffering bytes in memory.
- `DrainRetention::Bounded { max_bytes, shared_budget }`: retains at most `max_bytes` bytes (and
  optionally draws from a shared `Arc<AtomicUsize>` remaining-byte budget across multiple drains),
  then continues draining and discarding until EOF.

Call `ChildFdDrain::finish_output()` to retrieve a `DrainOutput { bytes, bytes_seen, truncated }`.

### Streaming line callbacks

Use `ChildFdDrain::start_lines` or `DrainController::start_lines` to stream lossy UTF-8 lines to a
`FnMut(&str) + Send + 'static` callback as bytes arrive. Line-callback drains run on dedicated
reader threads so slow callbacks cannot stall the shared `kqueue` poller, split multi-chunk lines
and CRLF endings cleanly, deliver any unterminated trailing line before completion, and bound
unterminated lines to `DEFAULT_MAX_LINE_BYTES` (1 MiB).

### Custom spawner hook

Use `run_command_capture_stdout_with_spawner` to supply a custom
`FnOnce(&mut Command) -> std::io::Result<Child>` (for example to configure process groups or record
the child PID) while reusing the 50 ms `poll()` cancellation loop, concurrent stderr drain, and
`StarpipeError::NonZeroExit` tail-snippet handling.

## Optional macOS QoS hints

Enable the `macos-qos` feature to apply Darwin pthread QoS classes (`QOS_CLASS_UTILITY` for dedicated readers and the shared `kqueue` poller):

```toml
[dependencies]
starpipe = { version = "0.1", features = ["macos-qos"] }
```

## How it compares

| Crate | What it does | Where `starpipe` differs |
| -- | -- | -- |
| [`tokio-process-tools`](https://crates.io/crates/tokio-process-tools) | Async stdout/stderr capture and cancellation on Tokio | `starpipe` is synchronous with zero Tokio dependency and supports live dedicated/shared `kqueue` multiplexing |
| [`proc-reader`](https://crates.io/crates/proc-reader) | Synchronous line-by-line subprocess output reader | `starpipe` adds a bounded `finish()` timeout for descendant pipe holders and runtime mode switching via `DrainController` |
| `std::process::Command::output` | Standard library blocking stdout/stderr capture | Cannot cancel in-flight, cannot switch reader strategy, and blocks indefinitely if a descendant inherits the pipe |

## Origin

Extracted from [Sequence Tool](https://sequencetool.com) by [Rock Stars Unlimited](https://rockstarsunlimited.com), where it drains FFmpeg and media-pipeline subprocess pipes without stalling or leaking threads. Forking, issues and PRs are very welcome: we run this in production, so improvements help everyone.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this crate by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
