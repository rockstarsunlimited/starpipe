# Changelog

All notable changes to `starpipe` will be documented in this file.

## [0.1.1] - 2026-12-25

### Changed
- Avoid cloning the captured buffer in `ChildFdDrain::finish` by using `std::mem::take`.
- Drain up to 4 MiB per `kqueue` readiness burst directly into `Vec<u8>` spare capacity without an intermediate stack copy or per-chunk mutex bounce.
- Use `QOS_CLASS_UTILITY` for the shared macOS `kqueue` poller under `macos-qos` so active draining is not throttled onto efficiency cores.

### Fixed
- Recover poisoned mutexes instead of silently dropping captured bytes, skipping mode updates, or stranding `finish()`.
- Guarantee `mark_done()` runs on worker unwind via `MarkDoneOnDrop`.
- Re-check `observed` in the dedicated `kqueue < 0` fallback loop so a transient `kqueue` failure does not strand a drain in `Dedicated`.
- Add missing `// SAFETY:` comments across `src/drain.rs`.

## [0.1.0] - 2026-12-13

### Added
- `ChildFdDrain`, `DrainController`, `DrainMode`, and `DrainOptions` for two-mode child-process pipe draining (dedicated reader vs. shared macOS `kqueue` poller) with a bounded `finish()` timeout (250 ms default) so descendant pipe holders never hang cleanup.
- `run_command_capture_stdout_cancellable`, `run_command_capture_stdout_with_controller`, `stderr_tail_snippet`, and `StarpipeError` for streaming stdout into memory while draining stderr and honouring cancellation.
- Opt-in `macos-qos` Cargo feature for setting macOS pthread QoS classes (`Utility` / `Background`) on drain threads.
