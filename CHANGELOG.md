# Changelog

All notable changes to `starpipe` will be documented in this file.

## [0.1.0] - 2026-12-13

### Added
- `ChildFdDrain`, `DrainController`, `DrainMode`, and `DrainOptions` for two-mode child-process pipe draining (dedicated reader vs. shared macOS `kqueue` poller) with a bounded `finish()` timeout (250 ms default) so descendant pipe holders never hang cleanup.
- `run_command_capture_stdout_cancellable`, `run_command_capture_stdout_with_controller`, `stderr_tail_snippet`, and `StarpipeError` for streaming stdout into memory while draining stderr and honouring cancellation.
- Opt-in `macos-qos` Cargo feature for setting macOS pthread QoS classes (`Utility` / `Background`) on drain threads.
