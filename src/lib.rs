//! Two-mode child-process pipe draining and cancellable stdout capture.
//!
//! `starpipe` prevents two common subprocess failure modes:
//!
//! 1. **Pipe deadlocks** when a child fills stderr while the parent is reading stdout.
//! 2. **Descendant pipe-holder hangs** when a grandchild inherits the write end of a pipe and
//!    keeps it open after the direct child exits.
//!
//! On macOS, [`DrainController`] lets callers switch live drains between dedicated reader threads
//! and a single shared `kqueue` poller without losing or duplicating bytes. On other platforms,
//! drains use a portable dedicated reader thread.
//!
//! Drains support [`DrainRetention::Collect`] (default), [`DrainRetention::Discard`] (zero-buffer
//! draining to EOF), [`DrainRetention::Bounded`] (per-drain and optional shared atomic byte
//! caps), streaming UTF-8 lossy line callbacks via [`ChildFdDrain::start_lines`] and
//! [`DrainController::start_lines`], and custom child spawning via
//! [`run_command_capture_stdout_with_spawner`].
//!
//! # Example
//!
//! ```rust
//! use std::process::Command;
//! use starpipe::{run_command_capture_stdout_cancellable, StarpipeError};
//!
//! fn main() -> Result<(), StarpipeError> {
//!     let mut cmd = Command::new("echo");
//!     cmd.arg("hello");
//!     let out = run_command_capture_stdout_cancellable(cmd, || false)?;
//!     assert_eq!(out, b"hello\n");
//!     Ok(())
//! }
//! ```

pub mod cancellable;
pub mod drain;

pub use cancellable::{
    run_command_capture_stdout_cancellable, run_command_capture_stdout_with_controller,
    run_command_capture_stdout_with_spawner, stderr_tail_snippet, StarpipeError,
};
pub use drain::{
    ChildFdDrain, DrainController, DrainMode, DrainOptions, DrainOutput, DrainRetention,
    DEFAULT_MAX_LINE_BYTES,
};
