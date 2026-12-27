//! Two-mode drains for child-process output pipes.
//!
//! Observed drains get a dedicated reader thread. Unobserved drains are multiplexed by one
//! shared `kqueue` thread on macOS. A drain owns its [`File`] in exactly one mode at a time;
//! transitions transfer that ownership over a channel.

use std::fs::File;
use std::io::Read;
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::Duration;

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct MarkDoneOnDrop {
    state: Option<Arc<DrainState>>,
}

impl MarkDoneOnDrop {
    fn new(state: Arc<DrainState>) -> Self {
        Self { state: Some(state) }
    }

    #[cfg(target_os = "macos")]
    fn disarm(&mut self) {
        self.state = None;
    }
}

impl Drop for MarkDoneOnDrop {
    fn drop(&mut self) {
        if let Some(state) = self.state.take() {
            state.mark_done();
        }
    }
}

/// Default maximum duration spent draining buffered tail bytes in [`ChildFdDrain::finish`].
pub const DEFAULT_FINISH_TIMEOUT: Duration = Duration::from_millis(250);

/// Default maximum number of bytes buffered for a single unterminated line in
/// [`ChildFdDrain::start_lines`] and [`DrainController::start_lines`].
pub const DEFAULT_MAX_LINE_BYTES: usize = 1024 * 1024;

const SCRATCH_CHUNK: usize = 65_536;

/// Current owner of a child output file descriptor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum DrainMode {
    /// A dedicated reader thread owns the file descriptor.
    Dedicated = 1,
    /// The shared `kqueue` poller owns the file descriptor (macOS only).
    Shared = 2,
    /// EOF or finish was reached and no reader owns the file descriptor.
    Finished = 3,
}

impl DrainMode {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Dedicated,
            2 => Self::Shared,
            _ => Self::Finished,
        }
    }
}

/// Configuration for a [`ChildFdDrain`] or [`DrainController`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DrainOptions {
    finish_timeout: Duration,
}

impl DrainOptions {
    /// Creates options with [`DEFAULT_FINISH_TIMEOUT`] (250 ms).
    pub const fn new() -> Self {
        Self {
            finish_timeout: DEFAULT_FINISH_TIMEOUT,
        }
    }

    /// Sets the maximum time [`ChildFdDrain::finish`] spends draining buffered tail bytes
    /// when a descendant process still holds the write end of the pipe open.
    pub const fn with_finish_timeout(mut self, timeout: Duration) -> Self {
        self.finish_timeout = timeout;
        self
    }

    /// Returns the configured finish timeout.
    pub const fn finish_timeout(&self) -> Duration {
        self.finish_timeout
    }
}

impl Default for DrainOptions {
    fn default() -> Self {
        Self::new()
    }
}

/// Policy controlling how a [`ChildFdDrain`] retains or discards bytes read from a pipe.
///
/// Regardless of policy, `starpipe` continues draining through EOF (or the configured
/// [`DrainOptions::finish_timeout`]) so the child process never blocks on a full pipe.
#[derive(Clone, Debug, Default)]
pub enum DrainRetention {
    /// Retain all drained bytes in memory (the default).
    #[default]
    Collect,
    /// Drain the pipe without buffering bytes in memory.
    Discard,
    /// Retain at most `max_bytes` bytes, optionally drawing from a shared remaining-byte budget.
    ///
    /// When `shared_budget` is `Some`, each retained slice atomically decrements the shared
    /// remaining count towards zero. Once either `max_bytes` or `shared_budget` is exhausted,
    /// further bytes are drained and discarded without buffering.
    Bounded {
        /// Maximum number of bytes retained by this individual drain.
        max_bytes: usize,
        /// Optional shared remaining-byte budget across multiple drains (for example stdout and
        /// stderr).
        shared_budget: Option<Arc<AtomicUsize>>,
    },
}

/// Captured bytes and accounting returned by [`ChildFdDrain::finish_output`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DrainOutput {
    /// Bytes retained according to the drain's [`DrainRetention`] policy (empty for line drains).
    pub bytes: Vec<u8>,
    /// Total number of bytes read from the pipe, including discarded bytes.
    pub bytes_seen: usize,
    /// `true` if any bytes were discarded because of [`DrainRetention::Discard`] or a
    /// [`DrainRetention::Bounded`] limit.
    pub truncated: bool,
}

fn reserve_shared(budget: &AtomicUsize, want: usize) -> usize {
    if want == 0 {
        return 0;
    }
    let mut current = budget.load(Ordering::Relaxed);
    loop {
        if current == 0 {
            return 0;
        }
        let grant = current.min(want);
        match budget.compare_exchange_weak(
            current,
            current - grant,
            Ordering::AcqRel,
            Ordering::Relaxed,
        ) {
            Ok(_) => return grant,
            Err(observed) => current = observed,
        }
    }
}

struct DrainBuffer {
    bytes: Vec<u8>,
    bytes_seen: usize,
    retention: DrainRetention,
}

impl DrainBuffer {
    fn new(retention: DrainRetention) -> Self {
        Self {
            bytes: Vec::new(),
            bytes_seen: 0,
            retention,
        }
    }

    fn record_seen(&mut self, count: usize) {
        self.bytes_seen = self.bytes_seen.saturating_add(count);
    }

    fn append(&mut self, chunk: &[u8]) {
        self.bytes_seen = self.bytes_seen.saturating_add(chunk.len());
        match &self.retention {
            DrainRetention::Collect => {
                self.bytes.extend_from_slice(chunk);
            }
            DrainRetention::Discard => {}
            DrainRetention::Bounded {
                max_bytes,
                shared_budget,
            } => {
                let local_room = max_bytes.saturating_sub(self.bytes.len());
                let want = local_room.min(chunk.len());
                if want == 0 {
                    return;
                }
                let grant = match shared_budget {
                    Some(budget) => reserve_shared(budget, want),
                    None => want,
                };
                if grant > 0 {
                    self.bytes.extend_from_slice(&chunk[..grant]);
                }
            }
        }
    }

    fn take_output(&mut self, is_line_drain: bool) -> DrainOutput {
        let bytes = std::mem::take(&mut self.bytes);
        let bytes_seen = self.bytes_seen;
        let truncated = !is_line_drain && bytes_seen > bytes.len();
        DrainOutput {
            bytes,
            bytes_seen,
            truncated,
        }
    }
}

fn utf8_split_point(bytes: &[u8], max_len: usize) -> usize {
    let limit = bytes.len().min(max_len);
    if limit == 0 {
        return 0;
    }
    let mut start = limit;
    let min_start = limit.saturating_sub(3);
    while start > min_start && (bytes[start - 1] & 0xC0) == 0x80 {
        start -= 1;
    }
    if start > 1 && start > min_start {
        let lead = bytes[start - 1];
        let expected_len = if (lead & 0xE0) == 0xC0 {
            2
        } else if (lead & 0xF0) == 0xE0 {
            3
        } else if (lead & 0xF8) == 0xF0 {
            4
        } else {
            1
        };
        if limit - (start - 1) < expected_len {
            return start - 1;
        }
    }
    limit
}

struct LineSink {
    pending: Vec<u8>,
    max_line_bytes: usize,
    on_line: Box<dyn FnMut(&str) + Send>,
}

impl LineSink {
    fn new(max_line_bytes: usize, on_line: Box<dyn FnMut(&str) + Send>) -> Self {
        Self {
            pending: Vec::new(),
            max_line_bytes: max_line_bytes.max(1),
            on_line,
        }
    }

    fn emit_line(&mut self, raw: &[u8]) {
        let trimmed = raw.strip_suffix(b"\r").unwrap_or(raw);
        let line = String::from_utf8_lossy(trimmed);
        (self.on_line)(&line);
    }

    fn emit_bounded(&mut self, mut data: &[u8]) {
        while data.len() > self.max_line_bytes {
            let split = utf8_split_point(data, self.max_line_bytes);
            self.emit_line(&data[..split]);
            data = &data[split..];
        }
        self.emit_line(data);
    }

    fn append_bounded(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.pending.len() == self.max_line_bytes {
                let split = utf8_split_point(&self.pending, self.max_line_bytes);
                let mut rest = self.pending.split_off(split);
                std::mem::swap(&mut self.pending, &mut rest);
                self.emit_line(&rest);
            }
            let room = self.max_line_bytes.saturating_sub(self.pending.len());
            let take = room.min(data.len());
            self.pending.extend_from_slice(&data[..take]);
            data = &data[take..];
        }
    }

    fn push(&mut self, mut chunk: &[u8]) {
        while !chunk.is_empty() {
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                let line_part = &chunk[..pos];
                if self.pending.is_empty() {
                    self.emit_bounded(line_part);
                } else {
                    self.append_bounded(line_part);
                    let raw = std::mem::take(&mut self.pending);
                    self.emit_line(&raw);
                }
                chunk = &chunk[pos + 1..];
            } else {
                self.append_bounded(chunk);
                break;
            }
        }
    }

    fn finish(&mut self) {
        if !self.pending.is_empty() {
            let raw = std::mem::take(&mut self.pending);
            self.emit_line(&raw);
        }
    }
}

struct ControllerInner {
    observed: AtomicBool,
    options: DrainOptions,
    live_drains: Mutex<Vec<Weak<DrainState>>>,
}

/// Controls whether a group of [`ChildFdDrain`] instances use dedicated reader threads or the
/// shared `kqueue` poller.
///
/// Cloning a `DrainController` returns another handle to the same underlying controller.
#[derive(Clone)]
pub struct DrainController {
    inner: Arc<ControllerInner>,
}

impl std::fmt::Debug for DrainController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DrainController")
            .field("observed", &self.is_observed())
            .field("options", &self.inner.options)
            .finish()
    }
}

impl Default for DrainController {
    fn default() -> Self {
        Self::new()
    }
}

impl DrainController {
    /// Creates a new controller starting in unobserved (shared) mode with default options.
    pub fn new() -> Self {
        Self::with_options(DrainOptions::default())
    }

    /// Creates a new controller with an explicit initial observation state and default options.
    pub fn with_observed(observed: bool) -> Self {
        Self {
            inner: Arc::new(ControllerInner {
                observed: AtomicBool::new(observed),
                options: DrainOptions::default(),
                live_drains: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Creates a new controller starting in unobserved (shared) mode with the given options.
    pub fn with_options(options: DrainOptions) -> Self {
        Self {
            inner: Arc::new(ControllerInner {
                observed: AtomicBool::new(false),
                options,
                live_drains: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Returns the default [`DrainOptions`] used by this controller.
    pub fn options(&self) -> DrainOptions {
        self.inner.options
    }

    /// Returns whether this controller is currently in observed (dedicated) mode.
    pub fn is_observed(&self) -> bool {
        self.inner.observed.load(Ordering::Acquire)
    }

    /// Updates the observation state for all live drains managed by this controller.
    ///
    /// On macOS, setting `observed` to `true` promotes shared drains to dedicated reader threads;
    /// setting it to `false` demotes dedicated drains back to the shared `kqueue` poller.
    /// Line-callback drains started via [`Self::start_lines`] always remain on dedicated reader
    /// threads so slow callbacks cannot stall the shared poller.
    pub fn set_observed(&self, observed: bool) {
        self.inner.observed.store(observed, Ordering::Release);
        {
            let mut drains = lock_unpoisoned(&self.inner.live_drains);
            drains.retain(|weak| {
                let Some(state) = weak.upgrade() else {
                    return false;
                };
                if !state.dedicated_only {
                    state.observed.store(observed, Ordering::Release);
                    if state.mode() == DrainMode::Dedicated {
                        state.notify();
                    }
                }
                true
            });
        }
        #[cfg(target_os = "macos")]
        if let Some(poller) = shared_poller() {
            poller.notify();
        }
    }

    /// Starts a drain managed by this controller using the controller's default options.
    pub fn start(&self, pipe: impl Into<OwnedFd>) -> std::io::Result<ChildFdDrain> {
        self.start_with_options(pipe, self.inner.options)
    }

    /// Starts a drain managed by this controller with custom [`DrainOptions`].
    pub fn start_with_options(
        &self,
        pipe: impl Into<OwnedFd>,
        options: DrainOptions,
    ) -> std::io::Result<ChildFdDrain> {
        self.start_with_options_and_retention(pipe, options, DrainRetention::Collect)
    }

    /// Starts a drain managed by this controller with the given [`DrainRetention`] policy and
    /// the controller's default options.
    pub fn start_with_retention(
        &self,
        pipe: impl Into<OwnedFd>,
        retention: DrainRetention,
    ) -> std::io::Result<ChildFdDrain> {
        self.start_with_options_and_retention(pipe, self.inner.options, retention)
    }

    /// Starts a drain managed by this controller with custom [`DrainOptions`] and
    /// [`DrainRetention`].
    pub fn start_with_options_and_retention(
        &self,
        pipe: impl Into<OwnedFd>,
        options: DrainOptions,
        retention: DrainRetention,
    ) -> std::io::Result<ChildFdDrain> {
        let observed = self.is_observed();
        let drain = ChildFdDrain::start_internal(pipe, observed, options, retention, None)?;
        self.track(&drain);
        Ok(drain)
    }

    /// Starts a line-callback drain using the controller's default [`DrainOptions`].
    ///
    /// Line-callback drains always run on a dedicated reader thread so slow callbacks cannot
    /// block the shared `kqueue` poller. Lines are decoded as lossy UTF-8, split on `\n` (with
    /// optional trailing `\r` stripped), and bounded by [`DEFAULT_MAX_LINE_BYTES`].
    pub fn start_lines<F>(
        &self,
        pipe: impl Into<OwnedFd>,
        on_line: F,
    ) -> std::io::Result<ChildFdDrain>
    where
        F: FnMut(&str) + Send + 'static,
    {
        self.start_lines_with_options(pipe, self.inner.options, on_line)
    }

    /// Starts a line-callback drain with custom [`DrainOptions`].
    ///
    /// See [`Self::start_lines`] for details on line decoding and thread behaviour.
    pub fn start_lines_with_options<F>(
        &self,
        pipe: impl Into<OwnedFd>,
        options: DrainOptions,
        on_line: F,
    ) -> std::io::Result<ChildFdDrain>
    where
        F: FnMut(&str) + Send + 'static,
    {
        let sink = LineSink::new(DEFAULT_MAX_LINE_BYTES, Box::new(on_line));
        let drain =
            ChildFdDrain::start_internal(pipe, true, options, DrainRetention::Discard, Some(sink))?;
        self.track(&drain);
        Ok(drain)
    }

    fn track(&self, drain: &ChildFdDrain) {
        let mut drains = lock_unpoisoned(&self.inner.live_drains);
        drains.retain(|weak| weak.strong_count() > 0);
        drains.push(Arc::downgrade(&drain.state));
    }
}

struct DrainState {
    observed: AtomicBool,
    dedicated_only: bool,
    #[cfg(target_os = "macos")]
    is_collect: bool,
    finish_requested: AtomicBool,
    #[cfg(target_os = "macos")]
    finish_timeout: Duration,
    mode: AtomicU8,
    buffer: Mutex<DrainBuffer>,
    done: (Mutex<bool>, Condvar),
    #[cfg(target_os = "macos")]
    wake: std::os::unix::net::UnixStream,
}

impl DrainState {
    fn mode(&self) -> DrainMode {
        DrainMode::from_u8(self.mode.load(Ordering::Acquire))
    }

    fn record_bytes_seen(&self, count: usize) {
        lock_unpoisoned(&self.buffer).record_seen(count);
    }

    fn append_bytes(&self, chunk: &[u8]) {
        lock_unpoisoned(&self.buffer).append(chunk);
    }

    fn mark_done(&self) {
        self.mode
            .store(DrainMode::Finished as u8, Ordering::Release);
        let mut done = lock_unpoisoned(&self.done.0);
        *done = true;
        self.done.1.notify_all();
    }

    #[cfg(target_os = "macos")]
    fn notify(&self) {
        use std::io::Write;
        let mut wake = &self.wake;
        let _ = wake.write(&[1]);
    }

    #[cfg(not(target_os = "macos"))]
    fn notify(&self) {}
}

/// Captures one child file descriptor while allowing its reader strategy to change at runtime.
pub struct ChildFdDrain {
    state: Arc<DrainState>,
}

impl ChildFdDrain {
    /// Starts a standalone drain in dedicated mode with default [`DrainOptions`].
    pub fn start(pipe: impl Into<OwnedFd>) -> std::io::Result<Self> {
        Self::start_with_options(pipe, DrainOptions::default())
    }

    /// Starts a standalone drain in dedicated mode with custom [`DrainOptions`].
    pub fn start_with_options(
        pipe: impl Into<OwnedFd>,
        options: DrainOptions,
    ) -> std::io::Result<Self> {
        Self::start_with_options_and_retention(pipe, options, DrainRetention::Collect)
    }

    /// Starts a standalone drain in dedicated mode with the given [`DrainRetention`] policy and
    /// default [`DrainOptions`].
    pub fn start_with_retention(
        pipe: impl Into<OwnedFd>,
        retention: DrainRetention,
    ) -> std::io::Result<Self> {
        Self::start_with_options_and_retention(pipe, DrainOptions::default(), retention)
    }

    /// Starts a standalone drain in dedicated mode with custom [`DrainOptions`] and
    /// [`DrainRetention`].
    pub fn start_with_options_and_retention(
        pipe: impl Into<OwnedFd>,
        options: DrainOptions,
        retention: DrainRetention,
    ) -> std::io::Result<Self> {
        Self::start_internal(pipe, true, options, retention, None)
    }

    /// Starts a standalone line-callback drain in dedicated mode with default [`DrainOptions`].
    ///
    /// Lines are decoded as lossy UTF-8 as bytes arrive, split on `\n` (with optional trailing
    /// `\r` stripped), and any trailing unterminated final line is delivered before completion.
    /// Individual unterminated lines are chunked at [`DEFAULT_MAX_LINE_BYTES`] so memory remains
    /// bounded. When the `macos-qos` feature is enabled, the reader thread uses
    /// `QOS_CLASS_UTILITY`.
    pub fn start_lines<F>(pipe: impl Into<OwnedFd>, on_line: F) -> std::io::Result<Self>
    where
        F: FnMut(&str) + Send + 'static,
    {
        Self::start_lines_with_options(pipe, DrainOptions::default(), on_line)
    }

    /// Starts a standalone line-callback drain in dedicated mode with custom [`DrainOptions`].
    ///
    /// See [`Self::start_lines`] for details on line decoding and chunking.
    pub fn start_lines_with_options<F>(
        pipe: impl Into<OwnedFd>,
        options: DrainOptions,
        on_line: F,
    ) -> std::io::Result<Self>
    where
        F: FnMut(&str) + Send + 'static,
    {
        let sink = LineSink::new(DEFAULT_MAX_LINE_BYTES, Box::new(on_line));
        Self::start_internal(pipe, true, options, DrainRetention::Discard, Some(sink))
    }

    fn start_internal(
        pipe: impl Into<OwnedFd>,
        observed: bool,
        options: DrainOptions,
        retention: DrainRetention,
        line_sink: Option<LineSink>,
    ) -> std::io::Result<Self> {
        #[cfg(not(target_os = "macos"))]
        let _ = options;
        let dedicated_only = line_sink.is_some();
        #[cfg(target_os = "macos")]
        let is_collect = !dedicated_only && matches!(retention, DrainRetention::Collect);
        let observed = observed || dedicated_only;
        let file = File::from(pipe.into());
        #[cfg(target_os = "macos")]
        macos::set_nonblocking(&file)?;
        #[cfg(target_os = "macos")]
        let (wake_reader, wake_writer) = {
            let pair = std::os::unix::net::UnixStream::pair()?;
            pair.1.set_nonblocking(true)?;
            pair
        };
        let initial_mode = {
            #[cfg(target_os = "macos")]
            {
                if observed {
                    DrainMode::Dedicated
                } else {
                    DrainMode::Shared
                }
            }
            #[cfg(not(target_os = "macos"))]
            {
                DrainMode::Dedicated
            }
        };
        let state = Arc::new(DrainState {
            observed: AtomicBool::new(observed),
            dedicated_only,
            #[cfg(target_os = "macos")]
            is_collect,
            finish_requested: AtomicBool::new(false),
            #[cfg(target_os = "macos")]
            finish_timeout: options.finish_timeout,
            mode: AtomicU8::new(initial_mode as u8),
            buffer: Mutex::new(DrainBuffer::new(retention)),
            done: (Mutex::new(false), Condvar::new()),
            #[cfg(target_os = "macos")]
            wake: wake_writer,
        });

        #[cfg(target_os = "macos")]
        if observed {
            spawn_dedicated(file, Arc::clone(&state), wake_reader, line_sink);
        } else if let Some(poller) = shared_poller() {
            poller.register(file, Arc::clone(&state), wake_reader);
        } else {
            spawn_dedicated(file, Arc::clone(&state), wake_reader, None);
        }

        #[cfg(not(target_os = "macos"))]
        spawn_portable_dedicated(file, Arc::clone(&state), line_sink);

        Ok(Self { state })
    }

    /// Returns the currently active drain strategy.
    pub fn mode(&self) -> DrainMode {
        self.state.mode()
    }

    /// Finishes draining after the direct child exits and returns all captured bytes.
    ///
    /// On macOS, drains currently available bytes without waiting for descendants that inherited
    /// the pipe to close it (bounded by [`DrainOptions::finish_timeout`], 250 ms by default).
    pub fn finish(self) -> Vec<u8> {
        self.finish_output().bytes
    }

    /// Finishes draining after the direct child exits and returns retained bytes along with
    /// total bytes seen and truncation status.
    ///
    /// On macOS, drains currently available bytes without waiting for descendants that inherited
    /// the pipe to close it (bounded by [`DrainOptions::finish_timeout`], 250 ms by default).
    pub fn finish_output(self) -> DrainOutput {
        self.state.finish_requested.store(true, Ordering::Release);
        self.state.notify();
        #[cfg(target_os = "macos")]
        if let Some(poller) = shared_poller() {
            poller.notify();
        }
        {
            let done = lock_unpoisoned(&self.state.done.0);
            let _guard = self
                .state
                .done
                .1
                .wait_while(done, |done| !*done)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        let mut buffer = lock_unpoisoned(&self.state.buffer);
        buffer.take_output(self.state.dedicated_only)
    }
}

#[cfg(not(target_os = "macos"))]
fn spawn_portable_dedicated(
    mut file: File,
    state: Arc<DrainState>,
    mut line_sink: Option<LineSink>,
) {
    std::thread::spawn(move || {
        let _done_guard = MarkDoneOnDrop::new(Arc::clone(&state));
        let mut scratch = vec![0u8; SCRATCH_CHUNK];
        loop {
            match file.read(&mut scratch) {
                Ok(0) => break,
                Ok(n) => {
                    if let Some(sink) = line_sink.as_mut() {
                        state.record_bytes_seen(n);
                        sink.push(&scratch[..n]);
                    } else {
                        state.append_bytes(&scratch[..n]);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        if let Some(sink) = line_sink.as_mut() {
            sink.finish();
        }
    });
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use std::collections::HashMap;
    use std::io::ErrorKind;
    use std::mem::MaybeUninit;
    use std::os::fd::{AsRawFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::OnceLock;
    use std::thread;

    #[cfg(feature = "macos-qos")]
    fn set_thread_qos(qos_class: libc::qos_class_t) {
        // SAFETY: `pthread_set_qos_class_self_np` operates on the calling thread and has no
        // pointer or memory preconditions.
        let _ = unsafe { libc::pthread_set_qos_class_self_np(qos_class, 0) };
    }

    #[cfg(not(feature = "macos-qos"))]
    fn set_thread_qos(_qos_class: libc::qos_class_t) {}

    pub(super) struct Registration {
        file: File,
        state: Arc<DrainState>,
        wake_reader: UnixStream,
    }

    pub(super) struct SharedPoller {
        registrations: Sender<Registration>,
        wake: UnixStream,
    }

    impl SharedPoller {
        pub(super) fn register(&self, file: File, state: Arc<DrainState>, wake_reader: UnixStream) {
            let registration = Registration {
                file,
                state,
                wake_reader,
            };
            if let Err(error) = self.registrations.send(registration) {
                let registration = error.0;
                super::spawn_dedicated(
                    registration.file,
                    registration.state,
                    registration.wake_reader,
                    None,
                );
            } else {
                self.notify();
            }
        }

        pub(super) fn notify(&self) {
            use std::io::Write;
            let mut wake = &self.wake;
            let _ = wake.write(&[1]);
        }
    }

    static SHARED_POLLER: OnceLock<Option<SharedPoller>> = OnceLock::new();

    pub(super) fn shared_poller() -> Option<&'static SharedPoller> {
        SHARED_POLLER
            .get_or_init(|| {
                let (tx, rx) = mpsc::channel();
                let (wake_reader, wake_writer) = UnixStream::pair().ok()?;
                wake_writer.set_nonblocking(true).ok()?;
                thread::Builder::new()
                    .name("starpipe-kqueue".to_string())
                    .spawn(move || run_shared_poller(rx, wake_reader))
                    .ok()?;
                Some(SharedPoller {
                    registrations: tx,
                    wake: wake_writer,
                })
            })
            .as_ref()
    }

    pub(super) fn set_nonblocking(file: &File) -> std::io::Result<()> {
        let fd = file.as_raw_fd();
        // Readiness is advisory. Neither a stale event nor a finish request may
        // leave a reader blocked behind a descendant holding the pipe open.
        // SAFETY: `fd` is a valid open descriptor borrowed from `file`.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        // SAFETY: `fd` is valid and `flags` came from `F_GETFL`.
        if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    fn event(fd: RawFd, flags: u16) -> libc::kevent {
        libc::kevent {
            ident: fd as usize,
            filter: libc::EVFILT_READ,
            flags,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }
    }

    fn submit(kqueue: RawFd, change: &libc::kevent) -> std::io::Result<()> {
        // SAFETY: `change` points to one initialized `kevent`; output list is null/0.
        let result =
            unsafe { libc::kevent(kqueue, change, 1, std::ptr::null_mut(), 0, std::ptr::null()) };
        if result < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn drain_wake(wake: &mut UnixStream) {
        let _ = wake.set_nonblocking(true);
        let mut buffer = [0_u8; 128];
        loop {
            match wake.read(&mut buffer) {
                Ok(0) => break,
                Ok(_) => {}
                Err(ref error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
        let _ = wake.set_nonblocking(false);
    }

    const READ_CHUNK: usize = 262_144;
    const MAX_READ_BURST: usize = 4 * 1024 * 1024;

    fn read_ready_collect(file: &mut File, state: &DrainState) -> bool {
        let fd = file.as_raw_fd();
        let mut total_read = 0usize;
        let mut buffer = lock_unpoisoned(&state.buffer);
        let mut keep = true;
        while total_read < MAX_READ_BURST {
            buffer.bytes.reserve(READ_CHUNK);
            let len = buffer.bytes.len();
            let max_read = (buffer.bytes.capacity() - len).min(READ_CHUNK);
            // SAFETY: `buffer.bytes.reserve(READ_CHUNK)` ensures `max_read` writable bytes
            // starting at `buffer.bytes.as_mut_ptr().add(len)`. `libc::read` writes at most
            // `max_read` bytes and returns the exact count written.
            let rc = unsafe {
                libc::read(
                    fd,
                    buffer.bytes.as_mut_ptr().add(len).cast::<libc::c_void>(),
                    max_read,
                )
            };
            if rc > 0 {
                let count = rc as usize;
                // SAFETY: `libc::read` initialized `count <= max_read` bytes at `len`.
                unsafe { buffer.bytes.set_len(len + count) };
                total_read += count;
                if count < max_read {
                    // Yield to level-triggered kqueue on short read instead of an extra EAGAIN syscall.
                    break;
                }
                continue;
            }
            if rc == 0 {
                keep = false;
                break;
            }
            let error = std::io::Error::last_os_error();
            match error.kind() {
                ErrorKind::Interrupted => continue,
                ErrorKind::WouldBlock => break,
                _ => {
                    keep = false;
                    break;
                }
            }
        }
        buffer.bytes_seen = buffer.bytes_seen.saturating_add(total_read);
        keep
    }

    fn read_ready_buffered(
        file: &mut File,
        state: &DrainState,
        scratch: &mut Vec<u8>,
        mut line_sink: Option<&mut LineSink>,
    ) -> bool {
        if scratch.is_empty() {
            scratch.resize(SCRATCH_CHUNK, 0);
        }
        let mut total_read = 0usize;
        while total_read < MAX_READ_BURST {
            match file.read(scratch) {
                Ok(0) => return false,
                Ok(count) => {
                    total_read += count;
                    if let Some(sink) = line_sink.as_deref_mut() {
                        state.record_bytes_seen(count);
                        sink.push(&scratch[..count]);
                    } else {
                        state.append_bytes(&scratch[..count]);
                    }
                    if count < scratch.len() {
                        break;
                    }
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == ErrorKind::WouldBlock => return true,
                Err(_) => return false,
            }
        }
        true
    }

    fn read_ready(
        file: &mut File,
        state: &DrainState,
        scratch: &mut Vec<u8>,
        line_sink: Option<&mut LineSink>,
    ) -> bool {
        if state.is_collect {
            read_ready_collect(file, state)
        } else {
            read_ready_buffered(file, state, scratch, line_sink)
        }
    }

    // The direct child has exited. Capture its buffered tail, but do not wait
    // for a descendant holding the write end open or continuously producing data.
    fn finish_available(
        file: &mut File,
        state: &DrainState,
        scratch: &mut Vec<u8>,
        mut line_sink: Option<&mut LineSink>,
    ) {
        let deadline = std::time::Instant::now() + state.finish_timeout;
        while std::time::Instant::now() < deadline {
            let mut descriptor = libc::pollfd {
                fd: file.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: descriptor is a valid single pollfd; timeout is nonblocking.
            let ready = unsafe { libc::poll(&mut descriptor, 1, 0) };
            if ready < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() == ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if ready == 0
                || descriptor.revents & (libc::POLLIN | libc::POLLHUP) == 0
                || !read_ready(file, state, scratch, line_sink.as_deref_mut())
            {
                break;
            }
        }
        if let Some(sink) = line_sink {
            sink.finish();
        }
        state.mark_done();
    }

    fn finish_on_worker(
        entry: Registration,
        spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> std::io::Result<()>,
    ) {
        // Transfer ownership only after thread creation succeeds. A failed
        // spawn drops its closure, so that closure must not yet own the FD.
        let (tx, rx) = mpsc::sync_channel::<Registration>(1);
        let worker = Box::new(move || {
            if let Ok(mut entry) = rx.recv() {
                let _done_guard = MarkDoneOnDrop::new(Arc::clone(&entry.state));
                let mut scratch = Vec::new();
                finish_available(&mut entry.file, &entry.state, &mut scratch, None);
            }
        });
        let mut entry = match spawn(worker) {
            Ok(()) => match tx.send(entry) {
                Ok(()) => return,
                Err(error) => error.0,
            },
            Err(_) => entry,
        };
        // Resource exhaustion may briefly delay shared polling, but must not
        // discard the unread tail. The bounded drain marks completion itself.
        let mut scratch = Vec::new();
        finish_available(&mut entry.file, &entry.state, &mut scratch, None);
    }

    fn wait_one(kqueue: RawFd) -> std::io::Result<libc::kevent> {
        let mut output = MaybeUninit::<libc::kevent>::uninit();
        // SAFETY: `output` is a valid out-pointer for one `kevent`; input list is null/0.
        let count = unsafe {
            libc::kevent(
                kqueue,
                std::ptr::null(),
                0,
                output.as_mut_ptr(),
                1,
                std::ptr::null(),
            )
        };
        if count < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            // SAFETY: `kevent` returned `>= 0` (blocking wait with no timeout yields 1 event).
            Ok(unsafe { output.assume_init() })
        }
    }

    fn run_dedicated_fallback(rx: Receiver<Registration>) {
        // Keep receiving after a poller failure so no queued/racing registration
        // loses its owner without waking finish(). Future jobs use dedicated FDs.
        while let Ok(entry) = rx.recv() {
            super::spawn_dedicated(entry.file, entry.state, entry.wake_reader, None);
        }
    }

    fn run_shared_poller(rx: Receiver<Registration>, mut wake: UnixStream) {
        // Use UTILITY rather than BACKGROUND so Apple Silicon does not throttle
        // active pipe draining onto efficiency cores.
        set_thread_qos(libc::qos_class_t::QOS_CLASS_UTILITY);
        // SAFETY: `kqueue()` takes no arguments and returns a new fd or -1.
        let kqueue = unsafe { libc::kqueue() };
        if kqueue < 0 {
            run_dedicated_fallback(rx);
            return;
        }
        let wake_fd = wake.as_raw_fd();
        if submit(kqueue, &event(wake_fd, libc::EV_ADD | libc::EV_ENABLE)).is_err() {
            // SAFETY: `kqueue` is an owned, valid fd.
            unsafe { libc::close(kqueue) };
            run_dedicated_fallback(rx);
            return;
        }
        let mut entries: HashMap<RawFd, Registration> = HashMap::new();
        let mut scratch = Vec::new();
        loop {
            let ready = match wait_one(kqueue) {
                Ok(ready) => ready,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    // SAFETY: `kqueue` is an owned, valid fd.
                    unsafe { libc::close(kqueue) };
                    for (_, entry) in entries.drain() {
                        super::spawn_dedicated(entry.file, entry.state, entry.wake_reader, None);
                    }
                    run_dedicated_fallback(rx);
                    return;
                }
            };
            let fd = ready.ident as RawFd;
            if fd == wake_fd {
                drain_wake(&mut wake);
                while let Ok(registration) = rx.try_recv() {
                    let fd = registration.file.as_raw_fd();
                    if submit(kqueue, &event(fd, libc::EV_ADD | libc::EV_ENABLE)).is_ok() {
                        registration
                            .state
                            .mode
                            .store(DrainMode::Shared as u8, Ordering::Release);
                        entries.insert(fd, registration);
                    } else {
                        registration.state.mark_done();
                    }
                }
                let finished: Vec<_> = entries
                    .iter()
                    .filter_map(|(&fd, entry)| {
                        entry
                            .state
                            .finish_requested
                            .load(Ordering::Acquire)
                            .then_some(fd)
                    })
                    .collect();
                for fd in finished {
                    // Best effort: closing the owned file also unregisters it.
                    let _ = submit(kqueue, &event(fd, libc::EV_DELETE));
                    if let Some(entry) = entries.remove(&fd) {
                        // Keep unrelated shared drains responsive on successful
                        // handoff; retain the FD for bounded fallback on failure.
                        finish_on_worker(entry, |job| {
                            thread::Builder::new()
                                .name("starpipe-final-drain".into())
                                .spawn(job)
                                .map(|_| ())
                        });
                    }
                }
                let promote: Vec<_> = entries
                    .iter()
                    .filter_map(|(&fd, entry)| {
                        entry.state.observed.load(Ordering::Acquire).then_some(fd)
                    })
                    .collect();
                for fd in promote {
                    let _ = submit(kqueue, &event(fd, libc::EV_DELETE));
                    if let Some(entry) = entries.remove(&fd) {
                        super::spawn_dedicated(entry.file, entry.state, entry.wake_reader, None);
                    }
                }
                continue;
            }
            let keep = entries
                .get_mut(&fd)
                .map(|entry| read_ready(&mut entry.file, &entry.state, &mut scratch, None))
                .unwrap_or(false);
            if !keep {
                if let Some(entry) = entries.remove(&fd) {
                    entry.state.mark_done();
                }
            }
        }
    }

    pub(super) fn spawn_dedicated(
        mut file: File,
        state: Arc<DrainState>,
        mut wake: UnixStream,
        mut line_sink: Option<LineSink>,
    ) {
        thread::spawn(move || {
            let mut done_guard = MarkDoneOnDrop::new(Arc::clone(&state));
            set_thread_qos(libc::qos_class_t::QOS_CLASS_UTILITY);
            state
                .mode
                .store(DrainMode::Dedicated as u8, Ordering::Release);
            let mut scratch = Vec::new();
            // SAFETY: `kqueue()` takes no arguments and returns a new fd or -1.
            let kqueue = unsafe { libc::kqueue() };
            if kqueue < 0 {
                // Resource exhaustion must not turn finish into an EOF-only
                // wait. Poll at a bounded interval until finish or readability.
                loop {
                    if state.finish_requested.load(Ordering::Acquire) {
                        finish_available(&mut file, &state, &mut scratch, line_sink.as_mut());
                        return;
                    }
                    if !state.dedicated_only && !state.observed.load(Ordering::Acquire) {
                        if let Some(poller) = super::shared_poller() {
                            done_guard.disarm();
                            poller.register(file, state, wake);
                            return;
                        }
                    }
                    let mut descriptor = libc::pollfd {
                        fd: file.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: `descriptor` is a valid single `pollfd`.
                    let ready = unsafe { libc::poll(&mut descriptor, 1, 100) };
                    if ready < 0 {
                        let error = std::io::Error::last_os_error();
                        if error.kind() == ErrorKind::Interrupted {
                            continue;
                        }
                        if let Some(sink) = line_sink.as_mut() {
                            sink.finish();
                        }
                        return;
                    }
                    if ready > 0
                        && (descriptor.revents & (libc::POLLIN | libc::POLLHUP) == 0
                            || !read_ready(&mut file, &state, &mut scratch, line_sink.as_mut()))
                    {
                        if let Some(sink) = line_sink.as_mut() {
                            sink.finish();
                        }
                        return;
                    }
                }
            }
            let file_fd = file.as_raw_fd();
            let wake_fd = wake.as_raw_fd();
            if submit(kqueue, &event(file_fd, libc::EV_ADD | libc::EV_ENABLE)).is_err()
                || submit(kqueue, &event(wake_fd, libc::EV_ADD | libc::EV_ENABLE)).is_err()
            {
                if let Some(sink) = line_sink.as_mut() {
                    sink.finish();
                }
                // SAFETY: `kqueue` is an owned, valid fd.
                unsafe { libc::close(kqueue) };
                return;
            }
            loop {
                if state.finish_requested.load(Ordering::Acquire) {
                    finish_available(&mut file, &state, &mut scratch, line_sink.as_mut());
                    // SAFETY: `kqueue` is an owned, valid fd.
                    unsafe { libc::close(kqueue) };
                    return;
                }
                let ready = match wait_one(kqueue) {
                    Ok(ready) => ready,
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => {
                        finish_available(&mut file, &state, &mut scratch, line_sink.as_mut());
                        // SAFETY: `kqueue` is an owned, valid fd.
                        unsafe { libc::close(kqueue) };
                        return;
                    }
                };
                if ready.ident as RawFd == wake_fd {
                    drain_wake(&mut wake);
                    if !state.dedicated_only
                        && !state.observed.load(Ordering::Acquire)
                        && !state.finish_requested.load(Ordering::Acquire)
                    {
                        if let Some(poller) = super::shared_poller() {
                            // SAFETY: `kqueue` is an owned, valid fd.
                            unsafe { libc::close(kqueue) };
                            done_guard.disarm();
                            poller.register(file, state, wake);
                            return;
                        }
                    }
                } else if !read_ready(&mut file, &state, &mut scratch, line_sink.as_mut()) {
                    if let Some(sink) = line_sink.as_mut() {
                        sink.finish();
                    }
                    // SAFETY: `kqueue` is an owned, valid fd.
                    unsafe { libc::close(kqueue) };
                    return;
                }
            }
        });
    }

    #[cfg(test)]
    mod final_worker_tests {
        use super::*;
        use std::io::Write;

        #[test]
        fn stale_readiness_does_not_block_a_live_drain() {
            let (reader, writer) = UnixStream::pair().unwrap();
            let duplicate = reader.try_clone().unwrap();
            let drain = ChildFdDrain::start(reader).unwrap();
            let state = Arc::clone(&drain.state);
            let (tx, rx) = mpsc::channel();
            let worker = thread::spawn(move || {
                let mut file = File::from(OwnedFd::from(duplicate));
                let mut scratch = Vec::new();
                tx.send(read_ready(&mut file, &state, &mut scratch, None))
                    .unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(2));
            // Release EOF even on failure so the regression cannot strand a reader.
            drop(writer);
            worker.join().unwrap();
            let _ = drain.finish();
            assert!(result.expect("stale readiness must not block until writer EOF"));
        }

        #[test]
        fn failed_worker_start_or_handoff_preserves_unread_tail() {
            for spawn_fails in [true, false] {
                let (reader, mut writer) = UnixStream::pair().unwrap();
                let (wake_reader, wake) = UnixStream::pair().unwrap();
                let state = Arc::new(DrainState {
                    observed: AtomicBool::new(false),
                    dedicated_only: false,
                    is_collect: true,
                    finish_requested: AtomicBool::new(true),
                    finish_timeout: DEFAULT_FINISH_TIMEOUT,
                    mode: AtomicU8::new(DrainMode::Shared as u8),
                    buffer: Mutex::new(DrainBuffer::new(DrainRetention::Collect)),
                    done: (Mutex::new(false), Condvar::new()),
                    wake,
                });
                writer.write_all(b"unread-direct-child-tail").unwrap();
                let entry = Registration {
                    file: File::from(OwnedFd::from(reader)),
                    state: Arc::clone(&state),
                    wake_reader,
                };
                finish_on_worker(entry, |job| {
                    // Drop the receiver without executing the job, just as a
                    // failed spawn (or an exited worker) would do.
                    drop(job);
                    if spawn_fails {
                        Err(std::io::Error::from(ErrorKind::WouldBlock))
                    } else {
                        Ok(())
                    }
                });
                assert_eq!(
                    state.buffer.lock().unwrap().bytes,
                    b"unread-direct-child-tail"
                );
                assert!(*state.done.0.lock().unwrap());
                assert_eq!(state.mode(), DrainMode::Finished);
                // Keep the inherited writer open until after completion.
                drop(writer);
            }
        }
    }
}

#[cfg(target_os = "macos")]
fn shared_poller() -> Option<&'static macos::SharedPoller> {
    macos::shared_poller()
}

#[cfg(target_os = "macos")]
fn spawn_dedicated(
    file: File,
    state: Arc<DrainState>,
    wake_reader: std::os::unix::net::UnixStream,
    line_sink: Option<LineSink>,
) {
    macos::spawn_dedicated(file, state, wake_reader, line_sink);
}

#[cfg(test)]
mod line_sink_tests {
    use super::*;

    #[test]
    fn line_sink_handles_chunks_crlf_and_unterminated_tail() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let lines_cb = Arc::clone(&lines);
        let mut sink = LineSink::new(
            1024,
            Box::new(move |line| lines_cb.lock().unwrap().push(line.to_string())),
        );
        sink.push(b"hel");
        sink.push(b"lo\r");
        sink.push(b"\n\nsec");
        sink.push(b"ond\nlast");
        sink.finish();
        assert_eq!(*lines.lock().unwrap(), vec!["hello", "", "second", "last"]);
    }

    #[test]
    fn line_sink_chunks_oversized_unterminated_lines_on_utf8_boundaries() {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let lines_cb = Arc::clone(&lines);
        // 7-byte cap with a 2-byte UTF-8 sequence starting at byte 6.
        let mut sink = LineSink::new(
            7,
            Box::new(move |line| lines_cb.lock().unwrap().push(line.to_string())),
        );
        sink.push("abcdefégh".as_bytes());
        sink.finish();
        assert_eq!(*lines.lock().unwrap(), vec!["abcdef", "égh"]);

        let emoji_lines = Arc::new(Mutex::new(Vec::new()));
        let emoji_cb = Arc::clone(&emoji_lines);
        // 7-byte cap with a 4-byte UTF-8 sequence starting at byte 4.
        let mut sink = LineSink::new(
            7,
            Box::new(move |line| emoji_cb.lock().unwrap().push(line.to_string())),
        );
        sink.push("abcd😀z".as_bytes());
        sink.finish();
        assert_eq!(*emoji_lines.lock().unwrap(), vec!["abcd", "😀z"]);

        let exact_lines = Arc::new(Mutex::new(Vec::new()));
        let exact_cb = Arc::clone(&exact_lines);
        let mut sink = LineSink::new(
            5,
            Box::new(move |line| exact_cb.lock().unwrap().push(line.to_string())),
        );
        sink.push(b"hello");
        sink.push(b"\nnext");
        sink.finish();
        assert_eq!(*exact_lines.lock().unwrap(), vec!["hello", "next"]);
    }

    #[test]
    fn shared_budget_never_over_allocates() {
        let budget = AtomicUsize::new(100);
        assert_eq!(reserve_shared(&budget, 60), 60);
        assert_eq!(reserve_shared(&budget, 80), 40);
        assert_eq!(reserve_shared(&budget, 10), 0);
        assert_eq!(budget.load(Ordering::Acquire), 0);
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::net::UnixStream;
    use std::thread;
    use std::time::Instant;

    fn wait_for_mode(drain: &ChildFdDrain, expected: DrainMode) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while drain.mode() != expected && Instant::now() < deadline {
            thread::yield_now();
        }
        assert_eq!(drain.mode(), expected);
    }

    #[test]
    fn finish_does_not_wait_for_an_inherited_writer() {
        for observed in [false, true] {
            let controller = DrainController::with_observed(observed);
            let (reader, mut writer) = UnixStream::pair().unwrap();
            writer.write_all(b"direct-child-tail").unwrap();
            let drain = controller.start(reader).unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let worker = thread::spawn(move || tx.send(drain.finish()).unwrap());
            let result = rx.recv_timeout(Duration::from_secs(2));
            assert_eq!(
                result.expect("finish must not wait for inherited writer EOF"),
                b"direct-child-tail"
            );
            drop(writer);
            worker.join().unwrap();
        }
    }

    #[test]
    fn finishing_one_shared_drain_does_not_block_another() {
        let controller = DrainController::with_observed(false);
        let (reader, writer) = UnixStream::pair().unwrap();
        let first = controller.start(reader).unwrap();
        let state = Arc::clone(&first.state);
        // Hold completion, not the FD: a finalizer blocked here must not own
        // the shared poller needed by the second drain.
        let completion = state.done.0.lock().unwrap();
        let first_worker = thread::spawn(move || first.finish());
        let deadline = Instant::now() + Duration::from_secs(2);
        while state.mode() != DrainMode::Finished && Instant::now() < deadline {
            thread::yield_now();
        }
        assert_eq!(state.mode(), DrainMode::Finished);
        let (reader, mut second_writer) = UnixStream::pair().unwrap();
        second_writer.write_all(b"independent-tail").unwrap();
        let second = controller.start(reader).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let second_worker = thread::spawn(move || tx.send(second.finish()).unwrap());
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2))
                .expect("shared poller remains responsive"),
            b"independent-tail"
        );
        drop(completion);
        drop(writer);
        drop(second_writer);
        first_worker.join().unwrap();
        second_worker.join().unwrap();
    }

    #[test]
    fn flips_modes_without_losing_or_duplicating_bytes() {
        let controller = DrainController::with_observed(true);
        let (reader, mut writer) = UnixStream::pair().expect("pipe");
        let drain = controller.start(reader).expect("drain");
        writer.write_all(b"dedicated-").expect("write dedicated");
        controller.set_observed(false);
        wait_for_mode(&drain, DrainMode::Shared);
        writer.write_all(b"shared-").expect("write shared");
        controller.set_observed(true);
        wait_for_mode(&drain, DrainMode::Dedicated);
        writer
            .write_all(b"dedicated-again")
            .expect("write dedicated again");
        drop(writer);
        assert_eq!(drain.finish(), b"dedicated-shared-dedicated-again");
    }

    #[test]
    fn poisoned_buffer_mutex_is_recovered_on_finish() {
        let (reader, mut writer) = UnixStream::pair().unwrap();
        writer.write_all(b"preserved").unwrap();
        drop(writer);
        let drain = ChildFdDrain::start(reader).unwrap();
        let state = Arc::clone(&drain.state);
        let _ = thread::spawn(move || {
            let _guard = state.buffer.lock().unwrap();
            panic!("simulate mutex poison");
        })
        .join();
        assert_eq!(drain.finish(), b"preserved");
    }

    #[test]
    fn unobserved_drains_share_the_poller() {
        let controller = DrainController::with_observed(false);
        let mut drains = Vec::new();
        let mut writers = Vec::new();
        for _ in 0..32 {
            let (reader, writer) = UnixStream::pair().expect("pipe");
            drains.push(controller.start(reader).expect("drain"));
            writers.push(writer);
        }
        assert!(drains.iter().all(|drain| drain.mode() == DrainMode::Shared));
        drop(writers);
        for drain in drains {
            assert!(drain.finish().is_empty());
        }
    }

    #[test]
    fn line_drain_stays_dedicated_when_controller_demotes() {
        let controller = DrainController::with_observed(false);
        let (reader, mut writer) = UnixStream::pair().unwrap();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let lines_for_cb = Arc::clone(&lines);
        let drain = controller
            .start_lines(reader, move |line| {
                lines_for_cb.lock().unwrap().push(line.to_string());
            })
            .unwrap();
        assert_eq!(drain.mode(), DrainMode::Dedicated);
        controller.set_observed(false);
        writer.write_all(b"alpha\nbeta").unwrap();
        drop(writer);
        let output = drain.finish_output();
        assert!(output.bytes.is_empty());
        assert_eq!(output.bytes_seen, 10);
        assert!(!output.truncated);
        assert_eq!(*lines.lock().unwrap(), vec!["alpha", "beta"]);
    }
}
