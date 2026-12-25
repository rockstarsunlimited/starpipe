//! Two-mode drains for child-process output pipes.
//!
//! Observed drains get a dedicated reader thread. Unobserved drains are multiplexed by one
//! shared `kqueue` thread on macOS. A drain owns its [`File`] in exactly one mode at a time;
//! transitions transfer that ownership over a channel.

use std::fs::File;
#[cfg(not(target_os = "macos"))]
use std::io::Read;
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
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
    pub fn set_observed(&self, observed: bool) {
        self.inner.observed.store(observed, Ordering::Release);
        {
            let mut drains = lock_unpoisoned(&self.inner.live_drains);
            drains.retain(|weak| {
                let Some(state) = weak.upgrade() else {
                    return false;
                };
                state.observed.store(observed, Ordering::Release);
                if state.mode() == DrainMode::Dedicated {
                    state.notify();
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
        let observed = self.is_observed();
        let drain = ChildFdDrain::start_internal(pipe, observed, options)?;
        let mut drains = lock_unpoisoned(&self.inner.live_drains);
        drains.retain(|weak| weak.strong_count() > 0);
        drains.push(Arc::downgrade(&drain.state));
        Ok(drain)
    }
}

struct DrainState {
    observed: AtomicBool,
    finish_requested: AtomicBool,
    #[cfg(target_os = "macos")]
    finish_timeout: Duration,
    mode: AtomicU8,
    bytes: Mutex<Vec<u8>>,
    done: (Mutex<bool>, Condvar),
    #[cfg(target_os = "macos")]
    wake: std::os::unix::net::UnixStream,
}

impl DrainState {
    fn mode(&self) -> DrainMode {
        DrainMode::from_u8(self.mode.load(Ordering::Acquire))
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
        Self::start_internal(pipe, true, options)
    }

    fn start_internal(
        pipe: impl Into<OwnedFd>,
        observed: bool,
        options: DrainOptions,
    ) -> std::io::Result<Self> {
        #[cfg(not(target_os = "macos"))]
        let _ = options;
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
            finish_requested: AtomicBool::new(false),
            #[cfg(target_os = "macos")]
            finish_timeout: options.finish_timeout,
            mode: AtomicU8::new(initial_mode as u8),
            bytes: Mutex::new(Vec::new()),
            done: (Mutex::new(false), Condvar::new()),
            #[cfg(target_os = "macos")]
            wake: wake_writer,
        });

        #[cfg(target_os = "macos")]
        if observed {
            spawn_dedicated(file, Arc::clone(&state), wake_reader);
        } else if let Some(poller) = shared_poller() {
            poller.register(file, Arc::clone(&state), wake_reader);
        } else {
            spawn_dedicated(file, Arc::clone(&state), wake_reader);
        }

        #[cfg(not(target_os = "macos"))]
        spawn_portable_dedicated(file, Arc::clone(&state));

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
        let mut bytes = lock_unpoisoned(&self.state.bytes);
        std::mem::take(&mut *bytes)
    }
}

#[cfg(not(target_os = "macos"))]
fn spawn_portable_dedicated(mut file: File, state: Arc<DrainState>) {
    std::thread::spawn(move || {
        let _done_guard = MarkDoneOnDrop::new(Arc::clone(&state));
        let mut bytes = Vec::new();
        let _ = file.read_to_end(&mut bytes);
        let mut output = lock_unpoisoned(&state.bytes);
        output.extend_from_slice(&bytes);
    });
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use std::collections::HashMap;
    use std::io::{ErrorKind, Read};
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

    fn read_ready(file: &mut File, state: &DrainState) -> bool {
        let fd = file.as_raw_fd();
        let mut total_read = 0usize;
        let mut bytes = lock_unpoisoned(&state.bytes);
        while total_read < MAX_READ_BURST {
            bytes.reserve(READ_CHUNK);
            let len = bytes.len();
            let max_read = (bytes.capacity() - len).min(READ_CHUNK);
            // SAFETY: `bytes.reserve(READ_CHUNK)` ensures `max_read` writable bytes
            // starting at `bytes.as_mut_ptr().add(len)`. `libc::read` writes at most
            // `max_read` bytes and returns the exact count written.
            let rc = unsafe {
                libc::read(
                    fd,
                    bytes.as_mut_ptr().add(len).cast::<libc::c_void>(),
                    max_read,
                )
            };
            if rc > 0 {
                let count = rc as usize;
                // SAFETY: `libc::read` initialized `count <= max_read` bytes at `len`.
                unsafe { bytes.set_len(len + count) };
                total_read += count;
                if count < max_read {
                    // Yield to level-triggered kqueue on short read instead of an extra EAGAIN syscall.
                    break;
                }
                continue;
            }
            if rc == 0 {
                return false;
            }
            let error = std::io::Error::last_os_error();
            match error.kind() {
                ErrorKind::Interrupted => continue,
                ErrorKind::WouldBlock => return true,
                _ => return false,
            }
        }
        true
    }

    // The direct child has exited. Capture its buffered tail, but do not wait
    // for a descendant holding the write end open or continuously producing data.
    fn finish_available(file: &mut File, state: &DrainState) {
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
                || !read_ready(file, state)
            {
                break;
            }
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
                finish_available(&mut entry.file, &entry.state);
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
        finish_available(&mut entry.file, &entry.state);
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
            super::spawn_dedicated(entry.file, entry.state, entry.wake_reader);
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
        loop {
            let ready = match wait_one(kqueue) {
                Ok(ready) => ready,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    // SAFETY: `kqueue` is an owned, valid fd.
                    unsafe { libc::close(kqueue) };
                    for (_, entry) in entries.drain() {
                        super::spawn_dedicated(entry.file, entry.state, entry.wake_reader);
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
                        super::spawn_dedicated(entry.file, entry.state, entry.wake_reader);
                    }
                }
                continue;
            }
            let keep = entries
                .get_mut(&fd)
                .map(|entry| read_ready(&mut entry.file, &entry.state))
                .unwrap_or(false);
            if !keep {
                if let Some(entry) = entries.remove(&fd) {
                    entry.state.mark_done();
                }
            }
        }
    }

    pub(super) fn spawn_dedicated(mut file: File, state: Arc<DrainState>, mut wake: UnixStream) {
        thread::spawn(move || {
            let mut done_guard = MarkDoneOnDrop::new(Arc::clone(&state));
            set_thread_qos(libc::qos_class_t::QOS_CLASS_UTILITY);
            state
                .mode
                .store(DrainMode::Dedicated as u8, Ordering::Release);
            // SAFETY: `kqueue()` takes no arguments and returns a new fd or -1.
            let kqueue = unsafe { libc::kqueue() };
            if kqueue < 0 {
                // Resource exhaustion must not turn finish into an EOF-only
                // wait. Poll at a bounded interval until finish or readability.
                loop {
                    if state.finish_requested.load(Ordering::Acquire) {
                        finish_available(&mut file, &state);
                        return;
                    }
                    if !state.observed.load(Ordering::Acquire) {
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
                        return;
                    }
                    if ready > 0
                        && (descriptor.revents & (libc::POLLIN | libc::POLLHUP) == 0
                            || !read_ready(&mut file, &state))
                    {
                        return;
                    }
                }
            }
            let file_fd = file.as_raw_fd();
            let wake_fd = wake.as_raw_fd();
            if submit(kqueue, &event(file_fd, libc::EV_ADD | libc::EV_ENABLE)).is_err()
                || submit(kqueue, &event(wake_fd, libc::EV_ADD | libc::EV_ENABLE)).is_err()
            {
                // SAFETY: `kqueue` is an owned, valid fd.
                unsafe { libc::close(kqueue) };
                return;
            }
            loop {
                if state.finish_requested.load(Ordering::Acquire) {
                    finish_available(&mut file, &state);
                    // SAFETY: `kqueue` is an owned, valid fd.
                    unsafe { libc::close(kqueue) };
                    return;
                }
                let ready = match wait_one(kqueue) {
                    Ok(ready) => ready,
                    Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => {
                        finish_available(&mut file, &state);
                        // SAFETY: `kqueue` is an owned, valid fd.
                        unsafe { libc::close(kqueue) };
                        return;
                    }
                };
                if ready.ident as RawFd == wake_fd {
                    drain_wake(&mut wake);
                    if !state.observed.load(Ordering::Acquire)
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
                } else if !read_ready(&mut file, &state) {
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
                tx.send(read_ready(&mut file, &state)).unwrap();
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
                    finish_requested: AtomicBool::new(true),
                    finish_timeout: DEFAULT_FINISH_TIMEOUT,
                    mode: AtomicU8::new(DrainMode::Shared as u8),
                    bytes: Mutex::new(Vec::new()),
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
                assert_eq!(*state.bytes.lock().unwrap(), b"unread-direct-child-tail");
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
) {
    macos::spawn_dedicated(file, state, wake_reader);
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
    fn poisoned_bytes_mutex_is_recovered_on_finish() {
        let (reader, mut writer) = UnixStream::pair().unwrap();
        writer.write_all(b"preserved").unwrap();
        drop(writer);
        let drain = ChildFdDrain::start(reader).unwrap();
        let state = Arc::clone(&drain.state);
        let _ = thread::spawn(move || {
            let _guard = state.bytes.lock().unwrap();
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
}
