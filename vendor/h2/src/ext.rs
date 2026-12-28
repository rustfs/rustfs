//! Extensions specific to the HTTP/2 protocol.

use crate::hpack::BytesStr;

use bytes::Bytes;
use std::fmt;

/// Represents the `:protocol` pseudo-header used by
/// the [Extended CONNECT Protocol].
///
/// [Extended CONNECT Protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
#[derive(Clone, Eq, PartialEq)]
pub struct Protocol {
    value: BytesStr,
}

impl Protocol {
    /// Converts a static string to a protocol name.
    pub const fn from_static(value: &'static str) -> Self {
        Self {
            value: BytesStr::from_static(value),
        }
    }

    /// Returns a str representation of the header.
    pub fn as_str(&self) -> &str {
        self.value.as_str()
    }

    pub(crate) fn try_from(bytes: Bytes) -> Result<Self, std::str::Utf8Error> {
        Ok(Self {
            value: BytesStr::try_from(bytes)?,
        })
    }
}

impl<'a> From<&'a str> for Protocol {
    fn from(value: &'a str) -> Self {
        Self {
            value: BytesStr::from(value),
        }
    }
}

impl AsRef<[u8]> for Protocol {
    fn as_ref(&self) -> &[u8] {
        self.value.as_ref()
    }
}

impl fmt::Debug for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.value.fmt(f)
    }
}

/// Local monotonic boundaries for a single instrumented unary call.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct LockTimeline {
    step: Hook,
    pub header_poll: Mark<(Shared<ConnectionPoll>, Stamp)>,
    pub opened: std::sync::OnceLock<std::time::Instant>,
    pub open_notify: std::sync::OnceLock<std::time::Instant>,
    pub assigned: std::sync::OnceLock<std::time::Instant>,
    pub send_notify: std::sync::OnceLock<std::time::Instant>,
    pub received: std::sync::OnceLock<std::time::Instant>,
    pub ready: std::sync::OnceLock<std::time::Instant>,
    pub recv_notify: std::sync::OnceLock<std::time::Instant>,
    pub taken: std::sync::OnceLock<std::time::Instant>,
}
use std::sync::{Arc as Shared, OnceLock as Mark};
use std::time::Instant as Stamp;

#[doc(hidden)]
#[derive(Debug)]
pub struct ConnectionPoll {
    pub id: u64,
    pub begin: Option<Worker>,
    pub finish: Mark<Worker>,
    pub notifications: u64,
    pub merged: u64,
    pub last_wake: Option<Stamp>,
    pub wake: Option<Stamp>,
    pub start: Stamp,
    pub end: Mark<Stamp>,
}
struct FrameScope {
    remaining: usize,
    pending: Option<Step>,
    poll: Shared<ConnectionPoll>,
    frame: Option<(u32, Stamp)>,
}
thread_local! {
    static ACTIVE:std::cell::RefCell<Option<FrameScope>>=const{std::cell::RefCell::new(None)};
}
#[doc(hidden)]
pub fn observe_connection<R>(
    wake: Option<Stamp>,
    start: Stamp,
    activity: (u64, u64, Option<Stamp>),
    f: impl FnOnce() -> R,
) -> R {
    struct Reset(Option<FrameScope>);
    impl Drop for Reset {
        fn drop(&mut self) {
            if let Some(s) = ACTIVE.replace(self.0.take()) {
                let _ = s.poll.end.set(Stamp::now());
                if let Some(m) = worker() {
                    let _ = s.poll.finish.set(m);
                }
            }
        }
    }
    let _reset = Reset(ACTIVE.replace(Some(FrameScope {
        remaining: 8,
        pending: None,
        poll: Shared::new(ConnectionPoll {
            id: {
                static ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
                ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            },
            begin: worker(),
            finish: Mark::new(),
            notifications: activity.0,
            merged: activity.1,
            last_wake: activity.2,
            wake,
            start,
            end: Mark::new(),
        }),
        frame: None,
    })));
    f()
}
pub(crate) fn mark_headers(id: u32) {
    ACTIVE.with(|scope| {
        if let Some(s) = scope.borrow_mut().as_mut() {
            s.frame = Some((id, Stamp::now()))
        }
    });
}
impl LockTimeline {
    pub(crate) fn link_headers(&self, id: u32) {
        ACTIVE.with(|scope| {
            if let Some(s) = scope.borrow().as_ref() {
                if let Some((i, t)) = s.frame {
                    if i == id {
                        let _ = self.header_poll.set((s.poll.clone(), t));
                    }
                }
            }
        });
    }
}
type Step = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Hook(std::sync::Mutex<Option<Step>>);
impl fmt::Debug for Hook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Hook")
    }
}
impl LockTimeline {
    #[doc(hidden)]
    pub fn arm(&self, step: impl FnOnce() + Send + 'static) {
        *self.step.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(step));
    }
    pub(crate) fn stage(&self) -> bool {
        if self.assigned.get().is_none() {
            return false;
        }
        ACTIVE.with(|cell| {
            let mut scope = cell.borrow_mut();
            let Some(state) = scope.as_mut() else {
                return false;
            };
            if state.remaining == 0 || state.pending.is_some() {
                return false;
            }
            let Ok(mut offered) = self.step.0.try_lock() else {
                return false;
            };
            let Some(step) = offered.take() else {
                return false;
            };
            state.pending = Some(step);
            state.remaining -= 1;
            true
        })
    }
}
pub(crate) fn advance_frame() {
    let step = ACTIVE.with(|cell| cell.borrow_mut().as_mut().and_then(|s| s.pending.take()));
    if let Some(run) = step {
        run();
    }
}
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct Worker {
    pub index: usize,
    pub local: u64,
    pub others: u64,
    pub global: u64,
    pub polls: u64,
}
#[doc(hidden)]
pub fn worker() -> Option<Worker> {
    let rt = tokio::runtime::Handle::try_current().ok()?;
    let m = rt.metrics();
    let n = m.num_workers();
    if n != 2 {
        return None;
    }
    let tid = std::thread::current().id();
    let i = if m.worker_thread_id(0) == Some(tid) {
        0
    } else if m.worker_thread_id(1) == Some(tid) {
        1
    } else {
        return None;
    };
    Some(Worker {
        index: i,
        local: m.worker_local_queue_depth(i) as u64,
        others: m.worker_local_queue_depth(1 - i) as u64,
        global: m.global_queue_depth() as u64,
        polls: m.worker_poll_count(i),
    })
}
