// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The limit on concurrent replication uploads to one remote endpoint.
//!
//! An upload that is not finished within its budget is discarded, so more
//! uploads than the link can carry in time deliver nothing at all. The limit
//! therefore follows the rate the uploads reach: it compares the bytes sent in a
//! window with the bytes their budgets call for in the same time, and moves
//! before any of them fails.

use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_types::body::SdkBody;
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tracing::{debug, info};

const EVENT_REPLICATION_UPLOAD_LIMIT_CHANGED: &str = "replication_upload_limit_changed";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_REPLICATION: &str = "replication";

/// Limit of an endpoint nothing is known about yet. Low, because uploads started
/// over a slow link run into their budgets before a lower limit can help them.
const START_LIMIT: usize = 4;

const TICK: Duration = Duration::from_secs(1);
/// A body that takes longer than this to leave is held up by the connection.
const LINGERING: Duration = Duration::from_millis(250);
/// Time over which rates are judged.
const WINDOW: Duration = Duration::from_secs(5);
/// How long a finding that another limit does not help stands.
const HOLD: Duration = Duration::from_secs(60);

/// Bytes per second below which an upload is in trouble whatever its budget: the
/// SDK gives up a body that the connection reads nothing of for a while, which a
/// connection at a few KB/s runs into while its send buffer drains.
const MIN_UPLOAD_RATE: f64 = 16.0 * 1024.0;
/// What a new connection may take into its send buffer at once. The rate of an
/// upload shows only after that; a smaller body never gets to wait for long.
const SEND_BUFFER: u64 = 256 * 1024;

/// Rates are multiples of the rate the budgets call for. Below this the limit
/// comes down.
const SLOW: f64 = 1.25;
/// Where a lowered limit should bring the uploads.
const COMFORTABLE: f64 = 2.0;
/// A lowered limit that gets the uploads here has helped. Windows vary, so one
/// just past [`SLOW`] does not show it.
const RECOVERED: f64 = 1.6;
/// From here on there is room for more uploads.
const FAST: f64 = 3.0;

/// What the uploads to one endpoint did during a window.
#[derive(Debug, Clone, Copy)]
struct Window {
    elapsed: Duration,
    /// Bytes handed to the connections, beyond what filled their send buffers.
    sent: f64,
    /// Bytes to send meanwhile for each upload to have gone at the rate that the
    /// most demanding one needs to finish within its budget. Connections share a
    /// link about evenly, so a large object fails at a rate that small ones
    /// beside it live on.
    needed: f64,
    /// Mean number of slots in use.
    used: f64,
    /// An upload had to wait for a slot.
    queued: bool,
    /// An upload ran out of its budget or was given up by the SDK.
    failed: bool,
    /// A request got no connection to send its body on.
    unconnected: bool,
    /// A body took longer than [`LINGERING`] to leave.
    lingering: bool,
}

/// A higher limit on trial, after a window with the total rate `rate`.
#[derive(Debug, Clone, Copy)]
struct Probe {
    from: usize,
    rate: f64,
    settled: bool,
}

/// The state before the limit was lowered.
#[derive(Debug, Clone, Copy)]
struct Lowered {
    from: usize,
    used: f64,
    ratio: f64,
}

#[derive(Debug)]
struct Controller {
    limit: usize,
    ceiling: usize,
    slow_windows: u32,
    probe: Option<Probe>,
    lowered: Option<Lowered>,
    raise_after: Option<Instant>,
    lower_after: Option<Instant>,
}

impl Controller {
    fn new(ceiling: usize) -> Self {
        Self {
            limit: START_LIMIT.min(ceiling),
            ceiling,
            slow_windows: 0,
            probe: None,
            lowered: None,
            raise_after: None,
            lower_after: None,
        }
    }

    /// Uploads queue although every body leaves at once: more can run.
    fn double(&mut self) {
        self.limit = self.limit.saturating_mul(2).min(self.ceiling);
    }

    fn observe(&mut self, window: Window, now: Instant) {
        if window.unconnected || (window.sent == 0.0 && window.lingering) {
            // The target does not answer or nothing moves at all. An outage says
            // nothing about how many uploads the link carries.
            self.slow_windows = 0;
            self.probe = None;
            return;
        }
        let rate = window.sent / window.elapsed.as_secs_f64();
        let ratio = if window.needed > 0.0 {
            window.sent / window.needed
        } else {
            f64::INFINITY
        };

        if let Some(probe) = self.probe.as_mut() {
            if !probe.settled && !window.failed {
                probe.settled = true;
                return;
            }
            let probe = *probe;
            self.probe = None;
            let added = self.limit as f64 / probe.from as f64 - 1.0;
            // Without a queue the new limit is not what bounds the rate.
            if window.queued && ratio < FAST && rate < probe.rate * (1.0 + added / 2.0) {
                // The uploads only share the same rate among more of them.
                self.limit = probe.from;
                self.raise_after = Some(now + HOLD);
                return;
            }
        }

        if ratio < SLOW || window.failed {
            self.slow_windows += 1;
            if self.slow_windows >= 2 || window.failed {
                self.lower(window, ratio, now);
            }
            return;
        }
        self.slow_windows = 0;
        if ratio >= RECOVERED {
            self.lowered = None;
        }
        if window.queued {
            self.raise(rate, ratio, now);
        }
    }

    fn lower(&mut self, window: Window, ratio: f64, now: Instant) {
        if self.lower_after.is_some_and(|after| now < after) {
            return;
        }
        if let Some(lowered) = self.lowered
            && window.used <= lowered.used * 0.75
            && ratio < lowered.ratio * (1.0 + (lowered.used / window.used - 1.0) / 2.0)
        {
            // Fewer uploads are hardly faster each, so their number is not what
            // holds them back.
            self.limit = lowered.from;
            self.lowered = None;
            self.lower_after = Some(now + HOLD);
            return;
        }
        let limit = whole_uploads(window.used * ratio.min(1.0) / COMFORTABLE);
        if limit < self.limit {
            self.lowered.get_or_insert(Lowered {
                from: self.limit,
                used: window.used,
                ratio,
            });
            self.limit = limit;
        }
    }

    fn raise(&mut self, rate: f64, ratio: f64, now: Instant) {
        let current = self.limit as f64;
        if ratio >= FAST {
            // Room is left even if the link is full.
            let room = whole_uploads(current * (ratio / COMFORTABLE).min(2.0));
            self.limit = room.max(self.limit + 1).min(self.ceiling);
            return;
        }
        if self.raise_after.is_some_and(|after| now < after) {
            return;
        }
        // The link may be full, or each upload may be held back by itself, such
        // as by a long round trip. Only a trial tells.
        let limit = whole_uploads(current * (ratio / SLOW).min(1.5))
            .max(self.limit + 1)
            .min(self.ceiling);
        let worst_ratio = ratio * current / limit as f64;
        if limit > self.limit && worst_ratio >= 1.1 {
            self.probe = Some(Probe {
                from: self.limit,
                rate,
                settled: false,
            });
            self.limit = limit;
        }
    }
}

/// At least one upload must always be allowed.
fn whole_uploads(uploads: f64) -> usize {
    // Infinite and oversized values saturate, NaN becomes 0.
    (uploads.floor() as usize).max(1)
}

/// One request body on its way to the endpoint.
#[derive(Debug)]
struct Upload {
    size: u64,
    needed_rate: f64,
    started: Instant,
    /// The connection first asked for the body.
    connected: OnceLock<Instant>,
    /// Bytes that only fill the send buffer, and when they were gone.
    filling: u64,
    filled: OnceLock<Instant>,
    sent: AtomicU64,
    finished: OnceLock<Instant>,
}

impl Upload {
    /// Time from `since` until the body was gone, or `now`.
    fn until_finished(&self, since: Instant, now: Instant) -> Duration {
        let until = self.finished.get().copied().unwrap_or(now).min(now);
        until.saturating_duration_since(since)
    }

    /// Seconds after `from` in which the body went at the connection's rate.
    fn sending(&self, from: Instant, now: Instant) -> f64 {
        let Some(filled) = self.filled.get() else {
            return 0.0;
        };
        self.until_finished(from.max(*filled), now).as_secs_f64()
    }

    fn is_lingering(&self, now: Instant) -> bool {
        self.connected
            .get()
            .is_some_and(|connected| self.until_finished(*connected, now) >= LINGERING)
    }

    fn connect(&self) {
        let connected = *self.connected.get_or_init(Instant::now);
        if self.filling == 0 {
            self.filled.get_or_init(|| connected);
        }
    }

    /// Count `bytes` as sent and return how many of them tell of the rate.
    fn record(&self, bytes: u64) -> u64 {
        let before = self.sent.fetch_add(bytes, Ordering::Relaxed);
        let after = before + bytes;
        if after >= self.filling {
            self.filled.get_or_init(Instant::now);
        }
        if after >= self.size {
            self.finished.get_or_init(Instant::now);
        }
        after.saturating_sub(before.max(self.filling))
    }

    fn is_unconnected(&self, now: Instant) -> bool {
        self.size > 0 && self.connected.get().is_none() && now.saturating_duration_since(self.started) >= TICK
    }
}

#[derive(Debug)]
struct State {
    controller: Controller,
    /// Slots to withdraw as they are returned, because they were in use when the
    /// limit came down.
    surplus: usize,
    held: usize,
    waiting: usize,
    uploads: HashMap<u64, Arc<Upload>>,
    next_upload: u64,
    /// The limit came down at this time; uploads started before it ran under the
    /// higher one.
    lowered_at: Option<Instant>,
    ticking: bool,

    // The current window.
    window_start: Instant,
    held_since: Instant,
    held_seconds: f64,
    /// Seconds spent sending, over all uploads.
    sending_seconds: f64,
    /// The highest rate needed by an upload that took longer than [`LINGERING`].
    needed_rate: f64,
    queued: bool,
    failed: bool,
    unconnected: bool,
    lingering: bool,
}

impl State {
    fn account_held(&mut self, now: Instant) {
        self.held_seconds += self.held as f64 * now.saturating_duration_since(self.held_since).as_secs_f64();
        self.held_since = now;
    }

    fn account_upload(&mut self, upload: &Upload, now: Instant) {
        let sending = upload.sending(self.window_start, now);
        self.sending_seconds += sending;
        if upload.is_lingering(now) {
            self.lingering = true;
            if sending > 0.0 {
                self.needed_rate = self.needed_rate.max(upload.needed_rate);
            }
        }
        self.unconnected |= upload.is_unconnected(now);
    }

    fn start_window(&mut self, now: Instant) {
        self.window_start = now;
        self.held_since = now;
        self.held_seconds = 0.0;
        self.sending_seconds = 0.0;
        self.needed_rate = 0.0;
        self.queued = self.waiting > 0;
        self.failed = false;
        self.unconnected = false;
        self.lingering = false;
    }
}

/// Upload slots of one remote endpoint, shared by every client of it on this
/// node. Their number adapts to the link, up to a ceiling.
///
/// A slot is held while an object version is uploaded. A claim is held from
/// before the operation takes its locks until it is done with the endpoint, so a
/// replication worker can tell up front that an operation would queue for a slot
/// and set it aside instead of waiting. Claims never grant or delay a slot.
#[derive(Debug)]
pub(crate) struct EndpointUploadSlots {
    endpoint: String,
    slots: Arc<Semaphore>,
    /// The controller's limit, readable without the lock.
    limit: AtomicUsize,
    claims: AtomicUsize,
    /// Bytes sent in the current window.
    sent: AtomicU64,
    state: Mutex<State>,
}

impl EndpointUploadSlots {
    pub(crate) fn new(endpoint: String, ceiling: usize) -> Self {
        let controller = Controller::new(ceiling.clamp(1, Semaphore::MAX_PERMITS));
        let now = Instant::now();
        Self {
            endpoint,
            slots: Arc::new(Semaphore::new(controller.limit)),
            limit: AtomicUsize::new(controller.limit),
            claims: AtomicUsize::new(0),
            sent: AtomicU64::new(0),
            state: Mutex::new(State {
                controller,
                surplus: 0,
                held: 0,
                waiting: 0,
                uploads: HashMap::new(),
                next_upload: 0,
                lowered_at: None,
                ticking: false,
                window_start: now,
                held_since: now,
                held_seconds: 0.0,
                sending_seconds: 0.0,
                needed_rate: 0.0,
                queued: false,
                failed: false,
                unconnected: false,
                lingering: false,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// `scheme://host:port` of the endpoint.
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Uploads that may run at once.
    pub(crate) fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }

    /// Wait for an upload slot. Dropping the future gives up the place in line.
    pub(crate) async fn acquire(self: &Arc<Self>) -> Option<UploadSlot> {
        let permit = match Arc::clone(&self.slots).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let _waiting = Waiting::new(self);
                // Acquiring fails only on a closed semaphore, and this one is never closed.
                Arc::clone(&self.slots).acquire_owned().await.ok()?
            }
        };
        let now = Instant::now();
        let mut state = self.lock();
        if !state.ticking {
            state.ticking = true;
            // A trial that was cut short compares with nothing.
            state.controller.probe = None;
            self.sent.store(0, Ordering::Relaxed);
            state.start_window(now);
            tokio::spawn(follow_rate(Arc::downgrade(self)));
        }
        state.account_held(now);
        state.held += 1;
        drop(state);
        Some(UploadSlot {
            slots: Arc::clone(self),
            permit: Some(permit),
        })
    }

    /// Claim a share of the limit, or `None` when operations already claim all of it.
    pub(crate) fn try_claim(self: &Arc<Self>) -> Option<UploadClaim> {
        let claimed = self.claims.try_update(Ordering::AcqRel, Ordering::Acquire, |claims| {
            (claims < self.limit()).then_some(claims + 1)
        });
        if claimed.is_err() {
            self.lock().queued = true;
            return None;
        }
        Some(UploadClaim(Arc::clone(self)))
    }

    /// Claim past the limit, for an operation that may wait for its slot.
    pub(crate) fn claim(self: &Arc<Self>) -> UploadClaim {
        self.claims.fetch_add(1, Ordering::AcqRel);
        UploadClaim(Arc::clone(self))
    }

    /// Follow the request that sends `size` bytes and must finish within `budget`.
    pub(crate) fn start_upload(self: &Arc<Self>, size: u64, budget: Duration) -> UploadMeter {
        let needed_rate = size as f64 / budget.as_secs_f64();
        let upload = Arc::new(Upload {
            size,
            needed_rate: if size < SEND_BUFFER {
                needed_rate
            } else {
                needed_rate.max(MIN_UPLOAD_RATE)
            },
            started: Instant::now(),
            connected: OnceLock::new(),
            filling: if size < SEND_BUFFER { 0 } else { SEND_BUFFER },
            filled: OnceLock::new(),
            sent: AtomicU64::new(0),
            finished: OnceLock::new(),
        });
        let mut state = self.lock();
        let id = state.next_upload;
        state.next_upload += 1;
        state.uploads.insert(id, Arc::clone(&upload));
        drop(state);
        UploadMeter {
            slots: Arc::clone(self),
            id,
            upload,
        }
    }

    /// Returns whether uploads are still running.
    fn tick(&self, now: Instant) -> bool {
        let mut state = self.lock();
        let uploads: Vec<_> = state.uploads.values().cloned().collect();
        let closed_seconds = state.sending_seconds;
        for upload in &uploads {
            state.account_upload(upload, now);
        }
        let elapsed = now.saturating_duration_since(state.window_start);
        let before = state.controller.limit;
        if state.queued && !state.lingering && !state.failed && !state.unconnected && state.controller.probe.is_none() {
            state.controller.double();
            self.sent.store(0, Ordering::Relaxed);
            state.start_window(now);
        } else if elapsed >= WINDOW {
            state.account_held(now);
            let window = Window {
                elapsed,
                sent: self.sent.swap(0, Ordering::Relaxed) as f64,
                needed: state.sending_seconds * state.needed_rate,
                used: state.held_seconds / elapsed.as_secs_f64(),
                queued: state.queued,
                failed: state.failed,
                unconnected: state.unconnected,
                lingering: state.lingering,
            };
            state.controller.observe(window, now);
            state.start_window(now);
        } else {
            // Uploads still running are accounted when the window closes.
            state.sending_seconds = closed_seconds;
        }
        if state.controller.limit != before {
            self.apply_limit(&mut state, before, now);
            self.log_change(before, state.controller.limit);
        }
        state.ticking = state.held > 0 || state.waiting > 0;
        state.ticking
    }

    fn apply_limit(&self, state: &mut State, before: usize, now: Instant) {
        let limit = state.controller.limit;
        self.limit.store(limit, Ordering::Release);
        if limit > before {
            let kept = state.surplus.min(limit - before);
            state.surplus -= kept;
            self.slots.add_permits(limit - before - kept);
        } else {
            let withdrawn = self.slots.forget_permits(before - limit);
            state.surplus += before - limit - withdrawn;
            state.lowered_at = Some(now);
        }
    }

    fn log_change(&self, from: usize, to: usize) {
        if to < from {
            info!(
                event = EVENT_REPLICATION_UPLOAD_LIMIT_CHANGED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                endpoint = %self.endpoint,
                from,
                to,
                "Lowered the concurrent uploads to a replication endpoint"
            );
        } else {
            debug!(
                event = EVENT_REPLICATION_UPLOAD_LIMIT_CHANGED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                endpoint = %self.endpoint,
                from,
                to,
                "Raised the concurrent uploads to a replication endpoint"
            );
        }
    }

    #[cfg(test)]
    pub(crate) fn set_limit(&self, limit: usize) {
        let mut state = self.lock();
        let before = std::mem::replace(&mut state.controller.limit, limit);
        self.apply_limit(&mut state, before, Instant::now());
    }

    #[cfg(test)]
    pub(crate) fn claimed(&self) -> usize {
        self.claims.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.slots.available_permits()
    }

    #[cfg(test)]
    pub(crate) fn ceiling(&self) -> usize {
        self.lock().controller.ceiling
    }

    /// Bytes sent in the current window, and whether an upload was given up.
    #[cfg(test)]
    pub(crate) fn window_report(&self) -> (u64, bool) {
        (self.sent.load(Ordering::Relaxed), self.lock().failed)
    }
}

/// Adjusts the limit while uploads run or wait.
async fn follow_rate(slots: Weak<EndpointUploadSlots>) {
    loop {
        tokio::time::sleep(TICK).await;
        let Some(slots) = slots.upgrade() else { return };
        if !slots.tick(Instant::now()) {
            return;
        }
    }
}

struct Waiting<'a>(&'a EndpointUploadSlots);

impl<'a> Waiting<'a> {
    fn new(slots: &'a EndpointUploadSlots) -> Self {
        let mut state = slots.lock();
        state.waiting += 1;
        state.queued = true;
        Self(slots)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.lock().waiting -= 1;
    }
}

/// Returns its slot when dropped.
#[derive(Debug)]
pub(crate) struct UploadSlot {
    slots: Arc<EndpointUploadSlots>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Drop for UploadSlot {
    fn drop(&mut self) {
        let mut state = self.slots.lock();
        state.account_held(Instant::now());
        state.held -= 1;
        if let Some(permit) = self.permit.take()
            && state.surplus > 0
        {
            state.surplus -= 1;
            permit.forget();
        }
    }
}

/// Releases its share of the endpoint's limit when dropped.
#[derive(Debug)]
pub(crate) struct UploadClaim(Arc<EndpointUploadSlots>);

impl Drop for UploadClaim {
    fn drop(&mut self) {
        self.0.claims.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One operation's claims, one per endpoint.
#[derive(Debug, Default)]
pub(crate) struct UploadClaims(Vec<Arc<UploadClaim>>);

impl UploadClaims {
    /// Claim a share of every endpoint's limit, or none when one has no room.
    pub(crate) fn try_new(endpoints: &[Arc<EndpointUploadSlots>]) -> Option<Self> {
        endpoints
            .iter()
            .map(|slots| slots.try_claim().map(Arc::new))
            .collect::<Option<_>>()
            .map(Self)
    }

    /// Claim past the limits, for an operation that may wait for its slots.
    pub(crate) fn new(endpoints: &[Arc<EndpointUploadSlots>]) -> Self {
        Self(endpoints.iter().map(|slots| Arc::new(slots.claim())).collect())
    }

    /// The claim that a target behind `slots` holds until its own upload is done.
    /// Targets on one endpoint share it. Drop the set once every target has its
    /// claim: an endpoint whose targets are done must not stay claimed while the
    /// operation waits for a slower one.
    pub(crate) fn share(&self, slots: Option<&Arc<EndpointUploadSlots>>) -> Option<Arc<UploadClaim>> {
        let slots = slots?;
        self.0.iter().find(|claim| Arc::ptr_eq(&claim.0, slots)).cloned()
    }
}

/// Reports one request's progress to its endpoint until dropped.
#[derive(Debug)]
pub(crate) struct UploadMeter {
    slots: Arc<EndpointUploadSlots>,
    id: u64,
    upload: Arc<Upload>,
}

impl UploadMeter {
    /// Count the bytes the connection takes from `body`.
    pub(crate) fn body(&self, body: ByteStream) -> ByteStream {
        let (slots, upload) = (Arc::clone(&self.slots), Arc::clone(&self.upload));
        ByteStream::new(body.into_inner().map_preserve_contents(move |inner| {
            SdkBody::from_body_1_x(MeteredBody {
                inner,
                slots: Arc::clone(&slots),
                upload: Arc::clone(&upload),
            })
        }))
    }

    /// The request was given up for being too slow. An upload that sent nothing
    /// tells of an unreachable target, and one from before the limit came down
    /// tells what is known already.
    pub(crate) fn gave_up(&self) {
        let mut state = self.slots.lock();
        if self.upload.sent.load(Ordering::Relaxed) > 0 && state.lowered_at.is_none_or(|at| self.upload.started >= at) {
            state.failed = true;
        }
    }
}

impl Drop for UploadMeter {
    fn drop(&mut self) {
        let now = Instant::now();
        let mut state = self.slots.lock();
        state.uploads.remove(&self.id);
        state.account_upload(&self.upload, now);
    }
}

struct MeteredBody {
    inner: SdkBody,
    slots: Arc<EndpointUploadSlots>,
    upload: Arc<Upload>,
}

impl Body for MeteredBody {
    type Data = Bytes;
    type Error = aws_smithy_types::body::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        self.upload.connect();
        let frame = std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx));
        if let Some(data) = frame.as_ref().and_then(|frame| frame.as_ref().ok()).and_then(Frame::data_ref) {
            let counted = self.upload.record(data.len() as u64);
            self.slots.sent.fetch_add(counted, Ordering::Relaxed);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        Body::is_end_stream(&self.inner)
    }

    fn size_hint(&self) -> SizeHint {
        Body::size_hint(&self.inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use tokio::sync::oneshot;
    use tokio::task::JoinSet;

    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;

    /// The default request budget: 60 seconds and 3 more per MiB.
    fn budget(size: u64) -> Duration {
        Duration::from_secs(60 + 3 * size.div_ceil(MIB))
    }

    struct Flow {
        meter: Arc<UploadMeter>,
        /// Its part of the link relative to the others.
        weight: f64,
        size: u64,
        delivered: f64,
        done: Option<oneshot::Sender<()>>,
    }

    /// A link whose capacity its uploads share evenly, none faster than
    /// `per_upload`.
    struct Link {
        capacity: Mutex<f64>,
        per_upload: f64,
        /// What a connection takes into its send buffer ahead of delivery.
        buffer: f64,
        /// Connections get from this much less to this much more than an even
        /// share.
        unevenness: f64,
        round_trip: Duration,
        flows: Mutex<Vec<Flow>>,
    }

    impl Link {
        fn new(capacity: f64) -> Self {
            Self {
                capacity: Mutex::new(capacity),
                per_upload: f64::INFINITY,
                buffer: 256.0 * KIB as f64,
                unevenness: 0.0,
                round_trip: Duration::from_millis(30),
                flows: Mutex::new(Vec::new()),
            }
        }

        fn step(&self, step: Duration) {
            let mut flows = self.flows.lock().expect("flows");
            let capacity = *self.capacity.lock().expect("capacity");
            let weights: f64 = flows.iter().map(|flow| flow.weight).sum();
            for flow in flows.iter_mut() {
                let share = (capacity * flow.weight / weights).min(self.per_upload) * step.as_secs_f64();
                flow.delivered = (flow.delivered + share).min(flow.size as f64);
                let taken = (flow.delivered + self.buffer).min(flow.size as f64) as u64;
                let before = flow.meter.upload.sent.load(Ordering::Relaxed);
                if share > 0.0 {
                    flow.meter.upload.connect();
                }
                if share > 0.0 && taken > before {
                    let counted = flow.meter.upload.record(taken - before);
                    flow.meter.slots.sent.fetch_add(counted, Ordering::Relaxed);
                }
                if flow.delivered >= flow.size as f64 {
                    let _ = flow.done.take().expect("finishes once").send(());
                }
            }
            flows.retain(|flow| flow.done.as_ref().is_some_and(|done| !done.is_closed()));
        }
    }

    #[derive(Debug, Default)]
    struct Outcome {
        elapsed: Duration,
        failed: usize,
        /// The limit at every second.
        limits: Vec<usize>,
    }

    impl Outcome {
        /// The limit in the middle of the run.
        fn typical_limit(&self) -> usize {
            let mut limits = self.limits.clone();
            limits.sort_unstable();
            limits[limits.len() / 2]
        }
    }

    /// Upload `sizes`, retrying what fails, with more workers than slots.
    /// `event` runs every second.
    async fn run(slots: &Arc<EndpointUploadSlots>, link: Arc<Link>, sizes: Vec<u64>, event: impl Fn(u64)) -> Outcome {
        run_node(slots, link, sizes, true, event).await
    }

    /// [`run`] on one of several nodes, of which one `drives` the link.
    async fn run_node(
        slots: &Arc<EndpointUploadSlots>,
        link: Arc<Link>,
        sizes: Vec<u64>,
        drives: bool,
        event: impl Fn(u64),
    ) -> Outcome {
        let pending = Arc::new(Mutex::new(VecDeque::from(sizes)));
        let failed = Arc::new(AtomicUsize::new(0));
        let mut workers = JoinSet::new();
        for _ in 0..132 {
            let (slots, link, pending, failed) =
                (Arc::clone(slots), Arc::clone(&link), Arc::clone(&pending), Arc::clone(&failed));
            workers.spawn(async move {
                loop {
                    let Some(size) = pending.lock().expect("pending").pop_front() else { break };
                    let _slot = slots.acquire().await.expect("slot");
                    let meter = Arc::new(slots.start_upload(size, budget(size)));
                    let (done, delivered) = oneshot::channel();
                    let weight = 1.0 + link.unevenness * (meter.id % 3) as f64 - link.unevenness;
                    link.flows.lock().expect("flows").push(Flow {
                        meter: Arc::clone(&meter),
                        weight,
                        size,
                        delivered: 0.0,
                        done: Some(done),
                    });
                    if tokio::time::timeout(budget(size), delivered).await.is_err() {
                        meter.gave_up();
                        failed.fetch_add(1, Ordering::Relaxed);
                        pending.lock().expect("pending").push_back(size);
                        continue;
                    }
                    tokio::time::sleep(link.round_trip).await;
                }
            });
        }

        let started = Instant::now();
        let mut outcome = Outcome::default();
        let step = Duration::from_millis(100);
        let mut steps = 0_u64;
        loop {
            tokio::select! {
                joined = workers.join_next() => match joined {
                    Some(worker) => worker.expect("worker"),
                    None => break,
                },
                _ = tokio::time::sleep(step) => {
                    if drives {
                        link.step(step);
                    }
                    steps += 1;
                    if steps.is_multiple_of(10) {
                        outcome.limits.push(slots.limit.load(Ordering::Relaxed));
                        event(steps / 10);
                    }
                    assert!(started.elapsed() < Duration::from_secs(24 * 3600), "uploads make no progress: failed {} {:?}", failed.load(Ordering::Relaxed), outcome.limits.iter().step_by(20).take(150).collect::<Vec<_>>());
                }
            }
        }
        outcome.elapsed = started.elapsed();
        outcome.failed = failed.load(Ordering::Relaxed);
        outcome
    }

    fn slots(ceiling: usize) -> Arc<EndpointUploadSlots> {
        Arc::new(EndpointUploadSlots::new("http://target:9000".to_string(), ceiling))
    }

    #[test]
    fn claims_stop_at_the_limit_and_return_when_dropped() {
        let slots = slots(2);
        let first = slots.try_claim().expect("first share");
        let _second = slots.try_claim().expect("second share");
        assert!(slots.try_claim().is_none(), "the limit is claimed");

        let waiting = slots.claim();
        drop(first);
        assert!(slots.try_claim().is_none(), "an attempt waiting past the limit keeps its claim");
        drop(waiting);
        assert!(slots.try_claim().is_some(), "dropped claims are free again");
    }

    /// Without a limit the node would start 100 uploads, of which none finishes
    /// within its budget on any of these links.
    #[tokio::test(start_paused = true)]
    async fn a_slow_link_carries_a_backlog_without_failed_uploads() {
        for (capacity, size, count, unevenness, buffer) in [
            (1.6e6, 4 * MIB, 300, 0.0, 256 * KIB),
            (1.6e6, 4 * MIB, 300, 0.4, 64 * KIB),
            (1.6e6, 16 * MIB, 60, 0.0, MIB),
            (1.6e6, 16 * MIB, 60, 0.4, 256 * KIB),
            (1.6e6, 127 * MIB, 10, 0.0, 256 * KIB),
            (1.6e6, MIB, 1200, 0.0, 256 * KIB),
            (1.6e6, 200 * KIB, 6000, 0.0, 64 * KIB),
            (6.4e6, 16 * MIB, 150, 0.0, 256 * KIB),
            (1e5, MIB, 40, 0.0, 64 * KIB),
        ] {
            let mut link = Link::new(capacity);
            (link.unevenness, link.buffer) = (unevenness, buffer as f64);
            let outcome = run(&slots(500), Arc::new(link), vec![size; count], |_| {}).await;
            let ideal = (size * count as u64) as f64 / capacity;
            assert_eq!(outcome.failed, 0, "{size} bytes at {capacity}/s: {outcome:?}");
            assert!(
                outcome.elapsed.as_secs_f64() < ideal * 1.05 + 30.0,
                "{size} bytes at {capacity}/s: the link is kept busy, ideal {ideal}: {outcome:?}"
            );
        }
    }

    /// A large object needs five times the rate of the small ones around it.
    #[tokio::test(start_paused = true)]
    async fn large_objects_among_small_ones_finish_in_time() {
        let mut sizes = Vec::new();
        for _ in 0..6 {
            sizes.extend([127 * MIB, 16 * MIB, 64 * MIB]);
            sizes.extend([4 * MIB; 12]);
            sizes.extend([16 * KIB; 60]);
        }
        let outcome = run(&slots(500), Arc::new(Link::new(1.6e6)), sizes.clone(), |_| {}).await;
        assert_eq!(outcome.failed, 0, "{outcome:?}");
        let ideal = sizes.iter().sum::<u64>() as f64 / 1.6e6;
        assert!(outcome.elapsed.as_secs_f64() < ideal * 1.05 + 30.0, "ideal {ideal}: {outcome:?}");
    }

    /// Each node sees only its own uploads, but their rate tells of the others.
    #[tokio::test(start_paused = true)]
    async fn nodes_that_share_a_link_share_it_without_failed_uploads() {
        let link = Arc::new(Link::new(3.2e6));
        let nodes: Vec<_> = (0..4).map(|_| slots(500)).collect();
        // One node drives the link's clock.
        let mut runs = JoinSet::new();
        for (index, slots) in nodes.into_iter().enumerate() {
            let link = Arc::clone(&link);
            runs.spawn(async move { run_node(&slots, link, vec![4 * MIB; 150], index == 0, |_| {}).await });
        }
        while let Some(outcome) = runs.join_next().await {
            let outcome = outcome.expect("node");
            assert_eq!(outcome.failed, 0, "{outcome:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn small_objects_reach_full_concurrency_within_seconds() {
        let mut link = Link::new(125e6);
        link.round_trip = Duration::from_millis(200);
        let outcome = run(&slots(500), Arc::new(link), vec![16 * KIB; 20_000], |_| {}).await;
        assert_eq!(outcome.failed, 0);
        assert!(outcome.limits[7] >= 100, "{:?}", &outcome.limits[..10]);
    }

    /// A long round trip can hold each upload to a rate not far above what it
    /// needs while the link itself is nearly idle.
    #[tokio::test(start_paused = true)]
    async fn uploads_held_back_one_by_one_get_more_slots() {
        for needed in [1.6, 2.5, 8.0] {
            let size = 100 * MIB;
            let mut link = Link::new(125e6);
            link.per_upload = needed * size as f64 / budget(size).as_secs_f64();
            let outcome = run(&slots(500), Arc::new(link), vec![size; 600], |_| {}).await;
            assert_eq!(outcome.failed, 0);
            assert!(outcome.typical_limit() >= 60, "at {needed} times the needed rate: {outcome:?}");
        }
    }

    /// Lowering the limit cannot help uploads that are slow one by one, and must
    /// not serialize them.
    #[tokio::test(start_paused = true)]
    async fn a_limit_that_does_not_help_is_taken_back() {
        let size = 16 * MIB;
        let mut link = Link::new(125e6);
        link.per_upload = 1.15 * size as f64 / budget(size).as_secs_f64();
        let slots = slots(500);
        slots.lock().controller.limit = 64;
        slots.slots.add_permits(64 - START_LIMIT);
        slots.limit.store(64, Ordering::Relaxed);
        let outcome = run(&slots, Arc::new(link), vec![size; 1500], |_| {}).await;
        assert!(outcome.typical_limit() >= 32, "{outcome:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_limit_follows_a_link_that_loses_and_regains_capacity() {
        let link = Arc::new(Link::new(12.5e6));
        let changing = Arc::clone(&link);
        let outcome = run(&slots(500), link, vec![4 * MIB; 3000], move |second| {
            let capacity = if (300..900).contains(&second) { 1.6e6 } else { 12.5e6 };
            *changing.capacity.lock().expect("capacity") = capacity;
        })
        .await;
        assert!(outcome.limits[290] >= 50, "fast at first: {outcome:?}");
        assert!(outcome.limits[600..880].iter().all(|limit| (8..=40).contains(limit)), "slow: {outcome:?}");
        assert!(outcome.limits[1000] >= 50, "fast again: {outcome:?}");
        assert!(
            outcome.failed <= 132,
            "at most the uploads running when the link slowed down: {outcome:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_outage_leaves_the_limit_alone() {
        let link = Arc::new(Link::new(12.5e6));
        let changing = Arc::clone(&link);
        let outcome = run(&slots(500), link, vec![4 * MIB; 1200], move |second| {
            let capacity = if (100..130).contains(&second) { 0.0 } else { 12.5e6 };
            *changing.capacity.lock().expect("capacity") = capacity;
        })
        .await;
        assert!(outcome.limits[129] >= outcome.limits[99], "{outcome:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_target_that_accepts_no_connection_gets_no_more_uploads() {
        let slots = slots(500);
        let mut waiting = JoinSet::new();
        for _ in 0..50 {
            let slots = Arc::clone(&slots);
            waiting.spawn(async move {
                let _slot = slots.acquire().await.expect("slot");
                let _meter = slots.start_upload(16 * KIB, budget(16 * KIB));
                std::future::pending::<()>().await;
            });
        }
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(slots.limit.load(Ordering::Relaxed), START_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn the_limit_never_passes_its_ceiling() {
        let outcome = run(&slots(6), Arc::new(Link::new(125e6)), vec![16 * KIB; 5000], |_| {}).await;
        assert_eq!(outcome.limits.iter().max(), Some(&6));
    }

    #[tokio::test]
    async fn slots_in_use_are_withdrawn_once_returned() {
        let slots = slots(500);
        let mut held = Vec::new();
        for _ in 0..START_LIMIT {
            held.push(slots.acquire().await.expect("slot"));
        }
        let mut state = slots.lock();
        state.controller.limit = 1;
        slots.apply_limit(&mut state, START_LIMIT, Instant::now());
        drop(state);
        held.truncate(1);
        assert_eq!(slots.available(), 0, "one upload still runs under a limit of 1");
        held.clear();
        assert_eq!(slots.available(), 1);

        let mut state = slots.lock();
        state.controller.limit = 3;
        slots.apply_limit(&mut state, 1, Instant::now());
        drop(state);
        assert_eq!(slots.available(), 3);
    }

    #[tokio::test]
    async fn a_metered_body_is_sent_unchanged_and_counted() {
        let slots = slots(500);
        let meter = slots.start_upload(10, Duration::from_secs(60));
        let body = meter.body(ByteStream::from_static(b"0123456789"));
        assert_eq!(body.size_hint(), (10, Some(10)), "the length is still announced");
        let sent = body.collect().await.expect("body").into_bytes();
        assert_eq!(sent.as_ref(), b"0123456789");
        assert_eq!(slots.sent.load(Ordering::Relaxed), 10);
        assert!(meter.upload.connected.get().is_some() && meter.upload.finished.get().is_some());
        drop(meter);
        assert!(slots.lock().uploads.is_empty());
    }

    #[test]
    fn an_endpoint_is_free_once_the_last_target_behind_it_is_done() {
        let endpoint = |name: &str| Arc::new(EndpointUploadSlots::new(name.to_string(), 1));
        let (fast, slow, other) = (endpoint("fast"), endpoint("slow"), endpoint("other"));
        let endpoints = [Arc::clone(&fast), Arc::clone(&slow)];
        let claims = UploadClaims::try_new(&endpoints).expect("both have room");
        let first = claims.share(Some(&fast)).expect("claimed");
        let second = claims.share(Some(&fast)).expect("shared by targets on one endpoint");
        let _slow = claims.share(Some(&slow)).expect("claimed");
        assert!(claims.share(Some(&other)).is_none() && claims.share(None).is_none());
        drop(claims);

        drop(first);
        assert!(fast.try_claim().is_none(), "another target still uploads there");
        drop(second);
        assert!(
            UploadClaims::try_new(&endpoints).is_none(),
            "the slow endpoint is claimed until its target is done"
        );
        assert!(fast.try_claim().is_some(), "and the failed attempt left no claim behind");
    }
}
