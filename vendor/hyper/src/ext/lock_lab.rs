//! Numeric transport probes for the isolated lock benchmark.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Instant,
};

use std::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default, Debug)]
struct Notifications {
    first: Option<Instant>,
    last: Option<Instant>,
    count: u64,
    merged: u64,
    retired: bool,
}
#[derive(Debug)]
pub(crate) struct Signal {
    owner: Waker,
    merge: bool,
    priority: bool,
    released: OnceLock<Instant>,
    notified: Mutex<Notifications>,
}
thread_local! {static RESERVED:std::cell::Cell<Option<Arc<Signal>>>=const{std::cell::Cell::new(None)};}
struct RestoreDriver {
    previous: Option<DriverStamp>,
    reserved: Option<Arc<Signal>>,
}
impl Drop for RestoreDriver {
    fn drop(&mut self) {
        DRIVER.set(self.previous);
        if let Some(signal) = RESERVED.replace(self.reserved.take()) {
            let _ = signal.released.set(Instant::now());
            signal.owner.wake_by_ref();
        }
    }
}
impl Signal {
    pub(crate) fn delivery(&self) -> Option<Instant> {
        self.released.get().copied()
    }
}
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        {
            let mut n = self.notified.lock().unwrap_or_else(|e| e.into_inner());
            let at = Instant::now();
            n.count += 1;
            n.last = Some(at);
            if self.merge && !n.retired && n.first.is_some() {
                n.merged += 1;
                return;
            }
            if self.priority && !n.retired && n.first.is_none() && DRIVER.get().is_some() {
                // Defer only one already-ready lock response. Wake it last on
                // this worker immediately after releasing the H2 poll scope.
                let prev = RESERVED.take();
                if prev.is_none() {
                    n.first = Some(at);
                    RESERVED.set(Some(self.clone()));
                    return;
                }
                RESERVED.set(prev);
            }
            n.first.get_or_insert(at);
        }
        self.owner.wake_by_ref()
    }
}
pub(crate) fn observed<F: Future>(
    slot: &mut Option<Arc<Signal>>,
    f: Pin<&mut F>,
    cx: &mut Context<'_>,
    driver: bool,
    merge: bool,
) -> (Poll<F::Output>, Option<Instant>) {
    if !slot
        .as_ref()
        .is_some_and(|s| s.owner.will_wake(cx.waker()) && s.merge == merge)
    {
        if let Some(old) = slot.as_ref() {
            old.notified.lock().unwrap_or_else(|e| e.into_inner()).retired = true;
        }
        *slot = Some(Arc::new(Signal {
            owner: cx.waker().clone(),
            merge,
            priority: !driver && {
                static ENABLED: OnceLock<bool> = OnceLock::new();
                *ENABLED.get_or_init(|| std::env::var("RUSTFS_LAB_COORD").as_deref() == Ok("priority"))
            },
            released: OnceLock::new(),
            notified: Mutex::default(),
        }));
    }
    let Some(signal) = slot else { unreachable!() };
    // Clear before polling so the first wake during a poll is never suppressed.
    let n = std::mem::take(&mut *signal.notified.lock().unwrap_or_else(|e| e.into_inner()));
    let at = n.first;
    let w = Waker::from(signal.clone());
    let mut sub = Context::from_waker(&w);
    let poll = if driver {
        let start = Instant::now();
        let prior = DRIVER.replace(Some((at, start)));
        let _restore = RestoreDriver {
            previous: prior,
            reserved: RESERVED.take(),
        };
        h2::ext::observe_connection(at, start, (n.count, n.merged, n.last), || f.poll(&mut sub))
    } else {
        f.poll(&mut sub)
    };
    (poll, at)
}
thread_local! {static DRIVER:std::cell::Cell<Option<(Option<Instant>,Instant)>>=const{std::cell::Cell::new(None)};}

fn ns(start: Instant, end: Instant) -> u64 {
    end.saturating_duration_since(start).as_nanos() as u64
}
impl LockIo {
    pub(crate) fn remember_attempt(&self) {
        if let Some((_, at)) = DRIVER.get() {
            let _ = self.attempt_poll.set(at);
        }
    }
    #[doc(hidden)]
    pub fn delivery(&self) -> [u64; 3] {
        let (Some(&start), Some(&at), Some(&enter)) = (self.h2.recv_notify.get(), self.handoff.get(), self.response_enter.get())
        else {
            return [0; 3];
        };
        if start <= at && at <= enter {
            return [1, ns(start, at), ns(at, enter)];
        }
        [0; 3]
    }
    #[doc(hidden)]
    pub fn competition(&self) -> [u64; 24] {
        let mut v = [0u64; 24];
        if let (Some(&attempt), Some(_)) = (self.attempt_poll.get(), self.advanced.get()) {
            v[0] = u64::from(self.encoded.get().and_then(|x| x.1).is_some_and(|(_, p)| p == attempt));
            v[1] = u64::from(self.write_poll.get() == Some(&attempt));
        }
        let Some((poll, _)) = self.h2.header_poll.get() else { return v };
        v[2] = poll.notifications;
        v[3] = poll.merged;
        if let (Some(first), Some(last)) = (poll.wake, poll.last_wake) {
            v[4] = ns(first, last);
            v[5] = ns(last, poll.start);
        }
        v[22] = poll.id;
        v[23] = ns(poll.wake.unwrap_or(poll.start), poll.start);
        if let (Some(driver), Some(response)) = (poll.begin, self.consumer.get()) {
            v[6] = driver.local;
            v[7] = driver.others;
            v[8] = driver.global;
            v[10] = response.local;
            v[11] = response.others;
            v[12] = response.global;
            v[13] = u64::from(driver.index == response.index);
            v[15] = 1;
            if let Some(exit) = poll.finish.get() {
                v[9] = exit.local;
                v[21] = 1;
            }
            let (Some(&notify), Some(&enter)) = (self.h2.recv_notify.get(), self.response_enter.get()) else {
                return v;
            };
            if notify <= enter {
                let end = poll.end.get().copied().unwrap_or(enter).clamp(notify, enter);
                if driver.index == response.index {
                    v[14] = response.polls.saturating_sub(driver.polls);
                    v[16] = ns(notify, end);
                    v[17] = ns(end, enter);
                    v[20] = 1;
                } else {
                    v[18] = ns(notify, enter);
                    v[19] = 1;
                }
            }
        }
        v
    }

    #[doc(hidden)]
    pub fn coordination(&self) -> [u64; 28] {
        let mut v = [0; 28];
        let h = &self.h2;
        if let (Some(&pull), Some(&request), Some(&grant), Some(&submit)) =
            (self.pulled.get(), self.requested.get(), h.assigned.get(), self.submitted.get())
        {
            let action = if self.advanced.get().is_some() {
                self.tried.get()
            } else {
                self.repolled.get()
            };
            if let Some(&open) = h.opened.get() {
                v[6] = 1;
                v[8] = u64::from(open < request);
                if let Some(&signal) = h.open_notify.get() {
                    v[7] = 1;
                    if let Some(poll) = self.open_poll.get().copied().filter(|x| signal <= *x && *x <= submit) {
                        v[9] = ns(signal, poll);
                        v[10] = 1;
                    }
                    if [pull, request, open, signal, grant, submit].is_sorted() {
                        v[15] = 1;
                        if let Some(act) = action.copied().filter(|x| grant <= *x && *x <= submit) {
                            v[..6].copy_from_slice(&[
                                ns(pull, request),
                                ns(request, open),
                                ns(open, signal),
                                ns(signal, grant),
                                ns(grant, act),
                                ns(act, submit),
                            ]);
                            v[14] = 1;
                        }
                    }
                }
            }
        }
        v[11] = u64::from(self.offered.get().is_some());
        v[12] = u64::from(self.tried.get().is_some());
        v[13] = u64::from(self.advanced.get().is_some());
        let (Some(&write), Some((driver, frame)), Some(&received)) = (self.written.get(), h.header_poll.get(), h.received.get())
        else {
            return v;
        };
        if [write, *frame, received].is_sorted() && driver.start <= *frame {
            let start = driver.start.max(write);
            let signal = driver.wake.filter(|x| *x <= start).map(|x| x.max(write));
            let wake = signal.unwrap_or(start);
            v[16..22].copy_from_slice(&[
                ns(write, wake),
                ns(wake, start),
                ns(start, *frame),
                ns(*frame, received),
                1,
                u64::from(signal.is_some()),
            ]);
            v[25] = u64::from(driver.start < write);
            let (Some(&notified), Some(&enter)) = (h.recv_notify.get(), self.response_enter.get()) else {
                return v;
            };
            if notified <= enter {
                let end = driver.end.get().copied().unwrap_or(enter);
                let boundary = end.clamp(notified, enter);
                v[22] = ns(notified, boundary);
                v[23] = ns(boundary, enter);
                v[24] = 1;
                v[26] = u64::from(end >= enter);
                v[27] = u64::from(driver.end.get().is_none());
            }
        }

        v
    }

    #[doc(hidden)]
    pub fn scheduling(&self) -> [u64; 24] {
        let mut a = [0u64; 24];
        let h = &self.h2;
        if let (Some(&pull), Some(&request), Some(&grant), Some(&submit)) =
            (self.pulled.get(), self.requested.get(), h.assigned.get(), self.submitted.get())
        {
            let signal = h.send_notify.get().copied().filter(|x| *x >= grant && *x <= submit);
            let notified = signal.unwrap_or(grant);
            let poll = self.repolled.get().copied().filter(|x| *x >= notified && *x <= submit);
            let resumed = poll.unwrap_or(notified);
            if [pull, request, grant, notified, resumed, submit].is_sorted() {
                a[..8].copy_from_slice(&[
                    ns(pull, request),
                    ns(request, grant),
                    ns(grant, notified),
                    ns(notified, resumed),
                    ns(resumed, submit),
                    u64::from(signal.is_some()),
                    u64::from(poll.is_some()),
                    1,
                ]);
            }
        }
        if let (Some(&write), Some(&received), Some(&ready), Some(&taken), Some(&observed)) =
            (self.written.get(), h.received.get(), h.ready.get(), h.taken.get(), self.response.get())
        {
            let signal = h.recv_notify.get().copied().filter(|x| *x >= ready && *x <= taken);
            let notified = signal.unwrap_or(ready);
            let poll = self.response_enter.get().copied().filter(|x| *x >= notified && *x <= taken);
            let resumed = poll.unwrap_or(notified);
            if [write, received, ready, notified, resumed, taken, observed].is_sorted() {
                a[8..17].copy_from_slice(&[
                    ns(write, received),
                    ns(received, ready),
                    ns(ready, notified),
                    ns(notified, resumed),
                    ns(resumed, taken),
                    ns(taken, observed),
                    u64::from(signal.is_some()),
                    u64::from(poll.is_some()),
                    1,
                ]);
            }
        }
        a[17] = u64::from(self.pipe_pending.get().is_some());
        a[18] = u64::from(self.pipe_local.get().is_some());
        a[19] = u64::from(self.reply_local.get().is_some());
        a[20] = self.pipe_polls.load(Ordering::Relaxed);
        a[21] = self.reply_polls.load(Ordering::Relaxed);
        a[22] = u64::from(self.capacity_blocked.get().is_some());
        a[23] = u64::from(self.rejected.get().is_some());
        a
    }

    pub(crate) fn encoding(&self) {
        self.encoded.get_or_init(|| (Instant::now(), DRIVER.get()));
    }
    #[doc(hidden)]
    pub fn driver(&self) -> Option<[u64; 13]> {
        let &pull = self.pulled.get()?;
        let &submit = self.submitted.get()?;
        let &(encode, Some((signal, poll))) = self.encoded.get()? else { return None };
        let &(write, blocked, delay) = self.io.get()?;
        let &finish = self.written.get()?;
        let &resp = self.response.get()?;
        if ![pull, submit, encode, write, finish, resp].is_sorted() {
            return None;
        }
        // Count only the part of the runnable delay inside this frame's queue residence.
        let wake = signal.map_or(0, |s| ns(s.max(submit), poll));
        let queued = ns(submit, encode);
        if wake > queued {
            return None;
        }
        let receive = self.recv.get().copied().flatten().filter(|t| *t >= finish && *t <= resp);
        Some([
            ns(pull, submit),
            queued,
            wake,
            ns(encode, write),
            ns(write, finish),
            u64::from(blocked),
            delay,
            receive.map_or(0, |t| ns(t, resp)),
            u64::from(receive.is_some()),
            u64::from(poll < submit),
            u64::from(self.capacity_blocked.get().is_some()),
            0,
            0,
        ])
    }
}
static SEQ: AtomicU64 = AtomicU64::new(1);
static REPLIES: Mutex<Vec<Arc<LockIo>>> = Mutex::new(Vec::new());
#[doc(hidden)]
pub fn drain_replies() -> String {
    use std::fmt::Write;
    let batch = std::mem::take(&mut *REPLIES.lock().unwrap_or_else(|e| e.into_inner()));
    let mut out = String::new();
    for p in batch {
        let (Some(&handler), Some(&service), Some(&poll), Some(&pulled), Some(&headers), Some(&written)) = (
            p.queued.get(),
            p.response.get(),
            p.body_start.get(),
            p.pulled.get(),
            p.headers.get(),
            p.written.get(),
        ) else {
            continue;
        };
        if [handler, service, poll, pulled, written].is_sorted() && headers >= service && headers <= written {
            let _ = writeln!(
                out,
                "{} {} {} {} {} {} {}",
                p.id,
                ns(handler, service),
                ns(service, poll),
                ns(poll, pulled),
                ns(pulled, written),
                ns(handler, headers),
                ns(handler, written)
            );
        }
    }
    out
}

type DriverStamp = (Option<Instant>, Instant);
#[derive(Debug, Default)]
#[doc(hidden)]
pub struct LockIo {
    pub attempt_poll: OnceLock<Instant>,
    pub write_poll: OnceLock<Instant>,
    pub consumer: OnceLock<h2::ext::Worker>,
    pub offered: OnceLock<()>,
    pub tried: OnceLock<Instant>,
    pub advanced: OnceLock<()>,
    pub h2: Arc<h2::ext::LockTimeline>,
    pub requested: OnceLock<Instant>,
    pub repolled: OnceLock<Instant>,
    pub open_poll: OnceLock<Instant>,
    pub handoff: OnceLock<Instant>,
    pub response_enter: OnceLock<Instant>,
    pub pipe_pending: OnceLock<()>,
    pub pipe_local: OnceLock<()>,
    pub reply_local: OnceLock<()>,
    pub rejected: OnceLock<()>,
    pub pipe_polls: AtomicU64,
    pub reply_polls: AtomicU64,
    pub id: u64,
    pub body_start: OnceLock<Instant>,
    pub headers: OnceLock<Instant>,
    pub submitted: OnceLock<Instant>,
    pub encoded: OnceLock<(Instant, Option<DriverStamp>)>,
    pub io: OnceLock<(Instant, bool, u64)>,
    pub recv: OnceLock<Option<Instant>>,
    pub capacity_blocked: OnceLock<bool>,
    pub queued: OnceLock<Instant>,
    pub pulled: OnceLock<Instant>,
    pub written: OnceLock<Instant>,
    pub response: OnceLock<Instant>,
    pub direct: OnceLock<bool>,
}

#[derive(Debug)]
#[doc(hidden)]
pub struct LockRead {
    pub reply: Arc<LockIo>,
    pub accept: Instant,
    pub first: OnceLock<Instant>,
    pub data: OnceLock<Instant>,
    pub lookahead: bool,
}
impl LockRead {
    pub(crate) fn new() -> Self {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        Self {
            reply: Arc::new(LockIo {
                id: SEQ.fetch_add(1, Ordering::Relaxed),
                ..Default::default()
            }),
            accept: Instant::now(),
            first: OnceLock::new(),
            data: OnceLock::new(),
            lookahead: *ENABLED.get_or_init(|| std::env::var("RUSTFS_LAB_LOCK_LOOKAHEAD").as_deref() == Ok("true")),
        }
    }
}

// Only inspect successfully accepted outbound bytes. Skip payloads entirely.
// HTTP/2 client preface, then repeated 9-byte headers and their payload lengths.
#[derive(Debug)]
pub(crate) struct Writer {
    pub(crate) merge: std::sync::atomic::AtomicBool,
    inner: Mutex<Frames>,
}
#[derive(Debug, Default)]
struct Frames {
    header: [u8; 9],
    start: Option<Instant>,
    pos: u64,
    frame_start: u64,
    pending_io: Option<(Instant, u64)>,
    waits: std::collections::VecDeque<(u64, u64, Instant, u64)>,
    used: usize,
    skip: usize,
    stream: Option<u32>,
    pending: HashMap<u32, Weak<LockIo>>,
}
impl Writer {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            merge: Default::default(),
            inner: Mutex::new(Frames {
                skip: 24,
                ..Frames::default()
            }),
        })
    }
    pub(crate) fn track(&self, id: u32, probe: &Arc<LockIo>) {
        static MERGE: OnceLock<bool> = OnceLock::new();
        if probe.id == 0 && *MERGE.get_or_init(|| std::env::var("RUSTFS_LAB_LOCK_SCHED").as_deref() == Ok("wake")) {
            self.merge.store(true, Ordering::Relaxed);
        }
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if s.pending.len() >= 512 {
            s.pending.retain(|_, p| p.strong_count() > 0);
        }
        if s.pending.len() < 512 {
            s.pending.insert(id, Arc::downgrade(probe));
        }
    }
    pub(crate) fn server() -> Arc<Self> {
        Arc::new(Self {
            merge: Default::default(),
            inner: Mutex::new(Frames::default()),
        })
    }
    pub(crate) fn pending(&self, start: Instant, len: usize) {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::finish_wait(&mut s, start);
        s.pending_io = Some((start, len as u64));
    }
    fn finish_wait(s: &mut Frames, start: Instant) {
        if let Some((at, len)) = s.pending_io.take() {
            if s.waits.len() >= 256 {
                s.waits.pop_front();
            }
            s.waits.push_back((s.pos, s.pos + len, at, ns(at, start)));
        }
    }
    pub(crate) fn accepted(&self, mut b: &[u8], start: Instant, at: Instant) {
        let mut s = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::finish_wait(&mut s, start);
        while !b.is_empty() {
            if s.skip > 0 {
                let len = s.skip.min(b.len());
                b = &b[len..];
                s.skip -= len;
                s.pos += len as u64;
                if s.skip != 0 {
                    continue;
                }
                if let Some(id) = s.stream.take() {
                    if let Some(probe) = s.pending.get(&id).and_then(Weak::upgrade) {
                        if s.header[3] == 1 {
                            let _ = probe.headers.set(at);
                        } else {
                            let mut began = s.start.unwrap_or(start);
                            let mut delay = 0;
                            let mut blocked = false;
                            // Only a write covering bytes of this frame can backpressure it.
                            for &(from, to, when, wait) in &s.waits {
                                if from < s.pos && to > s.frame_start {
                                    began = began.min(when);
                                    delay += wait;
                                    blocked = true;
                                }
                            }
                            let _ = probe.io.set((began, blocked, delay));
                            if let Some((_, poll)) = DRIVER.get() {
                                let _ = probe.write_poll.set(poll);
                            }
                            let _ = probe.written.set(at);
                            if probe.id != 0 {
                                let mut replies = REPLIES.lock().unwrap_or_else(|e| e.into_inner());
                                if replies.len() < 16384 {
                                    replies.push(probe);
                                }
                            }
                        }
                    }
                    if s.header[3] == 0 {
                        s.pending.remove(&id);
                    }
                }
                continue;
            }
            if s.used == 0 {
                s.frame_start = s.pos;
                s.start = Some(start);
                while s.waits.front().is_some_and(|&(_, end, _, _)| end <= s.pos) {
                    s.waits.pop_front();
                }
            }
            let used = s.used;
            let n = (9 - used).min(b.len());
            s.header[used..used + n].copy_from_slice(&b[..n]);
            s.used += n;
            s.pos += n as u64;
            b = &b[n..];
            if s.used == 9 {
                let h = s.header;
                s.used = 0;
                s.skip = u32::from_be_bytes([0, h[0], h[1], h[2]]) as usize;
                if h[3] <= 1 && s.skip > 0 {
                    s.stream = Some(u32::from_be_bytes([h[5] & 0x7f, h[6], h[7], h[8]]));
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fragmented_and_interleaved_data() {
        for step in 1..=65 {
            let w = Writer::new();
            let a = Arc::new(LockIo::default());
            let b = Arc::new(LockIo::default());
            w.track(1, &a);
            w.track(3, &b);
            let mut buf = vec![0; 24];
            buf.extend([
                0, 0, 1, 1, 0, 0, 0, 0, 1, 42, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 3, 42, 0, 0, 2, 0, 0, 0, 0, 0,
                1, 42,
            ]);
            let now = Instant::now();
            for part in buf.chunks(step) {
                w.accepted(part, now, now);
            }
            assert!(a.written.get().is_none());
            assert_eq!(b.written.get(), Some(&now));
            w.accepted(&[0], now, now);
            assert_eq!(a.written.get(), Some(&now));
        }
    }
    #[test]
    fn backpressure_is_limited_to_the_attempted_bytes() {
        let w = Writer::server();
        let a = Arc::new(LockIo::default());
        let b = Arc::new(LockIo::default());
        w.track(1, &a);
        w.track(3, &b);
        let start = Instant::now();
        let finish = start + std::time::Duration::from_millis(1);
        w.pending(start, 10);
        w.accepted(&[0, 0, 1, 0], finish, finish);
        w.accepted(&[0, 0, 0, 0, 1, 4, 0, 0, 1, 0, 0, 0, 0, 0, 3, 5], finish, finish);
        assert_eq!(a.io.get(), Some(&(start, true, 1_000_000)));
        assert_eq!(b.io.get(), Some(&(finish, false, 0)));
    }
    #[test]
    fn bounded_and_ignores_truncated_payloads() {
        let w = Writer::new();
        let p = Arc::new(LockIo::default());
        for i in 0..600 {
            w.track(i, &p);
        }
        assert_eq!(w.inner.lock().unwrap().pending.len(), 512);
        w.accepted(&[0; 24], Instant::now(), Instant::now());
        w.accepted(&[255, 255, 255, 0, 0, 0, 0, 0, 1], Instant::now(), Instant::now());
        w.accepted(&[0; 32], Instant::now(), Instant::now());
        assert!(p.written.get().is_none());
    }
}
