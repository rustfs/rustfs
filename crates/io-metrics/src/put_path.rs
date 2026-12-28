//! Numeric-only timing probe for successful single PUTs in an isolated lab.
//! All boundaries belong to the same request and use a process-local clock.
pub mod admission;
use std::{
    fmt::Write,
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};
#[derive(Clone, Copy)]
pub enum Step {
    Entry,
    App,
    Store,
    Set,
    Submit,
    Commit,
    Rename,
    Votes,
    ProducerReady,
    ConsumerReady,
    RenameEnd,
    CommitEnd,
    StoreEnd,
    AppResume,
    AppEnd,
    Response,
}
const N: usize = Step::Response as usize + 1;
#[derive(Default, Debug)]
pub struct Path {
    trace: Mutex<Trace>,
    stamps: [OnceLock<Instant>; N],
    limit: OnceLock<u64>,
    primed: OnceLock<()>,
    critical: OnceLock<[u64; 4]>,
    decision: OnceLock<[u64; 2]>,
    change: OnceLock<[u64; 3]>,
    admission: OnceLock<[u64; 3]>,
    early: OnceLock<bool>,
    last_slot: OnceLock<Instant>,
}

#[derive(Clone, Copy)]
pub enum Detail {
    LockStart,
    LocalStart,
    LocalEnd,
    VoteStart,
    Granted,
    LeaseReady,
    LockReturn,
    Transition,
    Cache,
    Quota,
    Usage,
    Repl,
    Dirty,
    Capacity,
    OwnerReady,
    Resumed,
}
#[derive(Clone, Copy, Default, Debug)]
struct Trace {
    marks: [Option<Instant>; 16],
    // scheduled, started, vote returned, parent received
    votes: [[Option<Instant>; 4]; 2],
    local: [bool; 2],
    attempts: u32,
    inline: bool,
    rpc: [u64; 21],
    transport: [u64; 12],
    driver: [u64; 15],
    scheduling: [u64; 24],
    coordination: [u64; 28],
    delivery: [u64; 3],
    competition: [u64; 24],
}
#[derive(Default)]
pub struct LockPoll {
    first: OnceLock<Instant>,
    state: Mutex<PollState>,
}
#[derive(Default)]
struct PollState {
    pending: Option<(Instant, Arc<Signal>)>,
    waiting: u64,
    woken: u64,
}
struct Signal {
    parent: std::task::Waker,
    at: OnceLock<Instant>,
}
impl std::task::Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.at.get_or_init(Instant::now);
        self.parent.wake_by_ref();
    }
}
fn nanos(d: std::time::Duration) -> u64 {
    d.as_nanos() as u64
}
impl LockPoll {
    pub fn poll<F: Future>(&self, f: std::pin::Pin<&mut F>, cx: &mut std::task::Context<'_>) -> std::task::Poll<F::Output> {
        let now = Instant::now();
        self.first.get_or_init(|| now);
        {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((park, signal)) = s.pending.take() {
                s.waiting += nanos(now - park);
                if let Some(at) = signal.at.get() {
                    s.woken += nanos(now - park.max(*at));
                }
            }
        }
        let signal = Arc::new(Signal {
            parent: cx.waker().clone(),
            at: OnceLock::new(),
        });
        let waker = std::task::Waker::from(signal.clone());
        let r = f.poll(&mut std::task::Context::from_waker(&waker));
        if r.is_pending() {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).pending = Some((Instant::now(), signal));
        }
        r
    }
    pub fn sample(&self, origin: Instant) -> [u64; 3] {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        [self.first.get().map_or(0, |x| nanos(*x - origin)), s.waiting, s.woken]
    }
}
#[derive(Clone)]
pub struct LockArrival(pub Instant, pub u64, pub Arc<LockPoll>);

#[derive(Clone, Copy, Default)]
struct Attempt {
    calls: u32,
    bounds: Option<(Instant, Instant)>,
    dispatched: Option<Instant>,
    headers: Option<Instant>,
    values: [u64; 21],
    transport: [u64; 12],
    driver: [u64; 15],
    scheduling: [u64; 24],
    coordination: [u64; 28],
    delivery: [u64; 3],
    competition: [u64; 24],
}
tokio::task_local! {static ATTEMPT: std::cell::Cell<Attempt>;}
fn update_attempt(f: impl FnOnce(&mut Attempt)) {
    let _ = ATTEMPT.try_with(|a| {
        let mut t = a.get();
        f(&mut t);
        a.set(t);
    });
}
pub fn rpc_started() {
    update_attempt(|t| t.calls += 1)
}
pub fn rpc_dispatch() {
    update_attempt(|t| {
        t.dispatched.get_or_insert_with(Instant::now);
    })
}
pub fn rpc_headers() {
    update_attempt(|t| {
        t.headers.get_or_insert_with(Instant::now);
    })
}
pub fn record_rpc(times: [Instant; 6], server: [u64; 7], wall: [u64; 2], poll: [u64; 3]) {
    update_attempt(|t| {
        let [start, ready, submit, send, received, resumed] = times;
        let (Some(dispatch), Some(headers)) = (t.dispatched, t.headers) else { return };
        if ![start, ready, submit, send, dispatch, headers, received, resumed].is_sorted() {
            return;
        }
        let [entry, validate, grant, reply, first, parked, wake] = server;
        let wire = nanos(received - send);
        if server[..4].iter().map(|v| u128::from(*v)).sum::<u128>() > u128::from(wire)
            || u128::from(first) + u128::from(parked) > u128::from(entry)
            || wake > parked
            || poll[2] > poll[1]
            || poll[1] > wire
        {
            return;
        }
        t.bounds = Some((start, resumed));
        t.values = [
            nanos(ready - start),
            nanos(submit - ready),
            nanos(send - submit),
            wire,
            entry,
            validate,
            grant,
            reply,
            nanos(resumed - received),
            wall[0],
            wall[1],
            0,
            0,
            first,
            parked,
            wake,
            nanos(dispatch - send),
            nanos(received - headers),
            poll[1],
            poll[2],
            0,
        ];
    })
}
pub fn transport(marks: [Instant; 4], server: [u64; 5], direct: bool) {
    update_attempt(|t| {
        let (Some(start), Some(end)) = (t.dispatched, t.headers) else { return };
        let [queue, pull, write, ready] = marks;
        let [accept, before, read, decode, lookahead] = server;
        if ![start, queue, pull, write, ready, end].is_sorted()
            || lookahead > 1
            || u128::from(before) + u128::from(read) + u128::from(decode) != u128::from(t.values[4])
        {
            return;
        }
        t.transport = [
            nanos(queue - start),
            nanos(pull - queue),
            nanos(write - pull),
            nanos(ready - write),
            nanos(end - ready),
            accept,
            before,
            read,
            decode,
            u64::from(direct),
            lookahead,
            1,
        ];
    })
}
pub fn driver(stages: Option<[u64; 13]>, id: u64) {
    update_attempt(|t| {
        if t.transport[11] != 1 || id == 0 {
            return;
        }
        t.driver[13] = id;
        if let Some(a) = stages {
            t.driver[..13].copy_from_slice(&a);
            t.driver[14] = 1;
        }
    })
}
pub fn delivery(data: [u64; 3]) {
    update_attempt(|t| t.delivery = data)
}
pub fn competition(data: [u64; 24]) {
    update_attempt(|t| t.competition = data)
}
pub fn coordination(data: [u64; 28]) {
    update_attempt(|t| t.coordination = data)
}
pub fn scheduling(data: [u64; 24]) {
    update_attempt(|t| t.scheduling = data)
}
impl Attempt {
    fn finish(self, outer: Option<Instant>, end: Instant) -> [u64; 21] {
        let mut invalid = [0; 21];
        invalid[20] = if self.calls > 1 { 2 } else { 3 };
        if self.calls != 1 {
            return invalid;
        }
        let (Some(start), Some((first, last))) = (outer, self.bounds) else { return invalid };
        let mut v = self.values;
        if start <= first && last <= end && nanos(last - first) == v[0] + v[1] + v[2] + v[3] + v[8] {
            v[11] = nanos(first - start);
            v[12] = nanos(end - last);
            v[20] = 1;
            return v;
        }
        invalid[20] = 4;
        invalid
    }
}
pub fn vote_scope<F: Future>(f: F) -> impl Future<Output = F::Output> {
    ATTEMPT.scope(std::cell::Cell::default(), f)
}
pub fn wall_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}
tokio::task_local! {pub static GRANT:std::cell::Cell<Option<(Instant,Instant)>>;}
impl Path {
    pub fn lock_active(&self) -> bool {
        self.trace.lock().is_ok_and(|t| t.marks[0].is_some() && t.marks[6].is_none())
    }
    pub fn record_vote(&self, idx: usize, stage: usize, is_local: bool) {
        let now = Instant::now();
        if let Ok(mut t) = self.trace.lock() {
            if stage == 0 {
                t.attempts += 1;
            }
            if idx < 2 && stage < 4 {
                if stage == 1 {
                    t.local[idx] = is_local
                }
                if stage == 2 && !is_local && t.votes[idx][2].is_none() {
                    let attempt = ATTEMPT.try_with(std::cell::Cell::get).unwrap_or_default();
                    t.rpc = attempt.finish(t.votes[idx][1], now);
                    if t.rpc[20] == 1 {
                        t.transport = attempt.transport;
                        t.driver = attempt.driver;
                        t.scheduling = attempt.scheduling;
                        t.coordination = attempt.coordination;
                        t.competition = attempt.competition;
                        t.delivery = attempt.delivery;
                    }
                }
                t.votes[idx][stage].get_or_insert(now);
            }
        }
    }
    pub fn immediate(&self) {
        if let Ok(mut t) = self.trace.lock() {
            t.inline = true
        }
    }
    fn extra(&self, out: &mut String) {
        let Ok(t) = self.trace.lock() else { return };
        let mut ticks = [0u64; 24];
        let span = |a: Option<Instant>, b: Option<Instant>| -> u64 {
            a.zip(b)
                .map_or(0, |(a, b)| u64::try_from(b.saturating_duration_since(a).as_nanos()).unwrap_or(0))
        };
        let m = t.marks;
        let mut prev = self.stamps[Step::StoreEnd as usize].get().copied();
        for i in 7..16 {
            ticks[i - 1] = span(prev, m[i]);
            prev = m[i];
        }
        for i in 0..6 {
            ticks[i] = span(m[i], m[i + 1]);
        }
        ticks[15] = span(m[15], self.stamps[Step::AppResume as usize].get().copied());
        for j in 0..2 {
            let base = if t.local[j] { 16 } else { 19 };
            for z in 0..3 {
                ticks[base + z] += span(t.votes[j][z], t.votes[j][z + 1]);
            }
        }
        ticks[22] = span(m[0], m[6]);
        ticks[23] = span(m[14], m[15]);
        let valid = m.iter().all(Option::is_some) && m.iter().flatten().is_sorted();
        let votes = t.attempts == 2 && t.votes.iter().all(|v| v.iter().all(Option::is_some)) && t.local[0] != t.local[1];
        let _ = write!(out, " {} {} {} {}", u8::from(valid), u8::from(votes), u8::from(t.inline), t.attempts);
        let mut rpc = t.rpc;
        if !votes {
            rpc = [0; 21];
            rpc[20] = 5;
        }
        let transport = if rpc[20] == 1 { t.transport } else { [0; 12] };
        let driver = if transport[11] == 1 { t.driver } else { [0; 15] };
        let competition = if driver[14] == 1 { t.competition } else { [0; 24] };
        let coordination = if driver[14] == 1 { t.coordination } else { [0; 28] };
        let scheduling = if driver[14] == 1 { t.scheduling } else { [0; 24] };
        for value in ticks
            .into_iter()
            .chain(rpc)
            .chain(transport)
            .chain(driver)
            .chain(scheduling)
            .chain(coordination)
            .chain(competition)
            .chain(self.admission.get().copied().unwrap_or_default())
            .chain(if driver[14] == 1 { t.delivery } else { [0; 3] })
            .chain([self.limit.get().copied().unwrap_or_default()])
            .chain(self.change.get().copied().unwrap_or_default())
            .chain(self.decision.get().copied().unwrap_or_default())
            .chain([u64::from(self.primed.get().is_some())])
            .chain(self.critical.get().copied().unwrap_or_default())
        {
            let _ = write!(out, " {value}");
        }
    }
}
pub fn detail(d: Detail) {
    let now = Instant::now();
    if let Some(p) = capture()
        && let Ok(mut t) = p.trace.lock()
    {
        t.marks[d as usize].get_or_insert(now);
    }
}
tokio::task_local! {static PATH:Option<Arc<Path>>;}
static ROWS: Mutex<Vec<Arc<Path>>> = Mutex::new(Vec::new());

impl Path {
    pub(crate) fn start(method: &str) -> Option<Arc<Self>> {
        if method != "PUT" || !crate::put_stage_metrics_enabled() || !crate::get_stage_local_summary_enabled() {
            return None;
        }
        let path = Arc::new(Self::default());
        path.mark(Step::Entry);
        Some(path)
    }
    pub fn admission(&self, elapsed: u64, queued: bool) {
        let _ = self.admission.set([1, elapsed, u64::from(queued)]);
    }
    pub fn mark(&self, step: Step) {
        self.stamps[step as usize].get_or_init(Instant::now);
    }
    pub fn remote_poll(&self) {
        let _ = self.primed.set(());
    }
    pub fn quorum(&self, slot: Option<(bool, Instant, Instant)>) {
        let end = *self.stamps[Step::Votes as usize].get_or_init(Instant::now);
        if let Some((local, start, ready)) = slot
            && let Some(rename) = self.stamps[Step::Rename as usize].get()
            && *rename <= start
            && start <= ready
            && ready <= end
        {
            let _ = self.critical.set([
                if local { 1 } else { 2 },
                nanos(start.duration_since(*rename)),
                nanos(ready.duration_since(start)),
                nanos(end.duration_since(ready)),
            ]);
        }
    }
    pub fn produced(&self, early: bool) {
        self.mark(Step::ProducerReady);
        let _ = self.early.set(early);
    }
    pub fn last(&self) {
        self.last_slot.get_or_init(Instant::now);
    }
    pub(crate) fn finish(self: Arc<Self>) {
        if self.stamps[Step::App as usize].get().is_none() {
            return;
        }
        self.mark(Step::Response);
        if let Ok(mut batch) = ROWS.lock()
            && batch.len() < 16384
        {
            batch.push(self)
        }
    }
    fn write(&self, out: &mut String) {
        let mut stamps = [0u64; N];
        let Some(start) = self.stamps[0].get() else { return };
        for (j, field) in self.stamps.iter().enumerate() {
            let Some(at) = field.get() else {
                let _ = writeln!(out, "missing {j}");
                return;
            };
            stamps[j] = u64::try_from(at.duration_since(*start).as_nanos()).unwrap_or(u64::MAX);
        }
        if !stamps.is_sorted() {
            out.push_str("unordered\n");
            return;
        }
        let last = self.last_slot.get().map(|t| t.duration_since(*start).as_nanos()).unwrap_or(0);
        let _ = write!(out, "{} {} {last}", stamps[N - 1], u8::from(self.early.get().copied().unwrap_or(false)));
        for p in stamps.windows(2) {
            let _ = write!(out, " {}", p[1] - p[0]);
        }
        self.extra(out);
        out.push('\n');
    }
}
pub(crate) fn with_entry<T>(path: Option<Arc<Path>>, f: impl FnOnce() -> T) -> T {
    PATH.sync_scope(path, f)
}
pub fn capture() -> Option<Arc<Path>> {
    PATH.try_with(Clone::clone).ok().flatten()
}
pub fn mark(step: Step) {
    let _ = PATH.try_with(|p| {
        if let Some(path) = p {
            path.mark(step);
        }
    });
}
pub fn carry<F: Future>(f: F) -> impl Future<Output = F::Output> {
    PATH.scope(capture(), f)
}
/// Drain numeric samples from the existing observability loop.
pub fn drain() -> String {
    let rows = match ROWS.lock() {
        Ok(mut q) => std::mem::take(&mut *q),
        Err(_) => return String::new(),
    };
    let mut out = String::with_capacity(rows.len() * 145);
    for row in rows {
        row.write(&mut out);
    }
    out
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn put_path_propagates_only_explicitly_and_intervals_tile_total() {
        let path = Arc::new(Path::default());
        path.mark(Step::Entry);
        let carried = with_entry(Some(path.clone()), || {
            mark(Step::App);
            carry(async {
                mark(Step::Store);
            })
        });
        assert!(capture().is_none());
        tokio::spawn(carried).await.expect("task");
        let mut out = String::new();
        path.write(&mut out);
        assert_eq!(out, "missing 3\n");
        for s in [Step::Set, Step::Submit, Step::Commit, Step::Rename, Step::Votes] {
            path.mark(s);
        }
        path.produced(false);
        path.last();
        for s in [
            Step::ConsumerReady,
            Step::RenameEnd,
            Step::CommitEnd,
            Step::StoreEnd,
            Step::AppResume,
            Step::AppEnd,
            Step::Response,
        ] {
            path.mark(s);
        }
        out.clear();
        path.write(&mut out);
        let row: Vec<u64> = out.split_whitespace().map(|v| v.parse().expect("ticks")).collect();
        assert_eq!(row.len(), N + 2 + 28 + 21 + 12 + 15 + 24 + 28 + 24 + 6 + 4 + 2 + 5);
        assert_eq!(row[0], row[3..N + 2].iter().sum::<u64>());
        assert_eq!(row[1], 0);
    }

    #[tokio::test]
    async fn p132_attempts_are_scoped_and_tile_the_remote_vote() {
        let path = Arc::new(Path::default());
        for i in 0..2 {
            path.record_vote(i, 0, i == 0);
        }
        let p = path.clone();
        tokio::spawn(vote_scope(async move {
            p.record_vote(1, 1, false);
            let begin = Instant::now();
            rpc_started();
            let ready = Instant::now();
            let send = Instant::now();
            rpc_dispatch();
            vote_scope(async {
                rpc_started();
                rpc_started();
                assert_eq!(ATTEMPT.with(std::cell::Cell::get).calls, 2);
            })
            .await;
            rpc_headers();
            let received = Instant::now();
            record_rpc([begin, ready, ready, send, received, Instant::now()], [0; 7], [1, 2], [0; 3]);
            p.record_vote(1, 2, false);
        }))
        .await
        .expect("vote");
        path.record_vote(1, 3, false);
        for stage in 1..4 {
            path.record_vote(0, stage, true);
        }
        let mut row = String::new();
        path.extra(&mut row);
        let ticks: Vec<u64> = row.split_whitespace().map(|s| s.parse().expect("number")).collect();
        assert_eq!(ticks[48], 1);
        assert_eq!(ticks[24], ticks[28..32].iter().sum::<u64>() + ticks[36] + ticks[39] + ticks[40]);
        assert!(ATTEMPT.try_with(|_| ()).is_err());
        path.record_vote(1, 0, false);
        row.clear();
        path.extra(&mut row);
        assert_eq!(row.split_whitespace().nth(48), Some("5"));
    }

    #[tokio::test]
    async fn p132_non_nested_and_retried_samples_are_not_used() {
        vote_scope(async {
            let first = Instant::now();
            rpc_started();
            let send = Instant::now();
            rpc_dispatch();
            rpc_headers();
            let end = Instant::now();
            let times = [first, first, first, send, end, end];
            record_rpc(times, [u64::MAX; 7], [1, 1], [0; 3]);
            let current = || ATTEMPT.with(std::cell::Cell::get);
            assert_eq!(current().finish(Some(first), end)[20], 3);
            record_rpc(times, [0; 7], [1, 1], [0; 3]);
            let dropped = current().finish(Some(first + std::time::Duration::from_nanos(1)), end);
            assert_eq!(dropped[20], 4);
            assert!(dropped[..20].iter().all(|x| *x == 0));
            rpc_started();
            assert_eq!(current().finish(Some(first), end)[20], 2);
        })
        .await;
    }

    #[tokio::test]
    async fn p132_poll_forwards_wake_and_excludes_active_execution() {
        let start = Instant::now();
        let p = LockPoll::default();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut f = std::pin::pin!(rx);
        let mut tx = Some(tx);
        let result = std::future::poll_fn(|cx| {
            let result = p.poll(f.as_mut(), cx);
            if let Some(tx) = tx.take() {
                assert!(result.is_pending());
                tx.send(42).expect("send");
            }
            result
        })
        .await;
        assert_eq!(result, Ok(42));
        let [first, wait, wake] = p.sample(start);
        assert!(wake <= wait && first + wait <= nanos(start.elapsed()));
    }

    #[test]
    fn p1313_quorum_clock_closes_once() {
        let path = Path::default();
        path.mark(Step::Rename);
        let start = Instant::now();
        path.quorum(Some((false, start, Instant::now())));
        path.quorum(Some((true, start, Instant::now())));
        let [kind, before, slot, merge] = *path.critical.get().unwrap();
        assert_eq!(kind, 2);
        assert_eq!(
            before + slot + merge,
            nanos(
                path.stamps[Step::Votes as usize]
                    .get()
                    .unwrap()
                    .duration_since(*path.stamps[Step::Rename as usize].get().unwrap())
            )
        );
    }
}
