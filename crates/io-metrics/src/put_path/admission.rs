//! Experimental front-door concurrency control for sampled foreground PUTs.
use super::{Path, Step, nanos};
use std::{
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, SemaphorePermit};

const WINDOW: u64 = 128;
const MAX: usize = 56;
const MIN: usize = 40;

#[derive(Default)]
struct Samples {
    count: u64,
    sums: [u128; 4],
}
#[derive(Default)]
struct Filter {
    queue_guard: bool,
    previous_wait: Option<u128>,
    ewma: Option<[u128; 4]>,
    pending: i8,
    cooldown: u8,
}
impl Filter {
    fn smooth(&mut self, sample: [u128; 4]) -> [u128; 4] {
        let value = self
            .ewma
            .map_or(sample, |prev| std::array::from_fn(|i| (prev[i] + sample[i]) / 2));
        self.ewma = Some(value);
        value
    }
    // A single spike vetoes a cut but cannot expand the permit pool.
    fn protect(&mut self, target: usize, wait: u128, quiet: bool, direction: &mut i8) -> Option<usize> {
        let previous = self.previous_wait.replace(wait);
        let next = if wait >= 48_000_000 && previous.is_some_and(|v| v >= 48_000_000) {
            64
        } else if target < MAX && wait >= 24_000_000 && previous.is_some_and(|v| v >= 24_000_000) {
            MAX
        } else if target > MAX {
            // Avoid bouncing between 56 and 64 when the extra slots drain the queue.
            *direction = 0;
            if !self.confirmed(i8::from(quiet && wait < 4_000_000)) {
                return None;
            }
            MAX
        } else {
            if *direction < 0 && (wait >= 12_000_000 || previous.is_some_and(|v| wait > v && wait >= 4_000_000)) {
                *direction = 0;
            }
            return None;
        };
        self.pending = 0;
        self.cooldown = 3;
        Some(next)
    }
    fn confirmed(&mut self, direction: i8) -> bool {
        if self.cooldown > 0 {
            self.cooldown -= 1;
            self.pending = 0;
            return false;
        }
        if direction == 0 || direction != self.pending {
            self.pending = direction;
            return false;
        }
        self.pending = 0;
        self.cooldown = 3;
        true
    }
}
// Compare consecutive, non-overlapping windows of successful responses.
// The last field is admission wait, included in the first (server PUT).
#[derive(Default)]
struct Trial {
    count: u64,
    totals: [u128; 4],
    reference: Option<[u128; 4]>,
    pressure: bool,
    cooldown: u8,
    since: Option<Instant>,
}

impl Trial {
    fn reset(&mut self) -> usize {
        *self = Self {
            cooldown: 8,
            ..Self::default()
        };
        MAX
    }

    fn observe(&mut self, target: usize, sample: [u64; 4], now: Instant) -> usize {
        if self
            .since
            .is_some_and(|start| now.duration_since(start) >= Duration::from_secs(1))
        {
            return self.reset();
        }
        self.count += 1;
        for (total, value) in self.totals.iter_mut().zip(sample) {
            *total += u128::from(value);
        }
        if self.count < WINDOW {
            return target;
        }
        self.count = 0;
        let current = std::mem::take(&mut self.totals);
        if self.cooldown > 0 {
            self.cooldown -= 1;
            return target;
        }
        let queued = current[3] >= 12_000_000 * u128::from(WINDOW);
        if target == MAX {
            let confirmed = self.pressure && queued;
            self.pressure = queued;
            if !confirmed {
                return target;
            }
        } else {
            let Some(base) = self.reference else { return self.reset() };
            // Stop on flat PUT latency, internal contention, or a drained queue.
            if !queued
                || current[0] * 100 > base[0] * 99
                || current[1] * 100 > base[1] * 105
                || current[2] * 100 > base[2] * 105
                || current[3] >= base[3]
                || target >= 64
            {
                return self.reset();
            }
        }
        self.reference = Some(current);
        self.since = Some(now);
        target + 4
    }
}

struct State {
    trial: Trial,
    filter: Option<Filter>,
    target: usize,
    issued: usize,
    last: Instant,
    samples: Samples,
}
impl State {
    fn new(limit: usize) -> Self {
        Self {
            trial: Trial::default(),
            filter: None,
            target: limit,
            issued: limit,
            last: Instant::now(),
            samples: Samples::default(),
        }
    }
    fn observe(&mut self, values: [u64; 4]) {
        self.last = Instant::now();
        self.samples.count += 1;
        for (sum, value) in self.samples.sums.iter_mut().zip(values) {
            *sum += u128::from(value);
        }
        if self.samples.count < WINDOW {
            return;
        }
        let raw = self.samples.sums.map(|sum| sum / u128::from(WINDOW));
        let [queue, wake, quorum, gate] = self.filter.as_mut().map_or(raw, |f| f.smooth(raw));
        self.samples = Samples::default();
        let pressure = [queue >= 52, wake >= 8_000_000, quorum >= 50_000_000]
            .into_iter()
            .filter(|x| *x)
            .count();
        // Include time spent waiting outside the lock and commit paths.
        let quiet = queue < 32 && wake < 5_000_000 && quorum < 36_000_000;
        let mut direction = if gate >= 32_000_000 || quiet {
            1
        } else if pressure >= 2 && gate < 23_000_000 {
            -1
        } else {
            0
        };
        if let Some(filter) = &mut self.filter {
            if filter.queue_guard {
                if let Some(next) = filter.protect(self.target, raw[3], quiet, &mut direction) {
                    self.target = next;
                    return;
                }
                if self.target > MAX {
                    return;
                }
            }
            if (direction < 0 && (raw[3] >= 23_000_000 || self.target == MIN)) || (direction > 0 && self.target == MAX) {
                direction = 0;
            }
            if !filter.confirmed(direction) {
                return;
            }
        }
        if direction > 0 {
            self.target = (self.target + 4).min(MAX);
        }
        if direction < 0 {
            self.target = (self.target - 4).max(MIN);
        }
    }
    fn grow(&mut self, slots: &Semaphore) {
        if self.target > self.issued {
            slots.add_permits(self.target - self.issued);
            self.issued = self.target;
        }
    }
    fn complete(&mut self, slots: &Semaphore, permit: SemaphorePermit<'_>, sample: Option<[u64; 4]>) {
        if let Some(values) = sample {
            self.observe(values);
        }
        self.grow(slots);
        // Retire at most this request's permit. Cancellation uses normal RAII.
        if self.issued > self.target {
            permit.forget();
            self.issued -= 1;
        }
    }
}

struct Gate {
    trial: bool,
    slots: Semaphore,
    state: Mutex<State>,
    adaptive: bool,
}
impl Gate {
    fn new(setting: &str) -> Option<Self> {
        let limit = match setting {
            "cap40" => 40,
            "cap48" => 48,
            "cap52" => 52,
            "cap56" | "adaptive" | "smooth" | "guarded" | "trial" => 56,
            _ => return None,
        };
        Some(Self {
            trial: setting == "trial",
            slots: Semaphore::new(limit),
            state: Mutex::new(State {
                filter: matches!(setting, "smooth" | "guarded").then(|| Filter {
                    queue_guard: setting == "guarded",
                    ..Filter::default()
                }),
                ..State::new(limit)
            }),
            adaptive: matches!(setting, "adaptive" | "smooth" | "guarded"),
        })
    }
    async fn enter(&self, path: &Path) -> Option<SemaphorePermit<'_>> {
        let now = Instant::now();
        if self.trial {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.trial
                .since
                .is_some_and(|start| now.saturating_duration_since(start) >= Duration::from_secs(1))
                || s.last.elapsed() > Duration::from_secs(2)
            {
                s.target = s.trial.reset();
                s.issued -= self.slots.forget_permits(s.issued.saturating_sub(MAX));
                s.last = now;
            }
        } else if self.adaptive {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.last.elapsed() > Duration::from_secs(2) && self.slots.available_permits() == s.issued {
                s.target = MAX;
                s.samples = Samples::default();
                if let Some(filter) = &mut s.filter {
                    *filter = Filter {
                        queue_guard: filter.queue_guard,
                        ..Filter::default()
                    };
                }
                s.grow(&self.slots);
                s.last = now;
            }
        }
        let (permit, queued) = match self.slots.try_acquire() {
            Ok(p) => (p, false),
            Err(_) => (self.slots.acquire().await.ok()?, true),
        };
        let target = self.state.lock().unwrap_or_else(|e| e.into_inner()).target;
        path.admission(nanos(now.elapsed()), queued);
        let _ = path.limit.set(target as u64);
        Some(permit)
    }
}
static FRONT: LazyLock<Option<Gate>> = LazyLock::new(|| Gate::new(&std::env::var("RUSTFS_LAB_COORD").unwrap_or_default()));
pub async fn enter(path: &Path) -> Option<SemaphorePermit<'static>> {
    FRONT.as_ref()?.enter(path).await
}
pub fn complete(path: &Path, permit: SemaphorePermit<'_>) {
    let Some(gate) = FRONT.as_ref() else { return };
    if gate.trial {
        gate.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .complete(&gate.slots, permit, None);
        return;
    }
    if !gate.adaptive {
        return;
    }
    let sample = (|| {
        let t = path.trace.lock().ok()?;
        if t.attempts != 2 || t.rpc[20] != 1 || t.competition[15] != 1 || t.scheduling[16] != 1 {
            return None;
        }
        let start = *path.stamps[Step::Rename as usize].get()?;
        let end = *path.stamps[Step::Votes as usize].get()?;
        Some([
            t.competition[6],
            t.scheduling[11],
            nanos(end.checked_duration_since(start)?),
            path.admission.get()?[1],
        ])
    })();
    let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
    let before = state.target;
    state.complete(&gate.slots, permit, sample);
    let _ = path.decision.set([super::wall_ns(), state.target as u64]);
    let _ = path.change.set([
        u64::from(sample.is_some()),
        u64::from(state.target < before),
        u64::from(state.target > before),
    ]);
}

pub(super) fn response(path: &Path) {
    let Some(gate) = FRONT.as_ref().filter(|g| g.trial) else { return };
    let Some(&limit) = path.limit.get() else { return };
    let sample = (|| {
        let stamp = |s: Step| path.stamps[s as usize].get().copied();
        let t = path.trace.lock().ok()?;
        Some([
            nanos(stamp(Step::Response)?.checked_duration_since(stamp(Step::Entry)?)?),
            nanos(
                t.marks[super::Detail::LockReturn as usize]?
                    .checked_duration_since(t.marks[super::Detail::LockStart as usize]?)?,
            ),
            nanos(stamp(Step::Votes)?.checked_duration_since(stamp(Step::Rename)?)?),
            path.admission.get()?[1],
        ])
    })();
    let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
    let before = state.target;
    let accepted = sample.filter(|_| limit == before as u64 && state.issued == before);
    if let Some(values) = accepted {
        state.last = Instant::now();
        state.target = state.trial.observe(before, values, Instant::now());
        state.grow(&gate.slots);
    }
    let _ = path.decision.set([super::wall_ns(), state.target as u64]);
    let _ = path.change.set([
        u64::from(accepted.is_some()),
        u64::from(state.target < before),
        u64::from(state.target > before),
    ]);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn p1312_trial_is_bounded_and_rolls_back_on_each_signal() {
        let now = Instant::now();
        let run = |trial: &mut Trial, target, sample| {
            for _ in 1..WINDOW {
                assert_eq!(trial.observe(target, sample, now), target);
            }
            trial.observe(target, sample, now)
        };
        let base = [250, 55, 65, 95_000_000];
        for sample in [
            [250, 54, 64, 80_000_000],
            [240, 58, 64, 80_000_000],
            [240, 54, 69, 80_000_000],
            [240, 54, 64, 96_000_000],
            [240, 54, 64, 0],
        ] {
            let mut t = Trial::default();
            assert_eq!(run(&mut t, 56, base), 56);
            assert_eq!(run(&mut t, 56, base), 60);
            assert_eq!(run(&mut t, 60, sample), 56);
            for _ in 0..8 {
                assert_eq!(run(&mut t, 56, base), 56);
            }
        }
        let mut t = Trial::default();
        assert_eq!(run(&mut t, 56, base), 56);
        assert_eq!(run(&mut t, 56, base), 60);
        assert_eq!(run(&mut t, 60, [240, 56, 66, 80_000_000]), 64);
        assert_eq!(run(&mut t, 64, [230, 55, 65, 70_000_000]), 56);
        assert_eq!(Gate::new("trial").unwrap().slots.available_permits(), 56);
    }

    #[test]
    fn p1312_timeout_and_interrupted_pressure_do_not_hold_extra_permits() {
        let mut t = Trial::default();
        let now = Instant::now();
        for wait in [20, 0, 20, 0] {
            for _ in 0..WINDOW {
                assert_eq!(t.observe(56, [100, 30, 30, wait * 1_000_000], now), 56);
            }
        }
        t.since = Some(now);
        assert_eq!(t.observe(60, [0; 4], now + Duration::from_secs(1)), 56);
        assert!(t.reference.is_none());
    }

    fn window(s: &mut State, v: [u64; 4]) {
        for _ in 0..WINDOW {
            s.observe(v)
        }
    }
    #[test]
    fn p1311_rising_wait_veto_and_bounded_recovery() {
        let g = Gate::new("guarded").unwrap();
        let mut s = g.state.lock().unwrap();
        let load = |wait| [60, 10_000_000, 60_000_000, wait];
        for ms in [3, 5, 8, 12, 15] {
            window(&mut s, load(ms * 1_000_000));
            assert_eq!(s.target, MAX);
        }
        for _ in 0..2 {
            window(&mut s, load(1_000_000));
        }
        assert_eq!(s.target, 52);
        for ms in [90, 10, 90] {
            window(&mut s, load(ms * 1_000_000));
        }
        assert_eq!(s.target, 52);
        window(&mut s, load(95_000_000));
        s.grow(&g.slots);
        assert_eq!(g.slots.available_permits(), 64);
        for _ in 0..8 {
            window(&mut s, load(0));
        }
        assert_eq!(s.target, 64);
        for _ in 0..8 {
            window(&mut s, [0; 4]);
        }
        assert_eq!(s.target, MAX);
        for _ in 0..8 {
            let permit = g.slots.try_acquire().unwrap();
            s.complete(&g.slots, permit, None);
        }
        assert_eq!(g.slots.available_permits(), MAX);
    }
    #[test]
    fn p1311_moderate_wait_bypasses_cooldown_without_boost() {
        let g = Gate::new("guarded").unwrap();
        let mut s = g.state.lock().unwrap();
        s.target = 48;
        for _ in 0..2 {
            window(&mut s, [60, 10_000_000, 60_000_000, 26_000_000]);
        }
        assert_eq!(s.target, MAX);
        assert!(Gate::new("baseline").is_none());
    }
    #[test]
    fn p1310_smoothing_confirmation_cooldown_and_recovery() {
        let mut s = State {
            filter: Some(Filter::default()),
            ..State::new(MAX)
        };
        let pressure = [60, 10_000_000, 60_000_000, 10_000_000];
        window(&mut s, pressure);
        assert_eq!(s.target, 56);
        window(&mut s, pressure);
        assert_eq!(s.target, 52);
        for _ in 0..4 {
            window(&mut s, pressure);
            assert_eq!(s.target, 52);
        }
        window(&mut s, pressure);
        assert_eq!(s.target, 48);
        for round in 1..=10 {
            window(&mut s, [10, 1_000_000, 20_000_000, 0]);
            assert_eq!(
                s.target,
                match round {
                    1..=4 => 48,
                    5..=9 => 52,
                    _ => 56,
                }
            );
        }
        assert_eq!(s.target, 56);
    }
    #[test]
    fn p1310_alternating_signals_and_raw_queue_veto() {
        let mut f = Filter::default();
        for _ in 0..10 {
            assert!(!f.confirmed(1));
            assert!(!f.confirmed(-1));
        }
        assert_eq!(f.smooth([10; 4]), [10; 4]);
        assert_eq!(f.smooth([20; 4]), [15; 4]);
        let mut s = State {
            filter: Some(Filter::default()),
            ..State::new(MAX)
        };
        window(&mut s, [60, 10_000_000, 60_000_000, 0]);
        window(&mut s, [60, 10_000_000, 60_000_000, 30_000_000]);
        assert_eq!(s.target, 56);
        assert_eq!(Gate::new("cap52").unwrap().slots.available_permits(), 52);
    }
    #[test]
    fn p139_requires_two_signals_and_respects_wait_and_bounds() {
        let mut s = State::new(MAX);
        window(&mut s, [99, 0, 0, 0]);
        assert_eq!(s.target, MAX);
        for _ in 0..6 {
            window(&mut s, [55, 9_000_000, 0, 0]);
        }
        assert_eq!(s.target, MIN);
        window(&mut s, [90, 12_000_000, 80_000_000, 33_000_000]);
        assert_eq!(s.target, 44);
        window(&mut s, [90, 12_000_000, 80_000_000, 25_000_000]);
        assert_eq!(s.target, 44);
        for _ in 0..5 {
            window(&mut s, [2, 100, 200, 0]);
        }
        assert_eq!(s.target, MAX);
    }
    #[tokio::test]
    async fn p139_cancellation_and_retirement_preserve_active_permits() {
        for (name, n) in [("cap40", 40), ("cap48", 48), ("cap56", 56), ("adaptive", 56)] {
            let g = Gate::new(name).unwrap();
            let held = g.slots.acquire_many(n).await.unwrap();
            let path = Path::default();
            assert!(tokio::time::timeout(Duration::from_millis(1), g.enter(&path)).await.is_err());
            drop(held);
            assert_eq!(g.slots.available_permits(), n as usize);
        }
        let g = Gate::new("adaptive").unwrap();
        let mut s = State::new(MAX);
        s.target = 52;
        for _ in 0..4 {
            s.complete(&g.slots, g.slots.try_acquire().unwrap(), None);
        }
        assert_eq!(g.slots.available_permits(), 52);
        s.target = 56;
        s.grow(&g.slots);
        assert_eq!(g.slots.available_permits(), 56);
        assert!(Gate::new("baseline").is_none());
    }
}
