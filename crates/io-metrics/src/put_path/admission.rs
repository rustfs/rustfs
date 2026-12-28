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
struct State {
    filter: Option<Filter>,
    target: usize,
    issued: usize,
    last: Instant,
    samples: Samples,
}
impl State {
    fn new(limit: usize) -> Self {
        Self {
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
        let mut direction = if gate >= 32_000_000 || (queue < 32 && wake < 5_000_000 && quorum < 36_000_000) {
            1
        } else if pressure >= 2 && gate < 23_000_000 {
            -1
        } else {
            0
        };
        if let Some(filter) = &mut self.filter {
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
            "cap56" | "adaptive" | "smooth" => 56,
            _ => return None,
        };
        Some(Self {
            slots: Semaphore::new(limit),
            state: Mutex::new(State {
                filter: (setting == "smooth").then(Filter::default),
                ..State::new(limit)
            }),
            adaptive: matches!(setting, "adaptive" | "smooth"),
        })
    }
    async fn enter(&self, path: &Path) -> Option<SemaphorePermit<'_>> {
        let now = Instant::now();
        if self.adaptive {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.last.elapsed() > Duration::from_secs(2) && self.slots.available_permits() == s.issued {
                s.target = MAX;
                s.samples = Samples::default();
                if let Some(filter) = &mut s.filter {
                    *filter = Filter::default();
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
    let Some(gate) = FRONT.as_ref().filter(|g| g.adaptive) else { return };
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

#[cfg(test)]
mod tests {
    use super::*;
    fn window(s: &mut State, v: [u64; 4]) {
        for _ in 0..WINDOW {
            s.observe(v)
        }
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
