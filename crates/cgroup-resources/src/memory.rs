// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! A file-cache hint, independent of allocator sizing and admission budgets.
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryTarget {
    percent: Option<u64>,
    bytes: Option<u64>,
}

impl MemoryTarget {
    /// An absent setting disables that constraint. Reject invalid pairs as a unit.
    pub fn new(percent: Option<u64>, bytes: Option<u64>) -> Option<Self> {
        if percent.is_some_and(|p| !(1..=100).contains(&p)) || bytes == Some(0) || (percent.is_none() && bytes.is_none()) {
            return None;
        }
        Some(Self { percent, bytes })
    }

    /// Only a finite visible cgroup limit can provide a percentage denominator.
    pub fn effective(self, limit: Option<u64>) -> Option<u64> {
        let relative = self.percent.zip(limit).map(|(p, n)| n / 100 * p + (n % 100) * p / 100);
        let absolute = self.bytes.map(|bytes| bytes.min(limit.unwrap_or(u64::MAX)));
        relative.into_iter().chain(absolute).min().filter(|n| *n > 0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum MemoryPressure {
    Normal,
    Cold,
    High,
}

static PRESSURE: AtomicU8 = AtomicU8::new(MemoryPressure::Normal as u8);

impl MemoryPressure {
    /// Start with writes and background reads at 98%, add foreground reads at
    /// the target and stop below 95%. A single sample can cross both levels.
    pub fn next(self, current: u64, target: u64) -> Self {
        if current >= target {
            Self::High
        } else if current >= target - target / 50 || (self != Self::Normal && current > target - target / 20) {
            Self::Cold
        } else {
            Self::Normal
        }
    }

    /// The sampler publishes one independent hint, never an I/O prerequisite.
    pub fn publish(self) {
        PRESSURE.store(self as u8, Ordering::Relaxed);
    }

    #[inline]
    pub fn current() -> Self {
        match PRESSURE.load(Ordering::Relaxed) {
            1 => Self::Cold,
            2 => Self::High,
            _ => Self::Normal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn memory_target_rejects_disabled_and_invalid_limits() {
        for (p, n) in [(None, None), (Some(0), None), (Some(101), Some(1)), (Some(90), Some(0))] {
            assert_eq!(MemoryTarget::new(p, n), None);
        }
    }

    #[test]
    fn memory_target_tracks_live_limits_without_overflow_or_host_fallback() {
        let t = MemoryTarget::new(Some(90), Some(14_495_514_624)).expect("both targets");
        assert_eq!(t.effective(Some(16 << 30)), Some(14_495_514_624));
        assert_eq!(t.effective(Some(8 << 30)), Some(7_730_941_132));
        assert_eq!(t.effective(None), Some(14_495_514_624));
        let p = MemoryTarget::new(Some(100), None).expect("percentage");
        assert_eq!(p.effective(None), None);
        assert_eq!(p.effective(Some(u64::MAX)), Some(u64::MAX));
        assert_eq!(MemoryTarget::new(None, Some(4096)).expect("absolute").effective(Some(2048)), Some(2048));
    }

    #[test]
    fn memory_pressure_has_hysteresis_and_recovers_after_limit_change() {
        use MemoryPressure::*;
        let mut state = Normal;
        for (current, expected) in [
            (979, Normal),
            (980, Cold),
            (1000, High),
            (999, Cold),
            (951, Cold),
            (950, Normal),
            (1100, High),
        ] {
            state = state.next(current, 1000);
            assert_eq!(state, expected);
        }
        assert_eq!(state.next(1100, 2000), Normal);
        assert_eq!(Normal.next(u64::MAX - 1, u64::MAX), Cold);
    }
}
