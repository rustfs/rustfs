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

use crate::sys::{ScannerClock as _, ScannerInstant, ScannerRuntime};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, LazyLock, RwLock};

use rustfs_config::{
    DEFAULT_SCANNER_IDLE_MODE, DEFAULT_SCANNER_YIELD_EVERY_N_OBJECTS, ENV_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC,
    ENV_SCANNER_DISK_IO_BUDGET_IOPS, ENV_SCANNER_IDLE_MODE, ENV_SCANNER_SPEED, ENV_SCANNER_YIELD_EVERY_N_OBJECTS, ScannerSpeed,
};
use rustfs_scanner_metrics::metrics::global_metrics;
use tokio::time::Duration;

mod io_budget;
mod pacing;

pub(crate) use pacing::PacingDebt;

pub use io_budget::{
    SCANNER_DISK_IO_BUDGET_MAX_WAIT, ScannerDiskIoBudget, ScannerDiskIoBudgetConfig, ScannerDiskIoBudgetLimits,
    ScannerDiskIoBudgetStatus, ScannerDiskMedia, ScannerIoBudgetLimit, disk_io_budget_for, resolve_disk_io_budget,
    scanner_disk_io_budget_status,
};

const MIN_SLEEP: Duration = Duration::from_millis(1);
const SCANNER_SPEED_FASTEST: u8 = 0;
const SCANNER_SPEED_FAST: u8 = 1;
const SCANNER_SPEED_DEFAULT: u8 = 2;
const SCANNER_SPEED_SLOW: u8 = 3;
const SCANNER_SPEED_SLOWEST: u8 = 4;
const FOREGROUND_WORKLOAD_BACKOFF_PER_REQUEST_MS: u64 = 10;
const FOREGROUND_WORKLOAD_BACKOFF_MAX_MS: u64 = 250;

static SCANNER_DEFAULT_SPEED_PRESET: AtomicU8 = AtomicU8::new(SCANNER_SPEED_DEFAULT);

const fn scanner_speed_code(speed: ScannerSpeed) -> u8 {
    match speed {
        ScannerSpeed::Fastest => SCANNER_SPEED_FASTEST,
        ScannerSpeed::Fast => SCANNER_SPEED_FAST,
        ScannerSpeed::Default => SCANNER_SPEED_DEFAULT,
        ScannerSpeed::Slow => SCANNER_SPEED_SLOW,
        ScannerSpeed::Slowest => SCANNER_SPEED_SLOWEST,
    }
}

fn scanner_speed_from_code(value: u8) -> ScannerSpeed {
    match value {
        SCANNER_SPEED_FASTEST => ScannerSpeed::Fastest,
        SCANNER_SPEED_FAST => ScannerSpeed::Fast,
        SCANNER_SPEED_SLOW => ScannerSpeed::Slow,
        SCANNER_SPEED_SLOWEST => ScannerSpeed::Slowest,
        _ => ScannerSpeed::Default,
    }
}

pub(crate) fn set_scanner_default_speed(speed: ScannerSpeed) {
    SCANNER_DEFAULT_SPEED_PRESET.store(scanner_speed_code(speed), Ordering::Relaxed);
}

pub(crate) fn scanner_default_speed() -> ScannerSpeed {
    scanner_speed_from_code(SCANNER_DEFAULT_SPEED_PRESET.load(Ordering::Relaxed))
}

pub(crate) fn scanner_speed_from_env_or_default() -> ScannerSpeed {
    rustfs_utils::get_env_opt_str(ENV_SCANNER_SPEED)
        .map(|speed| ScannerSpeed::from_env_str(&speed))
        .unwrap_or_else(scanner_default_speed)
}

fn scanner_env_config() -> (ScannerSpeed, bool) {
    let speed = scanner_speed_from_env_or_default();
    let idle_mode = rustfs_utils::get_env_bool(ENV_SCANNER_IDLE_MODE, DEFAULT_SCANNER_IDLE_MODE);
    (speed, idle_mode)
}

fn disk_io_budget_env_config(speed: ScannerSpeed) -> ScannerDiskIoBudgetConfig {
    let limit = |key: &str| {
        rustfs_utils::get_env_opt_str(key)
            .and_then(|value| ScannerIoBudgetLimit::parse(&value))
            .unwrap_or(ScannerIoBudgetLimit::Auto)
    };
    ScannerDiskIoBudgetConfig {
        iops: limit(ENV_SCANNER_DISK_IO_BUDGET_IOPS),
        bytes_per_sec: limit(ENV_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC),
        speed,
    }
}

pub(crate) fn scanner_yield_every_n_objects() -> u64 {
    rustfs_utils::get_env_u64(ENV_SCANNER_YIELD_EVERY_N_OBJECTS, DEFAULT_SCANNER_YIELD_EVERY_N_OBJECTS)
}

fn foreground_workload_backoff_duration(active_foreground_workloads: u64) -> Duration {
    if active_foreground_workloads == 0 {
        return Duration::ZERO;
    }

    Duration::from_millis(
        active_foreground_workloads
            .saturating_mul(FOREGROUND_WORKLOAD_BACKOFF_PER_REQUEST_MS)
            .min(FOREGROUND_WORKLOAD_BACKOFF_MAX_MS),
    )
}

/// When `true` (default), the scanner throttles itself between operations.
/// When `false`, all sleeps are skipped and the scanner runs at full speed.
pub static SCANNER_IDLE_MODE: AtomicBool = AtomicBool::new(DEFAULT_SCANNER_IDLE_MODE);

/// Global scanner sleeper initialized from the `RUSTFS_SCANNER_SPEED` and
/// `RUSTFS_SCANNER_IDLE_MODE` environment variables.
pub static SCANNER_SLEEPER: LazyLock<DynamicSleeper> = LazyLock::new(|| {
    let (speed, idle_mode) = scanner_env_config();
    SCANNER_IDLE_MODE.store(idle_mode, Ordering::Relaxed);

    let sleeper = DynamicSleeper::new(speed);
    sleeper.record_throttle_config();
    sleeper.update_disk_io_budget(disk_io_budget_env_config(speed));
    sleeper
});

/// Proportional-backoff sleeper for the data scanner.
///
/// For operations timed via [`SleepTimer`], sleeps are computed as
/// `elapsed_work_time * factor`, clamped to `[MIN_SLEEP, max_sleep]`.
/// Folder walkers accumulate proportional object waits without the per-object
/// floor, paying bounded batches and the final bucket tail.
/// Their work measurement excludes disk-budget and node-admission waits so
/// foreground protection does not become an additional proportional delay.
/// For folder-level gaps, [`sleep_folder`] uses `MIN_SLEEP * factor`,
/// clamped only by `max_sleep`. All sleeps are gated on [`SCANNER_IDLE_MODE`];
/// the per-disk background I/O budget bound with [`DynamicSleeper::for_disk`]
/// applies regardless of idle mode or preset.
#[derive(Clone)]
pub struct DynamicSleeper {
    inner: Arc<SleeperParams>,
    disk_io_budget: Option<Arc<ScannerDiskIoBudget>>,
    runtime: ScannerRuntime,
}

#[cfg(feature = "dst")]
struct DstSleeperIsolation {
    idle_mode: AtomicBool,
    budget_config: RwLock<ScannerDiskIoBudgetConfig>,
    disk_budgets: std::sync::Mutex<std::collections::BTreeMap<String, Arc<ScannerDiskIoBudget>>>,
}

#[cfg(feature = "dst")]
impl DstSleeperIsolation {
    fn new(speed: ScannerSpeed, idle_mode: bool) -> Self {
        Self {
            idle_mode: AtomicBool::new(idle_mode),
            budget_config: RwLock::new(ScannerDiskIoBudgetConfig {
                speed,
                ..ScannerDiskIoBudgetConfig::DEFAULT
            }),
            disk_budgets: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        }
    }
}

struct SleeperParams {
    config: RwLock<PacingConfig>,
    changed: tokio::sync::Notify,
    #[cfg(feature = "dst")]
    dst_isolation: Option<DstSleeperIsolation>,
}

#[derive(Clone, Copy)]
struct PacingConfig {
    factor: f64,
    max_sleep: Duration,
    reset_generation: u64,
}

impl DynamicSleeper {
    pub fn new(speed: ScannerSpeed) -> Self {
        Self::with_runtime(speed, ScannerRuntime::prod())
    }

    /// Create a sleeper bound to an explicit [`ScannerRuntime`].
    ///
    /// When `runtime.is_dst()` is `true`, idle mode and per-disk I/O budgets are
    /// isolated to this sleeper family so simulated nodes never cross-talk
    /// through process-global `SCANNER_IDLE_MODE` or `DISK_IO_BUDGETS`.
    pub fn with_runtime(speed: ScannerSpeed, runtime: ScannerRuntime) -> Self {
        #[cfg(feature = "dst")]
        let dst_isolation = runtime
            .is_dst()
            .then(|| DstSleeperIsolation::new(speed, DEFAULT_SCANNER_IDLE_MODE));
        Self {
            inner: Arc::new(SleeperParams {
                config: RwLock::new(PacingConfig {
                    factor: speed.sleep_factor(),
                    max_sleep: speed.max_sleep(),
                    reset_generation: 0,
                }),
                changed: tokio::sync::Notify::new(),
                #[cfg(feature = "dst")]
                dst_isolation,
            }),
            disk_io_budget: None,
            runtime,
        }
    }

    /// Create a DST-isolated sleeper with an explicit initial idle-mode flag.
    #[cfg(feature = "dst")]
    pub fn with_runtime_and_idle(speed: ScannerSpeed, runtime: ScannerRuntime, idle_mode: bool) -> Self {
        let sleeper = Self::with_runtime(speed, runtime);
        sleeper.set_idle_mode(idle_mode);
        sleeper
    }

    /// Access the clock/timer runtime bound to this sleeper.
    #[inline(always)]
    pub fn runtime(&self) -> &ScannerRuntime {
        &self.runtime
    }

    /// Update idle-mode gating for this sleeper (isolated per DST node when
    /// running under `ScannerRuntime::Dst`, or updating `SCANNER_IDLE_MODE` in
    /// production).
    pub fn set_idle_mode(&self, enabled: bool) {
        let (factor, max_sleep) = self.read_params();
        self.configure_pacing(factor, max_sleep, Some(enabled));
    }

    /// Read the effective idle-mode gating for this sleeper.
    pub fn idle_mode(&self) -> bool {
        self.should_sleep()
    }

    /// Bind this sleeper to the background I/O budget of one local disk.
    /// Walkers that share a disk path share its buckets.
    pub fn for_disk(&self, disk_path: &Path) -> Self {
        #[cfg(feature = "dst")]
        if let Some(iso) = self.inner.dst_isolation.as_ref() {
            let key = disk_path.to_string_lossy().into_owned();
            let mut registry = iso.disk_budgets.lock().unwrap_or_else(|p| p.into_inner());
            let budget = registry
                .entry(key.clone())
                .or_insert_with(|| {
                    let config = *iso.budget_config.read().unwrap_or_else(|p| p.into_inner());
                    let limits = resolve_disk_io_budget(config, ScannerDiskMedia::Unknown);
                    Arc::new(ScannerDiskIoBudget::new_with_runtime(
                        key,
                        ScannerDiskMedia::Unknown,
                        limits,
                        self.runtime.clone(),
                    ))
                })
                .clone();
            return Self {
                inner: self.inner.clone(),
                disk_io_budget: Some(budget),
                runtime: self.runtime.clone(),
            };
        }
        Self {
            inner: self.inner.clone(),
            disk_io_budget: Some(io_budget::disk_io_budget_for(disk_path)),
            runtime: self.runtime.clone(),
        }
    }

    /// Bind this sleeper to a disk with explicit media and I/O limits, backed
    /// by this sleeper's runtime (never touching host `/sys/block` or global
    /// budget registries under DST).
    #[cfg(feature = "dst")]
    pub fn for_disk_with_limits(&self, disk_path: &Path, media: ScannerDiskMedia, limits: ScannerDiskIoBudgetLimits) -> Self {
        let key = disk_path.to_string_lossy().into_owned();
        if let Some(iso) = self.inner.dst_isolation.as_ref() {
            let mut registry = iso.disk_budgets.lock().unwrap_or_else(|p| p.into_inner());
            let budget = registry
                .entry(key.clone())
                .or_insert_with(|| Arc::new(ScannerDiskIoBudget::new_with_runtime(key, media, limits, self.runtime.clone())))
                .clone();
            budget.reconfigure(limits);
            return Self {
                inner: self.inner.clone(),
                disk_io_budget: Some(budget),
                runtime: self.runtime.clone(),
            };
        }
        let budget = Arc::new(ScannerDiskIoBudget::new_with_runtime(key, media, limits, self.runtime.clone()));
        Self {
            inner: self.inner.clone(),
            disk_io_budget: Some(budget),
            runtime: self.runtime.clone(),
        }
    }

    /// Return the per-disk I/O budget statuses scoped to this sleeper.
    #[cfg(feature = "dst")]
    pub fn disk_io_budget_status(&self) -> Vec<ScannerDiskIoBudgetStatus> {
        if let Some(iso) = self.inner.dst_isolation.as_ref() {
            let registry = iso.disk_budgets.lock().unwrap_or_else(|p| p.into_inner());
            return registry.values().map(|budget| budget.status()).collect();
        }
        scanner_disk_io_budget_status()
    }

    #[cfg(test)]
    pub(crate) fn for_disk_with_budget_for_tests(&self, disk_path: &Path, limits: ScannerDiskIoBudgetLimits) -> Self {
        let sleeper = self.for_disk(disk_path);
        if let Some(budget) = &sleeper.disk_io_budget {
            budget.reconfigure(limits);
        }
        sleeper
    }

    /// Whether byte charges can change pacing on the bound disk.
    pub fn budgets_disk_io_bytes(&self) -> bool {
        self.disk_io_budget.as_ref().is_some_and(|budget| budget.budgets_bytes())
    }

    /// Charge the bound disk's background I/O budget and wait it out.
    ///
    /// This pacing applies regardless of idle mode or speed preset and is
    /// layered on the local-disk foreground-priority admission gate. It is a
    /// scanner work budget, not a strict OS-level IOPS or bandwidth limit.
    pub async fn admit_disk_io(&self, ops: u64, bytes: u64) {
        if let Some(budget) = self.disk_io_budget.as_ref() {
            budget.admit(ops, bytes).await;
        }
    }

    pub(crate) fn update_disk_io_budget(&self, config: ScannerDiskIoBudgetConfig) {
        #[cfg(feature = "dst")]
        if let Some(iso) = self.inner.dst_isolation.as_ref() {
            *iso.budget_config.write().unwrap_or_else(|p| p.into_inner()) = config;
            let registry = iso.disk_budgets.lock().unwrap_or_else(|p| p.into_inner());
            for budget in registry.values() {
                budget.reconfigure(resolve_disk_io_budget(config, budget.media()));
            }
            return;
        }
        io_budget::update_disk_io_budget_config(config);
    }

    /// Remove the per-disk budget for fixtures that walk large synthetic
    /// namespaces through the local-disk path and test checkpoint semantics,
    /// not pacing. nextest runs each test in its own process, so this does
    /// not leak into other tests.
    #[cfg(test)]
    pub(crate) fn disable_disk_io_budget_for_tests(&self) {
        self.update_disk_io_budget(ScannerDiskIoBudgetConfig {
            iops: ScannerIoBudgetLimit::Unlimited,
            bytes_per_sec: ScannerIoBudgetLimit::Unlimited,
            speed: ScannerSpeed::Default,
        });
    }

    #[inline(always)]
    fn should_sleep(&self) -> bool {
        #[cfg(feature = "dst")]
        if let Some(iso) = self.inner.dst_isolation.as_ref() {
            return iso.idle_mode.load(Ordering::Relaxed);
        }
        SCANNER_IDLE_MODE.load(Ordering::Relaxed)
    }

    fn foreground_backoff(&self) -> Duration {
        // Local walkers already use disk-priority admission and a shared I/O
        // budget. A global per-operation floor duplicates that control and
        // throttles idle disks because unrelated foreground work is active.
        if self.disk_io_budget.is_some() || self.runtime.is_dst() {
            Duration::ZERO
        } else {
            foreground_workload_backoff_duration(crate::workload_admission::foreground_workload_activity())
        }
    }

    fn read_params(&self) -> (f64, Duration) {
        let config = self.read_config();
        (config.factor, config.max_sleep)
    }

    fn read_config(&self) -> PacingConfig {
        *self.inner.config.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Pace one directory listing: the preset folder gap, then one
    /// operation charged to the bound disk's background I/O budget.
    pub async fn sleep_folder(&self) {
        self.sleep_folder_preset().await;
        self.admit_disk_io(1, 0).await;
    }

    pub(crate) async fn sleep_folder_preset(&self) {
        if !self.should_sleep() {
            return;
        }
        let (factor, max_sleep) = self.read_params();
        if factor == 0.0 || max_sleep.is_zero() {
            let foreground_sleep = self.foreground_backoff();
            if !foreground_sleep.is_zero() {
                self.runtime.sleep(foreground_sleep).await;
                global_metrics().record_scanner_throttle_sleep(foreground_sleep);
            }
            return;
        }
        let foreground_sleep = self.foreground_backoff();
        let sleep_dur = Duration::from_secs_f64(MIN_SLEEP.as_secs_f64() * factor)
            .min(max_sleep)
            .max(foreground_sleep);
        if !sleep_dur.is_zero() {
            self.runtime.sleep(sleep_dur).await;
            global_metrics().record_scanner_throttle_sleep(sleep_dur);
        }
    }

    /// Begin timing an operation. Call [`sleep()`](SleepTimer::sleep) on
    /// the returned timer after the work is done; it will sleep for
    /// dynamic duration.
    pub fn timer(&self) -> SleepTimer {
        SleepTimer {
            start: self.runtime.now_instant(),
            sleeper: self.clone(),
        }
    }

    fn update_params(&self, factor: f64, max_sleep: Duration) {
        self.configure_pacing(factor, max_sleep, None);
    }

    fn configure_pacing(&self, factor: f64, max_sleep: Duration, idle_mode: Option<bool>) {
        {
            let mut config = self.inner.config.write().unwrap_or_else(|e| e.into_inner());
            if let Some(idle_mode) = idle_mode {
                #[cfg(feature = "dst")]
                if let Some(iso) = self.inner.dst_isolation.as_ref() {
                    iso.idle_mode.store(idle_mode, Ordering::Relaxed);
                } else {
                    SCANNER_IDLE_MODE.store(idle_mode, Ordering::Relaxed);
                }
                #[cfg(not(feature = "dst"))]
                SCANNER_IDLE_MODE.store(idle_mode, Ordering::Relaxed);
            }
            if factor == 0.0 || max_sleep.is_zero() || idle_mode == Some(false) {
                config.reset_generation = config.reset_generation.wrapping_add(1);
            }
            config.factor = factor;
            config.max_sleep = max_sleep;
        }
        self.inner.changed.notify_waiters();
    }

    /// Swap in parameters from a new speed preset (for runtime reconfiguration).
    pub fn update(&self, speed: ScannerSpeed) {
        self.update_params(speed.sleep_factor(), speed.max_sleep());
    }

    /// Reload speed, idle-mode, and disk I/O budget settings from the
    /// current environment.
    pub fn refresh_from_env(&self) {
        let (speed, idle_mode) = scanner_env_config();
        self.update_from_runtime_config(speed.sleep_factor(), speed.max_sleep(), idle_mode, scanner_yield_every_n_objects());
        self.update_disk_io_budget(disk_io_budget_env_config(speed));
    }

    pub(crate) fn update_from_runtime_config(
        &self,
        sleep_factor: f64,
        max_sleep: Duration,
        idle_mode: bool,
        yield_every_n_objects: u64,
    ) {
        self.configure_pacing(sleep_factor, max_sleep, Some(idle_mode));
        self.record_throttle_config_with_yield(yield_every_n_objects);
    }

    fn record_throttle_config(&self) {
        self.record_throttle_config_with_yield(scanner_yield_every_n_objects());
    }

    fn record_throttle_config_with_yield(&self, yield_every_n_objects: u64) {
        let (factor, max_sleep) = self.read_params();
        global_metrics().record_scanner_throttle_config(self.should_sleep(), factor, max_sleep, yield_every_n_objects);
    }
}

/// A timer returned by [`DynamicSleeper::timer`].  Records the instant it
/// was created so that [`sleep`](Self::sleep) can compute a proportional
/// backoff from the elapsed work time.
pub struct SleepTimer {
    start: ScannerInstant,
    sleeper: DynamicSleeper,
}

impl SleepTimer {
    /// Sleep proportional to the elapsed time since this timer was created.
    pub async fn sleep(self) {
        if !self.sleeper.should_sleep() {
            return;
        }
        let (factor, max_sleep) = self.sleeper.read_params();
        if factor == 0.0 || max_sleep.is_zero() {
            let foreground_sleep = self.sleeper.foreground_backoff();
            if !foreground_sleep.is_zero() {
                self.sleeper.runtime.sleep(foreground_sleep).await;
                global_metrics().record_scanner_throttle_sleep(foreground_sleep);
            }
            return;
        }
        let elapsed = self.sleeper.runtime.elapsed(self.start);
        let foreground_sleep = self.sleeper.foreground_backoff();
        let sleep_dur = Duration::from_secs_f64(elapsed.as_secs_f64() * factor)
            .max(MIN_SLEEP)
            .min(max_sleep)
            .max(foreground_sleep);
        if !sleep_dur.is_zero() {
            self.sleeper.runtime.sleep(sleep_dur).await;
            global_metrics().record_scanner_throttle_sleep(sleep_dur);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;
    use temp_env::{with_var, with_var_unset};

    struct ScannerDefaultSpeedGuard;

    impl ScannerDefaultSpeedGuard {
        fn set(speed: ScannerSpeed) -> Self {
            set_scanner_default_speed(speed);
            Self
        }
    }

    impl Drop for ScannerDefaultSpeedGuard {
        fn drop(&mut self) {
            set_scanner_default_speed(ScannerSpeed::Default);
        }
    }

    #[test]
    fn test_scanner_speed_presets() {
        let s = DynamicSleeper::new(ScannerSpeed::Fastest);
        let (factor, max_sleep) = s.read_params();
        assert_eq!(factor, 0.0);
        assert_eq!(max_sleep, Duration::ZERO);

        let s = DynamicSleeper::new(ScannerSpeed::Default);
        let (factor, max_sleep) = s.read_params();
        assert_eq!(factor, 2.0);
        assert_eq!(max_sleep, Duration::from_secs(1));

        let s = DynamicSleeper::new(ScannerSpeed::Slowest);
        let (factor, max_sleep) = s.read_params();
        assert_eq!(factor, 100.0);
        assert_eq!(max_sleep, Duration::from_secs(15));
    }

    #[test]
    fn test_update_changes_params() {
        let s = DynamicSleeper::new(ScannerSpeed::Default);
        s.update(ScannerSpeed::Slow);
        let (factor, max_sleep) = s.read_params();
        assert_eq!(factor, 10.0);
        assert_eq!(max_sleep, Duration::from_secs(15));
    }

    #[test]
    fn foreground_workload_backoff_is_capped() {
        assert_eq!(foreground_workload_backoff_duration(0), Duration::ZERO);
        assert_eq!(foreground_workload_backoff_duration(1), Duration::from_millis(10));
        assert_eq!(foreground_workload_backoff_duration(80), Duration::from_millis(250));
    }

    #[test]
    fn test_update_from_runtime_config_applies_explicit_pacing_params() {
        let prev_mode = SCANNER_IDLE_MODE.load(Ordering::Relaxed);
        let s = DynamicSleeper::new(ScannerSpeed::Default);

        s.update_from_runtime_config(3.5, Duration::from_secs(7), true, 64);

        let (factor, max_sleep) = s.read_params();
        assert_eq!(factor, 3.5);
        assert_eq!(max_sleep, Duration::from_secs(7));
        assert!(SCANNER_IDLE_MODE.load(Ordering::Relaxed));

        SCANNER_IDLE_MODE.store(prev_mode, Ordering::Relaxed);
    }

    #[test]
    #[serial]
    fn test_refresh_from_env_applies_speed_and_idle_mode_for_next_cycle() {
        let prev_mode = SCANNER_IDLE_MODE.load(Ordering::Relaxed);
        SCANNER_IDLE_MODE.store(true, Ordering::Relaxed);

        let s = DynamicSleeper::new(ScannerSpeed::Fastest);
        with_var(ENV_SCANNER_SPEED, Some("slow"), || {
            with_var(ENV_SCANNER_IDLE_MODE, Some("false"), || {
                s.refresh_from_env();
                let (factor, max_sleep) = s.read_params();
                assert_eq!(factor, 10.0);
                assert_eq!(max_sleep, Duration::from_secs(15));
                assert!(!SCANNER_IDLE_MODE.load(Ordering::Relaxed));
            });
        });

        SCANNER_IDLE_MODE.store(prev_mode, Ordering::Relaxed);
    }

    #[test]
    #[serial]
    fn test_refresh_from_env_uses_default_speed_override_when_speed_unset() {
        let _guard = ScannerDefaultSpeedGuard::set(ScannerSpeed::Slowest);
        let s = DynamicSleeper::new(ScannerSpeed::Default);

        with_var_unset(ENV_SCANNER_SPEED, || {
            with_var_unset("MINIO_SCANNER_SPEED", || {
                s.refresh_from_env();
                let (factor, max_sleep) = s.read_params();
                assert_eq!(factor, 100.0);
                assert_eq!(max_sleep, Duration::from_secs(15));
            });
        });
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn test_fastest_never_sleeps() {
        let prev_mode = SCANNER_IDLE_MODE.load(Ordering::Relaxed);
        SCANNER_IDLE_MODE.store(true, Ordering::Relaxed);

        let s = DynamicSleeper::new(ScannerSpeed::Fastest);
        let start = tokio::time::Instant::now();
        s.sleep_folder().await;
        assert_eq!(start.elapsed(), Duration::ZERO);

        SCANNER_IDLE_MODE.store(prev_mode, Ordering::Relaxed);
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn sleeper_without_a_disk_binding_never_charges_a_budget() {
        let s = DynamicSleeper::new(ScannerSpeed::Fastest);
        s.update_disk_io_budget(ScannerDiskIoBudgetConfig {
            iops: ScannerIoBudgetLimit::Explicit(0),
            bytes_per_sec: ScannerIoBudgetLimit::Explicit(0),
            speed: ScannerSpeed::Fastest,
        });

        let start = tokio::time::Instant::now();
        for _ in 0..10 {
            s.sleep_folder().await;
            s.admit_disk_io(1, 1 << 20).await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(!s.budgets_disk_io_bytes());

        s.update_disk_io_budget(ScannerDiskIoBudgetConfig::DEFAULT);
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn sleeper_bound_to_a_disk_paces_folder_and_object_io() {
        let prev_mode = SCANNER_IDLE_MODE.load(Ordering::Relaxed);
        // Sleeps are disabled and the preset is `fastest`: only the explicit
        // budget can pace this walk.
        SCANNER_IDLE_MODE.store(false, Ordering::Relaxed);
        let s = DynamicSleeper::new(ScannerSpeed::Fastest);
        s.update_disk_io_budget(ScannerDiskIoBudgetConfig {
            iops: ScannerIoBudgetLimit::Explicit(2),
            bytes_per_sec: ScannerIoBudgetLimit::Explicit(1_000),
            speed: ScannerSpeed::Fastest,
        });
        let disk = std::path::PathBuf::from(format!("/rustfs-scanner-sleeper-test-{}", std::process::id()));
        let bound = s.for_disk(&disk);
        assert!(bound.budgets_disk_io_bytes());

        // Two listings fit the burst; the third owes one operation at 2/s.
        let start = tokio::time::Instant::now();
        bound.sleep_folder().await;
        bound.sleep_folder().await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        bound.sleep_folder().await;
        assert_eq!(start.elapsed(), Duration::from_millis(500));

        // Bytes pace independently: 1500 bytes at 1000 B/s owes 500 ms on
        // top of the operation debt already repaid.
        tokio::time::advance(Duration::from_secs(5)).await;
        let start = tokio::time::Instant::now();
        bound.admit_disk_io(1, 1_500).await;
        assert_eq!(start.elapsed(), Duration::from_millis(500));

        let status = scanner_disk_io_budget_status()
            .into_iter()
            .find(|entry| entry.disk == disk.to_string_lossy())
            .expect("bound disk reports a budget status");
        assert_eq!(status.iops, Some(2));
        assert_eq!(status.bytes_per_sec, Some(1_000));
        assert_eq!(status.wait_events, 2);
        assert_eq!(status.charged_ops, 4);
        assert_eq!(status.charged_bytes, 1_500);

        s.update_disk_io_budget(ScannerDiskIoBudgetConfig::DEFAULT);
        SCANNER_IDLE_MODE.store(prev_mode, Ordering::Relaxed);
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn test_idle_mode_off_skips_sleep() {
        let prev_mode = SCANNER_IDLE_MODE.load(Ordering::Relaxed);
        SCANNER_IDLE_MODE.store(false, Ordering::Relaxed);

        let s = DynamicSleeper::new(ScannerSpeed::Slowest);
        let start = tokio::time::Instant::now();
        s.sleep_folder().await;
        assert_eq!(start.elapsed(), Duration::ZERO);

        SCANNER_IDLE_MODE.store(prev_mode, Ordering::Relaxed);
    }
}
