// Copyright 2026 RustFS Team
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

use super::*;
#[cfg(test)]
use tokio::time::Instant;

const PACING_QUANTUM: Duration = Duration::from_millis(1);
const PACING_MAX_OPERATIONS: u32 = 64;
const PACING_MAX_AGE: Duration = Duration::from_millis(10);

static PACING_OBJECTS: LazyLock<metrics::Counter> = LazyLock::new(|| {
    metrics::describe_counter!(
        "rustfs_scanner_pacing_objects_total",
        "Object operations charged to walker proportional pacing; disk I/O is accounted separately."
    );
    metrics::counter!("rustfs_scanner_pacing_objects_total")
});
static PACING_BATCHES: LazyLock<metrics::Counter> = LazyLock::new(|| {
    metrics::describe_counter!("rustfs_scanner_pacing_batches_total", "Walker proportional pacing batches executed.");
    metrics::counter!("rustfs_scanner_pacing_batches_total")
});

/// Owned by one walker, including its recursive folder visits. No disk credit
/// is stored here: cancelling this walker cannot refund already charged I/O.
#[derive(Default)]
pub(crate) struct PacingDebt {
    pending: Duration,
    operations: u32,
    started: Option<ScannerInstant>,
    reset_generation: u64,
    #[cfg(test)]
    pub(crate) charged_objects: u64,
    #[cfg(test)]
    pub(crate) batches: u64,
    #[cfg(test)]
    pub(crate) charged_delay: Duration,
}

impl PacingDebt {
    fn reset(&mut self) {
        self.pending = Duration::ZERO;
        self.operations = 0;
        self.started = None;
    }

    fn prepare(&mut self, config: PacingConfig, idle_mode: bool) {
        if self.reset_generation != config.reset_generation || !idle_mode || config.factor == 0.0 || config.max_sleep.is_zero() {
            self.reset();
        }
        self.reset_generation = config.reset_generation;
    }

    fn charge(&mut self, delay: Duration, now: ScannerInstant) {
        self.pending = self.pending.saturating_add(delay);
        self.operations = self.operations.saturating_add(1);
        if !self.pending.is_zero() {
            self.started.get_or_insert(now);
        }
        #[cfg(test)]
        {
            self.charged_delay = self.charged_delay.saturating_add(delay);
        }
    }

    // Bounds are checked at scanner operation boundaries; an in-flight I/O
    // operation does not create a second timer or task just to collect debt.
    fn due(&self, config: PacingConfig, now: ScannerInstant) -> bool {
        !self.pending.is_zero()
            && (self.pending >= PACING_QUANTUM.min(config.max_sleep)
                || self.operations >= PACING_MAX_OPERATIONS
                || self.started.is_some_and(|start| now.duration_since(start) >= PACING_MAX_AGE))
    }

    #[cfg(test)]
    pub(crate) fn pending(&self) -> Duration {
        self.pending
    }
}

fn proportional_delay(elapsed: Duration, config: PacingConfig) -> Duration {
    if !config.factor.is_finite() || config.factor <= 0.0 {
        return Duration::ZERO;
    }
    Duration::try_from_secs_f64(elapsed.as_secs_f64() * config.factor)
        .unwrap_or(config.max_sleep)
        .min(config.max_sleep)
}

/// Dropping a cancelled wait still records the time actually spent waiting.
struct PacingWait {
    start: ScannerInstant,
    runtime: ScannerRuntime,
}

impl Drop for PacingWait {
    fn drop(&mut self) {
        global_metrics().record_scanner_throttle_sleep(self.runtime.elapsed(self.start));
    }
}

enum WalkerPacing {
    Object(Duration),
    Directory(Duration),
    Flush,
}

impl DynamicSleeper {
    pub(crate) async fn pace_object(&self, debt: &mut PacingDebt, elapsed: Duration) {
        self.pace(debt, WalkerPacing::Object(elapsed)).await;
    }

    pub(crate) async fn pace_directory(&self, debt: &mut PacingDebt, elapsed: Duration) {
        self.pace(debt, WalkerPacing::Directory(elapsed)).await;
    }

    pub(crate) async fn flush_pacing(&self, debt: &mut PacingDebt) {
        self.pace(debt, WalkerPacing::Flush).await;
    }

    async fn pace(&self, debt: &mut PacingDebt, operation: WalkerPacing) {
        let flush = matches!(operation, WalkerPacing::Flush);
        let config = self.read_config();
        let idle_mode = self.should_sleep();
        debt.prepare(config, idle_mode);
        if !idle_mode || (flush && debt.pending.is_zero()) {
            return;
        }
        if let WalkerPacing::Object(_) = operation {
            PACING_OBJECTS.increment(1);
            #[cfg(test)]
            {
                debt.charged_objects += 1;
            }
        }
        if let WalkerPacing::Object(elapsed) | WalkerPacing::Directory(elapsed) = operation {
            debt.charge(proportional_delay(elapsed, config), self.runtime.now_instant());
        }
        let mut foreground = self.foreground_backoff();
        let repay = flush || !foreground.is_zero() || debt.due(config, self.runtime.now_instant());
        if repay && !debt.pending.is_zero() {
            PACING_BATCHES.increment(1);
            #[cfg(test)]
            {
                debt.batches += 1;
            }
        }
        if repay {
            loop {
                let paid = self.wait_pacing(debt.pending, foreground, debt.reset_generation).await;
                debt.pending = debt.pending.saturating_sub(paid);
                debt.prepare(self.read_config(), self.should_sleep());
                if debt.pending.is_zero() {
                    break;
                }
                // A runtime cap limits each wait, not the debt already charged.
                foreground = Duration::ZERO;
            }
        }
        if debt.pending.is_zero() {
            debt.reset();
        }
    }

    async fn wait_pacing(&self, debt: Duration, foreground: Duration, reset_generation: u64) -> Duration {
        let start = self.runtime.now_instant();
        let mut measurement = None;
        loop {
            // Register before reading configuration so an update cannot be
            // lost between choosing a duration and polling the notification.
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let config = self.read_config();
            if !self.should_sleep() {
                return Duration::ZERO;
            }
            let proportional = if config.reset_generation == reset_generation && config.factor > 0.0 {
                debt.min(config.max_sleep)
            } else {
                Duration::ZERO
            };
            let duration = proportional.max(foreground);
            let remaining = duration.saturating_sub(self.runtime.elapsed(start));
            if remaining.is_zero() {
                return self.runtime.elapsed(start);
            }
            measurement.get_or_insert_with(|| PacingWait {
                start: self.runtime.now_instant(),
                runtime: self.runtime.clone(),
            });
            tokio::select! {
                _ = self.runtime.sleep(remaining) => {
                    return self.runtime.elapsed(start);
                }
                _ = &mut changed => {}
            }
        }
    }
}

#[cfg(test)]
mod tests;
