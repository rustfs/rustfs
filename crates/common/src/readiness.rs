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

use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;
use tokio::{sync::watch, time::Instant};

/// Represents the various stages of system startup
#[repr(u8)]
pub enum SystemStage {
    Booting = 0,
    StorageReady = 1, // Disks online, Quorum met
    IamReady = 2,     // Users and Policies loaded into cache
    FullReady = 3,    // System ready to serve all traffic
}

/// Global readiness tracker for the service
/// This struct uses atomic operations to track the readiness status of various components
/// of the service in a thread-safe manner.
pub struct GlobalReadiness {
    status: AtomicU8,
    startup_hold: watch::Sender<Option<Instant>>,
}

impl Default for GlobalReadiness {
    fn default() -> Self {
        Self::new()
    }
}

impl GlobalReadiness {
    /// Create a new GlobalReadiness instance with initial status as Starting
    /// # Returns
    /// A new instance of GlobalReadiness
    pub fn new() -> Self {
        Self {
            status: AtomicU8::new(SystemStage::Booting as u8),
            startup_hold: watch::Sender::new(None),
        }
    }

    /// Update the system to a new stage
    ///
    /// # Arguments
    /// * `step` - The SystemStage step to mark as ready
    pub fn mark_stage(&self, step: SystemStage) {
        let stage = step as u8;
        self.status.fetch_max(stage, Ordering::SeqCst);
        if stage == SystemStage::FullReady as u8 {
            self.disarm_startup_hold();
        }
    }

    /// Arm a bounded startup hold for new requests. Replacing the deadline releases
    /// existing waiters. A zero duration or a ready instance leaves the hold disarmed.
    pub fn arm_startup_hold(&self, duration: Duration) {
        let deadline = Instant::now().checked_add(duration).filter(|_| !duration.is_zero());
        self.startup_hold.send_if_modified(|hold| {
            let next = if self.is_ready() { None } else { deadline };
            let changed = hold.is_some() || next.is_some();
            *hold = next;
            changed
        });
    }

    /// Release requests still waiting on this instance's startup hold.
    pub fn disarm_startup_hold(&self) {
        self.startup_hold.send_if_modified(|hold| hold.take().is_some());
    }

    /// Wait until the current hold is released or its deadline expires.
    /// An unarmed or already-ready instance returns immediately.
    pub async fn wait_until_ready_or_disarmed(&self) {
        if self.is_ready() {
            return;
        }
        let mut hold = self.startup_hold.subscribe();
        let deadline = *hold.borrow_and_update();
        if let Some(deadline) = deadline
            && deadline > Instant::now()
        {
            tokio::select! {
                _ = hold.changed() => {}
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
    }

    /// Check if the service is fully ready
    /// # Returns
    /// `true` if the service is fully ready, `false` otherwise
    #[inline]
    pub fn is_ready(&self) -> bool {
        self.status.load(Ordering::SeqCst) == SystemStage::FullReady as u8
    }

    /// Get the current system stage
    /// # Returns
    /// The current SystemStage of the service
    #[inline]
    pub fn current_stage(&self) -> SystemStage {
        match self.status.load(Ordering::SeqCst) {
            0 => SystemStage::Booting,
            1 => SystemStage::StorageReady,
            2 => SystemStage::IamReady,
            3 => SystemStage::FullReady,
            invalid => {
                debug_assert!(false, "GlobalReadiness::current_stage: invalid status value {}", invalid);
                // Fallback to the most conservative stage on invalid values
                SystemStage::Booting
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_initial_state() {
        let readiness = GlobalReadiness::new();
        assert!(!readiness.is_ready());
        assert_eq!(readiness.status.load(Ordering::SeqCst), SystemStage::Booting as u8);
    }

    #[test]
    fn test_mark_stage_progression() {
        let readiness = GlobalReadiness::new();
        readiness.mark_stage(SystemStage::StorageReady);
        assert!(!readiness.is_ready());
        assert_eq!(readiness.status.load(Ordering::SeqCst), SystemStage::StorageReady as u8);

        readiness.mark_stage(SystemStage::IamReady);
        assert!(!readiness.is_ready());
        assert_eq!(readiness.status.load(Ordering::SeqCst), SystemStage::IamReady as u8);

        readiness.mark_stage(SystemStage::FullReady);
        assert!(readiness.is_ready());
    }

    #[test]
    fn test_no_regression() {
        let readiness = GlobalReadiness::new();
        readiness.mark_stage(SystemStage::FullReady);
        readiness.mark_stage(SystemStage::IamReady); // Should not regress
        assert!(readiness.is_ready());
    }

    #[test]
    fn test_concurrent_marking() {
        let readiness = Arc::new(GlobalReadiness::new());
        let mut handles = vec![];

        for _ in 0..10 {
            let r = Arc::clone(&readiness);
            handles.push(thread::spawn(move || {
                r.mark_stage(SystemStage::StorageReady);
                r.mark_stage(SystemStage::IamReady);
                r.mark_stage(SystemStage::FullReady);
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert!(readiness.is_ready());
    }

    #[test]
    fn test_is_ready_only_at_full_ready() {
        let readiness = GlobalReadiness::new();
        assert!(!readiness.is_ready());

        readiness.mark_stage(SystemStage::StorageReady);
        assert!(!readiness.is_ready());

        readiness.mark_stage(SystemStage::IamReady);
        assert!(!readiness.is_ready());

        readiness.mark_stage(SystemStage::FullReady);
        assert!(readiness.is_ready());
    }
    #[tokio::test(start_paused = true)]
    async fn startup_hold_waiter_cannot_clear_a_replacement_or_another_instance() {
        use std::future::Future as _;
        use std::task::{Context, Waker};

        let readiness = GlobalReadiness::new();
        let other = GlobalReadiness::new();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            std::pin::pin!(readiness.wait_until_ready_or_disarmed())
                .as_mut()
                .poll(&mut cx)
                .is_ready()
        );

        readiness.arm_startup_hold(Duration::from_secs(2));
        let mut first = std::pin::pin!(readiness.wait_until_ready_or_disarmed());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        readiness.arm_startup_hold(Duration::from_secs(5));
        assert!(first.as_mut().poll(&mut cx).is_ready());
        let mut second = std::pin::pin!(readiness.wait_until_ready_or_disarmed());
        assert!(second.as_mut().poll(&mut cx).is_pending());

        other.arm_startup_hold(Duration::from_secs(5));
        let mut other_wait = std::pin::pin!(other.wait_until_ready_or_disarmed());
        assert!(other_wait.as_mut().poll(&mut cx).is_pending());
        readiness.mark_stage(SystemStage::FullReady);
        assert!(second.as_mut().poll(&mut cx).is_ready());
        assert!(other_wait.as_mut().poll(&mut cx).is_pending());
        other.disarm_startup_hold();
        assert!(other_wait.as_mut().poll(&mut cx).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn startup_hold_expires_at_its_original_deadline() {
        let readiness = GlobalReadiness::new();
        let start = Instant::now();
        readiness.arm_startup_hold(Duration::from_secs(5));
        tokio::time::advance(Duration::from_secs(2)).await;
        readiness.wait_until_ready_or_disarmed().await;
        assert_eq!(Instant::now().duration_since(start), Duration::from_secs(5));
        readiness.wait_until_ready_or_disarmed().await;
        assert_eq!(Instant::now().duration_since(start), Duration::from_secs(5));
        assert!(!readiness.is_ready());
    }
}
