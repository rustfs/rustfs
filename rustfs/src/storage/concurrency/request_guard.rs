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

//! Request tracking module with RAII guard for concurrent request management.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use super::io_schedule::{self, ACTIVE_GET_REQUESTS, ACTIVE_PUT_REQUESTS};
use rustfs_io_metrics::{
    record_get_object_request_result, record_get_object_request_start, record_put_object_request_result,
    record_put_object_request_start,
};

/// RAII guard for tracking active GetObject requests.
#[derive(Debug)]
pub struct GetObjectGuard {
    start_time: Instant,
    /// Final status set by the caller; if None when dropped, reported as "unknown".
    result: Option<&'static str>,
}

impl GetObjectGuard {
    /// Create a new guard and increment the concurrent request counter.
    pub fn new() -> Self {
        ACTIVE_GET_REQUESTS.fetch_add(1, Ordering::Relaxed);

        // Record metrics for a started GetObject request. Capture the
        // concurrent request count AFTER increment to reflect the current
        // active requests.
        let concurrent = ACTIVE_GET_REQUESTS.load(Ordering::Relaxed);
        rustfs_scanner::set_foreground_read_activity(concurrent);
        record_get_object_request_start(concurrent);

        Self {
            start_time: Instant::now(),
            result: None,
        }
    }

    /// Mark the request as completed successfully.
    ///
    /// Call this before the guard is dropped to record the correct status.
    pub fn finish_ok(&mut self) {
        self.result = Some("ok");
    }

    /// Mark the request as failed.
    ///
    /// Call this before the guard is dropped to record the correct status.
    pub fn finish_err(&mut self) {
        self.result = Some("error");
    }

    /// Get the elapsed time since this guard was created.
    // This helper is primarily used by unit tests to assert timing.
    // It's intentionally kept public for callers that may want to inspect
    // a guard's duration without dropping it.
    pub fn elapsed(&self) -> std::time::Duration {
        self.start_time.elapsed()
    }

    /// Get the current number of concurrent GetObject requests.
    pub fn concurrent_count() -> usize {
        ACTIVE_GET_REQUESTS.load(Ordering::Relaxed)
    }

    /// Get the current number of concurrent requests (alias for concurrent_count).
    pub fn concurrent_requests() -> usize {
        Self::concurrent_count()
    }
}

impl Default for GetObjectGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for GetObjectGuard {
    fn drop(&mut self) {
        // Record duration of this request before decrementing the global
        // counter. This ensures `start_time` is actually used and the
        // `elapsed()` method remains meaningful for tests and callers.
        let duration_secs = self.start_time.elapsed().as_secs_f64();
        // Use the caller-set status, or "unknown" if the result was never set
        // (e.g., the future was canceled or the guard dropped without explicit completion).
        let status = self.result.unwrap_or("unknown");
        record_get_object_request_result(status, duration_secs);

        match ACTIVE_GET_REQUESTS.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| current.checked_sub(1)) {
            Ok(previous) => rustfs_scanner::set_foreground_read_activity(previous.saturating_sub(1)),
            Err(previous) => {
                rustfs_scanner::set_foreground_read_activity(previous);
                debug_assert_eq!(
                    previous, 0,
                    "ACTIVE_GET_REQUESTS underflow attempt in GetObjectGuard::drop; previous value = {}",
                    previous
                );
            }
        }
    }
}

static ACTIVE_S3_PUT_REQUESTS: AtomicUsize = AtomicUsize::new(0);

/// RAII guard for tracking active PutObject requests.
#[derive(Debug)]
pub struct PutObjectGuard {
    start_time: Option<Instant>,
    result: Option<&'static str>,
}

impl PutObjectGuard {
    pub fn new() -> Self {
        Self::for_request(true)
    }

    pub(crate) fn for_request(record_s3_metrics: bool) -> Self {
        ACTIVE_PUT_REQUESTS.fetch_add(1, Ordering::Relaxed);
        let start_time = record_s3_metrics.then(|| {
            let concurrent = ACTIVE_S3_PUT_REQUESTS.fetch_add(1, Ordering::Relaxed) + 1;
            record_put_object_request_start(concurrent);
            Instant::now()
        });
        Self {
            start_time,
            result: None,
        }
    }

    pub(crate) fn buffer_size(&self, file_size: i64, base_buffer_size: usize) -> usize {
        if self.start_time.is_some() {
            io_schedule::get_put_concurrency_aware_buffer_size(file_size, base_buffer_size)
        } else {
            io_schedule::active_put_buffer_size(file_size, base_buffer_size)
        }
    }

    pub(super) fn active_s3_count() -> usize {
        ACTIVE_S3_PUT_REQUESTS.load(Ordering::Relaxed)
    }

    pub fn finish_ok(&mut self) {
        self.result = Some("ok");
    }

    pub fn finish_err(&mut self) {
        self.result = Some("error");
    }

    pub fn concurrent_count() -> usize {
        ACTIVE_PUT_REQUESTS.load(Ordering::Relaxed)
    }

    pub fn concurrent_requests() -> usize {
        Self::concurrent_count()
    }
}

impl Default for PutObjectGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for PutObjectGuard {
    fn drop(&mut self) {
        if let Some(start_time) = self.start_time {
            ACTIVE_S3_PUT_REQUESTS.fetch_sub(1, Ordering::Relaxed);
            record_put_object_request_result(self.result.unwrap_or("unknown"), start_time.elapsed().as_secs_f64());
        }

        if let Err(previous) =
            ACTIVE_PUT_REQUESTS.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| current.checked_sub(1))
        {
            debug_assert_eq!(
                previous, 0,
                "ACTIVE_PUT_REQUESTS underflow attempt in PutObjectGuard::drop; previous value = {}",
                previous
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{GetObjectGuard, PutObjectGuard};

    #[test]
    fn test_guard_increments_counter() {
        let initial = GetObjectGuard::concurrent_count();
        {
            let _guard = GetObjectGuard::new();
            assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);
        }
        assert_eq!(GetObjectGuard::concurrent_count(), initial);
    }

    #[test]
    fn test_guard_elapsed() {
        let guard = GetObjectGuard::new();
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(guard.elapsed().as_millis() >= 10);
    }

    #[test]
    fn put_object_guard_counts_managed_and_s3_writes_for_admission() {
        let before = PutObjectGuard::concurrent_count();
        let before_s3 = super::ACTIVE_S3_PUT_REQUESTS.load(super::Ordering::Relaxed);
        let managed = PutObjectGuard::for_request(false);
        let external = PutObjectGuard::new();
        assert_eq!(PutObjectGuard::concurrent_count(), before + 2);
        assert_eq!(super::ACTIVE_S3_PUT_REQUESTS.load(super::Ordering::Relaxed), before_s3 + 1);
        drop(external);
        assert_eq!(super::ACTIVE_S3_PUT_REQUESTS.load(super::Ordering::Relaxed), before_s3);
        drop(managed);
        assert_eq!(PutObjectGuard::concurrent_count(), before);
    }

    #[test]
    fn test_put_guard_increments_counter() {
        let initial = PutObjectGuard::concurrent_count();
        {
            let _guard = PutObjectGuard::new();
            assert_eq!(PutObjectGuard::concurrent_count(), initial + 1);
        }
        assert_eq!(PutObjectGuard::concurrent_count(), initial);
    }
}
