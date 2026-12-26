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

//! Disk usage and the capacity policy the evictor applies.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, LazyLock};

/// Space on the filesystem holding a drive directory. Everything on the
/// filesystem counts, not only the cache's own files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskUsage {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

/// Reads disk usage; a trait so the evictor can be tested without filling
/// disks.
pub trait FsStats: Send + Sync {
    fn usage(&self, dir: &Path) -> io::Result<DiskUsage>;
}

/// Filesystem capacity available to the caller at the given directory.
#[derive(Debug, Default, Clone, Copy)]
pub struct StatvfsFs;

impl FsStats for StatvfsFs {
    #[cfg(unix)]
    fn usage(&self, dir: &Path) -> io::Result<DiskUsage> {
        let stats = rustix::fs::statvfs(dir)?;
        Ok(DiskUsage {
            total_bytes: stats.f_blocks.saturating_mul(stats.f_frsize),
            available_bytes: stats.f_bavail.saturating_mul(stats.f_frsize),
        })
    }

    #[cfg(windows)]
    fn usage(&self, dir: &Path) -> io::Result<DiskUsage> {
        let stats = rustfs_utils::os::get_info(dir)?;
        Ok(DiskUsage {
            total_bytes: stats.total,
            available_bytes: stats.free,
        })
    }
}

static RESERVATIONS: LazyLock<Mutex<HashMap<u64, Arc<Mutex<u64>>>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn reservation_state(key: u64) -> Arc<Mutex<u64>> {
    let mut reservations = RESERVATIONS.lock();
    if let Some(state) = reservations.get(&key) {
        return Arc::clone(state);
    }
    let state = Arc::new(Mutex::new(0));
    reservations.insert(key, Arc::clone(&state));
    state
}

/// Bytes reserved for segment allocations on one filesystem that are not yet
/// reflected in filesystem usage (in-flight allocations and sparse files).
#[derive(Debug)]
pub(crate) struct AllocationReservation {
    state: Arc<Mutex<u64>>,
    remaining: Mutex<u64>,
}

impl AllocationReservation {
    pub(crate) fn consume(&self, bytes: u64) {
        let mut remaining = self.remaining.lock();
        let released = (*remaining).min(bytes);
        if released == 0 {
            return;
        }
        *remaining -= released;
        release_reserved_bytes(&self.state, released);
    }

    pub(crate) fn release_remaining(&self) {
        let remaining = std::mem::take(&mut *self.remaining.lock());
        if remaining > 0 {
            release_reserved_bytes(&self.state, remaining);
        }
    }
}

impl Drop for AllocationReservation {
    fn drop(&mut self) {
        self.release_remaining();
    }
}

fn release_reserved_bytes(state: &Mutex<u64>, bytes: u64) {
    let mut pending = state.lock();
    *pending = pending.saturating_sub(bytes);
}

#[cfg(unix)]
fn filesystem_key(dir: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(dir).ok().map(|metadata| metadata.dev())
}

#[cfg(windows)]
fn filesystem_key(dir: &Path) -> Option<u64> {
    let dir = dir.to_str()?;
    rustfs_utils::os::get_volume_serial_number(dir).ok().map(u64::from)
}

#[cfg(not(any(unix, windows)))]
fn filesystem_key(_dir: &Path) -> Option<u64> {
    None
}

pub(crate) fn reserve_for_key(
    fs: &dyn FsStats,
    dir: &Path,
    key: u64,
    segment_bytes: u64,
    high: f64,
    force: bool,
) -> io::Result<Option<Arc<AllocationReservation>>> {
    // Hold the filesystem's own mutex across measurement and reservation so a
    // slow statvfs on one filesystem cannot block unrelated ones, while its
    // usage reading stays linearizable with reserve/release on that filesystem.
    let state = reservation_state(key);
    let mut pending = state.lock();
    let usage = fs.usage(dir)?;
    let total = usage.total_bytes.max(1) as f64;
    let used = usage.total_bytes.saturating_sub(usage.available_bytes);
    let projected = used.saturating_add(*pending).saturating_add(segment_bytes);
    if !force && (projected as f64) / total >= high {
        return Ok(None);
    }
    *pending = pending.saturating_add(segment_bytes);
    drop(pending);
    Ok(Some(Arc::new(AllocationReservation {
        state,
        remaining: Mutex::new(segment_bytes),
    })))
}

/// Reserves `segment_bytes` against a filesystem's high watermark across every
/// drive and store sharing that filesystem. Returns `None` when the projected
/// usage would reach `high`, unless `force` allows the reservation.
pub(crate) fn reserve_segment_allocation(
    fs: &dyn FsStats,
    dir: &Path,
    segment_bytes: u64,
    high: f64,
    force: bool,
) -> io::Result<Option<Arc<AllocationReservation>>> {
    let key = filesystem_key(dir).ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "filesystem identity unavailable"))?;
    reserve_for_key(fs, dir, key, segment_bytes, high, force)
}

/// Usage fractions of a drive's filesystem.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Watermarks {
    /// Start evicting at or above this usage.
    pub high: f64,
    /// Evict until usage is below this.
    pub low: f64,
    /// Refuse new entries at or above this usage.
    pub emergency: f64,
}

impl Default for Watermarks {
    fn default() -> Self {
        Self {
            high: 0.80,
            low: 0.70,
            emergency: 0.90,
        }
    }
}

impl Watermarks {
    /// `0 < low < high <= emergency <= 1`.
    pub fn validate(&self) -> Result<(), String> {
        let ordered = 0.0 < self.low && self.low < self.high && self.high <= self.emergency && self.emergency <= 1.0;
        if ordered {
            Ok(())
        } else {
            Err(format!(
                "watermarks must satisfy 0 < low < high <= emergency <= 1, got low {} high {} emergency {}",
                self.low, self.high, self.emergency
            ))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct CapacityPolicy {
    pub watermarks: Watermarks,
    /// Drop segments whose newest entry is older than this, even with space
    /// left. `None` keeps entries until capacity requires dropping them.
    pub max_age_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use std::path::Path;

    #[test]
    fn watermarks_must_be_ordered() {
        assert!(Watermarks::default().validate().is_ok());
        for (low, high, emergency) in [(0.0, 0.8, 0.9), (0.8, 0.7, 0.9), (0.7, 0.95, 0.9), (0.7, 0.8, 1.1)] {
            assert!(Watermarks { high, low, emergency }.validate().is_err(), "{low} {high} {emergency}");
        }
    }

    #[test]
    fn filesystem_usage_reports_the_filesystem_of_a_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let usage = StatvfsFs.usage(dir.path()).expect("query filesystem capacity");
        assert!(usage.total_bytes > 0);
        assert!(usage.available_bytes <= usage.total_bytes);
    }

    #[test]
    fn missing_directory_has_no_capacity_estimate() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(StatvfsFs.usage(&dir.path().join("missing")).is_err());
    }

    fn reserved_bytes(key: u64) -> u64 {
        let state = RESERVATIONS.lock().get(&key).cloned();
        state.map_or(0, |state| *state.lock())
    }

    struct FixedFs(DiskUsage);

    impl FsStats for FixedFs {
        fn usage(&self, _dir: &Path) -> io::Result<DiskUsage> {
            Ok(self.0)
        }
    }

    #[test]
    fn segment_reservations_are_shared_and_released_by_consume_and_drop() {
        let fs = FixedFs(DiskUsage {
            total_bytes: 1_000,
            available_bytes: 900,
        });
        let key = 0x5eed_0001;
        let first = reserve_for_key(&fs, Path::new("unused"), key, 400, 0.7, false)
            .expect("usage")
            .expect("first reservation fits");
        assert!(
            reserve_for_key(&fs, Path::new("unused"), key, 400, 0.7, false)
                .expect("usage")
                .is_none(),
            "a second reservation on the same filesystem must account for the first"
        );
        first.consume(300);
        let third = reserve_for_key(&fs, Path::new("unused"), key, 400, 0.7, false)
            .expect("usage")
            .expect("consumed bytes free the reservation headroom");
        drop(third);
        drop(first);
        assert_eq!(reserved_bytes(key), 0, "reservation drops to zero");
    }

    #[test]
    fn concurrent_segment_reservations_do_not_overshoot_the_high_watermark() {
        let fs = FixedFs(DiskUsage {
            total_bytes: 1_000,
            available_bytes: 900,
        });
        let key = 0x5eed_0002;
        let barrier = std::sync::Barrier::new(4);
        let grants = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..4 {
                let fs = &fs;
                let barrier = &barrier;
                handles.push(scope.spawn(move || {
                    barrier.wait();
                    reserve_for_key(fs, Path::new("unused"), key, 400, 0.7, false).expect("usage")
                }));
            }
            handles
                .into_iter()
                .map(|handle| handle.join().expect("reservation thread joins"))
                .collect::<Vec<_>>()
        });
        assert_eq!(grants.iter().filter(|grant| grant.is_some()).count(), 1);
        for grant in grants.into_iter().flatten() {
            drop(grant);
        }
        assert_eq!(reserved_bytes(key), 0);
    }

    #[test]
    fn forced_reservations_allow_deletes_above_the_high_watermark() {
        let fs = FixedFs(DiskUsage {
            total_bytes: 1_000,
            available_bytes: 900,
        });
        let key = 0x5eed_0003;
        let forced = reserve_for_key(&fs, Path::new("unused"), key, 800, 0.7, true)
            .expect("usage")
            .expect("forced allocation reserves space above the high watermark");
        assert_eq!(reserved_bytes(key), 800);
        drop(forced);
        assert_eq!(reserved_bytes(key), 0);
    }

    #[test]
    fn filesystem_measurements_are_serialized_per_filesystem() {
        struct OverlapDetectingFs {
            active: std::sync::atomic::AtomicUsize,
            overlapped: std::sync::atomic::AtomicBool,
        }

        impl FsStats for OverlapDetectingFs {
            fn usage(&self, _dir: &Path) -> io::Result<DiskUsage> {
                if self.active.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                    self.overlapped.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
                self.active.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                Ok(DiskUsage {
                    total_bytes: 1_000_000,
                    available_bytes: 900_000,
                })
            }
        }

        let fs = OverlapDetectingFs {
            active: std::sync::atomic::AtomicUsize::new(0),
            overlapped: std::sync::atomic::AtomicBool::new(false),
        };
        let key = 0x5eed_0005;
        let barrier = std::sync::Barrier::new(4);
        let grants = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..4 {
                let fs = &fs;
                let barrier = &barrier;
                handles.push(scope.spawn(move || {
                    barrier.wait();
                    reserve_for_key(fs, Path::new("unused"), key, 100, 0.99, false).expect("usage")
                }));
            }
            handles
                .into_iter()
                .map(|handle| handle.join().expect("reservation thread joins"))
                .collect::<Vec<_>>()
        });
        assert!(
            !fs.overlapped.load(std::sync::atomic::Ordering::SeqCst),
            "statvfs and reservation updates must be serialized per filesystem"
        );
        assert_eq!(grants.iter().filter(|grant| grant.is_some()).count(), 4);
        for grant in grants.into_iter().flatten() {
            drop(grant);
        }
        assert_eq!(reserved_bytes(key), 0);
    }

    #[test]
    fn measurement_errors_are_not_reported_as_capacity_refusals() {
        struct FailingFs;
        impl FsStats for FailingFs {
            fn usage(&self, _dir: &Path) -> io::Result<DiskUsage> {
                Err(io::Error::other("statvfs failed"))
            }
        }
        let err = reserve_for_key(&FailingFs, Path::new("unused"), 0x5eed_0004, 400, 0.7, false)
            .expect_err("measurement failure must surface as an I/O error");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(reserved_bytes(0x5eed_0004), 0);
    }
}
