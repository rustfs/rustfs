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

//! Local work only. Concurrent worker totals can exceed the disk batch's
//! wall time. Barrier time is part of worker execution, not an extra phase.

use super::{DiskAPI, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_DISK_LOCAL, LocalDisk};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

const TARGET: &str = "rustfs_ecstore::delete_disk_timing";
const EVENT_DELETE_DISK_TIMING: &str = "delete_disk_timing";

#[derive(Default)]
struct Totals {
    jobs: usize,
    queue: Duration,
    max_queue: Duration,
    execution: Duration,
    file_sync: Duration,
    dir_sync: Duration,
    log_wait: Duration,
    barriers: usize,
    failed_barriers: usize,
}

tokio::task_local! {
    static BATCH: Arc<Mutex<Totals>>;
}

impl LocalDisk {
    pub(in crate::disk) async fn observe_delete_batch<F: Future>(
        &self,
        stage: &'static str,
        groups: usize,
        work: F,
    ) -> F::Output {
        if !tracing::enabled!(target: TARGET, tracing::Level::TRACE) {
            return work.await;
        }
        let totals = Arc::<Mutex<Totals>>::default();
        let start = Instant::now();
        let result = BATCH.scope(Arc::clone(&totals), work).await;
        let elapsed = start.elapsed();
        let location = self.get_disk_location();
        let micros = |time: Duration| u64::try_from(time.as_micros()).unwrap_or(u64::MAX);
        let t = std::mem::take(&mut *totals.lock());
        tracing::trace!(
            target: TARGET,
            event = EVENT_DELETE_DISK_TIMING,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
            state = "completed",
            stage,
            pool_index = location.pool_idx,
            set_index = location.set_idx,
            disk_index = location.disk_idx,
            groups,
            jobs = t.jobs,
            elapsed_us = micros(elapsed),
            queue_sum_us = micros(t.queue),
            queue_max_us = micros(t.max_queue),
            execution_sum_us = micros(t.execution),
            file_sync_sum_us = micros(t.file_sync),
            dir_sync_sum_us = micros(t.dir_sync),
            log_wait_sum_us = micros(t.log_wait),
            barriers = t.barriers,
            failed_barriers = t.failed_barriers,
            "Local delete batch timing"
        );
        result
    }
}

// Carry the batch across the blocking handoff without any lock held over I/O.
pub(super) struct Queued(Option<(Arc<Mutex<Totals>>, Instant)>);

impl Queued {
    pub(super) fn capture() -> Self {
        Self(BATCH.try_with(|batch| (Arc::clone(batch), Instant::now())).ok())
    }

    pub(super) fn start(self) -> Worker {
        Worker(self.0.map(|(batch, queued)| {
            let start = Instant::now();
            let wait = start.duration_since(queued);
            {
                let mut t = batch.lock();
                t.jobs += 1;
                t.queue += wait;
                t.max_queue = t.max_queue.max(wait);
            }
            (batch, start)
        }))
    }
}

#[derive(Default)]
pub(super) struct Worker(Option<(Arc<Mutex<Totals>>, Instant)>);

pub(super) enum Barrier {
    File,
    Directory,
    Log,
}

impl Worker {
    pub(super) fn sync_dir(&self, dir: &std::path::Path, opened: Option<&std::fs::File>) -> std::io::Result<()> {
        self.barrier(Barrier::Directory, || super::os::fsync_directory_handle_std(dir, opened))
    }

    pub(super) fn barrier<T>(&self, kind: Barrier, work: impl FnOnce() -> std::io::Result<T>) -> std::io::Result<T> {
        let Some((batch, _)) = &self.0 else {
            return work();
        };
        let start = Instant::now();
        let result = work();
        let elapsed = start.elapsed();
        let mut t = batch.lock();
        t.barriers += 1;
        t.failed_barriers += usize::from(result.is_err());
        match kind {
            Barrier::File => t.file_sync += elapsed,
            Barrier::Directory => t.dir_sync += elapsed,
            Barrier::Log => t.log_wait += elapsed,
        }
        result
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some((batch, start)) = &self.0 {
            let elapsed = start.elapsed();
            batch.lock().execution += elapsed;
        }
    }
}
