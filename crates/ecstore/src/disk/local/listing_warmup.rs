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

//! One opt-in, non-recursive pass per local disk. A process-wide gate
//! serializes background steps and leaves an idle interval between them.
use super::{GLOBAL_DIR_SUFFIX, LocalDisk, STORAGE_FORMAT_FILE, read_listing_opened};
use crate::bucket::utils::{check_valid_bucket_name_strict, is_meta_bucketname};
use crate::disk::dir_listing_cache::{self, ObjectStamps, ReadTicket, Stamp, ssd};
use crate::disk::disk_store::DiskHealthTracker;
use crate::disk::io_admission::{
    DiskIoAdmission, acquire_wrapper_disk_io_permit, spawn_blocking_with_disk_io_permit, with_background_disk_io,
};
use rustix::fs::{Dir, FileType, Mode, OFlags, ResolveFlags, openat2};
use std::collections::BinaryHeap;
use std::env;
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const CHUNK: usize = 4096;
const MAX_CHUNKS: usize = 512;
static NEXT: Mutex<Option<Instant>> = Mutex::const_new(None);

struct Plan {
    directory: String,
    start: String,
    limit: usize,
    gap: Duration,
}

fn number(key: &str, default: usize, max: usize) -> Option<usize> {
    let n = match env::var_os(key) {
        Some(value) => value.to_str()?.parse().ok()?,
        None => default,
    };
    (1..=max).contains(&n).then_some(n)
}

impl Plan {
    fn configured() -> Option<Self> {
        let directory = env::var("RUSTFS_LIST_METADATA_WARMUP_DIR").ok()?;
        let bucket = directory.split('/').next()?;
        if is_meta_bucketname(bucket)
            || check_valid_bucket_name_strict(bucket).is_err()
            || directory.len() > 1024
            || directory.split('/').any(|s| matches!(s, "" | "." | "..") || s.len() > 255)
        {
            return None;
        }
        let start = env::var_os("RUSTFS_LIST_METADATA_WARMUP_START")
            .unwrap_or_default()
            .into_string()
            .ok()?;
        if start.contains('/') || start.len() > 255 {
            return None;
        }
        let limit = number("RUSTFS_LIST_METADATA_WARMUP_LIMIT", 1000, 10000)?;
        let rate = number("RUSTFS_LIST_METADATA_WARMUP_RATE", 5, 100)?;
        Some(Self {
            directory,
            start,
            limit,
            gap: Duration::from_millis(1000_u64.div_ceil(u64::try_from(rate).ok()?)),
        })
    }
}

pub(in crate::disk) fn start(
    disk: &Arc<LocalDisk>,
    admission: &Arc<DiskIoAdmission>,
    retired: &CancellationToken,
    health: &DiskHealthTracker,
) {
    if env::var_os("RUSTFS_LIST_METADATA_WARMUP_DIR").is_none() {
        return;
    }
    let Some(plan) = Plan::configured() else {
        metrics::counter!("rustfs_listing_metadata_warmup_passes_total","result"=>"invalid").increment(1);
        return;
    };
    if !dir_listing_cache::objects_enabled() || env::var_os("RUSTFS_LIST_METADATA_INDEX_FILE").is_none() {
        return;
    }
    let worker = Worker {
        disk: Arc::downgrade(disk),
        admission: admission.clone(),
        stop: retired.clone(),
        faulty: health.faulty_token(),
        plan: Arc::new(plan),
    };
    tokio::spawn(async move {
        let outcome = tokio::select! {
            biased;
            () = worker.stop.cancelled() => "cancelled",
            () = worker.faulty.cancelled() => "cancelled",
            result = worker.run() => if result.is_some() { "complete" } else { "skipped" },
        };
        metrics::counter!("rustfs_listing_metadata_warmup_passes_total","result"=>outcome).increment(1);
    });
}

struct Worker {
    disk: Weak<LocalDisk>,
    admission: Arc<DiskIoAdmission>,
    stop: CancellationToken,
    faulty: CancellationToken,
    plan: Arc<Plan>,
}

impl Worker {
    async fn step<T: Send + 'static>(&self, op: impl FnOnce(&LocalDisk, &Plan) -> Option<T> + Send + 'static) -> Option<T> {
        // Only warmers take NEXT. Acquire background admission second, after
        // sleeping. Keep both guards on the blocking worker through cancellation.
        let mut next = NEXT.lock().await;
        if let Some(deadline) = *next {
            tokio::time::sleep_until(deadline).await;
        }
        let permit = with_background_disk_io(self.stop.clone(), acquire_wrapper_disk_io_permit(&self.admission))
            .await
            .ok()?;
        let disk = self.disk.upgrade()?;
        let plan = self.plan.clone();
        let stop = self.stop.clone();
        let faulty = self.faulty.clone();
        spawn_blocking_with_disk_io_permit(permit, move || {
            if stop.is_cancelled() || faulty.is_cancelled() {
                return None;
            }
            let result = op(&disk, &plan);
            *next = Some(Instant::now() + plan.gap);
            result
        })
        .await
        .ok()?
    }

    async fn run(&self) -> Option<()> {
        let disk = self.disk.upgrade()?;
        disk.wait_for_startup_cleanup().await;
        drop(disk);
        let mut dir = self
            .step(|disk, plan| {
                if !ssd::enabled() {
                    return None;
                }
                let path = disk.io_root().join(&plan.directory);
                let fd = disk.publication_root.open_directory(&path).ok()?;
                if !dir_listing_cache::stamps_trusted_on(&fd, &path) {
                    return None;
                }
                Dir::new(fd).ok()
            })
            .await?;
        // Directory iteration order is arbitrary. Keep only the requested
        // window in listing order, including encoded directory markers.
        let mut names = BinaryHeap::new();
        for _ in 0..MAX_CHUNKS {
            let done;
            (dir, names, done) = self
                .step(move |_, plan| {
                    for _ in 0..CHUNK {
                        let Some(entry) = dir.next() else { return Some((dir, names, true)) };
                        let entry = entry.ok()?;
                        if entry.file_type() != FileType::Directory {
                            continue;
                        }
                        let Ok(raw) = entry.file_name().to_str() else { continue };
                        if matches!(raw, "." | "..") {
                            continue;
                        }
                        let name = if let Some(base) = raw.strip_suffix(GLOBAL_DIR_SUFFIX) {
                            format!("{base}/")
                        } else {
                            raw.to_owned()
                        };
                        if name >= plan.start && (names.len() < plan.limit || names.peek().is_some_and(|last| &name < last)) {
                            names.push(name);
                            if names.len() > plan.limit {
                                names.pop();
                            }
                        }
                    }
                    Some((dir, names, false))
                })
                .await?;
            if done {
                for name in names.into_sorted_vec() {
                    self.step(move |disk, plan| {
                        let raw = if let Some(base) = name.strip_suffix('/') {
                            format!("{base}{GLOBAL_DIR_SUFFIX}")
                        } else {
                            name
                        };
                        let path = disk.io_root().join(&plan.directory).join(raw);
                        let _ = warm_one(disk, &path);
                        Some(())
                    })
                    .await?;
                }
                return Some(());
            }
        }
        None
    }
}

fn warm_one(disk: &LocalDisk, dir: &Path) -> Option<()> {
    let root = &disk.publication_root;
    let ticket = ReadTicket::start(dir_listing_cache::directory_slot(dir)?);
    let parent = root.open_directory(dir).ok()?;
    let stamps = ObjectStamps {
        dir: Stamp::at(&parent, Path::new(".")).ok()?,
        meta: Stamp::at(&parent, Path::new(STORAGE_FORMAT_FILE)).ok()?,
    };
    let file = File::from(
        openat2(
            &parent,
            STORAGE_FORMAT_FILE,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOCTTY | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
        )
        .ok()?,
    );
    ssd::warm(dir, &file, ticket, stamps, || {
        let _ = rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::Random);
        read_listing_opened(&file, true).ok().map(|(bytes, _)| bytes)
    });
    Some(())
}
