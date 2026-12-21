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

#[cfg(test)]
use crate::disk::DiskIoClass;
use crate::disk::disk_store::{get_drive_walkdir_peek_timeout, get_drive_walkdir_stall_timeout};
use crate::disk::error::DiskError;
use crate::disk::{self, DiskAPI, DiskStore, WalkDirOptions, current_disk_io_context, with_optional_disk_io_context};
use futures::future::join_all;
use metrics::counter;
use rustfs_filemeta::{MetaCacheEntries, MetaCacheEntry, MetacacheReader, is_io_eof};
use std::{
    collections::{HashSet, VecDeque},
    future::Future,
    io::ErrorKind,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Mutex as TokioMutex;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, warn};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_METACACHE: &str = "metacache";
const EVENT_METACACHE_LISTING: &str = "metacache_listing";

pub type AgreedFn = Box<dyn Fn(MetaCacheEntry) -> Pin<Box<dyn Future<Output = Result<(), DiskError>> + Send>> + Send + 'static>;
pub type PartialFn =
    Box<dyn Fn(MetaCacheEntries, &[Option<DiskError>]) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + 'static>;
type FinishedFn = Box<dyn Fn(&[Option<DiskError>]) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + 'static>;
pub(crate) type DirectoryWalkProgress = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct FallbackClaimTracker {
    claimed: Arc<TokioMutex<HashSet<String>>>,
}

impl FallbackClaimTracker {
    pub(crate) async fn claim_disk(&self, disk: &DiskStore) {
        self.claimed.lock().await.insert(disk.endpoint().to_string());
    }

    #[cfg(test)]
    pub(crate) async fn claimed_keys(&self) -> HashSet<String> {
        self.claimed.lock().await.clone()
    }

    #[cfg(test)]
    pub(crate) async fn claim_test_fallback(&self) {
        let mut claimed = self.claimed.lock().await;
        let key = format!("test-fallback-{}", claimed.len());
        claimed.insert(key);
    }

    #[cfg(test)]
    pub(crate) async fn contains_key(&self, key: &str) -> bool {
        self.claimed.lock().await.contains(key)
    }
}

#[derive(Debug)]
enum PeekOutcome {
    Ready(Option<MetaCacheEntry>),
    Error(rustfs_filemeta::Error),
    TimedOut,
    Cancelled,
}

async fn peek_with_timeout<R: AsyncRead + Unpin>(
    cancel: &CancellationToken,
    reader: &mut MetacacheReader<R>,
    timeout_duration: Duration,
) -> PeekOutcome {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => PeekOutcome::Cancelled,
        result = timeout(timeout_duration, reader.peek()) => match result {
            Ok(Ok(entry)) => PeekOutcome::Ready(entry),
            Ok(Err(err)) => PeekOutcome::Error(err),
            Err(_) => PeekOutcome::TimedOut,
        },
    }
}

async fn peek_with_scan_progress<R: AsyncRead + Unpin>(
    cancel: &CancellationToken,
    reader: &mut MetacacheReader<R>,
    peek_timeout: Duration,
    progress: &mut tokio::sync::watch::Receiver<()>,
) -> PeekOutcome {
    // Discard progress preceding this head read. Keep the same peek future
    // across updates: dropping it can discard a partially decoded stream row.
    progress.borrow_and_update();
    let peek = reader.peek();
    tokio::pin!(peek);
    let deadline = tokio::time::sleep(peek_timeout);
    tokio::pin!(deadline);
    let mut progress_open = true;
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return PeekOutcome::Cancelled,
            result = &mut peek => return match result {
                Ok(entry) => PeekOutcome::Ready(entry),
                Err(err) => PeekOutcome::Error(err),
            },
            update = progress.changed(), if progress_open => {
                if update.is_ok() {
                    deadline.as_mut().reset(Instant::now() + peek_timeout);
                } else {
                    progress_open = false;
                }
            },
            _ = &mut deadline => return PeekOutcome::TimedOut,
        }
    }
}

async fn peek_past_directory_progress<R: AsyncRead + Unpin>(
    cancel: &CancellationToken,
    reader: &mut MetacacheReader<R>,
    peek_timeout: Duration,
    last_dir: &mut String,
    report: &DirectoryWalkProgress,
) -> PeekOutcome {
    let mut last_advance = Instant::now();
    loop {
        let remaining = peek_timeout.saturating_sub(last_advance.elapsed());
        let outcome = peek_with_timeout(cancel, reader, remaining).await;
        let PeekOutcome::Ready(Some(entry)) = &outcome else {
            return outcome;
        };
        if !entry.name.is_empty() {
            return outcome;
        }

        let Ok(directory) = std::str::from_utf8(&entry.metadata) else {
            return PeekOutcome::Error(rustfs_filemeta::Error::FileCorrupt);
        };
        if directory.strip_suffix('/').is_none_or(|path| {
            path.split('/')
                .any(|component| matches!(component, "" | "." | "..") || component.as_bytes().contains(&0))
        }) {
            return PeekOutcome::Error(rustfs_filemeta::Error::FileCorrupt);
        }
        // Directory reads advance in depth-first key order. Remember only the
        // highest reported position for this disk, including across peek calls.
        if directory > last_dir.as_str() {
            last_dir.clear();
            last_dir.push_str(directory);
            report();
            last_advance = Instant::now();
        } else if last_advance.elapsed() >= peek_timeout {
            return PeekOutcome::TimedOut;
        }
    }
}

fn is_missing_path_error(err: &DiskError) -> bool {
    matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
}

fn is_tolerated_producer_completion_error(err: &DiskError) -> bool {
    matches!(err, DiskError::DiskOngoingReq)
        || err.is_metacache_output_stream_closed()
        || err.contains_io_error_kind(ErrorKind::BrokenPipe)
}

async fn take_fallback_candidate<T>(fallback_items: &Arc<TokioMutex<VecDeque<T>>>) -> Option<T> {
    fallback_items.lock().await.pop_front()
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn classify_listing_quorum_failure(errors: &[DiskError]) -> DiskError {
    if errors.contains(&DiskError::Timeout) {
        return DiskError::Timeout;
    }
    if let Some(first) = errors.first()
        && !matches!(first, DiskError::Io(_))
        && errors.iter().all(|err| err == first)
    {
        return first.clone();
    }
    DiskError::ErasureReadQuorum
}

/// Returns true when a metacache listing missed quorum purely because the
/// volume or path is absent on a quorum of drives, i.e. every recorded failure
/// is [`DiskError::VolumeNotFound`] or [`DiskError::FileNotFound`].
///
/// This is a benign, expected outcome: the caller is handed
/// `VolumeNotFound`/`FileNotFound` and decides how to react. The most common
/// trigger is a startup race where the system bucket has not yet been created
/// on every drive when an early reader (e.g. the IAM config loader) lists it.
/// It must be distinguished from a listing that failed for a real reason (I/O,
/// timeout, corruption) so the former is not surfaced at `error`. See
/// rustfs/rustfs#5076.
fn is_benign_not_found_listing_failure(errors: &[DiskError]) -> bool {
    !errors.is_empty()
        && errors
            .iter()
            .all(|err| matches!(err, DiskError::VolumeNotFound | DiskError::FileNotFound))
}

struct PublishedBytesWriter<W> {
    inner: W,
    published: bool,
}

impl<W> PublishedBytesWriter<W> {
    fn new(inner: W) -> Self {
        Self { inner, published: false }
    }

    fn has_published(&self) -> bool {
        self.published
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for PublishedBytesWriter<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                if written != 0 && !self.published {
                    self.published = true;
                }
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) enum TestReaderBehavior {
    Eof,
    Entries(Vec<MetaCacheEntry>),
    Stall,
    StallWithSignals {
        entered: Arc<tokio::sync::Notify>,
        stopped: Arc<tokio::sync::Notify>,
    },
    IgnoreCancel,
    /// Entries followed by a terminator trailer saying the producer stopped at its limit.
    LimitReached(Vec<MetaCacheEntry>),
    ProducerError(DiskError),
    PrimaryErrorThenFallback(DiskError),
    PartialThenTimeout(Vec<MetaCacheEntry>),
    DelayedEntries {
        delay: Duration,
        entries: Vec<MetaCacheEntry>,
    },
}

#[cfg(test)]
struct NotifyOnDrop(Arc<tokio::sync::Notify>);

#[cfg(test)]
impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[derive(Default)]
pub struct ListPathRawOptions {
    /// Retain native listing admission through producer cancellation/draining.
    pub read_budget: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    pub disks: Vec<Option<DiskStore>>,
    pub fallback_disks: Vec<Option<DiskStore>>,
    pub bucket: String,
    pub path: String,
    pub recursive: bool,
    pub incl_deleted: bool,
    pub skip_hidden_prefix_check: bool,
    pub hidden_entry_budget: usize,
    pub pending_prefix: Option<String>,
    pub filter_prefix: Option<String>,
    pub identifier_tree_leaf: Option<String>,
    pub forward_to: Option<String>,
    pub min_disks: usize,
    /// Deliver every replica to the partial callback, including matching headers.
    pub preserve_replica_metadata: bool,
    pub report_not_found: bool,
    pub per_disk_limit: i32,
    pub skip_walkdir_total_timeout: bool,
    pub walkdir_timeout: Option<Duration>,
    pub walkdir_stall_timeout: Option<Duration>,
    pub agreed: Option<AgreedFn>,
    pub partial: Option<PartialFn>,
    pub finished: Option<FinishedFn>,
    #[cfg(test)]
    pub(crate) test_reader_behaviors: Vec<TestReaderBehavior>,
    #[cfg(test)]
    pub(crate) test_fallback_reader_behaviors: Vec<TestReaderBehavior>,
    #[cfg(test)]
    pub(crate) peek_timeout: Option<Duration>,
    #[cfg(test)]
    pub(crate) test_disk_io_context_observed: Option<Arc<std::sync::atomic::AtomicBool>>,
    // pub agreed: Option<Arc<dyn Fn(MetaCacheEntry) + Send + Sync>>,
    // pub partial: Option<Arc<dyn Fn(MetaCacheEntries, &[Option<Error>]) + Send + Sync>>,
    // pub finished: Option<Arc<dyn Fn(&[Option<Error>]) + Send + Sync>>,
}

impl Clone for ListPathRawOptions {
    fn clone(&self) -> Self {
        Self {
            read_budget: self.read_budget.clone(),
            disks: self.disks.clone(),
            fallback_disks: self.fallback_disks.clone(),
            bucket: self.bucket.clone(),
            path: self.path.clone(),
            recursive: self.recursive,
            incl_deleted: self.incl_deleted,
            skip_hidden_prefix_check: self.skip_hidden_prefix_check,
            hidden_entry_budget: self.hidden_entry_budget,
            pending_prefix: self.pending_prefix.clone(),
            filter_prefix: self.filter_prefix.clone(),
            identifier_tree_leaf: self.identifier_tree_leaf.clone(),
            forward_to: self.forward_to.clone(),
            min_disks: self.min_disks,
            preserve_replica_metadata: self.preserve_replica_metadata,
            report_not_found: self.report_not_found,
            per_disk_limit: self.per_disk_limit,
            skip_walkdir_total_timeout: self.skip_walkdir_total_timeout,
            walkdir_timeout: self.walkdir_timeout,
            walkdir_stall_timeout: self.walkdir_stall_timeout,
            #[cfg(test)]
            test_reader_behaviors: self.test_reader_behaviors.clone(),
            #[cfg(test)]
            test_fallback_reader_behaviors: self.test_fallback_reader_behaviors.clone(),
            #[cfg(test)]
            peek_timeout: self.peek_timeout,
            #[cfg(test)]
            test_disk_io_context_observed: self.test_disk_io_context_observed.clone(),
            ..Default::default()
        }
    }
}

fn walk_dir_options(opts: &ListPathRawOptions) -> WalkDirOptions {
    WalkDirOptions {
        bucket: opts.bucket.clone(),
        base_dir: opts.path.clone(),
        recursive: opts.recursive,
        incl_deleted: opts.incl_deleted,
        skip_hidden_prefix_check: opts.skip_hidden_prefix_check,
        hidden_entry_budget: opts.hidden_entry_budget,
        pending_prefix: opts.pending_prefix.clone(),
        report_notfound: opts.report_not_found,
        filter_prefix: opts.filter_prefix.clone(),
        identifier_tree_leaf: opts.identifier_tree_leaf.clone(),
        forward_to: opts.forward_to.clone(),
        limit: opts.per_disk_limit,
        skip_total_timeout: opts.skip_walkdir_total_timeout,
        timeout_ms: opts.walkdir_timeout.map(duration_millis),
        stall_timeout_ms: opts.walkdir_stall_timeout.map(duration_millis),
        ..Default::default()
    }
}

/// How a merged raw listing stream ended.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListPathRawOutcome {
    /// At least one producer stopped at its per-disk limit instead of at the
    /// end of its namespace, so the closed stream is not proof of exhaustion.
    /// Carried in-band by the metacache stream trailer, so remote producers
    /// report it as well.
    pub limit_reached: bool,
    /// Inclusive sorted boundary proved by every reader before a bounded stop.
    pub scan_cut: Option<String>,
}

pub async fn list_path_raw(rx: CancellationToken, opts: ListPathRawOptions) -> disk::error::Result<()> {
    let rx = rx.child_token();
    let _cancel_guard = rx.clone().drop_guard();
    list_path_raw_inner(rx, opts, None, None).await.map(|_| ())
}

/// Like [`list_path_raw`], but reports how the merged stream ended.
pub(crate) async fn list_path_raw_with_outcome(
    rx: CancellationToken,
    opts: ListPathRawOptions,
) -> disk::error::Result<ListPathRawOutcome> {
    let rx = rx.child_token();
    let _cancel_guard = rx.clone().drop_guard();
    list_path_raw_inner(rx, opts, None, None).await
}

pub(crate) async fn list_path_raw_with_claim_tracker(
    rx: CancellationToken,
    opts: ListPathRawOptions,
    claim_tracker: FallbackClaimTracker,
    directory_progress: Option<DirectoryWalkProgress>,
) -> disk::error::Result<ListPathRawOutcome> {
    let rx = rx.child_token();
    let _cancel_guard = rx.clone().drop_guard();
    list_path_raw_inner(rx, opts, Some(claim_tracker), directory_progress).await
}

async fn list_path_raw_inner(
    rx: CancellationToken,
    opts: ListPathRawOptions,
    fallback_claim_tracker: Option<FallbackClaimTracker>,
    directory_progress: Option<DirectoryWalkProgress>,
) -> disk::error::Result<ListPathRawOutcome> {
    if opts.disks.is_empty() {
        return Err(DiskError::ErasureReadQuorum);
    }
    if opts.min_disks > opts.disks.len() {
        return Err(DiskError::ErasureReadQuorum);
    }

    let log_bucket = opts.bucket.clone();
    let log_path = opts.path.clone();

    let mut jobs = JoinSet::new();
    let disk_io_context = current_disk_io_context();
    let mut readers = Vec::with_capacity(opts.disks.len());
    let mut scan_progress = Vec::with_capacity(opts.disks.len());
    let fds = Arc::new(TokioMutex::new(opts.fallback_disks.iter().flatten().cloned().collect::<VecDeque<_>>()));
    #[cfg(test)]
    let test_fallbacks = Arc::new(TokioMutex::new(
        opts.test_fallback_reader_behaviors.iter().cloned().collect::<VecDeque<_>>(),
    ));
    let max_disk_failures = opts.disks.len().saturating_sub(opts.min_disks);
    let producer_errs: Arc<[OnceLock<DiskError>]> = (0..opts.disks.len()).map(|_| OnceLock::new()).collect::<Vec<_>>().into();

    let cancel_rx = CancellationToken::new();
    let walk_options = Arc::new(WalkDirOptions {
        report_directory_progress: directory_progress.is_some(),
        ..walk_dir_options(&opts)
    });

    for (disk_idx, disk) in opts.disks.iter().enumerate() {
        let opdisk = disk.clone();
        let (progress_tx, progress_rx) = tokio::sync::watch::channel(());
        scan_progress.push(progress_rx);
        let walk_options = Arc::new(WalkDirOptions {
            local_walk_progress: Some(progress_tx),
            ..(*walk_options).clone()
        });
        #[cfg(test)]
        let test_reader_behavior = opts.test_reader_behaviors.get(disk_idx).cloned();
        #[cfg(test)]
        let test_disk_io_context_observed = opts.test_disk_io_context_observed.clone();
        let fallback_claim_tracker = fallback_claim_tracker.clone();
        let fds_clone = fds.clone();
        #[cfg(test)]
        let test_fallbacks_clone = test_fallbacks.clone();
        let cancel_rx_clone = cancel_rx.clone();
        let producer_errs_clone = producer_errs.clone();
        let disk_io_context_clone = disk_io_context.clone();
        let (rd, wr) = tokio::io::duplex(64 * 1024);
        readers.push(MetacacheReader::new(rd));
        let read_budget = opts.read_budget.clone();
        let producer = with_optional_disk_io_context(disk_io_context_clone, async move {
            let _read_budget = read_budget;
            let mut wr = PublishedBytesWriter::new(wr);
            #[cfg(test)]
            if let Some(observer) = &test_disk_io_context_observed {
                observer.store(
                    crate::disk::current_disk_io_context().is_some_and(|context| context.class == DiskIoClass::Background),
                    std::sync::atomic::Ordering::Release,
                );
            }
            #[cfg(test)]
            let test_primary_error = if let Some(behavior) = test_reader_behavior {
                match behavior {
                    TestReaderBehavior::Eof => return Ok(()),
                    TestReaderBehavior::Entries(entries) => {
                        let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                        out.write(&entries).await.expect("test entries should be written");
                        out.close().await.expect("test entries should close");
                        return Ok(());
                    }
                    TestReaderBehavior::LimitReached(entries) => {
                        let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                        out.write(&entries).await.expect("test entries should be written");
                        out.close_with_limit_reached(true)
                            .await
                            .expect("test entries should close at the limit");
                        return Ok(());
                    }
                    TestReaderBehavior::Stall => {
                        let _held_writer = wr;
                        cancel_rx_clone.cancelled().await;
                        return Ok(());
                    }
                    TestReaderBehavior::StallWithSignals { entered, stopped } => {
                        let _drop_signal = NotifyOnDrop(stopped);
                        entered.notify_one();
                        let _held_writer = &mut wr;
                        std::future::pending::<Option<DiskError>>().await
                    }
                    TestReaderBehavior::IgnoreCancel => {
                        let _held_writer = wr;
                        std::future::pending::<()>().await;
                        return Ok(());
                    }
                    TestReaderBehavior::ProducerError(err) => {
                        record_producer_error(&producer_errs_clone, disk_idx, &err);
                        return Err(err);
                    }
                    TestReaderBehavior::PrimaryErrorThenFallback(err) => Some(err),
                    TestReaderBehavior::PartialThenTimeout(entries) => {
                        let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                        let err = DiskError::Timeout;
                        let _ = out.write(&entries).await;
                        drop(out);
                        Some(err)
                    }
                    TestReaderBehavior::DelayedEntries { delay, entries } => {
                        tokio::time::sleep(delay).await;
                        let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                        out.write(&entries).await.expect("delayed test entries should be written");
                        out.close().await.expect("delayed test entries should close");
                        return Ok(());
                    }
                }
            } else {
                None
            };

            let mut need_fallback = false;
            let mut last_err = None;
            #[cfg(test)]
            if let Some(err) = test_primary_error {
                if wr.has_published() {
                    record_producer_error(&producer_errs_clone, disk_idx, &err);
                    return Err(err);
                }
                last_err = Some(err);
                need_fallback = true;
            }

            if !need_fallback && let Some(disk) = opdisk {
                let primary_walk_started = std::time::Instant::now();
                match disk.walk_dir((*walk_options).clone(), &mut wr).await {
                    Ok(_res) => {
                        rustfs_io_metrics::record_stage_duration(
                            "metacache_walk_dir_primary",
                            primary_walk_started.elapsed().as_secs_f64() * 1000.0,
                        );
                    }
                    Err(err) => {
                        if err.is_metacache_output_stream_closed() {
                            rustfs_io_metrics::record_stage_duration(
                                "metacache_walk_dir_primary",
                                primary_walk_started.elapsed().as_secs_f64() * 1000.0,
                            );
                            return Ok(());
                        }
                        rustfs_io_metrics::record_stage_duration(
                            "metacache_walk_dir_primary_failed",
                            primary_walk_started.elapsed().as_secs_f64() * 1000.0,
                        );
                        if is_missing_path_error(&err) {
                            debug!(
                                event = EVENT_METACACHE_LISTING,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_METACACHE,
                                bucket = %walk_options.bucket,
                                path = %walk_options.base_dir,
                                disk_index = disk_idx,
                                state = "walk_dir_missing_path",
                                error = ?err,
                                "Metacache walk_dir missing path skipped"
                            );
                        } else {
                            warn!(
                                event = EVENT_METACACHE_LISTING,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_METACACHE,
                                bucket = %walk_options.bucket,
                                path = %walk_options.base_dir,
                                disk_index = disk_idx,
                                state = "walk_dir_failed",
                                error = ?err,
                                "Metacache walk_dir failed"
                            );
                        }
                        if wr.has_published() {
                            record_producer_error(&producer_errs_clone, disk_idx, &err);
                            return Err(err);
                        }
                        last_err = Some(err);
                        need_fallback = true;
                    }
                }
            } else if !need_fallback {
                last_err = Some(DiskError::DiskNotFound);
                need_fallback = true;
            }

            if cancel_rx_clone.is_cancelled() {
                // warn!("list_path_raw: cancel_rx_clone.is_cancelled()");
                return Ok(());
            }

            while need_fallback {
                #[cfg(test)]
                if let Some(behavior) = take_fallback_candidate(&test_fallbacks_clone).await {
                    if let Some(claim_tracker) = fallback_claim_tracker.as_ref() {
                        claim_tracker.claim_test_fallback().await;
                    }
                    match behavior {
                        TestReaderBehavior::Eof => {
                            need_fallback = false;
                            last_err = None;
                            continue;
                        }
                        TestReaderBehavior::Entries(entries) => {
                            let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                            out.write(&entries).await.expect("test fallback entries should be written");
                            out.close().await.expect("test fallback entries should close");
                            need_fallback = false;
                            last_err = None;
                            continue;
                        }
                        TestReaderBehavior::LimitReached(entries) => {
                            let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                            out.write(&entries).await.expect("test fallback entries should be written");
                            out.close_with_limit_reached(true)
                                .await
                                .expect("test fallback entries should close at the limit");
                            need_fallback = false;
                            last_err = None;
                            continue;
                        }
                        TestReaderBehavior::ProducerError(err) | TestReaderBehavior::PrimaryErrorThenFallback(err) => {
                            last_err = Some(err);
                            continue;
                        }
                        TestReaderBehavior::Stall
                        | TestReaderBehavior::StallWithSignals { .. }
                        | TestReaderBehavior::IgnoreCancel => {
                            last_err = Some(DiskError::Timeout);
                            continue;
                        }
                        TestReaderBehavior::PartialThenTimeout(entries) => {
                            let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                            let err = DiskError::Timeout;
                            let _ = out.write(&entries).await;
                            drop(out);
                            record_producer_error(&producer_errs_clone, disk_idx, &err);
                            return Err(err);
                        }
                        TestReaderBehavior::DelayedEntries { delay, entries } => {
                            tokio::time::sleep(delay).await;
                            let mut out = rustfs_filemeta::MetacacheWriter::new(&mut wr);
                            out.write(&entries)
                                .await
                                .expect("delayed test fallback entries should be written");
                            out.close().await.expect("delayed test fallback entries should close");
                            need_fallback = false;
                            last_err = None;
                            continue;
                        }
                    }
                }

                let mut disk_op = None;
                while let Some(disk) = take_fallback_candidate(&fds_clone).await {
                    if disk.is_online().await {
                        disk_op = Some(disk);
                        break;
                    }
                }

                let Some(disk) = disk_op else {
                    let err = last_err.unwrap_or(DiskError::DiskNotFound);
                    if is_missing_path_error(&err) {
                        debug!(
                            event = EVENT_METACACHE_LISTING,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_METACACHE,
                            bucket = %walk_options.bucket,
                            path = %walk_options.base_dir,
                            disk_index = disk_idx,
                            state = "fallback_disk_missing_for_path",
                            error = ?err,
                            "Metacache fallback disk unavailable for missing path"
                        );
                    } else {
                        warn!(
                            event = EVENT_METACACHE_LISTING,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_METACACHE,
                            bucket = %walk_options.bucket,
                            path = %walk_options.base_dir,
                            disk_index = disk_idx,
                            state = "fallback_disk_missing",
                            error = ?err,
                            "Metacache fallback disk missing"
                        );
                    }
                    record_producer_error(&producer_errs_clone, disk_idx, &err);
                    return Err(err);
                };
                if let Some(claim_tracker) = fallback_claim_tracker.as_ref() {
                    claim_tracker.claim_disk(&disk).await;
                }

                let fallback_walk_started = std::time::Instant::now();
                match disk.as_ref().walk_dir((*walk_options).clone(), &mut wr).await {
                    Ok(_r) => {
                        rustfs_io_metrics::record_stage_duration(
                            "metacache_walk_dir_fallback",
                            fallback_walk_started.elapsed().as_secs_f64() * 1000.0,
                        );
                        need_fallback = false;
                        last_err = None;
                    }
                    Err(err) => {
                        if err.is_metacache_output_stream_closed() {
                            rustfs_io_metrics::record_stage_duration(
                                "metacache_walk_dir_fallback",
                                fallback_walk_started.elapsed().as_secs_f64() * 1000.0,
                            );
                            return Ok(());
                        }
                        rustfs_io_metrics::record_stage_duration(
                            "metacache_walk_dir_fallback_failed",
                            fallback_walk_started.elapsed().as_secs_f64() * 1000.0,
                        );
                        if is_missing_path_error(&err) {
                            debug!(
                                event = EVENT_METACACHE_LISTING,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_METACACHE,
                                bucket = %walk_options.bucket,
                                path = %walk_options.base_dir,
                                disk_index = disk_idx,
                                state = "fallback_walk_dir_missing_path",
                                error = ?err,
                                "Metacache fallback walk_dir missing path skipped"
                            );
                        } else {
                            error!(
                                event = EVENT_METACACHE_LISTING,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_METACACHE,
                                bucket = %walk_options.bucket,
                                path = %walk_options.base_dir,
                                disk_index = disk_idx,
                                state = "fallback_walk_dir_failed",
                                error = ?err,
                                "Metacache fallback walk_dir failed"
                            );
                        }
                        if wr.has_published() {
                            record_producer_error(&producer_errs_clone, disk_idx, &err);
                            return Err(err);
                        }
                        last_err = Some(err);
                    }
                }
            }

            if need_fallback {
                return Err(last_err.unwrap_or(DiskError::DiskNotFound));
            }

            // warn!("list_path_raw: while need_fallback done");
            Ok(())
        });
        jobs.spawn(producer.in_current_span());
    }

    let revjob_rx = rx.clone();
    let mut revjobs = JoinSet::new();
    let merge = async move {
        // Consumer-side peek timeout, and a caveat worth understanding
        // (rustfs/backlog#1217).
        //
        // This budget must not be stricter than the producer-side walk stall
        // budget. The two measure different things:
        //   * producer stall: bounds a single drive READ inside the walk (see
        //     `with_walk_stall_deadline` in `disk/local.rs`);
        //   * this consumer peek: bounds the interval between two ADJACENT
        //     entries arriving from a drive's reader (`peek_with_timeout`).
        //
        // A dense local directory can take many successful read batches before
        // publishing its first entry. Actual scan progress renews this budget;
        // silent readers still time out, and producer stall/total bounds remain.
        let producer_stall_timeout = opts.walkdir_stall_timeout.unwrap_or_else(get_drive_walkdir_stall_timeout);
        let configured_peek_timeout = get_drive_walkdir_peek_timeout().max(producer_stall_timeout);
        #[cfg(not(test))]
        let peek_timeout = configured_peek_timeout;
        #[cfg(test)]
        let peek_timeout = opts.peek_timeout.unwrap_or(configured_peek_timeout);
        let mut errs: Vec<Option<DiskError>> = Vec::with_capacity(readers.len());
        for _ in 0..readers.len() {
            errs.push(None);
        }
        let mut pending_entries: Vec<Option<MetaCacheEntry>> = vec![None; readers.len()];
        let directory_progress = directory_progress.as_ref();
        let mut directory_cursors = if directory_progress.is_some() {
            vec![String::new(); readers.len()]
        } else {
            Vec::new()
        };
        let mut peek_outcomes: Vec<Option<PeekOutcome>> = std::iter::repeat_with(|| None).take(readers.len()).collect();
        // Sticky across rounds: once any reader's trailer says its producer
        // stopped at the per-disk limit, the merged stream may hide more keys.
        let mut limit_reached = false;
        let mut scan_cut = None;
        let mut last_scanned_key: Option<String> = None;

        loop {
            let mut current = MetaCacheEntry::default();
            let mut current_idx: Option<usize> = None;

            // warn!(
            //     "list_path_raw: loop start, bucket: {}, path: {}, current: {:?}",
            //     opts.bucket, opts.path, &current.name
            // );

            if revjob_rx.is_cancelled() {
                return Ok(ListPathRawOutcome { limit_reached, scan_cut });
            }

            let mut top_entries: Vec<Option<MetaCacheEntry>> = vec![None; readers.len()];

            let mut at_eof = 0;
            let mut fnf = 0;
            let mut vnf = 0;
            let mut has_err = 0;
            let mut agree = 0;

            // Start every missing head read in the same round so one stalled
            // disk cannot multiply the wait budget by the erasure-set width.
            // Outcomes are still consumed below in stable disk-index order.
            // Progress-enabled readers must consume all records through their
            // cursor before the merge inspects any entry from that disk.
            if directory_progress.is_none() && !revjob_rx.is_cancelled() {
                for (i, reader) in readers.iter_mut().enumerate() {
                    if errs[i].is_none()
                        && pending_entries[i].is_none()
                        && let Some(Ok(Some(entry))) = reader.try_peek_buffered()
                    {
                        pending_entries[i] = Some(entry);
                    }
                }
            }
            let mut cursors = directory_cursors.iter_mut();
            let concurrent_peeks =
                readers
                    .iter_mut()
                    .zip(scan_progress.iter_mut())
                    .enumerate()
                    .filter_map(|(i, (reader, progress))| {
                        let cursor = cursors.next();
                        if errs[i].is_some() || pending_entries[i].is_some() {
                            return None;
                        }

                        let cancel = &revjob_rx;
                        Some(async move {
                            let outcome = if let Some((report, cursor)) = directory_progress.zip(cursor) {
                                peek_past_directory_progress(cancel, reader, peek_timeout, cursor, report).await
                            } else {
                                peek_with_scan_progress(cancel, reader, peek_timeout, progress).await
                            };
                            (i, outcome)
                        })
                    });
            for (i, outcome) in join_all(concurrent_peeks).await {
                peek_outcomes[i] = Some(outcome);
            }

            for (i, r) in readers.iter_mut().enumerate() {
                if errs[i].is_some() {
                    has_err += 1;
                    continue;
                }

                let entry = if let Some(entry) = pending_entries[i].take() {
                    entry
                } else {
                    let Some(outcome) = peek_outcomes[i].take() else {
                        return Err(DiskError::Unexpected);
                    };
                    match outcome {
                        PeekOutcome::Ready(res) => {
                            if let Some(entry) = res {
                                // info!("read entry disk: {}, name: {}", i, entry.name);
                                entry
                            } else {
                                if let Some(err) = producer_error(&producer_errs, i) {
                                    has_err += 1;
                                    errs[i] = Some(err);
                                    continue;
                                }
                                // eof
                                if r.limit_reached() == Some(true) {
                                    limit_reached = true;
                                    scan_cut = Some(last_scanned_key.clone().ok_or_else(|| {
                                        DiskError::other("bounded listing reader ended without a scan boundary")
                                    })?);
                                }
                                at_eof += 1;
                                // warn!("list_path_raw: peek eof, disk: {}", i);
                                continue;
                            }
                        }
                        PeekOutcome::Error(err) => {
                            if let Some(err) = producer_error(&producer_errs, i) {
                                has_err += 1;
                                errs[i] = Some(err);
                                continue;
                            }

                            if err == rustfs_filemeta::Error::Unexpected {
                                at_eof += 1;
                                // warn!("list_path_raw: peek err eof, disk: {}", i);
                                continue;
                            }

                            // warn!("list_path_raw: peek err00, err: {:?}", err);

                            if is_io_eof(&err) {
                                at_eof += 1;
                                // warn!("list_path_raw: peek eof, disk: {}", i);
                                continue;
                            }

                            if err == rustfs_filemeta::Error::FileNotFound {
                                at_eof += 1;
                                fnf += 1;
                                // warn!("list_path_raw: peek fnf, disk: {}", i);
                                continue;
                            } else if err == rustfs_filemeta::Error::VolumeNotFound {
                                at_eof += 1;
                                fnf += 1;
                                vnf += 1;
                                // warn!("list_path_raw: peek vnf, disk: {}", i);
                                continue;
                            } else {
                                has_err += 1;
                                errs[i] = Some(err.into());
                                // warn!("list_path_raw: peek err, disk: {}", i);
                                continue;
                            }
                        }
                        PeekOutcome::TimedOut => {
                            has_err += 1;
                            errs[i] = Some(DiskError::Timeout);
                            let endpoint = opts
                                .disks
                                .get(i)
                                .and_then(|disk| disk.as_ref().map(|disk| disk.endpoint().to_string()))
                                .unwrap_or_else(|| "missing".to_string());
                            counter!(
                                "rustfs_list_path_raw_stall_total",
                                "drive" => endpoint.clone()
                            )
                            .increment(1);
                            warn!(
                                event = EVENT_METACACHE_LISTING,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_METACACHE,
                                drive = %endpoint,
                                bucket = %opts.bucket,
                                path = %opts.path,
                                timeout_ms = peek_timeout.as_millis(),
                                state = "peek_timed_out",
                                "Metacache reader peek timed out"
                            );
                            let (detached_rd, write_half) = tokio::io::duplex(1);
                            drop(write_half);
                            *r = MetacacheReader::new(detached_rd);
                            continue;
                        }
                        PeekOutcome::Cancelled => return Ok(ListPathRawOutcome { limit_reached, scan_cut }),
                    }
                };

                // warn!("list_path_raw: loop entry: {:?}, disk: {}", &entry.name, i);

                // If no current, add it.
                if current.name.is_empty() {
                    current_idx = Some(i);
                    current = entry;
                    agree += 1;

                    continue;
                }
                // We got different entries
                if entry.name > current.name {
                    pending_entries[i] = Some(entry);
                    continue;
                }
                if entry.name == current.name {
                    // If exact match, we agree.
                    if current.matches_strict_borrowed(&entry) {
                        top_entries[i] = Some(entry);
                        agree += 1;
                    } else {
                        // If only the name matches we didn't agree, but add it for resolution.
                        top_entries[i] = Some(entry);
                    }
                    continue;
                }

                if let Some(idx) = current_idx.take() {
                    pending_entries[idx] = Some(std::mem::take(&mut current));
                }
                for (idx, item) in top_entries.iter_mut().enumerate().take(i) {
                    if let Some(entry) = item.take() {
                        pending_entries[idx] = Some(entry);
                    }
                }

                agree = 1;
                current_idx = Some(i);
                current = entry;
            }

            if vnf > 0 && vnf >= (readers.len() - opts.min_disks) {
                // warn!("list_path_raw: vnf > 0 && vnf >= (readers.len() - opts.min_disks) break");
                return Err(DiskError::VolumeNotFound);
            }

            if fnf > 0 && fnf >= (readers.len() - opts.min_disks) {
                // warn!("list_path_raw: fnf > 0 && fnf >= (readers.len() - opts.min_disks) break");
                return Err(DiskError::FileNotFound);
            }

            if has_err > 0 && has_err > opts.disks.len() - opts.min_disks {
                if let Some(finished_fn) = opts.finished.as_ref() {
                    tokio::select! {
                        biased;
                        _ = revjob_rx.cancelled() => return Ok(ListPathRawOutcome { limit_reached, scan_cut }),
                        _ = finished_fn(&errs) => {}
                    }
                }
                let mut combined_err = Vec::new();
                errs.iter().zip(opts.disks.iter()).for_each(|(err, disk)| match (err, disk) {
                    (Some(err), Some(disk)) => {
                        combined_err.push(format!("drive {} returned: {}", disk.to_string(), err));
                    }
                    (Some(err), None) => {
                        combined_err.push(err.to_string());
                    }
                    _ => {}
                });

                let failures = errs.iter().flatten().cloned().collect::<Vec<_>>();
                // A listing that misses quorum purely because the volume/path is
                // absent on a quorum of drives is benign and expected — the caller
                // receives VolumeNotFound/FileNotFound and decides how to react.
                // The common trigger is a startup race where the system bucket is
                // not yet created on every drive when an early reader (e.g. the IAM
                // config loader) lists it, so surfacing it at `error` is misleading
                // noise (rustfs/rustfs#5076). Keep `error` for listings that failed
                // for a real reason (I/O, timeout, corruption).
                if is_benign_not_found_listing_failure(&failures) {
                    debug!(
                        event = EVENT_METACACHE_LISTING,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_METACACHE,
                        bucket = %opts.bucket,
                        path = %opts.path,
                        state = "quorum_not_found",
                        error = %combined_err.join(", "),
                        "Metacache listing quorum not reached (volume/path absent)"
                    );
                } else {
                    error!(
                        event = EVENT_METACACHE_LISTING,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_METACACHE,
                        bucket = %opts.bucket,
                        path = %opts.path,
                        state = "quorum_failed",
                        error = %combined_err.join(", "),
                        "Metacache listing quorum failed"
                    );
                }
                return Err(classify_listing_quorum_failure(&failures));
            }

            // The next head from a bounded reader is unknown. The previous
            // globally consumed group is a safe cut; consuming another reader's
            // later head would turn this absence of evidence into a skipped key.
            // Check quorum failures above before accepting the bounded result.
            if limit_reached {
                break;
            }

            // Break if all at EOF or error.
            if at_eof + has_err == readers.len() {
                if has_err > 0
                    && let Some(finished_fn) = opts.finished.as_ref()
                {
                    tokio::select! {
                        biased;
                        _ = revjob_rx.cancelled() => return Ok(ListPathRawOutcome { limit_reached, scan_cut }),
                        _ = finished_fn(&errs) => {}
                    }
                }
                // Tolerated reader failures, including timeouts, must not turn a
                // quorum EOF into a failed listing. The quorum failure branch above
                // is the single place that escalates too many reader errors.
                // error!("list_path_raw: at_eof + has_err == readers.len() break {:?}", &errs);
                break;
            }

            last_scanned_key = Some(current.name.clone());
            if agree == readers.len() && !opts.preserve_replica_metadata {
                for r in readers.iter_mut() {
                    if !r.skip_current() {
                        let _ = r.skip(1).await;
                    }
                }

                if let Some(agreed_fn) = opts.agreed.as_ref() {
                    // warn!("list_path_raw: agreed_fn start, current: {:?}", &current.name);
                    tokio::select! {
                        biased;
                        _ = revjob_rx.cancelled() => return Ok(ListPathRawOutcome { limit_reached, scan_cut }),
                        result = agreed_fn(current) => result?
                    }
                    // warn!("list_path_raw: agreed_fn done");
                }

                continue;
            }

            // warn!("list_path_raw: skip start, current: {:?}", &current.name);

            if let Some(idx) = current_idx.take() {
                top_entries[idx] = Some(current);
            }

            for (i, r) in readers.iter_mut().enumerate() {
                if top_entries[i].is_some() && !r.skip_current() {
                    let _ = r.skip(1).await;
                }
            }

            if let Some(partial_fn) = opts.partial.as_ref() {
                tokio::select! {
                    biased;
                    _ = revjob_rx.cancelled() => return Ok(ListPathRawOutcome { limit_reached, scan_cut }),
                    _ = partial_fn(MetaCacheEntries(top_entries), &errs) => {}
                }
            }
        }
        Ok(ListPathRawOutcome { limit_reached, scan_cut })
    };
    revjobs.spawn(merge.in_current_span());

    let merge_started = std::time::Instant::now();
    let Some(revjob) = revjobs.join_next().await else {
        return Err(DiskError::Unexpected);
    };
    let outcome = match revjob.map_err(std::io::Error::other)? {
        Ok(outcome) => outcome,
        Err(err) => {
            rustfs_io_metrics::record_stage_duration("metacache_merge_failed", merge_started.elapsed().as_secs_f64() * 1000.0);
            if is_missing_path_error(&err) {
                debug!(
                    event = EVENT_METACACHE_LISTING,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_METACACHE,
                    bucket = %log_bucket,
                    path = %log_path,
                    state = "merge_job_missing_path",
                    error = ?err,
                    "Metacache merge job missing path skipped"
                );
            } else {
                error!(
                    event = EVENT_METACACHE_LISTING,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_METACACHE,
                    bucket = %log_bucket,
                    path = %log_path,
                    state = "merge_job_failed",
                    error = ?err,
                    "Metacache merge job failed"
                );
            }
            cancel_rx.cancel();
            jobs.abort_all();

            return Err(err);
        }
    };
    if rx.is_cancelled() {
        cancel_rx.cancel();
        jobs.abort_all();
        return Ok(outcome);
    }
    rustfs_io_metrics::record_stage_duration("metacache_merge", merge_started.elapsed().as_secs_f64() * 1000.0);

    // The merge consumer can finish successfully before every producer finishes
    // (for example after reaching EOF quorum while a tolerated drive is stalled,
    // or after the requested listing limit is satisfied). Cancel remaining walk
    // jobs before aborting them so list calls do not wait for slow remote streams.
    cancel_rx.cancel();
    jobs.abort_all();
    let mut job_errs = Vec::new();
    while let Some(result) = jobs.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if is_tolerated_producer_completion_error(&err) {
                    debug!(
                        event = EVENT_METACACHE_LISTING,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_METACACHE,
                        state = "producer_tolerated_after_merge",
                        error = ?err,
                        "Metacache producer stopped after merge completed"
                    );
                    continue;
                }
                if is_missing_path_error(&err) {
                    debug!(
                        event = EVENT_METACACHE_LISTING,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_METACACHE,
                        state = "producer_missing_path",
                        error = ?err,
                        "Metacache producer missing path"
                    );
                } else {
                    error!(
                        event = EVENT_METACACHE_LISTING,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_METACACHE,
                        state = "producer_failed",
                        error = ?err,
                        "Metacache producer failed"
                    );
                }
                job_errs.push(err);
            }
            Err(err) => {
                if err.is_cancelled() {
                    continue;
                }
                error!(
                    event = EVENT_METACACHE_LISTING,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_METACACHE,
                    state = "producer_join_failed",
                    error = ?err,
                    "Metacache producer join failed"
                );
                job_errs.push(err.into());
            }
        }
    }

    if job_errs.len() > max_disk_failures {
        return Err(classify_listing_quorum_failure(&job_errs));
    }

    // warn!("list_path_raw: done");
    Ok(outcome)
}

#[inline]
fn record_producer_error(producer_errs: &[OnceLock<DiskError>], idx: usize, err: &DiskError) {
    let _ = producer_errs[idx].set(err.clone());
}

#[inline]
fn producer_error(producer_errs: &[OnceLock<DiskError>], idx: usize) -> Option<DiskError> {
    producer_errs[idx].get().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_filemeta::MetacacheWriter;
    use rustfs_filemeta::{FileInfo, FileMeta, MetadataResolutionParams};
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use time::OffsetDateTime;
    use uuid::Uuid;

    #[test]
    fn benign_not_found_listing_failure_detection() {
        // Pure not-found quorum misses are benign (the volume/path simply does
        // not exist on a quorum of drives) and must not be logged at ERROR.
        assert!(is_benign_not_found_listing_failure(&[DiskError::VolumeNotFound]));
        assert!(is_benign_not_found_listing_failure(
            &[DiskError::VolumeNotFound, DiskError::FileNotFound,]
        ));
        // No recorded failure is not a not-found case.
        assert!(!is_benign_not_found_listing_failure(&[]));
        // Any real error must keep the failure at ERROR severity.
        assert!(!is_benign_not_found_listing_failure(&[DiskError::VolumeNotFound, DiskError::Timeout,]));
        assert!(!is_benign_not_found_listing_failure(&[DiskError::DiskNotFound]));
    }

    #[test]
    fn walk_dir_options_preserve_zero_total_and_inherited_stall_timeouts() {
        let options = walk_dir_options(&ListPathRawOptions {
            skip_hidden_prefix_check: true,
            walkdir_timeout: Some(Duration::ZERO),
            walkdir_stall_timeout: None,
            ..Default::default()
        });

        assert!(options.skip_hidden_prefix_check);
        assert_eq!(options.timeout_ms, Some(0));
        assert_eq!(options.stall_timeout_ms, None);
        assert!(!options.skip_total_timeout);
    }

    #[test]
    fn identifier_tree_selection_survives_job_clone_and_disk_request() {
        let request = ListPathRawOptions {
            path: "catalog/namespaces/".to_string(),
            identifier_tree_leaf: Some("table-entry.json".to_string()),
            recursive: true,
            ..Default::default()
        };
        let cloned = request.clone();
        let walk = walk_dir_options(&cloned);
        assert_eq!(walk.identifier_tree_leaf, request.identifier_tree_leaf);
        assert_eq!(walk.base_dir, request.path);
        assert!(walk.recursive);
    }

    #[test]
    fn cloned_reader_options_preserve_hidden_scan_budget_and_pending_prefix() {
        let request = ListPathRawOptions {
            bucket: "versioned".to_owned(),
            hidden_entry_budget: 100,
            pending_prefix: Some("pending/".to_owned()),
            forward_to: Some("pending/0099".to_owned()),
            ..Default::default()
        };
        // Both walks are built once from the shared options; the per-job clone
        // must carry every field that the walk derives from the request.
        let job = request.clone();
        let walk = walk_dir_options(&job);
        assert_eq!(walk.hidden_entry_budget, 100);
        assert_eq!(walk.pending_prefix.as_deref(), request.pending_prefix.as_deref());
        assert_eq!(walk.forward_to.as_deref(), Some("pending/0099"));
    }

    #[tokio::test]
    async fn list_path_raw_empty_disks_returns_read_quorum() {
        let err = list_path_raw(CancellationToken::new(), ListPathRawOptions::default())
            .await
            .expect_err("empty drive list should fail");

        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[tokio::test]
    async fn list_path_raw_rejects_impossible_min_disks() {
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None],
                min_disks: 3,
                ..Default::default()
            },
        )
        .await
        .expect_err("impossible listing quorum should fail before producing partial results");

        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[tokio::test]
    async fn list_path_raw_joinset_producers_inherit_scanner_disk_io_class() {
        let observed = Arc::new(AtomicBool::new(false));
        crate::disk::with_background_disk_io(
            CancellationToken::new(),
            list_path_raw(
                CancellationToken::new(),
                ListPathRawOptions {
                    disks: vec![None],
                    min_disks: 1,
                    test_reader_behaviors: vec![TestReaderBehavior::Eof],
                    test_disk_io_context_observed: Some(observed.clone()),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("empty test producer should complete the listing");

        assert!(
            observed.load(std::sync::atomic::Ordering::Acquire),
            "the per-disk JoinSet producer must retain the scanner background class"
        );
    }

    #[tokio::test]
    async fn list_path_raw_fanout_retains_only_linear_disk_references() {
        let root = tempfile::tempdir().expect("create disk root");
        let endpoint = crate::disk::endpoint::Endpoint::try_from(root.path().to_str().expect("UTF-8 disk path"))
            .expect("parse disk endpoint");
        let local = Arc::new(
            crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("open local disk"),
        );
        let wrapper = crate::disk::disk_store::LocalDiskWrapper::new(local, false);
        let disk = Arc::new(crate::disk::Disk::Local(Box::new(wrapper)));
        let baseline = Arc::strong_count(&disk);

        for primary_count in [1, 4, 16] {
            for fallback_count in [0, 2] {
                let entered: Vec<_> = (0..primary_count).map(|_| Arc::new(tokio::sync::Notify::new())).collect();
                let stopped: Vec<_> = (0..primary_count).map(|_| Arc::new(tokio::sync::Notify::new())).collect();
                let behaviors = entered
                    .iter()
                    .zip(&stopped)
                    .map(|(entered, stopped)| TestReaderBehavior::StallWithSignals {
                        entered: entered.clone(),
                        stopped: stopped.clone(),
                    })
                    .collect();
                let cancel = CancellationToken::new();
                let listing = tokio::spawn(list_path_raw(
                    cancel.clone(),
                    ListPathRawOptions {
                        disks: vec![Some(disk.clone()); primary_count],
                        fallback_disks: vec![Some(disk.clone()); fallback_count],
                        min_disks: primary_count,
                        test_reader_behaviors: behaviors,
                        peek_timeout: Some(Duration::from_secs(60)),
                        ..Default::default()
                    },
                ));
                for signal in &entered {
                    timeout(Duration::from_secs(2), signal.notified())
                        .await
                        .expect("every producer must enter the real fanout before counting references");
                }

                // The merge owns the configured primary/fallback slots, each producer
                // owns its primary, and the shared fallback queue owns each fallback.
                let expected = baseline + 2 * (primary_count + fallback_count);
                let retained = Arc::strong_count(&disk);
                cancel.cancel();
                timeout(Duration::from_secs(2), listing)
                    .await
                    .expect("cancellation must stop the listing")
                    .expect("listing task must join")
                    .expect("external cancellation must finish cleanly");
                for signal in &stopped {
                    timeout(Duration::from_secs(2), signal.notified())
                        .await
                        .expect("cancellation must drop every producer");
                }
                assert_eq!(Arc::strong_count(&disk), baseline, "cancellation must release every fanout reference");
                assert_eq!(
                    retained, expected,
                    "fanout must retain linear references for {primary_count} primary and {fallback_count} fallback slots"
                );
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn list_path_raw_producer_and_merge_preserve_request_span() {
        use tracing_subscriber::{Layer, layer::SubscriberExt};

        struct ProducerSpan(Arc<AtomicBool>);
        #[derive(Default)]
        struct StateField(bool);
        impl tracing::field::Visit for StateField {
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}

            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0 |= field.name() == "state" && value == "walk_dir_missing_path";
            }
        }
        impl<S> Layer<S> for ProducerSpan
        where
            S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
        {
            fn on_event(&self, event: &tracing::Event<'_>, context: tracing_subscriber::layer::Context<'_, S>) {
                let mut state = StateField::default();
                event.record(&mut state);
                if state.0
                    && context
                        .lookup_current()
                        .is_some_and(|span| span.name() == "flink_list_request")
                {
                    self.0.store(true, std::sync::atomic::Ordering::Release);
                }
            }
        }

        // The subscriber is thread-local; keep the spawned tasks on this runtime thread.
        let producer_observed = Arc::new(AtomicBool::new(false));
        let subscriber = tracing_subscriber::registry().with(ProducerSpan(producer_observed.clone()));
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let request = tracing::info_span!("flink_list_request", request_id = "list-span-regression");
        let root = tempfile::tempdir().expect("create disk root");
        let endpoint = crate::disk::endpoint::Endpoint::try_from(root.path().to_str().expect("UTF-8 disk path"))
            .expect("parse disk endpoint");
        let local = Arc::new(
            crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("open local disk"),
        );
        let wrapper = crate::disk::disk_store::LocalDiskWrapper::new(local, false);
        let disk = Arc::new(crate::disk::Disk::Local(Box::new(wrapper)));
        let error = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![Some(disk)],
                bucket: "missing-bucket".to_owned(),
                min_disks: 1,
                ..Default::default()
            },
        )
        .instrument(request.clone())
        .await
        .expect_err("missing bucket must fail the real disk producer");
        assert_eq!(error, DiskError::VolumeNotFound);
        assert!(
            producer_observed.load(std::sync::atomic::Ordering::Acquire),
            "disk error must retain the request span"
        );

        let merge_observed = Arc::new(AtomicBool::new(false));
        let merge_sink = merge_observed.clone();
        let request_id = request.id();
        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::Entries(vec![fallback_test_entry()])],
                agreed: Some(Box::new(move |_| {
                    merge_sink.store(tracing::Span::current().id() == request_id, std::sync::atomic::Ordering::Release);
                    Box::pin(async { Ok(()) })
                })),
                ..Default::default()
            },
        )
        .instrument(request)
        .await
        .expect("merge should deliver the test entry");
        assert!(
            merge_observed.load(std::sync::atomic::Ordering::Acquire),
            "merge callback must retain the request span"
        );
    }

    #[tokio::test]
    async fn scanner_joinset_walk_uses_the_local_disk_background_gate() {
        let root = tempfile::tempdir().expect("local disk root should be created");
        let endpoint = crate::disk::endpoint::Endpoint::try_from(root.path().to_str().expect("disk path should be UTF-8"))
            .expect("endpoint should parse");
        let local = Arc::new(
            crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("local disk should open"),
        );
        let wrapper = crate::disk::disk_store::LocalDiskWrapper::new(local, false);
        wrapper.make_volume("bucket").await.expect("bucket volume should be created");
        let disk = Arc::new(crate::disk::Disk::Local(Box::new(wrapper.clone())));
        let cancellation = CancellationToken::new();

        crate::disk::with_background_disk_io(
            cancellation.clone(),
            list_path_raw(
                cancellation,
                ListPathRawOptions {
                    disks: vec![Some(disk)],
                    bucket: "bucket".to_string(),
                    min_disks: 1,
                    recursive: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("scanner metacache walk should complete");

        assert!(
            wrapper.background_io_admissions_for_tests() > 0,
            "the LocalDiskWrapper walk should acquire background admission inside its JoinSet producer"
        );
    }

    #[tokio::test]
    async fn list_path_raw_reports_limit_reached_from_any_reader_trailer() {
        let first = fallback_test_entry();
        let second = MetaCacheEntry {
            name: "bucket/object-2".to_string(),
            ..fallback_test_entry()
        };
        // One bounded producer, one that ends naturally, one legacy empty
        // stream without any trailer.
        let outcome = list_path_raw_inner(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 1,
                test_reader_behaviors: vec![
                    TestReaderBehavior::LimitReached(vec![first.clone()]),
                    TestReaderBehavior::Entries(vec![first, second]),
                    TestReaderBehavior::Eof,
                ],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .expect("listing should complete");

        assert!(
            outcome.limit_reached,
            "a reader whose trailer reports a limit stop must mark the merged stream as possibly incomplete"
        );
        assert_eq!(outcome.scan_cut.as_deref(), Some("bucket/object"));
    }

    #[tokio::test]
    async fn list_path_raw_reports_natural_end_when_no_reader_trailer_says_limit() {
        let outcome = list_path_raw_inner(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None],
                min_disks: 1,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Entries(vec![fallback_test_entry()]),
                    TestReaderBehavior::Eof,
                ],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .expect("listing should complete");

        assert!(!outcome.limit_reached, "natural and legacy stream ends must not claim a limit stop");
    }

    #[tokio::test]
    async fn list_path_raw_returns_typed_quorum_error_for_multiple_drive_failures() {
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::ProducerError(DiskError::other("/sensitive/disk-a")),
                    TestReaderBehavior::ProducerError(DiskError::other("http://internal-node/disk-b")),
                    TestReaderBehavior::Eof,
                ],
                ..Default::default()
            },
        )
        .await
        .expect_err("multiple producer failures beyond tolerance should fail listing quorum");

        assert_eq!(err, DiskError::ErasureReadQuorum);
        assert!(!err.to_string().contains("sensitive"));
        assert!(!err.to_string().contains("internal-node"));
    }

    #[test]
    fn listing_quorum_failure_never_returns_raw_io_details() {
        let err = classify_listing_quorum_failure(&[DiskError::other("/sensitive/disk-a")]);

        assert_eq!(err, DiskError::ErasureReadQuorum);
        assert!(!err.to_string().contains("sensitive"));

        let access_denied = classify_listing_quorum_failure(&[DiskError::FileAccessDenied, DiskError::FileAccessDenied]);
        assert_eq!(access_denied, DiskError::FileAccessDenied);

        let mixed_timeout =
            classify_listing_quorum_failure(&[DiskError::Timeout, DiskError::FileAccessDenied, DiskError::ErasureReadQuorum]);
        assert_eq!(mixed_timeout, DiskError::Timeout);
    }

    #[test]
    fn mixed_missing_and_body_io_errors_remain_an_actionable_quorum_failure() {
        let failures = [
            DiskError::FileNotFound,
            DiskError::Io(std::io::Error::other("remote body stream aborted")),
        ];

        assert!(!is_benign_not_found_listing_failure(&failures));
        assert_eq!(classify_listing_quorum_failure(&failures), DiskError::ErasureReadQuorum);
    }

    #[test]
    fn missing_path_error_classification_excludes_actionable_failures() {
        assert!(is_missing_path_error(&DiskError::FileNotFound));
        assert!(is_missing_path_error(&DiskError::FileVersionNotFound));
        assert!(is_missing_path_error(&DiskError::VolumeNotFound));
        assert!(!is_missing_path_error(&DiskError::Timeout));
        assert!(!is_missing_path_error(&DiskError::DiskNotFound));
        assert!(!is_missing_path_error(&DiskError::FileAccessDenied));
    }

    #[test]
    fn tolerated_producer_completion_error_classification_excludes_actionable_failures() {
        assert!(is_tolerated_producer_completion_error(&DiskError::DiskOngoingReq));
        assert!(is_tolerated_producer_completion_error(&DiskError::metacache_output_stream_closed()));
        assert!(is_tolerated_producer_completion_error(&DiskError::Io(std::io::Error::new(
            ErrorKind::BrokenPipe,
            "reader closed after merge",
        ))));
        assert!(!is_tolerated_producer_completion_error(&DiskError::Timeout));
        assert!(!is_tolerated_producer_completion_error(&DiskError::DiskNotFound));
        assert!(!is_tolerated_producer_completion_error(&DiskError::FileAccessDenied));
    }

    #[tokio::test]
    async fn fallback_candidates_are_claimed_once_across_producers() {
        let mut queue = VecDeque::new();
        queue.push_back(1usize);
        let candidates = Arc::new(TokioMutex::new(queue));

        let first = take_fallback_candidate(&candidates).await;
        let second = take_fallback_candidate(&candidates).await;

        assert_eq!(first, Some(1));
        assert_eq!(second, None);
    }

    fn fallback_test_entry() -> MetaCacheEntry {
        MetaCacheEntry {
            name: "bucket/object".to_string(),
            metadata: vec![1, 2, 3],
            cached: None,
            reusable: false,
        }
    }

    #[tokio::test]
    async fn list_path_raw_does_not_reuse_one_fallback_for_multiple_failed_producers() {
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::PrimaryErrorThenFallback(DiskError::DiskNotFound),
                    TestReaderBehavior::PrimaryErrorThenFallback(DiskError::DiskNotFound),
                ],
                test_fallback_reader_behaviors: vec![TestReaderBehavior::Entries(vec![fallback_test_entry()])],
                ..Default::default()
            },
        )
        .await
        .expect_err("one fallback must not be counted as two failed primary producers");

        assert_eq!(err, DiskError::DiskNotFound);
    }

    #[tokio::test]
    async fn list_path_raw_uses_distinct_fallbacks_to_restore_quorum() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen.clone();

        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::PrimaryErrorThenFallback(DiskError::DiskNotFound),
                    TestReaderBehavior::PrimaryErrorThenFallback(DiskError::DiskNotFound),
                ],
                test_fallback_reader_behaviors: vec![
                    TestReaderBehavior::Entries(vec![fallback_test_entry()]),
                    TestReaderBehavior::Entries(vec![fallback_test_entry()]),
                ],
                partial: Some(Box::new(move |entries: MetaCacheEntries, _: &[Option<DiskError>]| {
                    let seen = seen_clone.clone();
                    Box::pin(async move {
                        let matches = entries
                            .0
                            .iter()
                            .flatten()
                            .filter(|entry| entry.name == "bucket/object")
                            .count();
                        seen.lock().expect("seen mutex poisoned").push(matches);
                    })
                })),
                ..Default::default()
            },
        )
        .await
        .expect("distinct fallback producers should restore listing quorum");

        assert_eq!(seen.lock().expect("seen mutex poisoned").as_slice(), &[2]);
    }

    #[tokio::test]
    async fn list_path_raw_records_claimed_fallback_candidates() {
        let claim_tracker = FallbackClaimTracker::default();

        list_path_raw_with_claim_tracker(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::PrimaryErrorThenFallback(DiskError::DiskNotFound)],
                test_fallback_reader_behaviors: vec![TestReaderBehavior::Entries(vec![fallback_test_entry()])],
                ..Default::default()
            },
            claim_tracker.clone(),
            None,
        )
        .await
        .expect("fallback producer should restore the single logical reader");

        assert!(claim_tracker.contains_key("test-fallback-0").await);
    }

    #[tokio::test]
    async fn list_path_raw_returns_timeout_when_reader_stalls_before_completion() {
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None],
                min_disks: 2,
                test_reader_behaviors: vec![TestReaderBehavior::Stall, TestReaderBehavior::Eof],
                peek_timeout: Some(Duration::from_millis(20)),
                ..Default::default()
            },
        )
        .await
        .expect_err("stalled reader should fail when read quorum cannot be met");

        assert_eq!(err, DiskError::Timeout);
    }

    #[tokio::test(start_paused = true)]
    async fn list_path_raw_bounds_multiple_stalled_readers_by_one_peek_deadline() {
        let peek_timeout = Duration::from_millis(20);
        let started = tokio::time::Instant::now();
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None, None],
                min_disks: 1,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Stall,
                    TestReaderBehavior::Stall,
                    TestReaderBehavior::Stall,
                    TestReaderBehavior::Stall,
                ],
                peek_timeout: Some(peek_timeout),
                ..Default::default()
            },
        )
        .await
        .expect_err("all stalled readers should fail the listing");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(
            started.elapsed(),
            peek_timeout,
            "reader deadlines must overlap instead of accumulating once per disk"
        );
    }

    #[tokio::test]
    async fn list_path_raw_waits_past_producer_stall_for_slow_progressing_reader() {
        let entry = MetaCacheEntry {
            name: "bucket/visible-object".to_string(),
            metadata: vec![1, 2, 3],
            cached: None,
            reusable: false,
        };
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen.clone();

        timeout(
            Duration::from_secs(1),
            list_path_raw(
                CancellationToken::new(),
                ListPathRawOptions {
                    disks: vec![None, None],
                    min_disks: 2,
                    walkdir_stall_timeout: Some(Duration::from_millis(20)),
                    test_reader_behaviors: vec![
                        TestReaderBehavior::DelayedEntries {
                            delay: Duration::from_millis(60),
                            entries: vec![entry.clone()],
                        },
                        TestReaderBehavior::Entries(vec![entry]),
                    ],
                    partial: Some(Box::new(move |entries: MetaCacheEntries, _: &[Option<DiskError>]| {
                        let seen = seen_clone.clone();
                        Box::pin(async move {
                            let mut names = entries.0.iter().flatten().map(|entry| entry.name.as_str());
                            if let (Some(first), Some(second), None) = (names.next(), names.next(), names.next())
                                && first == second
                            {
                                seen.lock().expect("seen mutex poisoned").push(first.to_owned());
                            }
                        })
                    })),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("slow-progressing reader should complete inside the consumer peek budget")
        .expect("slow-progressing reader should not be detached by the producer stall budget");

        assert_eq!(
            seen.lock().expect("seen mutex poisoned").as_slice(),
            &["bucket/visible-object".to_string()]
        );
    }

    #[tokio::test]
    async fn list_path_raw_prefers_timeout_for_mixed_errors_beyond_quorum_budget() {
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::ProducerError(DiskError::FileAccessDenied),
                    TestReaderBehavior::ProducerError(DiskError::Timeout),
                    TestReaderBehavior::Eof,
                ],
                ..Default::default()
            },
        )
        .await
        .expect_err("mixed failures beyond the tolerated budget should fail listing");

        assert_eq!(err, DiskError::Timeout);
    }

    #[tokio::test]
    async fn list_path_raw_tolerates_stalled_reader_after_quorum_eof() {
        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![TestReaderBehavior::Eof, TestReaderBehavior::Eof, TestReaderBehavior::Stall],
                peek_timeout: Some(Duration::from_millis(20)),
                ..Default::default()
            },
        )
        .await
        .expect("stalled reader within the tolerated failure budget should not fail quorum EOF");
    }

    #[tokio::test]
    async fn list_path_raw_completes_after_partial_quorum_when_reader_stalls() {
        let entry = MetaCacheEntry {
            name: "bucket/object".to_string(),
            metadata: vec![1, 2, 3],
            cached: None,
            reusable: false,
        };
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen.clone();

        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Entries(vec![entry.clone()]),
                    TestReaderBehavior::Entries(vec![entry]),
                    TestReaderBehavior::Stall,
                ],
                peek_timeout: Some(Duration::from_millis(20)),
                partial: Some(Box::new(move |entries: MetaCacheEntries, _: &[Option<DiskError>]| {
                    let seen = seen_clone.clone();
                    Box::pin(async move {
                        let mut names = entries.0.iter().flatten().map(|entry| entry.name.clone());
                        if let Some(name) = names.next()
                            && names.any(|next| next == name)
                        {
                            seen.lock().expect("seen mutex poisoned").push(name);
                        }
                    })
                })),
                ..Default::default()
            },
        )
        .await
        .expect("stalled reader within failure budget should not fail a quorum listing");

        assert_eq!(seen.lock().expect("seen mutex poisoned").as_slice(), &["bucket/object".to_string()]);
    }

    #[tokio::test]
    async fn list_read_budget_is_retained_by_raw_producer_until_cancellation() {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(4));
        let grant = Arc::new(semaphore.clone().acquire_many_owned(4).await.expect("listing grant"));
        let weak_grant = Arc::downgrade(&grant);
        let entered = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::new(tokio::sync::Notify::new());
        let worker = tokio::spawn(list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                read_budget: Some(grant),
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::StallWithSignals {
                    entered: entered.clone(),
                    stopped: stopped.clone(),
                }],
                ..Default::default()
            },
        ));
        timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("producer entered");
        assert!(weak_grant.strong_count() >= 2, "producer must retain a grant independently of the parent");
        assert_eq!(semaphore.available_permits(), 0);
        worker.abort();
        assert!(worker.await.expect_err("parent cancelled").is_cancelled());
        timeout(Duration::from_secs(5), stopped.notified())
            .await
            .expect("producer stopped");
        let _next = timeout(Duration::from_secs(5), semaphore.acquire_many(4))
            .await
            .expect("cancelled listing releases all permits")
            .expect("budget stays open");
    }

    #[tokio::test]
    async fn list_path_raw_aborts_unresponsive_producer_after_quorum_eof() {
        let result = timeout(
            Duration::from_millis(200),
            list_path_raw(
                CancellationToken::new(),
                ListPathRawOptions {
                    disks: vec![None, None, None],
                    min_disks: 2,
                    test_reader_behaviors: vec![
                        TestReaderBehavior::Eof,
                        TestReaderBehavior::Eof,
                        TestReaderBehavior::IgnoreCancel,
                    ],
                    peek_timeout: Some(Duration::from_millis(20)),
                    ..Default::default()
                },
            ),
        )
        .await;

        let listing = result.expect("list_path_raw should abort unresponsive producer instead of hanging");
        listing.expect("unresponsive producer within failure budget should not fail quorum EOF");
    }

    #[tokio::test]
    async fn list_path_raw_treats_external_cancel_as_successful_shutdown() {
        let cancel = CancellationToken::new();
        cancel.cancel();

        list_path_raw(
            cancel,
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::IgnoreCancel],
                ..Default::default()
            },
        )
        .await
        .expect("external cancellation should stop listing without a synthetic canceled error");
    }

    #[tokio::test]
    async fn list_path_raw_cancels_a_blocked_peek_without_waiting_for_the_stall_timeout() {
        let cancel = CancellationToken::new();
        let entered = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::new(tokio::sync::Notify::new());
        let list = tokio::spawn(list_path_raw(
            cancel.clone(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::StallWithSignals {
                    entered: entered.clone(),
                    stopped: stopped.clone(),
                }],
                peek_timeout: Some(Duration::from_secs(60)),
                ..Default::default()
            },
        ));

        timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("producer should block before cancellation");
        cancel.cancel();

        let result = timeout(Duration::from_secs(1), list)
            .await
            .expect("cancellation should interrupt the blocked metacache peek")
            .expect("listing task should not panic");
        assert!(result.is_ok(), "cancellation should stop the listing cleanly, got {result:?}");
        timeout(Duration::from_secs(1), stopped.notified())
            .await
            .expect("cancellation should drop the blocked producer");
    }

    #[tokio::test]
    async fn aborting_list_path_raw_drops_blocked_producers() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let stopped = Arc::new(tokio::sync::Notify::new());
        let list = tokio::spawn(list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::StallWithSignals {
                    entered: entered.clone(),
                    stopped: stopped.clone(),
                }],
                peek_timeout: Some(Duration::from_secs(60)),
                ..Default::default()
            },
        ));

        timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("producer should block before aborting the listing");
        list.abort();
        assert!(list.await.expect_err("listing task should be cancelled").is_cancelled());
        timeout(Duration::from_secs(1), stopped.notified())
            .await
            .expect("aborting the listing should drop the blocked producer");
    }

    #[tokio::test]
    async fn list_path_raw_propagates_agreed_callback_failure() {
        let entry = MetaCacheEntry {
            name: "bucket/object".to_owned(),
            metadata: vec![1],
            ..Default::default()
        };
        let result = timeout(
            Duration::from_secs(1),
            list_path_raw(
                CancellationToken::new(),
                ListPathRawOptions {
                    disks: vec![None],
                    min_disks: 1,
                    test_reader_behaviors: vec![TestReaderBehavior::Entries(vec![entry])],
                    agreed: Some(Box::new(|_| Box::pin(async { Err(DiskError::ErasureReadQuorum) }))),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("callback failure must terminate the walk");
        assert_eq!(
            result.expect_err("agreed resolution must not silently omit the key"),
            DiskError::ErasureReadQuorum
        );
    }

    #[tokio::test]
    async fn list_path_raw_cancels_a_blocked_partial_callback() {
        let cancel = CancellationToken::new();
        let callback_started = Arc::new(tokio::sync::Notify::new());
        let callback_started_clone = callback_started.clone();
        let entry = MetaCacheEntry {
            name: "bucket/object-a".to_string(),
            metadata: vec![1],
            ..Default::default()
        };
        let later_entry = MetaCacheEntry {
            name: "bucket/object-b".to_string(),
            metadata: vec![1],
            ..Default::default()
        };
        let list = tokio::spawn(list_path_raw(
            cancel.clone(),
            ListPathRawOptions {
                disks: vec![None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Entries(vec![entry]),
                    TestReaderBehavior::Entries(vec![later_entry]),
                ],
                partial: Some(Box::new(move |_, _| {
                    let callback_started = callback_started_clone.clone();
                    Box::pin(async move {
                        callback_started.notify_one();
                        std::future::pending::<()>().await;
                    })
                })),
                ..Default::default()
            },
        ));

        timeout(Duration::from_secs(1), callback_started.notified())
            .await
            .expect("partial callback should block before cancellation");
        cancel.cancel();

        let result = timeout(Duration::from_secs(1), list)
            .await
            .expect("cancellation should interrupt the blocked partial callback")
            .expect("listing task should not panic");
        assert!(result.is_ok(), "cancellation should stop the listing cleanly, got {result:?}");
    }

    #[tokio::test]
    async fn list_path_raw_cancels_a_blocked_agreed_callback() {
        let cancel = CancellationToken::new();
        let callback_started = Arc::new(tokio::sync::Notify::new());
        let callback_started_clone = callback_started.clone();
        let entry = MetaCacheEntry {
            name: "bucket/object".to_string(),
            metadata: vec![1],
            ..Default::default()
        };
        let list = tokio::spawn(list_path_raw(
            cancel.clone(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::Entries(vec![entry])],
                agreed: Some(Box::new(move |_| {
                    let callback_started = callback_started_clone.clone();
                    Box::pin(async move {
                        callback_started.notify_one();
                        std::future::pending::<()>().await;
                        Ok(())
                    })
                })),
                ..Default::default()
            },
        ));

        timeout(Duration::from_secs(1), callback_started.notified())
            .await
            .expect("agreed callback should block before cancellation");
        cancel.cancel();

        let result = timeout(Duration::from_secs(1), list)
            .await
            .expect("cancellation should interrupt the blocked agreed callback")
            .expect("listing task should not panic");
        assert!(result.is_ok(), "cancellation should stop the listing cleanly, got {result:?}");
    }

    #[tokio::test]
    async fn list_path_raw_cancels_a_blocked_finished_callback_after_quorum_failure() {
        let cancel = CancellationToken::new();
        let callback_started = Arc::new(tokio::sync::Notify::new());
        let callback_started_clone = callback_started.clone();
        let list = tokio::spawn(list_path_raw(
            cancel.clone(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::ProducerError(DiskError::FileAccessDenied)],
                finished: Some(Box::new(move |_| {
                    let callback_started = callback_started_clone.clone();
                    Box::pin(async move {
                        callback_started.notify_one();
                        std::future::pending::<()>().await;
                    })
                })),
                ..Default::default()
            },
        ));

        timeout(Duration::from_secs(1), callback_started.notified())
            .await
            .expect("finished callback should block before cancellation");
        cancel.cancel();

        let result = timeout(Duration::from_secs(1), list)
            .await
            .expect("cancellation should interrupt the blocked finished callback")
            .expect("listing task should not panic");
        assert!(result.is_ok(), "cancellation should stop the listing cleanly, got {result:?}");
    }

    #[tokio::test]
    async fn list_path_raw_cancels_a_blocked_finished_callback_after_tolerated_error() {
        let cancel = CancellationToken::new();
        let callback_started = Arc::new(tokio::sync::Notify::new());
        let callback_started_clone = callback_started.clone();
        let list = tokio::spawn(list_path_raw(
            cancel.clone(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Eof,
                    TestReaderBehavior::Eof,
                    TestReaderBehavior::ProducerError(DiskError::FileAccessDenied),
                ],
                finished: Some(Box::new(move |_| {
                    let callback_started = callback_started_clone.clone();
                    Box::pin(async move {
                        callback_started.notify_one();
                        std::future::pending::<()>().await;
                    })
                })),
                ..Default::default()
            },
        ));

        timeout(Duration::from_secs(1), callback_started.notified())
            .await
            .expect("finished callback should block before cancellation");
        cancel.cancel();

        let result = timeout(Duration::from_secs(1), list)
            .await
            .expect("cancellation should interrupt the blocked finished callback")
            .expect("listing task should not panic");
        assert!(result.is_ok(), "cancellation should stop the listing cleanly, got {result:?}");
    }

    #[tokio::test]
    async fn list_path_raw_ignores_closed_output_stream_after_quorum_eof() {
        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Eof,
                    TestReaderBehavior::Eof,
                    TestReaderBehavior::ProducerError(DiskError::metacache_output_stream_closed()),
                ],
                ..Default::default()
            },
        )
        .await
        .expect("closed metacache output after quorum EOF should not fail listing");
    }

    #[tokio::test]
    async fn list_path_raw_tolerates_concurrent_scan_after_quorum_eof() {
        let result = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Eof,
                    TestReaderBehavior::Eof,
                    TestReaderBehavior::ProducerError(DiskError::DiskOngoingReq),
                ],
                ..Default::default()
            },
        )
        .await;

        assert!(result.is_ok(), "concurrent scan after quorum EOF should not fail listing");
    }

    #[tokio::test]
    async fn list_path_raw_returns_timeout_when_producer_fails_after_partial_entry() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen.clone();
        let claim_tracker = FallbackClaimTracker::default();

        let err = list_path_raw_with_claim_tracker(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::PartialThenTimeout(vec![MetaCacheEntry {
                    name: "bucket/object".to_string(),
                    metadata: vec![1, 2, 3],
                    cached: None,
                    reusable: false,
                }])],
                test_fallback_reader_behaviors: vec![TestReaderBehavior::Entries(vec![fallback_test_entry()])],
                agreed: Some(Box::new(move |entry: MetaCacheEntry| {
                    let seen = seen_clone.clone();
                    Box::pin(async move {
                        seen.lock().expect("seen mutex poisoned").push(entry.name);
                        Ok(())
                    })
                })),
                ..Default::default()
            },
            claim_tracker.clone(),
            None,
        )
        .await
        .expect_err("producer timeout after partial output must fail the listing");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(seen.lock().expect("seen mutex poisoned").as_slice(), &["bucket/object".to_string()]);
        assert!(
            claim_tracker.claimed_keys().await.is_empty(),
            "fallback must not append a second metacache stream after partial output"
        );
    }

    #[tokio::test]
    async fn list_path_raw_does_not_try_second_fallback_after_partial_fallback_output() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = seen.clone();
        let claim_tracker = FallbackClaimTracker::default();

        let err = list_path_raw_with_claim_tracker(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::PrimaryErrorThenFallback(DiskError::DiskNotFound)],
                test_fallback_reader_behaviors: vec![
                    TestReaderBehavior::PartialThenTimeout(vec![MetaCacheEntry {
                        name: "bucket/partial-fallback".to_string(),
                        metadata: vec![1, 2, 3],
                        cached: None,
                        reusable: false,
                    }]),
                    TestReaderBehavior::Entries(vec![fallback_test_entry()]),
                ],
                agreed: Some(Box::new(move |entry: MetaCacheEntry| {
                    let seen = seen_clone.clone();
                    Box::pin(async move {
                        seen.lock().expect("seen mutex poisoned").push(entry.name);
                        Ok(())
                    })
                })),
                ..Default::default()
            },
            claim_tracker.clone(),
            None,
        )
        .await
        .expect_err("a fallback timeout after partial output must fail the listing");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(
            seen.lock().expect("seen mutex poisoned").as_slice(),
            &["bucket/partial-fallback".to_string()]
        );
        assert_eq!(claim_tracker.claimed_keys().await.len(), 1, "a second fallback must not be claimed");
    }

    #[tokio::test]
    async fn list_path_raw_continues_after_single_disk_delete_marker_gap() {
        fn object_entry(name: &str, version_id: &str) -> MetaCacheEntry {
            let mut meta = FileMeta::default();
            let mut fi = FileInfo::new(name, 1, 1);
            fi.version_id = Some(Uuid::parse_str(version_id).expect("test version id should parse"));
            fi.mod_time = Some(OffsetDateTime::now_utc());
            meta.add_version(fi).expect("object metadata should be valid");
            MetaCacheEntry {
                name: name.to_string(),
                metadata: meta.marshal_msg().expect("object metadata should encode"),
                cached: Some(meta),
                reusable: false,
            }
        }

        fn delete_marker_entry(name: &str, version_id: &str) -> MetaCacheEntry {
            let mut meta = FileMeta::default();
            meta.add_version(FileInfo {
                deleted: true,
                version_id: Some(Uuid::parse_str(version_id).expect("test version id should parse")),
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            })
            .expect("delete marker metadata should be valid");
            MetaCacheEntry {
                name: name.to_string(),
                metadata: meta.marshal_msg().expect("delete marker metadata should encode"),
                cached: Some(meta),
                reusable: false,
            }
        }

        let visible_before = object_entry("object-000003", "11111111-1111-1111-1111-111111111111");
        let hidden_delete = delete_marker_entry("object-000004", "22222222-2222-2222-2222-222222222222");
        let visible_after = object_entry("object-000005", "33333333-3333-3333-3333-333333333333");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let agreed_seen = seen.clone();
        let partial_seen = seen.clone();

        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None, None],
                min_disks: 2,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Entries(vec![visible_before.clone(), hidden_delete, visible_after.clone()]),
                    TestReaderBehavior::Entries(vec![visible_before.clone(), visible_after.clone()]),
                    TestReaderBehavior::Entries(vec![visible_before.clone(), visible_after.clone()]),
                    TestReaderBehavior::Entries(vec![visible_before, visible_after]),
                ],
                agreed: Some(Box::new(move |entry| {
                    let seen = agreed_seen.clone();
                    Box::pin(async move {
                        seen.lock().expect("seen mutex poisoned").push(entry.name);
                        Ok(())
                    })
                })),
                partial: Some(Box::new(move |entries, _| {
                    let seen = partial_seen.clone();
                    Box::pin(async move {
                        if let Some(entry) = entries.resolve(MetadataResolutionParams {
                            obj_quorum: 2,
                            requested_versions: 1,
                            bucket: "bucket".to_string(),
                            ..Default::default()
                        }) {
                            seen.lock().expect("seen mutex poisoned").push(entry.name);
                        }
                    })
                })),
                ..Default::default()
            },
        )
        .await
        .expect("single-disk delete marker gap should not end listing");

        assert_eq!(
            seen.lock().expect("seen mutex poisoned").as_slice(),
            &["object-000003".to_string(), "object-000005".to_string()]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn scan_progress_keeps_delayed_first_entry_alive() {
        let (reader, writer) = tokio::io::duplex(256);
        let mut reader = MetacacheReader::new(reader);
        let (progress, mut observed) = tokio::sync::watch::channel(());
        let producer = tokio::spawn(async move {
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(6)).await;
                progress.send_replace(());
            }
            let mut writer = MetacacheWriter::new(writer);
            writer
                .write_obj(&MetaCacheEntry {
                    name: "object".to_string(),
                    ..Default::default()
                })
                .await
                .expect("delayed entry");
            writer.close().await.expect("delayed stream trailer");
        });
        let began = Instant::now();
        let outcome =
            peek_with_scan_progress(&CancellationToken::new(), &mut reader, Duration::from_secs(10), &mut observed).await;
        assert!(matches!(outcome, PeekOutcome::Ready(Some(entry)) if entry.name == "object"));
        assert_eq!(began.elapsed(), Duration::from_secs(18));
        producer.await.expect("producer should complete");
    }

    #[tokio::test(start_paused = true)]
    async fn scan_progress_preserves_a_partially_received_entry() {
        use tokio::io::AsyncWriteExt;

        let expected = MetaCacheEntry {
            name: "partial-object".to_string(),
            metadata: vec![7; 256 * 1024],
            ..Default::default()
        };
        let mut encoded = Vec::new();
        let mut encoder = MetacacheWriter::new(&mut encoded);
        encoder.write_obj(&expected).await.expect("encode partial stream fixture");
        encoder.close().await.expect("encode stream trailer");
        drop(encoder);
        let (reader, mut writer) = tokio::io::duplex(1024);
        let mut reader = MetacacheReader::new(reader);
        let (progress, mut observed) = tokio::sync::watch::channel(());
        let producer = tokio::spawn(async move {
            let split = encoded.len() / 2;
            writer.write_all(&encoded[..split]).await.expect("first half of stream");
            tokio::time::sleep(Duration::from_secs(6)).await;
            progress.send_replace(());
            tokio::time::sleep(Duration::from_secs(6)).await;
            writer.write_all(&encoded[split..]).await.expect("second half of stream");
            writer.shutdown().await.expect("stream shutdown");
        });
        let outcome =
            peek_with_scan_progress(&CancellationToken::new(), &mut reader, Duration::from_secs(10), &mut observed).await;
        match outcome {
            PeekOutcome::Ready(Some(entry)) => {
                assert_eq!(entry.name, expected.name);
                assert_eq!(entry.metadata, expected.metadata);
            }
            other => panic!("expected complete partial entry, got {other:?}"),
        }
        producer.await.expect("partial stream producer should complete");
    }

    #[tokio::test(start_paused = true)]
    async fn scan_progress_stops_extending_wait_when_scan_stalls() {
        let (_writer, reader) = tokio::io::duplex(256);
        let mut reader = MetacacheReader::new(reader);
        let (progress, mut observed) = tokio::sync::watch::channel(());
        let producer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(6)).await;
            progress.send_replace(());
            std::future::pending::<()>().await;
        });
        let began = Instant::now();
        let outcome =
            peek_with_scan_progress(&CancellationToken::new(), &mut reader, Duration::from_secs(10), &mut observed).await;
        assert!(matches!(outcome, PeekOutcome::TimedOut));
        assert_eq!(began.elapsed(), Duration::from_secs(16));
        producer.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn scan_progress_cannot_delay_request_cancellation() {
        let (_writer, reader) = tokio::io::duplex(256);
        let mut reader = MetacacheReader::new(reader);
        let (progress, mut observed) = tokio::sync::watch::channel(());
        let cancel = CancellationToken::new();
        let producer_cancel = cancel.clone();
        let producer = tokio::spawn(async move {
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_secs(6)).await;
                progress.send_replace(());
            }
            producer_cancel.cancel();
        });
        let outcome = peek_with_scan_progress(&cancel, &mut reader, Duration::from_secs(10), &mut observed).await;
        assert!(matches!(outcome, PeekOutcome::Cancelled));
        producer.await.expect("producer should complete");
    }

    #[tokio::test(start_paused = true)]
    async fn scan_progress_channel_close_preserves_silent_reader_timeout() {
        let (_writer, reader) = tokio::io::duplex(256);
        let mut reader = MetacacheReader::new(reader);
        let (progress, mut observed) = tokio::sync::watch::channel(());
        drop(progress);
        let outcome =
            peek_with_scan_progress(&CancellationToken::new(), &mut reader, Duration::from_secs(10), &mut observed).await;
        assert!(matches!(outcome, PeekOutcome::TimedOut));
    }

    #[tokio::test]
    async fn peek_with_timeout_times_out_on_silent_reader() {
        let (_writer, reader) = tokio::io::duplex(64);
        let mut reader = MetacacheReader::new(reader);
        let cancel = CancellationToken::new();

        let outcome = peek_with_timeout(&cancel, &mut reader, Duration::from_millis(20)).await;
        assert!(matches!(outcome, PeekOutcome::TimedOut));
    }

    #[tokio::test]
    async fn peek_with_timeout_stops_immediately_when_cancelled() {
        struct PendingReader(Arc<tokio::sync::Notify>);

        impl AsyncRead for PendingReader {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                self.get_mut().0.notify_one();
                std::task::Poll::Pending
            }
        }

        let entered = Arc::new(tokio::sync::Notify::new());
        let mut reader = MetacacheReader::new(PendingReader(entered.clone()));
        let cancel = CancellationToken::new();
        let wait_cancel = cancel.clone();

        let wait = tokio::spawn(async move { peek_with_timeout(&wait_cancel, &mut reader, Duration::from_secs(60)).await });
        timeout(Duration::from_secs(1), entered.notified())
            .await
            .expect("peek should block before cancellation");
        cancel.cancel();

        let outcome = timeout(Duration::from_secs(1), wait)
            .await
            .expect("cancellation should interrupt the pending peek")
            .expect("peek task should not panic");
        assert!(matches!(outcome, PeekOutcome::Cancelled));
    }

    #[tokio::test]
    async fn peek_with_timeout_reads_entry_before_deadline() {
        let (reader, writer) = tokio::io::duplex(256);
        let mut metacache_reader = MetacacheReader::new(reader);
        let cancel = CancellationToken::new();

        tokio::spawn(async move {
            let mut writer = MetacacheWriter::new(writer);
            let entry = MetaCacheEntry {
                name: "bucket/object".to_string(),
                metadata: vec![1, 2, 3],
                cached: None,
                reusable: false,
            };
            writer.write(&[entry]).await.expect("entry should be written");
            writer.close().await.expect("writer should close");
        });

        let outcome = peek_with_timeout(&cancel, &mut metacache_reader, Duration::from_secs(1)).await;
        match outcome {
            PeekOutcome::Ready(Some(entry)) => assert_eq!(entry.name, "bucket/object"),
            other => panic!("expected ready entry, got {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn directory_progress_extends_peek_for_forward_positions_only() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::time::sleep;

        let (reader, writer) = tokio::io::duplex(256);
        let mut reader = MetacacheReader::new(reader);
        let producer = tokio::spawn(async move {
            let mut writer = MetacacheWriter::new(writer);
            for (delay, directory) in [(6, "a/"), (6, "b/"), (6, "a/"), (2, "b/")] {
                sleep(Duration::from_secs(delay)).await;
                writer
                    .write_obj(&MetaCacheEntry {
                        metadata: directory.as_bytes().to_vec(),
                        ..Default::default()
                    })
                    .await
                    .expect("progress record should be written");
            }
            // Hold the stream open to exercise the peek deadline rather than EOF.
            std::future::pending::<()>().await;
        });
        let count = Arc::new(AtomicUsize::new(0));
        let report: DirectoryWalkProgress = Arc::new({
            let count = Arc::clone(&count);
            move || {
                count.fetch_add(1, Ordering::Relaxed);
            }
        });

        let began = Instant::now();
        let mut last_dir = String::new();
        let outcome =
            peek_past_directory_progress(&CancellationToken::new(), &mut reader, Duration::from_secs(10), &mut last_dir, &report)
                .await;
        producer.abort();

        assert!(matches!(outcome, PeekOutcome::TimedOut));
        assert!((Duration::from_secs(22)..Duration::from_secs(23)).contains(&began.elapsed()));
        assert_eq!(count.load(Ordering::Relaxed), 2);
        assert_eq!(last_dir, "b/");
    }

    #[tokio::test]
    async fn directory_progress_does_not_replace_same_name_metadata() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (reader, writer) = tokio::io::duplex(256);
        let mut reader = MetacacheReader::new(reader);
        let producer = tokio::spawn(async move {
            let mut writer = MetacacheWriter::new(writer);
            writer
                .write_obj(&MetaCacheEntry {
                    metadata: b"prefix/".to_vec(),
                    ..Default::default()
                })
                .await
                .expect("progress record should be written");
            writer
                .write_obj(&MetaCacheEntry {
                    name: "prefix/".to_owned(),
                    metadata: vec![1, 2, 3],
                    ..Default::default()
                })
                .await
                .expect("object metadata should be written");
            writer.close().await.expect("writer should close");
        });
        let count = Arc::new(AtomicUsize::new(0));
        let report: DirectoryWalkProgress = Arc::new({
            let count = Arc::clone(&count);
            move || {
                count.fetch_add(1, Ordering::Relaxed);
            }
        });

        let outcome = peek_past_directory_progress(
            &CancellationToken::new(),
            &mut reader,
            Duration::from_secs(1),
            &mut String::new(),
            &report,
        )
        .await;
        let PeekOutcome::Ready(Some(entry)) = outcome else {
            panic!("expected object metadata, got {outcome:?}");
        };
        producer.await.expect("producer should complete");

        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(entry.name, "prefix/");
        assert_eq!(entry.metadata, [1, 2, 3]);
    }

    #[tokio::test]
    async fn list_path_raw_propagates_producer_access_denied() {
        let err = list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None],
                min_disks: 1,
                test_reader_behaviors: vec![TestReaderBehavior::ProducerError(DiskError::FileAccessDenied)],
                ..Default::default()
            },
        )
        .await
        .expect_err("producer access failure must not be treated as an empty listing");

        assert_eq!(err, DiskError::FileAccessDenied);
    }

    #[tokio::test]
    async fn list_path_raw_demotes_current_and_agreed_peers_across_cascading_smaller_keys() {
        fn make_entry(name: &str, vid: u128, etag: &str) -> MetaCacheEntry {
            let mut meta = FileMeta::default();
            let mut fi = FileInfo::new(name, 2, 2);
            fi.version_id = Some(Uuid::from_u128(vid));
            fi.mod_time = Some(OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp"));
            fi.metadata.insert("etag".to_string(), etag.to_string());
            meta.add_version(fi).expect("add version");
            MetaCacheEntry {
                name: name.to_string(),
                metadata: meta.marshal_msg().expect("marshal metadata"),
                cached: None,
                reusable: false,
            }
        }

        // Round 1: Disks 0 and 1 BOTH start at "key-d" and strictly agree, populating `current_idx = Some(0)`
        // and `top_entries[1] = Some(key-d)`. Disk 2 then yields "key-b" (< "key-d"), forcing demotion of
        // BOTH `current_idx` (`pending_entries[0]`) AND `top_entries[1]` (`pending_entries[1]`).
        // Disk 3 then yields "key-a" (< "key-b"), forcing a second cascading demotion of Disk 2 to `pending_entries[2]`.
        // Later at "key-e", all 4 disks present the same name, version_id, and mod_time, but Disk 2 has a different
        // ETag ("etag-e2" vs "etag-e1"), proving `matches_strict` routes all 4 replicas to `partial` instead of `agreed`.
        let k_a = make_entry("key-a", 1, "etag-a");
        let k_b = make_entry("key-b", 2, "etag-b");
        let k_d = make_entry("key-d", 4, "etag-d");
        let k_e_v1 = make_entry("key-e", 5, "etag-e1");
        let k_e_v2 = make_entry("key-e", 5, "etag-e2");

        let disk0 = vec![k_d.clone(), k_e_v1.clone()];
        let disk1 = vec![k_d.clone(), k_e_v1.clone()];
        let disk2 = vec![k_b.clone(), k_d.clone(), k_e_v2];
        let disk3 = vec![k_a, k_b, k_d, k_e_v1];

        let events = Arc::new(Mutex::new(Vec::new()));
        let agreed_events = events.clone();
        let partial_events = events.clone();

        list_path_raw(
            CancellationToken::new(),
            ListPathRawOptions {
                disks: vec![None, None, None, None],
                min_disks: 1,
                test_reader_behaviors: vec![
                    TestReaderBehavior::Entries(disk0),
                    TestReaderBehavior::Entries(disk1),
                    TestReaderBehavior::Entries(disk2),
                    TestReaderBehavior::Entries(disk3),
                ],
                agreed: Some(Box::new(move |entry| {
                    let agreed_events = agreed_events.clone();
                    Box::pin(async move {
                        agreed_events.lock().expect("events lock").push((entry.name, 4usize, true));
                        Ok(())
                    })
                })),
                partial: Some(Box::new(move |entries, _| {
                    let partial_events = partial_events.clone();
                    Box::pin(async move {
                        let present = entries.0.iter().flatten().count();
                        let name = entries
                            .0
                            .iter()
                            .flatten()
                            .next()
                            .expect("at least one entry in partial")
                            .name
                            .clone();
                        partial_events.lock().expect("events lock").push((name, present, false));
                    })
                })),
                ..Default::default()
            },
        )
        .await
        .expect("cascading demotion listing should succeed");

        assert_eq!(
            events.lock().expect("events lock").as_slice(),
            &[
                ("key-a".to_string(), 1, false),
                ("key-b".to_string(), 2, false),
                ("key-d".to_string(), 4, true),
                ("key-e".to_string(), 4, false),
            ],
            "cascading demotions must preserve pending_entries from both current_idx and top_entries, and 4-disk ETag divergence must take partial"
        );
    }

    #[tokio::test]
    async fn list_path_raw_seeded_multi_disk_streams_match_reference_oracle() {
        type Step = (String, Vec<Option<String>>, bool);

        fn make_entry(name: &str, variant: u64) -> MetaCacheEntry {
            if name.ends_with('/') {
                return MetaCacheEntry {
                    name: name.to_string(),
                    metadata: Vec::new(),
                    cached: None,
                    reusable: false,
                };
            }
            let mut meta = FileMeta::default();
            let mut fi = FileInfo::new(name, 2, 2);
            fi.version_id = Some(Uuid::from_u128(1));
            fi.mod_time = Some(OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp"));
            fi.metadata.insert("etag".to_string(), format!("etag-{variant}"));
            meta.add_version(fi).expect("add version");
            MetaCacheEntry {
                name: name.to_string(),
                metadata: meta.marshal_msg().expect("marshal metadata"),
                cached: None,
                reusable: false,
            }
        }

        fn describe_entry(entry: &MetaCacheEntry) -> String {
            if entry.is_dir() {
                return format!("{}:0", entry.name);
            }
            let fi = entry.to_fileinfo("bucket").expect("decode test entry");
            let etag = fi.metadata.get("etag").expect("etag present");
            let v = etag.strip_prefix("etag-").expect("etag prefix");
            format!("{}:{v}", entry.name)
        }

        let universe = ["a", "a/", "a/b", "a/b/", "a/c", "a0", "b", "b/", "b/1", "c", "d/", "e"];

        // Deterministic LCG seed using high bits across 24 random 4-disk stream schedules.
        let mut seed = 0x5eed_cafe_1234_5678_u64;
        let mut next_rand = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            seed >> 33
        };

        let mut total_agreed = 0usize;
        let mut total_partial = 0usize;
        let mut total_preserved_all_four = 0usize;

        for round in 0..24 {
            let preserve_replica_metadata = round % 3 == 0;
            let mut disk_streams: Vec<Vec<MetaCacheEntry>> = vec![Vec::new(); 4];
            let mut expected_steps: Vec<Step> = Vec::new();

            for &key in &universe {
                // High-bit mask in 1..=15; force mask 15 on every 4th key so 4-disk agreement/divergence is heavily exercised.
                let mask = if next_rand() % 4 == 0 {
                    0b1111_u64
                } else {
                    (next_rand() % 15) + 1
                };
                let mut slot_variants: Vec<Option<u64>> = Vec::with_capacity(4);
                let mut first_variant = None;
                let mut all_present_and_equal = true;

                for (disk_idx, stream) in disk_streams.iter_mut().enumerate() {
                    if (mask & (1_u64 << disk_idx)) != 0 {
                        // Directory entries carry no metadata, so their variant is always 0.
                        let v = if key.ends_with('/') {
                            first_variant = Some(0);
                            0
                        } else if first_variant.is_none() || (next_rand() % 4 != 0) {
                            let v = first_variant.unwrap_or_else(|| next_rand() % 3);
                            first_variant = Some(v);
                            v
                        } else {
                            all_present_and_equal = false;
                            (first_variant.unwrap_or(0) + 1) % 3
                        };
                        stream.push(make_entry(key, v));
                        slot_variants.push(Some(v));
                    } else {
                        all_present_and_equal = false;
                        slot_variants.push(None);
                    }
                }

                let expect_agreed = all_present_and_equal && !preserve_replica_metadata;
                if expect_agreed {
                    total_agreed += 1;
                } else {
                    total_partial += 1;
                    if all_present_and_equal && preserve_replica_metadata {
                        total_preserved_all_four += 1;
                    }
                }
                let expected_slots = slot_variants
                    .into_iter()
                    .map(|opt| opt.map(|v| format!("{key}:{v}")))
                    .collect();
                expected_steps.push((key.to_string(), expected_slots, expect_agreed));
            }

            let observed: Arc<Mutex<Vec<Step>>> = Arc::new(Mutex::new(Vec::new()));
            let agreed_obs = observed.clone();
            let partial_obs = observed.clone();

            list_path_raw(
                CancellationToken::new(),
                ListPathRawOptions {
                    disks: vec![None; 4],
                    min_disks: 1,
                    preserve_replica_metadata,
                    test_reader_behaviors: disk_streams.into_iter().map(TestReaderBehavior::Entries).collect(),
                    agreed: Some(Box::new(move |entry| {
                        let agreed_obs = agreed_obs.clone();
                        let desc = describe_entry(&entry);
                        let name = entry.name;
                        Box::pin(async move {
                            agreed_obs.lock().expect("obs lock").push((name, vec![Some(desc); 4], true));
                            Ok(())
                        })
                    })),
                    partial: Some(Box::new(move |entries, _| {
                        let partial_obs = partial_obs.clone();
                        let name = entries
                            .0
                            .iter()
                            .flatten()
                            .next()
                            .expect("partial must contain at least one entry")
                            .name
                            .clone();
                        let slots = entries
                            .0
                            .iter()
                            .map(|opt| opt.as_ref().map(describe_entry))
                            .collect::<Vec<_>>();
                        Box::pin(async move {
                            partial_obs.lock().expect("obs lock").push((name, slots, false));
                        })
                    })),
                    ..Default::default()
                },
            )
            .await
            .expect("seeded list_path_raw must succeed");

            assert_eq!(
                *observed.lock().expect("obs lock"),
                expected_steps,
                "round={round}, preserve_replica_metadata={preserve_replica_metadata}"
            );
        }

        assert!(total_agreed > 0, "seeded schedule must exercise agreed fast-path");
        assert!(total_partial > 0, "seeded schedule must exercise partial path");
        assert!(
            total_preserved_all_four > 0,
            "seeded schedule must exercise preserve_replica_metadata on 4-disk agreement"
        );
    }
}

#[cfg(test)]
mod directory_progress_properties {
    use super::*;
    use proptest::prelude::*;
    use rustfs_filemeta::MetacacheWriter;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn progress_observer() -> (Arc<AtomicUsize>, DirectoryWalkProgress) {
        let count = Arc::new(AtomicUsize::new(0));
        let observe = Arc::clone(&count);
        let report = Arc::new(move || {
            observe.fetch_add(1, Ordering::Relaxed);
        });
        (count, report)
    }

    fn ordinary_entry(name: &str, metadata: Vec<u8>) -> MetaCacheEntry {
        MetaCacheEntry {
            name: name.to_owned(),
            metadata,
            ..Default::default()
        }
    }

    async fn stream(entries: &[MetaCacheEntry], close: bool) -> Vec<u8> {
        let mut wire = Vec::new();
        let mut writer = MetacacheWriter::new(&mut wire);
        for entry in entries {
            writer.write_obj(entry).await.expect("write metacache record");
        }
        if close {
            writer.close().await.expect("close metacache stream");
        }
        wire
    }

    async fn next_entry(reader: &mut MetacacheReader<&[u8]>, cursor: &mut String, report: &DirectoryWalkProgress) -> PeekOutcome {
        peek_past_directory_progress(&CancellationToken::new(), reader, Duration::from_secs(1), cursor, report).await
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn directory_progress_prop_rejects_malformed_records_without_consuming_object_rows(
            metadata in prop_oneof![
                Just(Vec::new()),
                "[a-z]{1,30}".prop_map(String::into_bytes),
                "/[a-z]{0,30}/".prop_map(String::into_bytes),
                "[a-z]{1,30}//child/".prop_map(String::into_bytes),
                prop::sample::select(vec![b"./".to_vec(), b"a/../b/".to_vec(), b"a/\0b/".to_vec()]),
                prop::collection::vec(any::<u8>(), 0..128).prop_map(|mut bytes| {
                    bytes.extend_from_slice(b"\xff/");
                    bytes
                }),
            ],
            trailing_metadata in prop::collection::vec(any::<u8>(), 0..128),
        ) {
            tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
                let first = ordinary_entry("first/", metadata.clone());
                let last = ordinary_entry("last", trailing_metadata);
                let malformed = ordinary_entry("", metadata);
                let wire = stream(&[first.clone(), malformed, last.clone()], true).await;
                let mut reader = MetacacheReader::new(wire.as_slice());
                let (count, report) = progress_observer();
                let mut cursor = "known/".to_owned();

                let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                prop_assert!(matches!(outcome, PeekOutcome::Ready(Some(entry)) if entry == first));
                let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                prop_assert!(matches!(outcome, PeekOutcome::Error(rustfs_filemeta::Error::FileCorrupt)));
                prop_assert_eq!(count.load(Ordering::Relaxed), 0);
                prop_assert_eq!(cursor.as_str(), "known/");
                let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                prop_assert!(matches!(outcome, PeekOutcome::Ready(Some(entry)) if entry == last));
                Ok(())
            })?;
        }

        #[test]
        fn directory_progress_prop_accepts_wire_boundaries_and_fails_truncated_records(
            len in prop::sample::select(vec![2usize, 3, 254, 255, 256, 257, 1023, 1024, 1025]),
            cut in any::<usize>(),
        ) {
            tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
                let directory = format!("{}{}", "x".repeat(len % 2), "x/".repeat(len / 2));
                let first = ordinary_entry("first", vec![1, 2, 3]);
                let progress = ordinary_entry("", directory.as_bytes().to_vec());
                let last = ordinary_entry("last/", directory.as_bytes().to_vec());
                let before = stream(std::slice::from_ref(&first), false).await.len();
                let with_progress = stream(&[first.clone(), progress.clone()], false).await;
                let frame_len = with_progress.len() - before;

                for partial in [1, 1 + cut % (frame_len - 1), frame_len - 1] {
                    let mut reader = MetacacheReader::new(&with_progress[..before + partial]);
                    let (count, report) = progress_observer();
                    let mut cursor = String::new();
                    let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                    prop_assert!(matches!(outcome, PeekOutcome::Ready(Some(entry)) if entry == first));
                    let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                    prop_assert!(matches!(outcome, PeekOutcome::Error(rustfs_filemeta::Error::FileCorrupt)));
                    prop_assert_eq!(count.load(Ordering::Relaxed), 0);
                    prop_assert!(cursor.is_empty());
                }

                let wire = stream(&[first.clone(), progress, last.clone()], true).await;
                let mut reader = MetacacheReader::new(wire.as_slice());
                let (count, report) = progress_observer();
                let mut cursor = String::new();
                let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                prop_assert!(matches!(outcome, PeekOutcome::Ready(Some(entry)) if entry == first));
                let outcome = next_entry(&mut reader, &mut cursor, &report).await;
                prop_assert!(matches!(outcome, PeekOutcome::Ready(Some(entry)) if entry == last));
                prop_assert_eq!(count.load(Ordering::Relaxed), 1);
                prop_assert_eq!(cursor, directory);
                Ok(())
            })?;
        }
    }
}
