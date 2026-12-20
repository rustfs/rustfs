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
use crate::app::object::GetObjectBody;
use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt};
use rustfs_gateway_stream::ByteStream;
use rustfs_lock::NamespaceLockGuard;
use rustfs_s3express::encryption::WrappedSegmentKey;
use std::ops::Range;
use transaction::{check_guard, object_lock};

struct Reader {
    store: Arc<ECStore>,
    engine: Arc<ExpressEngine>,
    guards: Vec<NamespaceLockGuard>,
    bucket: Uuid,
    object: Uuid,
    zone: String,
    pools: Vec<Uuid>,
    policy_epoch: u64,
    tail: std::collections::BTreeSet<Uuid>,
}

// Only direct leaves of the active tail can participate in a future seal.
// Select before expanding old pages, so a large GET cannot evict the tail
// by admitting every historical frame to the cache.
fn tail_attempts(parts: &[PhysicalSegmentRef], count: u32) -> std::collections::BTreeSet<Uuid> {
    let Some(n) = usize::try_from(count).ok().and_then(|n| n.checked_sub(1)) else {
        return Default::default();
    };
    parts
        .iter()
        .rev()
        .take(n % manifest::WIDTH + 1)
        .take_while(|p| !manifest::is_page(p))
        .filter(|p| p.layout_gen == 2 && p.inline_bytes.is_none())
        .map(|p| p.attempt_id)
        .collect()
}

pub(crate) struct ReadSnapshot {
    reader: Arc<Reader>,
    pub(crate) entry: DirectoryObjectEntry,
    /// Zero-based logical part ordinal of the first retained segment.
    pub(crate) first_part: usize,
}

fn select_range(size: u64, range: Option<(u64, u64)>) -> Result<Range<u64>, ExpressError> {
    let Some((start, end)) = range else { return Ok(0..size) };
    if start > end || start >= size {
        return Err(ExpressError::Custom {
            status: 416,
            code: "InvalidRange".into(),
            message: "The requested range is not satisfiable".into(),
        });
    }
    Ok(start..size.min(end.saturating_add(1)))
}

type LockHint = (Uuid, Uuid, u64, std::collections::BTreeSet<Uuid>);

fn current_entry(engine: &ExpressEngine, bucket_name: &str, key: &str) -> Result<LockHint, ExpressError> {
    let sm = engine.state.read();
    let bucket = active_bucket(&sm, bucket_name)?;
    sm.require_available_key(bucket.bucket_instance_id, key)?;
    let object = bucket
        .objects
        .get(key)
        .ok_or_else(|| ExpressError::NoSuchKey(key.to_owned()))?;
    Ok((
        bucket.bucket_instance_id,
        object.object_id,
        object.content_gen,
        object.segments.iter().map(|s| s.pool_uuid).collect(),
    ))
}

// A local hit only identifies which locks to acquire. A miss is not an
// authoritative negative, and every hit is revalidated under the locks.
pub(super) async fn entry_for_lock(
    engine: &ExpressEngine,
    bucket_name: &str,
    key: &str,
    refresh: impl std::future::Future<Output = Result<(), ExpressError>>,
) -> Result<LockHint, ExpressError> {
    match current_entry(engine, bucket_name, key) {
        Err(ExpressError::NoSuchBucket(_) | ExpressError::NoSuchKey(_)) => {
            refresh.await?;
            current_entry(engine, bucket_name, key)
        }
        result => result,
    }
}

impl ExpressUsecase {
    pub(crate) async fn read_snapshot(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
    ) -> Result<ReadSnapshot, ExpressError> {
        Self::read_snapshot_for_get(context, bucket_name, key, None, |_| None).await
    }

    pub(crate) async fn read_snapshot_for_get(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        part_number: Option<i32>,
        range_for_size: impl Fn(u64) -> Option<(u64, u64)>,
    ) -> Result<ReadSnapshot, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let mut extra_pools = std::collections::BTreeSet::new();
        'admission: for _ in 0..3 {
            let (bucket_id, object_id, content_gen, mut pools) =
                entry_for_lock(&engine, bucket_name, key, sync_from_ecstore(&store, &engine)).await?;
            pools.append(&mut extra_pools);
            let mut guards = Vec::with_capacity(pools.len());
            for &pool in &pools {
                let lock = match object_lock(&store, &engine, pool, bucket_id, object_id).await {
                    Ok(lock) => lock,
                    Err(err) => {
                        // A stale hint can name a pool retired since the last local refresh.
                        drop(guards);
                        sync_from_ecstore(&store, &engine).await?;
                        let (bucket, object, generation, _) = current_entry(&engine, bucket_name, key)?;
                        if (bucket, object, generation) == (bucket_id, object_id, content_gen) {
                            return Err(err);
                        }
                        continue 'admission;
                    }
                };
                let guard = lock
                    .get_read_lock(Duration::from_secs(30))
                    .await
                    .map_err(|e| ExpressError::ServiceUnavailable(format!("Express snapshot contention: {e}")))?;
                guards.push(guard);
            }
            // A removal may have finished after lookup. Re-select under the guard.
            sync_from_ecstore(&store, &engine).await?;
            guards.iter().try_for_each(check_guard)?;
            let (mut entry, zone, allowed, policy_epoch) = {
                let sm = engine.state.read();
                let bucket = active_bucket(&sm, bucket_name)?;
                sm.require_available_key(bucket.bucket_instance_id, key)?;
                let entry = bucket
                    .objects
                    .get(key)
                    .ok_or_else(|| ExpressError::NoSuchKey(key.to_owned()))?;
                if bucket.bucket_instance_id != bucket_id || entry.object_id != object_id || entry.content_gen != content_gen {
                    continue;
                }
                (
                    entry.clone(),
                    bucket.zone_id.clone(),
                    bucket.allowed_pool_uuids.clone(),
                    bucket.config_generation,
                )
            };
            // Recompute suffixes and ordinals on each admission attempt. The
            // gateway evaluates preconditions and rejects malformed selectors
            // against this same generation, in its original protocol order.
            let window = match (part_number, range_for_size(entry.logical_size)) {
                (None, Some((start, end))) => manifest::ReadWindow::Bytes(start..end.saturating_add(1)),
                (Some(n), None) if n > 0 => manifest::ReadWindow::Part(
                    usize::try_from(n - 1).map_err(|_| ExpressError::InternalError("Invalid part ordinal".into()))?,
                ),
                _ => manifest::ReadWindow::All,
            };
            let tail = if sealed_pages_enabled() {
                tail_attempts(&entry.segments, entry.part_count)
            } else {
                Default::default()
            };
            let first_part = manifest::expand(&store, &engine, bucket_id, &zone, &allowed, &mut entry, window).await?;
            guards.iter().try_for_each(check_guard)?;
            // A page can span old and new pools after expansion. Reacquire
            // in UUID order and revalidate before touching any data segment.
            if entry.segments.iter().any(|s| !pools.contains(&s.pool_uuid)) {
                extra_pools.extend(entry.segments.iter().map(|s| s.pool_uuid));
                continue;
            }
            return Ok(ReadSnapshot {
                reader: Arc::new(Reader {
                    store,
                    engine: Arc::clone(&engine),
                    guards,
                    bucket: bucket_id,
                    object: object_id,
                    zone,
                    pools: allowed,
                    policy_epoch,
                    tail,
                }),
                entry,
                first_part,
            });
        }
        Err(ExpressError::ServiceUnavailable("Express object changed during read admission".into()))
    }
}

fn verify_legacy_digest(bytes: &[u8], expected: &str) -> Result<(), ExpressError> {
    if faster_hex::hex_string(&Sha256::digest(bytes)) != expected {
        return Err(ExpressError::InternalError("Express segment digest mismatch".into()));
    }
    Ok(())
}

impl Reader {
    async fn read(&self, segment: &PhysicalSegmentRef, principal: &str) -> Result<Bytes, ExpressError> {
        self.guards.iter().try_for_each(check_guard)?;
        if manifest::is_page(segment) && !manifest::is_data_page(segment) {
            return Err(ExpressError::ServiceUnavailable("Unexpanded directory index".into()));
        }
        let mut frame = None;
        let bytes = if manifest::is_data_page(segment) {
            let ciphertext = segment
                .inline_bytes
                .clone()
                .ok_or_else(|| ExpressError::ServiceUnavailable("Missing directory frame".into()))?;
            let meta = segment
                .encryption
                .as_ref()
                .ok_or_else(|| ExpressError::ServiceUnavailable("Missing directory frame encryption".into()))?;
            let id = DirectoryEncryptionIdentity {
                bucket_instance_id: self.bucket,
                object_id: self.object,
                segment_id: segment.segment_id,
                attempt_id: segment.attempt_id,
                format_version: meta.format_version,
            };
            let plaintext =
                segment_keys::open(&self.engine.encryption, &id, meta, principal, self.policy_epoch, ciphertext).await?;
            verify_legacy_digest(&plaintext, &segment.sha256_hex)?;
            plaintext
        } else if let Some(inline) = &segment.inline_bytes
            && segment
                .encryption
                .as_ref()
                .is_none_or(|m| m.algorithm == DirectorySseAlgorithm::Aes256)
        {
            verify_legacy_digest(inline, &segment.sha256_hex)?;
            inline.clone()
        } else {
            let data = read_segment_from_pool(&self.store, &self.engine, &self.zone, &self.pools, segment).await?;
            if let Some(meta) = &segment.encryption {
                let id = DirectoryEncryptionIdentity {
                    bucket_instance_id: self.bucket,
                    object_id: self.object,
                    segment_id: segment.segment_id,
                    attempt_id: segment.attempt_id,
                    format_version: meta.format_version,
                };
                if self.tail.contains(&segment.attempt_id) {
                    frame = manifest::capture(self.bucket, self.object, segment, segment.offset_in_object, &data);
                }
                segment_keys::open(&self.engine.encryption, &id, meta, principal, self.policy_epoch, data).await?
            } else {
                verify_legacy_digest(&data, &segment.sha256_hex)?;
                data
            }
        };
        self.guards.iter().try_for_each(check_guard)?;
        if u64::try_from(bytes.len()).ok() != Some(segment.plain_len) {
            return Err(ExpressError::InternalError("Express segment length mismatch".into()));
        }
        if frame.is_some() {
            verify_legacy_digest(&bytes, &segment.sha256_hex)?;
            manifest::remember(frame);
        }
        Ok(Bytes::from(bytes))
    }
}

// Count the entire decrypted segment, including the backing bytes of a Range slice.
// At most 48 KiB of plaintext can be in the ordered window. AES256 alone does
// not establish locality: it can also use the deployment's default KMS key.
const SMALL_SEGMENT_BYTES: u64 = 16 * 1024;
const READ_WINDOW: usize = 3;

fn read_window(segments: &[PhysicalSegmentRef]) -> usize {
    if segments.len() > 1
        && segments.iter().all(|seg| {
            seg.layout_gen == 2
                && (1..=SMALL_SEGMENT_BYTES).contains(&seg.plain_len)
                && seg.inline_bytes.is_none()
                && seg.encryption.as_ref().is_some_and(|meta| {
                    meta.algorithm == DirectorySseAlgorithm::Aes256
                        && meta.format_version == DirectoryEncryptionIdentity::FORMAT_WRAPPED
                        && meta.kms_key_id.is_none()
                        && matches!(meta.wrapped_key.as_ref(), Some(WrappedSegmentKey::Local(_)))
                })
        })
    {
        READ_WINDOW
    } else {
        1
    }
}

fn next_extent(
    segments: &mut impl Iterator<Item = PhysicalSegmentRef>,
    range: &mut Range<u64>,
) -> Result<(PhysicalSegmentRef, Range<u64>), ExpressError> {
    for seg in segments {
        let offset = seg.offset_in_object;
        let end = offset
            .checked_add(seg.plain_len)
            .ok_or_else(|| ExpressError::InternalError("Invalid segment extent".into()))?;
        if end <= range.start {
            continue;
        }
        if offset > range.start {
            break;
        }
        let from = range.start - offset;
        range.start = end.min(range.end);
        return Ok((seg, from..range.start - offset));
    }
    Err(ExpressError::InternalError("Incomplete Express segment manifest".into()))
}

fn ordered_chunks<F: std::future::Future<Output = Result<Bytes, ExpressError>>>(
    segments: Vec<PhysicalSegmentRef>,
    mut range: Range<u64>,
    read: impl Fn(PhysicalSegmentRef) -> F,
    check: impl Fn() -> Result<(), ExpressError>,
) -> impl Stream<Item = Result<Bytes, ExpressError>> {
    let window = read_window(&segments);
    let mut segments = segments.into_iter();
    // Keep manifest errors in order with I/O errors. Never schedule beyond a
    // hole or the end of a range, even if a slot is still available.
    let reads = std::iter::from_fn(move || {
        if range.is_empty() {
            return None;
        }
        let extent = next_extent(&mut segments, &mut range);
        if extent.is_err() {
            range.start = range.end;
        }
        let pending = extent.map(|(seg, slice)| (read(seg), slice));
        Some(async move {
            let (pending, slice) = pending?;
            let bytes = pending.await?;
            let from = usize::try_from(slice.start).map_err(|_| ExpressError::InternalError("Invalid range start".into()))?;
            let to = usize::try_from(slice.end).map_err(|_| ExpressError::InternalError("Invalid range end".into()))?;
            // Detach tiny sub-ranges from large decrypted segments so the multi-MiB/GiB
            // backing allocation is released immediately instead of pinned across slow clients.
            let out = if bytes.len() > 256 * 1024 && to.saturating_sub(from).saturating_mul(4) < bytes.len() {
                Bytes::copy_from_slice(&bytes[from..to])
            } else {
                bytes.slice(from..to)
            };
            Ok::<_, ExpressError>(out)
        })
    });
    // The stream owns every future. A slow consumer bounds completed and
    // pending reads together. Dropping the stream or returning an error cancels both.
    let ordered = Box::pin(futures::stream::iter(reads).buffered(window));
    futures::stream::try_unfold((ordered, check), |(mut ordered, check)| async move {
        let Some(bytes) = ordered.next().await.transpose()? else {
            return Ok(None);
        };
        // A completed read may have waited behind an earlier segment.
        check()?;
        Ok(Some((bytes, (ordered, check))))
    })
}

impl ReadSnapshot {
    fn chunks(&self, range: Range<u64>, principal: &str) -> impl Stream<Item = Result<Bytes, ExpressError>> + Send + 'static {
        let reader = Arc::clone(&self.reader);
        let guard_owner = Arc::clone(&reader);
        let principal: Arc<str> = Arc::from(principal);
        ordered_chunks(
            self.entry.segments.clone(),
            range,
            move |seg| {
                let reader = Arc::clone(&reader);
                let principal = Arc::clone(&principal);
                async move { reader.read(&seg, &principal).await }
            },
            move || guard_owner.guards.iter().try_for_each(check_guard),
        )
    }

    pub(crate) fn stream(&self, range: Option<(u64, u64)>, principal: &str) -> Result<ByteStream, ExpressError> {
        let range = select_range(self.entry.logical_size, range)?;
        let body = GetObjectBody::stream(self.chunks(range, principal));
        match body {
            GetObjectBody::Bytes(bytes) => Ok(ByteStream::from_bytes(bytes)),
            GetObjectBody::Stream(stream) => {
                ByteStream::new(stream).map_err(|e| ExpressError::InternalError(format!("Invalid Express read stream: {e}")))
            }
        }
    }

    // CopyObject and UploadPartCopy are bounded by a single write. GET uses the stream above.
    pub(super) async fn collect(&self, range: Option<(u64, u64)>, principal: &str) -> Result<Vec<u8>, ExpressError> {
        let range = select_range(self.entry.logical_size, range)?;
        let len = range.end - range.start;
        if len > MAX_SINGLE_APPEND_BYTES {
            return Err(ExpressError::EntityTooLarge("Copy exceeds a single write".into()));
        }
        let len_usize = usize::try_from(len).map_err(|_| ExpressError::EntityTooLarge("Copy is too large".into()))?;
        let _mem_lease = acquire_express_memory_lease(len).await?;
        let mut out = Vec::new();
        out.try_reserve(len_usize)
            .map_err(|_| ExpressError::ServiceUnavailable("Insufficient memory for Express copy".into()))?;
        let chunks = self.chunks(range, principal);
        futures::pin_mut!(chunks);
        while let Some(bytes) = chunks.try_next().await? {
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_s3express::encryption::DirectoryObjectEncryptionMeta;
    use std::cell::Cell;

    #[test]
    fn only_direct_tail_leaves_can_be_reused_after_a_read() {
        let mut segments = small_segments(66);
        assert!(tail_attempts(&segments, 0).is_empty());
        assert_eq!(tail_attempts(&segments, 64).len(), 64);
        assert_eq!(tail_attempts(&segments, 65), [segments[65].attempt_id].into());
        assert_eq!(tail_attempts(&segments, 66), [segments[64].attempt_id, segments[65].attempt_id].into());
        segments[64].layout_gen = rustfs_s3express::state::MANIFEST_PAGE_LAYOUT;
        assert_eq!(tail_attempts(&segments, 67), [segments[65].attempt_id].into());
        segments[65].inline_bytes = Some(vec![1, 2]);
        assert!(tail_attempts(&segments, 67).is_empty());
    }

    fn small_segments(count: u32) -> Vec<PhysicalSegmentRef> {
        (0..count)
            .map(|id| PhysicalSegmentRef {
                segment_id: id,
                attempt_id: Uuid::new_v4(),
                pool_uuid: Uuid::from_u128(1),
                set_idx: 0,
                physical_key: format!("part-{id}"),
                layout_gen: 2,
                offset_in_object: u64::from(id) * 2,
                plain_len: 2,
                sha256_hex: String::new(),
                encryption: Some(DirectoryObjectEncryptionMeta {
                    algorithm: DirectorySseAlgorithm::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: false,
                    format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
                    wrapped_key: Some(WrappedSegmentKey::Local(vec![0])),
                    nonce: [0; 12],
                }),
                inline_bytes: None,
            })
            .collect()
    }

    #[test]
    fn read_snapshot_prefetch_requires_only_small_local_segments() {
        let mut segments = small_segments(4);
        assert_eq!(read_window(&segments[..1]), 1);
        segments[3].plain_len = SMALL_SEGMENT_BYTES;
        assert_eq!(read_window(&segments), 3);
        segments[3].plain_len += 1;
        assert_eq!(read_window(&segments), 1);
        segments[3].plain_len = 2;
        segments[3].layout_gen = 1;
        assert_eq!(read_window(&segments), 1);
        segments[3].layout_gen = 2;
        segments[3].inline_bytes = Some(vec![0; 2]);
        assert_eq!(read_window(&segments), 1);
        segments[3].inline_bytes = None;
        segments[3].encryption.as_mut().expect("AES").wrapped_key = Some(WrappedSegmentKey::Kms(vec![0]));
        assert_eq!(read_window(&segments), 1);
        segments[3].encryption = None;
        assert_eq!(read_window(&segments), 1);
    }

    #[tokio::test]
    async fn read_snapshot_prefetch_is_lazy_ordered_and_backpressured() {
        let first = tokio::sync::Notify::new();
        let started = Cell::new(0);
        let mut chunks = Box::pin(ordered_chunks(
            small_segments(5),
            0..10,
            |seg| {
                let (first, started) = (&first, &started);
                async move {
                    started.set(started.get() + 1);
                    if seg.segment_id == 0 {
                        first.notified().await;
                    }
                    Ok(Bytes::from(vec![seg.segment_id as u8; 2]))
                }
            },
            || Ok(()),
        ));
        assert_eq!(started.get(), 0);
        assert!(futures::poll!(chunks.next()).is_pending());
        assert_eq!(started.get(), READ_WINDOW);
        first.notify_one();
        assert_eq!(chunks.next().await, Some(Ok(Bytes::from_static(&[0, 0]))));
        assert_eq!(started.get(), READ_WINDOW);
        for id in 1u8..5 {
            assert_eq!(chunks.next().await, Some(Ok(Bytes::from(vec![id; 2]))));
        }
        assert_eq!(chunks.next().await, None);
    }

    #[tokio::test]
    async fn read_snapshot_range_reads_only_intersecting_segments_and_reports_gaps_in_order() {
        let read = |seg: PhysicalSegmentRef| async move {
            assert!(matches!(seg.segment_id, 1..=3));
            let id = seg.segment_id as u8;
            Ok(Bytes::from(vec![id * 2, id * 2 + 1]))
        };
        let chunks: Vec<_> = ordered_chunks(small_segments(5), 3..7, read, || Ok(()))
            .try_collect()
            .await
            .expect("range");
        assert_eq!(chunks.concat(), [3, 4, 5, 6]);
        let mut broken = small_segments(5);
        broken[2].offset_in_object = 6;
        let mut stream = Box::pin(ordered_chunks(broken, 3..7, read, || Ok(())));
        assert_eq!(stream.next().await, Some(Ok(Bytes::from_static(&[3]))));
        assert!(matches!(stream.next().await, Some(Err(ExpressError::InternalError(_)))));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn read_snapshot_prefetch_checks_locks_again_at_delivery_and_stops_on_first_error() {
        let good = Cell::new(true);
        let mut stream = Box::pin(ordered_chunks(
            small_segments(3),
            0..6,
            |_| async { Ok(Bytes::from_static(b"ab")) },
            || {
                good.get()
                    .then_some(())
                    .ok_or_else(|| ExpressError::ServiceUnavailable("lost".into()))
            },
        ));
        assert!(matches!(stream.next().await, Some(Ok(_))));
        good.set(false);
        assert!(matches!(stream.next().await, Some(Err(ExpressError::ServiceUnavailable(_)))));
        assert!(stream.next().await.is_none());

        let mut stream = Box::pin(ordered_chunks(
            small_segments(3),
            0..6,
            |seg| async move {
                if seg.segment_id != 0 {
                    return Err(ExpressError::InternalError(seg.physical_key));
                }
                tokio::task::yield_now().await;
                Ok(Bytes::from_static(b"ab"))
            },
            || Ok(()),
        ));
        assert_eq!(stream.next().await, Some(Ok(Bytes::from_static(b"ab"))));
        assert_eq!(stream.next().await, Some(Err(ExpressError::InternalError("part-1".into()))));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn read_snapshot_cancellation_drops_all_pending_reads_and_large_segments_are_serial() {
        for (len, window) in [(2, READ_WINDOW), (SMALL_SEGMENT_BYTES + 1, 1)] {
            let mut segments = small_segments(5);
            segments[4].plain_len = len;
            let live = Arc::new(());
            let mut stream = Box::pin(ordered_chunks(
                segments,
                0..10,
                |_| {
                    let ticket = Arc::clone(&live);
                    async move {
                        std::future::pending::<()>().await;
                        drop(ticket);
                        Ok(Bytes::new())
                    }
                },
                || Ok(()),
            ));
            assert!(futures::poll!(stream.next()).is_pending());
            assert_eq!(Arc::strong_count(&live), window + 1);
            drop(stream);
            assert_eq!(Arc::strong_count(&live), 1);
        }
    }

    #[test]
    fn legacy_plaintext_detects_same_length_corruption_before_slicing() {
        let digest = faster_hex::hex_string(&Sha256::digest(b"segment"));
        assert!(verify_legacy_digest(b"segment", &digest).is_ok());
        let mut corrupted = *b"segment";
        corrupted[6] ^= 0x20;
        assert!(verify_legacy_digest(&corrupted, &digest).is_err());
    }

    #[test]
    fn get_range_is_not_bounded_by_a_single_append() {
        let size = MAX_SINGLE_APPEND_BYTES + 1024;
        assert_eq!(select_range(size, None), Ok(0..size));
        assert_eq!(select_range(size, Some((size - 10, u64::MAX))), Ok(size - 10..size));
        assert_eq!(select_range(0, None), Ok(0..0));
        assert!(select_range(0, Some((0, 0))).is_err());
        assert!(select_range(10, Some((5, 4))).is_err());
    }
}
