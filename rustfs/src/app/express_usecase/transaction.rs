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
use rustfs_lock::NamespaceLockGuard;
use rustfs_s3express::state::GcCandidate;

// Bound the retained serialization and skip large namespaces. The decoded
// copy and its allocations are additional to this byte budget.
const PUBLICATION_LIMIT: usize = 256 * 1024;

pub(super) struct Publication<S = ECStore> {
    store: std::sync::Weak<S>,
    body: Vec<u8>,
    state: Box<ZonalStateMachine>,
    // An allocation right is local only. Reading a GC record never creates one.
    next_append: Option<Uuid>,
}

impl<S> Publication<S> {
    // Snapshot the private candidate before publish() folds in node-local
    // metrics. Install it only after the conditional write succeeds.
    fn draft(store: &Arc<S>, body: &[u8], state: &ZonalStateMachine) -> Option<Self> {
        (body.len() <= PUBLICATION_LIMIT && state.append_checksums_sanitized).then(|| Self {
            store: Arc::downgrade(store),
            body: body.to_vec(),
            state: Box::new(state.clone()),
            next_append: None,
        })
    }

    fn confirmed(mut self, etag: Option<String>) -> Option<Self> {
        self.state.checkpoint_etag = Some(etag.filter(|value| !value.is_empty())?);
        Some(self)
    }

    // A metadata hit alone cannot establish that the checkpoint is readable.
    // Consume this private copy once, after checking every freshly read byte.
    pub(super) fn into_candidate(self, store: &Arc<S>, etag: &str, bytes: &[u8]) -> Option<Box<ZonalStateMachine>> {
        self.matches(store, etag, bytes).then_some(self.state)
    }

    fn matches(&self, store: &Arc<S>, etag: &str, bytes: &[u8]) -> bool {
        self.store.ptr_eq(&Arc::downgrade(store)) && self.state.checkpoint_etag.as_deref() == Some(etag) && self.body == bytes
    }

    fn take_append(&mut self, store: &Arc<S>, bucket: Uuid, object: Uuid, part: u32, now: i64) -> Option<PhysicalSegmentRef> {
        let attempt = self.next_append?;
        let [pending] = self.state.gc_queue.as_slice() else { return None };
        let [address] = pending.segments.as_slice() else { return None };
        if !self.store.ptr_eq(&Arc::downgrade(store))
            || self.state.checkpoint_etag.is_none()
            || pending.content_gen != 0
            || pending.tx_id != attempt
            || pending.bucket_instance_id != bucket
            || pending.object_id != object
            || pending.eligible_after_unix <= now
            || address.attempt_id != attempt
            || address.segment_id != part
            || address.layout_gen != 2
            || address.physical_key != internal_physical_key(bucket, object, part, attempt)
        {
            return None;
        }
        self.next_append.take();
        Some(address.clone())
    }
}

pub(super) async fn object_lock(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    pool_uuid: Uuid,
    bucket: Uuid,
    object: Uuid,
) -> Result<rustfs_lock::NamespaceLockWrapper, ExpressError> {
    // Appends share immutable segments across generations. A generation-specific lock is insufficient.
    let live = live_directory_pools(store, engine).await?;
    let pool = live
        .pool_index_for_uuid(pool_uuid)
        .and_then(|idx| store.pools.get(idx))
        .ok_or_else(|| ExpressError::ServiceUnavailable("Express lock pool unavailable".into()))?;
    pool.new_ns_lock(RUSTFS_META_BUCKET, &format!("s3express/readers/{pool_uuid}/{bucket}/{object}"))
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Cannot lock Express reader snapshot: {e}")))
}

pub(super) fn check_guard(guard: &NamespaceLockGuard) -> Result<(), ExpressError> {
    if guard.is_lock_lost() || guard.is_released() {
        return Err(ExpressError::ServiceUnavailable("Express namespace lock lost".into()));
    }
    Ok(())
}

fn next_index(state: &ZonalStateMachine) -> Result<u64, ExpressError> {
    state
        .applied_index
        .checked_add(1)
        .ok_or_else(|| ExpressError::InternalError("Express commit index exhausted".into()))
}

fn pending_attempt(cmd: &ZonalCommand) -> Option<Uuid> {
    match cmd {
        ZonalCommand::PutObjectOrAppend { new_segment, .. } => Some(new_segment.attempt_id),
        ZonalCommand::UploadPart { part, .. } => Some(part.segment.attempt_id),
        _ => None,
    }
}

pub(super) fn same_address(a: &PhysicalSegmentRef, b: &PhysicalSegmentRef) -> bool {
    a.attempt_id == b.attempt_id
        && a.segment_id == b.segment_id
        && a.pool_uuid == b.pool_uuid
        && a.set_idx == b.set_idx
        && a.physical_key == b.physical_key
        && a.layout_gen == b.layout_gen
}

fn matches_pending_segment(pending: &GcCandidate, cmd: &ZonalCommand) -> bool {
    let [address] = pending.segments.as_slice() else { return false };
    match cmd {
        ZonalCommand::PutObjectOrAppend {
            bucket_instance_id,
            object_id,
            new_segment,
            write_offset_bytes,
            ..
        } => {
            pending.bucket_instance_id == *bucket_instance_id
                && pending.object_id == *object_id
                && !new_segment.sha256_hex.is_empty()
                && (address == new_segment
                    || (write_offset_bytes.is_some()
                        && address.layout_gen == 2
                        && address.encryption.is_none()
                        && address.inline_bytes.is_none()
                        && address.plain_len == 0
                        && address.sha256_hex.is_empty()
                        && new_segment.encryption.is_some()
                        && new_segment.inline_bytes.is_none()
                        && same_address(address, new_segment)))
        }
        ZonalCommand::UploadPart {
            bucket_instance_id,
            part,
            ..
        } => pending.bucket_instance_id == *bucket_instance_id && !part.segment.sha256_hex.is_empty() && address == &part.segment,
        _ => false,
    }
}

// At most one speculative address. It represents no payload and is never
// included in an object's segments. A restart can only reclaim it.
fn plan_append(
    state: &mut ZonalStateMachine,
    result: &CommandResult,
    bucket: Uuid,
    pool: Uuid,
    now: i64,
    set_for_key: impl FnOnce(&str) -> usize,
) -> Option<Uuid> {
    let CommandResult::ObjectCommitted {
        object_id, part_count, ..
    } = *result
    else {
        return None;
    };
    if !state.gc_queue.is_empty()
        || !(2..rustfs_s3express::state::MAX_OBJECT_PARTS).contains(&part_count)
        || (part_count as usize).is_multiple_of(manifest::WIDTH)
    {
        return None;
    }
    let attempt_id = Uuid::new_v4();
    let physical_key = internal_physical_key(bucket, object_id, part_count, attempt_id);
    state.gc_queue.push(GcCandidate {
        tx_id: attempt_id,
        bucket_instance_id: bucket,
        object_id,
        content_gen: 0,
        eligible_after_unix: now.saturating_add(5),
        segments: vec![PhysicalSegmentRef {
            segment_id: part_count,
            attempt_id,
            pool_uuid: pool,
            set_idx: set_for_key(&physical_key),
            physical_key,
            layout_gen: 2,
            offset_in_object: 0,
            plain_len: 0,
            sha256_hex: String::new(),
            encryption: None,
            inline_bytes: None,
        }],
    });
    Some(attempt_id)
}

fn still_reserved(
    state: &ZonalStateMachine,
    name: &str,
    key: &str,
    bucket: Uuid,
    object: Uuid,
    address: &PhysicalSegmentRef,
    now: i64,
) -> bool {
    let [pending] = state.gc_queue.as_slice() else { return false };
    pending.tx_id == address.attempt_id
        && pending.content_gen == 0
        && pending.bucket_instance_id == bucket
        && pending.object_id == object
        && pending.segments.as_slice() == std::slice::from_ref(address)
        && pending.eligible_after_unix > now
        && active_bucket(state, name).is_ok_and(|b| {
            b.bucket_instance_id == bucket
                && b.allowed_pool_uuids.contains(&address.pool_uuid)
                && b.objects
                    .get(key)
                    .is_some_and(|o| o.object_id == object && o.part_count == address.segment_id)
        })
}

// Use the same object-before-commit lock order as reserve_segment. The GC
// writer may have deleted a key but not yet published the acknowledgement;
// holding only the object lock is insufficient. No guard spans two requests.
pub(super) async fn claim_append(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    name: &str,
    key: &str,
    bucket: Uuid,
    object: Uuid,
    part: u32,
) -> Result<Option<(PhysicalSegmentRef, NamespaceLockGuard)>, ExpressError> {
    let Some(address) = LOCAL_EXPRESS_COMMIT_LOCK
        .try_lock()
        .ok()
        .and_then(|mut slot| slot.as_mut()?.take_append(store, bucket, object, part, now_unix_secs()))
    else {
        return Ok(None);
    };
    let reader = object_lock(store, engine, address.pool_uuid, bucket, object)
        .await?
        .get_read_lock(Duration::from_secs(30))
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to lock Express append reservation: {e}")))?;
    let local = LOCAL_EXPRESS_COMMIT_LOCK.lock().await;
    let Some(snapshot) = local.as_ref() else { return Ok(None) };
    if !still_reserved(&snapshot.state, name, key, bucket, object, &address, now_unix_secs()) {
        return Ok(None);
    }
    let guard = commit_guard(store).await?;
    request_view::invalidate();
    let started_at = now_unix_secs();
    let (checkpoint, watermark) = tokio::join!(
        Box::pin(read_checkpoint_body(store, None)),
        read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY),
    );
    check_guard(&guard)?;
    check_guard(&reader)?;
    let CheckpointBody::Loaded(bytes, etag) = checkpoint? else { return Ok(None) };
    if !snapshot.matches(store, &etag, &bytes) || snapshot.state.applied_index != engine.state.read().applied_index {
        return Ok(None);
    }
    apply_watermark_read(engine, watermark, started_at)?;
    let live = live_directory_pools(store, engine).await?;
    store
        .ensure_directory_write_capability()
        .map_err(|_| ExpressError::ServiceUnavailable("S3 Express write capability changed".into()))?;
    check_guard(&guard)?;
    check_guard(&reader)?;
    if !live
        .pools
        .get(&address.pool_uuid)
        .is_some_and(|pool| !pool.decommissioned && pool.pool_index == 0)
        || store.pools[0].get_disks_by_key(&address.physical_key).set_index != address.set_idx
        || !still_reserved(&snapshot.state, name, key, bucket, object, &address, now_unix_secs())
    {
        return Ok(None);
    }
    Ok(Some((address, reader)))
}

pub(super) fn apply_command(state: &mut ZonalStateMachine, cmd: ZonalCommand) -> Result<CommandResult, ExpressError> {
    let mut page = None;
    if let Some(attempt) = pending_attempt(&cmd) {
        // A cancelled writer can outlive its lock. Never publish a segment once its reservation was reclaimed.
        let pos = state
            .gc_queue
            .iter()
            .position(|c| c.tx_id == attempt && c.content_gen == 0)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Express write reservation expired".into()))?;
        let pending = state.gc_queue.swap_remove(pos);
        if !pending.segments.iter().any(manifest::is_page) && !matches_pending_segment(&pending, &cmd) {
            return Err(ExpressError::ServiceUnavailable("Inconsistent Express segment reservation".into()));
        }
        if pending.segments.iter().any(manifest::is_page) {
            let ZonalCommand::PutObjectOrAppend {
                bucket_name,
                bucket_instance_id,
                key,
                write_offset_bytes: Some(_),
                new_segment,
                ..
            } = &cmd
            else {
                return Err(ExpressError::ServiceUnavailable("Invalid Express page reservation".into()));
            };
            let [data, index] = pending.segments.as_slice() else {
                return Err(ExpressError::ServiceUnavailable("Incomplete Express page reservation".into()));
            };
            if !manifest::is_page(index) || data != new_segment || index.pool_uuid != data.pool_uuid {
                return Err(ExpressError::ServiceUnavailable("Inconsistent Express page reservation".into()));
            }
            page = Some((bucket_name.clone(), *bucket_instance_id, key.clone(), index.clone()));
        }
    }
    let result = state.apply(next_index(state)?, cmd)?;
    if let Some((name, bucket, key, page)) = page {
        let obj = state
            .buckets
            .get_mut(&name)
            .and_then(|b| b.objects.get_mut(&key))
            .ok_or_else(|| ExpressError::ServiceUnavailable("Missing Express append target".into()))?;
        manifest::install(obj, bucket, page, &mut state.gc_queue)?;
    }
    Ok(result)
}

// The reservation is durable before the physical PUT. Its removal and publication of the
// object/part share a single commit. Cancellation and lost replies need no compensating delete.
pub(super) async fn reserve_segment(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket_instance_id: Uuid,
    object_id: Uuid,
    segment: &PhysicalSegmentRef,
    page: Option<&PhysicalSegmentRef>,
) -> Result<NamespaceLockGuard, ExpressError> {
    let guard = object_lock(store, engine, segment.pool_uuid, bucket_instance_id, object_id)
        .await?
        .get_read_lock(Duration::from_secs(30))
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to reserve Express segment: {e}")))?;
    update_state(store, engine, false, &[&guard], |sm| {
        check_guard(&guard)?;
        sm.applied_index = next_index(sm)?;
        sm.gc_queue.push(GcCandidate {
            tx_id: segment.attempt_id,
            bucket_instance_id,
            object_id,
            content_gen: 0,
            segments: std::iter::once(segment).chain(page).cloned().collect(),
            eligible_after_unix: now_unix_secs().saturating_add(5),
        });
        Ok(CommandResult::Empty)
    })
    .await?;
    Ok(guard)
}

pub(crate) async fn distributed_commit(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    cmd: ZonalCommand,
) -> Result<CommandResult, ExpressError> {
    if pending_attempt(&cmd).is_some() {
        return Err(ExpressError::InternalError("Missing Express segment reservation".into()));
    }
    update_state(store, engine, true, &[], |sm| apply_command(sm, cmd)).await
}

pub(super) async fn commit_reserved(
    reservation: &NamespaceLockGuard,
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    cmd: ZonalCommand,
) -> Result<CommandResult, ExpressError> {
    let ahead = match &cmd {
        ZonalCommand::PutObjectOrAppend {
            bucket_instance_id,
            write_offset_bytes: Some(_),
            new_segment,
            ..
        } if store.pools.len() == 1 => Some((*bucket_instance_id, new_segment.pool_uuid)),
        _ => None,
    };
    let gc = Reclamation::Foreground(pending_attempt(&cmd));
    update_with_append(store, engine, gc, &[reservation], ahead, |sm| {
        check_guard(reservation)?;
        apply_command(sm, cmd)
    })
    .await
}

// Only states read from ECStore or successfully persisted by the holder of the commit lock
// can enter the read cache. A slow publisher must not replace a newer remote snapshot.
pub(super) fn publish(engine: &ExpressEngine, mut state: ZonalStateMachine) {
    let mut local = engine.state.write();
    if state.applied_index > local.applied_index {
        // Counters are node-local. Refreshing a durable snapshot must not
        // erase requests recorded while a write was in flight.
        for (name, bucket) in &mut state.buckets {
            if bucket.metrics_configs.is_empty() {
                continue;
            }
            let Some(previous) = local
                .buckets
                .get(name)
                .filter(|b| b.bucket_instance_id == bucket.bucket_instance_id)
            else {
                continue;
            };
            for (id, config) in &bucket.metrics_configs {
                if previous
                    .metrics_configs
                    .get(id)
                    .is_some_and(|old| old.version == config.version)
                    && let Some(value) = previous.metrics_counters.get(id)
                {
                    bucket.metrics_counters.insert(id.clone(), value.clone());
                }
            }
        }
        engine.commit_log.sync_index(state.applied_index);
        *local = state;
    }
}

async fn persist_and_publish<F: std::future::Future<Output = Result<Option<String>, ExpressError>>>(
    engine: &ExpressEngine,
    mut state: ZonalStateMachine,
    persist: F,
) -> Result<Option<String>, ExpressError> {
    let etag = persist.await?;
    state.checkpoint_etag = etag.clone();
    publish(engine, state);
    Ok(etag)
}

fn encode_candidate(state: &mut ZonalStateMachine, next: Option<Uuid>) -> Result<(Vec<u8>, Option<Uuid>), ExpressError> {
    let encode = |state: &ZonalStateMachine| {
        serde_json::to_vec(state).map_err(|e| ExpressError::InternalError(format!("Failed to encode Express state: {e}")))
    };
    let bytes = encode(state)?;
    if let Some(attempt) = next
        && (bytes.len() > PUBLICATION_LIMIT || !state.append_checksums_sanitized)
    {
        // Uncacheable snapshots cannot issue an allocation right. Drop only
        // the address just planned in this private candidate.
        if !matches!(state.gc_queue.as_slice(), [entry] if entry.tx_id == attempt && entry.content_gen == 0) {
            return Err(ExpressError::InternalError("Unexpected Express reservation state".into()));
        }
        state.gc_queue.pop();
        return Ok((encode(state)?, None));
    }
    Ok((bytes, next))
}

async fn commit_guard(store: &Arc<ECStore>) -> Result<NamespaceLockGuard, ExpressError> {
    let lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_LOCK_OBJECT)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to create Express commit lock: {e}")))?;
    lock.get_write_lock_with_contended_hint(Duration::from_secs(30), true)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to acquire Express commit lock: {e}")))
}

pub(super) async fn update_state(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    reclaim: bool,
    reservations: &[&NamespaceLockGuard],
    update: impl FnOnce(&mut ZonalStateMachine) -> Result<CommandResult, ExpressError>,
) -> Result<CommandResult, ExpressError> {
    let gc = if reclaim {
        Reclamation::Foreground(None)
    } else {
        Reclamation::Skip
    };
    update_with_append(store, engine, gc, reservations, None, update).await
}

#[derive(Clone, Copy)]
enum Reclamation {
    Skip,
    Foreground(Option<Uuid>),
    Maintenance(i64),
}

impl Reclamation {
    fn budget(self, pools: usize) -> usize {
        match self {
            Self::Skip => 0,
            // A single distributed commit serializes all pools. Keep a
            // bounded share of reclamation on the request path, and let
            // maintenance drain the backlog in full batches.
            Self::Foreground(_) if pools > 1 => 2,
            Self::Foreground(_) | Self::Maintenance(_) => 32,
        }
    }

    fn protects(self, candidate: &GcCandidate) -> bool {
        matches!(self, Self::Foreground(Some(id)) if candidate.content_gen == 0 && id == candidate.tx_id)
    }

    fn redundant(self, state: &ZonalStateMachine) -> bool {
        matches!(self, Self::Maintenance(now) if gc_backlog(state, now) == (0, 0) && due_commands(state, now).is_empty())
    }
}

async fn update_with_append(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    gc: Reclamation,
    reservations: &[&NamespaceLockGuard],
    ahead: Option<(Uuid, Uuid)>,
    update: impl FnOnce(&mut ZonalStateMachine) -> Result<CommandResult, ExpressError>,
) -> Result<CommandResult, ExpressError> {
    let mut local = LOCAL_EXPRESS_COMMIT_LOCK.lock().await;
    let guard = commit_guard(store).await?;
    // The watermark publisher takes the same distributed write lock. Keep
    // both reads authoritative and validate the guard before applying either.
    request_view::invalidate();
    let started_at = now_unix_secs();
    let (checkpoint, watermark) = tokio::join!(
        Box::pin(load_state(store, None, local.take())),
        read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY),
    );
    let (mut state, etag) = match checkpoint? {
        Checkpoint::Loaded(state, etag) => (*state, Some(etag)),
        Checkpoint::Absent => (ZonalStateMachine::default(), None),
        Checkpoint::Unchanged => return Err(ExpressError::InternalError("Missing private Express checkpoint".into())),
    };
    if state.applied_index < engine.state.read().applied_index {
        return Err(ExpressError::ServiceUnavailable("Express authoritative state regressed".into()));
    }
    check_guard(&guard)?;
    apply_watermark_read(engine, watermark, started_at)?;
    // Other nodes may have drained the queue while this sweep waited.
    // Only publish the untouched authoritative snapshot. A nonempty
    // backlog still advances the GC cursor even if every reader is busy.
    if gc.redundant(&state) {
        check_guard(&guard)?;
        publish(engine, state);
        return Ok(CommandResult::Empty);
    }
    sync_same_az_expanded_pools(store, engine, &mut state).await?;
    check_guard(&guard)?;
    if !matches!(gc, Reclamation::Skip) && !state.gc_queue.is_empty() {
        reclaim_segments(store, engine, &guard, &mut state, gc).await?;
    }
    let result = update(&mut state)?;
    let next = ahead.and_then(|(bucket, pool)| {
        plan_append(&mut state, &result, bucket, pool, now_unix_secs(), |key| {
            store.pools[0].get_disks_by_key(key).set_index
        })
    });
    let (encoded, next) = encode_candidate(&mut state, next)?;
    check_guard(&guard)?;
    store
        .ensure_directory_write_capability()
        .map_err(|_| ExpressError::ServiceUnavailable("S3 Express write capability changed before publication".into()))?;
    // Revocations are committed by publish_revocation_watermark. A data commit must not
    // have a second fallible publication step after state.json has reached quorum.
    let draft = if reservations.is_empty() {
        None
    } else {
        Publication::draft(store, &encoded, &state)
    };
    let committed = persist_and_publish(
        engine,
        state,
        write_meta_bytes(store, EXPRESS_STATE_META_KEY, encoded, etag, &guard, reservations),
    )
    .await?;
    *local = draft.and_then(|snapshot| snapshot.confirmed(committed)).map(|mut snapshot| {
        snapshot.next_append = next;
        snapshot
    });
    Ok(result)
}

async fn reclaim_segments(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    commit_guard: &NamespaceLockGuard,
    state: &mut ZonalStateMachine,
    gc: Reclamation,
) -> Result<(), ExpressError> {
    let now = now_unix_secs();
    let mut deleted = BTreeMap::new();
    // This is a budget of physical segments, not transactions. One expired
    // upload can have thousands of parts. Never wait indefinitely on readers.
    // Materialize at most one retired page per pass. The live namespace
    // never references its children independently once a page is linked.
    let mut expanded = false;
    for candidate in state.collect_gc_batch(now, gc.budget(store.pools.len())) {
        // The current writer already holds this object's read fence.
        // apply_command must still find and consume its exact reservation.
        if gc.protects(&candidate) {
            continue;
        }
        if engine.has_active_local_read_lease(candidate.bucket_instance_id, candidate.object_id, candidate.content_gen, now) {
            continue;
        }
        // Each segment is protected by its own pool's reader lock. A reader or
        // an offline pool must not stall reclamation in the other pools.
        let mut by_pool = BTreeMap::new();
        for segment in candidate.segments {
            if candidate.content_gen != 0 && manifest::is_page(&segment) {
                if !expanded {
                    expanded = true;
                    if let Err(err) = manifest::expand_retired(store, engine, state, candidate.tx_id, &segment).await {
                        warn!(error=%err, "Express retired page retained for retry");
                    }
                }
                continue;
            }
            by_pool
                .entry(segment.pool_uuid)
                .or_insert_with(Vec::new)
                .push(segment.physical_key);
        }
        for (pool, keys) in by_pool {
            check_guard(commit_guard)?;
            let lock = object_lock(store, engine, pool, candidate.bucket_instance_id, candidate.object_id);
            // Bound topology contention during GC as well as reader contention.
            let Ok(Ok(lock)) = tokio::time::timeout(Duration::from_millis(25), lock).await else {
                continue;
            };
            let Ok(exclusive) = lock.get_write_lock_quiet(Duration::from_millis(25)).await else {
                continue;
            };
            for key in keys {
                check_guard(commit_guard)?;
                if check_guard(&exclusive).is_err() {
                    break;
                }
                let mut opts = ObjectOptions::default();
                opts.add_namespace_lock_guard(commit_guard);
                opts.add_namespace_lock_guard(&exclusive);
                if delete_segment_best_effort(store, engine, pool, &key, opts).await {
                    deleted
                        .entry((candidate.tx_id, pool))
                        .or_insert_with(std::collections::BTreeSet::new)
                        .insert(key);
                }
            }
        }
    }
    // A failed publication leaves the durable queue unchanged. A subsequent
    // attempt can confirm the absence of each segment that was already removed.
    state.acknowledge_gc_segments(&deleted);
    Ok(())
}

// A periodic sweep is also needed when a bucket has no further writes after its last delete.
pub(crate) fn spawn_maintenance(server: Arc<ServerContextSlot>, shutdown: tokio_util::sync::CancellationToken) {
    if ![ENV_RUSTFS_ZONE_ID, ENV_RUSTFS_ZONES]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
    {
        return;
    }
    tokio::spawn(async move {
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(1), Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stagger = true;
        loop {
            tokio::select! {
                _ = shutdown.cancelled()=>return,
                _ = tick.tick()=>{}
            }
            let Some(context) = server.app_context() else { continue };
            tokio::select! {
                _ = shutdown.cancelled()=>return,
                () = async {
                    // Preserve the initial startup sweep. Spread subsequent
                    // ticks across peers without extending the one-minute interval.
                    if stagger {
                        stagger = false;
                        let name = context.local_node_name().get().await;
                        tick.reset_after(maintenance_offset(&name));
                    }
                    // Drain a backlog in bounded commits. Release the commit
                    // lock between batches and back off on contention/errors.
                    for _ in 0..128 {
                        match sweep(&context,now_unix_secs()).await {
                            Ok(Sweep::More) => tokio::time::sleep(Duration::from_millis(200)).await,
                            Ok(Sweep::Idle) => return,
                            Ok(Sweep::CheckInventory) => break,
                            Err(err) => {
                                warn!(error=%err,"Express maintenance deferred");
                                break;
                            }
                        }
                    }
                    inventory::run_due_inventory(Some(context)).await;
                }=>{}
            }
        }
    });
}

fn due_commands(state: &ZonalStateMachine, now: i64) -> Vec<ZonalCommand> {
    // Expiration by days is evaluated at the UTC day boundary. Keep each commit bounded.
    let day = now - now.rem_euclid(86400);
    let mut expired = std::collections::HashSet::new();
    state
        .buckets
        .values()
        .filter(|b| b.lifecycle.is_some() && b.state == rustfs_s3express::state::DirectoryBucketState::Active)
        .flat_map(|b| state.evaluate_lifecycle_expirations(&b.name, day))
        .filter(|cmd| match cmd {
            ZonalCommand::DeleteObject {
                bucket_instance_id, key, ..
            } => expired.insert((*bucket_instance_id, false, key.clone())),
            ZonalCommand::AbortMultipartUpload {
                bucket_instance_id,
                upload_id,
                ..
            } => expired.insert((*bucket_instance_id, true, upload_id.clone())),
            _ => false,
        })
        .take(64)
        .collect()
}

fn gc_backlog(state: &ZonalStateMachine, now: i64) -> (usize, usize) {
    let mut pages = 0;
    let mut leaves = 0;
    for candidate in state.gc_queue.iter().filter(|c| c.eligible_after_unix <= now) {
        for segment in &candidate.segments {
            if manifest::is_page(segment) {
                pages += 1;
            } else {
                leaves += 1;
            }
        }
    }
    (pages, leaves)
}

fn maintenance_offset(name: &str) -> Duration {
    if name.is_empty() {
        return Duration::from_secs(60);
    }
    let hash = xxhash_rust::xxh3::xxh3_64(name.as_bytes());
    Duration::from_millis(10_000 + hash % 50_000)
}

enum Sweep {
    Idle,
    CheckInventory,
    More,
}

async fn sweep(context: &AppContext, now: i64) -> Result<Sweep, ExpressError> {
    let engine = get_or_init_express_engine(Some(context)).await?;
    let store = current_object_store_handle_for_context(Some(context))
        .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
    sync_from_ecstore(&store, &engine).await?;
    let before = {
        let sm = engine.state.read();
        let work = gc_backlog(&sm, now);
        if work == (0, 0) && due_commands(&sm, now).is_empty() {
            // The just-confirmed checkpoint can rule out pending
            // deliveries. A job still goes through the full schedule and
            // delivery checks; errors retry through the independent path.
            return Ok(if inventory::scheduled(&sm, now).next().is_some() {
                Sweep::CheckInventory
            } else {
                Sweep::Idle
            });
        }
        work
    };
    update_with_append(&store, &engine, Reclamation::Maintenance(now), &[], None, |sm| {
        // Evaluate again against the locked snapshot. A removed rule or replaced object must win.
        let index = next_index(sm)?;
        for cmd in due_commands(sm, now) {
            sm.apply(index, cmd)?;
        }
        sm.applied_index = index;
        Ok(CommandResult::Empty)
    })
    .await?;
    let after = gc_backlog(&engine.state.read(), now);
    Ok(if after != (0, 0) && after < before {
        Sweep::More
    } else {
        Sweep::CheckInventory
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn maintenance_staggers_peers_without_extending_the_interval() {
        assert_eq!(maintenance_offset(""), Duration::from_secs(60));
        let peers: std::collections::HashSet<_> = (0..48).map(|n| maintenance_offset(&format!("node-{n}"))).collect();
        assert!(peers.len() > 40);
        assert!(
            peers
                .iter()
                .all(|t| (Duration::from_secs(10)..Duration::from_secs(60)).contains(t))
        );
    }
    fn engine() -> ExpressEngine {
        ExpressEngine::in_memory(Uuid::new_v4(), "test".into(), "account".into(), b"synthetic")
    }
    fn state(index: u64) -> ZonalStateMachine {
        ZonalStateMachine {
            applied_index: index,
            ..Default::default()
        }
    }
    #[test]
    fn publication_reuse_requires_the_exact_durable_body_and_store() {
        let store = Arc::new(1);
        let mut original = state(7);
        original.sanitize_legacy_append_checksums();
        let body = serde_json::to_vec(&original).expect("serialize checkpoint");
        let snapshot = || {
            Publication::draft(&store, &body, &original)
                .expect("eligible checkpoint")
                .confirmed(Some("revision".to_owned()))
                .expect("confirmed checkpoint")
        };
        let mut changed = body.clone();
        changed[0] ^= 1;
        assert!(snapshot().into_candidate(&store, "revision", &changed).is_none());
        assert!(snapshot().into_candidate(&store, "revision", &body[1..]).is_none());
        assert!(snapshot().into_candidate(&store, "stale", &body).is_none());
        assert!(snapshot().into_candidate(&Arc::new(1), "revision", &body).is_none());
        let mut private = snapshot().into_candidate(&store, "revision", &body).expect("reusable");
        assert_eq!(private.applied_index, 7);
        assert_eq!(private.checkpoint_etag.as_deref(), Some("revision"));
        private.legacy_general_reserved_names.insert("private".into());
        assert!(original.legacy_general_reserved_names.is_empty());
    }

    #[test]
    fn publication_ignores_legacy_oversize_and_unconfirmed_snapshots() {
        let store = Arc::new(());
        let mut checkpoint = state(3);
        assert!(Publication::draft(&store, b"legacy", &checkpoint).is_none());
        checkpoint.sanitize_legacy_append_checksums();
        assert!(Publication::draft(&store, &vec![0; PUBLICATION_LIMIT + 1], &checkpoint).is_none());
        let body = serde_json::to_vec(&checkpoint).expect("serialize checkpoint");
        for tag in [None, Some(String::new())] {
            assert!(
                Publication::draft(&store, &body, &checkpoint)
                    .expect("draft")
                    .confirmed(tag)
                    .is_none()
            );
        }
    }

    mod append_reservations {
        use super::*;
        use rustfs_s3express::encryption::{DirectoryObjectEncryptionMeta, WrappedSegmentKey};
        use rustfs_s3express::state::MAX_OBJECT_PARTS;

        const NAME: &str = "logs--use1-az4--x-s3";
        const BUCKET: Uuid = Uuid::from_u128(1);
        const OBJECT: Uuid = Uuid::from_u128(2);
        const POOL: Uuid = Uuid::from_u128(3);
        const NOW: i64 = 100;

        fn append(part: u32, attempt: Uuid) -> ZonalCommand {
            ZonalCommand::PutObjectOrAppend {
                bucket_name: NAME.into(),
                bucket_instance_id: BUCKET,
                object_id: OBJECT,
                key: "log".into(),
                write_offset_bytes: Some(u64::from(part)),
                expected_conditions: ObjectConditions::default(),
                new_segment: PhysicalSegmentRef {
                    segment_id: part,
                    attempt_id: attempt,
                    pool_uuid: POOL,
                    set_idx: 1,
                    physical_key: internal_physical_key(BUCKET, OBJECT, part, attempt),
                    layout_gen: 2,
                    offset_in_object: 0,
                    plain_len: 1,
                    sha256_hex: faster_hex::hex_string(&Sha256::digest(b"x")),
                    encryption: Some(DirectoryObjectEncryptionMeta {
                        algorithm: DirectorySseAlgorithm::Aes256,
                        kms_key_id: None,
                        bucket_key_enabled: false,
                        format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
                        wrapped_key: Some(WrappedSegmentKey::Local(vec![11; 60])),
                        nonce: [3; 12],
                    }),
                    inline_bytes: None,
                },
                content_type: "text/plain".into(),
                user_metadata: BTreeMap::new(),
                encryption_algorithm: DirectorySseAlgorithm::Aes256,
                kms_key_id: None,
                bucket_key_enabled: false,
                checksum_algorithm: None,
                checksum_type: None,
                segment_checksum_raw: None,
                segment_precomputed_crcs: Some(PrecomputedSegmentCrcs::compute(b"x")),
                promoted_base_segment: None,
                now_unix: NOW,
            }
        }

        fn planned() -> (ZonalStateMachine, Uuid) {
            let mut sm = state(0);
            sm.sanitize_legacy_append_checksums();
            sm.apply(
                1,
                ZonalCommand::CreateDirectoryBucket {
                    bucket_name: NAME.into(),
                    bucket_instance_id: BUCKET,
                    account_id: "account".into(),
                    region: "us-east-1".into(),
                    zone_id: "use1-az4".into(),
                    primary_pool_uuid: POOL,
                    allowed_pool_uuids: vec![POOL],
                    topology_epoch: 1,
                    tags: BTreeMap::new(),
                    now_unix: NOW,
                },
            )
            .expect("create bucket");
            sm.apply(2, append(0, Uuid::from_u128(4))).expect("first part");
            let result = sm.apply(3, append(1, Uuid::from_u128(5))).expect("second part");
            let attempt = plan_append(&mut sm, &result, BUCKET, POOL, NOW, |_| 1).expect("next address");
            assert_eq!(sm.buckets[NAME].objects["log"].segments.len(), 2);
            (sm, attempt)
        }

        #[test]
        fn maintenance_rechecks_the_locked_checkpoint_after_a_peer_drains_the_queue() {
            let (mut sm, id) = planned();
            let sweep = Reclamation::Maintenance(NOW + 5);
            assert!(Reclamation::Maintenance(NOW + 4).redundant(&sm));
            assert!(!sweep.redundant(&sm));
            let index = sm.applied_index;
            let mut deleted = BTreeMap::new();
            deleted.insert((id, POOL), [sm.gc_queue[0].segments[0].physical_key.clone()].into_iter().collect());
            sm.acknowledge_gc_segments(&deleted);
            assert!(sweep.redundant(&sm));
            assert_eq!(index, sm.applied_index);
            assert!(!Reclamation::Foreground(None).redundant(&sm));
            assert!(!Reclamation::Skip.redundant(&sm));
        }

        #[test]
        fn foreground_gc_preserves_its_reservation_and_bounds_multi_pool_work() {
            let (mut sm, id) = planned();
            let own = Reclamation::Foreground(Some(id));
            let sweep = Reclamation::Maintenance(NOW + 5);
            let candidate = &mut sm.gc_queue[0];
            assert!(own.protects(candidate));
            assert!(!sweep.protects(candidate));
            assert!(!Reclamation::Foreground(Some(Uuid::nil())).protects(candidate));
            candidate.content_gen = 1;
            assert!(!own.protects(candidate));
            assert_eq!(own.budget(1), 32);
            assert_eq!(own.budget(2), 2);
            assert_eq!(own.budget(3), 2);
            assert_eq!(sweep.budget(3), 32);
            assert_eq!(Reclamation::Skip.budget(3), 0);
        }

        #[test]
        fn planning_skips_boundaries_and_never_stacks_reservations() {
            let mut sm = state(3);
            let mut plan = |part_count| {
                let result = CommandResult::ObjectCommitted {
                    object_id: OBJECT,
                    etag: "etag".into(),
                    logical_size: u64::from(part_count),
                    checksum: None,
                    part_count,
                };
                plan_append(&mut sm, &result, BUCKET, POOL, NOW, |_| 1)
            };
            let width = u32::try_from(manifest::WIDTH).expect("page width");
            for count in [1, width, width * 2, MAX_OBJECT_PARTS] {
                assert!(plan(count).is_none());
            }
            let first = plan(width + 1).expect("ordinary part after a page");
            assert!(plan(width + 2).is_none());
            assert_eq!(sm.gc_queue.len(), 1);
            assert_eq!(sm.gc_queue[0].tx_id, first);
        }

        #[test]
        fn oversized_checkpoint_keeps_no_unclaimable_reservation() {
            let (mut sm, attempt) = planned();
            sm.legacy_general_reserved_names.insert("x".repeat(PUBLICATION_LIMIT));
            assert!(encode_candidate(&mut sm, Some(Uuid::nil())).is_err());
            assert_eq!(sm.gc_queue[0].tx_id, attempt);
            let (body, ticket) = encode_candidate(&mut sm, Some(attempt)).expect("ordinary checkpoint");
            assert!(ticket.is_none() && sm.gc_queue.is_empty());
            let durable: ZonalStateMachine = serde_json::from_slice(&body).expect("checkpoint");
            assert!(durable.gc_queue.is_empty());
            assert_eq!(durable.buckets[NAME].objects["log"].part_count, 2);
        }

        #[test]
        fn only_one_competing_writer_can_claim_a_confirmed_address() {
            let (sm, attempt) = planned();
            let store = Arc::new(());
            let body = serde_json::to_vec(&sm).expect("checkpoint");
            let mut snapshot = Publication::draft(&store, &body, &sm)
                .and_then(|s| s.confirmed(Some("v3".into())))
                .expect("confirmed");
            snapshot.next_append = Some(attempt);
            assert!(snapshot.take_append(&Arc::new(()), BUCKET, OBJECT, 2, NOW).is_none());
            assert!(snapshot.take_append(&store, BUCKET, OBJECT, 3, NOW).is_none());
            let slot = tokio::sync::Mutex::new(snapshot);
            let claim = || slot.try_lock().ok()?.take_append(&store, BUCKET, OBJECT, 2, NOW);
            let address = std::thread::scope(|scope| {
                let peer = scope.spawn(claim);
                claim().xor(peer.join().expect("peer")).expect("exactly one claim")
            });
            assert_eq!(address.attempt_id, attempt);
            assert!(claim().is_none(), "cancellation cannot rearm the claim");
            assert!(still_reserved(&sm, NAME, "log", BUCKET, OBJECT, &address, NOW));
            assert!(!still_reserved(&sm, NAME, "moved", BUCKET, OBJECT, &address, NOW));
            assert!(!still_reserved(&sm, NAME, "log", BUCKET, OBJECT, &address, NOW + 5));
        }

        #[test]
        fn recovered_or_unconfirmed_addresses_are_only_gc_work() {
            let (sm, attempt) = planned();
            let store = Arc::new(());
            let body = serde_json::to_vec(&sm).expect("checkpoint");
            let draft = Publication::draft(&store, &body, &sm).expect("draft");
            assert!(draft.confirmed(None).is_none());
            let mut recovered: ZonalStateMachine = serde_json::from_slice(&body).expect("restart after lost reply");
            let mut reread = Publication::draft(&store, &body, &recovered)
                .and_then(|s| s.confirmed(Some("v3".into())))
                .expect("reread");
            assert!(reread.take_append(&store, BUCKET, OBJECT, 2, NOW).is_none());
            reread.next_append = Some(attempt);
            assert!(reread.take_append(&store, BUCKET, OBJECT, 2, NOW + 5).is_none());
            assert!(recovered.collect_gc_batch(NOW + 4, 1).is_empty());
            let due = recovered.collect_gc_batch(NOW + 5, 1);
            assert_eq!(due.len(), 1);
            let address = &due[0].segments[0];
            assert_eq!(address.attempt_id, attempt);
            recovered.acknowledge_gc_segments(&BTreeMap::from([((attempt, POOL), [address.physical_key.clone()].into())]));
            assert!(!still_reserved(&recovered, NAME, "log", BUCKET, OBJECT, address, NOW));
            assert!(apply_command(&mut recovered, append(2, attempt)).is_err());
            assert_eq!(recovered.buckets[NAME].objects["log"].logical_size, 2);
        }

        #[test]
        fn only_the_matching_sealed_append_consumes_a_planned_segment() {
            let (mut sm, attempt) = planned();
            let cmd = append(2, attempt);
            let pending = &sm.gc_queue[0];
            assert!(matches_pending_segment(pending, &cmd));
            let mut placeholder = cmd.clone();
            let ZonalCommand::PutObjectOrAppend { new_segment, .. } = &mut placeholder else { unreachable!() };
            *new_segment = pending.segments[0].clone();
            assert!(!matches_pending_segment(pending, &placeholder));
            let mut wrong = cmd.clone();
            let ZonalCommand::PutObjectOrAppend { new_segment, .. } = &mut wrong else { unreachable!() };
            new_segment.set_idx += 1;
            assert!(!matches_pending_segment(pending, &wrong));
            assert!(apply_command(&mut sm.clone(), wrong).is_err());
            let mut overwrite = cmd.clone();
            let ZonalCommand::PutObjectOrAppend { write_offset_bytes, .. } = &mut overwrite else {
                unreachable!()
            };
            *write_offset_bytes = None;
            assert!(!matches_pending_segment(pending, &overwrite));
            assert!(!matches_pending_segment(pending, &append(2, Uuid::from_u128(6))));
            apply_command(&mut sm, cmd.clone()).expect("publish sealed segment");
            assert!(sm.gc_queue.is_empty());
            assert!(apply_command(&mut sm, cmd).is_err());
            let obj = &sm.buckets[NAME].objects["log"];
            assert_eq!((obj.part_count, obj.logical_size), (3, 3));
            assert_eq!(obj.segments[2].attempt_id, attempt);
            assert!(obj.segments[2].encryption.is_some());
        }
    }

    #[tokio::test]
    async fn publication_requires_durable_success_and_is_cancellation_safe() {
        let e = engine();
        publish(&e, state(3));
        let mut pending = Box::pin(persist_and_publish(&e, state(4), std::future::pending()));
        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(e.state.read().applied_index, 3);
        drop(pending);
        let fail = async { Err(ExpressError::ServiceUnavailable("uncertain".into())) };
        assert!(persist_and_publish(&e, state(4), fail).await.is_err());
        assert_eq!(e.commit_log.commit_index(), 3);
        let mut other = state(4);
        other.legacy_general_reserved_names.insert("peer".into());
        publish(&e, other);
        assert!(e.state.read().legacy_general_reserved_names.contains("peer"));
        persist_and_publish(&e, state(5), async { Ok(Some("persisted".into())) })
            .await
            .expect("durable reply");
        publish(&e, state(4));
        assert_eq!(e.state.read().checkpoint_etag.as_deref(), Some("persisted"));
        assert!(
            !serde_json::to_string(&*e.state.read())
                .expect("snapshot")
                .contains("checkpoint_etag")
        );
        assert_eq!(e.state.read().applied_index, 5);
        assert_eq!(e.commit_log.commit_index(), 5);
    }
    #[test]
    fn publication_preserves_local_metrics_only_for_the_same_configuration() {
        let engine = engine();
        let mut snapshot = state(0);
        let bucket = "logs--use1-az4--x-s3";
        let pool = Uuid::new_v4();
        snapshot
            .apply(
                1,
                ZonalCommand::CreateDirectoryBucket {
                    bucket_name: bucket.into(),
                    bucket_instance_id: Uuid::new_v4(),
                    account_id: "account".into(),
                    region: "us-east-1".into(),
                    zone_id: "use1-az4".into(),
                    primary_pool_uuid: pool,
                    allowed_pool_uuids: vec![pool],
                    topology_epoch: 1,
                    tags: BTreeMap::new(),
                    now_unix: 10,
                },
            )
            .expect("create bucket");
        let command = ZonalCommand::PutBucketMetrics {
            bucket_name: bucket.into(),
            config: MetricsConfiguration {
                id: "metric".into(),
                prefix: None,
                access_point_arn: Some("ap".into()),
                raw_xml: String::new(),
                version: 0,
            },
        };
        snapshot.apply(2, command.clone()).expect("create metric");
        publish(&engine, snapshot.clone());
        engine.state.write().record_metrics(bucket, None, Some("ap"), 200, (0, 5), 1);
        snapshot.applied_index = 3;
        publish(&engine, snapshot.clone());
        assert_eq!(engine.state.read().buckets[bucket].metrics_counters["metric"].bytes_downloaded, 5);
        snapshot.apply(4, command).expect("replace metric");
        publish(&engine, snapshot);
        assert_eq!(engine.state.read().buckets[bucket].metrics_counters["metric"].bytes_downloaded, 0);
    }

    #[test]
    fn pending_segment_and_publication_survive_separate_recovery_boundaries() {
        let bucket = "logs--use1-az4--x-s3";
        let instance = Uuid::new_v4();
        let object = Uuid::new_v4();
        let pool = Uuid::new_v4();
        let mut durable = state(0);
        durable
            .apply(
                1,
                ZonalCommand::CreateDirectoryBucket {
                    bucket_name: bucket.into(),
                    bucket_instance_id: instance,
                    account_id: "account".into(),
                    region: "us-east-1".into(),
                    zone_id: "use1-az4".into(),
                    primary_pool_uuid: pool,
                    allowed_pool_uuids: vec![pool],
                    topology_epoch: 1,
                    tags: BTreeMap::new(),
                    now_unix: 10,
                },
            )
            .expect("create directory bucket");
        let record = MultipartUploadRecord {
            upload_id: "upload".into(),
            bucket_instance_id: instance,
            key: "logs/part".into(),
            object_id: object,
            initiated_at_unix: 101,
            content_type: "application/octet-stream".into(),
            user_metadata: BTreeMap::new(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: false,
            checksum_algorithm: None,
            checksum_type: None,
            parts: BTreeMap::new(),
        };
        durable
            .apply(2, ZonalCommand::CreateMultipartUpload { record })
            .expect("start multipart upload");
        let segment = PhysicalSegmentRef {
            segment_id: 1,
            attempt_id: Uuid::new_v4(),
            pool_uuid: pool,
            set_idx: 0,
            physical_key: "physical/attempt".into(),
            layout_gen: 2,
            offset_in_object: 0,
            plain_len: 7,
            sha256_hex: "test".into(),
            encryption: None,
            inline_bytes: None,
        };
        let cmd = ZonalCommand::UploadPart {
            bucket_name: bucket.into(),
            bucket_instance_id: instance,
            upload_id: "upload".into(),
            part: MultipartPartRecord {
                part_number: 1,
                etag: "abc".into(),
                size: 7,
                last_modified_unix: 102,
                checksum_raw: None,
                internal_crcs: None,
                segment: segment.clone(),
            },
        };
        assert!(
            apply_command(&mut durable, cmd.clone()).is_err(),
            "a reclaimed attempt must never be published"
        );
        durable.gc_queue.push(GcCandidate {
            tx_id: segment.attempt_id,
            bucket_instance_id: instance,
            object_id: object,
            content_gen: 0,
            segments: vec![segment.clone()],
            eligible_after_unix: 110,
        });
        let before = serde_json::to_vec(&durable).expect("persist reservation");
        let mut candidate: ZonalStateMachine = serde_json::from_slice(&before).expect("recover reservation");
        apply_command(&mut candidate, cmd).expect("publish");
        assert!(candidate.gc_queue.is_empty());
        assert_eq!(candidate.buckets[bucket].uploads["upload"].parts[&1].segment, segment);
        assert!(
            candidate.collect_safe_gc_candidates(120).is_empty(),
            "a lost reply cannot turn a published part into a GC target"
        );
        assert!(durable.buckets[bucket].uploads["upload"].parts.is_empty());
        assert_eq!(durable.collect_safe_gc_candidates(120)[0].segments, vec![segment]);

        let rule = rustfs_s3express::state::DirectoryLifecycleRule {
            id: "abort".into(),
            prefix: "logs/".into(),
            enabled: true,
            expiration_days: None,
            abort_incomplete_multipart_days: Some(1),
            object_size_greater_than: None,
            object_size_less_than: None,
        };
        candidate.buckets.get_mut(bucket).expect("bucket").lifecycle = Some(DirectoryLifecycleConfig {
            version: 1,
            rules: vec![rule.clone(), rule],
        });
        assert!(due_commands(&candidate, 86400 + 102).is_empty());
        assert!(Reclamation::Maintenance(86400 + 102).redundant(&candidate));
        assert!(!Reclamation::Maintenance(2 * 86400).redundant(&candidate));
        let due = due_commands(&candidate, 2 * 86400);
        assert_eq!(due.len(), 1, "overlapping rules must not abort the same upload twice");
        for task in due {
            candidate.apply(4, task).expect("abort after expiry");
        }
        assert!(candidate.buckets[bucket].uploads.is_empty());
        assert_eq!(candidate.gc_queue.len(), 1);
        assert!(due_commands(&candidate, 3 * 86400).is_empty());
    }
}
