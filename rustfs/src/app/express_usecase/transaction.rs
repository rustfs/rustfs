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
use bytes::Bytes;
use rustfs_lock::NamespaceLockGuard;
use rustfs_s3express::state::GcCandidate;
mod ownership;
pub(super) use ownership::{Reservation, reserve_segment};

// Bound the retained serialization and skip large namespaces. The decoded
// copy and its allocations are additional to this byte budget.
const PUBLICATION_LIMIT: usize = 256 * 1024;

// Size is an allocation hint only. A regular append adds one descriptor,
// so leave room for it and for read_to_end to observe EOF. Never trust a
// metadata length as a read limit or let it request an unbounded allocation.
pub(super) fn checkpoint_buffer(size: i64) -> Vec<u8> {
    let hint = usize::try_from(size).unwrap_or_default();
    Vec::with_capacity(hint.saturating_add(2048).min(PUBLICATION_LIMIT))
}

fn encode_checkpoint(state: &ZonalStateMachine, mut buffer: Vec<u8>) -> Result<Vec<u8>, ExpressError> {
    buffer.clear();
    serde_json::to_writer(&mut buffer, state)
        .map_err(|e| ExpressError::InternalError(format!("Failed to encode Express state: {e}")))?;
    Ok(buffer)
}

// Share immutable bytes between the conditional PUT and the private draft.
// A checkpoint can shrink abruptly after a delete. Don't retain a formerly
// large allocation behind a small serialized snapshot.
fn checkpoint_bytes(body: Vec<u8>) -> Bytes {
    if body.len() <= PUBLICATION_LIMIT && body.capacity() > PUBLICATION_LIMIT {
        return Bytes::from(body.into_boxed_slice());
    }
    Bytes::from(body)
}

fn checkpoint_reader(body: Bytes) -> Result<PutObjReader, ExpressError> {
    // Preserve the exact stream hash check performed by PutObjReader::from_vec.
    let sha256 = (!body.is_empty()).then(|| faster_hex::hex_string(&Sha256::digest(&body)));
    PutObjReader::from_prehashed_bytes(body, sha256)
        .map_err(|e| ExpressError::InternalError(format!("Cannot open Express checkpoint write: {e}")))
}

pub(super) struct Publication<S = ECStore> {
    store: std::sync::Weak<S>,
    body: Bytes,
    state: Box<ZonalStateMachine>,
    // V7 snapshot fixture only. V8 never issues speculative addresses.
    #[cfg(test)]
    next_append: Option<Uuid>,
}

impl<S> Publication<S> {
    // Snapshot the private candidate before publish() folds in node-local
    // metrics. Install it only after the conditional write succeeds.
    fn draft(store: &Arc<S>, body: &Bytes, state: &ZonalStateMachine) -> Option<Self> {
        (body.len() <= PUBLICATION_LIMIT && state.append_checksums_sanitized).then(|| Self {
            store: Arc::downgrade(store),
            body: body.clone(),
            state: Box::new(state.clone()),
            #[cfg(test)]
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
        self.store.ptr_eq(&Arc::downgrade(store))
            && self.state.checkpoint_etag.as_deref() == Some(etag)
            && self.body.as_ref() == bytes
    }

    #[cfg(test)]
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
#[cfg(test)]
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

#[cfg(test)]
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

pub(super) fn apply_command(state: &mut ZonalStateMachine, cmd: ZonalCommand) -> Result<CommandResult, ExpressError> {
    let affected = ownership::affected_keys(state, &cmd)?;
    let v8 = state.gc_queue.is_empty();
    let mut page = None;
    if let Some(attempt) = pending_attempt(&cmd) {
        if v8 {
            let owner = ownership::consume(state, attempt)?;
            state.gc_queue.push(owner);
        }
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
    if v8 {
        ownership::decide(state, affected)?;
    }
    Ok(result)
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
    reservation: Reservation,
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    cmd: ZonalCommand,
) -> Result<CommandResult, ExpressError> {
    let result = update_state(store, engine, true, &[&reservation], |sm| {
        check_guard(&reservation)?;
        if pending_attempt(&cmd) != Some(reservation.id()) {
            return Err(ExpressError::ServiceUnavailable("Wrong directory write owner".into()));
        }
        apply_command(sm, cmd)
    })
    .await;
    reservation.resolve(result).await
}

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

#[cfg(test)]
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
    update: impl FnOnce(&mut ZonalStateMachine) -> Result<CommandResult, ExpressError> + Send,
) -> Result<CommandResult, ExpressError> {
    let mut completed = ownership::Completion::new(store, engine);
    let result = persist_update(store, engine, reservations, |state| {
        let result = update(state)?;
        if reclaim {
            completed.track(state)?;
        }
        Ok(result)
    })
    .await?;
    completed.finish(engine).await?;
    Ok(result)
}

#[cfg(test)]
#[derive(Clone, Copy)]
enum Reclamation {
    Skip,
    Foreground(Option<Uuid>),
    Maintenance(i64),
}

#[cfg(test)]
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

// A read can race a newer local publication. Under the exclusive
// checkpoint lock even that regression is invalid. Equal durable revisions
// must identify exactly the same content on both paths.
pub(super) fn confirm_revision(
    local: &ZonalStateMachine,
    index: u64,
    etag: Option<&str>,
    exclusive: bool,
) -> Result<(), ExpressError> {
    if (exclusive && index < local.applied_index)
        || (index == local.applied_index && local.checkpoint_etag.as_deref().is_some_and(|tag| Some(tag) != etag))
    {
        return Err(ExpressError::ServiceUnavailable("Conflicting Express checkpoint revision".into()));
    }
    Ok(())
}

async fn persist_update(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    reservations: &[&NamespaceLockGuard],
    update: impl FnOnce(&mut ZonalStateMachine) -> Result<CommandResult, ExpressError> + Send,
) -> Result<CommandResult, ExpressError> {
    persist_candidate(store, engine, reservations, Box::new(update)).await
}

// Keep the conditional write machinery independent of every command's
// closure and future type. This also bounds the request future's stack.
type ApplyCandidate<'a> = Box<dyn FnOnce(&mut ZonalStateMachine) -> Result<CommandResult, ExpressError> + Send + 'a>;

async fn persist_candidate(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    reservations: &[&NamespaceLockGuard],
    update: ApplyCandidate<'_>,
) -> Result<CommandResult, ExpressError> {
    let mut local = LOCAL_EXPRESS_COMMIT_LOCK.lock().await;
    let guard = commit_guard(store).await?;
    // The watermark publisher takes the same distributed write lock. Keep
    // both reads authoritative and validate the guard before applying either.
    request_view::invalidate();
    let started_at = now_unix_secs();
    let (checkpoint, watermark) = tokio::join!(
        Box::pin(load_state_buffered(store, None, local.take())),
        read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY),
    );
    let (checkpoint, buffer) = checkpoint?;
    let (mut state, etag) = match checkpoint {
        Checkpoint::Loaded(state, etag) => (*state, Some(etag)),
        Checkpoint::Absent => (ZonalStateMachine::default(), None),
        Checkpoint::Unchanged => return Err(ExpressError::InternalError("Missing private Express checkpoint".into())),
    };
    confirm_revision(&engine.state.read(), state.applied_index, etag.as_deref(), true)?;
    check_guard(&guard)?;
    apply_watermark_read(engine, watermark, started_at)?;
    if !state.gc_queue.is_empty() {
        // A legacy v7 record can denote either a reservation or an unlinked
        // upload. Refuse migration until ownership is established offline.
        return Err(ExpressError::ServiceUnavailable("Unresolved legacy directory records".into()));
    }
    sync_same_az_expanded_pools(store, engine, &mut state).await?;
    check_guard(&guard)?;
    state.new_directory_decisions.clear();
    let result = update(&mut state)?;
    if !state.gc_queue.is_empty() || !state.new_directory_decisions.is_empty() {
        return Err(ExpressError::InternalError("Unbound directory operation".into()));
    }
    let encoded = checkpoint_bytes(encode_checkpoint(&state, buffer)?);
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
        write_meta(store, EXPRESS_STATE_META_KEY, checkpoint_reader(encoded)?, etag, &guard, reservations),
    )
    .await?;
    *local = draft.and_then(|snapshot| snapshot.confirmed(committed));
    Ok(result)
}

// Recovery listens for changes in disk availability, capabilities, explicit
// operation wakes, and topology, and backs off periodically (2s..30s) whenever
// durable operations remain unconfirmed after transient faults.
fn recovery_retry_delay(attempt: u32) -> Duration {
    let shift = attempt.min(4);
    let base_ms = (2_000_u64 << shift).min(30_000);
    let jitter_ms = u64::from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_millis(),
    ) % 500;
    Duration::from_millis(base_ms + jitter_ms)
}

async fn recover_on_changes(server: &ServerContextSlot) {
    let first = loop {
        if let Some(context) = server.installed_app_context() {
            break context;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let mut availability = first.object_store().subscribe_directory_recovery();
    let mut topology = first.object_store().subscribe_topology_generation();
    drop(first);
    let mut retry_attempt = 0u32;
    loop {
        let Some(context) = server.installed_app_context() else { return };
        let had_err = match ownership::recover(&context).await {
            Ok(()) => false,
            Err(error) => {
                warn!(%error, "Directory operation recovery incomplete");
                true
            }
        };
        drop(context);
        let has_pending =
            had_err || global_express_engine().is_some_and(|engine| !engine.state.read().directory_operations.is_empty());
        let retry_sleep = if has_pending {
            let delay = recovery_retry_delay(retry_attempt);
            retry_attempt = retry_attempt.saturating_add(1);
            Some(delay)
        } else {
            retry_attempt = 0;
            None
        };
        tokio::select! {
            changed = topology.changed() => {
                if changed.is_err() { return; }
                retry_attempt = 0;
                if let Some(current) = server.subscribe_transport_topology() {
                    topology = current;
                }
            }
            event = availability.recv() => match event {
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    retry_attempt = 0;
                    // Coalesce bursts. Any signal following this point remains
                    // available even if it arrives in the middle of recovery.
                    let _ = availability.try_recv();
                }
            },
            () = ownership::wait_recovery_wake() => {
                retry_attempt = 0;
            }
            () = async {
                match retry_sleep {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
    }
}

pub(crate) fn spawn_maintenance(server: Arc<ServerContextSlot>, shutdown: tokio_util::sync::CancellationToken) {
    DirectoryPublication::install_repair_authority(repair::check);
    if ![ENV_RUSTFS_ZONE_ID, ENV_RUSTFS_ZONES]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
    {
        return;
    }
    let probe_stop = shutdown.clone();
    let probe_server = server.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = probe_stop.cancelled() => {}
            () = crate::app::storage_api::express_usecase::NotificationSys::run_directory_writer_probe(|| {
                let context = probe_server.installed_app_context()?;
                let store = context.object_store();
                if store.is_retired() {
                    return None;
                }
                directory_zone_digest(store.pools.len())
            }) => {}
        }
    });
    let recovery_server = server.clone();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = stop.cancelled() => {}
            () = recover_on_changes(&recovery_server) => {}
        }
    });
    tokio::spawn(async move {
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(1), Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut startup = true;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tick.tick() => {}
            }
            let Some(context) = server.installed_app_context() else { continue };
            tokio::select! {
                _ = shutdown.cancelled() => return,
                () = async {
                    if startup {
                        tick.reset_after(maintenance_offset(&context.local_node_name().get().await));
                        startup = false;
                    }
                    if let Err(error) = lifecycle(&context, now_unix_secs()).await {
                        warn!(%error, "Directory lifecycle evaluation failed");
                    }
                    inventory::run_due_inventory(Some(context)).await;
                } => {}
            }
        }
    });
}

fn due_commands(state: &ZonalStateMachine, now: i64) -> Vec<ZonalCommand> {
    // Expiration by days is evaluated at the UTC day boundary. Keep each commit
    // bounded and reserve at least half of per-bucket and cluster operation
    // slots for foreground client writes/deletes/renames.
    let mut total_ops = state.directory_operations.len();
    if total_ops >= ownership::LIFECYCLE_TOTAL_CAP {
        return Vec::new();
    }
    let mut per_bucket_ops: std::collections::HashMap<Uuid, usize> = std::collections::HashMap::new();
    for op in state.directory_operations.values() {
        *per_bucket_ops.entry(op.bucket_instance_id).or_default() += 1;
    }
    let day = now - now.rem_euclid(86400);
    let mut expired = std::collections::HashSet::new();
    let mut out = Vec::new();
    for b in state
        .buckets
        .values()
        .filter(|b| b.lifecycle.is_some() && b.state == rustfs_s3express::state::DirectoryBucketState::Active)
    {
        for cmd in state.evaluate_lifecycle_expirations(&b.name, day) {
            if total_ops >= ownership::LIFECYCLE_TOTAL_CAP || out.len() >= 64 {
                return out;
            }
            // The first decision claims its key until disk confirmation. Resolve
            // MPU IDs against this checkpoint so a second expiration for the same
            // name cannot roll back the entire batch, including unrelated keys.
            if let Ok(Some((bucket, keys))) = ownership::affected_keys(state, &cmd)
                && keys.len() == 1
            {
                let bucket_count = per_bucket_ops.get(&bucket).copied().unwrap_or(0);
                if bucket_count < ownership::LIFECYCLE_BUCKET_CAP && expired.insert((bucket, keys)) {
                    *per_bucket_ops.entry(bucket).or_default() = bucket_count + 1;
                    total_ops += 1;
                    out.push(cmd);
                }
            }
        }
    }
    out
}

#[cfg(test)]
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

async fn lifecycle(context: &AppContext, now: i64) -> Result<(), ExpressError> {
    let engine = get_or_init_express_engine(Some(context)).await?;
    let store = current_object_store_handle_for_context(Some(context))
        .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
    sync_from_ecstore(&store, &engine).await?;
    if due_commands(&engine.state.read(), now).is_empty() {
        return Ok(());
    }
    match update_state(&store, &engine, true, &[], |state| {
        let commands = due_commands(state, now);
        if commands.is_empty() {
            return Err(ExpressError::NotModified("No due directory lifecycle commands".into()));
        }
        for cmd in commands {
            apply_command(state, cmd)?;
        }
        Ok(CommandResult::Empty)
    })
    .await
    {
        Ok(_) | Err(ExpressError::NotModified(_)) => Ok(()),
        Err(err) => Err(err),
    }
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
    #[test]
    fn directory_revision_rejects_forks_and_exclusive_rollback() {
        let mut local = state(9);
        local.checkpoint_etag = Some("current".into());
        for exclusive in [true, false] {
            assert!(confirm_revision(&local, 9, Some("different"), exclusive).is_err());
            assert!(confirm_revision(&local, 9, None, exclusive).is_err());
            assert!(confirm_revision(&local, 9, Some("current"), exclusive).is_ok());
            assert!(confirm_revision(&local, 10, Some("newer"), exclusive).is_ok());
        }
        assert!(confirm_revision(&local, 8, Some("older"), true).is_err());
        assert!(confirm_revision(&local, 8, Some("older"), false).is_ok());
    }

    fn state(index: u64) -> ZonalStateMachine {
        ZonalStateMachine {
            applied_index: index,
            ..Default::default()
        }
    }
    #[test]
    fn checkpoint_encoding_reuses_validated_input_and_discards_old_suffixes() {
        let mut checkpoint = state(1);
        checkpoint.legacy_general_reserved_names.insert("before".repeat(8192));
        let prior = serde_json::to_vec(&checkpoint).expect("prior body");
        let mut buffer = checkpoint_buffer(prior.len() as i64);
        buffer.extend_from_slice(&prior);
        let allocation = buffer.as_ptr();
        checkpoint.applied_index = 2;
        checkpoint.legacy_general_reserved_names.insert("added".repeat(256));
        let buffer = encode_checkpoint(&checkpoint, buffer).expect("growing checkpoint");
        assert_eq!(allocation, buffer.as_ptr());
        assert_eq!(buffer, serde_json::to_vec(&checkpoint).expect("grown reference"));
        checkpoint.applied_index = 3;
        checkpoint.legacy_general_reserved_names.clear();
        let buffer = encode_checkpoint(&checkpoint, buffer).expect("shrinking checkpoint");
        assert_eq!(allocation, buffer.as_ptr());
        assert_eq!(buffer, serde_json::to_vec(&checkpoint).expect("shrunk reference"));
    }

    #[test]
    fn checkpoint_size_hint_limits_preallocation_only() {
        let mut checkpoint = state(4);
        checkpoint
            .legacy_general_reserved_names
            .insert("z".repeat(PUBLICATION_LIMIT + 1));
        let expected = serde_json::to_vec(&checkpoint).expect("large reference");
        for hint in [-1, 0, 1, i64::MAX] {
            let buffer = checkpoint_buffer(hint);
            assert!(buffer.capacity() <= PUBLICATION_LIMIT);
            assert_eq!(encode_checkpoint(&checkpoint, buffer).expect("full body"), expected);
        }
    }

    #[tokio::test]
    async fn checkpoint_reader_preserves_payload_and_legacy_sha256_checks() {
        use rustfs_rio::HashReaderMut;
        for size in [0, 1, 65536, PUBLICATION_LIMIT + 1] {
            let data = vec![0xA5; size];
            let reference = PutObjReader::from_vec(data.clone());
            let mut reader = checkpoint_reader(checkpoint_bytes(data.clone())).expect("shared body");
            assert_eq!(reader.size(), reference.size());
            assert_eq!(reader.actual_size(), reference.actual_size());
            assert_eq!(reader.as_hash_reader().content_sha256(), reference.as_hash_reader().content_sha256());
            let mut bytes = Vec::new();
            reader.stream.read_to_end(&mut bytes).await.expect("validated stream");
            assert_eq!(bytes, data);
        }
    }

    #[test]
    fn checkpoint_draft_shares_exact_bytes_after_a_shrinking_publication() {
        let mut checkpoint = state(5);
        checkpoint.sanitize_legacy_append_checksums();
        let oversized = Vec::with_capacity(PUBLICATION_LIMIT * 2);
        let bytes = checkpoint_bytes(encode_checkpoint(&checkpoint, oversized).expect("short body"));
        let store = Arc::new(());
        let draft = Publication::draft(&store, &bytes, &checkpoint).expect("bounded draft");
        assert_eq!(draft.body.as_ptr(), bytes.as_ptr());
        drop(bytes);
        let retained = draft.body.try_into_mut().expect("draft owns the only reference");
        assert!(retained.capacity() <= PUBLICATION_LIMIT);
        assert_eq!(&retained[..], serde_json::to_vec(&checkpoint).expect("complete reference"));
    }

    #[test]
    fn publication_reuse_requires_the_exact_durable_body_and_store() {
        let store = Arc::new(1);
        let mut original = state(7);
        original.sanitize_legacy_append_checksums();
        let body = checkpoint_bytes(serde_json::to_vec(&original).expect("serialize checkpoint"));
        let snapshot = || {
            Publication::draft(&store, &body, &original)
                .expect("eligible checkpoint")
                .confirmed(Some("revision".to_owned()))
                .expect("confirmed checkpoint")
        };
        let mut changed = body.to_vec();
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
        assert!(Publication::draft(&store, &Bytes::from_static(b"legacy"), &checkpoint).is_none());
        checkpoint.sanitize_legacy_append_checksums();
        assert!(Publication::draft(&store, &Bytes::from(vec![0; PUBLICATION_LIMIT + 1]), &checkpoint).is_none());
        let body = checkpoint_bytes(serde_json::to_vec(&checkpoint).expect("serialize checkpoint"));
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
        fn directory_lifecycle_serializes_expirations_by_key_and_keeps_other_keys_moving() {
            let (mut sm, _) = planned();
            sm.gc_queue.clear();
            let bucket = sm.buckets.get_mut(NAME).expect("bucket");
            bucket.lifecycle = Some(DirectoryLifecycleConfig {
                version: 1,
                rules: vec![rustfs_s3express::state::DirectoryLifecycleRule {
                    id: "expire".into(),
                    prefix: String::new(),
                    enabled: true,
                    expiration_days: Some(1),
                    abort_incomplete_multipart_days: Some(1),
                    object_size_greater_than: None,
                    object_size_less_than: None,
                }],
            });
            for (id, key) in [("a", "log"), ("b", "log"), ("c", "other")] {
                let object_id = Uuid::new_v4();
                let attempt = Uuid::new_v4();
                let mut segment = bucket.objects["log"].segments[0].clone();
                segment.segment_id = 1;
                segment.attempt_id = attempt;
                segment.physical_key = internal_physical_key(BUCKET, object_id, 1, attempt);
                let part = MultipartPartRecord {
                    part_number: 1,
                    etag: id.into(),
                    size: segment.plain_len,
                    last_modified_unix: NOW,
                    checksum_raw: None,
                    internal_crcs: None,
                    segment,
                };
                let upload = MultipartUploadRecord {
                    upload_id: id.into(),
                    bucket_instance_id: BUCKET,
                    key: key.into(),
                    object_id,
                    initiated_at_unix: NOW,
                    content_type: "text/plain".into(),
                    user_metadata: BTreeMap::new(),
                    encryption_algorithm: DirectorySseAlgorithm::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: false,
                    checksum_algorithm: None,
                    checksum_type: None,
                    parts: BTreeMap::from([(1, part)]),
                };
                bucket.uploads.insert(id.into(), upload);
            }

            let due = 2 * 86_400;
            let mut batch = due_commands(&sm, due).into_iter();
            assert_eq!(batch.len(), 2, "the object and both uploads share one lock scope");
            let expire = batch.next().expect("object due");
            assert!(matches!(expire, ZonalCommand::DeleteObject { .. }));
            apply_command(&mut sm, expire).expect("decide object expiry");
            let remaining = due_commands(&sm, due);
            assert!(matches!(remaining.as_slice(), [ZonalCommand::AbortMultipartUpload { upload_id, .. }] if upload_id == "c"));
            apply_command(&mut sm, batch.next().expect("independent upload")).expect("decide unrelated abort");
            assert!(due_commands(&sm, due).is_empty(), "the same key still has a durable owner");

            for left in [1, 0] {
                // Simulate the checkpoint after the previous batch was fully acknowledged.
                sm.new_directory_decisions.clear();
                sm.directory_operations.clear();
                let mut due_now = due_commands(&sm, due);
                assert_eq!(due_now.len(), 1, "two different upload IDs still conflict on their key");
                apply_command(&mut sm, due_now.pop().expect("one due upload")).expect("decide abort");
                assert_eq!(sm.buckets[NAME].uploads.len(), left);
                assert!(due_commands(&sm, due).is_empty());
            }
        }

        #[test]
        fn directory_transaction_recovery_preserves_decision_and_isolates_only_affected_keys() {
            use rustfs_s3express::state::DirectoryDecision;
            let (mut sm, _) = planned();
            // Create a v8 fixture with the same two immutable parts.
            sm.gc_queue.clear();
            let delete = ZonalCommand::DeleteObject {
                tx_id: Uuid::new_v4(),
                bucket_name: NAME.into(),
                bucket_instance_id: BUCKET,
                key: "log".into(),
                conditions: ObjectConditions::default(),
                now_unix: NOW,
            };
            let result = apply_command(&mut sm, delete.clone()).expect("decide deletion");
            assert!(matches!(result, CommandResult::Deleted { existed: true }));
            assert!(sm.gc_queue.is_empty());
            let mut durable: ZonalStateMachine =
                serde_json::from_slice(&serde_json::to_vec(&sm).expect("checkpoint")).expect("recover");
            assert!(durable.require_available_key(BUCKET, "log").is_err());
            assert!(durable.require_available_key(BUCKET, "unrelated").is_ok());
            assert!(durable.require_available_key(Uuid::new_v4(), "log").is_ok());
            assert!(apply_command(&mut durable, delete).is_err());
            let op = durable.directory_operations.values().next().expect("in flight");
            assert_eq!(op.decision, DirectoryDecision::Commit);
            assert_eq!(op.segments.len(), 2);
            assert!(
                durable
                    .apply(
                        6,
                        ZonalCommand::DeleteDirectoryBucket {
                            bucket_name: NAME.into(),
                            bucket_instance_id: BUCKET
                        }
                    )
                    .is_err()
            );
        }

        #[test]
        fn directory_prepared_append_consumed_exactly_once_and_never_speculated() {
            use rustfs_s3express::state::{DirectoryDecision, DirectoryOperation};
            let (mut sm, id) = planned();
            sm.gc_queue.clear();
            let command = append(2, id);
            let ZonalCommand::PutObjectOrAppend { new_segment, .. } = &command else { unreachable!() };
            let op = DirectoryOperation {
                decision: DirectoryDecision::Prepared,
                affected_keys: vec![],
                bucket_instance_id: BUCKET,
                object_id: OBJECT,
                content_gen: 0,
                segments: vec![new_segment.clone()],
            };
            sm.directory_operations.insert(id, op);
            let bytes = serde_json::to_vec(&sm).expect("prepare");
            assert!(!String::from_utf8_lossy(&bytes).contains("gc_queue"));
            let mut candidate: ZonalStateMachine = serde_json::from_slice(&bytes).expect("read prepared");
            let mut aborted = candidate.clone();
            aborted.directory_operations.get_mut(&id).expect("owner").decision = DirectoryDecision::Abort;
            assert!(apply_command(&mut aborted, command.clone()).is_err());
            apply_command(&mut candidate, command.clone()).expect("commit");
            assert_eq!(candidate.buckets[NAME].objects["log"].part_count, 3);
            assert!(candidate.directory_operations.is_empty() && candidate.gc_queue.is_empty());
            assert!(apply_command(&mut candidate, command).is_err());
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
            let body = checkpoint_bytes(serde_json::to_vec(&sm).expect("checkpoint"));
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
            let body = checkpoint_bytes(serde_json::to_vec(&sm).expect("checkpoint"));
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

    #[test]
    fn due_commands_reserves_foreground_operation_slots_and_backoff_caps_at_thirty_seconds() {
        for (attempt, min_ms, max_ms) in [
            (0, 2_000, 2_500),
            (1, 4_000, 4_500),
            (2, 8_000, 8_500),
            (3, 16_000, 16_500),
            (4, 30_000, 30_500),
            (99, 30_000, 30_500),
        ] {
            let ms = recovery_retry_delay(attempt).as_millis();
            assert!((min_ms..max_ms).contains(&ms), "attempt={attempt} delay={ms}ms");
        }

        let bucket = "quota--use1-az4--x-s3";
        let instance = Uuid::from_u128(77);
        let pool = Uuid::from_u128(88);
        let mut sm = ZonalStateMachine::default();
        sm.apply(
            1,
            ZonalCommand::CreateDirectoryBucket {
                bucket_name: bucket.into(),
                bucket_instance_id: instance,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                zone_id: "use1-az4".into(),
                primary_pool_uuid: pool,
                allowed_pool_uuids: vec![pool],
                topology_epoch: 1,
                tags: BTreeMap::new(),
                now_unix: 100,
            },
        )
        .expect("create bucket");
        sm.buckets.get_mut(bucket).expect("bucket").lifecycle = Some(DirectoryLifecycleConfig {
            version: 1,
            rules: vec![rustfs_s3express::state::DirectoryLifecycleRule {
                id: "abort-old".into(),
                prefix: String::new(),
                enabled: true,
                expiration_days: None,
                abort_incomplete_multipart_days: Some(1),
                object_size_greater_than: None,
                object_size_less_than: None,
            }],
        });
        sm.apply(
            2,
            ZonalCommand::CreateMultipartUpload {
                record: MultipartUploadRecord {
                    upload_id: "u-1".into(),
                    bucket_instance_id: instance,
                    key: "pending.bin".into(),
                    object_id: Uuid::new_v4(),
                    initiated_at_unix: 100,
                    content_type: "application/octet-stream".into(),
                    user_metadata: BTreeMap::new(),
                    encryption_algorithm: DirectorySseAlgorithm::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: false,
                    checksum_algorithm: None,
                    checksum_type: None,
                    parts: BTreeMap::new(),
                },
            },
        )
        .expect("create upload");

        // Fill bucket directory_operations up to LIFECYCLE_BUCKET_CAP (128): lifecycle must yield
        // so the remaining 128 slots stay reserved for foreground client operations!
        for i in 0..ownership::LIFECYCLE_BUCKET_CAP {
            sm.directory_operations.insert(
                Uuid::new_v4(),
                rustfs_s3express::state::DirectoryOperation {
                    decision: rustfs_s3express::state::DirectoryDecision::Commit,
                    bucket_instance_id: instance,
                    object_id: Uuid::new_v4(),
                    content_gen: 1,
                    affected_keys: vec![format!("busy-{i}")],
                    segments: Vec::new(),
                },
            );
        }
        assert!(due_commands(&sm, 2 * 86400).is_empty());
    }
}
