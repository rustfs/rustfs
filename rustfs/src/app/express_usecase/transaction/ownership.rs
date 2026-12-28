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

//! The operation lock precedes any reader fences and the checkpoint lock.
//! The checkpoint lock is never held while waiting for readers or deleting
//! data. Every physical address is immutable, even across retries.

use super::*;
use rustfs_s3express::state::{DirectoryDecision, DirectoryOperation, MANIFEST_PAGE_LAYOUT};
use std::collections::BTreeMap;
use std::ops::Deref;

const PER_BUCKET: usize = 256;
const TOTAL: usize = 4096;
pub(super) const LIFECYCLE_BUCKET_CAP: usize = PER_BUCKET / 2;
pub(super) const LIFECYCLE_TOTAL_CAP: usize = TOTAL / 2;
const WINDOW: usize = 64;
const FOREGROUND_LOCK_TIMEOUT: Duration = Duration::from_secs(30);
const RECOVERY_LOCK_TIMEOUT: Duration = Duration::from_millis(500);
const FOREGROUND_FENCE_WAIT: Duration = Duration::from_secs(15);
const FOREGROUND_MAX_FENCE_TIMEOUTS: usize = 2;
const RECOVERY_FENCE_WAIT: Duration = Duration::from_secs(3);
const RECOVERY_MAX_FENCE_TIMEOUTS: usize = 1;

static RECOVERY_WAKE: tokio::sync::Notify = tokio::sync::Notify::const_new();

pub(super) fn wake_recovery() {
    RECOVERY_WAKE.notify_one();
}

pub(super) async fn wait_recovery_wake() {
    RECOVERY_WAKE.notified().await;
}

fn unavailable() -> ExpressError {
    ExpressError::ServiceUnavailable("Directory operation not confirmed".into())
}

type Scope = Option<(Uuid, Vec<String>)>;

pub(super) fn affected_keys(state: &ZonalStateMachine, cmd: &ZonalCommand) -> Result<Scope, ExpressError> {
    use ZonalCommand::*;
    let (bucket, keys) = match cmd {
        PutObjectOrAppend {
            bucket_instance_id, key, ..
        }
        | DeleteObject {
            bucket_instance_id, key, ..
        } => (*bucket_instance_id, vec![key.clone()]),
        CreateMultipartUpload { record, .. } => (record.bucket_instance_id, vec![record.key.clone()]),
        RenameObject {
            bucket_instance_id,
            source_key,
            dest_key,
            ..
        } => (*bucket_instance_id, vec![source_key.clone(), dest_key.clone()]),
        UploadPart {
            bucket_name,
            bucket_instance_id,
            upload_id,
            ..
        }
        | CompleteMultipartUpload {
            bucket_name,
            bucket_instance_id,
            upload_id,
            ..
        }
        | AbortMultipartUpload {
            bucket_name,
            bucket_instance_id,
            upload_id,
            ..
        } => {
            let Some(upload) = state.buckets.get(bucket_name).and_then(|b| b.uploads.get(upload_id)) else {
                return Ok(None);
            };
            (*bucket_instance_id, vec![upload.key.clone()])
        }
        _ => return Ok(None),
    };
    if state
        .directory_operations
        .values()
        .any(|op| op.bucket_instance_id == bucket && op.affected_keys.iter().any(|k| keys.contains(k)))
    {
        return Err(unavailable());
    }
    Ok(Some((bucket, keys)))
}

fn insert(state: &mut ZonalStateMachine, id: Uuid, op: DirectoryOperation) -> Result<(), ExpressError> {
    if state.directory_operations.len() >= TOTAL
        || state.directory_operations.contains_key(&id)
        || state
            .directory_operations
            .values()
            .filter(|o| o.bucket_instance_id == op.bucket_instance_id)
            .count()
            >= PER_BUCKET
        || op.segments.is_empty()
    {
        return Err(unavailable());
    }
    state.directory_operations.insert(id, op);
    Ok(())
}

pub(super) fn consume(state: &mut ZonalStateMachine, id: Uuid) -> Result<GcCandidate, ExpressError> {
    let op = state.directory_operations.remove(&id).ok_or_else(unavailable)?;
    if op.decision != DirectoryDecision::Prepared || op.content_gen != 0 || op.segments.first().is_none_or(|s| s.attempt_id != id)
    {
        return Err(unavailable());
    }
    Ok(GcCandidate {
        tx_id: id,
        bucket_instance_id: op.bucket_instance_id,
        object_id: op.object_id,
        content_gen: 0,
        segments: op.segments,
        eligible_after_unix: 0,
    })
}

// State-machine effects are private to this candidate. They never enter a
// persistent legacy queue. No time-based eligibility or liveness sweep.
pub(super) fn decide(state: &mut ZonalStateMachine, scope: Scope) -> Result<(), ExpressError> {
    for change in std::mem::take(&mut state.gc_queue) {
        let (bucket, keys) = scope.as_ref().ok_or_else(unavailable)?;
        if *bucket != change.bucket_instance_id {
            return Err(unavailable());
        }
        let id = Uuid::new_v4();
        let op = DirectoryOperation {
            decision: DirectoryDecision::Commit,
            bucket_instance_id: *bucket,
            affected_keys: keys.clone(),
            object_id: change.object_id,
            content_gen: change.content_gen,
            segments: change.segments,
        };
        insert(state, id, op)?;
        state.new_directory_decisions.push(id);
    }
    Ok(())
}

async fn lock_with_timeout(store: &Arc<ECStore>, id: Uuid, timeout_dur: Duration) -> Result<NamespaceLockGuard, ExpressError> {
    store
        .new_ns_lock(RUSTFS_META_BUCKET, &format!("s3express/operations/{id}"))
        .await
        .map_err(|_| unavailable())?
        .get_write_lock_quiet(timeout_dur)
        .await
        .map_err(|_| unavailable())
}

async fn lock(store: &Arc<ECStore>, id: Uuid) -> Result<NamespaceLockGuard, ExpressError> {
    lock_with_timeout(store, id, FOREGROUND_LOCK_TIMEOUT).await
}

// Once an in-flight future has been cancelled its durable operation is
// still owned. Resume only those exact IDs at cancellation, never by age.
struct OnCancel {
    store: Arc<ECStore>,
    engine: Option<Arc<ExpressEngine>>,
    ids: Vec<Uuid>,
}

impl OnCancel {
    fn new(store: &Arc<ECStore>, engine: &ExpressEngine) -> Self {
        Self {
            store: store.clone(),
            engine: global_express_engine().filter(|e| std::ptr::eq(e.as_ref(), engine)),
            ids: Vec::new(),
        }
    }
}

impl Drop for OnCancel {
    fn drop(&mut self) {
        if self.ids.is_empty() {
            return;
        }
        let (Some(engine), Ok(handle)) = (self.engine.take(), tokio::runtime::Handle::try_current()) else {
            return;
        };
        let store = self.store.clone();
        let ids = std::mem::take(&mut self.ids);
        handle.spawn(async move {
            let mut needs_retry = false;
            for id in ids {
                if let Err(error) = recover_attempt(|| resume(&store, &engine, id)).await {
                    warn!(%id,%error,"Directory operation requires recovery");
                    needs_retry = true;
                }
            }
            if needs_retry {
                wake_recovery();
            }
        });
    }
}

pub(in crate::app::express_usecase) struct Reservation {
    guard: NamespaceLockGuard,
    id: Uuid,
    recovery: OnCancel,
}
impl Deref for Reservation {
    type Target = NamespaceLockGuard;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}
impl Reservation {
    pub(super) fn id(&self) -> Uuid {
        self.id
    }
    pub(in crate::app::express_usecase) async fn finish(mut self, success: bool) -> Result<(), ExpressError> {
        if !success {
            let engine = self.recovery.engine.as_ref().ok_or_else(unavailable)?;
            finish_locked(&self.recovery.store, engine, self.id, &self.guard).await?;
        }
        self.recovery.ids.clear();
        Ok(())
    }
    pub(in crate::app::express_usecase) async fn resolve<T>(self, result: Result<T, ExpressError>) -> Result<T, ExpressError> {
        self.finish(result.is_ok()).await?;
        result
    }
}

pub(in crate::app::express_usecase) async fn reserve_segment(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket_instance_id: Uuid,
    object_id: Uuid,
    segment: &PhysicalSegmentRef,
    page: Option<&PhysicalSegmentRef>,
) -> Result<Reservation, ExpressError> {
    let id = segment.attempt_id;
    let guard = lock(store, id).await?;
    let mut recovery = OnCancel::new(store, engine);
    let op = DirectoryOperation {
        decision: DirectoryDecision::Prepared,
        bucket_instance_id,
        object_id,
        content_gen: 0,
        affected_keys: vec![],
        segments: std::iter::once(segment).chain(page).cloned().collect(),
    };
    persist_update(store, engine, &[&guard], |sm| {
        check_guard(&guard)?;
        let b = sm
            .buckets
            .values()
            .find(|b| {
                b.bucket_instance_id == bucket_instance_id && b.state == rustfs_s3express::state::DirectoryBucketState::Active
            })
            .ok_or_else(unavailable)?;
        if !b.allowed_pool_uuids.contains(&segment.pool_uuid) {
            return Err(unavailable());
        }
        sm.applied_index = next_index(sm)?;
        insert(sm, id, op)?;
        recovery.ids.push(id);
        Ok(CommandResult::Empty)
    })
    .await?;
    Ok(Reservation { guard, id, recovery })
}

pub(super) struct Completion(OnCancel);
impl Completion {
    pub(super) fn new(store: &Arc<ECStore>, engine: &ExpressEngine) -> Self {
        Self(OnCancel::new(store, engine))
    }
    pub(super) fn track(&mut self, state: &mut ZonalStateMachine) -> Result<(), ExpressError> {
        self.0.ids = std::mem::take(&mut state.new_directory_decisions);
        if self.0.ids.iter().any(|id| {
            state
                .directory_operations
                .get(id)
                .is_none_or(|op| op.decision != DirectoryDecision::Commit)
        }) {
            return Err(unavailable());
        }
        Ok(())
    }
    pub(super) async fn finish(mut self, engine: &ExpressEngine) -> Result<(), ExpressError> {
        while let Some(&id) = self.0.ids.last() {
            resume(&self.0.store, engine, id).await?;
            self.0.ids.pop();
        }
        Ok(())
    }
}

// Complete the current recovery event across transient I/O failures even
// when no disk changes health. No timer, periodic sweep or new work item.
// Each attempt reacquires authority and rereads the durable decision. Never
// replay the client command or treat an error as an acknowledgement.
async fn recover_attempt<T, F>(mut attempt: impl FnMut() -> F) -> Result<T, ExpressError>
where
    F: std::future::Future<Output = Result<T, ExpressError>>,
{
    for _ in 0..2 {
        match attempt().await {
            Err(ExpressError::ServiceUnavailable(_)) => tokio::task::yield_now().await,
            other => return other,
        }
    }
    attempt().await
}

pub(super) async fn recover(context: &AppContext) -> Result<(), ExpressError> {
    let (store, engine) = recover_attempt(|| async {
        let store = current_object_store_handle_for_context(Some(context)).ok_or_else(unavailable)?;
        let engine = get_or_init_express_engine(Some(context)).await?;
        sync_from_ecstore(&store, &engine).await?;
        Ok((store, engine))
    })
    .await?;
    let ids: Vec<_> = engine.state.read().directory_operations.keys().copied().collect();
    let mut result = Ok(());
    for id in ids {
        if let Err(error) = recover_attempt(|| resume_background(&store, &engine, id)).await {
            warn!(%id,%error,"Directory operation has no confirmed outcome");
            result = Err(error);
        }
    }
    result
}

async fn resume(store: &Arc<ECStore>, engine: &ExpressEngine, id: Uuid) -> Result<(), ExpressError> {
    let guard = lock(store, id).await?;
    finish_locked(store, engine, id, &guard).await
}

async fn resume_background(store: &Arc<ECStore>, engine: &ExpressEngine, id: Uuid) -> Result<(), ExpressError> {
    let guard = lock_with_timeout(store, id, RECOVERY_LOCK_TIMEOUT).await?;
    Box::pin(drive_operation(
        store,
        engine,
        id,
        &guard,
        RECOVERY_FENCE_WAIT,
        RECOVERY_MAX_FENCE_TIMEOUTS,
    ))
    .await
}

fn validate_extent(op: &DirectoryOperation, segment: &PhysicalSegmentRef) -> Result<(), ExpressError> {
    if !matches!(segment.layout_gen, 1 | 2) && !manifest::is_page(segment) {
        return Err(unavailable());
    }
    if segment.physical_key != internal_physical_key(op.bucket_instance_id, op.object_id, segment.segment_id, segment.attempt_id)
    {
        return Err(unavailable());
    }
    Ok(())
}

fn finish_locked<'a>(
    store: &'a Arc<ECStore>,
    engine: &'a ExpressEngine,
    id: Uuid,
    guard: &'a NamespaceLockGuard,
) -> futures::future::BoxFuture<'a, Result<(), ExpressError>> {
    Box::pin(drive_operation(
        store,
        engine,
        id,
        guard,
        FOREGROUND_FENCE_WAIT,
        FOREGROUND_MAX_FENCE_TIMEOUTS,
    ))
}

async fn drive_operation(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    id: Uuid,
    guard: &NamespaceLockGuard,
    fence_wait: Duration,
    max_fence_timeouts: usize,
) -> Result<(), ExpressError> {
    sync_from_ecstore(store, engine).await?;
    loop {
        check_guard(guard)?;
        let Some(op) = engine.state.read().directory_operations.get(&id).cloned() else { return Ok(()) };
        if op.decision == DirectoryDecision::Prepared {
            persist_update(store, engine, &[guard], |sm| {
                let current = sm.directory_operations.get_mut(&id).ok_or_else(unavailable)?;
                if current != &op {
                    return Err(unavailable());
                }
                current.decision = DirectoryDecision::Abort;
                sm.applied_index = next_index(sm)?;
                Ok(CommandResult::Empty)
            })
            .await?;
            continue;
        }
        let (zone, pools) = {
            let sm = engine.state.read();
            let bucket = sm
                .buckets
                .values()
                .find(|b| b.bucket_instance_id == op.bucket_instance_id)
                .ok_or_else(unavailable)?;
            (bucket.zone_id.clone(), bucket.allowed_pool_uuids.clone())
        };
        let Some(last) = op.segments.last() else { return Err(unavailable()) };
        validate_extent(&op, last)?;
        if op.decision == DirectoryDecision::Commit && last.layout_gen == MANIFEST_PAGE_LAYOUT {
            // Preserve the exact child addresses before deleting even one.
            // The physical index itself is the final entry to be disposed of.
            let parts = manifest::read_page(store, engine, op.bucket_instance_id, op.object_id, &zone, &pools, last).await?;
            for s in &parts {
                validate_extent(&op, s)?;
            }
            persist_update(store, engine, &[guard], |sm| {
                let current = sm.directory_operations.get_mut(&id).ok_or_else(unavailable)?;
                if current != &op {
                    return Err(unavailable());
                }
                current.segments.last_mut().ok_or_else(unavailable)?.layout_gen = 2;
                current.segments.extend(parts);
                sm.applied_index = next_index(sm)?;
                Ok(CommandResult::Empty)
            })
            .await?;
            continue;
        }
        let count = op
            .segments
            .iter()
            .rev()
            .take(WINDOW)
            .take_while(|s| op.decision == DirectoryDecision::Abort || s.layout_gen != MANIFEST_PAGE_LAYOUT)
            .count();
        let start = op.segments.len().checked_sub(count).ok_or_else(unavailable)?;
        let batch = &op.segments[start..];
        if batch.is_empty() {
            return Err(unavailable());
        }
        let bind = live_directory_pools(store, engine).await?;
        // Acquire each reader fence once, in stable pool order. Partition
        // the bounded window in one pass even when parts span many pools.
        let mut by_pool = BTreeMap::<_, Vec<_>>::new();
        for segment in batch {
            by_pool.entry(segment.pool_uuid).or_default().push(segment);
        }
        for (pool, local) in by_pool {
            let idx = bound_pool_index(&bind, &zone, &pools, pool)?;
            let bound = store.pools.get(idx).ok_or_else(unavailable)?;
            // A valid GET can outlive an admission window. Wait up to the
            // caller's bounded reader-fence budget under this operation lock so
            // one pinned reader never stalls sibling recovery IDs indefinitely.
            let fence = object_lock(store, engine, pool, op.bucket_instance_id, op.object_id).await?;
            let mut timeouts = 0usize;
            let exclusive = loop {
                check_guard(guard)?;
                match fence.get_write_lock_quiet(fence_wait).await {
                    Ok(lease) => break lease,
                    Err(rustfs_lock::error::LockError::Timeout { .. }) => {
                        timeouts = timeouts.saturating_add(1);
                        if timeouts >= max_fence_timeouts {
                            wake_recovery();
                            return Err(unavailable());
                        }
                    }
                    Err(_) => return Err(unavailable()),
                }
            };
            for segment in &local {
                validate_extent(&op, segment)?;
                if segment.layout_gen != 1 && bound.get_disks_by_key(&segment.physical_key).set_index != segment.set_idx {
                    return Err(unavailable());
                }
            }
            // Join every dispatched I/O before interpreting a failed result.
            // Do not drop the reader fence while sibling deletes are running.
            for group in local.chunks(4) {
                check_guard(guard)?;
                check_guard(&exclusive)?;
                let done = futures::future::join_all(
                    group
                        .iter()
                        .map(|s| store.delete_directory_segment(idx, &s.physical_key, guard, &exclusive)),
                )
                .await;
                for status in done {
                    status.map_err(|err| {
                        warn!(%id,%err,"Directory segment deletion not confirmed");
                        unavailable()
                    })?;
                }
            }
            check_guard(&exclusive)?;
        }
        persist_update(store, engine, &[guard], |sm| {
            acknowledge(sm, id, &op, start)?;
            sm.applied_index = next_index(sm)?;
            Ok(CommandResult::Empty)
        })
        .await?;
    }
}

fn acknowledge(
    sm: &mut ZonalStateMachine,
    id: Uuid,
    expected: &DirectoryOperation,
    remaining: usize,
) -> Result<(), ExpressError> {
    let current = sm.directory_operations.get_mut(&id).ok_or_else(unavailable)?;
    if current != expected || current.decision == DirectoryDecision::Prepared || remaining >= current.segments.len() {
        return Err(unavailable());
    }
    current.segments.truncate(remaining);
    if remaining == 0 {
        sm.directory_operations.remove(&id);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn operation(n: usize) -> DirectoryOperation {
        let bucket = Uuid::from_u128(1);
        let object = Uuid::from_u128(2);
        let mut segments = Vec::new();
        for i in 0..n {
            let attempt_id = Uuid::new_v4();
            let segment_id = u32::try_from(i).expect("part number");
            segments.push(PhysicalSegmentRef {
                segment_id,
                attempt_id,
                pool_uuid: Uuid::from_u128(3),
                set_idx: 0,
                physical_key: internal_physical_key(bucket, object, segment_id, attempt_id),
                layout_gen: 2,
                offset_in_object: 0,
                plain_len: 1,
                sha256_hex: "01".repeat(32),
                encryption: None,
                inline_bytes: None,
            });
        }
        DirectoryOperation {
            decision: DirectoryDecision::Commit,
            bucket_instance_id: bucket,
            object_id: object,
            content_gen: 1,
            affected_keys: vec!["log".into()],
            segments,
        }
    }

    #[tokio::test]
    async fn directory_recovery_rechecks_exact_unfinished_id_and_stops_at_the_event_limit() {
        let mut sm = ZonalStateMachine::default();
        let id = Uuid::new_v4();
        let op = operation(1);
        sm.directory_operations.insert(id, op.clone());
        let mut calls = 0;
        recover_attempt(|| {
            calls += 1;
            let result = if calls < 3 {
                Err(unavailable())
            } else {
                acknowledge(&mut sm, id, &op, 0)
            };
            std::future::ready(result)
        })
        .await
        .expect("transient failure cleared");
        assert_eq!(calls, 3);
        assert!(sm.directory_operations.is_empty());
        for (transient, expected) in [(true, 3), (false, 1)] {
            let mut calls = 0;
            let result = recover_attempt(|| {
                calls += 1;
                let error = if transient {
                    unavailable()
                } else {
                    ExpressError::InvalidArgument("invalid operation".into())
                };
                std::future::ready(Err::<(), _>(error))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(calls, expected);
        }
    }

    #[test]
    fn directory_cursor_is_replay_safe_and_prepared_addresses_cannot_be_released() {
        let mut sm = ZonalStateMachine::default();
        let id = Uuid::new_v4();
        let mut op = operation(65);
        op.decision = DirectoryDecision::Prepared;
        insert(&mut sm, id, op.clone()).expect("new operation");
        assert!(acknowledge(&mut sm, id, &op, 0).is_err());
        op.decision = DirectoryDecision::Commit;
        sm.directory_operations.insert(id, op.clone());
        assert!(acknowledge(&mut sm, id, &op, 65).is_err());
        acknowledge(&mut sm, id, &op, 1).expect("first 64 confirmations");
        let bytes = serde_json::to_vec(&sm).expect("checkpoint");
        let mut reopened: ZonalStateMachine = serde_json::from_slice(&bytes).expect("restore");
        assert!(acknowledge(&mut reopened, id, &op, 0).is_err());
        let current = reopened.directory_operations[&id].clone();
        assert_eq!(current.segments, &op.segments[..1]);
        acknowledge(&mut reopened, id, &current, 0).expect("final receipt");
        assert!(reopened.directory_operations.is_empty());
        assert!(reopened.require_available_key(op.bucket_instance_id, "log").is_ok());
    }

    #[test]
    fn directory_address_validation_rejects_another_generation_and_bucket() {
        let op = operation(1);
        let mut wrong = op.segments[0].clone();
        validate_extent(&op, &wrong).expect("exact owner");
        wrong.attempt_id = Uuid::new_v4();
        assert!(validate_extent(&op, &wrong).is_err());
        wrong = op.segments[0].clone();
        wrong.physical_key = internal_physical_key(Uuid::new_v4(), op.object_id, 0, wrong.attempt_id);
        assert!(validate_extent(&op, &wrong).is_err());
        wrong = op.segments[0].clone();
        wrong.layout_gen = 999;
        assert!(validate_extent(&op, &wrong).is_err());
    }

    #[test]
    fn directory_remote_rename_accepts_only_the_exact_live_reservation() {
        let mut sm = ZonalStateMachine::default();
        let mut op = operation(2);
        let leaf = op.segments[0].physical_key.clone();
        let page = op.segments[1].physical_key.clone();
        let id = op.segments[0].attempt_id;
        op.decision = DirectoryDecision::Prepared;
        op.content_gen = 0;
        insert(&mut sm, id, op).expect("prepared");
        assert!(has_prepared_segment(&sm, &leaf));
        assert!(has_prepared_segment(&sm, &page));
        let segment = prepared_segment(&sm, &leaf).expect("prepared slot").1;
        let original_layout = segment.layout_gen;
        let mut duplicate = sm.directory_operations[&id].clone();
        duplicate.segments[0].layout_gen = 999;
        sm.directory_operations.get_mut(&id).expect("op").segments[0].layout_gen = 999;
        assert!(!has_prepared_segment(&sm, &leaf));
        sm.directory_operations.get_mut(&id).expect("op").segments[0].layout_gen = original_layout;
        let invalid_id = Uuid::new_v4();
        sm.directory_operations.insert(invalid_id, duplicate);
        assert!(!has_prepared_segment(&sm, &page));
        sm.directory_operations.remove(&invalid_id);
        assert!(!has_prepared_segment(&sm, &operation(1).segments[0].physical_key));
        for decision in [DirectoryDecision::Abort, DirectoryDecision::Commit] {
            sm.directory_operations.get_mut(&id).expect("registered").decision = decision;
            assert!(!has_prepared_segment(&sm, &leaf));
            assert!(!has_prepared_segment(&sm, &page));
        }
        sm.directory_operations.clear();
        assert!(!has_prepared_segment(&sm, &leaf));
    }

    #[test]
    fn directory_ownership_is_bounded_per_bucket_with_independent_admission() {
        let mut sm = ZonalStateMachine::default();
        for _ in 0..PER_BUCKET {
            insert(&mut sm, Uuid::new_v4(), operation(1)).expect("within bound");
        }
        assert!(insert(&mut sm, Uuid::new_v4(), operation(1)).is_err());
        let mut independent = operation(1);
        independent.bucket_instance_id = Uuid::new_v4();
        let seg = &mut independent.segments[0];
        seg.physical_key =
            internal_physical_key(independent.bucket_instance_id, independent.object_id, seg.segment_id, seg.attempt_id);
        insert(&mut sm, Uuid::new_v4(), independent).expect("unrelated bucket");
        assert_eq!(sm.directory_operations.len(), PER_BUCKET + 1);
    }
}
