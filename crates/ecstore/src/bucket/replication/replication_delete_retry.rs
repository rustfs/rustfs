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

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use futures_util::future::join_all;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt, replication_target_arn_deployment_id};
use super::replication_config_store::ReplicationConfigStore;
use super::replication_error_boundary::{Error, Result, is_err_strict_volume_not_found};
use super::replication_filemeta_boundary::{
    REPLICATE_HEAL_DELETE, REPLICATE_INCOMING_DELETE, ReplicateDecision, ReplicationStatusType, ReplicationType,
    ReplicationWorkerOperation, VersionPurgeStatusType, replicate_decision_for_admitted_targets,
};
use super::replication_lock_boundary::ReplicationLockTiming;
use super::replication_logging::{LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_REPLICATION};
use super::replication_metadata_boundary::{
    BucketMetadata, ReplicationMetadataStore, capture_commit_metadata_snapshot_for_options_in,
    get_cached_bucket_incarnation_id_in, load_bucket_metadata_parse_with_presence,
};
use super::replication_object_decision_boundary::{
    delete_replication_creates_marker, is_version_delete_replication, purges_delete_marker,
};
use super::replication_pool::force_delete_pending;
use super::replication_queue_boundary::DeletedObjectReplicationInfo;
use super::replication_resync_boundary::{DeleteRetryRecord, DeleteRetryTarget, map_replication_error};
use super::replication_resyncer::{
    DeleteReplicationAttempt, keeps_source_version_ids, purge_matches_content, replicate_delete_marker_purge_to_targets,
    replicate_delete_retry_attempt,
};
use super::replication_storage_boundary::{
    BucketIncarnationFenceGuard, ListOperations, ObjectInfo, ObjectOptions, ReplicationDeletedObject, ReplicationObjectStore,
    ReplicationStorage, StorageNamespaceLocking,
};
#[cfg(test)]
use super::replication_target_boundary::BucketTargets;
use super::replication_target_boundary::{
    BucketTarget, ReplicationTargetStore, VersionIdentityCapability, configured_delete_retry_target, delete_retry_target_matches,
    recorded_target_as_defined,
};
use super::replication_target_config_bridge::ReplicationTargetConfigBridge;
use rustfs_lifecycle::VersionPurgeStatusType as LifecycleVersionPurgeStatus;
use rustfs_lock::{NamespaceLockGuard, distributed_lock::LockLostSignal};
use rustfs_utils::{crypto::hex, path};
use tracing::warn;

// Older workers interpret plain deletes in mrf.bin without a bucket identity
// check. Only the guarded replay worker consumes this table, so a mixed fleet
// or downgrade can keep processing its existing MRF entries.
const RETRY_PREFIX: &str = "config/replication/delete-retry-v1/";
const EVENT_REPLICATION_DELETE_RETRY_PENDING: &str = "replication_delete_retry_pending";
const REPLAY_PAGE_SIZE: i32 = 100;
// Bound decoded rows and outstanding target requests independently of page size.
const REPLAY_CONCURRENCY: usize = 16;
const MAX_RECORD_BYTES: usize = 1024 * 1024;

fn retry_record_path(record: &DeleteRetryRecord) -> Result<String> {
    let id = record.validated_version().map_err(map_replication_error)?;
    let mtime = record.entry.delete_marker_mtime.ok_or(Error::CorruptedFormat)?;
    let create_marker = record.entry.delete_marker && record.entry.version_id.is_none();
    Ok(record_path(
        record.incarnation,
        &record.entry.bucket,
        &record.entry.object,
        id,
        mtime,
        create_marker,
    ))
}

fn reconstruct(record: &DeleteRetryRecord, source: &ObjectInfo) -> DeletedObjectReplicationInfo {
    // The authoritative source supplies completed target states and
    // current marker/version mappings, which may have advanced after
    // the first failure. Do not write an older saved copy back.
    DeletedObjectReplicationInfo {
        notification_bucket_incarnation: Some(record.incarnation),
        delete_object: ReplicationDeletedObject {
            object_name: record.entry.object.clone(),
            version_id: record.entry.version_id,
            delete_marker_version_id: record.entry.delete_marker_version_id,
            delete_marker: record.entry.delete_marker,
            delete_marker_mtime: source.mod_time,
            replication_state: Some(source.replication_state()),
            ..Default::default()
        },
        bucket: record.entry.bucket.clone(),
        op_type: ReplicationType::Heal,
        event_type: REPLICATE_HEAL_DELETE.to_string(),
        ..Default::default()
    }
}

fn record_path(incarnation: Uuid, bucket: &str, object: &str, version: Uuid, nanos: i64, create_marker: bool) -> String {
    let mut digest = Sha256::new();
    digest.update(incarnation.as_bytes());
    digest.update((bucket.len() as u64).to_be_bytes());
    digest.update(bucket.as_bytes());
    digest.update(object.as_bytes());
    digest.update(version.as_bytes());
    digest.update(nanos.to_be_bytes());
    digest.update([u8::from(create_marker)]);
    format!("{RETRY_PREFIX}{}.bin", hex(digest.finalize()))
}

async fn persist<S: ReplicationStorage>(storage: &Arc<S>, record: &DeleteRetryRecord) -> Result<()> {
    let file = retry_record_path(record)?;
    let bytes = record.encode().map_err(map_replication_error)?;
    match ReplicationConfigStore::create_if_absent_tail_drained(storage.clone(), &file, bytes).await {
        // The record is immutable. A retry of the same admission must not
        // rebind the original ARN to a destination an operator configured later.
        Err(Error::PreconditionFailed) => read_record(storage, &file).await.map(|_| ()),
        result => result,
    }
}

async fn read_record<S: ReplicationStorage>(storage: &Arc<S>, file: &str) -> Result<DeleteRetryRecord> {
    let data = ReplicationConfigStore::read_limited(storage.clone(), file, MAX_RECORD_BYTES).await?;
    let record = DeleteRetryRecord::decode(&data).map_err(map_replication_error)?;
    if retry_record_path(&record)? != file {
        return Err(Error::CorruptedFormat);
    }
    Ok(record)
}

/// The targets the journal record of this delete holds, or `None` when the
/// journal has no record for it.
///
/// Scanner and legacy fast retry may both see the same source PENDING state.
/// They leave these targets to the guarded replay.
pub(crate) async fn held_targets<S: ReplicationStorage>(
    storage: &Arc<S>,
    delete: &DeletedObjectReplicationInfo,
) -> Result<Option<HashSet<String>>> {
    if delete.delete_object.force_delete || delete.op_type == ReplicationType::ExistingObject {
        return Ok(None);
    }
    let Some(version) = delete
        .delete_object
        .version_id
        .or(delete.delete_object.delete_marker_version_id)
        .filter(|version| !version.is_nil())
    else {
        return Ok(None);
    };
    let Some(nanos) = delete
        .delete_object
        .delete_marker_mtime
        .and_then(|mtime| i64::try_from(mtime.unix_timestamp_nanos()).ok())
    else {
        return Ok(None);
    };
    let Some(store) = super::runtime_boundary::object_store_handle() else {
        return Ok(None);
    };
    let incarnation = match delete.notification_bucket_incarnation {
        Some(id) => id,
        None => get_cached_bucket_incarnation_id_in(&store.ctx, &delete.bucket).await?,
    };
    if incarnation.is_nil() {
        return Ok(None);
    }
    let file = record_path(
        incarnation,
        &delete.bucket,
        &delete.delete_object.object_name,
        version,
        nanos,
        delete_replication_creates_marker(&delete.delete_object),
    );
    match read_record(storage, &file).await {
        Ok(record) => Ok(Some(record.targets.into_keys().collect())),
        Err(Error::ConfigNotFound) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The targets this work item still has to reach itself while the journal
/// holds `held` for the same delete; empty leaves the item to the journal.
///
/// A record names the targets the delete was admitted for, and its replay
/// drives those alone. A delete marker is also owed to every target the
/// configuration replicates it to now. One added since the delete is in no
/// record, so only the heal pass reaches it: the heal keeps the targets of its
/// decision that the record does not hold and that have not completed.
///
/// A version delete is owed to its recorded targets and to no other, so its
/// heal keeps nothing.
pub(crate) fn heal_targets_outside_journal(delete: &DeletedObjectReplicationInfo, held: &HashSet<String>) -> Vec<String> {
    if delete.op_type != ReplicationType::Heal || !delete_replication_creates_marker(&delete.delete_object) {
        return Vec::new();
    }
    let state = delete.delete_object.replication_state.as_ref();
    let completed = |arn: &str| state.is_some_and(|state| state.targets.get(arn) == Some(&ReplicationStatusType::Completed));
    delete
        .heal_target_arns
        .iter()
        .filter(|arn| !held.contains(*arn) && !completed(arn))
        .cloned()
        .collect()
}

pub(crate) struct DeleteRetryFence {
    incarnation: Uuid,
    bucket: BucketIncarnationFenceGuard,
    metadata: Arc<NamespaceLockGuard>,
    /// Held only if a target has to be searched for the content of the version,
    /// see [`purge_matches_content`].
    object: Option<NamespaceLockGuard>,
    targets: BTreeMap<String, DeleteRetryTarget>,
    unchanged: BTreeMap<String, DeleteRetryTarget>,
    configured: HashSet<String>,
    previous_version: Option<Uuid>,
}

impl DeleteRetryFence {
    pub(crate) fn incarnation(&self) -> Uuid {
        self.incarnation
    }

    pub(crate) fn target(&self, arn: &str) -> Option<&DeleteRetryTarget> {
        self.targets.get(arn)
    }

    /// The recorded targets that the delete may address, as they are defined
    /// now, those that have confirmed it included. An ARN that an operator has
    /// pointed at another endpoint is not among them: that one never had the
    /// version. A site peer that moved is; see [`recorded_target_as_defined`].
    pub(crate) fn unchanged(&self) -> &BTreeMap<String, DeleteRetryTarget> {
        &self.unchanged
    }

    pub(crate) fn decision(&self) -> ReplicateDecision {
        replicate_decision_for_admitted_targets(&self.targets.keys().cloned().collect::<Vec<_>>())
    }

    pub(crate) fn configured(&self) -> &HashSet<String> {
        &self.configured
    }

    pub(crate) fn previous_version(&self) -> Option<Uuid> {
        self.previous_version
    }

    /// Whether nothing can be written to the source key.
    pub(crate) fn holds_object(&self) -> bool {
        self.object.is_some()
    }

    pub(crate) fn is_lost(&self) -> bool {
        self.bucket.is_lock_lost()
            || self.metadata.is_lock_lost()
            || self.object.as_ref().is_some_and(NamespaceLockGuard::is_lock_lost)
    }

    pub(crate) fn loss_signals(&self) -> Vec<Arc<LockLostSignal>> {
        [
            self.bucket.lock_lost_signal(),
            self.metadata.lock_lost_signal(),
            self.object.as_ref().and_then(NamespaceLockGuard::lock_lost_signal),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

fn current_source<'a>(record: &DeleteRetryRecord, history: &'a [ObjectInfo]) -> Result<Option<&'a ObjectInfo>> {
    let version = record.validated_version().map_err(map_replication_error)?;
    let mtime = record.source_time().map_err(map_replication_error)?;
    let Some(info) = history.iter().find(|info| info.version_id == Some(version)) else {
        return Ok(None);
    };
    let creates_marker = record.entry.delete_marker && record.entry.version_id.is_none();
    let pending_purge = matches!(
        info.version_purge_status,
        LifecycleVersionPurgeStatus::Pending | LifecycleVersionPurgeStatus::Failed
    );
    if creates_marker && (!info.delete_marker || !info.version_purge_status.is_empty()) || !creates_marker && !pending_purge {
        return Ok(None);
    }
    if info.mod_time != Some(mtime) {
        // The exact address exists but the journal cannot prove it is the
        // generation that was admitted. Do not send the recorded delete.
        return Err(Error::PreconditionFailed);
    }
    Ok(Some(info))
}

/// An older version of the key. A target that holds it under the same id keeps
/// the version ids of the source.
fn previous_version(history: &[ObjectInfo], source: &ObjectInfo) -> Option<Uuid> {
    history
        .iter()
        .filter(|info| !info.delete_marker && info.version_purge_status.is_empty() && info.mod_time < source.mod_time)
        .find_map(|info| info.version_id.filter(|id| !id.is_nil()))
}

fn target_pending(delete: &DeletedObjectReplicationInfo, arn: &str) -> bool {
    let Some(state) = delete.delete_object.replication_state.as_ref() else {
        return false;
    };
    let target = state.target_state(arn);
    if is_version_delete_replication(&delete.delete_object) {
        matches!(
            target.version_purge_status,
            VersionPurgeStatusType::Pending | VersionPurgeStatusType::Failed
        )
    } else {
        matches!(
            target.prev_replication_status,
            ReplicationStatusType::Pending | ReplicationStatusType::Failed
        )
    }
}

/// Whether the source marker records no status for `arn`, a target it was
/// committed as PENDING for: another writeback gave the target up since.
fn lost_status(delete: &DeletedObjectReplicationInfo, arn: &str) -> bool {
    delete_replication_creates_marker(&delete.delete_object)
        && delete
            .delete_object
            .replication_state
            .as_ref()
            .is_some_and(|state| !state.targets.contains_key(arn))
}

/// The targets a pending delete is still owed to under this metadata; see
/// [`ReplicationTargetConfigBridge::owed_target_arns`].
fn configured_target_arns(metadata: &BucketMetadata) -> HashSet<String> {
    let defined: HashSet<String> = metadata
        .bucket_target_config
        .as_ref()
        .map(|targets| targets.targets.iter().map(|target| target.arn.clone()).collect())
        .unwrap_or_default();
    metadata
        .replication_config
        .as_ref()
        .map(|config| ReplicationTargetConfigBridge::owed_target_arns(config, &defined))
        .unwrap_or_default()
}

/// Whether the rules replicate the removal of the delete marker `version` to `arn`.
fn replicates_marker_removal(metadata: &BucketMetadata, object: &str, version: Uuid, arn: &str) -> bool {
    let removal = ObjectOpts {
        name: object.to_owned(),
        version_id: Some(version),
        delete_marker: true,
        op_type: ReplicationType::Delete,
        target_arn: arn.to_owned(),
        ..Default::default()
    };
    metadata
        .replication_config
        .as_ref()
        .is_some_and(|config| config.replicate(&removal))
}

fn stored_target<'a>(metadata: &'a BucketMetadata, arn: &str) -> Option<&'a BucketTarget> {
    metadata
        .bucket_target_config
        .as_ref()?
        .targets
        .iter()
        .find(|target| target.arn == arn)
}

fn validate_metadata(metadata: &BucketMetadata, present: bool, incarnation: Uuid) -> Result<()> {
    if !present
        || metadata.bucket_incarnation_id != incarnation
        || metadata.bucket_targets_unreadable()
        || (!metadata.replication_config_xml.is_empty() && metadata.replication_config.is_none())
    {
        return Err(Error::PreconditionFailed);
    }
    Ok(())
}

pub(crate) fn is_live_client_delete(delete: &DeletedObjectReplicationInfo) -> bool {
    delete.event_type == REPLICATE_INCOMING_DELETE
}

/// The source version a live client delete is journaled under, or `None` when
/// the ordinary worker keeps the delete.
///
/// A delete that removes a replicated delete marker by its version is never
/// journaled. The source drops that marker in the commit that accepts the
/// delete and keeps no tombstone for it, so a replay finds no source
/// generation and retires the record without sending the purge. The ordinary
/// worker sends it from the replication state captured at that commit, and
/// leaves an entry for the targets that did not confirm it.
fn journaled_version(delete: &DeletedObjectReplicationInfo) -> Option<Uuid> {
    let object = &delete.delete_object;
    let version = object
        .version_id
        .or(object.delete_marker_version_id)
        .filter(|id| !id.is_nil())?;
    if object.force_delete
        || object.delete_marker_mtime.is_none()
        || !is_live_client_delete(delete)
        || purges_delete_marker(object)
    {
        return None;
    }
    Some(version)
}

/// Persist source admission before it is sent to an in-memory worker. Already
/// committed source metadata remains Pending if the journal itself is unavailable.
pub(crate) async fn admit<S: ReplicationStorage>(storage: &Arc<S>, delete: &DeletedObjectReplicationInfo) -> Result<bool> {
    let Some(incarnation) = delete.notification_bucket_incarnation.filter(|id| !id.is_nil()) else {
        return Ok(false);
    };
    let Some(version) = journaled_version(delete) else {
        return Ok(false);
    };
    let Some(store) = super::runtime_boundary::object_store_handle() else {
        return Ok(false);
    };
    let (metadata, present) = load_bucket_metadata_parse_with_presence(store, &delete.bucket, true).await?;
    validate_metadata(&metadata, present, incarnation)?;
    let configured = configured_target_arns(&metadata);
    let creates_marker = delete_replication_creates_marker(&delete.delete_object);
    let mut targets = BTreeMap::new();
    for arn in delete.admitted_target_arns() {
        if !target_pending(delete, &arn) {
            continue;
        }
        // The durable worker owns the whole pending delete once admitted.
        // Keep ordinary dispatch when a pending target cannot be bound.
        let Some(mut target) = stored_target(&metadata, &arn)
            .filter(|_| configured.contains(&arn))
            .map(configured_delete_retry_target)
        else {
            return Ok(false);
        };
        // A marker-only rule relies on the legacy worker's delayed purge
        // watcher. It does not emit an independently retryable purge.
        if creates_marker && !replicates_marker_removal(&metadata, &delete.delete_object.object_name, version, &arn) {
            return Ok(false);
        }
        if let Some(client) = ReplicationTargetStore::remote_target_client(&delete.bucket, &arn).await
            && delete_retry_target_matches(&target, &client)
        {
            // Targets that allocate their own marker ID retain the ordinary
            // creation and purge path and its recorded destination mapping.
            if creates_marker && client.version_identity_capability().version_addressing_unreliable() {
                return Ok(false);
            }
            target.adopts_source_version |=
                client.version_identity_capability() == VersionIdentityCapability::Adopts || client.is_site_replication_peer();
        }
        targets.insert(arn, target);
    }
    // The advisory MRF fields on their own cannot distinguish a marker
    // creation from the existing delayed marker-purge journal. These records
    // are admitted source operations corroborated by live metadata.
    let Some(record) = DeleteRetryRecord::from_admission(incarnation, delete.to_mrf_entry(), targets) else {
        return Ok(false);
    };
    persist(storage, &record).await?;
    Ok(true)
}

/// See [`DeleteRetryFence::unchanged`].
fn unchanged_targets(
    record: &DeleteRetryRecord,
    configured: &HashSet<String>,
    metadata: &BucketMetadata,
) -> BTreeMap<String, DeleteRetryTarget> {
    record
        .targets
        .iter()
        .filter(|(arn, _)| configured.contains(*arn))
        .filter_map(|(arn, recorded)| {
            let target = recorded_target_as_defined(recorded, stored_target(metadata, arn)?)?;
            Some((arn.clone(), target))
        })
        .collect()
}

/// The recorded targets that a replay of `delete` drives, and whether another
/// one is still owed but cannot be driven: it is not among the `unchanged`
/// ones, so the delete was not admitted for the target that its ARN names now.
fn replay_targets(
    record: &DeleteRetryRecord,
    delete: &DeletedObjectReplicationInfo,
    configured: &HashSet<String>,
    unchanged: &BTreeMap<String, DeleteRetryTarget>,
) -> (BTreeMap<String, DeleteRetryTarget>, bool) {
    let mut targets = BTreeMap::new();
    let mut conflicted = false;
    for (arn, target) in &record.targets {
        // A target whose rule was removed and restored while the record waited
        // for another one has lost its status. The heal leaves every target of
        // the record to this replay, so it is still pending here.
        if !target_pending(delete, arn) && !(lost_status(delete, arn) && configured.contains(arn)) {
            continue;
        }
        if !configured.contains(arn) {
            if is_version_delete_replication(&delete.delete_object) {
                targets.insert(arn.clone(), target.clone());
            }
            continue;
        }
        let Some(target) = unchanged.get(arn) else {
            conflicted = true;
            continue;
        };
        targets.insert(arn.clone(), target.clone());
    }
    (targets, conflicted)
}

/// Removes the marker of `record` from targets that may have received it after
/// it was removed here, and returns whether the record is done. Nothing else
/// says that a target may still have the marker, so the record stays until
/// every target has given it up or is known not to have it.
///
/// The source key is not locked while a marker is sent. Another site can purge
/// the marker then, here and on a target that does not have it yet, and does not
/// repeat that once the marker has arrived there.
async fn take_back_marker(
    store: &Arc<ReplicationObjectStore>,
    record: &DeleteRetryRecord,
    version: Uuid,
    history: &[ObjectInfo],
    metadata: &BucketMetadata,
) -> Result<bool> {
    let entry = &record.entry;
    if !entry.delete_marker || entry.version_id.is_some() || history.iter().any(|info| info.version_id == Some(version)) {
        return Ok(true);
    }
    let created = record.source_time().map_err(map_replication_error)?;
    let older_version = history
        .iter()
        .filter(|info| !info.delete_marker && info.version_purge_status.is_empty())
        .filter(|info| info.mod_time.is_some_and(|time| time < created))
        .find_map(|info| info.version_id.filter(|id| !id.is_nil()));
    let purge = DeletedObjectReplicationInfo {
        delete_object: ReplicationDeletedObject {
            object_name: entry.object.clone(),
            delete_marker_version_id: Some(version),
            delete_marker_mtime: Some(created),
            ..Default::default()
        },
        bucket: entry.bucket.clone(),
        op_type: ReplicationType::Heal,
        event_type: REPLICATE_HEAL_DELETE.to_string(),
        ..Default::default()
    };
    let configured = configured_target_arns(metadata);
    let (mut targets, mut done) = (Vec::new(), true);
    for (arn, recorded) in &record.targets {
        if !configured.contains(arn) || !replicates_marker_removal(metadata, &entry.object, version, arn) {
            continue;
        }
        let Some(client) = ReplicationTargetStore::remote_target_client(&entry.bucket, arn).await else {
            done = false;
            continue;
        };
        // A site peer can move to another address. Its ARN names the site.
        let is_same_site = replication_target_arn_deployment_id(arn).is_some_and(|site| site == client.site_peer_deployment_id);
        if !is_same_site && !delete_retry_target_matches(recorded, &client) {
            continue;
        }
        // Without an older version here the marker must not leave a target before
        // the versions below it. Another target may keep those. A site peer gives
        // them up as well, once no forced delete is owed to it.
        if older_version.is_none() {
            if !client.is_site_replication_peer() {
                continue;
            }
            if force_delete_pending(store, &entry.bucket, &entry.object, arn).await? {
                done = false;
                continue;
            }
        }
        // A replay sends a marker only to a target that keeps the version ids.
        match keeps_source_version_ids(&client, &purge, recorded.adopts_source_version, older_version).await {
            Some(true) => targets.push(arn.clone()),
            Some(false) => {}
            None => {
                warn!(
                    event = EVENT_REPLICATION_DELETE_RETRY_PENDING,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket = %entry.bucket,
                    object = %entry.object,
                    version_id = %version,
                    arn = %arn,
                    reason = "target_version_probe_inconclusive",
                    "Retaining a removed delete marker until the target answers whether it holds it"
                );
                done = false;
            }
        }
    }
    let decision = replicate_decision_for_admitted_targets(&targets);
    let failed = replicate_delete_marker_purge_to_targets(&entry.bucket, &purge, &decision, None).await;
    Ok(done && failed.is_empty())
}

/// `true` means this retry is terminal for the recorded identity. If the
/// source disappeared or now belongs to a newer bucket generation, there is
/// no ordinary delete to replay, but a marker may have to be taken back.
/// Special marker purges keep their own journal.
pub(super) async fn replay_one(record: &DeleteRetryRecord, store: Arc<ReplicationObjectStore>) -> Result<bool> {
    if store.ctx.lock_manager().is_disabled() {
        return Err(Error::PreconditionFailed);
    }
    let version = record.validated_version().map_err(map_replication_error)?;
    // The normal worker already takes the replication lock before source
    // writeback. Keep that direction, then acquire lifecycle, metadata and
    // exact object namespace in the same order as S3 storage mutations.
    let replication_lock = store
        .new_ns_lock(
            &record.entry.bucket,
            &super::replication_resyncer::replication_lock_key(&record.entry.object, Some(version)),
        )
        .await?;
    let serialization = replication_lock
        .get_write_lock_quiet(ReplicationLockTiming::acquire_timeout())
        .await?;
    let bucket = match store
        .acquire_bucket_incarnation_fence(&record.entry.bucket, record.incarnation)
        .await
    {
        Ok(guard) => guard,
        Err(error) if is_err_strict_volume_not_found(&error) => return Ok(true),
        Err(error) => return Err(error),
    };
    let mut opts = ObjectOptions::default();
    bucket.attach_to_object_options(&mut opts);
    let opts =
        capture_commit_metadata_snapshot_for_options_in(&store.ctx, &record.entry.bucket, Some(record.incarnation), opts).await?;
    let metadata_guard = opts
        .object_lock_config_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.metadata_transaction_guard_for(store.id, &record.entry.bucket, Some(record.incarnation)))
        .ok_or(Error::PreconditionFailed)?;
    let (metadata, present) = load_bucket_metadata_parse_with_presence(store.clone(), &record.entry.bucket, true).await?;
    validate_metadata(&metadata, present, record.incarnation)?;

    let namespace = store
        .new_ns_lock(&record.entry.bucket, &path::encode_dir_object(&record.entry.object))
        .await?;
    let configured = configured_target_arns(&metadata);
    let read = async || -> Result<(NamespaceLockGuard, Vec<ObjectInfo>)> {
        let object = namespace.get_read_lock(ReplicationLockTiming::acquire_timeout()).await?;
        let mut opts = opts.clone();
        opts.no_lock = true;
        opts.add_namespace_lock_guard(&object);
        let history = store
            .get_object_versions_for_lifecycle(&record.entry.bucket, &record.entry.object, &opts, record.incarnation)
            .await?;
        Ok((object, history))
    };
    let (object, mut history) = read().await?;
    drop(object);
    // The key is not locked while a target is asked. Only if the replica on one
    // of them has to be found by its content, it is locked until all are done.
    let search = match current_source(record, &history)? {
        Some(source) => {
            let delete = reconstruct(record, source);
            purge_matches_content(&delete, source, &record.targets, &configured, previous_version(&history, source)).await
        }
        None => return take_back_marker(&store, record, version, &history, &metadata).await,
    };
    let object = if search {
        let (object, current) = read().await?;
        history = current;
        Some(object)
    } else {
        None
    };
    drop(opts);
    let Some(source) = current_source(record, &history)? else {
        return take_back_marker(&store, record, version, &history, &metadata).await;
    };
    let mut delete = reconstruct(record, source);
    let unchanged = unchanged_targets(record, &configured, &metadata);
    let (targets, conflicted) = replay_targets(record, &delete, &configured, &unchanged);
    if targets.is_empty() {
        return if conflicted {
            Err(Error::PreconditionFailed)
        } else {
            Ok(true)
        };
    }
    // The targets on the source do not name one that has lost its status.
    delete.heal_target_arns = targets.keys().cloned().collect();
    let previous_version = previous_version(&history, source);
    let fence = DeleteRetryFence {
        incarnation: record.incarnation,
        bucket,
        metadata: metadata_guard,
        object,
        targets,
        unchanged,
        configured,
        previous_version,
    };
    let outcome = replicate_delete_retry_attempt(&delete, store, fence, &serialization, source, &history).await;
    if conflicted {
        return Err(Error::PreconditionFailed);
    }
    Ok(outcome == DeleteReplicationAttempt::Completed)
}

pub(crate) async fn replay(recovery: &NamespaceLockGuard) -> Result<bool> {
    let Some(store) = super::runtime_boundary::object_store_handle() else {
        return Ok(false);
    };
    let mut marker = None;
    let mut pending = false;
    loop {
        let page = store
            .clone()
            .list_objects_v2(
                ReplicationMetadataStore::rustfs_meta_bucket(),
                RETRY_PREFIX,
                marker,
                None,
                REPLAY_PAGE_SIZE,
                false,
                None,
                false,
            )
            .await?;
        for batch in page.objects.chunks(REPLAY_CONCURRENCY) {
            if recovery.is_lock_lost() {
                return Ok(true);
            }
            let records = join_all(
                batch
                    .iter()
                    .map(async |object| (object.name.as_str(), read_record(&store, &object.name).await)),
            )
            .await;
            pending |= replay_batch(&records, |file, record| replay_record(&store, file, record, recovery)).await;
        }
        if !page.is_truncated {
            return Ok(pending);
        }
        marker = Some(page.next_continuation_token.ok_or(Error::CorruptedFormat)?);
    }
}

// Journal paths are hashes, so adjacent rows need not be for the same key.
// Preserve listing order for each key and drain all in-flight work before advancing.
async fn replay_batch<'a, F: Future<Output = Result<bool>>>(
    records: &'a [(&str, Result<DeleteRetryRecord>)],
    replay: impl Fn(&'a str, &'a DeleteRetryRecord) -> F,
) -> bool {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    let mut pending = false;
    for (file, record) in records {
        match record {
            Ok(record) => groups
                .entry((&record.entry.bucket, &record.entry.object))
                .or_default()
                .push((*file, record)),
            Err(Error::ConfigNotFound) => {}
            Err(error) => {
                warn_pending(file, error);
                pending = true;
            }
        }
    }
    let retained = join_all(groups.into_values().map(async |group| {
        let mut pending = false;
        for (file, record) in group {
            match replay(file, record).await {
                Ok(completed) => pending |= !completed,
                Err(error) => {
                    warn_pending(file, &error);
                    pending = true;
                }
            }
        }
        pending
    }))
    .await;
    pending || retained.contains(&true)
}

fn warn_pending(file: &str, error: &Error) {
    warn!(
        event = EVENT_REPLICATION_DELETE_RETRY_PENDING,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION,
        entry = %file,
        error = %error,
        "Retaining replication delete retry until its outcome can be verified"
    );
}

async fn replay_record(
    store: &Arc<ReplicationObjectStore>,
    file: &str,
    record: &DeleteRetryRecord,
    recovery: &NamespaceLockGuard,
) -> Result<bool> {
    if recovery.is_lock_lost() {
        return Ok(false);
    }
    if replay_one(record, store.clone()).await? && !recovery.is_lock_lost() {
        // The immutable path includes the source incarnation, version, action
        // and timestamp. Admission cannot replace it with a different delete.
        match ReplicationConfigStore::delete(store.clone(), file).await {
            Ok(()) | Err(Error::ConfigNotFound) => return Ok(true),
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::OffsetDateTime;

    fn record(incarnation: Uuid, version: Uuid, creates_marker: bool) -> DeleteRetryRecord {
        let delete = DeletedObjectReplicationInfo {
            notification_bucket_incarnation: Some(incarnation),
            delete_object: ReplicationDeletedObject {
                object_name: "path/key".to_owned(),
                version_id: (!creates_marker).then_some(version),
                delete_marker_version_id: creates_marker.then_some(version),
                delete_marker: creates_marker,
                delete_marker_mtime: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            },
            bucket: "source".to_owned(),
            ..Default::default()
        };
        DeleteRetryRecord::from_admission(
            incarnation,
            delete.to_mrf_entry(),
            BTreeMap::from([(
                "arn:replication:target".to_owned(),
                configured_delete_retry_target(&target_at("https://target.example")),
            )]),
        )
        .expect("valid admitted delete")
    }

    /// The target of [`record`], with this endpoint.
    fn target_at(endpoint: &str) -> BucketTarget {
        BucketTarget {
            arn: "arn:replication:target".to_owned(),
            endpoint: endpoint.to_owned(),
            target_bucket: "target".to_owned(),
            secure: true,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn delete_retry_overlaps_distinct_keys_but_serializes_each_key() {
        let first = record(Uuid::from_u128(1), Uuid::from_u128(2), true);
        let mut other = first.clone();
        other.entry.object = "z-other".to_owned();
        let purge = record(first.incarnation, Uuid::from_u128(3), false);
        let rows = [("first", Ok(first)), ("other", Ok(other)), ("purge", Ok(purge))];
        let started = &std::cell::RefCell::new(Vec::new());
        let release = &tokio::sync::Notify::new();
        let mut replay = std::pin::pin!(replay_batch(&rows, |file, _| async move {
            started.borrow_mut().push(file);
            if file == "first" {
                release.notified().await;
            }
            Ok(file != "other")
        }));

        assert!(futures_util::poll!(&mut replay).is_pending());
        assert_eq!(started.borrow().len(), 2);
        assert!(started.borrow().contains(&"first"));
        assert!(started.borrow().contains(&"other"));
        release.notify_one();
        assert!(replay.await, "an incomplete row must keep the replay pending");
        assert_eq!(started.borrow().len(), 3);
        assert_eq!(started.borrow().last(), Some(&"purge"));
    }

    #[tokio::test]
    async fn delete_retry_retains_errors_and_skips_vanished_rows() {
        let missing = ("missing", Err(Error::ConfigNotFound));
        let corrupt = ("corrupt", Err(Error::CorruptedFormat));
        let valid = ("valid", Ok(record(Uuid::from_u128(1), Uuid::from_u128(2), true)));
        assert!(!replay_batch(&[missing], |_, _| std::future::ready(Ok(false))).await);
        assert!(replay_batch(&[corrupt], |_, _| std::future::ready(Ok(true))).await);
        assert!(!replay_batch(std::slice::from_ref(&valid), |_, _| std::future::ready(Ok(true))).await);
        assert!(replay_batch(&[valid], |_, _| std::future::ready(Err(Error::PreconditionFailed))).await);
    }

    #[test]
    fn delete_retry_path_preserves_bucket_incarnation_and_operation() {
        let incarnation = Uuid::from_u128(1);
        let version = Uuid::from_u128(2);
        let marker = retry_record_path(&record(incarnation, version, true)).expect("marker retry path");
        assert_ne!(
            marker,
            retry_record_path(&record(incarnation, version, false)).expect("version purge path")
        );
        assert_ne!(
            marker,
            retry_record_path(&record(Uuid::from_u128(3), version, true)).expect("recreated bucket path")
        );
        assert_ne!(
            marker,
            retry_record_path(&record(incarnation, Uuid::from_u128(3), true)).expect("other marker path")
        );
    }

    fn live_delete(version: Uuid, delete_marker: bool, addresses_marker: bool) -> DeletedObjectReplicationInfo {
        DeletedObjectReplicationInfo {
            delete_object: ReplicationDeletedObject {
                object_name: "path/key".to_owned(),
                version_id: (!addresses_marker).then_some(version),
                delete_marker_version_id: addresses_marker.then_some(version),
                delete_marker,
                delete_marker_mtime: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            },
            bucket: "source".to_owned(),
            event_type: REPLICATE_INCOMING_DELETE.to_owned(),
            ..Default::default()
        }
    }

    #[test]
    fn delete_marker_version_purge_is_not_journaled() {
        let version = Uuid::from_u128(7);
        // A record whose version is gone from the source is retired unsent.
        let retired = record(Uuid::from_u128(2), version, false);
        assert!(
            current_source(&retired, &[])
                .expect("an absent source version is not an error")
                .is_none()
        );

        // The source holds the new marker, and the tombstone of a purged data
        // version, until every target confirmed: both stay journaled.
        assert_eq!(journaled_version(&live_delete(version, true, true)), Some(version));
        assert_eq!(journaled_version(&live_delete(version, false, false)), Some(version));

        // Removing a replicated marker by its version leaves no such evidence.
        let marker_purge = live_delete(version, false, true);
        assert!(is_version_delete_replication(&marker_purge.delete_object));
        assert!(!delete_replication_creates_marker(&marker_purge.delete_object));
        assert_eq!(journaled_version(&marker_purge), None);
    }

    #[test]
    fn delete_retry_requires_the_original_version_and_rejects_reconfigured_target() {
        let version = Uuid::from_u128(1);
        let purge = record(Uuid::from_u128(2), version, false);
        let mut source = ObjectInfo {
            version_id: Some(version),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
            version_purge_status: LifecycleVersionPurgeStatus::Pending,
            ..Default::default()
        };
        assert!(matches!(current_source(&purge, &[source.clone()]), Err(Error::PreconditionFailed)));
        source.mod_time = Some(OffsetDateTime::UNIX_EPOCH);
        assert!(current_source(&purge, &[source]).expect("exact tombstone").is_some());
        let original = &purge.targets["arn:replication:target"];
        let redirected = configured_delete_retry_target(&target_at("https://other.example"));
        assert_ne!(original.fingerprint, redirected.fingerprint);
    }

    fn heal_delete(
        marker: bool,
        heal_targets: &[&str],
        statuses: &[(&str, ReplicationStatusType)],
    ) -> DeletedObjectReplicationInfo {
        let mut delete = live_delete(Uuid::from_u128(9), marker, marker);
        delete.op_type = ReplicationType::Heal;
        delete.event_type = REPLICATE_HEAL_DELETE.to_owned();
        delete.heal_target_arns = heal_targets.iter().map(|arn| (*arn).to_owned()).collect();
        delete.delete_object.replication_state.get_or_insert_default().targets = statuses
            .iter()
            .map(|(arn, status)| ((*arn).to_owned(), status.clone()))
            .collect();
        delete
    }

    /// The journal holds the targets of its record, not the whole delete: a
    /// delete-marker heal still reaches the targets outside the record.
    #[test]
    fn a_marker_heal_keeps_the_targets_the_journal_does_not_hold() {
        use ReplicationStatusType::{Completed, Failed};
        let held: HashSet<String> = HashSet::from(["arn:first".to_owned()]);

        struct Case {
            marker: bool,
            decision: &'static [&'static str],
            stored: &'static [(&'static str, ReplicationStatusType)],
            left: &'static [&'static str],
        }
        let cases = [
            // A target added after the delete has no status yet.
            Case {
                marker: true,
                decision: &["arn:first", "arn:later"],
                stored: &[("arn:first", Failed)],
                left: &["arn:later"],
            },
            // It is retried by the heal while it fails.
            Case {
                marker: true,
                decision: &["arn:first", "arn:later"],
                stored: &[("arn:first", Failed), ("arn:later", Failed)],
                left: &["arn:later"],
            },
            // Once it completed, nothing is left beside the journal.
            Case {
                marker: true,
                decision: &["arn:first", "arn:later"],
                stored: &[("arn:first", Failed), ("arn:later", Completed)],
                left: &[],
            },
            // The record covers the whole decision.
            Case {
                marker: true,
                decision: &["arn:first"],
                stored: &[("arn:first", Failed)],
                left: &[],
            },
            // A version delete is owed to its recorded targets only.
            Case {
                marker: false,
                decision: &["arn:first", "arn:later"],
                stored: &[],
                left: &[],
            },
            // A heal that names no target is left to the journal.
            Case {
                marker: true,
                decision: &[],
                stored: &[("arn:first", Failed)],
                left: &[],
            },
        ];
        for Case {
            marker,
            decision,
            stored,
            left: expected,
        } in cases
        {
            let delete = heal_delete(marker, decision, stored);
            let left = heal_targets_outside_journal(&delete, &held);
            assert_eq!(left, expected, "marker {marker} decision {decision:?} stored {stored:?}");

            // The worker asks again about the item as it was queued.
            let mut queued = delete;
            queued.heal_target_arns = left;
            assert_eq!(heal_targets_outside_journal(&queued, &held), expected);
        }

        // A live delete with a record is always the journal's.
        let mut live = live_delete(Uuid::from_u128(9), true, true);
        live.heal_target_arns = vec!["arn:later".to_owned()];
        assert!(heal_targets_outside_journal(&live, &held).is_empty());
    }

    /// What a replay does for a recorded target, by the status the source holds
    /// for it, whether its rule exists, and whether the target was edited.
    #[test]
    fn a_replay_drives_a_recorded_target_that_is_owed_again() {
        use ReplicationStatusType::{Completed, Failed, Pending};
        const ARN: &str = "arn:replication:target";

        for (status, owed, edited, driven, conflicted) in [
            (Some(Pending), true, false, true, false),
            (Some(Failed), true, false, true, false),
            (Some(Completed), true, false, false, false),
            (Some(Failed), false, false, false, false),
            (Some(Failed), true, true, false, true),
            // Its rule was removed while the record waited for another target.
            (None, false, false, false, false),
            // And restored: nobody else delivers to it.
            (None, true, false, true, false),
            // The record is kept, and the warning with it, instead of being
            // retired with the target unserved.
            (None, true, true, false, true),
        ] {
            let case = format!("status {status:?}, owed {owed}, edited {edited}");
            let record = record(Uuid::from_u128(1), Uuid::from_u128(9), true);
            let mut statuses = vec![("arn:other", Failed)];
            statuses.extend(status.map(|status| (ARN, status)));
            let delete = heal_delete(true, &[], &statuses);
            let mut metadata = BucketMetadata::new("source");
            metadata.bucket_target_config = Some(BucketTargets {
                targets: vec![target_at(if edited {
                    "https://other.example"
                } else {
                    "https://target.example"
                })],
            });
            let configured = if owed {
                HashSet::from([ARN.to_owned()])
            } else {
                HashSet::new()
            };
            let unchanged = unchanged_targets(&record, &configured, &metadata);
            let (targets, conflict) = replay_targets(&record, &delete, &configured, &unchanged);
            assert_eq!((targets.contains_key(ARN), conflict), (driven, conflicted), "{case}");
        }

        // A version delete is owed to the targets that the source records.
        let purge = heal_delete(false, &[], &[]);
        let record = record(Uuid::from_u128(1), Uuid::from_u128(9), false);
        let configured = HashSet::from([ARN.to_owned()]);
        let (targets, conflict) = replay_targets(&record, &purge, &configured, &BTreeMap::new());
        assert_eq!((targets.is_empty(), conflict), (true, false));
    }
}
