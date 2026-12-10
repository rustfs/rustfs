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

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use uuid::Uuid;

use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt};
use super::replication_config_store::ReplicationConfigStore;
use super::replication_error_boundary::{Error, Result};
use super::replication_filemeta_boundary::{
    MrfOpKind, MrfReplicateEntry, REPLICATE_HEAL_DELETE, REPLICATE_INCOMING_DELETE, ReplicateDecision, ReplicationStatusType,
    ReplicationType, ReplicationWorkerOperation, VersionPurgeStatusType, replicate_decision_for_admitted_targets,
};
use super::replication_lock_boundary::ReplicationLockTiming;
use super::replication_logging::{LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_REPLICATION};
use super::replication_object_decision_boundary::{delete_replication_creates_marker, is_version_delete_replication};
use super::replication_queue_boundary::DeletedObjectReplicationInfo;
use super::replication_resyncer::{DeleteReplicationAttempt, replicate_delete_retry_attempt};
use super::replication_storage_boundary::{
    HTTPPreconditions, ListOperations, ObjectInfo, ObjectOptions, ReplicationDeletedObject, ReplicationStorage,
    StorageNamespaceLocking, WriteCompletion,
};
use super::replication_target_boundary::{ReplicationTargetStore, TargetClient, VersionIdentityCapability};
use crate::bucket::metadata::{BucketMetadata, load_bucket_metadata_parse_with_presence};
use crate::bucket::metadata_sys::capture_commit_metadata_snapshot_for_options_in;
use crate::bucket::{remote_s3_client::RemoteS3EndpointSpec, target::BucketTarget};
use crate::error::is_err_strict_volume_not_found;
use crate::store::{BucketIncarnationFenceGuard, ECStore};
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
const MAX_RECORD_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeleteRetryTarget {
    fingerprint: [u8; 32],
    adopts_source_version: bool,
}

impl DeleteRetryTarget {
    fn observe(target: &TargetClient) -> Self {
        Self {
            fingerprint: Self::fingerprint(&target.endpoint, &target.bucket, &target.site_peer_deployment_id, target.secure),
            adopts_source_version: target.version_identity_capability() == VersionIdentityCapability::Adopts
                || target.is_site_replication_peer(),
        }
    }

    fn from_config(target: &BucketTarget) -> Self {
        Self {
            fingerprint: Self::fingerprint(
                &RemoteS3EndpointSpec::from(target).endpoint_url(),
                &target.target_bucket,
                target.deployment_id.trim(),
                target.secure,
            ),
            adopts_source_version: !target.deployment_id.trim().is_empty(),
        }
    }

    fn matches_config(&self, target: &Self) -> bool {
        self.fingerprint == target.fingerprint
    }

    pub(crate) fn matches(&self, target: &TargetClient) -> bool {
        self.fingerprint == Self::fingerprint(&target.endpoint, &target.bucket, &target.site_peer_deployment_id, target.secure)
    }

    pub(crate) fn adopts_source_version(&self) -> bool {
        self.adopts_source_version
    }

    fn fingerprint(endpoint: &str, bucket: &str, deployment: &str, secure: bool) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update([u8::from(secure)]);
        for part in [endpoint, bucket, deployment] {
            digest.update(part.as_bytes());
            // Endpoints, S3 names, and deployment IDs cannot contain NUL.
            digest.update([0]);
        }
        digest.finalize().into()
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct DeleteRetryRecord {
    incarnation: Uuid,
    entry: MrfReplicateEntry,
    targets: BTreeMap<String, DeleteRetryTarget>,
}

impl DeleteRetryRecord {
    fn new(delete: &DeletedObjectReplicationInfo, targets: BTreeMap<String, DeleteRetryTarget>) -> Option<Self> {
        let incarnation = delete.notification_bucket_incarnation.filter(|id| !id.is_nil())?;
        let mut entry = delete.to_mrf_entry();
        // The advisory MRF fields on their own cannot distinguish a marker
        // creation from the existing delayed marker-purge journal. Records
        // here correspond only to admitted source operations with a version
        // and original timestamp that can be corroborated in live metadata.
        if entry.force_delete || entry.delete_marker_mtime.is_none() || targets.is_empty() {
            return None;
        }
        entry.target_arns = targets.keys().cloned().collect();
        let record = Self {
            incarnation,
            entry,
            targets,
        };
        record.validated_version().ok()?;
        Some(record)
    }

    fn path(&self) -> Result<String> {
        let id = self.validated_version()?;
        let mtime = self.entry.delete_marker_mtime.ok_or(Error::CorruptedFormat)?;
        let create_marker = self.entry.delete_marker && self.entry.version_id.is_none();
        Ok(record_path(
            self.incarnation,
            &self.entry.bucket,
            &self.entry.object,
            id,
            mtime,
            create_marker,
        ))
    }

    fn validated_version(&self) -> Result<Uuid> {
        let version = self.entry.version_id.or(self.entry.delete_marker_version_id);
        let invalid_version = self.entry.version_id.is_some()
            && self.entry.delete_marker_version_id.is_some()
            && self.entry.version_id != self.entry.delete_marker_version_id;
        if self.incarnation.is_nil()
            || self.entry.op != MrfOpKind::Delete
            || self.entry.force_delete
            || self.entry.force_delete_id.is_some()
            || self.targets.is_empty()
            || !self.entry.target_arns.iter().eq(self.targets.keys())
            || invalid_version
        {
            return Err(Error::CorruptedFormat);
        }
        // A null version can be replaced under the same remote id. Scoped
        // replay requires a unique, immutable version address.
        version.filter(|version| !version.is_nil()).ok_or(Error::CorruptedFormat)
    }

    fn source_time(&self) -> Result<OffsetDateTime> {
        self.entry
            .delete_marker_mtime
            .and_then(|nanos| OffsetDateTime::from_unix_timestamp_nanos(nanos.into()).ok())
            .ok_or(Error::CorruptedFormat)
    }

    fn reconstruct(&self, source: &ObjectInfo) -> DeletedObjectReplicationInfo {
        // The authoritative source supplies completed target states and
        // current marker/version mappings, which may have advanced after
        // the first failure. Do not write an older saved copy back.
        DeletedObjectReplicationInfo {
            notification_bucket_incarnation: Some(self.incarnation),
            delete_object: ReplicationDeletedObject {
                object_name: self.entry.object.clone(),
                version_id: self.entry.version_id,
                delete_marker_version_id: self.entry.delete_marker_version_id,
                delete_marker: self.entry.delete_marker,
                delete_marker_mtime: source.mod_time,
                replication_state: Some(source.replication_state()),
                ..Default::default()
            },
            bucket: self.entry.bucket.clone(),
            op_type: ReplicationType::Heal,
            event_type: REPLICATE_HEAL_DELETE.to_string(),
            ..Default::default()
        }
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
    let file = record.path()?;
    let bytes = rmp_serde::to_vec_named(record).map_err(Error::other)?;
    match crate::config::com::save_config_with_opts_quiet(
        storage.clone(),
        &file,
        bytes,
        &ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            }),
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            ..Default::default()
        },
    )
    .await
    {
        // The record is immutable. A retry of the same admission must not
        // rebind the original ARN to a destination an operator configured later.
        Err(Error::PreconditionFailed) => read_record(storage, &file).await.map(|_| ()),
        result => result,
    }
}

async fn read_record<S: ReplicationStorage>(storage: &Arc<S>, file: &str) -> Result<DeleteRetryRecord> {
    let data = ReplicationConfigStore::read_limited(storage.clone(), file, MAX_RECORD_BYTES).await?;
    let record: DeleteRetryRecord = rmp_serde::from_slice(&data).map_err(|_| Error::CorruptedFormat)?;
    if record.path()? != file {
        return Err(Error::CorruptedFormat);
    }
    Ok(record)
}

/// Scanner and legacy fast retry may both see the same source PENDING state.
/// Route an already journaled mutation back to its guarded owner.
pub(crate) async fn owns<S: ReplicationStorage>(storage: &Arc<S>, delete: &DeletedObjectReplicationInfo) -> Result<bool> {
    if delete.delete_object.force_delete || delete.op_type == ReplicationType::ExistingObject {
        return Ok(false);
    }
    let Some(version) = delete
        .delete_object
        .version_id
        .or(delete.delete_object.delete_marker_version_id)
        .filter(|version| !version.is_nil())
    else {
        return Ok(false);
    };
    let Some(nanos) = delete
        .delete_object
        .delete_marker_mtime
        .and_then(|mtime| i64::try_from(mtime.unix_timestamp_nanos()).ok())
    else {
        return Ok(false);
    };
    let Some(store) = super::runtime_boundary::object_store_handle() else {
        return Ok(false);
    };
    let incarnation = match delete.notification_bucket_incarnation {
        Some(id) => id,
        None => crate::bucket::metadata_sys::get_cached_bucket_incarnation_id_in(&store.ctx, &delete.bucket).await?,
    };
    if incarnation.is_nil() {
        return Ok(false);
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
        Ok(_) => Ok(true),
        Err(Error::ConfigNotFound) => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) struct DeleteRetryFence {
    incarnation: Uuid,
    bucket: BucketIncarnationFenceGuard,
    metadata: Arc<NamespaceLockGuard>,
    object: NamespaceLockGuard,
    targets: BTreeMap<String, DeleteRetryTarget>,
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

    pub(crate) fn decision(&self) -> ReplicateDecision {
        replicate_decision_for_admitted_targets(&self.targets.keys().cloned().collect::<Vec<_>>())
    }

    pub(crate) fn configured(&self) -> &HashSet<String> {
        &self.configured
    }

    pub(crate) fn previous_version(&self) -> Option<Uuid> {
        self.previous_version
    }

    pub(crate) fn is_lost(&self) -> bool {
        self.bucket.is_lock_lost() || self.metadata.is_lock_lost() || self.object.is_lock_lost()
    }

    pub(crate) fn loss_signals(&self) -> Vec<Arc<LockLostSignal>> {
        [
            self.bucket.lock_lost_signal(),
            self.metadata.lock_lost_signal(),
            self.object.lock_lost_signal(),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

fn current_source<'a>(record: &DeleteRetryRecord, history: &'a [ObjectInfo]) -> Result<Option<&'a ObjectInfo>> {
    let version = record.validated_version()?;
    let mtime = record.source_time()?;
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

fn configured_target_arns(metadata: &BucketMetadata) -> HashSet<String> {
    metadata
        .replication_config
        .as_ref()
        .map(|config| config.configured_target_arns())
        .unwrap_or_default()
}

fn stored_target(metadata: &BucketMetadata, arn: &str) -> Option<DeleteRetryTarget> {
    metadata
        .bucket_target_config
        .as_ref()?
        .targets
        .iter()
        .find(|target| target.arn == arn)
        .map(DeleteRetryTarget::from_config)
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

/// Persist source admission before it is sent to an in-memory worker. Already
/// committed source metadata remains Pending if the journal itself is unavailable.
pub(crate) async fn admit<S: ReplicationStorage>(storage: &Arc<S>, delete: &DeletedObjectReplicationInfo) -> Result<bool> {
    let Some(incarnation) = delete.notification_bucket_incarnation.filter(|id| !id.is_nil()) else {
        return Ok(false);
    };
    let version = delete
        .delete_object
        .version_id
        .or(delete.delete_object.delete_marker_version_id);
    if version.is_none_or(|id| id.is_nil())
        || delete.delete_object.force_delete
        || delete.delete_object.delete_marker_mtime.is_none()
        || !is_live_client_delete(delete)
    {
        return Ok(false);
    }
    let Some(store) = super::runtime_boundary::object_store_handle() else {
        return Ok(false);
    };
    let (metadata, present) = load_bucket_metadata_parse_with_presence(store, &delete.bucket, true).await?;
    validate_metadata(&metadata, present, incarnation)?;
    let configured = configured_target_arns(&metadata);
    let mut marker_purge = delete_replication_creates_marker(&delete.delete_object).then(|| ObjectOpts {
        name: delete.delete_object.object_name.clone(),
        version_id: version,
        delete_marker: true,
        op_type: ReplicationType::Delete,
        ..Default::default()
    });
    let mut targets = BTreeMap::new();
    for arn in delete.admitted_target_arns() {
        if !target_pending(delete, &arn) {
            continue;
        }
        // The durable worker owns the whole pending delete once admitted.
        // Keep ordinary dispatch when a pending target cannot be bound.
        let Some(mut target) = stored_target(&metadata, &arn).filter(|_| configured.contains(&arn)) else {
            return Ok(false);
        };
        if let Some(purge) = marker_purge.as_mut() {
            purge.target_arn.clone_from(&arn);
            // A marker-only rule relies on the legacy worker's delayed purge
            // watcher. It does not emit an independently retryable purge.
            if metadata
                .replication_config
                .as_ref()
                .is_none_or(|config| !config.replicate(purge))
            {
                return Ok(false);
            }
        }
        if let Some(client) = ReplicationTargetStore::remote_target_client(&delete.bucket, &arn).await
            && target.matches(&client)
        {
            // Targets that allocate their own marker ID retain the ordinary
            // creation and purge path and its recorded destination mapping.
            if marker_purge.is_some() && client.version_identity_capability().version_addressing_unreliable() {
                return Ok(false);
            }
            target.adopts_source_version |= DeleteRetryTarget::observe(&client).adopts_source_version;
        }
        targets.insert(arn, target);
    }
    let Some(record) = DeleteRetryRecord::new(delete, targets) else {
        return Ok(false);
    };
    persist(storage, &record).await?;
    Ok(true)
}

/// `true` means this retry is terminal for the recorded identity. If the
/// source disappeared or now belongs to a newer bucket generation, there is
/// no ordinary delete to replay. Special marker purges keep their own journal.
async fn replay_one(record: &DeleteRetryRecord, store: Arc<ECStore>) -> Result<bool> {
    if store.ctx.lock_manager().is_disabled() {
        return Err(Error::PreconditionFailed);
    }
    let version = record.validated_version()?;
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
    let mut opts =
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
    let object = namespace.get_read_lock(ReplicationLockTiming::acquire_timeout()).await?;
    opts.no_lock = true;
    opts.add_namespace_lock_guard(&object);
    let history = store
        .get_object_versions_for_lifecycle(&record.entry.bucket, &record.entry.object, &opts, record.incarnation)
        .await?;
    let Some(source) = current_source(record, &history)? else {
        return Ok(true);
    };
    let delete = record.reconstruct(source);
    let configured = configured_target_arns(&metadata);
    let mut targets = BTreeMap::new();
    let mut conflicted = false;
    for (arn, target) in &record.targets {
        if !target_pending(&delete, arn) {
            continue;
        }
        if !configured.contains(arn) {
            if is_version_delete_replication(&delete.delete_object) {
                targets.insert(arn.clone(), target.clone());
            }
            continue;
        }
        if stored_target(&metadata, arn).is_none_or(|current| !target.matches_config(&current)) {
            conflicted = true;
            continue;
        }
        targets.insert(arn.clone(), target.clone());
    }
    if targets.is_empty() {
        return if conflicted {
            Err(Error::PreconditionFailed)
        } else {
            Ok(true)
        };
    }
    let previous_version = {
        history
            .iter()
            .filter(|info| !info.delete_marker && info.version_purge_status.is_empty() && info.mod_time < source.mod_time)
            .find_map(|info| info.version_id.filter(|id| !id.is_nil()))
    };
    drop(opts);
    let fence = DeleteRetryFence {
        incarnation: record.incarnation,
        bucket,
        metadata: metadata_guard,
        object,
        targets,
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
                crate::disk::RUSTFS_META_BUCKET,
                RETRY_PREFIX,
                marker,
                None,
                REPLAY_PAGE_SIZE,
                false,
                None,
                false,
            )
            .await?;
        for object in page.objects {
            if recovery.is_lock_lost() {
                return Ok(true);
            }
            match replay_record(&store, &object.name, recovery).await {
                Ok(true) => {}
                Ok(false) => pending = true,
                Err(error) => {
                    pending = true;
                    warn!(
                        event = EVENT_REPLICATION_DELETE_RETRY_PENDING,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        entry = %object.name,
                        error = %error,
                        "Retaining replication delete retry until its outcome can be verified"
                    );
                }
            }
        }
        if !page.is_truncated {
            return Ok(pending);
        }
        marker = Some(page.next_continuation_token.ok_or(Error::CorruptedFormat)?);
    }
}

async fn replay_record(store: &Arc<ECStore>, file: &str, recovery: &NamespaceLockGuard) -> Result<bool> {
    let record = match read_record(store, file).await {
        Ok(record) => record,
        Err(Error::ConfigNotFound) => return Ok(true),
        Err(error) => return Err(error),
    };
    if replay_one(&record, store.clone()).await? && !recovery.is_lock_lost() {
        // The immutable path includes the source incarnation, version, action
        // and timestamp. Admission cannot replace it with a different delete.
        match crate::config::com::delete_config(store.clone(), file).await {
            Ok(()) | Err(Error::ConfigNotFound) => return Ok(true),
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        DeleteRetryRecord::new(
            &delete,
            BTreeMap::from([(
                "arn:replication:target".to_owned(),
                DeleteRetryTarget::from_config(&BucketTarget {
                    endpoint: "https://target.example".to_owned(),
                    target_bucket: "target".to_owned(),
                    secure: true,
                    ..Default::default()
                }),
            )]),
        )
        .expect("valid admitted delete")
    }

    #[test]
    fn delete_retry_path_preserves_bucket_incarnation_and_operation() {
        let incarnation = Uuid::from_u128(1);
        let version = Uuid::from_u128(2);
        let marker = record(incarnation, version, true).path().expect("marker retry path");
        assert_ne!(marker, record(incarnation, version, false).path().expect("version purge path"));
        assert_ne!(
            marker,
            record(Uuid::from_u128(3), version, true)
                .path()
                .expect("recreated bucket path")
        );
        assert_ne!(
            marker,
            record(incarnation, Uuid::from_u128(3), true)
                .path()
                .expect("other marker path")
        );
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
        let redirected = DeleteRetryTarget::from_config(&BucketTarget {
            endpoint: "https://other.example".to_owned(),
            target_bucket: "target".to_owned(),
            secure: true,
            ..Default::default()
        });
        assert!(!original.matches_config(&redirected));
    }
}
