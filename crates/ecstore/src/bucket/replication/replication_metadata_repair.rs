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

use super::replication_audit_repair::{AuditedReplicaRepairKind, LegacyReplicaRepairEvidence, ReplicaRepairSite, tag_wire};
use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt as _};
use super::replication_error_boundary::{Error, Result};
use super::replication_filemeta_boundary::{ReplicationStatusType, ReplicationType};
use super::replication_metadata_boundary::{BucketMetadata, ReplicationMetadataStore};
use super::replication_resyncer::{head_object_not_found, replica_identity};
use super::replication_storage_boundary::{ObjectInfo, ObjectOperations as _, ObjectOptions, ReplicationObjectStore};
use super::replication_tagging_boundary::ReplicationTagFilter;
use super::replication_target_boundary::{ReplicaEvidence, ReplicaTagRepairError, ReplicationTargetStore, TargetClient};
use crate::bucket::target::BucketTarget;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use futures::future::BoxFuture;
use rustfs_gateway_types::cors_tagging::PersistedTag;
use rustfs_madmin::PeerInfo;
use rustfs_s3_types::S3Result;
use rustfs_utils::http::{AMZ_CHECKSUM_TYPE, SUFFIX_TAGGING_TIMESTAMP, get_consistent_str, replication_target_versions};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

/// The repair uses a dedicated POST route. Older targets cannot treat it as a data or tag PUT.
pub const REPLICA_TAG_REPAIR_PATH: &str = "/rustfs/admin/v3/replication/replica-tags";
pub const REPLICA_REPAIR_DEPLOYMENT_HEADER: &str = "x-rustfs-replica-repair-deployment-id";
pub const REPLICA_REPAIR_GUARDED_DIGEST_HEADER: &str = "x-rustfs-replica-repair-evidence-sha256";

/// Verified management origin and its independent CA bundle.
pub struct SiteReplicaRepairEndpoint {
    pub origin: String,
    pub ca_cert_pem: String,
}

/// Resolves a registration for the target's deployment ID and current data origin.
pub type SiteReplicaRepairEndpointResolver<'a> =
    dyn Fn(PeerInfo) -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> + Sync + 'a;

pub(crate) type SiteReplicaRepairTransport<'a> = (&'a BucketTarget, &'a SiteReplicaRepairEndpointResolver<'a>);

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaTagRepairRequest {
    pub key: String,
    pub version_id: Uuid,
    pub etag: String,
    #[serde(with = "time::serde::rfc3339")]
    pub tagging_timestamp: OffsetDateTime,
    #[serde(with = "tag_wire")]
    pub tags: Vec<PersistedTag>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ReplicaIdentityStatus {
    Unverified,
    Missing,
    TargetUnavailable,
    SourceVersion,
    RecordedTargetVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ReplicaTagStatus {
    Unverified,
    Equal,
    TargetVersionAssigned,
    TargetHasDifferentTags,
    TargetReplicaUnverified,
    SourceTaggingTimestampUnknown,
    RepairCandidate,
    Repaired,
    TargetRepairUnsupported,
    TargetRepairConflict,
    TargetRepairRejected,
    TargetRepairUnconfirmed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ProtocolChecksumStatus {
    Match,
    MissingOnTarget,
    Different,
    DifferentType,
    SourceUnavailable,
    TargetUnavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ChecksumMetadataStatus {
    Absent,
    PossibleLegacyArtifact,
    PreserveSameName,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum AuditedRepairStatus {
    EvidenceUnverified,
    TargetUnsupported,
    TargetConflict,
    TargetRejected,
    TargetUnconfirmed,
    Repaired,
}

#[derive(Debug, Serialize)]
struct ChecksumDifference {
    algorithm: &'static str,
    protocol: ProtocolChecksumStatus,
    user_metadata: ChecksumMetadataStatus,
}

#[derive(Debug, Serialize)]
pub struct ReplicaMetadataReport {
    source_version_id: Uuid,
    target_version_id: Option<String>,
    version_identity: ReplicaIdentityStatus,
    tags: ReplicaTagStatus,
    target_object_lock_active: Option<bool>,
    checksums: Vec<ChecksumDifference>,
    #[serde(skip_serializing_if = "Option::is_none")]
    audited_repair: Option<AuditedRepairStatus>,
}

impl ReplicaMetadataReport {
    /// Only the original verified tag-repair path is safe without external
    /// audit evidence. An inconclusive target read must not count as healthy.
    pub fn tag_repair_candidate(&self) -> Option<bool> {
        match self.tags {
            ReplicaTagStatus::Unverified => None,
            ReplicaTagStatus::RepairCandidate => Some(true),
            _ => Some(false),
        }
    }

    fn unverified(version_id: Uuid) -> Self {
        Self {
            source_version_id: version_id,
            target_version_id: None,
            version_identity: ReplicaIdentityStatus::Unverified,
            tags: ReplicaTagStatus::Unverified,
            target_object_lock_active: None,
            checksums: Vec::new(),
            audited_repair: None,
        }
    }

    fn confirms_target_version(&self, version_id: Uuid) -> bool {
        matches!(
            self.version_identity,
            ReplicaIdentityStatus::SourceVersion | ReplicaIdentityStatus::RecordedTargetVersion
        ) && self.target_version_id.as_deref() == Some(version_id.to_string().as_str())
    }
}

/// Compare one completed source version and its exact configured replica. An apply request
/// can fill missing tags through an upgraded RustFS target's guarded metadata operation.
/// It does not queue resync or create target versions. Running the same request again is safe.
/// Uses the legacy transport for site peers without an explicit target repair endpoint.
///
/// # Errors
/// Returns a storage or configuration error when the source version or configured target
/// cannot be read. A replica without usable identity is reported as unverified.
pub async fn inspect_legacy_replica_metadata(
    store: Arc<ReplicationObjectStore>,
    bucket: &str,
    key: &str,
    source_version_id: Uuid,
    arn: &str,
    apply: bool,
    evidence: Option<&LegacyReplicaRepairEvidence>,
) -> Result<ReplicaMetadataReport> {
    let legacy_transport =
        |_| -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> { Box::pin(std::future::ready(Ok(None))) };
    inspect_legacy_replica_metadata_with_site_admin(
        store,
        bucket,
        key,
        source_version_id,
        arn,
        apply.then_some(&legacy_transport as &SiteReplicaRepairEndpointResolver<'_>),
        evidence,
    )
    .await
}

/// Inspects an exact replica and optionally applies a repair. Providing a resolver
/// enables writes and resolves the management endpoint only when sending a site
/// repair. A missing registration permits the legacy transport. Resolver errors
/// reject the repair before any write is sent.
///
/// # Errors
/// Returns a storage or configuration error when the source version or configured
/// target cannot be read. Repair rejections are recorded in the report.
pub async fn inspect_legacy_replica_metadata_with_site_admin(
    store: Arc<ReplicationObjectStore>,
    bucket: &str,
    key: &str,
    source_version_id: Uuid,
    arn: &str,
    resolve_site_admin: Option<&SiteReplicaRepairEndpointResolver<'_>>,
    evidence: Option<&LegacyReplicaRepairEvidence>,
) -> Result<ReplicaMetadataReport> {
    inspect_replica(
        store,
        bucket,
        key,
        source_version_id,
        arn,
        Inspection {
            resolve_site_admin,
            evidence,
            approved: None,
        },
    )
    .await
}

type CandidateCheck<'a> = dyn Fn(&ObjectInfo, &BucketMetadata, &ReplicaMetadataReport) -> bool + Sync + 'a;

struct Inspection<'a> {
    resolve_site_admin: Option<&'a SiteReplicaRepairEndpointResolver<'a>>,
    evidence: Option<&'a LegacyReplicaRepairEvidence>,
    approved: Option<&'a CandidateCheck<'a>>,
}

/// Submit only the exact tag fill accepted in an earlier read-only inspection.
/// The predicate sees the source version, selected target configuration and
/// remote facts used to build this particular request. It is never called for
/// an audited repair or an unverified candidate.
///
/// # Errors
/// Fails on changed preconditions, an unconfirmed remote write or inspection failure.
pub async fn repair_previewed_replica_tags(
    store: Arc<ReplicationObjectStore>,
    bucket: &str,
    key: &str,
    source_version_id: Uuid,
    arn: &str,
    resolver: &SiteReplicaRepairEndpointResolver<'_>,
    approved: impl Fn(&ObjectInfo, &BucketMetadata, &ReplicaMetadataReport) -> bool + Send + Sync,
) -> Result<bool> {
    let mode = Inspection {
        resolve_site_admin: Some(resolver),
        evidence: None,
        approved: Some(&approved),
    };
    let report = inspect_replica(store, bucket, key, source_version_id, arn, mode).await?;
    match report.tags {
        ReplicaTagStatus::Repaired => Ok(true),
        ReplicaTagStatus::TargetRepairUnconfirmed => Err(Error::other("replica tag repair was not confirmed")),
        _ => Ok(false),
    }
}

async fn inspect_replica(
    store: Arc<ReplicationObjectStore>,
    bucket: &str,
    key: &str,
    source_version_id: Uuid,
    arn: &str,
    mode: Inspection<'_>,
) -> Result<ReplicaMetadataReport> {
    let Inspection {
        resolve_site_admin,
        evidence,
        approved,
    } = mode;
    if source_version_id.is_nil() {
        return Err(Error::InvalidArgument(
            bucket.to_owned(),
            key.to_owned(),
            "a named source version is required".to_owned(),
        ));
    }
    let source = store
        .get_object_info(
            bucket,
            key,
            &ObjectOptions {
                version_id: Some(source_version_id.to_string()),
                ..Default::default()
            },
        )
        .await?;
    let mut report = ReplicaMetadataReport::unverified(source_version_id);
    if evidence.is_some() {
        report.audited_repair = Some(AuditedRepairStatus::EvidenceUnverified);
    }
    if source.version_id != Some(source_version_id)
        || source.delete_marker
        || source.is_dir
        || source
            .version_purge_status_internal
            .as_deref()
            .is_some_and(|status| !status.is_empty())
        || !matches!(
            source.target_replication_status(arn),
            ReplicationStatusType::Completed | ReplicationStatusType::CompletedLegacy
        )
    {
        return Ok(report);
    }

    let metadata = ReplicationMetadataStore::delete_metadata_in(&store.ctx, bucket).await?;
    let config = metadata.replication_config.as_ref().ok_or(Error::ConfigNotFound)?;
    let active_targets = config.filter_target_arns(&ObjectOpts {
        name: key.to_owned(),
        user_tags: source.user_tags.as_str().to_owned(),
        version_id: Some(source_version_id),
        op_type: ReplicationType::Metadata,
        ..Default::default()
    });
    if !active_targets.iter().any(|target| target == arn) {
        return Err(Error::InvalidArgument(
            bucket.to_owned(),
            key.to_owned(),
            "replication target is not active for the source version".to_owned(),
        ));
    }
    let configured_target = metadata
        .bucket_target_config
        .as_ref()
        .and_then(|config| config.targets.iter().find(|target| target.arn == arn))
        .ok_or_else(|| Error::other("configured replication target is unavailable"))?;
    let target = ReplicationTargetStore::replica_metadata_client(configured_target)
        .await
        .map_err(|_| Error::other("configured replication target client is unavailable"))?;

    let (ledger, corrupt) = replication_target_versions(&source.user_defined);
    if corrupt {
        return Ok(report);
    }
    let source_id = source_version_id.to_string();
    let ledger_version = ledger.get(arn).map(String::as_str).filter(|id| *id != source_id.as_str());
    if ledger_version.is_some_and(|id| id.is_empty() || id.eq_ignore_ascii_case("null")) {
        return Ok(report);
    }
    if ledger_version.is_none() && target.version_identity_capability().version_addressing_unreliable() {
        return Ok(report);
    }
    let version_id = ledger_version.unwrap_or(&source_id);
    let (head, checksum_available) = match target.head_replica_checksum(key, version_id).await {
        Ok(head) => (head, true),
        Err(error) if head_object_not_found(&error) => {
            report.version_identity = ReplicaIdentityStatus::Missing;
            return Ok(report);
        }
        Err(_) => match target.head_object(&target.bucket, key, Some(version_id.to_owned())).await {
            Ok(head) => (head, false),
            Err(error) => {
                report.version_identity = if head_object_not_found(&error) {
                    ReplicaIdentityStatus::Missing
                } else {
                    ReplicaIdentityStatus::TargetUnavailable
                };
                return Ok(report);
            }
        },
    };

    let identity = replica_identity(&source)
        .and_then(|identity| identity.evidence(head.e_tag(), head.content_length(), head.last_modified()));
    if head.version_id() != Some(version_id)
        || head.delete_marker == Some(true)
        || !matches!(identity, Some(ReplicaEvidence::Etag))
            && !matches!((ledger_version, identity), (Some(_), Some(ReplicaEvidence::Shape)))
    {
        return Ok(report);
    }
    report.target_version_id = Some(version_id.to_owned());
    report.version_identity = if ledger_version.is_some() {
        ReplicaIdentityStatus::RecordedTargetVersion
    } else {
        ReplicaIdentityStatus::SourceVersion
    };
    let hold = head.object_lock_legal_hold_status().map(|status| status.as_str() == "ON");
    let retention = head
        .object_lock_retain_until_date()
        .map(|date| date.secs() > OffsetDateTime::now_utc().unix_timestamp());
    report.target_object_lock_active = match (hold, retention) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    };
    let (source_checksums, multipart_checksums) = source.decrypt_checksums(0, &http::HeaderMap::new()).unwrap_or_default();
    report.checksums =
        compare_legacy_checksums(&source_checksums, multipart_checksums, &source.user_defined, &head, checksum_available);

    if let Some(resolve_site_admin) = resolve_site_admin
        && let Some(evidence) = evidence
    {
        let status = apply_audited_replica(
            &store,
            &source,
            &target,
            evidence,
            &mut report,
            &source_checksums,
            (configured_target, resolve_site_admin),
        )
        .await;
        report.audited_repair = Some(status);
        return Ok(report);
    }

    let Ok(tagging) = target
        .get_object_tagging(&target.bucket, key, Some(version_id.to_owned()))
        .await
    else {
        return Ok(report);
    };
    if tagging.version_id() != Some(version_id) {
        return Ok(report);
    }
    // Old malformed tag lists must not silently collapse to a different
    // set when preparing the target metadata operation.
    if crate::bucket::metadata::validate_tag_set_entries(&crate::bucket::tagging::decode_tags(&source.user_tags)).is_err() {
        return Ok(report);
    }
    let source_tags = ReplicationTagFilter::decode_tags_to_map(&source.user_tags);
    let Some(target_tags) = exact_tag_map(tagging.tag_set()) else {
        return Ok(report);
    };
    let source_tagging_timestamp = get_consistent_str(&source.user_defined, SUFFIX_TAGGING_TIMESTAMP)
        .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
        .filter(|date| date.unix_timestamp() > 0);
    report.tags = compare_replica_tag_sets(
        &source_tags,
        &target_tags,
        ledger_version.is_some(),
        head.replication_status().is_some_and(|status| status.as_str() == "REPLICA")
            && source.get_actual_size().is_ok_and(|size| head.content_length() == Some(size)),
        source_tagging_timestamp,
    );

    if let Some(resolve_site_admin) = resolve_site_admin
        && report.tags == ReplicaTagStatus::RepairCandidate
        && let (Some(tagging_timestamp), Some(etag)) = (source_tagging_timestamp, head.e_tag())
    {
        if approved.is_some_and(|check| !check(&source, &metadata, &report)) {
            return Err(Error::PreconditionFailed);
        }
        let mut tags: Vec<_> = source_tags
            .iter()
            .map(|(key, value)| PersistedTag {
                key: Some(key.clone()),
                value: Some(value.clone()),
            })
            .collect();
        tags.sort_by(|a, b| a.key.cmp(&b.key));
        let request = ReplicaTagRepairRequest {
            key: key.to_owned(),
            version_id: source_version_id,
            etag: etag.to_owned(),
            tagging_timestamp,
            tags,
        };
        report.tags = match target
            .repair_replica_tags(&request, (configured_target, resolve_site_admin))
            .await
        {
            Ok(response_version) if response_version.as_deref() == Some(version_id) => {
                match target
                    .get_object_tagging(&target.bucket, key, Some(version_id.to_owned()))
                    .await
                {
                    Ok(result)
                        if result.version_id() == Some(version_id)
                            && exact_tag_map(result.tag_set()).is_some_and(|tags| tag_sets_match(&source_tags, &tags)) =>
                    {
                        ReplicaTagStatus::Repaired
                    }
                    _ => ReplicaTagStatus::TargetRepairUnconfirmed,
                }
            }
            Ok(_) => ReplicaTagStatus::TargetRepairUnconfirmed,
            Err(ReplicaTagRepairError::Unsupported) => ReplicaTagStatus::TargetRepairUnsupported,
            Err(ReplicaTagRepairError::Conflict) => ReplicaTagStatus::TargetRepairConflict,
            Err(ReplicaTagRepairError::Refused) => ReplicaTagStatus::TargetRepairRejected,
        };
    }
    Ok(report)
}

async fn apply_audited_replica(
    store: &ReplicationObjectStore,
    source: &super::replication_storage_boundary::ObjectInfo,
    target: &TargetClient,
    evidence: &LegacyReplicaRepairEvidence,
    report: &mut ReplicaMetadataReport,
    source_checksums: &HashMap<String, String>,
    site_admin: SiteReplicaRepairTransport<'_>,
) -> AuditedRepairStatus {
    use AuditedRepairStatus::*;

    // A self-assigned ID is usable only when the live source ledger led to that exact target version.
    if !report.confirms_target_version(evidence.target.version_id)
        || target.bucket != evidence.target.bucket
        || !evidence.is_usable()
        || !evidence.matches_source(source)
        || !store
            .bucket_incarnation_id_from_disk(&source.bucket)
            .await
            .is_ok_and(|incarnation| incarnation == evidence.source.bucket_incarnation_id)
        || evidence.verify_payload(store, ReplicaRepairSite::Source).await.is_err()
        || !store
            .bucket_incarnation_id_from_disk(&source.bucket)
            .await
            .is_ok_and(|incarnation| incarnation == evidence.source.bucket_incarnation_id)
    {
        return EvidenceUnverified;
    }

    let version = evidence.target.version_id.to_string();
    match target.repair_replica_from_evidence(evidence, site_admin).await {
        Ok(response) if response.as_deref() == Some(version.as_str()) => {}
        Ok(_) => return TargetUnconfirmed,
        Err(ReplicaTagRepairError::Unsupported) => return TargetUnsupported,
        Err(ReplicaTagRepairError::Conflict) => return TargetConflict,
        Err(ReplicaTagRepairError::Refused) => return TargetRejected,
    }

    match &evidence.repair {
        AuditedReplicaRepairKind::Tags { .. } => {
            let source_tags = ReplicationTagFilter::decode_tags_to_map(&source.user_tags);
            let Ok(result) = target
                .get_object_tagging(&target.bucket, &evidence.key, Some(version.clone()))
                .await
            else {
                return TargetUnconfirmed;
            };
            if result.version_id() != Some(version.as_str())
                || !exact_tag_map(result.tag_set()).is_some_and(|tags| tag_sets_match(&source_tags, &tags))
            {
                return TargetUnconfirmed;
            }
            report.tags = ReplicaTagStatus::Repaired;
        }
        AuditedReplicaRepairKind::Crc32 { value, .. } => {
            let Ok(result) = target.head_replica_checksum(&evidence.key, &version).await else {
                return TargetUnconfirmed;
            };
            if result.version_id() != Some(version.as_str())
                || result.checksum_crc32() != Some(value.as_str())
                || result.metadata().is_some_and(|metadata| metadata.contains_key("crc32"))
            {
                return TargetUnconfirmed;
            }
            report.checksums = compare_legacy_checksums(source_checksums, false, &source.user_defined, &result, true);
        }
    }
    Repaired
}

fn exact_tag_map(tags: &[aws_sdk_s3::types::Tag]) -> Option<HashMap<&str, &str>> {
    let values: HashMap<_, _> = tags.iter().map(|tag| (tag.key(), tag.value())).collect();
    (values.len() == tags.len()).then_some(values)
}

fn tag_sets_match(source: &HashMap<String, String>, target: &HashMap<&str, &str>) -> bool {
    source.len() == target.len()
        && source
            .iter()
            .all(|(key, value)| target.get(key.as_str()).copied() == Some(value.as_str()))
}

fn compare_replica_tag_sets(
    source: &HashMap<String, String>,
    target: &HashMap<&str, &str>,
    target_allocates_id: bool,
    is_replica: bool,
    source_clock: Option<OffsetDateTime>,
) -> ReplicaTagStatus {
    if tag_sets_match(source, target) {
        return ReplicaTagStatus::Equal;
    }
    if !target.is_empty() {
        return ReplicaTagStatus::TargetHasDifferentTags;
    }
    if !is_replica {
        return ReplicaTagStatus::TargetReplicaUnverified;
    }
    if target_allocates_id {
        return ReplicaTagStatus::TargetVersionAssigned;
    }
    if source_clock.is_none() {
        return ReplicaTagStatus::SourceTaggingTimestampUnknown;
    }
    ReplicaTagStatus::RepairCandidate
}

fn compare_legacy_checksums(
    source_checksums: &HashMap<String, String>,
    multipart_checksums: bool,
    source_metadata: &HashMap<String, String>,
    target: &HeadObjectOutput,
    checksum_available: bool,
) -> Vec<ChecksumDifference> {
    let source_type = source_checksums
        .get(AMZ_CHECKSUM_TYPE)
        .map(String::as_str)
        .or(multipart_checksums.then_some("COMPOSITE"));
    let target_type = target.checksum_type().map(|ty| ty.as_str());
    [
        ("crc32", target.checksum_crc32()),
        ("crc32c", target.checksum_crc32_c()),
        ("sha1", target.checksum_sha1()),
        ("sha256", target.checksum_sha256()),
        ("crc64nvme", target.checksum_crc64_nvme()),
        ("xxhash3", target.checksum_xxhash3()),
        ("xxhash64", target.checksum_xxhash64()),
        ("xxhash128", target.checksum_xxhash128()),
        ("sha512", target.checksum_sha512()),
        ("md5", target.checksum_md5()),
    ]
    .into_iter()
    .map(|(algorithm, target_checksum)| {
        let source = source_checksums
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(algorithm))
            .map(|(_, v)| v.as_str());
        let target_user = target.metadata().and_then(|metadata| {
            metadata
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(algorithm))
                .map(|(_, value)| value.as_str())
        });
        let prefixed = format!("x-amz-meta-{algorithm}");
        let source_user_field = source_metadata
            .keys()
            .any(|k| k.eq_ignore_ascii_case(&prefixed) || k.eq_ignore_ascii_case(algorithm));
        let protocol = match (source, target_checksum, checksum_available) {
            (None, _, _) => ProtocolChecksumStatus::SourceUnavailable,
            (_, _, false) => ProtocolChecksumStatus::TargetUnavailable,
            (Some(_), None, true) => ProtocolChecksumStatus::MissingOnTarget,
            (Some(_), Some(_), true) if source_type.zip(target_type).is_some_and(|(source, target)| source != target) => {
                ProtocolChecksumStatus::DifferentType
            }
            (Some(source), Some(target), true) if source == target => ProtocolChecksumStatus::Match,
            (Some(_), Some(_), true) => ProtocolChecksumStatus::Different,
        };
        let user_metadata = match target_user {
            None => ChecksumMetadataStatus::Absent,
            Some(value) if !source_user_field && source == Some(value) => ChecksumMetadataStatus::PossibleLegacyArtifact,
            Some(_) => ChecksumMetadataStatus::PreserveSameName,
        };
        ChecksumDifference {
            algorithm,
            protocol,
            user_metadata,
        }
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_metadata_preview_inspects_all_beta_released_checksum_algorithms() {
        let source: HashMap<_, _> = [
            "CRC32",
            "CRC32C",
            "SHA1",
            "SHA256",
            "CRC64NVME",
            "XXHASH3",
            "XXHASH64",
            "XXHASH128",
            "SHA512",
            "MD5",
        ]
        .into_iter()
        .map(|name| (name.to_owned(), name.to_lowercase()))
        .collect();
        let target = HeadObjectOutput::builder()
            .checksum_crc32_c("crc32c")
            .checksum_sha1("different")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .checksum_xxhash128("xxhash128")
            .checksum_sha512("sha512")
            .checksum_md5("md5")
            .metadata("crc32", "crc32")
            .metadata("sha512", "sha512")
            .build();
        let metadata = HashMap::from([("x-amz-meta-sha512".to_owned(), "sha512".to_owned())]);
        let results = compare_legacy_checksums(&source, false, &metadata, &target, true);
        assert_eq!(results.len(), 10);
        let state: HashMap<_, _> = results
            .iter()
            .map(|result| (result.algorithm, (result.protocol, result.user_metadata)))
            .collect();
        assert_eq!(
            state["crc32"],
            (ProtocolChecksumStatus::MissingOnTarget, ChecksumMetadataStatus::PossibleLegacyArtifact)
        );
        assert_eq!(state["crc32c"], (ProtocolChecksumStatus::Match, ChecksumMetadataStatus::Absent));
        assert_eq!(state["sha1"].0, ProtocolChecksumStatus::Different);
        assert_eq!(state["sha512"], (ProtocolChecksumStatus::Match, ChecksumMetadataStatus::PreserveSameName));
        for algorithm in ["xxhash3", "xxhash64", "xxhash128", "md5"] {
            assert_eq!(state[algorithm].0, ProtocolChecksumStatus::Match, "{algorithm}");
        }
        assert!(
            compare_legacy_checksums(&source, false, &metadata, &target, false)
                .iter()
                .all(|result| result.protocol == ProtocolChecksumStatus::TargetUnavailable)
        );
    }

    #[test]
    fn tag_preview_counts_only_verified_candidates_and_preserves_uncertainty() {
        let mut report = ReplicaMetadataReport::unverified(Uuid::new_v4());
        assert_eq!(report.tag_repair_candidate(), None);
        report.version_identity = ReplicaIdentityStatus::TargetUnavailable;
        assert_eq!(report.tag_repair_candidate(), None);
        report.version_identity = ReplicaIdentityStatus::SourceVersion;
        for status in [
            ReplicaTagStatus::Equal,
            ReplicaTagStatus::TargetHasDifferentTags,
            ReplicaTagStatus::SourceTaggingTimestampUnknown,
        ] {
            report.tags = status;
            assert_eq!(report.tag_repair_candidate(), Some(false));
        }
        report.tags = ReplicaTagStatus::RepairCandidate;
        assert_eq!(report.tag_repair_candidate(), Some(true));
    }

    #[test]
    fn audited_replica_receipt_requires_the_exact_live_target_version() {
        let source_version = Uuid::new_v4();
        let mapped_version = Uuid::new_v4();
        let mut report = ReplicaMetadataReport::unverified(source_version);
        report.target_version_id = Some(mapped_version.to_string());
        assert!(!report.confirms_target_version(mapped_version));

        report.version_identity = ReplicaIdentityStatus::RecordedTargetVersion;
        assert!(report.confirms_target_version(mapped_version));
        assert!(!report.confirms_target_version(source_version));

        report.version_identity = ReplicaIdentityStatus::SourceVersion;
        report.target_version_id = Some(source_version.to_string());
        assert!(report.confirms_target_version(source_version));
        assert!(!report.confirms_target_version(mapped_version));
    }

    #[test]
    fn replica_metadata_preview_compares_full_tag_sets_before_declaring_repairable() {
        let source = HashMap::from([("key".to_owned(), "source".to_owned())]);
        let same_count = HashMap::from([("key", "target")]);
        let empty = HashMap::new();
        let clock = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND);
        assert_eq!(
            compare_replica_tag_sets(&source, &same_count, false, true, clock),
            ReplicaTagStatus::TargetHasDifferentTags
        );
        assert_eq!(
            compare_replica_tag_sets(&source, &empty, true, true, clock),
            ReplicaTagStatus::TargetVersionAssigned
        );
        assert_eq!(
            compare_replica_tag_sets(&source, &same_count, true, true, clock),
            ReplicaTagStatus::TargetHasDifferentTags
        );
        assert_eq!(
            compare_replica_tag_sets(&source, &empty, true, false, clock),
            ReplicaTagStatus::TargetReplicaUnverified
        );
        assert_eq!(
            compare_replica_tag_sets(&source, &empty, false, false, clock),
            ReplicaTagStatus::TargetReplicaUnverified
        );
        assert_eq!(
            compare_replica_tag_sets(&source, &empty, false, true, None),
            ReplicaTagStatus::SourceTaggingTimestampUnknown
        );
        assert_eq!(
            compare_replica_tag_sets(&source, &empty, false, true, clock),
            ReplicaTagStatus::RepairCandidate
        );
    }
}
