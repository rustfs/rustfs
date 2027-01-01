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

use std::collections::HashMap;
use std::sync::Arc;

pub(crate) use crate::bucket::bucket_target_sys::BucketTargetError;
use crate::bucket::bucket_target_sys::BucketTargetSys;
pub(super) use crate::bucket::bucket_target_sys::{REPLICA_ORIGIN_INDETERMINATE, ReplicaOriginIndeterminate};
use crate::bucket::remote_s3_client::RemoteS3EndpointSpec;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::types::{ObjectLockLegalHoldStatus, ObjectLockRetentionMode};
use http::HeaderMap;
use rustfs_replication::{
    ReplicationSourceObject, ReplicationTargetObject, replication_action_for_target, target_is_newer_than_source_null_version,
};
use rustfs_utils::http::{
    AMZ_BUCKET_REPLICATION_STATUS, AMZ_OBJECT_LOCK_LEGAL_HOLD, AMZ_OBJECT_LOCK_MODE, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE,
    AMZ_OBJECT_TAGGING, AMZ_SERVER_SIDE_ENCRYPTION, AMZ_SERVER_SIDE_ENCRYPTION_KMS_CONTEXT, AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID,
    AMZ_STORAGE_CLASS, AMZ_TAG_COUNT, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_TYPE,
    HeaderExt as _, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
    SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE, SUFFIX_REPLICATION_SSEC_CRC, SUFFIX_TAGGING_TIMESTAMP, get_str, insert_header_map,
    is_internal_key, is_minio_header, is_object_encryption_marker, is_replication_stripped_encryption_key, is_rustfs_header,
    ssec_replication_transport_header,
};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use url::Url;

#[cfg(test)]
pub(crate) use crate::bucket::bucket_target_sys::TargetCapabilities;
pub(crate) use crate::bucket::bucket_target_sys::{
    AdvancedPutOptions, EncryptedReplicaShape, HeadObjectSdkError, ListObjectVersionsSdkError, PutObjectOptions,
    PutObjectPartOptions, RemotePutObjectResponse, RemoveObjectOptions, ReplicaCandidates, ReplicaEvidence, ReplicaIdentity,
    ReplicaLocation, ReplicaTagRepairError, S3ClientError, TargetClient, resolve_read_api_version_id,
};
use crate::bucket::target::ARN;
pub(crate) use crate::bucket::target::{BucketTarget, BucketTargets};
pub use rustfs_replication::SsecPassthroughCapability;
pub use rustfs_replication::{ObjectLockIntegrity, object_lock_put_integrity};
pub(crate) use rustfs_replication::{
    SsecPassthroughGate, is_replication_target_offline_error, ssec_passthrough_gate, version_identity_drifted,
};
pub use rustfs_replication::{VersionIdentityCapability, version_identity_capability_from_put};

use super::replication_config_store::ReplicationConfigStore;
use super::replication_error_boundary::{Error, Result};
use super::replication_filemeta_boundary::metadata_keys;
use super::replication_filemeta_boundary::{ReplicationAction, ReplicationStatusType, ReplicationType};
use super::replication_resync_boundary::DeleteRetryTarget;
use super::replication_storage_boundary::ObjectInfo;
use super::replication_tagging_boundary::ReplicationTagFilter;

static STANDARD_HEADERS: &[&str] = &[
    CONTENT_TYPE,
    CACHE_CONTROL,
    CONTENT_ENCODING,
    CONTENT_LANGUAGE,
    CONTENT_DISPOSITION,
    AMZ_STORAGE_CLASS,
    AMZ_OBJECT_TAGGING,
    AMZ_BUCKET_REPLICATION_STATUS,
    AMZ_OBJECT_LOCK_MODE,
    AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE,
    AMZ_OBJECT_LOCK_LEGAL_HOLD,
    AMZ_TAG_COUNT,
    AMZ_SERVER_SIDE_ENCRYPTION,
];

const ERR_REPLICATION_ENCRYPTION_METADATA_UNSUPPORTED: &str = "replication source contains unsupported encryption metadata";
pub(crate) const ERR_REPLICATION_SSEC_PASSTHROUGH_UNSUPPORTED: &str = "replication target does not support SSE-C passthrough: the replica would lose its decryption material \
     (run ?replication-check to re-probe)";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplicationSourceEncryption {
    Plaintext,
    SseS3,
    SseKms,
    SseC,
    Unsupported,
}

fn metadata_value<'a>(metadata: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    metadata
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn classify_replication_source_encryption(metadata: &HashMap<String, String>) -> ReplicationSourceEncryption {
    let is_ssec = replication_object_is_ssec_encrypted(metadata);
    let sse = metadata_value(metadata, metadata_keys::SERVER_SIDE_ENCRYPTION);
    let kms_key_id = metadata_value(metadata, AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID);
    let kms_context = metadata_value(metadata, AMZ_SERVER_SIDE_ENCRYPTION_KMS_CONTEXT);

    if is_ssec {
        // Stored SSE-C objects always carry x-amz-server-side-encryption=AES256
        // alongside the customer-algorithm key; only KMS evidence marks a
        // mixed, unsupported state.
        let sse_compatible = sse.map(str::trim).is_none_or(|value| value.eq_ignore_ascii_case("AES256"));
        return if sse_compatible && kms_key_id.is_none() && kms_context.is_none() {
            ReplicationSourceEncryption::SseC
        } else {
            ReplicationSourceEncryption::Unsupported
        };
    }

    match sse.map(str::trim) {
        None if kms_key_id.is_none() && kms_context.is_none() => {
            // Sealed material without any recognizable SSE marker (e.g. an
            // object written by MinIO, which does not persist the x-amz SSE
            // intent header) must fail closed: replicating it as plaintext
            // ships ciphertext the target can never decrypt.
            if metadata.keys().any(|key| is_object_encryption_marker(key)) {
                ReplicationSourceEncryption::Unsupported
            } else {
                ReplicationSourceEncryption::Plaintext
            }
        }
        Some(value) if value.eq_ignore_ascii_case("AES256") && kms_key_id.is_none() && kms_context.is_none() => {
            ReplicationSourceEncryption::SseS3
        }
        Some(value) if value.eq_ignore_ascii_case("aws:kms") => ReplicationSourceEncryption::SseKms,
        _ if kms_key_id.is_some() => ReplicationSourceEncryption::SseKms,
        _ => ReplicationSourceEncryption::Unsupported,
    }
}

/// A stored, non-internal key in a vendor header namespace is client-chosen
/// user metadata written before the ingest side reserved the full vendor
/// prefixes. `PutObjectOptions::header()` forwards bare `x-rustfs-*` and
/// `x-minio-*` keys verbatim, so left unescaped it would reach the target as a
/// trusted replication transport header on this server-authorized request.
fn is_legacy_vendor_user_metadata_key(key: &str) -> bool {
    is_rustfs_header(key) || is_minio_header(key)
}

pub(crate) fn replication_object_is_ssec_encrypted(user_defined: &HashMap<String, String>) -> bool {
    rustfs_replication::is_ssec_encrypted(user_defined)
}

/// Whether the stored ETag of a replication source can be compared with the
/// ETag a target returns for the bytes it received. Only an unencrypted source
/// stores the MD5 of the bytes that go on the wire. A managed-SSE (SSE-S3 /
/// SSE-KMS) or SSE-C source stores a keyed fingerprint (new writes) or a legacy
/// plaintext MD5, and the target re-encrypts what it receives, so neither
/// equality nor inequality of the two ETags proves anything about the replica.
pub(crate) fn replication_source_etag_is_comparable(user_defined: &HashMap<String, String>) -> bool {
    matches!(
        classify_replication_source_encryption(user_defined),
        ReplicationSourceEncryption::Plaintext
    )
}

/// HeadObjectOutput adapter over the pure SSE-C passthrough evidence
/// judgment owned by `rustfs-replication`: extract the echoed
/// customer-algorithm header and let the crate-owned policy decide.
pub(crate) fn ssec_passthrough_evidence_present(head: &HeadObjectOutput) -> bool {
    rustfs_replication::ssec_passthrough_evidence_present(head.sse_customer_algorithm.as_deref())
}

/// Bind the configured destination to the same endpoint representation as its live client.
pub(crate) fn configured_delete_retry_target(target: &BucketTarget) -> DeleteRetryTarget {
    DeleteRetryTarget {
        fingerprint: destination_fingerprint(
            &RemoteS3EndpointSpec::from(target).endpoint_url(),
            &target.target_bucket,
            target.deployment_id.trim(),
            target.secure,
        ),
        adopts_source_version: !target.deployment_id.trim().is_empty(),
    }
}

/// The target that `recorded` names, as `defined`, the stored definition under
/// the same ARN, describes it now. `None` if that ARN was pointed at another
/// destination since: nothing that the record holds is owed there.
///
/// A site peer can move. A site-replication edit gives it another address
/// under the same ARN, and that names the deployment and the bucket. It is the
/// same target there.
///
/// A client has to match the result and not the record. This node may still
/// have the one for an earlier address of the peer.
pub(crate) fn recorded_target_as_defined(recorded: &DeleteRetryTarget, defined: &BucketTarget) -> Option<DeleteRetryTarget> {
    let site = defined.deployment_id.trim();
    let is_named_site = !site.is_empty()
        && defined
            .arn
            .parse::<ARN>()
            .is_ok_and(|arn| arn.id == site && arn.bucket == defined.target_bucket);
    let current = configured_delete_retry_target(defined);
    let is_same_destination = recorded.fingerprint == current.fingerprint
        || respelled_destination_fingerprint(
            &RemoteS3EndpointSpec::from(defined).endpoint_url(),
            &defined.target_bucket,
            site,
            defined.secure,
        ) == Some(recorded.fingerprint);
    (is_named_site || is_same_destination).then_some(DeleteRetryTarget {
        fingerprint: current.fingerprint,
        adopts_source_version: recorded.adopts_source_version,
    })
}

pub(crate) fn delete_retry_target_matches(recorded: &DeleteRetryTarget, target: &TargetClient) -> bool {
    replication_destination_matches(&recorded.fingerprint, target)
}

/// Whether a persisted destination fingerprint still names `target`.
///
/// A scheme-default port may be spelled either way in a stored endpoint
/// (`https://host:443` or `https://host`), and the stored spelling can change
/// while records are pending, for example when site replication rewrites its
/// peer targets. Both spellings address the same destination on the wire, so a
/// record fingerprinted from either one still matches. Records keep whatever
/// fingerprint they were written with.
pub(crate) fn replication_destination_matches(recorded: &[u8; 32], target: &TargetClient) -> bool {
    *recorded == replication_destination_fingerprint(target)
        || respelled_destination_fingerprint(&target.endpoint, &target.bucket, &target.site_peer_deployment_id, target.secure)
            == Some(*recorded)
}

/// The fingerprint of a destination whose endpoint is spelled the other way,
/// see [`respell_scheme_default_port`].
fn respelled_destination_fingerprint(endpoint: &str, bucket: &str, deployment: &str, secure: bool) -> Option<[u8; 32]> {
    respell_scheme_default_port(endpoint).map(|endpoint| destination_fingerprint(&endpoint, bucket, deployment, secure))
}

/// `endpoint` with its scheme-default port spelled the other way
/// (`https://host:443` <-> `https://host`). `None` when the endpoint has a
/// non-default port, no known default, or does not parse.
fn respell_scheme_default_port(endpoint: &str) -> Option<String> {
    let url = Url::parse(endpoint).ok()?;
    if url.port().is_some() {
        return None;
    }
    let default_port = url.port_or_known_default()?;
    let (scheme, rest) = endpoint.split_once("://")?;
    let (authority, tail) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    let explicit_port = format!(":{default_port}");
    let authority = match authority.strip_suffix(&explicit_port) {
        Some(bare) => bare.to_owned(),
        None => format!("{authority}{explicit_port}"),
    };
    Some(format!("{scheme}://{authority}{tail}"))
}

pub(crate) fn replication_destination_fingerprint(target: &TargetClient) -> [u8; 32] {
    *target
        .capabilities
        .destination_fingerprint
        .get_or_init(|| destination_fingerprint(&target.endpoint, &target.bucket, &target.site_peer_deployment_id, target.secure))
}

fn destination_fingerprint(endpoint: &str, bucket: &str, deployment: &str, secure: bool) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update([u8::from(secure)]);
    for part in [endpoint, bucket, deployment] {
        digest.update(part.as_bytes());
        // Endpoints, S3 names, and deployment IDs cannot contain NUL.
        digest.update([0]);
    }
    digest.finalize().into()
}

pub(crate) struct ReplicationTargetStore;

impl ReplicationTargetStore {
    pub(crate) async fn replica_metadata_client(
        target: &crate::bucket::target::BucketTarget,
    ) -> std::result::Result<TargetClient, BucketTargetError> {
        BucketTargetSys::get().get_remote_target_client_internal(target).await
    }

    pub(crate) async fn list_bucket_targets(bucket: &str) -> std::result::Result<BucketTargets, BucketTargetError> {
        BucketTargetSys::get().list_bucket_targets(bucket).await
    }

    pub(crate) async fn remote_target_client(bucket: &str, arn: &str) -> Option<Arc<TargetClient>> {
        BucketTargetSys::get().get_remote_target_client(bucket, arn).await
    }

    /// The bucket's published client for `arn`, read from the cache alone:
    /// unlike [`Self::remote_target_client`] a miss reloads nothing.
    pub(crate) async fn published_target_client(bucket: &str, arn: &str) -> Option<Arc<TargetClient>> {
        BucketTargetSys::get().get_remote_target_client_by_arn(bucket, arn).await
    }

    pub(crate) async fn target_is_offline(target_client: &Arc<TargetClient>) -> bool {
        BucketTargetSys::get().is_target_offline(target_client).await
    }

    pub(crate) async fn mark_target_offline_if_unreachable(target_client: &Arc<TargetClient>) {
        BucketTargetSys::get().mark_target_offline_if_unreachable(target_client).await
    }

    #[cfg(test)]
    pub(crate) async fn register_test_target(target_client: &Arc<TargetClient>) {
        BucketTargetSys::get().register_test_client(target_client).await;
    }

    #[cfg(test)]
    pub(crate) async fn mark_target_offline_for_test(target_client: &Arc<TargetClient>) {
        BucketTargetSys::get().mark_target_offline(target_client).await;
    }
}

/// Name the source object's KMS key on a replica write to a site-replication
/// peer, so the peer seals the replica under its key of the same name.
///
/// Sites share bucket default-encryption key names and key-scoped IAM
/// policies verbatim and are required to hold every key under the same name.
/// With only the `aws:kms` intent the peer falls back to its bucket or site
/// default, and an object written under an explicitly named key ends up
/// sealed under a different key on each site: a caller scoped to the named
/// key can then read the object on one site and not on the other. Only the
/// name travels; the envelope and the encryption context stay on the source.
///
/// Must not be applied to an operator-configured target, whose KMS has no
/// reason to hold a key of that name.
fn name_source_kms_key_for_site_peer(options: &mut PutObjectOptions, object_info: &ObjectInfo) {
    if !matches!(
        classify_replication_source_encryption(&object_info.user_defined),
        ReplicationSourceEncryption::SseKms
    ) {
        return;
    }
    if let Some(key_id) = metadata_value(&object_info.user_defined, AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID)
        .map(str::trim)
        .filter(|key_id| !key_id.is_empty())
    {
        options
            .user_metadata
            .insert(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), key_id.to_string());
    }
}

/// Put options for replicating `object_info` to `target`: the transport
/// options every target gets, plus the source KMS key name when the target is
/// a site-replication peer.
pub(crate) fn replication_put_object_options_for_target(
    target: &TargetClient,
    object_info: &ObjectInfo,
    native_version_adoption: bool,
) -> Result<(PutObjectOptions, bool)> {
    let (mut options, is_multipart) = replication_put_object_options(&target.storage_class, object_info)?;
    if target.is_site_replication_peer() {
        name_source_kms_key_for_site_peer(&mut options, object_info);
    } else if !native_version_adoption {
        target.mark_replica_source_version(&mut options, &object_info.user_defined);
    }
    Ok((options, is_multipart))
}

/// The checksum a multipart replica is rebuilt with: what its
/// CreateMultipartUpload announces and the value each UploadPart carries.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReplicationMultipartChecksums {
    pub(crate) algorithm: rustfs_rio::ChecksumType,
    /// `COMPOSITE` or `FULL_OBJECT`, as the source object records it.
    pub(crate) object_type: &'static str,
    /// One value per entry of `ObjectInfo::parts`, in the same order.
    pub(crate) parts: Vec<String>,
}

/// Read the checksums the parts of a multipart source object were uploaded
/// with, for a source whose plaintext parts go on the wire unchanged.
///
/// A target that is told the upload's checksum algorithm rejects every part
/// that arrives without one, so the result is all or nothing: `None` unless
/// the object records exactly one algorithm and a value of it for every part.
/// Only the five algorithms every S3 implementation types in `CompletedPart`
/// qualify; a target that does not know a newer one would refuse the upload.
pub(crate) fn replication_multipart_checksums(object_info: &ObjectInfo) -> Option<ReplicationMultipartChecksums> {
    use rustfs_utils::http::AMZ_CHECKSUM_TYPE;

    if object_info.checksum.as_ref().is_none_or(|record| record.is_empty())
        || object_info.parts.is_empty()
        || object_info.is_encrypted()
        || replication_object_is_ssec_encrypted(&object_info.user_defined)
    {
        return None;
    }

    let (object_checksums, _) = object_info.decrypt_checksums(0, &HeaderMap::new()).ok()?;
    let object_type = object_checksums.get(AMZ_CHECKSUM_TYPE).map_or("", String::as_str);
    let mut names = object_checksums.keys().filter(|name| name.as_str() != AMZ_CHECKSUM_TYPE);
    let (Some(name), None) = (names.next(), names.next()) else {
        return None;
    };
    let algorithm = rustfs_rio::ChecksumType::from_string_with_obj_type(name, object_type);
    if !algorithm.is_set() || !algorithm.is_s3s_typed() {
        return None;
    }

    let parts = object_info
        .parts
        .iter()
        .map(|part| {
            let (mut part_checksums, _) = object_info.decrypt_checksums(part.number, &HeaderMap::new()).ok()?;
            part_checksums.remove(name).filter(|value| !value.is_empty())
        })
        .collect::<Option<Vec<_>>>()?;

    Some(ReplicationMultipartChecksums {
        algorithm: algorithm.base(),
        object_type: algorithm.obj_type(),
        parts,
    })
}

pub(crate) fn replication_put_object_options(sc: &str, object_info: &ObjectInfo) -> Result<(PutObjectOptions, bool)> {
    use base64_simd::STANDARD as BASE64_STANDARD;
    use rustfs_utils::http::{AMZ_CHECKSUM_ALGO, AMZ_CHECKSUM_TYPE, AMZ_CHECKSUM_TYPE_FULL_OBJECT};

    let mut meta = HashMap::new();
    let source_encryption = classify_replication_source_encryption(&object_info.user_defined);
    let is_ssec = matches!(source_encryption, ReplicationSourceEncryption::SseC);

    if matches!(source_encryption, ReplicationSourceEncryption::Unsupported) {
        return Err(Error::other(ERR_REPLICATION_ENCRYPTION_METADATA_UNSUPPORTED));
    }

    for (key, value) in object_info.user_defined.iter() {
        if is_ssec && let Some(transport_header) = ssec_replication_transport_header(key) {
            meta.insert(transport_header.to_string(), value.to_string());
            continue;
        }

        // Encryption metadata that is not remapped for SSE-C passthrough must
        // never leave the source site: envelopes and intent headers are only
        // meaningful to the source KMS.
        if is_replication_stripped_encryption_key(key) {
            continue;
        }

        if is_internal_key(key) || is_standard_header(key) {
            continue;
        }

        if is_legacy_vendor_user_metadata_key(key) {
            meta.insert(format!("x-amz-meta-{key}"), value.to_string());
            continue;
        }

        meta.insert(key.to_string(), value.to_string());
    }

    // A compressed SSE-C object passes through as its stored bytes. The target
    // cannot infer the compression layout from ciphertext, so the scheme and
    // the plaintext size travel as transport headers; each UploadPart carries
    // its own plaintext length (backlog#2363).
    if is_ssec && let Some(scheme) = get_str(&object_info.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION) {
        insert_header_map(&mut meta, rustfs_utils::http::SUFFIX_REPLICATION_COMPRESSION, scheme);
        if let Ok(actual_size) = object_info.get_actual_size()
            && actual_size >= 0
        {
            insert_header_map(
                &mut meta,
                rustfs_utils::http::SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE,
                actual_size.to_string(),
            );
        }
    }

    // Managed SSE replicates as plaintext (the replication reader decrypts via
    // the object-encryption resolver) and re-encrypts on the target with the
    // target's own KMS. Send only the encryption intent: a key id means
    // nothing to an arbitrary target's KMS. Site-replication peers are the
    // exception and get the key name from `name_source_kms_key_for_site_peer`.
    if matches!(source_encryption, ReplicationSourceEncryption::SseS3) {
        meta.insert(AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string());
    } else if matches!(source_encryption, ReplicationSourceEncryption::SseKms) {
        meta.insert(AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string());
    }

    // Older transformed objects can have physical parts without logical part
    // lengths. Keep their existing whole-object transport: physical sizes are
    // not plaintext boundaries for a multipart replication read.
    let legacy_single_put = object_info.etag.as_deref().is_none_or(|etag| etag.len() == 32);
    let base_is_multipart = object_info.is_multipart()
        && !(legacy_single_put
            && object_info.parts.len() > 1
            && (object_info.is_compressed() || object_info.is_encrypted())
            && object_info.parts.iter().any(|part| part.actual_size <= 0));
    let mut is_multipart = base_is_multipart;

    if let Some(checksum_data) = &object_info.checksum
        && !checksum_data.is_empty()
    {
        if is_ssec {
            let encoded = BASE64_STANDARD.encode_to_string(checksum_data);
            insert_header_map(&mut meta, SUFFIX_REPLICATION_SSEC_CRC, encoded);
        } else if object_info.is_encrypted() {
            // Encrypted checksums cannot be exposed as plaintext headers, and
            // decrypt_checksums reports is_multipart=false for them (a value
            // the response path relies on). Keep the transport selected from
            // the object's layout and readable part boundaries.
        } else {
            let (checksum_meta, checksum_record_is_multipart) = object_info.decrypt_checksums(0, &HeaderMap::new())?;
            // The checksum record describes how the *checksum* is composed,
            // not how the object is stored. A full-object checksum carries no
            // MULTIPART flag even on a multipart upload, so trusting it here
            // routed a 768-part object through a single PutObject and the
            // target rejected the 6 GiB body with EntityTooLarge
            // (rustfs#6825). The usable part layout is the authority: the
            // record may only add multipart-ness, never take it away.
            is_multipart = base_is_multipart || checksum_record_is_multipart;

            if !base_is_multipart
                && checksum_meta
                    .get(AMZ_CHECKSUM_TYPE)
                    .is_some_and(|value| value == AMZ_CHECKSUM_TYPE_FULL_OBJECT)
            {
                is_multipart = false;
            }

            // The record keys each checksum by algorithm name ("CRC32"); the
            // target only reads `x-amz-checksum-<algorithm>`. Inserting the bare
            // name here made `PutObjectOptions::header()` send it as user
            // metadata (`x-amz-meta-crc32`), so no replica ever carried the
            // source checksum (rustfs/backlog#2340). The object-level record
            // describes one PUT body, so its value is forwarded on the
            // single-PUT route only. A multipart replica is rebuilt part by
            // part: its CreateMultipartUpload announces the algorithm and
            // type, each UploadPart then carries the checksum of its part, and
            // the target derives the object value from those. The announcement
            // is withheld when a part has no checksum to send.
            if is_multipart {
                if let Some(checksums) = replication_multipart_checksums(object_info) {
                    meta.insert(AMZ_CHECKSUM_ALGO.to_string(), checksums.algorithm.to_string());
                    meta.insert(AMZ_CHECKSUM_TYPE.to_string(), checksums.object_type.to_string());
                }
            } else {
                for (key, value) in checksum_meta.iter() {
                    if key == AMZ_CHECKSUM_TYPE {
                        continue;
                    }
                    if let Some(header) = rustfs_rio::ChecksumType::from_string(key).key() {
                        meta.insert(header.to_string(), value.clone());
                    }
                }
            }
        }
    }

    let storage_class = if sc.is_empty() {
        let obj_sc = object_info.storage_class.as_deref().unwrap_or_default();
        if obj_sc == ReplicationConfigStore::STANDARD || obj_sc == ReplicationConfigStore::RRS {
            obj_sc.to_string()
        } else {
            sc.to_string()
        }
    } else {
        sc.to_string()
    };

    let mut put_options = PutObjectOptions {
        user_metadata: meta,
        content_type: object_info.content_type.clone().unwrap_or_default(),
        content_encoding: object_info.content_encoding.clone().unwrap_or_default(),
        expires: object_info.expires.unwrap_or(OffsetDateTime::UNIX_EPOCH),
        storage_class,
        internal: AdvancedPutOptions {
            source_version_id: object_info.version_id.map(|value| value.to_string()).unwrap_or_default(),
            source_etag: object_info.etag.clone().unwrap_or_default(),
            source_mtime: object_info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH),
            replication_status: ReplicationStatusType::Replica,
            replication_request: true,
            ..Default::default()
        },
        ..Default::default()
    };

    if !object_info.user_tags.is_empty() {
        let tags = ReplicationTagFilter::decode_tags_to_map(&object_info.user_tags);

        if !tags.is_empty() {
            put_options.user_tags = tags;
        }
    }
    // Load the stored tagging timestamp independently of whether any tags
    // remain: DeleteObjectTagging leaves the object tagless but stamps this
    // key, and the deletion's LWW timestamp must still reach the replica.
    // With no stored key, fall back to mod_time only while tags exist
    // (MinIO parity); a tagless object without the key was never tagged and
    // keeps the epoch default (no header).
    put_options.internal.tagging_timestamp = if let Some(timestamp) = get_str(&object_info.user_defined, SUFFIX_TAGGING_TIMESTAMP)
    {
        OffsetDateTime::parse(&timestamp, &Rfc3339)
            .map_err(|err| Error::other(format!("Failed to parse tagging timestamp: {err}")))?
    } else if !put_options.user_tags.is_empty() {
        object_info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH)
    } else {
        OffsetDateTime::UNIX_EPOCH
    };

    let metadata = &*object_info.user_defined;

    if let Some(language) = metadata.lookup(CONTENT_LANGUAGE) {
        put_options.content_language = language.to_string();
    }

    if let Some(content_disposition) = metadata.lookup(CONTENT_DISPOSITION) {
        put_options.content_disposition = content_disposition.to_string();
    }

    if let Some(cache_control) = metadata.lookup(CACHE_CONTROL) {
        put_options.cache_control = cache_control.to_string();
    }

    if let Some(mode) = metadata.lookup(AMZ_OBJECT_LOCK_MODE).filter(|mode| !mode.is_empty()) {
        put_options.mode = Some(ObjectLockRetentionMode::from(mode.to_uppercase().as_str()));
    }

    if let Some(retain_until_date) = metadata.lookup(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE) {
        if !retain_until_date.is_empty() {
            put_options.retain_until_date = OffsetDateTime::parse(retain_until_date, &Rfc3339)
                .map_err(|err| Error::other(format!("Failed to parse retain until date: {err}")))?;
        }
        put_options.internal.retention_timestamp =
            if let Some(timestamp) = get_str(&object_info.user_defined, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP) {
                OffsetDateTime::parse(&timestamp, &Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH)
            } else {
                object_info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH)
            };
    }

    if let Some(legal_hold) = metadata.lookup(AMZ_OBJECT_LOCK_LEGAL_HOLD) {
        put_options.legalhold = Some(ObjectLockLegalHoldStatus::from(legal_hold.to_uppercase().as_str()));
        put_options.internal.legalhold_timestamp =
            if let Some(timestamp) = get_str(&object_info.user_defined, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP) {
                OffsetDateTime::parse(&timestamp, &Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH)
            } else {
                object_info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH)
            };
    }

    Ok((put_options, is_multipart))
}

pub(crate) fn replication_put_object_header_size(put_options: &PutObjectOptions) -> usize {
    put_options
        .header()
        .iter()
        .map(|(key, value)| key.as_str().len() + value.as_bytes().len() + 4)
        .sum()
}

fn replication_source_object(object_info: &ObjectInfo) -> ReplicationSourceObject<'_> {
    ReplicationSourceObject {
        mod_time: object_info
            .mod_time
            .map(|mod_time| OffsetDateTime::from_unix_timestamp(mod_time.unix_timestamp()).unwrap_or(mod_time)),
        version_id: object_info.version_id.map(|version_id| version_id.to_string()),
        etag: object_info.etag.as_deref(),
        actual_size: object_info.get_actual_size_or_physical(),
        delete_marker: object_info.delete_marker,
        content_type: object_info.content_type.as_deref(),
        content_encoding: object_info.content_encoding.as_deref(),
        user_tags: object_info.user_tags.as_str(),
        user_defined: object_info.user_defined.as_ref(),
    }
}

fn replication_target_last_modified(target: &HeadObjectOutput) -> Option<OffsetDateTime> {
    target
        .last_modified
        .map(|dt| OffsetDateTime::from_unix_timestamp(dt.secs()).unwrap_or(OffsetDateTime::UNIX_EPOCH))
}

fn replication_target_object(target: &HeadObjectOutput) -> ReplicationTargetObject<'_> {
    ReplicationTargetObject {
        last_modified: replication_target_last_modified(target),
        version_id: target.version_id.as_deref(),
        etag: target.e_tag.as_deref(),
        content_length: target.content_length.unwrap_or_default(),
        delete_marker: target.delete_marker.unwrap_or_default(),
        content_type: target.content_type.as_deref(),
        metadata: target.metadata.as_ref(),
        tag_count: target.tag_count.unwrap_or_default(),
    }
}

pub(crate) fn replication_action_for_target_head(
    object_info: &ObjectInfo,
    target: &HeadObjectOutput,
    op_type: ReplicationType,
) -> ReplicationAction {
    replication_action_for_target(&replication_source_object(object_info), &replication_target_object(target), op_type)
}

pub(crate) fn replication_target_head_is_newer_null_version(object_info: &ObjectInfo, target: &HeadObjectOutput) -> bool {
    target_is_newer_than_source_null_version(&replication_source_object(object_info), &replication_target_object(target))
}

pub(crate) fn replication_delete_remove_options(
    delete_marker: bool,
    replication_mtime: Option<OffsetDateTime>,
) -> RemoveObjectOptions {
    RemoveObjectOptions {
        force_delete: false,
        governance_bypass: false,
        replication_delete_marker: delete_marker,
        replication_mtime,
        replication_status: ReplicationStatusType::Replica,
        replication_request: true,
        replication_validity_check: false,
    }
}

pub(crate) fn replication_delete_marker_purge_remove_options(replication_mtime: Option<OffsetDateTime>) -> RemoveObjectOptions {
    RemoveObjectOptions {
        force_delete: false,
        governance_bypass: false,
        replication_delete_marker: false,
        replication_mtime,
        replication_status: ReplicationStatusType::Replica,
        replication_request: true,
        replication_validity_check: false,
    }
}

pub(crate) fn replication_force_delete_remove_options() -> RemoveObjectOptions {
    RemoveObjectOptions {
        force_delete: true,
        governance_bypass: false,
        replication_delete_marker: false,
        replication_mtime: None,
        replication_status: ReplicationStatusType::Replica,
        replication_request: true,
        replication_validity_check: false,
    }
}

pub(crate) fn replication_complete_multipart_options(
    actual_size: String,
    source_etag: String,
    source_mtime: Option<OffsetDateTime>,
    source_internal: &AdvancedPutOptions,
) -> PutObjectOptions {
    let mut user_metadata = HashMap::new();
    insert_header_map(&mut user_metadata, SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE, actual_size);

    PutObjectOptions {
        user_metadata,
        internal: AdvancedPutOptions {
            source_etag,
            // AdvancedPutOptions::default() stamps now_utc(); an absent source
            // mtime must degrade to epoch so header() suppresses the header
            // instead of asserting the replication time as the object's mtime.
            source_mtime: source_mtime.unwrap_or(OffsetDateTime::UNIX_EPOCH),
            // Carry the per-category LWW timestamps on the complete request as
            // well: the receiver's CompleteMultipartUpload options builder
            // parses the same headers, so the multipart transport gets the
            // same receiver-side LWW as the single-PUT transport
            // (rustfs/backlog#1953). Epoch values keep the headers suppressed.
            tagging_timestamp: source_internal.tagging_timestamp,
            retention_timestamp: source_internal.retention_timestamp,
            legalhold_timestamp: source_internal.legalhold_timestamp,
            replication_status: ReplicationStatusType::Replica,
            replication_request: true,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn is_standard_header(key: &str) -> bool {
    STANDARD_HEADERS.iter().any(|header| header.eq_ignore_ascii_case(key))
}

#[cfg(test)]
mod tests {
    use super::super::replication_filemeta_boundary::ObjectPartInfo;
    use super::*;
    use aws_smithy_types::DateTime;
    use rustfs_replication::content_matches_by_etag;
    use rustfs_utils::http::{
        AMZ_CHECKSUM_ALGO, AMZ_CHECKSUM_TYPE, SSEC_ALGORITHM_HEADER, SSEC_KEY_MD5_HEADER, SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE,
        SUFFIX_REPLICATION_SSEC_CRC, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, get_header_map,
    };
    use std::sync::Arc;
    use time::Duration;
    use uuid::Uuid;

    fn target_client_with_endpoint(endpoint: String, secure: bool) -> TargetClient {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .build();
        TargetClient {
            source_bucket: "source".to_owned(),
            capabilities: Default::default(),
            upload_slots: None,
            endpoint,
            credentials: None,
            bucket: "target".to_owned(),
            storage_class: String::new(),
            disable_proxy: false,
            arn: "arn:replication:target".to_owned(),
            reset_id: String::new(),
            site_peer_deployment_id: String::new(),
            replica_repair_endpoint: None,
            secure,
            health_check_duration: std::time::Duration::from_secs(5),
            replicate_sync: false,
            client: Arc::new(aws_sdk_s3::Client::from_conf(config)),
            timeouts: Default::default(),
        }
    }

    #[test]
    fn destination_identity_tolerates_the_scheme_default_port_spelling() {
        let stored = |endpoint: &str| BucketTarget {
            endpoint: endpoint.to_owned(),
            target_bucket: "target".to_owned(),
            secure: endpoint.starts_with("https://"),
            ..Default::default()
        };
        for (recorded, live, matches) in [
            ("https://host.example:443", "https://host.example", true),
            ("https://host.example", "https://host.example:443", true),
            ("http://host.example:80", "http://host.example", true),
            ("http://host.example", "http://host.example:80", true),
            ("https://[::1]:443", "https://[::1]", true),
            ("https://host.example:443/prefix", "https://host.example/prefix", true),
            ("https://host.example:443", "https://host.example:443", true),
            ("https://host.example:443", "https://other.example", false),
            ("https://host.example:443", "https://host.example:9443", false),
            ("https://host.example:9443", "https://host.example", false),
            ("http://host.example:443", "http://host.example", false),
            ("https://host.example:80", "https://host.example", false),
        ] {
            let record = configured_delete_retry_target(&stored(recorded));
            let live = stored(live);
            let target = target_client_with_endpoint(RemoteS3EndpointSpec::from(&live).endpoint_url(), live.secure);
            assert_eq!(
                delete_retry_target_matches(&record, &target),
                matches,
                "record from {recorded}, target now {}",
                live.endpoint
            );
            assert_eq!(
                recorded_target_as_defined(&record, &live).is_some(),
                matches,
                "record from {recorded}, definition now {}",
                live.endpoint
            );
        }
    }

    /// Only a site peer is the recorded target at another address, and only the
    /// bucket and the deployment that its ARN names.
    #[test]
    fn a_recorded_target_is_followed_only_to_a_new_address_of_its_site() {
        const PEER: &str = "arn:minio:replication::peer:target";
        const OPERATOR: &str = "arn:minio:replication:us-east-1:0e7a1c5e-0000-4000-8000-000000000001:target";
        let defined = |arn: &str, endpoint: &str, bucket: &str, deployment: &str| BucketTarget {
            arn: arn.to_owned(),
            endpoint: endpoint.to_owned(),
            target_bucket: bucket.to_owned(),
            deployment_id: deployment.to_owned(),
            secure: true,
            ..Default::default()
        };
        for (name, recorded, current, is_same) in [
            (
                "a site peer that moved",
                defined(PEER, "old.example", "target", "peer"),
                defined(PEER, "new.example", "target", "peer"),
                true,
            ),
            (
                "a legacy ARN of a site peer that moved",
                defined("arn:rustfs:replication:us-east-1:peer:target", "old.example", "target", "peer"),
                defined("arn:rustfs:replication:us-east-1:peer:target", "new.example", "target", "peer"),
                true,
            ),
            (
                "another bucket of the same site",
                defined(PEER, "old.example", "target", "peer"),
                defined(PEER, "old.example", "other", "peer"),
                false,
            ),
            (
                "another site",
                defined(PEER, "old.example", "target", "peer"),
                defined(PEER, "new.example", "target", "other"),
                false,
            ),
            (
                "no longer a site peer",
                defined(PEER, "old.example", "target", "peer"),
                defined(PEER, "new.example", "target", ""),
                false,
            ),
            (
                "an operator target that was not edited",
                defined(OPERATOR, "old.example", "target", ""),
                defined(OPERATOR, "old.example", "target", ""),
                true,
            ),
            (
                "an operator target at another endpoint",
                defined(OPERATOR, "old.example", "target", ""),
                defined(OPERATOR, "new.example", "target", ""),
                false,
            ),
            (
                "an ARN that names no deployment",
                defined("arn:minio:replication:::target", "old.example", "target", ""),
                defined("arn:minio:replication:::target", "new.example", "target", ""),
                false,
            ),
        ] {
            let record = DeleteRetryTarget {
                adopts_source_version: true,
                ..configured_delete_retry_target(&recorded)
            };
            let expected = is_same.then(|| DeleteRetryTarget {
                adopts_source_version: true,
                ..configured_delete_retry_target(&current)
            });
            assert_eq!(recorded_target_as_defined(&record, &current), expected, "{name}");
        }
    }

    #[test]
    fn replication_source_etag_is_comparable_only_for_plaintext_sources() {
        assert!(replication_source_etag_is_comparable(&HashMap::new()));
        for (key, value) in [
            (metadata_keys::SERVER_SIDE_ENCRYPTION, "AES256"),
            (metadata_keys::SERVER_SIDE_ENCRYPTION, "aws:kms"),
            (SSEC_ALGORITHM_HEADER, "AES256"),
        ] {
            let metadata = HashMap::from([(key.to_string(), value.to_string())]);
            assert!(
                !replication_source_etag_is_comparable(&metadata),
                "{key}={value} must not expose its stored ETag to the replica audit"
            );
        }
    }

    /// backlog#1735 A3b SSE key-case finding. Every RustFS writer persists the
    /// SSE intent as lowercase `x-amz-server-side-encryption`
    /// (`encryption_material_to_metadata`; header-derived keys come from a
    /// lowercase `http::HeaderMap`). The mixed-case `X-Amz-Server-Side-Encryption`
    /// spelling only appears in outbound replication user metadata, which the
    /// S3 client re-lowercases on the wire. This reader has always matched
    /// the key ASCII-case-insensitively; keep that, so the old lowercase bytes
    /// and any title-case spelling both classify, while any non-case drift of
    /// the key reads as "no SSE intent".
    #[test]
    fn replication_sse_classification_reads_pre_module_xlmeta_key() {
        let metadata = super::super::replication_filemeta_boundary::pre_metadata_keys_fixture_metadata();
        assert_eq!(metadata.get("x-amz-server-side-encryption").map(String::as_str), Some("AES256"));
        assert_eq!(classify_replication_source_encryption(&metadata), ReplicationSourceEncryption::SseS3);

        let sse_only = |key: String| HashMap::from([(key, "AES256".to_string())]);
        let key = metadata_keys::SERVER_SIDE_ENCRYPTION;
        for spelling in [
            key.to_string(),
            "X-Amz-Server-Side-Encryption".to_string(),
            key.to_ascii_uppercase(),
        ] {
            assert_eq!(
                classify_replication_source_encryption(&sse_only(spelling.clone())),
                ReplicationSourceEncryption::SseS3,
                "{spelling:?}"
            );
        }
        for idx in 0..key.len() {
            let mut bytes = key.as_bytes().to_vec();
            bytes[idx] = if bytes[idx] == b'z' {
                b'y'
            } else if bytes[idx].is_ascii_alphabetic() {
                b'z'
            } else {
                b'_'
            };
            let mutated = String::from_utf8(bytes).expect("ascii");
            assert_eq!(
                classify_replication_source_encryption(&sse_only(mutated.clone())),
                ReplicationSourceEncryption::Plaintext,
                "{mutated:?} must not read as the SSE key"
            );
        }
    }

    #[tokio::test]
    async fn mrf_retention_rejection_only_blocks_the_original_destination() {
        use super::super::replication_filemeta_boundary::{MrfOpKind, MrfReplicateEntry};
        use super::super::replication_pool::admitted_mrf_replicate_object;
        use super::super::replication_resync_boundary::{decode_mrf_file, encode_mrf_file};
        use crate::bucket::target::Credentials;
        use rustfs_utils::http::{
            AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX, insert_str,
        };

        let bucket = format!("retention-journal-{}", Uuid::new_v4());
        let arn = "arn:minio:replication::test:retention-target";
        let target = BucketTarget {
            arn: arn.to_owned(),
            endpoint: "retention-original.invalid:9000".to_owned(),
            target_bucket: "original-destination".to_owned(),
            region: "us-east-1".to_owned(),
            credentials: Some(Credentials {
                access_key: "access".to_owned(),
                secret_key: "secret".to_owned(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        };
        let targets = BucketTargetSys::get();
        targets
            .update_all_targets(
                &bucket,
                Some(&BucketTargets {
                    targets: vec![target.clone()],
                }),
            )
            .await;
        let original_client = targets
            .get_remote_target_client_by_arn(&bucket, arn)
            .await
            .expect("published original client");
        let fingerprint = replication_destination_fingerprint(&original_client);
        let deadline = "2001-01-01T00:00:00Z";
        let mut metadata = HashMap::from([(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), deadline.to_owned())]);
        insert_str(
            &mut metadata,
            &format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{arn}"),
            format!("{}|{deadline}", rustfs_utils::crypto::hex(fingerprint)),
        );
        let object = ObjectInfo {
            bucket: bucket.clone(),
            name: "retained-object".to_owned(),
            version_id: Some(Uuid::new_v4()),
            user_defined: Arc::new(metadata),
            replication_status_internal: Some(format!("{arn}=FAILED;")),
            ..Default::default()
        };
        let entries = [MrfOpKind::Object, MrfOpKind::Metadata].map(|op| MrfReplicateEntry {
            op,
            bucket: bucket.clone(),
            object: object.name.clone(),
            version_id: object.version_id,
            target_arns: vec![arn.to_owned()],
            ..Default::default()
        });
        let journal = encode_mrf_file(&entries).expect("encode journal entries");
        let entries = decode_mrf_file(&journal).expect("read the stored journal entries");
        for entry in &entries {
            let replay = admitted_mrf_replicate_object(object.clone(), entry, entry.op.replication_type()).await;
            assert!(replay.admitted_target_arns().is_empty(), "the original destination rejected {entry:?}");
        }

        let mut rotated = target;
        rotated.credentials.as_mut().expect("test credentials").secret_key = "rotated".to_owned();
        let moved_bucket = BucketTarget {
            target_bucket: "replacement-destination".to_owned(),
            ..rotated.clone()
        };
        let moved_endpoint = BucketTarget {
            endpoint: "retention-replacement.invalid:9000".to_owned(),
            ..rotated.clone()
        };
        for (description, target, expected) in [
            ("credential rotation", rotated.clone(), Vec::new()),
            ("bucket change", moved_bucket, vec![arn.to_owned()]),
            ("original bucket restored", rotated, Vec::new()),
            ("endpoint change", moved_endpoint, vec![arn.to_owned()]),
        ] {
            let endpoint = format!("http://{}", target.endpoint);
            let target_bucket = target.target_bucket.clone();
            targets
                .update_all_targets(&bucket, Some(&BucketTargets { targets: vec![target] }))
                .await;
            let published = targets
                .get_remote_target_client_by_arn(&bucket, arn)
                .await
                .unwrap_or_else(|| panic!("{description}: publish the target under the same ARN"));
            assert_eq!(published.endpoint, endpoint, "{description}");
            assert_eq!(published.bucket, target_bucket, "{description}");
            assert_eq!(
                published.credentials.as_ref().map(|creds| creds.secret_key.as_str()),
                Some("rotated"),
                "{description}"
            );
            for entry in &entries {
                let replay = admitted_mrf_replicate_object(object.clone(), entry, entry.op.replication_type()).await;
                assert_eq!(replay.admitted_target_arns(), expected, "{description}: {:?}", entry.op);
            }
        }
        targets.update_all_targets(&bucket, None).await;
    }

    /// Serialize an object-level checksum record the way
    /// `complete_multipart_upload` persists it for a **full-object** checksum:
    /// the record carries the plain algorithm type, without the MULTIPART
    /// flags that a composite record gets.
    fn full_object_multipart_checksum_record() -> bytes::Bytes {
        let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type("crc32", "FULL_OBJECT");
        assert!(checksum_type.is_set(), "crc32 FULL_OBJECT must be a valid checksum type");
        assert!(checksum_type.full_object_requested());

        let mut combined = Vec::new();
        let mut checksum = rustfs_rio::Checksum {
            checksum_type,
            ..Default::default()
        };
        for part in [b"part-one".as_slice(), b"part-two".as_slice()] {
            let part_checksum = rustfs_rio::Checksum::new_from_data(checksum_type, part).expect("part checksum");
            combined.extend_from_slice(part_checksum.raw.as_slice());
            checksum.add_part(&part_checksum, part.len() as i64).expect("add part");
        }

        checksum.to_bytes(&combined)
    }

    fn replication_route_metadata() -> [(&'static str, Arc<HashMap<String, String>>); 4] {
        let mut compressed = HashMap::new();
        rustfs_utils::http::insert_str(&mut compressed, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
        [
            ("plain", Arc::new(HashMap::new())),
            ("compressed", Arc::new(compressed)),
            (
                "encrypted",
                Arc::new(HashMap::from([(AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string())])),
            ),
            (
                "ssec",
                Arc::new(HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())])),
            ),
        ]
    }

    fn replication_route_object(
        etag: Option<&str>,
        actual_sizes: [i64; 3],
        metadata: Arc<HashMap<String, String>>,
    ) -> ObjectInfo {
        ObjectInfo {
            etag: etag.map(str::to_string),
            size: 48,
            actual_size: 12,
            user_defined: metadata,
            parts: Arc::new(
                actual_sizes
                    .into_iter()
                    .enumerate()
                    .map(|(index, actual_size)| ObjectPartInfo {
                        number: index + 1,
                        size: 16,
                        actual_size,
                        ..Default::default()
                    })
                    .collect(),
            ),
            ..Default::default()
        }
    }

    #[test]
    fn compressed_ssec_objects_declare_their_compression_layout_on_the_wire() {
        use rustfs_utils::http::{
            SUFFIX_ACTUAL_SIZE, SUFFIX_COMPRESSION, SUFFIX_REPLICATION_COMPRESSION, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE,
            insert_str,
        };

        let mut ssec_compressed = HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]);
        insert_str(&mut ssec_compressed, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
        insert_str(&mut ssec_compressed, SUFFIX_ACTUAL_SIZE, "6295552".to_string());
        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef-2".to_string()),
            size: 4321,
            actual_size: 6295552,
            user_defined: Arc::new(ssec_compressed),
            ..Default::default()
        };

        // SSE-C passthrough sends stored bytes: the scheme and the plaintext
        // size travel as transport headers, never as the internal key
        // (backlog#2363).
        let (options, _) = replication_put_object_options("STANDARD", &object_info).expect("ssec put options");
        assert_eq!(
            get_header_map(&options.user_metadata, SUFFIX_REPLICATION_COMPRESSION).as_deref(),
            Some("klauspost/compress/s2")
        );
        assert_eq!(
            get_header_map(&options.user_metadata, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE).as_deref(),
            Some("6295552")
        );
        assert!(
            !options
                .user_metadata
                .keys()
                .any(|key| rustfs_utils::http::is_internal_key(key)),
            "internal metadata never leaves the source as plain metadata: {:?}",
            options.user_metadata
        );

        // A compressed object that is not SSE-C is decompressed by the
        // replication reader and travels as plaintext: no layout headers.
        let mut plain_compressed = HashMap::new();
        insert_str(&mut plain_compressed, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
        insert_str(&mut plain_compressed, SUFFIX_ACTUAL_SIZE, "6295552".to_string());
        let plain = ObjectInfo {
            user_defined: Arc::new(plain_compressed),
            ..object_info
        };
        let (options, _) = replication_put_object_options("STANDARD", &plain).expect("plain put options");
        assert!(get_header_map(&options.user_metadata, SUFFIX_REPLICATION_COMPRESSION).is_none());
        assert!(get_header_map(&options.user_metadata, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE).is_none());
    }

    #[test]
    fn legacy_transformed_single_put_parts_keep_the_previous_replication_route() {
        let [_, (_, compressed), (_, encrypted), (_, ssec)] = replication_route_metadata();
        let cases = [
            (
                "compressed middle zero",
                compressed.clone(),
                Some("0123456789abcdef0123456789abcdef"),
                [4, 0, 4],
            ),
            ("compressed tail unknown", compressed, None, [4, 4, -1]),
            (
                "encrypted middle unknown",
                encrypted,
                Some("gggggggggggggggggggggggggggggggg"),
                [4, -1, 4],
            ),
            ("ssec tail zero", ssec.clone(), None, [4, 4, 0]),
            ("ssec middle unknown", ssec, Some("gggggggggggggggggggggggggggggggg"), [4, -1, 4]),
        ];
        for (name, metadata, etag, actual_sizes) in cases {
            for checksum in [None, Some(full_object_multipart_checksum_record())] {
                let mut object_info = replication_route_object(etag, actual_sizes, metadata.clone());
                object_info.checksum = checksum;
                assert!(object_info.is_multipart(), "{name}: physical parts remain visible to metadata APIs");
                assert!(object_info.is_compressed() || object_info.is_encrypted());

                let (options, is_multipart) =
                    replication_put_object_options("STANDARD", &object_info).expect("legacy transformed put options");
                assert!(
                    !is_multipart,
                    "{name}: unknown logical part sizes must preserve the old whole-object route"
                );
                assert_eq!(options.internal.source_etag, etag.unwrap_or_default());
                if metadata.contains_key(SSEC_ALGORITHM_HEADER) {
                    assert_eq!(
                        get_header_map(&options.user_metadata, SUFFIX_REPLICATION_SSEC_CRC).is_some(),
                        object_info.checksum.is_some(),
                        "SSE-C checksums retain their raw passthrough transport"
                    );
                }
            }
        }
    }

    #[test]
    fn positive_part_sizes_and_legacy_multipart_etags_keep_the_replication_route() {
        for (name, metadata) in replication_route_metadata() {
            for (etag, actual_sizes) in [
                ("0123456789abcdef0123456789abcdef", [4, 4, 4]),
                ("0123456789abcdef0123456789abcdef-3", [4, 0, -1]),
            ] {
                let mut object_info = replication_route_object(Some(etag), actual_sizes, metadata.clone());
                object_info.checksum = Some(full_object_multipart_checksum_record());
                let (_, is_multipart) = replication_put_object_options("STANDARD", &object_info).expect("multipart put options");
                assert!(is_multipart, "{name}/{etag}: usable sizes and old multipart ETags must retain MPU");
            }
        }
    }

    #[test]
    fn multipart_object_with_full_object_checksum_keeps_the_multipart_route() {
        // rustfs#6825: a 768-part upload was replicated with a single
        // PutObject and rejected by the target with EntityTooLarge. The
        // object's storage shape says multipart; only the checksum record
        // looked single-part, and the checksum record must not decide the
        // transport.
        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef-768".to_string()),
            checksum: Some(full_object_multipart_checksum_record()),
            size: 6 * 1024 * 1024 * 1024,
            ..Default::default()
        };

        assert!(object_info.is_multipart(), "the fixture must be a multipart object");
        let (_, checksum_says_multipart) = object_info
            .decrypt_checksums(0, &HeaderMap::new())
            .expect("checksum record must decode");
        assert!(
            !checksum_says_multipart,
            "fixture precondition: a full-object record carries no MULTIPART flag, which is what used to \
             downgrade the transport"
        );

        let (_, is_multipart) = replication_put_object_options("STANDARD", &object_info).expect("build put options");

        assert!(
            is_multipart,
            "a multipart object must replicate over multipart whatever its checksum record looks like"
        );
    }

    #[test]
    fn stored_multipart_parts_keep_the_replication_route_without_a_multipart_etag() {
        for etag in [Some("0123456789abcdef0123456789abcdef"), None] {
            for checksum in [None, Some(full_object_multipart_checksum_record())] {
                let object_info = ObjectInfo {
                    etag: etag.map(str::to_string),
                    checksum,
                    parts: Arc::new(
                        (1..=2)
                            .map(|number| ObjectPartInfo {
                                number,
                                ..Default::default()
                            })
                            .collect(),
                    ),
                    ..Default::default()
                };
                let (options, is_multipart) =
                    replication_put_object_options("STANDARD", &object_info).expect("build put options");

                assert!(
                    is_multipart,
                    "stored parts must retain multipart routing: etag={etag:?}, checksum={:?}",
                    object_info.checksum
                );
                assert_eq!(options.internal.source_etag, etag.unwrap_or_default());
            }
        }
    }

    #[test]
    fn checksum_record_never_changes_the_transport_a_single_part_object_needs() {
        // The mirror of the rustfs#6825 guard: an object stored as one PUT
        // must keep the single-PUT transport, or its replica's ETag would
        // change shape and every ETag-based convergence check would re-copy it.
        let checksum =
            rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"whole-object").expect("checksum fixture");
        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef".to_string()),
            checksum: Some(checksum.to_bytes(&[])),
            parts: Arc::new(vec![ObjectPartInfo {
                number: 1,
                ..Default::default()
            }]),
            ..Default::default()
        };

        assert!(!object_info.is_multipart(), "the fixture must be a single-part object");

        let (_, is_multipart) = replication_put_object_options("STANDARD", &object_info).expect("build put options");

        assert!(!is_multipart, "a single-part object must not be promoted onto the multipart transport");
    }

    #[test]
    fn composite_checksum_multipart_object_keeps_the_multipart_route() {
        // The checksum shape that already worked before rustfs#6825, pinned so
        // the fix cannot regress it.
        let mut checksum_type = rustfs_rio::ChecksumType::from_string("crc32");
        checksum_type
            .merge(rustfs_rio::ChecksumType::MULTIPART)
            .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);

        let mut combined = Vec::new();
        for part in [b"part-one".as_slice(), b"part-two".as_slice()] {
            let part_checksum =
                rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::from_string("crc32"), part).expect("part checksum");
            combined.extend_from_slice(part_checksum.raw.as_slice());
        }
        let checksum = rustfs_rio::Checksum::new_from_data(checksum_type, &combined).expect("composite checksum");

        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef-2".to_string()),
            checksum: Some(checksum.to_bytes(&combined)),
            ..Default::default()
        };

        let (_, is_multipart) = replication_put_object_options("STANDARD", &object_info).expect("build put options");

        assert!(is_multipart, "a composite-checksum multipart object must stay on the multipart transport");

        for (name, metadata) in replication_route_metadata() {
            let mut legacy = replication_route_object(Some("0123456789abcdef0123456789abcdef"), [4, 0, 4], metadata);
            legacy.checksum = Some(checksum.to_bytes(&combined));
            let (_, record_is_multipart) = legacy.decrypt_checksums(0, &HeaderMap::new()).expect("decode checksum");
            let (_, is_multipart) = replication_put_object_options("STANDARD", &legacy).expect("legacy checksum put options");
            if legacy.is_encrypted() {
                assert!(!is_multipart, "{name}: encrypted checksum records must not change the old transport");
            } else {
                assert!(record_is_multipart, "the composite checksum must carry its own multipart signal");
                assert!(is_multipart, "{name}: a composite record can still promote the legacy route to MPU");
            }
        }
    }

    /// A multipart object as `complete_multipart_upload` records it: parts
    /// numbered `part_numbers`, and a checksum record that lists every part's
    /// digest (MULTIPART | INCLUDES_MULTIPART). Returns the object and the
    /// checksum each part was uploaded with.
    fn multipart_object_with_part_checksums(
        algorithm: &str,
        object_type: &str,
        part_numbers: &[usize],
    ) -> (ObjectInfo, Vec<String>) {
        let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type(algorithm, object_type);
        assert!(checksum_type.is_set(), "{algorithm} {object_type} must be a valid checksum type");
        let mut record_type = checksum_type;
        record_type
            .merge(rustfs_rio::ChecksumType::MULTIPART)
            .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);

        let mut full_object = rustfs_rio::Checksum {
            checksum_type,
            ..Default::default()
        };
        let mut combined = Vec::new();
        let mut part_checksums = Vec::new();
        let mut parts = Vec::new();
        for number in part_numbers {
            let data = format!("payload of part {number}");
            let size = i64::try_from(data.len()).expect("part size");
            let part = rustfs_rio::Checksum::new_from_data(checksum_type, data.as_bytes()).expect("part checksum");
            if checksum_type.full_object_requested() {
                full_object
                    .add_part(&part, size)
                    .expect("add part to the full-object checksum");
            }
            combined.extend_from_slice(&part.raw);
            part_checksums.push(part.encoded);
            parts.push(ObjectPartInfo {
                number: *number,
                size: data.len(),
                actual_size: size,
                ..Default::default()
            });
        }
        let record = if checksum_type.full_object_requested() {
            full_object.checksum_type = record_type;
            full_object
        } else {
            rustfs_rio::Checksum::new_from_data(record_type, &combined).expect("composite checksum")
        };
        let object_info = ObjectInfo {
            etag: Some(format!("0123456789abcdef0123456789abcdef-{}", part_numbers.len())),
            checksum: Some(record.to_bytes(&combined)),
            parts: Arc::new(parts),
            ..Default::default()
        };
        (object_info, part_checksums)
    }

    /// A multipart replica is rebuilt part by part, so its checksum can only
    /// reach the target as an algorithm announced on CreateMultipartUpload
    /// plus one value per part. Without the announcement the replica of a
    /// checksummed multipart object carried no checksum at all.
    #[test]
    fn multipart_object_announces_the_checksum_its_parts_carry() {
        for (algorithm, object_type, name) in [
            ("sha256", "COMPOSITE", "SHA256"),
            ("crc32", "COMPOSITE", "CRC32"),
            ("crc32", "FULL_OBJECT", "CRC32"),
            ("crc64nvme", "FULL_OBJECT", "CRC64NVME"),
        ] {
            // Part numbers need not be contiguous; values are looked up by position.
            let (object_info, part_checksums) = multipart_object_with_part_checksums(algorithm, object_type, &[1, 3]);

            let (options, is_multipart) = replication_put_object_options("STANDARD", &object_info).expect("build put options");
            assert!(is_multipart, "{algorithm} {object_type}: the object keeps the multipart route");

            let headers = options.header();
            let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
            assert_eq!(header(AMZ_CHECKSUM_ALGO), Some(name), "{algorithm} {object_type}");
            assert_eq!(header(AMZ_CHECKSUM_TYPE), Some(object_type), "{algorithm} {object_type}");
            assert!(
                headers.keys().all(|key| !key.as_str().starts_with("x-amz-checksum-")
                    || key.as_str() == AMZ_CHECKSUM_ALGO
                    || key.as_str() == AMZ_CHECKSUM_TYPE),
                "{algorithm} {object_type}: CreateMultipartUpload announces the algorithm, never an object value: {headers:?}"
            );

            let checksums = replication_multipart_checksums(&object_info).expect("part checksums");
            assert_eq!(checksums.algorithm.key(), rustfs_rio::ChecksumType::from_string(algorithm).key());
            assert_eq!(checksums.object_type, object_type);
            assert_eq!(
                checksums.parts, part_checksums,
                "{algorithm} {object_type}: one value per part, in part order"
            );
        }
    }

    /// A target that is told the algorithm rejects a part that arrives without
    /// a checksum, so the announcement is all or nothing.
    #[test]
    fn multipart_object_without_a_checksum_for_every_part_announces_none() {
        let announces = |object_info: &ObjectInfo| {
            let (options, _) = replication_put_object_options("STANDARD", object_info).expect("build put options");
            options.header().keys().any(|key| key.as_str().starts_with("x-amz-checksum-"))
        };

        let (complete, _) = multipart_object_with_part_checksums("sha256", "COMPOSITE", &[1, 2]);
        assert!(announces(&complete), "control: a record that lists every part is announced");

        // One more stored part than the record lists.
        let mut missing_part = complete.clone();
        let mut parts = missing_part.parts.as_ref().clone();
        parts.push(ObjectPartInfo {
            number: 3,
            size: 4,
            actual_size: 4,
            ..Default::default()
        });
        missing_part.parts = Arc::new(parts);
        assert!(!announces(&missing_part), "a part without a recorded checksum");
        assert!(replication_multipart_checksums(&missing_part).is_none());

        // A record that carries the object value only.
        let mut no_part_list = complete.clone();
        no_part_list.checksum = Some(full_object_multipart_checksum_record());
        assert!(!announces(&no_part_list), "a record without per-part checksums");

        // Algorithms without a CompletedPart field stay unannounced: a target
        // that does not know them would refuse the upload.
        let (additional, _) = multipart_object_with_part_checksums("sha512", "COMPOSITE", &[1, 2]);
        assert!(!announces(&additional), "an additional algorithm");

        // Transformed sources keep their existing transports.
        for (name, metadata) in replication_route_metadata() {
            if name == "plain" || name == "compressed" {
                continue;
            }
            let mut transformed = complete.clone();
            transformed.user_defined = metadata;
            let (options, _) = replication_put_object_options("STANDARD", &transformed).expect("build put options");
            assert!(
                !options.user_metadata.contains_key(AMZ_CHECKSUM_ALGO) && !options.user_metadata.contains_key(AMZ_CHECKSUM_TYPE),
                "{name}: no plaintext part checksum is announced"
            );
            assert!(replication_multipart_checksums(&transformed).is_none(), "{name}");
        }
    }

    #[test]
    fn replication_action_for_target_head_existing_object_source_newer_null_version_requires_replication() {
        let source = ObjectInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + Duration::seconds(20)),
            version_id: None,
            ..Default::default()
        };
        let target = HeadObjectOutput::builder().last_modified(DateTime::from_secs(10)).build();

        assert_eq!(
            replication_action_for_target_head(&source, &target, ReplicationType::ExistingObject),
            ReplicationAction::All,
            "a newer source null version must not be skipped during existing-object replication"
        );
    }

    #[test]
    fn replication_action_for_target_head_existing_object_target_newer_null_version_skips() {
        let source = ObjectInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + Duration::seconds(10)),
            version_id: None,
            ..Default::default()
        };
        let target = HeadObjectOutput::builder().last_modified(DateTime::from_secs(20)).build();

        assert_eq!(
            replication_action_for_target_head(&source, &target, ReplicationType::ExistingObject),
            ReplicationAction::None,
            "a newer target null-version object should not be overwritten by existing-object replication"
        );
        assert!(replication_target_head_is_newer_null_version(&source, &target));
    }

    #[test]
    fn replication_source_uses_physical_size_for_unknown_compressed_object() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_COMPRESSION, "zstd".to_string());
        let source = ObjectInfo {
            size: 128,
            actual_size: -1,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        assert_eq!(replication_source_object(&source).actual_size, 128);
    }

    #[test]
    fn replication_target_head_content_matches_compare_etag_only() {
        let source = ObjectInfo {
            etag: Some("\"abc123\"".to_string()),
            ..Default::default()
        };

        let target_match = HeadObjectOutput::builder().e_tag("\"abc123\"").build();
        assert!(
            content_matches_by_etag(&replication_source_object(&source), &replication_target_object(&target_match)),
            "identical ETags must match"
        );

        let target_unquoted_match = HeadObjectOutput::builder().e_tag("abc123").build();
        assert!(
            content_matches_by_etag(&replication_source_object(&source), &replication_target_object(&target_unquoted_match)),
            "quoted and unquoted ETags with identical values must match"
        );

        let target_different_version = HeadObjectOutput::builder()
            .e_tag("\"abc123\"")
            .version_id("aws-alphanumeric-id")
            .build();
        assert!(
            content_matches_by_etag(&replication_source_object(&source), &replication_target_object(&target_different_version)),
            "matching ETags with different version IDs must still match"
        );

        let target_different_content = HeadObjectOutput::builder().e_tag("\"def456\"").build();
        assert!(
            !content_matches_by_etag(&replication_source_object(&source), &replication_target_object(&target_different_content)),
            "different ETags must not match"
        );

        let source_no_etag = ObjectInfo {
            etag: None,
            ..Default::default()
        };
        assert!(
            !content_matches_by_etag(&replication_source_object(&source_no_etag), &replication_target_object(&target_match)),
            "missing source ETag must not match"
        );

        let target_no_etag = HeadObjectOutput::builder().build();
        assert!(
            !content_matches_by_etag(&replication_source_object(&source), &replication_target_object(&target_no_etag)),
            "missing target ETag must not match"
        );
    }

    #[test]
    fn replication_action_for_target_head_compares_http_date_precision() {
        for (source_nanos, target_secs, expected) in [
            (10_123_456_789, 10, ReplicationAction::None),
            (-10_876_543_211, -11, ReplicationAction::None),
            (10_600_000_000, 11, ReplicationAction::All),
        ] {
            let mod_time = OffsetDateTime::from_unix_timestamp_nanos(source_nanos).expect("valid timestamp");
            let object_info = ObjectInfo {
                mod_time: Some(mod_time),
                version_id: Some(Uuid::new_v4()),
                etag: Some("abc123".to_string()),
                size: 10,
                ..Default::default()
            };
            let target = HeadObjectOutput::builder()
                .last_modified(DateTime::from_secs(target_secs))
                .version_id(object_info.version_id.expect("version ID").to_string())
                .e_tag("abc123")
                .content_length(10)
                .build();

            assert_eq!(
                replication_action_for_target_head(&object_info, &target, ReplicationType::Object),
                expected
            );
        }
    }

    #[test]
    fn replication_remove_options_mark_replication_requests() {
        let mtime = OffsetDateTime::UNIX_EPOCH + Duration::seconds(10);

        let delete = replication_delete_remove_options(true, Some(mtime));
        assert!(!delete.force_delete);
        assert!(delete.replication_delete_marker);
        assert_eq!(delete.replication_mtime, Some(mtime));
        assert_eq!(delete.replication_status, ReplicationStatusType::Replica);
        assert!(delete.replication_request);

        let purge = replication_delete_marker_purge_remove_options(Some(mtime));
        assert!(!purge.force_delete);
        assert!(!purge.replication_delete_marker);
        assert_eq!(purge.replication_mtime, Some(mtime));
        assert_eq!(purge.replication_status, ReplicationStatusType::Replica);
        assert!(purge.replication_request);

        let force = replication_force_delete_remove_options();
        assert!(force.force_delete);
        assert!(!force.replication_delete_marker);
        assert_eq!(force.replication_status, ReplicationStatusType::Replica);
        assert!(force.replication_request);
    }

    #[test]
    fn replication_complete_multipart_options_sets_actual_size() {
        let source_mtime = OffsetDateTime::from_unix_timestamp(1_716_170_000).expect("valid test timestamp");
        let source_internal = AdvancedPutOptions {
            tagging_timestamp: OffsetDateTime::from_unix_timestamp(1_716_170_100).expect("valid test timestamp"),
            retention_timestamp: OffsetDateTime::from_unix_timestamp(1_716_170_200).expect("valid test timestamp"),
            legalhold_timestamp: OffsetDateTime::from_unix_timestamp(1_716_170_300).expect("valid test timestamp"),
            ..Default::default()
        };
        let options = replication_complete_multipart_options(
            "1024".to_string(),
            "0123456789abcdef0123456789abcdef-3".to_string(),
            Some(source_mtime),
            &source_internal,
        );
        assert_eq!(options.internal.source_etag, "0123456789abcdef0123456789abcdef-3");
        assert_eq!(options.internal.source_mtime, source_mtime);

        // The complete request must carry the same per-category LWW timestamps
        // as the initiate request; the receiver reads them from the complete
        // headers (rustfs/backlog#1953).
        assert_eq!(options.internal.tagging_timestamp, source_internal.tagging_timestamp);
        assert_eq!(options.internal.retention_timestamp, source_internal.retention_timestamp);
        assert_eq!(options.internal.legalhold_timestamp, source_internal.legalhold_timestamp);

        // Absent source mtime must degrade to epoch (header suppressed), not
        // the AdvancedPutOptions default of now_utc() — that default would
        // stamp the replication time as the replica's mtime and break the
        // multipart HEAD convergence. Unset category timestamps stay epoch so
        // header() keeps suppressing them.
        let options_no_mtime =
            replication_complete_multipart_options("1024".to_string(), String::new(), None, &AdvancedPutOptions::default());
        assert_eq!(options_no_mtime.internal.source_mtime.unix_timestamp(), 0);
        assert_eq!(options_no_mtime.internal.tagging_timestamp.unix_timestamp(), 0);
        assert_eq!(options_no_mtime.internal.retention_timestamp.unix_timestamp(), 0);
        assert_eq!(options_no_mtime.internal.legalhold_timestamp.unix_timestamp(), 0);

        assert_eq!(
            get_header_map(&options.user_metadata, SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE).as_deref(),
            Some("1024")
        );
        assert_eq!(options.internal.replication_status, ReplicationStatusType::Replica);
        assert!(options.internal.replication_request);
    }

    #[test]
    fn replication_put_options_filter_and_map_metadata() {
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_IV_HEADER, MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER, MINIO_INTERNAL_ENCRYPTION_IV_HEADER,
            MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER, MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
            REPLICATION_ENCRYPTED_MULTIPART_HEADER, REPLICATION_ENCRYPTION_IV_HEADER, REPLICATION_SSE_IV_HEADER,
            REPLICATION_SSE_SEAL_ALGORITHM_HEADER, REPLICATION_SSE_SEALED_KEY_HEADER, REPLICATION_SSEC_ALGORITHM_HEADER,
            REPLICATION_SSEC_KEY_MD5_HEADER, REPLICATION_SSEC_ORIGINAL_SIZE_HEADER, SSEC_ORIGINAL_SIZE_HEADER,
        };

        // The stored shape of a real SSE-C object: SSE marker plus customer
        // material, per encryption_material_to_metadata. Every transport-table
        // source key is present so each mapping is pinned individually.
        let mut metadata = HashMap::new();
        metadata.insert(CONTENT_TYPE.to_string(), "text/plain".to_string());
        metadata.insert("x-user-meta".to_string(), "value".to_string());
        metadata.insert(AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string());
        metadata.insert(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string());
        metadata.insert(SSEC_KEY_MD5_HEADER.to_string(), "md5-value".to_string());
        metadata.insert(SSEC_ORIGINAL_SIZE_HEADER.to_string(), "1024".to_string());
        metadata.insert(INTERNAL_ENCRYPTION_IV_HEADER.to_string(), "iv-direct".to_string());
        metadata.insert(MINIO_INTERNAL_ENCRYPTION_IV_HEADER.to_string(), "iv-minio".to_string());
        metadata.insert(MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER.to_string(), "DAREv2-HMAC-SHA256".to_string());
        metadata.insert(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER.to_string(), "sealed".to_string());
        metadata.insert(MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER.to_string(), "true".to_string());
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            Uuid::from_u128(1).to_string(),
        );

        let object_info = ObjectInfo {
            user_defined: Arc::new(metadata),
            user_tags: Arc::new("env=prod".to_string()),
            content_type: Some("text/plain".to_string()),
            content_encoding: Some("gzip".to_string()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            version_id: Some(Uuid::nil()),
            etag: Some("0123456789abcdef0123456789abcdef".to_string()),
            ..Default::default()
        };

        let (options, is_multipart) = replication_put_object_options("STANDARD", &object_info).expect("build put options");

        assert!(!is_multipart);
        assert_eq!(options.user_metadata.get("x-user-meta"), Some(&"value".to_string()));
        assert!(!options.user_metadata.contains_key(CONTENT_TYPE));

        // Every stored SSE-C material key is remapped onto its transport name.
        assert_eq!(options.user_metadata.get(REPLICATION_SSEC_ALGORITHM_HEADER), Some(&"AES256".to_string()));
        assert_eq!(options.user_metadata.get(REPLICATION_SSEC_KEY_MD5_HEADER), Some(&"md5-value".to_string()));
        assert_eq!(
            options.user_metadata.get(REPLICATION_SSEC_ORIGINAL_SIZE_HEADER),
            Some(&"1024".to_string())
        );
        assert_eq!(
            options.user_metadata.get(REPLICATION_ENCRYPTION_IV_HEADER),
            Some(&"iv-direct".to_string())
        );
        assert_eq!(options.user_metadata.get(REPLICATION_SSE_IV_HEADER), Some(&"iv-minio".to_string()));
        assert_eq!(
            options.user_metadata.get(REPLICATION_SSE_SEAL_ALGORITHM_HEADER),
            Some(&"DAREv2-HMAC-SHA256".to_string())
        );
        assert_eq!(options.user_metadata.get(REPLICATION_SSE_SEALED_KEY_HEADER), Some(&"sealed".to_string()));
        assert_eq!(
            options.user_metadata.get(REPLICATION_ENCRYPTED_MULTIPART_HEADER),
            Some(&"true".to_string())
        );

        // The stored keys themselves and the SSE intent header must not leave
        // the source verbatim.
        assert!(!options.user_metadata.contains_key(AMZ_SERVER_SIDE_ENCRYPTION));
        assert!(!options.user_metadata.contains_key(SSEC_ALGORITHM_HEADER));
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_IV_HEADER));
        assert!(
            options
                .user_metadata
                .keys()
                .all(|key| !key.contains(rustfs_utils::http::SUFFIX_REPLICATION_GENERATION)),
            "source-local mutation generation must never cross the replication wire"
        );
        assert!(
            !options
                .user_metadata
                .contains_key(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER)
        );

        assert_eq!(options.content_type, "text/plain");
        assert_eq!(options.content_encoding, "gzip");
        assert_eq!(options.user_tags.get("env"), Some(&"prod".to_string()));
        assert_eq!(options.internal.source_version_id, Uuid::nil().to_string());
        assert_eq!(options.internal.source_etag, "0123456789abcdef0123456789abcdef");
        assert_eq!(options.internal.replication_status, ReplicationStatusType::Replica);
        assert!(options.internal.replication_request);
    }

    /// DeleteObjectTagging leaves the object tagless but stamps the
    /// tagging-timestamp internal key; the deletion's LWW timestamp must
    /// still be loaded (and therefore sent) so the replica can order the
    /// deletion against concurrent tag edits.
    #[test]
    fn replication_put_options_carry_tagging_timestamp_after_tag_deletion() {
        let mut metadata = std::collections::HashMap::new();
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_TAGGING_TIMESTAMP, "2026-01-02T03:04:05Z".to_string());

        let object_info = ObjectInfo {
            user_defined: Arc::new(metadata),
            user_tags: Arc::new(String::new()),
            mod_time: Some(OffsetDateTime::UNIX_EPOCH),
            version_id: Some(Uuid::nil()),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("build put options");

        assert!(options.user_tags.is_empty());
        assert_eq!(
            options.internal.tagging_timestamp,
            OffsetDateTime::parse("2026-01-02T03:04:05Z", &Rfc3339).expect("valid timestamp"),
            "the stored tagging timestamp must load independently of remaining tags"
        );

        // A tagless object without the stored key was never tagged: the epoch
        // default keeps the header unsent.
        let untagged = ObjectInfo {
            user_tags: Arc::new(String::new()),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp")),
            version_id: Some(Uuid::nil()),
            ..Default::default()
        };
        let (options, _) = replication_put_object_options("", &untagged).expect("build put options");
        assert_eq!(options.internal.tagging_timestamp, OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn replication_put_options_do_not_promote_legacy_user_timestamp_metadata() {
        let legacy_keys = [
            "x-rustfs-source-replication-tagging-timestamp",
            "x-rustfs-source-replication-retention-timestamp",
            "x-rustfs-source-replication-legalhold-timestamp",
            "x-minio-source-replication-tagging-timestamp",
            "x-minio-source-replication-retention-timestamp",
            "x-minio-source-replication-legalhold-timestamp",
            "x-rustfs-replication-ssec-original-size",
            "x-rustfs-replication-compression",
            "x-minio-replication-compression-actual-size",
            "x-rustfs-replication-ssec-crc",
            "x-minio-replication-ssec-crc",
            "X-Rustfs-Replication-Ssec-Algorithm",
        ];
        let mut stored: HashMap<String, String> = legacy_keys
            .iter()
            .map(|key| ((*key).to_string(), "2099-01-02T03:04:05Z".to_string()))
            .collect();
        // Genuine internal metadata must still be stripped rather than escaped
        // into client-visible `x-amz-meta-*` headers.
        rustfs_utils::http::insert_str(&mut stored, rustfs_utils::http::SUFFIX_HEALING, "true".to_string());
        let object_info = ObjectInfo {
            user_defined: Arc::new(stored),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("build put options");
        let wire_headers = options.header();

        for legacy_key in legacy_keys {
            assert!(!options.user_metadata.contains_key(legacy_key), "{legacy_key} must not stay bare");
            assert_eq!(
                options
                    .user_metadata
                    .get(&format!("x-amz-meta-{legacy_key}"))
                    .map(String::as_str),
                Some("2099-01-02T03:04:05Z")
            );
            assert!(
                !wire_headers.contains_key(legacy_key.to_ascii_lowercase().as_str()),
                "{legacy_key} must never be emitted as a bare wire header"
            );
            assert_eq!(
                wire_headers
                    .get(format!("x-amz-meta-{}", legacy_key.to_ascii_lowercase()).as_str())
                    .and_then(|value| value.to_str().ok()),
                Some("2099-01-02T03:04:05Z"),
                "{legacy_key} must travel only under x-amz-meta-"
            );
        }
        assert!(
            !options
                .user_metadata
                .keys()
                .any(|key| key.to_ascii_lowercase().contains("internal-healing")),
            "internal keys must stay stripped rather than being escaped as user metadata"
        );
        assert_eq!(options.internal.tagging_timestamp, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(options.internal.retention_timestamp, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(options.internal.legalhold_timestamp, OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn replication_put_options_carry_retention_timestamp_after_clear() {
        let mut metadata = HashMap::from([
            (AMZ_OBJECT_LOCK_MODE.to_string(), String::new()),
            (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(), String::new()),
        ]);
        rustfs_utils::http::insert_str(&mut metadata, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, "2026-01-02T03:04:05Z".to_string());
        let object_info = ObjectInfo {
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("retention clear must replicate");

        assert!(options.mode.is_none());
        assert_eq!(options.retain_until_date, OffsetDateTime::UNIX_EPOCH);
        assert_eq!(
            options.internal.retention_timestamp,
            OffsetDateTime::parse("2026-01-02T03:04:05Z", &Rfc3339).expect("valid timestamp")
        );
        let headers = options.header();
        assert!(!headers.contains_key(AMZ_OBJECT_LOCK_MODE));
        assert!(!headers.contains_key(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE));
        assert_eq!(
            rustfs_utils::http::get_header(&headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP).as_deref(),
            Some("2026-01-02T03:04:05Z")
        );
    }

    #[test]
    fn replication_put_options_strip_encryption_metadata_from_plaintext_objects() {
        use rustfs_utils::http::object_encryption_keys::{INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER, SSEC_ORIGINAL_SIZE_HEADER};

        // Migration leftovers: original-size metadata is not an encryption
        // marker (older plaintext objects can retain it), so the object still
        // classifies as plaintext — but the keys must be stripped, never
        // forwarded as plain user metadata (backlog#1783 D2). The SSE-C
        // original-size key is also a transport-table source key, so this
        // doubles as the guard for the is_ssec gate: without SSE-C
        // classification it must be stripped, not remapped.
        let metadata = HashMap::from([
            ("x-user-meta".to_string(), "value".to_string()),
            (INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER.to_string(), "1024".to_string()),
            (SSEC_ORIGINAL_SIZE_HEADER.to_string(), "1024".to_string()),
        ]);
        let object_info = ObjectInfo {
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("build put options");

        assert_eq!(options.user_metadata.get("x-user-meta"), Some(&"value".to_string()));
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER));
        assert!(!options.user_metadata.contains_key(SSEC_ORIGINAL_SIZE_HEADER));
        assert!(
            !options
                .user_metadata
                .keys()
                .any(|key| key.to_ascii_lowercase().starts_with("x-rustfs-replication-")),
            "non-SSE-C objects must never emit SSE replication transport keys"
        );
    }

    #[test]
    fn replication_put_options_strip_bucket_key_intent_and_inherited_marker() {
        use rustfs_utils::http::{AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED, SUFFIX_BUCKET_KEY_INHERITED, insert_str};

        for bucket_key in ["true", "false"] {
            let mut metadata = HashMap::from([
                (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), "key-1".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED.to_string(), bucket_key.to_string()),
                ("x-user-meta".to_string(), "value".to_string()),
            ]);
            insert_str(&mut metadata, SUFFIX_BUCKET_KEY_INHERITED, "true".to_string());
            let object_info = ObjectInfo {
                user_defined: Arc::new(metadata),
                ..Default::default()
            };

            let (options, _) = replication_put_object_options("", &object_info).expect("build put options");
            let wire_headers = options.header();

            assert_eq!(
                options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION).map(String::as_str),
                Some("aws:kms"),
                "managed SSE intent still travels for re-encryption on the target"
            );
            assert_eq!(options.user_metadata.get("x-user-meta").map(String::as_str), Some("value"));
            for key in [
                "x-amz-server-side-encryption-bucket-key-enabled",
                "x-amz-meta-x-amz-server-side-encryption-bucket-key-enabled",
                "x-amz-meta-bucket-key-inherited",
            ] {
                assert!(
                    !options.user_metadata.contains_key(key),
                    "{key} must be stripped from replication metadata (bucket_key={bucket_key})"
                );
                assert!(
                    !wire_headers.contains_key(key),
                    "{key} must not reach the replica wire (bucket_key={bucket_key})"
                );
            }
            assert!(
                !wire_headers.contains_key("x-amz-server-side-encryption-bucket-key-enabled"),
                "the source Bucket Key setting must not travel to the replica (bucket_key={bucket_key})"
            );
            assert!(!options.user_metadata.keys().any(|key| is_internal_key(key)));
        }
    }

    #[test]
    fn replication_put_options_fail_closed_on_sealed_material_without_sse_marker() {
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_KEY_HEADER, MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
        };

        // Sealed material without a recognizable SSE marker (MinIO-written
        // objects, or corrupted metadata) must fail closed instead of
        // replicating ciphertext as a plaintext object.
        for sealed_key in [
            INTERNAL_ENCRYPTION_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER,
        ] {
            let object_info = ObjectInfo {
                user_defined: Arc::new(HashMap::from([(sealed_key.to_string(), "sealed-envelope".to_string())])),
                ..Default::default()
            };

            let err = match replication_put_object_options("", &object_info) {
                Ok(_) => panic!("sealed material without an SSE marker must fail closed ({sealed_key})"),
                Err(err) => err,
            };
            assert!(err.to_string().contains(ERR_REPLICATION_ENCRYPTION_METADATA_UNSUPPORTED));
            assert!(!err.to_string().contains("sealed-envelope"));
        }
    }

    /// Pins the HeadObjectOutput field extraction feeding the crate-owned
    /// evidence judgment (the gate/evidence policy matrix itself is pinned in
    /// `rustfs-replication`'s object tests).
    #[test]
    fn ssec_passthrough_evidence_requires_customer_algorithm_echo() {
        let with_evidence = HeadObjectOutput::builder().sse_customer_algorithm("AES256").build();
        assert!(ssec_passthrough_evidence_present(&with_evidence));

        let empty_algorithm = HeadObjectOutput::builder().sse_customer_algorithm("").build();
        assert!(
            !ssec_passthrough_evidence_present(&empty_algorithm),
            "an empty echo is not evidence of preserved SSE-C material"
        );

        let without_evidence = HeadObjectOutput::builder().e_tag("\"abc\"").content_length(8).build();
        assert!(
            !ssec_passthrough_evidence_present(&without_evidence),
            "a plain HEAD response must classify the target as having dropped the material"
        );
    }

    #[test]
    fn replication_put_options_adds_ssec_checksum_metadata() {
        let metadata = HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]);
        let object_info = ObjectInfo {
            user_defined: Arc::new(metadata),
            checksum: Some(bytes::Bytes::from_static(b"checksum")),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("build put options");

        assert!(get_header_map(&options.user_metadata, SUFFIX_REPLICATION_SSEC_CRC).is_some());
    }

    #[test]
    fn replication_source_encryption_classification_is_explicit_and_fail_closed() {
        assert_eq!(
            classify_replication_source_encryption(&HashMap::new()),
            ReplicationSourceEncryption::Plaintext
        );
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([(
                "x-amz-server-side-encryption".to_string(),
                "AES256".to_string()
            )])),
            ReplicationSourceEncryption::SseS3
        );
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([(
                "x-amz-server-side-encryption".to_string(),
                "AWS:KMS".to_string()
            )])),
            ReplicationSourceEncryption::SseKms
        );
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())])),
            ReplicationSourceEncryption::SseC
        );
        // Real stored SSE-C objects carry the AES256 SSE marker alongside the
        // customer algorithm (encryption_material_to_metadata writes both).
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([
                (SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string()),
                ("x-amz-server-side-encryption".to_string(), "AES256".to_string()),
            ])),
            ReplicationSourceEncryption::SseC
        );
        // SSE-C material mixed with KMS evidence stays unsupported.
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([
                (SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), "key-1".to_string()),
            ])),
            ReplicationSourceEncryption::Unsupported
        );
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([
                (SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string()),
                ("x-amz-server-side-encryption".to_string(), "aws:kms".to_string()),
            ])),
            ReplicationSourceEncryption::Unsupported
        );
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([(
                "x-amz-server-side-encryption".to_string(),
                "unsupported-algorithm".to_string(),
            )])),
            ReplicationSourceEncryption::Unsupported
        );
        assert_eq!(
            classify_replication_source_encryption(&HashMap::from([(
                AMZ_SERVER_SIDE_ENCRYPTION_KMS_CONTEXT.to_string(),
                "opaque-context".to_string(),
            )])),
            ReplicationSourceEncryption::Unsupported
        );
    }

    #[test]
    fn replication_put_options_sends_sse_s3_intent_without_source_material() {
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_ALGORITHM_HEADER, INTERNAL_ENCRYPTION_IV_HEADER, INTERNAL_ENCRYPTION_KEY_HEADER,
            INTERNAL_ENCRYPTION_KEY_ID_HEADER, INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER,
        };

        // The stored shape of a managed SSE-S3 object per
        // encryption_material_to_metadata: SSE marker plus envelope material.
        let object_info = ObjectInfo {
            user_defined: Arc::new(HashMap::from([
                (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string()),
                (INTERNAL_ENCRYPTION_KEY_ID_HEADER.to_string(), "default".to_string()),
                (INTERNAL_ENCRYPTION_KEY_HEADER.to_string(), "sealed-envelope".to_string()),
                (INTERNAL_ENCRYPTION_IV_HEADER.to_string(), "iv".to_string()),
                (INTERNAL_ENCRYPTION_ALGORITHM_HEADER.to_string(), "AES256-GCM".to_string()),
                (INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER.to_string(), "1024".to_string()),
                ("x-user-meta".to_string(), "value".to_string()),
            ])),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("managed SSE-S3 must build put options");

        assert_eq!(options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION), Some(&"AES256".to_string()));
        assert_eq!(options.user_metadata.get("x-user-meta"), Some(&"value".to_string()));
        // No envelope material and no key id may leave the source.
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_KEY_HEADER));
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_KEY_ID_HEADER));
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_IV_HEADER));
        assert!(
            !options.user_metadata.values().any(|value| value.contains("sealed-envelope")),
            "source envelope material must never leave the source site"
        );
    }

    #[test]
    fn replication_put_options_sends_sse_kms_intent_without_source_key_id() {
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_KEY_HEADER, MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER,
        };

        let object_info = ObjectInfo {
            user_defined: Arc::new(HashMap::from([
                (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), "source-key-1".to_string()),
                (INTERNAL_ENCRYPTION_KEY_HEADER.to_string(), "sealed-envelope".to_string()),
                (MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER.to_string(), "ctx".to_string()),
            ])),
            ..Default::default()
        };

        let (options, _) = replication_put_object_options("", &object_info).expect("managed SSE-KMS must build put options");

        // Intent only: the target encrypts with its own default KMS key.
        assert_eq!(options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION), Some(&"aws:kms".to_string()));
        assert!(!options.user_metadata.contains_key(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID));
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_KEY_HEADER));
        assert!(
            !options
                .user_metadata
                .contains_key(MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER)
        );
        assert!(
            !options
                .user_metadata
                .values()
                .any(|value| value.contains("sealed-envelope") || value.contains("source-key-1")),
            "source KMS identifiers and envelopes must never leave the source site"
        );
    }

    #[test]
    fn site_peer_replica_write_names_the_source_kms_key_only() {
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_KEY_HEADER, MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER,
        };

        let object_info = ObjectInfo {
            user_defined: Arc::new(HashMap::from([
                (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), "finance-key".to_string()),
                (INTERNAL_ENCRYPTION_KEY_HEADER.to_string(), "sealed-envelope".to_string()),
                (MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER.to_string(), "ctx".to_string()),
            ])),
            ..Default::default()
        };

        let (mut options, _) = replication_put_object_options("", &object_info).expect("managed SSE-KMS must build put options");
        name_source_kms_key_for_site_peer(&mut options, &object_info);

        assert_eq!(options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION), Some(&"aws:kms".to_string()));
        assert_eq!(
            options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID),
            Some(&"finance-key".to_string())
        );
        // The name is all that travels: no envelope, no encryption context.
        assert!(!options.user_metadata.contains_key(INTERNAL_ENCRYPTION_KEY_HEADER));
        assert!(
            !options
                .user_metadata
                .contains_key(MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER)
        );
        assert!(!options.user_metadata.values().any(|value| value.contains("sealed-envelope")));
    }

    #[test]
    fn site_peer_replica_write_names_no_key_for_other_encryption() {
        use rustfs_utils::http::object_encryption_keys::INTERNAL_ENCRYPTION_KEY_ID_HEADER;

        for (label, user_defined) in [
            ("plaintext", HashMap::from([("x-user-meta".to_string(), "value".to_string())])),
            (
                // SSE-S3 wraps its data key under the site default key; that
                // key is internal and is not a name the peer was asked to use.
                "sse-s3",
                HashMap::from([
                    (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string()),
                    (INTERNAL_ENCRYPTION_KEY_ID_HEADER.to_string(), "site-default".to_string()),
                ]),
            ),
            (
                "sse-kms without a recorded key id",
                HashMap::from([(AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string())]),
            ),
            (
                "sse-kms with a blank key id",
                HashMap::from([
                    (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string()),
                    (AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), "  ".to_string()),
                ]),
            ),
        ] {
            let object_info = ObjectInfo {
                user_defined: Arc::new(user_defined),
                ..Default::default()
            };
            let (mut options, _) = replication_put_object_options("", &object_info).expect("put options must build");
            name_source_kms_key_for_site_peer(&mut options, &object_info);
            assert!(
                !options.user_metadata.contains_key(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID),
                "{label}: no key id may be sent"
            );
        }
    }

    #[test]
    fn replication_put_options_rejects_unknown_encryption_without_echoing_metadata() {
        let secret_like_value = "opaque-context-that-must-not-be-logged";
        let object_info = ObjectInfo {
            user_defined: Arc::new(HashMap::from([
                (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "unsupported-algorithm".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_KMS_CONTEXT.to_string(), secret_like_value.to_string()),
            ])),
            ..Default::default()
        };

        let err = match replication_put_object_options("", &object_info) {
            Ok(_) => panic!("unknown encryption must fail closed"),
            Err(err) => err,
        };
        assert!(err.to_string().contains(ERR_REPLICATION_ENCRYPTION_METADATA_UNSUPPORTED));
        assert!(!err.to_string().contains(secret_like_value));
    }

    // T3 (#1264): the outbound replication path forwards a stored object checksum into
    // user_metadata via decrypt_checksums, which is algorithm-agnostic. This locks that
    // the AWS 2026-04 additional algorithms (XXHash3/64/128, SHA-512, MD5) are forwarded
    // identically to the classic five — i.e. replication treats the new algorithms
    // consistently, with no new-algorithm-specific gap on the outbound side.
    #[test]
    fn replication_put_object_options_forwards_new_algorithm_checksums_like_classic() {
        use rustfs_rio::{Checksum, ChecksumType};

        let payload = b"replication checksum consistency payload";
        let cases = [
            // classic five (baseline)
            ("CRC32", ChecksumType::CRC32),
            ("SHA256", ChecksumType::SHA256),
            // AWS 2026-04 additional algorithms
            ("XXHASH3", ChecksumType::XXHASH3),
            ("XXHASH64", ChecksumType::XXHASH64),
            ("XXHASH128", ChecksumType::XXHASH128),
            ("SHA512", ChecksumType::SHA512),
            ("MD5", ChecksumType::MD5),
        ];

        for (name, ty) in cases {
            let checksum = Checksum::new_from_data(ty, payload).expect("compute checksum");
            let object_info = ObjectInfo {
                checksum: Some(checksum.to_bytes(&[])),
                ..Default::default()
            };

            let (opts, is_multipart) = replication_put_object_options("", &object_info).expect("build replication put options");

            assert!(!is_multipart, "{name}: a single-part checksum record must keep the single-PUT route");
            let header = ty.key().expect("every forwarded algorithm has an x-amz-checksum header");
            assert_eq!(
                opts.user_metadata.get(header),
                Some(&checksum.encoded),
                "replication must forward the {name} checksum as the {header} header"
            );
            assert!(
                !opts.user_metadata.contains_key(name),
                "{name}: the bare algorithm name would leave as x-amz-meta user metadata"
            );
        }
    }

    /// The object-level record of a multipart upload (composite or full-object)
    /// must not become a PutObject checksum header: the replica is rebuilt
    /// through CreateMultipartUpload/UploadPart, and a checksum announced there
    /// that the parts do not carry would be rejected by the target.
    #[test]
    fn replication_put_object_options_keeps_multipart_checksum_records_off_the_wire() {
        let mut composite_type = rustfs_rio::ChecksumType::from_string("crc32");
        composite_type
            .merge(rustfs_rio::ChecksumType::MULTIPART)
            .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);
        let mut combined = Vec::new();
        for part in [b"part-one".as_slice(), b"part-two".as_slice()] {
            let part_checksum =
                rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::from_string("crc32"), part).expect("part checksum");
            combined.extend_from_slice(part_checksum.raw.as_slice());
        }
        let composite = rustfs_rio::Checksum::new_from_data(composite_type, &combined)
            .expect("composite checksum")
            .to_bytes(&combined);

        for (label, checksum, etag) in [
            ("composite", composite, "0123456789abcdef0123456789abcdef-2"),
            (
                "full-object",
                full_object_multipart_checksum_record(),
                "0123456789abcdef0123456789abcdef-3",
            ),
        ] {
            let object_info = ObjectInfo {
                etag: Some(etag.to_string()),
                checksum: Some(checksum),
                ..Default::default()
            };
            let (opts, is_multipart) = replication_put_object_options("", &object_info).expect("build replication put options");
            assert!(is_multipart, "{label}: a multipart object must keep the multipart route");
            assert!(
                opts.user_metadata
                    .keys()
                    .all(|key| !key.starts_with("x-amz-checksum-") && key != "CRC32"),
                "{label}: no object-level checksum may reach the target's CreateMultipartUpload: {:?}",
                opts.user_metadata
            );
        }
    }
}
