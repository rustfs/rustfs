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

use super::{LocalMutationTarget, NodeService};
use crate::storage::directory_publication::DirectoryPublicationSource as _;
use crate::storage::storage_api::ecstore_disk::{
    DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES, DELETE_RECOVERY_MAX_INSPECTION_ENTRIES, MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION,
    MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation, MultipartSourceRequest, MultipartSourceV2Operation,
    MultipartSourceV2Request, MultipartSourceV2Response, POOL_META_NATIVE_CAS_METADATA_SUFFIX,
    PoolMetaNativeRecoveryRequest as NativeRecoveryRequest, QUOTA_MUTATION_FENCE_METADATA_SUFFIX, RUSTFS_META_BUCKET,
    RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET, is_quota_mutation_fence_path, require_source_condition,
    validate_delete_volume, validate_format_control_path,
};
use crate::storage::storage_api::rpc_consumer::node_service::{
    BatchReadVersionReq, BatchReadVersionResp, ConditionalFileUpdate, DeleteOptions, DiskError, DiskInfoOptions,
    FileInfoVersions, GuardedDeleteVersionsPayload, ReadMultipleReq, ReadMultipleResp, ReadOptions, StorageDiskRpcExt as _,
    UpdateMetadataOpts, validate_batch_read_version_item_count,
};
use crate::storage::storage_api::runtime_sources_consumer::runtime_sources;
use crate::storage::storage_api::{
    BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION, DELETE_RECOVERY_PROTOCOL_VERSION, DeleteRecoveryRpcOperation,
    DeleteRecoveryRpcReply, PartTransactionAction, RenameDataResp, SnapshotLeaseToken, hash_canonical_body,
    verify_tonic_canonical_body_digest, verify_tonic_canonical_body_sha256, verify_tonic_mutation_body_digest,
    verify_tonic_mutation_body_sha256,
};
use bytes::Bytes;
use futures_util::{FutureExt as _, StreamExt as _, stream::FuturesUnordered};
use rustfs_filemeta::FileInfo;
use rustfs_io_metrics::internode_metrics::InternodeRpcDurationGuard;
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_MSGPACK_CODEC_JSON, INTERNODE_MSGPACK_CODEC_MSGPACK, INTERNODE_MSGPACK_DIRECTION_REQUEST,
    INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION, INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
    INTERNODE_OPERATION_GRPC_READ_ALL, INTERNODE_OPERATION_GRPC_READ_MULTIPLE, INTERNODE_OPERATION_GRPC_READ_VERSION,
    INTERNODE_OPERATION_GRPC_WRITE_ALL, INTERNODE_STAGE_BATCH_READ_VERSION_DISK_READ,
    INTERNODE_STAGE_BATCH_READ_VERSION_REQUEST_DECODE, INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_JSON_ENCODE,
    INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_MSGPACK_ENCODE, INTERNODE_STAGE_READ_VERSION_DISK_READ,
    INTERNODE_STAGE_READ_VERSION_REQUEST_DECODE, INTERNODE_STAGE_READ_VERSION_RESPONSE_JSON_ENCODE,
    INTERNODE_STAGE_READ_VERSION_RESPONSE_MSGPACK_ENCODE, INTERNODE_TRANSPORT_BACKEND_GRPC, global_internode_metrics,
};
use rustfs_protos::proto_gen::node_service::*;
use serde::de::DeserializeOwned;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};
use tracing::debug;
use uuid::Uuid;

#[cfg(feature = "e2e-test-hooks")]
fn startup_cas_rename_observation(
    target: &LocalMutationTarget,
    request: &RenameDataRequest,
    file_info: &FileInfo,
) -> Option<serde_json::Value> {
    use sha2::{Digest, Sha256};
    if request.dst_volume != ".rustfs.sys" || !matches!(request.dst_path.as_str(), "pool.bin" | "pool.bin.identity") {
        return None;
    }
    let nonce = uuid::Uuid::parse_str(&std::env::var("RUSTFS_E2E_STARTUP_CAS_NONCE").ok()?).ok()?;
    let body = rustfs_protos::canonical_rename_data_request_body(request).ok()?;
    Some(serde_json::json!({
        "kind": "receiver", "nonce": nonce, "pid": std::process::id(),
        "target": match target { LocalMutationTarget::Ready(_) => "ready", LocalMutationTarget::Bootstrap(_) => "bootstrap", LocalMutationTarget::Unbound => "unbound" },
        "disk": request.disk, "src_volume": request.src_volume, "src_path": request.src_path,
        "dst_volume": request.dst_volume, "dst_path": request.dst_path,
        "body_sha256": rustfs_utils::crypto::hex(Sha256::digest(body)),
        "etag": file_info.metadata.get("etag"),
        "mod_time": file_info.mod_time.map(|time| time.unix_timestamp_nanos().to_string()),
    }))
}

impl LocalMutationTarget {
    fn object_requires_incarnation(&self, bucket: &str, object: &str) -> bool {
        match self {
            Self::Ready(store) => store.object_requires_incarnation(bucket, object),
            Self::Bootstrap(_) | Self::Unbound => false,
        }
    }

    async fn write_local_format_control(&self, disk_ref: &str, path: &str, data: Bytes) -> Result<(), DiskError> {
        match self {
            Self::Ready(store) => store.write_local_format_control(disk_ref, path, data).await,
            Self::Bootstrap(target) => target.write_local_format_control(disk_ref, path, data).await,
            Self::Unbound => Err(DiskError::DiskNotFound),
        }
    }

    async fn recover_local_multipart_source(
        &self,
        disk_ref: &str,
        source: MultipartSourceRequest,
    ) -> Result<crate::storage::storage_api::ecstore_disk::MultipartSourceResponse, DiskError> {
        match self {
            Self::Ready(store) => store.recover_local_multipart_source(disk_ref, source).await,
            Self::Bootstrap(_) | Self::Unbound => Err(DiskError::DiskNotFound),
        }
    }

    async fn recover_local_multipart_source_v2(
        &self,
        disk_ref: &str,
        source: MultipartSourceV2Request,
    ) -> Result<MultipartSourceV2Response, DiskError> {
        match self {
            Self::Ready(store) => store.recover_local_multipart_source_v2(disk_ref, source).await,
            Self::Bootstrap(_) | Self::Unbound => Err(DiskError::DiskNotFound),
        }
    }

    async fn rename_local_data(
        &self,
        disk_ref: &str,
        source: (&str, &str),
        fi: &FileInfo,
        destination: (&str, &str),
        scanner_token: Option<Uuid>,
        bucket_incarnation: Option<Uuid>,
    ) -> Result<RenameDataResp, DiskError> {
        let _permit = if destination.0 == RUSTFS_META_BUCKET && destination.1.starts_with("__rustfs_dir_internal__/") {
            let Self::Ready(store) = self else { return Err(DiskError::DiskNotFound) };
            Some(
                store
                    .remote_segment_permit(destination.1, fi.is_healing())
                    .await
                    .ok_or_else(|| DiskError::other("Directory publication has no live reservation"))?,
            )
        } else {
            None
        };
        match self {
            Self::Ready(store) => {
                if let Some(expected) = bucket_incarnation {
                    return store
                        .rename_local_data_at_incarnation(disk_ref, source, fi, destination, expected)
                        .await;
                }
                store
                    .rename_local_data(disk_ref, source, fi, destination, scanner_token)
                    .await
            }
            Self::Bootstrap(target) => {
                if bucket_incarnation.is_some() {
                    return Err(DiskError::other("incarnation-bound rename requires a ready storage instance"));
                }
                target
                    .rename_local_data(disk_ref, source, fi, destination, scanner_token)
                    .await
            }
            Self::Unbound => Err(DiskError::other("target disk instance is unavailable")),
        }
    }

    async fn undo_local_write(
        &self,
        disk_ref: &str,
        volume: &str,
        path: &str,
        fi: FileInfo,
        opts: DeleteOptions,
    ) -> Result<(), DiskError> {
        match self {
            Self::Ready(store) => store.undo_local_write(disk_ref, volume, path, fi, opts).await,
            Self::Bootstrap(target) => target.undo_local_write(disk_ref, volume, path, fi, opts).await,
            Self::Unbound => Err(DiskError::other("target disk instance is unavailable")),
        }
    }
}

/// Initial capacity hint (bytes) for typical small msgpack requests and responses.
const MSGPACK_ENCODE_CAPACITY_HINT: usize = 512;
const FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT: usize = 1024;
const SNAPSHOT_LEASE_PROTOCOL_VERSION: u32 = 1;

fn rejects_legacy_delete_transaction(volume: &str, opts: &DeleteOptions) -> bool {
    !(volume == ".rustfs.sys"
        || volume.starts_with(".rustfs.sys/")
        || volume == ".minio.sys"
        || volume.starts_with(".minio.sys/"))
        && opts.old_data_dir.is_some()
        && !opts.recoverable_delete
        && !opts.undo_write
}

fn snapshot_lease_response(result: Result<SnapshotLeaseToken, DiskError>) -> Response<SnapshotLeaseResponse> {
    match result {
        Ok(token) => Response::new(SnapshotLeaseResponse {
            success: true,
            token: token.as_bytes().to_vec().into(),
            protocol_version: SNAPSHOT_LEASE_PROTOCOL_VERSION,
            error: None,
        }),
        Err(err) => Response::new(SnapshotLeaseResponse {
            success: false,
            token: Bytes::new(),
            protocol_version: SNAPSHOT_LEASE_PROTOCOL_VERSION,
            error: Some(err.into()),
        }),
    }
}

struct DecodedRpcPayload<T> {
    value: T,
    from_msgpack: bool,
}

fn decode_msgpack_or_json<T: DeserializeOwned>(
    binary: &[u8],
    json: &str,
    value_name: &'static str,
) -> std::result::Result<T, DiskError> {
    Ok(decode_msgpack_or_json_with_source(binary, json, value_name)?.value)
}

fn decode_msgpack_or_json_with_source<T: DeserializeOwned>(
    binary: &[u8],
    json: &str,
    value_name: &'static str,
) -> std::result::Result<DecodedRpcPayload<T>, DiskError> {
    if !binary.is_empty() {
        let mut deserializer = rmp_serde::Deserializer::new(Cursor::new(binary));
        return match T::deserialize(&mut deserializer) {
            Ok(value) => {
                global_internode_metrics().record_msgpack_json_decode(
                    INTERNODE_MSGPACK_DIRECTION_REQUEST,
                    value_name,
                    INTERNODE_MSGPACK_CODEC_MSGPACK,
                );
                Ok(DecodedRpcPayload {
                    value,
                    from_msgpack: true,
                })
            }
            Err(err) => {
                global_internode_metrics().record_msgpack_json_decode_error(
                    INTERNODE_MSGPACK_DIRECTION_REQUEST,
                    value_name,
                    INTERNODE_MSGPACK_CODEC_MSGPACK,
                );
                Err(DiskError::other(format!("decode {value_name} msgpack failed: {err}")))
            }
        };
    }

    // The msgpack payload was absent, so fall back to the JSON compatibility field. This branch
    // must read zero across a release window before the redundant JSON fields can be dropped (P2).
    global_internode_metrics().record_msgpack_json_fallback(INTERNODE_MSGPACK_DIRECTION_REQUEST, value_name);
    match serde_json::from_str(json) {
        Ok(value) => {
            global_internode_metrics().record_msgpack_json_decode(
                INTERNODE_MSGPACK_DIRECTION_REQUEST,
                value_name,
                INTERNODE_MSGPACK_CODEC_JSON,
            );
            Ok(DecodedRpcPayload {
                value,
                from_msgpack: false,
            })
        }
        Err(err) => {
            global_internode_metrics().record_msgpack_json_decode_error(
                INTERNODE_MSGPACK_DIRECTION_REQUEST,
                value_name,
                INTERNODE_MSGPACK_CODEC_JSON,
            );
            Err(DiskError::other(format!("decode {value_name} failed: {err}")))
        }
    }
}

fn decode_delete_versions_request_versions(
    request: &DeleteVersionsRequest,
) -> std::result::Result<Vec<FileInfoVersions>, DiskError> {
    if request.versions_bin.is_empty() {
        let mut versions = Vec::with_capacity(request.versions.len());
        for version in &request.versions {
            versions.push(decode_msgpack_or_json(&[], version, "FileInfoVersions")?);
        }
        return Ok(versions);
    }

    // The binary list owns both the batch length and its entries. A legacy
    // JSON list may be absent or stale, so it cannot repair a malformed item.
    let mut versions = Vec::with_capacity(request.versions_bin.len());
    for version in &request.versions_bin {
        if version.is_empty() {
            global_internode_metrics().record_msgpack_json_decode_error(
                INTERNODE_MSGPACK_DIRECTION_REQUEST,
                "FileInfoVersions",
                INTERNODE_MSGPACK_CODEC_MSGPACK,
            );
            return Err(DiskError::other("empty FileInfoVersions msgpack item"));
        }
        versions.push(decode_msgpack_or_json(version, "", "FileInfoVersions")?);
    }
    Ok(versions)
}

fn encode_msgpack_with_capacity<T: serde::Serialize>(
    value: &T,
    value_name: &str,
    capacity: usize,
) -> std::result::Result<Vec<u8>, DiskError> {
    let mut serializer = rmp_serde::Serializer::new(Vec::with_capacity(capacity));
    value
        .serialize(&mut serializer)
        .map_err(|err| DiskError::other(format!("encode {value_name} msgpack failed: {err}")))?;
    Ok(serializer.into_inner())
}

fn encode_msgpack<T: serde::Serialize>(value: &T, value_name: &str) -> std::result::Result<Vec<u8>, DiskError> {
    encode_msgpack_with_capacity(value, value_name, MSGPACK_ENCODE_CAPACITY_HINT)
}

fn encode_file_info_msgpack(value: &FileInfo) -> std::result::Result<Vec<u8>, DiskError> {
    encode_msgpack_with_capacity(value, "FileInfo", FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT)
}

fn encode_read_version_file_info(request: &ReadVersionRequest, value: &FileInfo) -> std::result::Result<Vec<u8>, DiskError> {
    if request.volume == RUSTFS_META_BUCKET
        && request.path == "s3express/state.json"
        && let Some(shard) = &value.data
    {
        // The local disk has already materialized these bytes. Never size
        // a response from the logical object length or request metadata.
        let capacity = FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT.saturating_add(shard.len());
        return encode_msgpack_with_capacity(value, "FileInfo", capacity);
    }
    encode_file_info_msgpack(value)
}

fn encode_delete_versions_errors(disk_errors: Vec<Option<DiskError>>) -> (Vec<String>, Vec<Error>) {
    let mut errors = Vec::with_capacity(disk_errors.len());
    let mut item_errors = Vec::with_capacity(disk_errors.len());
    for error in disk_errors {
        match error {
            Some(error) => {
                let code = match &error {
                    DiskError::Io(source) if source.kind() == std::io::ErrorKind::NotFound => DiskError::FileNotFound.to_u32(),
                    _ => error.peer_wire_code(),
                };
                let error_info = error.to_string();
                errors.push(error_info.clone());
                item_errors.push(Error { code, error_info });
            }
            None => {
                errors.push(String::new());
                item_errors.push(Error::default());
            }
        }
    }
    (errors, item_errors)
}

fn encode_msgpack_named<T: serde::Serialize>(value: &T, value_name: &str) -> std::result::Result<Vec<u8>, DiskError> {
    let mut serializer = rmp_serde::Serializer::new(Vec::with_capacity(MSGPACK_ENCODE_CAPACITY_HINT)).with_struct_map();
    value
        .serialize(&mut serializer)
        .map_err(|err| DiskError::other(format!("encode {value_name} named msgpack failed: {err}")))?;
    Ok(serializer.into_inner())
}

/// Enforce the signature-bound canonical body digest on a mutating disk RPC (backlog#1327).
///
/// Digest-bearing requests are verified against the canonical bytes rebuilt from the received
/// wire fields — which cover both the msgpack `_bin` payloads and their JSON compatibility
/// copies, so tampering with either encoding (or stripping `_bin` to force the JSON fallback
/// decode) is rejected. Digestless requests fall back per
/// `RUSTFS_INTERNODE_RPC_BODY_DIGEST_STRICT` (default: accept + convergence counter).
fn verify_disk_mutation_digest<T>(
    request: &Request<T>,
    canonical_body: std::result::Result<Vec<u8>, std::num::TryFromIntError>,
    op: &'static str,
) -> std::result::Result<(), Status> {
    let canonical_body =
        canonical_body.map_err(|_| Status::invalid_argument(format!("{op} request length cannot be represented")))?;
    verify_tonic_mutation_body_digest(request, &canonical_body)
        .map_err(|err| Status::permission_denied(format!("{op} authentication failed: {err}")))
}

fn verify_disk_mutation_sha256<T>(
    request: &Request<T>,
    sha256: std::result::Result<[u8; 32], std::num::TryFromIntError>,
    op: &'static str,
) -> std::result::Result<(), Status> {
    let sha256 = sha256.map_err(|_| Status::invalid_argument(format!("{op} request length cannot be represented")))?;
    verify_tonic_mutation_body_sha256(request, sha256)
        .map_err(|err| Status::permission_denied(format!("{op} authentication failed: {err}")))
}

fn verify_quota_mutation_digest<T>(
    request: &Request<T>,
    canonical_body: std::result::Result<Vec<u8>, std::num::TryFromIntError>,
) -> Result<String, Status> {
    let values = request.metadata().get_all(rustfs_protos::QUOTA_MUTATION_TOPOLOGY_HEADER);
    let mut values = values.iter();
    let topology = values
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|value| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
        .ok_or_else(|| Status::permission_denied("quota mutation requires a valid topology header"))?;
    if values.next().is_some() {
        return Err(Status::permission_denied("quota mutation requires exactly one topology header"));
    }
    let body = canonical_body.map_err(|_| Status::invalid_argument("quota mutation request length cannot be represented"))?;
    let body = rustfs_protos::canonical_quota_mutation_request_body(topology, &body)
        .map_err(|_| Status::invalid_argument("quota mutation envelope length cannot be represented"))?;
    verify_tonic_canonical_body_digest(request, &body)
        .map_err(|_| Status::permission_denied("quota mutation requires topology-bound v2 authentication"))?;
    Ok(topology.to_owned())
}

/// JSON compatibility string for a dual-encoded response field. Returns an empty string when
/// msgpack-only mode and its explicit fleet confirmation guard are both enabled, or when
/// request-local `_bin` payloads prove the caller can consume the paired response `_bin` field,
/// while legacy JSON-only callers still need the compatibility response string during rollout.
/// The paired `_bin` field is always sent.
fn compat_response_json<T: serde::Serialize>(
    value: &T,
    request_had_msgpack_payload: bool,
) -> std::result::Result<String, serde_json::Error> {
    if request_had_msgpack_payload || rustfs_protos::internode_rpc_msgpack_only() {
        return Ok(String::new());
    }
    serde_json::to_string(value)
}

fn encode_read_multiple_response_payloads(
    read_multiple_resps: &[ReadMultipleResp],
) -> std::result::Result<(Vec<String>, Vec<Bytes>), DiskError> {
    let mut read_multiple_resps_json = Vec::with_capacity(read_multiple_resps.len());
    let mut read_multiple_resps_bin = Vec::with_capacity(read_multiple_resps.len());

    for read_multiple_resp in read_multiple_resps {
        read_multiple_resps_json.push(
            compat_response_json(read_multiple_resp, false)
                .map_err(|err| DiskError::other(format!("encode ReadMultipleResp json failed: {err}")))?,
        );
        read_multiple_resps_bin.push(Bytes::from(encode_msgpack(read_multiple_resp, "ReadMultipleResp")?));
    }

    Ok((read_multiple_resps_json, read_multiple_resps_bin))
}

fn internode_stage_timer(attribution_enabled: bool) -> Option<Instant> {
    attribution_enabled.then(Instant::now)
}

fn record_read_version_stage(stage: &'static str, started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        global_internode_metrics().record_stage_duration_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_READ_VERSION,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
            stage,
            started_at.elapsed(),
        );
    }
}

fn record_batch_read_version_stage(stage: &'static str, started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        global_internode_metrics().record_stage_duration_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
            stage,
            started_at.elapsed(),
        );
    }
}

fn encode_batch_read_version_response_payloads(
    batch_read_version_resps: &[BatchReadVersionResp],
    request_decoded_from_msgpack: bool,
) -> std::result::Result<(Vec<String>, Vec<Bytes>), DiskError> {
    let attribution_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
    let mut batch_read_version_resps_json = Vec::with_capacity(batch_read_version_resps.len());
    let json_encode_started = internode_stage_timer(attribution_enabled);
    for batch_read_version_resp in batch_read_version_resps {
        batch_read_version_resps_json.push(
            compat_response_json(batch_read_version_resp, request_decoded_from_msgpack)
                .map_err(|err| DiskError::other(format!("encode BatchReadVersionResp json failed: {err}")))?,
        );
    }
    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_JSON_ENCODE, json_encode_started);

    let mut batch_read_version_resps_bin = Vec::with_capacity(batch_read_version_resps.len());
    let msgpack_encode_started = internode_stage_timer(attribution_enabled);
    for batch_read_version_resp in batch_read_version_resps {
        batch_read_version_resps_bin.push(Bytes::from(encode_msgpack_with_capacity(
            batch_read_version_resp,
            "BatchReadVersionResp",
            FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT,
        )?));
    }
    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_MSGPACK_ENCODE, msgpack_encode_started);

    Ok((batch_read_version_resps_json, batch_read_version_resps_bin))
}

fn decode_rename_data_request_file_info(
    binary: &[u8],
    json: &str,
) -> std::result::Result<DecodedRpcPayload<FileInfo>, DiskError> {
    decode_msgpack_or_json_with_source(binary, json, "FileInfo")
}

fn decode_multipart_rename_request_file_info(binary: &[u8]) -> Result<DecodedRpcPayload<FileInfo>, DiskError> {
    let decoded = (|| -> Result<FileInfo, DiskError> {
        if binary.is_empty() || binary.len() > rustfs_protos::DEFAULT_GRPC_SERVER_MESSAGE_LEN {
            return Err(DiskError::FileCorrupt);
        }
        let mut cursor = Cursor::new(binary);
        let value = rmp_serde::from_read(&mut cursor).map_err(|_| DiskError::FileCorrupt)?;
        if cursor.position() != u64::try_from(binary.len()).map_err(DiskError::other)? {
            return Err(DiskError::FileCorrupt);
        }
        Ok(value)
    })();
    match decoded {
        Ok(value) => {
            global_internode_metrics().record_msgpack_json_decode(
                INTERNODE_MSGPACK_DIRECTION_REQUEST,
                "FileInfo",
                INTERNODE_MSGPACK_CODEC_MSGPACK,
            );
            Ok(DecodedRpcPayload {
                value,
                from_msgpack: true,
            })
        }
        Err(error) => {
            global_internode_metrics().record_msgpack_json_decode_error(
                INTERNODE_MSGPACK_DIRECTION_REQUEST,
                "FileInfo",
                INTERNODE_MSGPACK_CODEC_MSGPACK,
            );
            Err(error)
        }
    }
}

fn directory_batch_can_share(source: &str, volume: &str, path: &str, items: &[(u32, String, FileInfo)]) -> bool {
    volume == RUSTFS_META_BUCKET
        && source == RUSTFS_META_TMP_BUCKET
        && path.starts_with("__rustfs_dir_internal__/")
        && (2..=16).contains(&items.len())
        && items.iter().all(|(_, _, info)| !info.is_healing() && !info.deleted)
}

fn decode_batch_rename_file_info(binary: &[u8]) -> Result<FileInfo, DiskError> {
    if binary.is_empty() || binary.len() > rustfs_protos::DEFAULT_GRPC_SERVER_MESSAGE_LEN {
        return Err(DiskError::FileCorrupt);
    }
    let mut cursor = Cursor::new(binary);
    let value = rmp_serde::from_read(&mut cursor).map_err(|_| DiskError::FileCorrupt)?;
    if cursor.position() != u64::try_from(binary.len()).map_err(DiskError::other)? {
        return Err(DiskError::FileCorrupt);
    }
    Ok(value)
}

fn encode_rename_data_response_payloads(
    rename_data_resp: &RenameDataResp,
    request_decoded_from_msgpack: bool,
) -> std::result::Result<(String, Vec<u8>), DiskError> {
    let rename_data_resp_json = compat_response_json(rename_data_resp, request_decoded_from_msgpack)
        .map_err(|err| DiskError::other(format!("encode RenameDataResp json failed: {err}")))?;
    let rename_data_resp_bin = encode_msgpack_named(rename_data_resp, "RenameDataResp")?;
    Ok((rename_data_resp_json, rename_data_resp_bin))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DeleteVersionRpc {
    Ordinary,
    RetiredMarker,
    PoolUndo,
    FailedOverwrite,
}

impl NodeService {
    pub(super) fn quota_store_for_topology<'a>(
        &self,
        target: &'a LocalMutationTarget,
        coordinator_topology: &str,
    ) -> Result<&'a Arc<super::ECStore>, Status> {
        let LocalMutationTarget::Ready(store) = target else {
            return Err(Status::failed_precondition("quota mutation requires a ready storage instance"));
        };
        let mut cache = self
            .quota_topology_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let identity = Arc::downgrade(store);
        if !cache.as_ref().is_some_and(|entry| entry.store.ptr_eq(&identity)) {
            // Instance endpoints are immutable once initialized. Keep one weak
            // identity so a replacement instance cannot inherit this layout,
            // even when its deployment or disk UUIDs are unchanged.
            let endpoints = store
                .instance_endpoints()
                .ok_or_else(|| Status::failed_precondition("quota mutation target topology is unavailable"))?;
            let fingerprint = super::heal::heal_topology_fingerprint(&endpoints)
                .map_err(|_| Status::failed_precondition("quota mutation target topology is invalid"))?;
            #[cfg(test)]
            self.quota_topology_computations
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            *cache = Some(super::QuotaTopologyCacheEntry {
                store: identity,
                fingerprint,
            });
        }
        if cache.as_ref().is_none_or(|entry| entry.fingerprint != coordinator_topology) {
            return Err(Status::failed_precondition(
                "quota mutation coordinator topology does not match the target",
            ));
        }
        Ok(store)
    }

    pub(super) async fn handle_acquire_snapshot_lease(
        &self,
        request: Request<SnapshotLeaseRequest>,
        quota_fence: bool,
    ) -> Result<Response<SnapshotLeaseResponse>, Status> {
        let body = rustfs_protos::canonical_snapshot_lease_request_body(request.get_ref());
        let quota_store = if quota_fence {
            let topology = verify_quota_mutation_digest(&request, body)?;
            if request.get_ref().volume != RUSTFS_META_BUCKET || !is_quota_mutation_fence_path(&request.get_ref().path) {
                return Err(Status::invalid_argument("quota fence requires its internal mutation fence path"));
            }
            Some(Arc::clone(self.quota_store_for_topology(&self.local_mutation_target(), &topology)?))
        } else {
            verify_disk_mutation_digest(&request, body, "acquire_snapshot_lease")?;
            None
        };
        let request = request.into_inner();
        let disk = match quota_store {
            Some(store) => store.quota_mutation_fence_disk(&request.disk).await,
            None => self
                .find_disk(&request.disk)
                .await?
                .ok_or_else(|| DiskError::other("cannot find disk")),
        };
        let result = match disk {
            Ok(disk) => disk.acquire_snapshot_lease(&request.volume, &request.path).await,
            Err(err) => Err(err),
        };
        Ok(snapshot_lease_response(result))
    }

    pub(super) async fn handle_renew_snapshot_lease(
        &self,
        request: Request<SnapshotLeaseRenewRequest>,
    ) -> Result<Response<SnapshotLeaseResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_snapshot_lease_renew_request_body(request.get_ref()),
            "renew_snapshot_lease",
        )?;
        let request = request.into_inner();
        let token =
            SnapshotLeaseToken::from_slice(&request.token).map_err(|_| Status::invalid_argument("invalid lease token"))?;
        let result = match self.find_disk(&request.disk).await? {
            Some(disk) => disk.renew_snapshot_lease(&request.volume, &request.path, token).await,
            None => Err(DiskError::other("cannot find disk")),
        };
        Ok(snapshot_lease_response(result))
    }

    pub(super) async fn handle_release_snapshot_lease(
        &self,
        request: Request<SnapshotLeaseReleaseRequest>,
        quota_fence: bool,
    ) -> Result<Response<SnapshotLeaseMutationResponse>, Status> {
        let body = rustfs_protos::canonical_snapshot_lease_release_request_body(request.get_ref());
        let quota_store = if quota_fence {
            let topology = verify_quota_mutation_digest(&request, body)?;
            if request.get_ref().volume != RUSTFS_META_BUCKET || !is_quota_mutation_fence_path(&request.get_ref().path) {
                return Err(Status::invalid_argument("quota fence requires its internal mutation fence path"));
            }
            Some(Arc::clone(self.quota_store_for_topology(&self.local_mutation_target(), &topology)?))
        } else {
            verify_disk_mutation_digest(&request, body, "release_snapshot_lease")?;
            None
        };
        let request = request.into_inner();
        let token = if request.token.as_ref() == SnapshotLeaseToken::revoke_all().as_bytes() {
            SnapshotLeaseToken::revoke_all()
        } else {
            SnapshotLeaseToken::from_slice(&request.token).map_err(|_| Status::invalid_argument("invalid lease token"))?
        };
        let disk = match quota_store {
            Some(store) => store.quota_mutation_fence_disk(&request.disk).await,
            None => self
                .find_disk(&request.disk)
                .await?
                .ok_or_else(|| DiskError::other("cannot find disk")),
        };
        let result = match disk {
            Ok(disk) => disk.release_snapshot_lease(&request.volume, &request.path, token).await,
            Err(err) => Err(err),
        };
        match result {
            Ok(()) => Ok(Response::new(SnapshotLeaseMutationResponse {
                success: true,
                error: None,
            })),
            Err(err) => Ok(Response::new(SnapshotLeaseMutationResponse {
                success: false,
                error: Some(err.into()),
            })),
        }
    }

    pub(super) async fn handle_disk_info(&self, request: Request<DiskInfoRequest>) -> Result<Response<DiskInfoResponse>, Status> {
        use crate::storage::storage_api::ecstore_disk::{
            MULTIPART_INDEX_RPC_MAX_BYTES, MULTIPART_INDEX_RPC_MAX_REQUEST_BYTES, MultipartIndexRpcReply,
            MultipartIndexRpcRequest,
        };
        // Keep ordinary DiskInfo unchanged. Only the explicit additive operation
        // opts into a fresh, signed candidate page; it never uses the info cache.
        let is_index_request = serde_json::from_str::<serde_json::Value>(&request.get_ref().opts)
            .is_ok_and(|value| value.get("multipart_index").is_some());
        if is_index_request {
            if request.get_ref().opts.len() > MULTIPART_INDEX_RPC_MAX_REQUEST_BYTES {
                return Err(Status::resource_exhausted("multipart index options limit"));
            }
            // Decode the original bytes so duplicate fields also fail strict
            // deserialization instead of being collapsed by a JSON value map.
            let index_request: MultipartIndexRpcRequest = serde_json::from_str(&request.get_ref().opts)
                .map_err(|_| Status::invalid_argument("invalid multipart index request"))?;
            let canonical = index_request
                .canonical_request(&request.get_ref().disk)
                .map_err(|_| Status::invalid_argument("invalid multipart index request"))?;
            verify_tonic_canonical_body_digest(&request, &canonical)
                .map_err(|_| Status::unauthenticated("multipart index request authentication failed"))?;
            let target = &request.get_ref().disk;
            let Some(disk) = self.find_disk(target).await? else {
                return Err(Status::not_found("multipart index disk unavailable"));
            };
            let query = &index_request.multipart_index;
            let page = match disk.list_multipart_index_roots(&query.bucket, query.marker.as_deref()).await {
                Ok(page) => page,
                Err(error) => {
                    return Ok(Response::new(DiskInfoResponse {
                        success: false,
                        disk_info: String::new(),
                        error: Some(error.into()),
                    }));
                }
            };
            let body = index_request
                .canonical_response(target, &page)
                .map_err(|_| Status::internal("index response encoding failed"))?;
            let proof = crate::storage::storage_api::sign_tonic_rpc_response_proof(&body)
                .map_err(|_| Status::internal("index response authentication unavailable"))?;
            let reply = MultipartIndexRpcReply {
                operation: query.operation.clone(),
                version: query.version,
                challenge: query.challenge,
                page,
                proof,
            };
            let encoded = serde_json::to_string(&reply).map_err(|_| Status::internal("index response encoding failed"))?;
            if encoded.len() > MULTIPART_INDEX_RPC_MAX_BYTES {
                return Err(Status::resource_exhausted("multipart index response limit"));
            }
            return Ok(Response::new(DiskInfoResponse {
                success: true,
                disk_info: encoded,
                error: None,
            }));
        }
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let opts = match serde_json::from_str::<DiskInfoOptions>(&request.opts) {
                Ok(opts) => opts,
                Err(err) => {
                    return Ok(Response::new(DiskInfoResponse {
                        success: false,
                        disk_info: "".to_string(),
                        error: Some(DiskError::other(format!("decode DiskInfoOptions failed: {err}")).into()),
                    }));
                }
            };
            match disk.disk_info(&opts).await {
                Ok(disk_info) => match serde_json::to_string(&disk_info) {
                    Ok(disk_info) => Ok(Response::new(DiskInfoResponse {
                        success: true,
                        disk_info,
                        error: None,
                    })),
                    Err(err) => Ok(Response::new(DiskInfoResponse {
                        success: false,
                        disk_info: "".to_string(),
                        error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                    })),
                },
                Err(err) => Ok(Response::new(DiskInfoResponse {
                    success: false,
                    disk_info: "".to_string(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(DiskInfoResponse {
                success: false,
                disk_info: "".to_string(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_delete_volume(
        &self,
        request: Request<DeleteVolumeRequest>,
    ) -> Result<Response<DeleteVolumeResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_delete_volume_request_body(request.get_ref()),
            "delete_volume",
        )?;
        let request = request.into_inner();
        if let Err(err) = validate_delete_volume(&request.volume, false) {
            return Ok(Response::new(DeleteVolumeResponse {
                success: false,
                error: Some(err.into()),
            }));
        }
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.delete_volume(&request.volume, request.force).await {
                Ok(_) => Ok(Response::new(DeleteVolumeResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(DeleteVolumeResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(DeleteVolumeResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_read_multiple(
        &self,
        request: Request<ReadMultipleRequest>,
    ) -> Result<Response<ReadMultipleResponse>, Status> {
        let _duration = InternodeRpcDurationGuard::handler(INTERNODE_OPERATION_GRPC_READ_MULTIPLE);
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let read_multiple_req = match decode_msgpack_or_json::<ReadMultipleReq>(
                &request.read_multiple_req_bin,
                &request.read_multiple_req,
                "ReadMultipleReq",
            ) {
                Ok(read_multiple_req) => read_multiple_req,
                Err(err) => {
                    return Ok(Response::new(ReadMultipleResponse {
                        success: false,
                        read_multiple_resps: Vec::new(),
                        read_multiple_resps_bin: Vec::new(),
                        error: Some(DiskError::other(format!("decode ReadMultipleReq failed: {err}")).into()),
                    }));
                }
            };
            match disk.read_multiple(read_multiple_req).await {
                Ok(read_multiple_resps) => {
                    let (read_multiple_resps, read_multiple_resps_bin) =
                        match encode_read_multiple_response_payloads(&read_multiple_resps) {
                            Ok(payloads) => payloads,
                            Err(err) => {
                                return Ok(Response::new(ReadMultipleResponse {
                                    success: false,
                                    read_multiple_resps: Vec::new(),
                                    read_multiple_resps_bin: Vec::new(),
                                    error: Some(err.into()),
                                }));
                            }
                        };

                    Ok(Response::new(ReadMultipleResponse {
                        success: true,
                        read_multiple_resps,
                        read_multiple_resps_bin,
                        error: None,
                    }))
                }
                Err(err) => Ok(Response::new(ReadMultipleResponse {
                    success: false,
                    read_multiple_resps: Vec::new(),
                    read_multiple_resps_bin: Vec::new(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(ReadMultipleResponse {
                success: false,
                read_multiple_resps: Vec::new(),
                read_multiple_resps_bin: Vec::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_batch_read_version(
        &self,
        request: Request<BatchReadVersionRequest>,
    ) -> Result<Response<BatchReadVersionResponse>, Status> {
        let _duration = InternodeRpcDurationGuard::handler(INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION);
        let attribution_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let request = request.into_inner();
        if attribution_enabled {
            let metrics = global_internode_metrics();
            metrics.record_incoming_request_for_operation_and_backend(
                INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION,
                INTERNODE_TRANSPORT_BACKEND_GRPC,
            );
            metrics.record_recv_bytes_for_operation_and_backend(
                INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION,
                INTERNODE_TRANSPORT_BACKEND_GRPC,
                request
                    .disk
                    .len()
                    .saturating_add(request.batch_read_version_req.len())
                    .saturating_add(request.batch_read_version_req_bin.len()),
            );
        }
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let decode_started = internode_stage_timer(attribution_enabled);
            let decoded_batch_read_version_req: DecodedRpcPayload<BatchReadVersionReq> = match decode_msgpack_or_json_with_source(
                &request.batch_read_version_req_bin,
                &request.batch_read_version_req,
                "BatchReadVersionReq",
            ) {
                Ok(batch_read_version_req) => {
                    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_REQUEST_DECODE, decode_started);
                    batch_read_version_req
                }
                Err(err) => {
                    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_REQUEST_DECODE, decode_started);
                    return Ok(Response::new(BatchReadVersionResponse {
                        success: false,
                        batch_read_version_resps: Vec::new(),
                        batch_read_version_resps_bin: Vec::new(),
                        error: Some(DiskError::other(format!("decode BatchReadVersionReq failed: {err}")).into()),
                    }));
                }
            };
            let request_decoded_from_msgpack = decoded_batch_read_version_req.from_msgpack;
            let batch_read_version_req = decoded_batch_read_version_req.value;

            if let Err(err) = validate_batch_read_version_item_count(batch_read_version_req.items.len()) {
                return Ok(Response::new(BatchReadVersionResponse {
                    success: false,
                    batch_read_version_resps: Vec::new(),
                    batch_read_version_resps_bin: Vec::new(),
                    error: Some(err.into()),
                }));
            }

            let disk_read_started = internode_stage_timer(attribution_enabled);
            match disk.batch_read_version(batch_read_version_req).await {
                Ok(batch_read_version_resps) => {
                    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_DISK_READ, disk_read_started);
                    let (batch_read_version_resps, batch_read_version_resps_bin) =
                        match encode_batch_read_version_response_payloads(&batch_read_version_resps, request_decoded_from_msgpack)
                        {
                            Ok(payloads) => payloads,
                            Err(err) => {
                                return Ok(Response::new(BatchReadVersionResponse {
                                    success: false,
                                    batch_read_version_resps: Vec::new(),
                                    batch_read_version_resps_bin: Vec::new(),
                                    error: Some(err.into()),
                                }));
                            }
                        };

                    Ok(Response::new(BatchReadVersionResponse {
                        success: true,
                        batch_read_version_resps,
                        batch_read_version_resps_bin,
                        error: None,
                    }))
                }
                Err(err) => {
                    record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_DISK_READ, disk_read_started);
                    Ok(Response::new(BatchReadVersionResponse {
                        success: false,
                        batch_read_version_resps: Vec::new(),
                        batch_read_version_resps_bin: Vec::new(),
                        error: Some(err.into()),
                    }))
                }
            }
        } else {
            Ok(Response::new(BatchReadVersionResponse {
                success: false,
                batch_read_version_resps: Vec::new(),
                batch_read_version_resps_bin: Vec::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_guarded_delete_versions(
        &self,
        request: Request<GuardedDeleteVersionsRequest>,
    ) -> Result<Response<DeleteVersionsResponse>, Status> {
        if request.get_ref().payload.len() > rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES {
            return Err(Status::resource_exhausted("guarded delete payload exceeds limit"));
        }
        let body = rustfs_protos::canonical_guarded_delete_versions_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("invalid guarded delete body length"))?;
        verify_tonic_canonical_body_digest(&request, &body)
            .map_err(|_| Status::permission_denied("guarded delete requires body-bound v2 authentication"))?;
        let request = request.into_inner();
        let disk = self
            .find_disk(&request.disk)
            .await?
            .ok_or_else(|| Status::not_found("cannot find disk"))?;
        if request.probe_only {
            if !request.payload.is_empty() || !request.volume.is_empty() {
                return Err(Status::invalid_argument("guarded capability probe must have no mutation payload"));
            }
            if let Err(error) = disk.supports_guarded_delete_versions().await {
                return Ok(Response::new(DeleteVersionsResponse {
                    success: false,
                    errors: Vec::new(),
                    error: Some(error.into()),
                    item_errors: Vec::new(),
                }));
            }
            return Ok(Response::new(DeleteVersionsResponse {
                success: true,
                errors: Vec::new(),
                error: None,
                item_errors: Vec::new(),
            }));
        }
        let payload: GuardedDeleteVersionsPayload = rustfs_protos::decode_delete_recovery_payload(&request.payload)
            .map_err(|_| Status::invalid_argument("invalid guarded delete payload"))?;
        payload
            .validate()
            .map_err(|_| Status::invalid_argument("invalid guarded delete options or batch"))?;
        let (errors, item_errors) = encode_delete_versions_errors(
            disk.delete_versions_guarded_recoverable(&request.volume, payload.versions, payload.opts)
                .await,
        );
        Ok(Response::new(DeleteVersionsResponse {
            success: true,
            errors,
            error: None,
            item_errors,
        }))
    }

    pub(super) async fn handle_delete_versions(
        &self,
        request: Request<DeleteVersionsRequest>,
    ) -> Result<Response<DeleteVersionsResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_delete_versions_request_body(request.get_ref()),
            "delete_versions",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let versions = match decode_delete_versions_request_versions(&request) {
                Ok(versions) => versions,
                Err(err) => {
                    return Ok(Response::new(DeleteVersionsResponse {
                        success: false,
                        errors: Vec::new(),
                        error: Some(err.into()),
                        item_errors: Vec::new(),
                    }));
                }
            };
            let opts = match decode_msgpack_or_json::<DeleteOptions>(&request.opts_bin, &request.opts, "DeleteOptions") {
                Ok(opts) => opts,
                Err(err) => {
                    return Ok(Response::new(DeleteVersionsResponse {
                        success: false,
                        errors: Vec::new(),
                        error: Some(DiskError::other(format!("decode DeleteOptions failed: {err}")).into()),
                        item_errors: Vec::new(),
                    }));
                }
            };

            if rejects_legacy_delete_transaction(&request.volume, &opts) {
                return Ok(Response::new(DeleteVersionsResponse {
                    success: false,
                    errors: Vec::new(),
                    error: Some(DiskError::UnsupportedDisk.into()),
                    item_errors: Vec::new(),
                }));
            }
            let (errors, item_errors) =
                encode_delete_versions_errors(disk.delete_versions(&request.volume, versions, opts).await);

            Ok(Response::new(DeleteVersionsResponse {
                success: true,
                errors,
                error: None,
                item_errors,
            }))
        } else {
            Ok(Response::new(DeleteVersionsResponse {
                success: false,
                errors: Vec::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
                item_errors: Vec::new(),
            }))
        }
    }

    pub(super) async fn handle_delete_version(
        &self,
        request: Request<DeleteVersionRequest>,
        method: DeleteVersionRpc,
    ) -> Result<Response<DeleteVersionResponse>, Status> {
        let require_marker_condition = method == DeleteVersionRpc::RetiredMarker;
        let pool_meta_undo = method == DeleteVersionRpc::PoolUndo;
        if !request.get_ref().bucket_incarnation_id.is_empty()
            && !request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value != "UNSIGNED-PAYLOAD")
        {
            return Err(Status::permission_denied("incarnation-bound delete requires a body-bound digest"));
        }
        let delete_sha256 =
            hash_canonical_body(|sink| rustfs_protos::write_canonical_delete_version_request_body(request.get_ref(), sink));
        if pool_meta_undo || method == DeleteVersionRpc::FailedOverwrite {
            let sha256 = delete_sha256.map_err(|_| Status::invalid_argument("invalid protected undo body length"))?;
            verify_tonic_canonical_body_sha256(&request, sha256)
                .map_err(|_| Status::permission_denied("protected undo requires body-bound v2 authentication"))?;
        } else {
            verify_disk_mutation_sha256(&request, delete_sha256, "delete_version")?;
        }
        if require_marker_condition
            && Uuid::from_slice(&request.get_ref().bucket_incarnation_id)
                .ok()
                .filter(|id| !id.is_nil())
                .is_none()
        {
            return Err(Status::invalid_argument("retired marker deletion requires a non-nil bucket incarnation"));
        }
        let envelope = request;
        let request = envelope.get_ref();
        let file_info = match decode_msgpack_or_json::<FileInfo>(&request.file_info_bin, &request.file_info, "FileInfo") {
            Ok(file_info) => file_info,
            Err(err) => {
                return Ok(Response::new(DeleteVersionResponse {
                    success: false,
                    raw_file_info: "".to_string(),
                    error: Some(DiskError::other(format!("decode FileInfo failed: {err}")).into()),
                }));
            }
        };
        let opts = match decode_msgpack_or_json::<DeleteOptions>(&request.opts_bin, &request.opts, "DeleteOptions") {
            Ok(opts) => opts,
            Err(err) => {
                return Ok(Response::new(DeleteVersionResponse {
                    success: false,
                    raw_file_info: "".to_string(),
                    error: Some(DiskError::other(format!("decode DeleteOptions failed: {err}")).into()),
                }));
            }
        };
        let has_pool_meta_cas =
            rustfs_utils::http::metadata_compat::contains_key_str(&file_info.metadata, POOL_META_NATIVE_CAS_METADATA_SUFFIX);
        if opts.original_overwrite.is_some() != (method == DeleteVersionRpc::FailedOverwrite) {
            return Err(Status::invalid_argument("original failed-overwrite undo requires UndoFailedOverwrite"));
        }
        if opts.expected_overwrite.is_some() {
            let sha256 = delete_sha256.map_err(|_| Status::invalid_argument("invalid overwrite rollback body"))?;
            verify_tonic_canonical_body_sha256(&envelope, sha256)
                .map_err(|_| Status::permission_denied("overwrite rollback requires body-bound v2 authentication"))?;
        }
        if opts.expected_overwrite.is_some() && request.bucket_incarnation_id.is_empty() {
            return Err(Status::invalid_argument("overwrite repair requires a bucket incarnation"));
        }
        if has_pool_meta_cas != pool_meta_undo {
            return Err(Status::invalid_argument("protected pool metadata undo requires UndoPoolMetaWrite"));
        }
        if pool_meta_undo
            && (request.volume != RUSTFS_META_BUCKET
                || request.path != "pool.bin"
                || !opts.undo_write
                || opts.undo_delete
                || request.force_del_marker
                || require_marker_condition
                || !request.bucket_incarnation_id.is_empty()
                || request.file_info_bin.is_empty()
                || request.opts_bin.is_empty())
        {
            return Err(Status::invalid_argument("invalid native pool metadata undo scope"));
        }
        if rejects_legacy_delete_transaction(&request.volume, &opts) {
            return Ok(Response::new(DeleteVersionResponse {
                success: false,
                raw_file_info: String::new(),
                error: Some(DiskError::UnsupportedDisk.into()),
            }));
        }
        if require_marker_condition && opts.expected_delete_marker.is_none() {
            return Err(Status::invalid_argument("retired marker deletion requires a marker precondition"));
        }
        if opts.expected_delete_marker.is_some()
            && (request.force_del_marker
                || opts.undo_write
                || opts.undo_delete
                || opts.recursive
                || opts.immediate
                || opts.old_data_dir.is_some())
        {
            return Err(Status::invalid_argument(
                "retired marker preconditions cannot be combined with other mutations",
            ));
        }
        let result = if !request.bucket_incarnation_id.is_empty() {
            let expected = Uuid::from_slice(&request.bucket_incarnation_id)
                .ok()
                .filter(|id| !id.is_nil())
                .ok_or_else(|| Status::invalid_argument("bucket incarnation must be a non-nil UUID"))?;
            let LocalMutationTarget::Ready(store) = self.local_mutation_target() else {
                return Err(Status::failed_precondition("bucket heal requires a ready storage instance"));
            };
            store
                .delete_local_version_at_incarnation(
                    &request.disk,
                    (&request.volume, &request.path),
                    file_info,
                    request.force_del_marker,
                    opts,
                    expected,
                )
                .await
        } else if opts.undo_write {
            if request.force_del_marker {
                Err(DiskError::other("undo_write cannot force a delete marker"))
            } else {
                let target = self.local_mutation_target();
                target
                    .undo_local_write(&request.disk, &request.volume, &request.path, file_info, opts)
                    .await
            }
        } else if let Some(disk) = self.find_disk(&request.disk).await? {
            disk.delete_version(&request.volume, &request.path, file_info, request.force_del_marker, opts)
                .await
        } else {
            Err(DiskError::other("cannot find disk"))
        };
        match result {
            Ok(raw_file_info) => match serde_json::to_string(&raw_file_info) {
                Ok(raw_file_info) => Ok(Response::new(DeleteVersionResponse {
                    success: true,
                    raw_file_info,
                    error: None,
                })),
                Err(err) => Ok(Response::new(DeleteVersionResponse {
                    success: false,
                    raw_file_info: "".to_string(),
                    error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                })),
            },
            Err(err) => Ok(Response::new(DeleteVersionResponse {
                success: false,
                raw_file_info: "".to_string(),
                error: Some(err.into()),
            })),
        }
    }

    pub(super) async fn handle_read_xl(&self, request: Request<ReadXlRequest>) -> Result<Response<ReadXlResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.read_xl(&request.volume, &request.path, request.read_data).await {
                Ok(raw_file_info) => {
                    let raw_file_info_json = compat_response_json(&raw_file_info, false);
                    let raw_file_info_bin = encode_msgpack(&raw_file_info, "RawFileInfo");
                    match (raw_file_info_json, raw_file_info_bin) {
                        (Ok(raw_file_info), Ok(raw_file_info_bin)) => Ok(Response::new(ReadXlResponse {
                            success: true,
                            raw_file_info,
                            raw_file_info_bin: raw_file_info_bin.into(),
                            error: None,
                        })),
                        (Err(err), _) => Ok(Response::new(ReadXlResponse {
                            success: false,
                            raw_file_info: String::new(),
                            raw_file_info_bin: Vec::new().into(),
                            error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                        })),
                        (_, Err(err)) => Ok(Response::new(ReadXlResponse {
                            success: false,
                            raw_file_info: String::new(),
                            raw_file_info_bin: Vec::new().into(),
                            error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                        })),
                    }
                }
                Err(err) => Ok(Response::new(ReadXlResponse {
                    success: false,
                    raw_file_info: String::new(),
                    raw_file_info_bin: Vec::new().into(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(ReadXlResponse {
                success: false,
                raw_file_info: String::new(),
                raw_file_info_bin: Vec::new().into(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_read_version(
        &self,
        request: Request<ReadVersionRequest>,
    ) -> Result<Response<ReadVersionResponse>, Status> {
        let metrics = global_internode_metrics();
        let read_version_attribution_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        #[cfg(feature = "e2e-test-hooks")]
        let request_id = super::e2e_rpc_delay::request_id(&request);
        let request = request.into_inner();
        if read_version_attribution_enabled {
            metrics.record_incoming_request_for_operation_and_backend(
                INTERNODE_OPERATION_GRPC_READ_VERSION,
                INTERNODE_TRANSPORT_BACKEND_GRPC,
            );
            metrics.record_recv_bytes_for_operation_and_backend(
                INTERNODE_OPERATION_GRPC_READ_VERSION,
                INTERNODE_TRANSPORT_BACKEND_GRPC,
                request
                    .disk
                    .len()
                    .saturating_add(request.volume.len())
                    .saturating_add(request.path.len())
                    .saturating_add(request.version_id.len())
                    .saturating_add(request.opts.len())
                    .saturating_add(request.opts_bin.len()),
            );
        }
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let request_had_msgpack_payload = !request.opts_bin.is_empty();
            let decode_started = internode_stage_timer(read_version_attribution_enabled);
            let opts = match decode_msgpack_or_json::<ReadOptions>(&request.opts_bin, &request.opts, "ReadOptions") {
                Ok(options) => {
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_REQUEST_DECODE, decode_started);
                    options
                }
                Err(err) => {
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_REQUEST_DECODE, decode_started);
                    if read_version_attribution_enabled {
                        metrics.record_error_for_operation_and_backend(
                            INTERNODE_OPERATION_GRPC_READ_VERSION,
                            INTERNODE_TRANSPORT_BACKEND_GRPC,
                        );
                    }
                    return Ok(Response::new(ReadVersionResponse {
                        success: false,
                        file_info: String::new(),
                        file_info_bin: Vec::new().into(),
                        error: Some(DiskError::other(format!("decode ReadOptions failed: {err}")).into()),
                    }));
                }
            };
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::ReadVersion,
                &request.volume,
                &request.path,
                request_id.as_deref(),
            )
            .await;
            let disk_read_started = internode_stage_timer(read_version_attribution_enabled);
            match disk
                .read_version("", &request.volume, &request.path, &request.version_id, &opts)
                .await
            {
                Ok(file_info) => {
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_DISK_READ, disk_read_started);
                    let json_encode_started = internode_stage_timer(read_version_attribution_enabled);
                    let file_info_json = compat_response_json(&file_info, request_had_msgpack_payload);
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RESPONSE_JSON_ENCODE, json_encode_started);
                    let msgpack_encode_started = internode_stage_timer(read_version_attribution_enabled);
                    let file_info_bin = encode_read_version_file_info(&request, &file_info);
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RESPONSE_MSGPACK_ENCODE, msgpack_encode_started);
                    match (file_info_json, file_info_bin) {
                        (Ok(file_info), Ok(file_info_bin)) => {
                            if read_version_attribution_enabled {
                                metrics.record_sent_bytes_for_operation_and_backend(
                                    INTERNODE_OPERATION_GRPC_READ_VERSION,
                                    INTERNODE_TRANSPORT_BACKEND_GRPC,
                                    file_info.len().saturating_add(file_info_bin.len()),
                                );
                            }
                            Ok(Response::new(ReadVersionResponse {
                                success: true,
                                file_info,
                                file_info_bin: file_info_bin.into(),
                                error: None,
                            }))
                        }
                        (Err(err), _) => {
                            if read_version_attribution_enabled {
                                metrics.record_error_for_operation_and_backend(
                                    INTERNODE_OPERATION_GRPC_READ_VERSION,
                                    INTERNODE_TRANSPORT_BACKEND_GRPC,
                                );
                            }
                            Ok(Response::new(ReadVersionResponse {
                                success: false,
                                file_info: String::new(),
                                file_info_bin: Vec::new().into(),
                                error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                            }))
                        }
                        (_, Err(err)) => {
                            if read_version_attribution_enabled {
                                metrics.record_error_for_operation_and_backend(
                                    INTERNODE_OPERATION_GRPC_READ_VERSION,
                                    INTERNODE_TRANSPORT_BACKEND_GRPC,
                                );
                            }
                            Ok(Response::new(ReadVersionResponse {
                                success: false,
                                file_info: String::new(),
                                file_info_bin: Vec::new().into(),
                                error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                            }))
                        }
                    }
                }
                Err(err) => {
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_DISK_READ, disk_read_started);
                    if read_version_attribution_enabled {
                        metrics.record_error_for_operation_and_backend(
                            INTERNODE_OPERATION_GRPC_READ_VERSION,
                            INTERNODE_TRANSPORT_BACKEND_GRPC,
                        );
                    }
                    Ok(Response::new(ReadVersionResponse {
                        success: false,
                        file_info: String::new(),
                        file_info_bin: Vec::new().into(),
                        error: Some(err.into()),
                    }))
                }
            }
        } else {
            if read_version_attribution_enabled {
                metrics.record_error_for_operation_and_backend(
                    INTERNODE_OPERATION_GRPC_READ_VERSION,
                    INTERNODE_TRANSPORT_BACKEND_GRPC,
                );
            }
            Ok(Response::new(ReadVersionResponse {
                success: false,
                file_info: String::new(),
                file_info_bin: Vec::new().into(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_write_metadata(
        &self,
        request: Request<WriteMetadataRequest>,
    ) -> Result<Response<WriteMetadataResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_write_metadata_request_body(request.get_ref()),
            "write_metadata",
        )?;
        #[cfg(feature = "e2e-test-hooks")]
        let request_id = super::e2e_rpc_delay::request_id(&request);
        let request = request.into_inner();
        if !request.bucket_incarnation_id.is_empty() {
            let expected = Uuid::from_slice(&request.bucket_incarnation_id)
                .ok()
                .filter(|id| !id.is_nil())
                .ok_or_else(|| Status::invalid_argument("bucket incarnation must be a non-nil UUID"))?;
            let LocalMutationTarget::Ready(store) = self.local_mutation_target() else {
                return Err(Status::failed_precondition("bucket heal requires a ready storage instance"));
            };
            let value = decode_msgpack_or_json::<FileInfo>(&request.file_info_bin, &request.file_info, "FileInfo")
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::WriteMetadata,
                &request.volume,
                &request.path,
                request_id.as_deref(),
            )
            .await;
            let result = store
                .write_local_metadata_at_incarnation(&request.disk, (&request.volume, &request.path), value, expected)
                .await;
            return Ok(Response::new(WriteMetadataResponse {
                success: result.is_ok(),
                error: result.err().map(Into::into),
            }));
        }
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let file_info = match decode_msgpack_or_json::<FileInfo>(&request.file_info_bin, &request.file_info, "FileInfo") {
                Ok(file_info) => file_info,
                Err(err) => {
                    return Ok(Response::new(WriteMetadataResponse {
                        success: false,
                        error: Some(DiskError::other(format!("decode FileInfo failed: {err}")).into()),
                    }));
                }
            };
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::WriteMetadata,
                &request.volume,
                &request.path,
                request_id.as_deref(),
            )
            .await;
            match disk.write_metadata("", &request.volume, &request.path, file_info).await {
                Ok(_) => Ok(Response::new(WriteMetadataResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(WriteMetadataResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(WriteMetadataResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_update_metadata(
        &self,
        request: Request<UpdateMetadataRequest>,
    ) -> Result<Response<UpdateMetadataResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_update_metadata_request_body(request.get_ref()),
            "update_metadata",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let file_info = match decode_msgpack_or_json::<FileInfo>(&request.file_info_bin, &request.file_info, "FileInfo") {
                Ok(file_info) => file_info,
                Err(err) => {
                    return Ok(Response::new(UpdateMetadataResponse {
                        success: false,
                        error: Some(DiskError::other(format!("decode FileInfo failed: {err}")).into()),
                    }));
                }
            };
            let opts = match decode_msgpack_or_json::<UpdateMetadataOpts>(&request.opts_bin, &request.opts, "UpdateMetadataOpts")
            {
                Ok(opts) => opts,
                Err(err) => {
                    return Ok(Response::new(UpdateMetadataResponse {
                        success: false,
                        error: Some(DiskError::other(format!("decode UpdateMetadataOpts failed: {err}")).into()),
                    }));
                }
            };

            match disk.update_metadata(&request.volume, &request.path, file_info, &opts).await {
                Ok(_) => Ok(Response::new(UpdateMetadataResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(UpdateMetadataResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(UpdateMetadataResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_recover_multipart_source(
        &self,
        request: Request<RecoverMultipartSourceRequest>,
    ) -> Result<Response<RecoverMultipartSourceResponse>, Status> {
        if request.get_ref().operation.len() > MultipartSourceOperation::max_wire_payload_bytes() {
            return Err(Status::resource_exhausted("multipart source recovery operation exceeds limit"));
        }
        let body = rustfs_protos::canonical_recover_multipart_source_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("invalid multipart source recovery body length"))?;
        verify_tonic_canonical_body_digest(&request, &body)
            .map_err(|_| Status::permission_denied("multipart source recovery requires body-bound v2 authentication"))?;
        #[cfg(feature = "e2e-test-hooks")]
        let request_id = super::e2e_rpc_delay::request_id(&request);
        let request = request.into_inner();
        if request.protocol_version == u32::from(MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION) {
            let operation: MultipartSourceV2Operation =
                rustfs_protos::decode_multipart_source_recovery_payload(&request.operation)
                    .map_err(|_| Status::invalid_argument("invalid multipart source v2 recovery operation"))?;
            let source = MultipartSourceV2Request::new(request.path, operation);
            source
                .validate_wire()
                .map_err(|_| Status::invalid_argument("invalid multipart source v2 recovery scope"))?;
            let target = self.local_mutation_target();
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::RecoverMultipartSource,
                RUSTFS_META_MULTIPART_BUCKET,
                &source.path,
                request_id.as_deref(),
            )
            .await;
            #[cfg(feature = "e2e-test-hooks")]
            if matches!(&source.operation, MultipartSourceV2Operation::DeleteAborted { .. }) {
                super::e2e_rpc_delay::disk(
                    super::e2e_rpc_delay::Method::DeleteAbortedMultipartSource,
                    RUSTFS_META_MULTIPART_BUCKET,
                    &source.path,
                    request_id.as_deref(),
                )
                .await;
            }
            let result = target.recover_local_multipart_source_v2(&request.disk, source).await;
            let result = result.and_then(|mut result| {
                result.prepare_wire()?;
                Ok(result)
            });
            return match result {
                Ok(result) => {
                    let result = rmp_serde::to_vec_named(&result)
                        .map_err(|_| Status::internal("cannot encode multipart source v2 recovery response"))?;
                    if result.len() > MultipartSourceV2Operation::max_wire_payload_bytes() {
                        return Err(Status::resource_exhausted("multipart source v2 recovery response exceeds limit"));
                    }
                    Ok(Response::new(RecoverMultipartSourceResponse {
                        success: true,
                        protocol_version: u32::from(MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION),
                        result: result.into(),
                        error: None,
                    }))
                }
                Err(error) => Ok(Response::new(RecoverMultipartSourceResponse {
                    success: false,
                    protocol_version: u32::from(MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION),
                    result: Bytes::new(),
                    error: Some(error.into()),
                })),
            };
        }
        if request.protocol_version != u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION) {
            return Err(Status::unimplemented("incompatible multipart source recovery protocol"));
        }
        let operation: MultipartSourceOperation = rustfs_protos::decode_multipart_source_recovery_payload(&request.operation)
            .map_err(|_| Status::invalid_argument("invalid multipart source recovery operation"))?;
        let source = MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: request.path,
            operation,
        };
        source
            .validate_wire()
            .map_err(|_| Status::invalid_argument("invalid multipart source recovery scope"))?;
        let target = self.local_mutation_target();
        #[cfg(feature = "e2e-test-hooks")]
        super::e2e_rpc_delay::disk(
            super::e2e_rpc_delay::Method::RecoverMultipartSource,
            RUSTFS_META_MULTIPART_BUCKET,
            &source.path,
            request_id.as_deref(),
        )
        .await;
        #[cfg(feature = "e2e-test-hooks")]
        if matches!(&source.operation, MultipartSourceOperation::DeleteAborted { .. }) {
            // This phase follows the all-participant source close. Delaying
            // Inspect or PrepareAbort instead would test a different contract.
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::DeleteAbortedMultipartSource,
                RUSTFS_META_MULTIPART_BUCKET,
                &source.path,
                request_id.as_deref(),
            )
            .await;
        }
        let result = target.recover_local_multipart_source(&request.disk, source).await;
        let result = result.and_then(|mut result| {
            result.prepare_wire()?;
            Ok(result)
        });
        match result {
            Ok(result) => {
                let result = rmp_serde::to_vec_named(&result)
                    .map_err(|_| Status::internal("cannot encode multipart source recovery response"))?;
                if result.len() > MultipartSourceOperation::max_wire_payload_bytes() {
                    return Err(Status::resource_exhausted("multipart source recovery response exceeds limit"));
                }
                Ok(Response::new(RecoverMultipartSourceResponse {
                    success: true,
                    protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
                    result: result.into(),
                    error: None,
                }))
            }
            Err(error) => Ok(Response::new(RecoverMultipartSourceResponse {
                success: false,
                protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
                result: Bytes::new(),
                error: Some(error.into()),
            })),
        }
    }

    pub(super) async fn handle_pool_meta_native_recovery(
        &self,
        request: Request<PoolMetaNativeRecoveryRequest>,
    ) -> Result<Response<PoolMetaNativeRecoveryResponse>, Status> {
        let body = rustfs_protos::canonical_pool_meta_native_recovery_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("invalid pool metadata recovery body length"))?;
        verify_tonic_canonical_body_digest(&request, &body)
            .map_err(|_| Status::permission_denied("pool metadata recovery requires body-bound v2 authentication"))?;
        let request = request.into_inner();
        let operation: NativeRecoveryRequest = rustfs_protos::decode_pool_meta_native_recovery_payload(&request.payload)
            .map_err(|_| Status::invalid_argument("invalid native pool metadata recovery payload"))?;
        let result = match self.find_disk(&request.disk).await? {
            Some(disk) => {
                crate::storage::storage_api::ecstore_disk::DiskAPI::pool_meta_native_recovery(disk.as_ref(), operation).await
            }
            None => Err(DiskError::DiskNotFound),
        };
        match result {
            Ok(response) => {
                let payload = rmp_serde::to_vec_named(&response)
                    .map_err(|_| Status::internal("cannot encode native pool metadata recovery response"))?;
                if payload.len() > rustfs_protos::POOL_META_NATIVE_RECOVERY_MAX_PAYLOAD_BYTES {
                    return Err(Status::resource_exhausted("native pool metadata recovery response exceeds limit"));
                }
                Ok(Response::new(PoolMetaNativeRecoveryResponse {
                    success: true,
                    error: None,
                    payload: payload.into(),
                }))
            }
            Err(error) => Ok(Response::new(PoolMetaNativeRecoveryResponse {
                success: false,
                error: Some(error.into()),
                payload: Bytes::new(),
            })),
        }
    }

    pub(super) async fn handle_read_metadata(
        &self,
        request: Request<ReadMetadataRequest>,
    ) -> Result<Response<ReadMetadataResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.read_metadata(&request.volume, &request.path).await {
                Ok(data) => Ok(Response::new(ReadMetadataResponse {
                    success: true,
                    data,
                    error: None,
                })),
                Err(err) => Ok(Response::new(ReadMetadataResponse {
                    success: false,
                    data: Bytes::new(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(ReadMetadataResponse {
                success: false,
                data: Bytes::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_delete_paths(
        &self,
        request: Request<DeletePathsRequest>,
    ) -> Result<Response<DeletePathsResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_delete_paths_request_body(request.get_ref()),
            "delete_paths",
        )?;
        let request = request.into_inner();
        if let Err(err) = validate_delete_volume(&request.volume, true) {
            return Ok(Response::new(DeletePathsResponse {
                success: false,
                error: Some(err.into()),
            }));
        }
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.delete_paths(&request.volume, &request.paths).await {
                Ok(_) => Ok(Response::new(DeletePathsResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(DeletePathsResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(DeletePathsResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_stat_volume(
        &self,
        request: Request<StatVolumeRequest>,
    ) -> Result<Response<StatVolumeResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.stat_volume(&request.volume).await {
                Ok(volume_info) => match serde_json::to_string(&volume_info) {
                    Ok(volume_info) => Ok(Response::new(StatVolumeResponse {
                        success: true,
                        volume_info,
                        error: None,
                    })),
                    Err(err) => Ok(Response::new(StatVolumeResponse {
                        success: false,
                        volume_info: String::new(),
                        error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                    })),
                },
                Err(err) => Ok(Response::new(StatVolumeResponse {
                    success: false,
                    volume_info: String::new(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(StatVolumeResponse {
                success: false,
                volume_info: String::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_list_volumes(
        &self,
        request: Request<ListVolumesRequest>,
    ) -> Result<Response<ListVolumesResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.list_volumes().await {
                Ok(volume_infos) => {
                    let volume_infos = volume_infos
                        .into_iter()
                        .enumerate()
                        .map(|(index, volume_info)| {
                            serde_json::to_string(&volume_info)
                                .map_err(|err| DiskError::other(format!("encode list volumes entry {index} failed: {err}")))
                        })
                        .collect::<std::result::Result<Vec<_>, DiskError>>();
                    match volume_infos {
                        Ok(volume_infos) => Ok(Response::new(ListVolumesResponse {
                            success: true,
                            volume_infos,
                            error: None,
                        })),
                        Err(err) => Ok(Response::new(ListVolumesResponse {
                            success: false,
                            volume_infos: Vec::new(),
                            error: Some(err.into()),
                        })),
                    }
                }
                Err(err) => Ok(Response::new(ListVolumesResponse {
                    success: false,
                    volume_infos: Vec::new(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(ListVolumesResponse {
                success: false,
                volume_infos: Vec::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_make_volume(
        &self,
        request: Request<MakeVolumeRequest>,
    ) -> Result<Response<MakeVolumeResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_make_volume_request_body(request.get_ref()),
            "make_volume",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.make_volume(&request.volume).await {
                Ok(_) => Ok(Response::new(MakeVolumeResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(MakeVolumeResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(MakeVolumeResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_make_volumes(
        &self,
        request: Request<MakeVolumesRequest>,
    ) -> Result<Response<MakeVolumesResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_make_volumes_request_body(request.get_ref()),
            "make_volumes",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.make_volumes(request.volumes.iter().map(|s| &**s).collect()).await {
                Ok(_) => Ok(Response::new(MakeVolumesResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(MakeVolumesResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(MakeVolumesResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_rename_data(
        &self,
        request: Request<RenameDataRequest>,
        quota_fence: bool,
        pool_meta_cas: bool,
        multipart_rename: bool,
    ) -> Result<Response<RenameDataResponse>, Status> {
        let service_return_started = rustfs_io_metrics::put_stage_timer();
        let service_entry_started = rustfs_io_metrics::put_stage_timer();
        if !request.get_ref().scanner_publication_lease_token.is_empty() || !request.get_ref().bucket_incarnation_id.is_empty() {
            let has_body_digest = request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value != "UNSIGNED-PAYLOAD");
            if !has_body_digest {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_ENTRY,
                    service_entry_started,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
                    service_return_started,
                );
                return Err(Status::permission_denied("scanner publication lease rename requires a body-bound digest"));
            }
        }
        let quota_fence =
            quota_fence || (multipart_rename && request.metadata().contains_key(rustfs_protos::QUOTA_MUTATION_TOPOLOGY_HEADER));
        let mut quota_topology = None;
        let authenticated = if quota_fence && !pool_meta_cas {
            let body = rustfs_protos::canonical_rename_data_request_body(request.get_ref());
            verify_quota_mutation_digest(&request, body).map(|topology| quota_topology = Some(topology))
        } else {
            let sha256 =
                hash_canonical_body(|sink| rustfs_protos::write_canonical_rename_data_request_body(request.get_ref(), sink));
            if pool_meta_cas {
                let sha256 = sha256.map_err(|_| Status::invalid_argument("invalid pool metadata CAS body length"))?;
                verify_tonic_canonical_body_sha256(&request, sha256)
                    .map_err(|_| Status::permission_denied("pool metadata CAS requires body-bound v2 authentication"))
            } else if multipart_rename {
                let sha256 = sha256.map_err(|_| Status::invalid_argument("invalid multipart rename body length"))?;
                verify_tonic_canonical_body_sha256(&request, sha256)
                    .map_err(|_| Status::permission_denied("multipart rename requires body-bound v2 authentication"))
            } else {
                verify_disk_mutation_sha256(&request, sha256, "rename_data")
            }
        };
        if let Err(err) = authenticated {
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_ENTRY,
                service_entry_started,
            );
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
                service_return_started,
            );
            return Err(err);
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_ENTRY,
            service_entry_started,
        );
        let before_handler_started = rustfs_io_metrics::put_stage_timer();
        #[cfg(feature = "e2e-test-hooks")]
        let request_id = super::e2e_rpc_delay::request_id(&request);
        let request = request.into_inner();
        if multipart_rename
            && (request.src_volume != RUSTFS_META_MULTIPART_BUCKET
                || request.dst_volume == RUSTFS_META_MULTIPART_BUCKET
                || request.dst_volume == RUSTFS_META_TMP_BUCKET)
        {
            return Err(Status::invalid_argument("invalid multipart rename scope"));
        }
        let target = self.local_mutation_target();
        let bucket_incarnation = if request.bucket_incarnation_id.is_empty() {
            None
        } else {
            let expected = Uuid::from_slice(&request.bucket_incarnation_id)
                .ok()
                .filter(|id| !id.is_nil())
                .ok_or_else(|| Status::invalid_argument("bucket incarnation must be a non-nil UUID"))?;
            if !request.scanner_publication_lease_token.is_empty() {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_BEFORE_HANDLER,
                    before_handler_started,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
                    service_return_started,
                );
                return Err(Status::invalid_argument(
                    "heal incarnation and scanner publication lease cannot be combined",
                ));
            }
            Some(expected)
        };
        #[cfg(feature = "e2e-test-hooks")]
        super::rename_target_capture_test_hook::wait(&target, &request).await;
        let file_info = if multipart_rename {
            decode_multipart_rename_request_file_info(&request.file_info_bin)
        } else {
            decode_rename_data_request_file_info(&request.file_info_bin, &request.file_info)
        };
        let decoded_file_info = match file_info {
            Ok(file_info) => file_info,
            Err(err) => {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_BEFORE_HANDLER,
                    before_handler_started,
                );
                if multipart_rename {
                    return Err(Status::invalid_argument("invalid multipart rename FileInfo"));
                }
                let response_build_started = rustfs_io_metrics::put_stage_timer();
                let response = Response::new(RenameDataResponse {
                    success: false,
                    rename_data_resp: String::new(),
                    rename_data_resp_bin: Vec::new().into(),
                    error: Some(DiskError::other(format!("decode FileInfo failed: {err}")).into()),
                });
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_BUILD,
                    response_build_started,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
                    service_return_started,
                );
                return Ok(response);
            }
        };
        if multipart_rename {
            let condition = require_source_condition(&decoded_file_info.value)
                .map_err(|_| Status::invalid_argument("multipart rename requires its captured source generation"))?;
            if condition.lineage.path != request.src_path
                || condition.lineage.bucket != request.dst_volume
                || condition.lineage.object != request.dst_path
            {
                return Err(Status::invalid_argument("multipart rename source condition does not match its scope"));
            }
        }
        let scanner_publication_lease_token = if request.scanner_publication_lease_token.is_empty() {
            None
        } else {
            let token = Uuid::from_slice(&request.scanner_publication_lease_token)
                .map_err(|_| Status::invalid_argument("scanner publication lease token must be a UUID"))?;
            if token.is_nil() {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_BEFORE_HANDLER,
                    before_handler_started,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
                    service_return_started,
                );
                return Err(Status::invalid_argument("scanner publication lease token must not be nil"));
            }
            Some(token)
        };
        if multipart_rename
            && rustfs_utils::http::metadata_compat::contains_key_str(
                &decoded_file_info.value.metadata,
                QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            ) != quota_fence
        {
            return Err(Status::invalid_argument(
                "multipart quota rename requires its topology-bound method scope",
            ));
        }
        if quota_fence {
            let token = rustfs_utils::http::metadata_compat::get_consistent_str(
                &decoded_file_info.value.metadata,
                QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            )
            .and_then(|value| Uuid::parse_str(value).ok())
            .filter(|token| !token.is_nil());
            if token.is_none() {
                return Err(Status::invalid_argument(
                    "quota rename requires a consistent non-nil mutation fence token",
                ));
            }
        }
        if let Some(topology) = quota_topology {
            self.quota_store_for_topology(&target, &topology)?;
        }
        let has_pool_meta_cas = rustfs_utils::http::metadata_compat::contains_key_str(
            &decoded_file_info.value.metadata,
            POOL_META_NATIVE_CAS_METADATA_SUFFIX,
        );
        if has_pool_meta_cas != pool_meta_cas {
            return Err(Status::invalid_argument(
                "protected pool metadata rename requires RenameDataWithPoolMetaCas",
            ));
        }
        if pool_meta_cas
            && (request.dst_volume != RUSTFS_META_BUCKET
                || request.dst_path != "pool.bin"
                || request.src_volume != ".rustfs.sys/tmp"
                || !decoded_file_info.from_msgpack
                || scanner_publication_lease_token.is_some()
                || bucket_incarnation.is_some()
                || quota_fence)
        {
            return Err(Status::invalid_argument("invalid native pool metadata CAS scope"));
        }
        let request_decoded_from_msgpack = decoded_file_info.from_msgpack;
        #[cfg(feature = "e2e-test-hooks")]
        let observation = startup_cas_rename_observation(&target, &request, &decoded_file_info.value);
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_BEFORE_HANDLER,
            before_handler_started,
        );
        #[cfg(feature = "e2e-test-hooks")]
        super::e2e_rpc_delay::disk(
            if multipart_rename {
                super::e2e_rpc_delay::Method::RenameMultipartData
            } else {
                super::e2e_rpc_delay::Method::RenameData
            },
            &request.dst_volume,
            &request.dst_path,
            request_id.as_deref(),
        )
        .await;
        let handler_await_started = rustfs_io_metrics::put_stage_timer();
        let result = target
            .rename_local_data(
                &request.disk,
                (&request.src_volume, &request.src_path),
                &decoded_file_info.value,
                (&request.dst_volume, &request.dst_path),
                scanner_publication_lease_token,
                bucket_incarnation,
            )
            .await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_HANDLER_AWAIT,
            handler_await_started,
        );
        let after_handler_started = rustfs_io_metrics::put_stage_timer();
        let result = result.and_then(|mut result| {
            if let Some(publication) = result.multipart_source.as_mut() {
                publication.prepare_wire()?;
            }
            Ok(result)
        });
        #[cfg(feature = "e2e-test-hooks")]
        if let Some(mut observation) = observation {
            observation["ok"] = serde_json::json!(result.is_ok());
            observation["error"] = serde_json::json!(result.as_ref().err().map(ToString::to_string));
            let line = format!("RUSTFS_E2E_STARTUP_CAS {observation}\n");
            let _ = std::io::Write::write_all(&mut std::io::stderr().lock(), line.as_bytes());
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_AFTER_HANDLER,
            after_handler_started,
        );
        let response_build_started = rustfs_io_metrics::put_stage_timer();
        let response_encode_started = rustfs_io_metrics::put_stage_timer();
        let response = match result {
            Ok(rename_data_resp) => match encode_rename_data_response_payloads(&rename_data_resp, request_decoded_from_msgpack) {
                Ok((rename_data_resp, rename_data_resp_bin)) => Response::new(RenameDataResponse {
                    success: true,
                    rename_data_resp,
                    rename_data_resp_bin: rename_data_resp_bin.into(),
                    error: None,
                }),
                Err(err) => Response::new(RenameDataResponse {
                    success: false,
                    rename_data_resp: String::new(),
                    rename_data_resp_bin: Vec::new().into(),
                    error: Some(err.into()),
                }),
            },
            Err(err) => Response::new(RenameDataResponse {
                success: false,
                rename_data_resp: String::new(),
                rename_data_resp_bin: Vec::new().into(),
                error: Some(err.into()),
            }),
        };
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_ENCODE,
            response_encode_started,
        );
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_BUILD,
            response_build_started,
        );
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
            service_return_started,
        );
        Ok(response)
    }

    pub(super) async fn handle_rename_data_batch(
        &self,
        request: Request<RenameDataBatchRequest>,
    ) -> Result<Response<super::ResponseStream<RenameDataBatchResult>>, Status> {
        const MAX_BATCH_ITEMS: usize = 16;

        if request.get_ref().items.is_empty() || request.get_ref().items.len() > MAX_BATCH_ITEMS {
            return Err(Status::invalid_argument("rename batch item count must be between 1 and 16"));
        }
        let canonical_body = rustfs_protos::canonical_rename_data_batch_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("rename batch body length cannot be represented"))?;
        let has_body_digest = request
            .metadata()
            .get("x-rustfs-content-sha256")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| !value.is_empty() && value != "UNSIGNED-PAYLOAD");
        if !has_body_digest {
            return Err(Status::permission_denied("rename batch requires a body-bound digest"));
        }
        crate::storage::storage_api::verify_tonic_canonical_body_digest(&request, &canonical_body)
            .map_err(|_| Status::permission_denied("rename batch requires body-bound authentication"))?;
        self.dispatch_verified_rename_batch(request.into_inner(), None)
    }

    pub(super) fn dispatch_verified_rename_batch(
        &self,
        request: RenameDataBatchRequest,
        permit: Option<tokio::sync::SemaphorePermit<'static>>,
    ) -> Result<Response<super::ResponseStream<RenameDataBatchResult>>, Status> {
        const MAX_BATCH_ITEMS: usize = 16;
        if request.src_volume == RUSTFS_META_MULTIPART_BUCKET {
            return Err(Status::invalid_argument("multipart source requires RenameMultipartData"));
        }

        let target = self.local_mutation_target();
        if target.object_requires_incarnation(&request.dst_volume, &request.dst_path) {
            return Err(Status::failed_precondition(
                "incarnation-bound rename cannot use ordinary batch transport",
            ));
        }
        let mut seen_indexes = 0_u16;
        let mut prepared = Vec::with_capacity(request.items.len());
        for item in request.items {
            let item_index =
                usize::try_from(item.item_index).map_err(|_| Status::invalid_argument("invalid rename batch item index"))?;
            if item_index >= MAX_BATCH_ITEMS || seen_indexes & (1_u16 << item_index) != 0 {
                return Err(Status::invalid_argument("rename batch item indexes must be unique and below 16"));
            }
            seen_indexes |= 1_u16 << item_index;
            if item.disk.is_empty() || prepared.iter().any(|(_, disk, _)| disk == &item.disk) {
                return Err(Status::invalid_argument("rename batch disk references must be non-empty and unique"));
            }
            let file_info = decode_batch_rename_file_info(&item.file_info_msgpack)
                .map_err(|_| Status::invalid_argument("invalid rename batch FileInfo"))?;
            if permit.is_some() && file_info.deleted {
                return Err(Status::invalid_argument("delete markers require their original rename method"));
            }
            if file_info.is_canonical_delete_marker() {
                file_info
                    .validate_for_metadata_read()
                    .map_err(|_| Status::invalid_argument("invalid rename batch delete marker"))?;
            } else {
                file_info
                    .validate_for_erasure_write()
                    .map_err(|_| Status::invalid_argument("invalid rename batch FileInfo geometry"))?;
            }
            if rustfs_utils::http::metadata_compat::contains_key_str(&file_info.metadata, QUOTA_MUTATION_FENCE_METADATA_SUFFIX)
                || rustfs_utils::http::metadata_compat::contains_key_str(
                    &file_info.metadata,
                    POOL_META_NATIVE_CAS_METADATA_SUFFIX,
                )
            {
                return Err(Status::invalid_argument("protected rename cannot use ordinary batch transport"));
            }
            prepared.push((item.item_index, item.disk, file_info));
        }
        let (tx, rx) = tokio::sync::mpsc::channel(prepared.len());
        let prepared_items = prepared.len();
        let resource_context = crate::storage::storage_api::RemoteBackgroundIo::take_current();
        let queued_at = permit.as_ref().and_then(|_| rustfs_io_metrics::put_stage_timer());
        tokio::spawn(crate::storage::storage_api::with_remote_background_io(resource_context, async move {
            // Keep the process-wide limit charged even if a stream loses its response consumer.
            let _permit = permit;
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_DISPATCH_QUEUE,
                queued_at,
            );
            let dispatch_started_at = rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now);
            let mut first_item_at = None;
            let mut completed_items = 0usize;
            // All disk futures live within this detached task. Borrow the
            // common paths and target once instead of cloning four Arcs per slot.
            let src = (request.src_volume.as_str(), request.src_path.as_str());
            let dst = (request.dst_volume.as_str(), request.dst_path.as_str());
            let target = &target;
            // Register every local destination before polling any authority
            // read. Healing and mixed batches retain independent lookups.
            let mut registrations = match target {
                LocalMutationTarget::Ready(store) if directory_batch_can_share(src.0, dst.0, dst.1, &prepared) => {
                    Some(store.register_segment_batch(&Arc::from(dst.1), prepared_items))
                }
                _ => None,
            };
            let mut pending = FuturesUnordered::new();
            for (item_index, disk, file_info) in prepared {
                let registration = registrations.as_mut().and_then(Iterator::next);
                pending.push(async move {
                    let result = std::panic::AssertUnwindSafe(async {
                        let result = match (target, registration) {
                            (LocalMutationTarget::Ready(store), Some(item)) => match store.confirm_segment(item, dst.1).await {
                                Some(_permit) => store.rename_local_data(&disk, src, &file_info, dst, None).await,
                                None => Err(DiskError::other("Directory publication has no live reservation")),
                            },
                            _ => target.rename_local_data(&disk, src, &file_info, dst, None, None).await,
                        };
                        match result.and_then(|value| encode_msgpack_named(&value, "RenameDataResp")) {
                            Ok(payload) => RenameDataBatchResult {
                                item_index,
                                success: true,
                                error: None,
                                rename_data_resp_msgpack: payload.into(),
                            },
                            Err(error) => RenameDataBatchResult {
                                item_index,
                                success: false,
                                error: Some(error.into()),
                                rename_data_resp_msgpack: Vec::new().into(),
                            },
                        }
                    })
                    .catch_unwind()
                    .await;
                    (item_index, result)
                });
            }
            while let Some(outcome) = pending.next().await {
                let (item_index, result) = outcome;
                let response = match result {
                    Ok(response) => response,
                    Err(_) => RenameDataBatchResult {
                        item_index,
                        success: false,
                        error: Some(DiskError::Unexpected.into()),
                        rename_data_resp_msgpack: Vec::new().into(),
                    },
                };
                if let Some(dispatch_started_at) = dispatch_started_at {
                    let completed_at = Instant::now();
                    completed_items += 1;
                    match first_item_at {
                        Some(first_item_at) if completed_items == prepared_items => {
                            rustfs_io_metrics::record_ecstore_rename_batch_server_first_to_last(
                                completed_at.saturating_duration_since(first_item_at),
                            );
                        }
                        Some(_) => {}
                        None => {
                            rustfs_io_metrics::record_ecstore_rename_batch_server_dispatch_to_first(
                                completed_at.saturating_duration_since(dispatch_started_at),
                            );
                            first_item_at = Some(completed_at);
                            if completed_items == prepared_items {
                                rustfs_io_metrics::record_ecstore_rename_batch_server_first_to_last(std::time::Duration::ZERO);
                            }
                        }
                    }
                }
                // The channel has exactly one place per slot, even if the
                // response consumer stalls. No disk completion waits on HTTP/2.
                let ready = (queued_at.is_some() && completed_items == 1)
                    .then_some(first_item_at)
                    .flatten();
                let _ = tx.send((response, ready)).await;
            }
        }));
        let output = tokio_stream::wrappers::ReceiverStream::new(rx).map(|(response, ready)| {
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_FIRST_READY,
                ready,
            );
            Ok(response)
        });
        Ok(Response::new(Box::pin(output)))
    }

    pub(super) async fn handle_list_dir(&self, request: Request<ListDirRequest>) -> Result<Response<ListDirResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.list_dir("", &request.volume, &request.dir_path, request.count).await {
                Ok(volumes) => Ok(Response::new(ListDirResponse {
                    success: true,
                    volumes,
                    error: None,
                })),
                Err(err) => Ok(Response::new(ListDirResponse {
                    success: false,
                    volumes: Vec::new(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(ListDirResponse {
                success: false,
                volumes: Vec::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_write(&self, _request: Request<WriteRequest>) -> Result<Response<WriteResponse>, Status> {
        unimplemented!("write");
    }

    pub(super) async fn handle_rename_file(
        &self,
        request: Request<RenameFileRequest>,
    ) -> Result<Response<RenameFileResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_rename_file_request_body(request.get_ref()),
            "rename_file",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let result = if request.durable {
                disk.rename_file_durable(&request.src_volume, &request.src_path, &request.dst_volume, &request.dst_path)
                    .await
            } else {
                disk.rename_file(&request.src_volume, &request.src_path, &request.dst_volume, &request.dst_path)
                    .await
            };
            match result {
                Ok(_) => Ok(Response::new(RenameFileResponse {
                    success: true,
                    durability_applied: request.durable,
                    error: None,
                })),
                Err(err) => Ok(Response::new(RenameFileResponse {
                    success: false,
                    durability_applied: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(RenameFileResponse {
                success: false,
                durability_applied: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_rename_part(
        &self,
        request: Request<RenamePartRequest>,
    ) -> Result<Response<RenamePartResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_rename_part_request_body(request.get_ref()),
            "rename_part",
        )?;
        #[cfg(feature = "e2e-test-hooks")]
        let request_id = super::e2e_rpc_delay::request_id(&request);
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::RenamePart,
                &request.dst_volume,
                &request.dst_path,
                request_id.as_deref(),
            )
            .await;
            match disk
                .rename_part(
                    &request.src_volume,
                    &request.src_path,
                    &request.dst_volume,
                    &request.dst_path,
                    request.meta,
                )
                .await
            {
                Ok(_) => Ok(Response::new(RenamePartResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(RenamePartResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(RenamePartResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_prepare_part_transaction(
        &self,
        request: Request<PreparePartTransactionRequest>,
    ) -> Result<Response<PreparePartTransactionResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_prepare_part_transaction_request_body(request.get_ref()),
            "prepare_part_transaction",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk
                .prepare_part_transaction(
                    &request.src_volume,
                    &request.src_path,
                    &request.dst_volume,
                    &request.dst_path,
                    request.meta,
                )
                .await
            {
                Ok(()) => Ok(Response::new(PreparePartTransactionResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(PreparePartTransactionResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(PreparePartTransactionResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_recover_delete_transaction(
        &self,
        request: Request<RecoverDeleteTransactionRequest>,
    ) -> Result<Response<RecoverDeleteTransactionResponse>, Status> {
        if request.get_ref().operation.len() > rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES {
            return Err(Status::resource_exhausted("delete recovery operation exceeds payload limit"));
        }
        let sha256 = hash_canonical_body(|sink| {
            rustfs_protos::write_canonical_recover_delete_transaction_request_body(request.get_ref(), sink)
        })
        .map_err(|_| Status::invalid_argument("delete recovery request length cannot be represented"))?;
        // This additive protocol has no digestless rolling-upgrade exception.
        verify_tonic_canonical_body_sha256(&request, sha256)
            .map_err(|_| Status::permission_denied("delete recovery requires body-bound v2 authentication"))?;
        let request = request.into_inner();
        let protocol_version = request.protocol_version;
        if !matches!(
            protocol_version,
            DELETE_RECOVERY_PROTOCOL_VERSION | BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION
        ) {
            return Err(Status::unimplemented("incompatible delete recovery protocol"));
        }
        let operation: DeleteRecoveryRpcOperation = rustfs_protos::decode_delete_recovery_payload(&request.operation)
            .map_err(|_| Status::invalid_argument("invalid delete recovery operation"))?;
        if protocol_version == BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION
            && !matches!(
                operation,
                DeleteRecoveryRpcOperation::ApplyVersion { .. } | DeleteRecoveryRpcOperation::ApplyVersions { .. }
            )
        {
            return Err(Status::invalid_argument("bounded prepare protocol requires a delete prepare operation"));
        }
        if request.operation.len() > operation.max_wire_payload_bytes() {
            return Err(Status::resource_exhausted("delete recovery operation exceeds payload limit"));
        }
        match &operation {
            DeleteRecoveryRpcOperation::ApplyVersions { versions, .. }
                if versions.len() > 1000
                    || versions
                        .iter()
                        .try_fold(0_usize, |count, versions| count.checked_add(versions.versions.len()))
                        .is_none_or(|count| count > 1000) =>
            {
                return Err(Status::invalid_argument("recoverable batch delete exceeds 1000 object/version requests"));
            }
            DeleteRecoveryRpcOperation::ProbeEmptyBoundedBatch { objects }
                if objects.is_empty()
                    || objects.len() > DeleteRecoveryRpcOperation::MAX_EMPTY_PROBES
                    || objects.iter().any(|(key, limit)| {
                        key.is_empty() || key.starts_with('/') || !(1..=DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES).contains(limit)
                    }) =>
            {
                return Err(Status::invalid_argument("invalid bounded delete probe batch"));
            }
            DeleteRecoveryRpcOperation::ReadResidueOnDisk {
                disk_id,
                transaction,
                max_entries,
                object,
            } if object.is_empty()
                || object.starts_with('/')
                || disk_id.is_nil()
                || transaction.is_some_and(|id| id.is_nil())
                || *max_entries == 0
                || *max_entries
                    > if transaction.is_some() {
                        DELETE_RECOVERY_MAX_INSPECTION_ENTRIES
                    } else {
                        DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES
                    } =>
            {
                return Err(Status::invalid_argument("invalid identity-bound residue inspection"));
            }
            DeleteRecoveryRpcOperation::DiscoverBounded { max_entries, .. }
                if *max_entries == 0 || *max_entries > DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES =>
            {
                return Err(Status::invalid_argument("invalid bounded delete discovery entry limit"));
            }
            DeleteRecoveryRpcOperation::InspectBounded {
                transaction,
                max_entries,
                ..
            } if transaction.is_nil() || *max_entries == 0 || *max_entries > DELETE_RECOVERY_MAX_INSPECTION_ENTRIES => {
                return Err(Status::invalid_argument("invalid bounded delete inspection"));
            }
            DeleteRecoveryRpcOperation::Settle { transaction, action, .. }
                if !action.valid_residue_target(*transaction, false) =>
            {
                return Err(Status::invalid_argument("invalid delete residue settlement"));
            }
            DeleteRecoveryRpcOperation::ProbeLegacyDiscardGroup(request) if request.residue_group_disk_id().is_none() => {
                return Err(Status::invalid_argument("invalid bounded delete residue group"));
            }
            DeleteRecoveryRpcOperation::SettleBounded(request)
                if request.transaction.is_nil()
                    || !request.action.valid_residue_target(request.transaction, true)
                    || request.max_entries == 0
                    || request.max_entries > DELETE_RECOVERY_MAX_INSPECTION_ENTRIES =>
            {
                return Err(Status::invalid_argument("invalid bounded delete settlement"));
            }
            DeleteRecoveryRpcOperation::Discover { limit, .. } | DeleteRecoveryRpcOperation::DiscoverPrefix { limit, .. }
                if *limit == 0 || *limit > 256 =>
            {
                return Err(Status::invalid_argument("delete recovery page limit must be between 1 and 256"));
            }
            DeleteRecoveryRpcOperation::Inspect { transaction, .. }
            | DeleteRecoveryRpcOperation::Settle { transaction, .. }
            | DeleteRecoveryRpcOperation::TryPublishPrepared { transaction, .. }
            | DeleteRecoveryRpcOperation::TryFinishAndFinalizePrepared { transaction, .. }
                if transaction.is_nil() =>
            {
                return Err(Status::invalid_argument("delete transaction must be a non-nil UUID"));
            }
            DeleteRecoveryRpcOperation::TryPublishPrepared { object, .. }
            | DeleteRecoveryRpcOperation::TryFinishAndFinalizePrepared { object, .. }
                if object.starts_with('/') =>
            {
                return Err(Status::invalid_argument("prepared delete recovery requires a relative object key"));
            }
            DeleteRecoveryRpcOperation::TryPublishPreparedBatch { items, max_entries }
                if items.is_empty()
                    || items.len() > 1000
                    || max_entries.is_some_and(|limit| limit > DELETE_RECOVERY_MAX_INSPECTION_ENTRIES)
                    || items
                        .iter()
                        .any(|item| item.transaction.is_nil() || item.object.starts_with('/')) =>
            {
                return Err(Status::invalid_argument("invalid batched prepared delete publication"));
            }
            DeleteRecoveryRpcOperation::TryFinishAndFinalizePreparedBatch { items, max_entries }
                if items.is_empty()
                    || items.len() > 1000
                    || max_entries.is_some_and(|limit| limit > DELETE_RECOVERY_MAX_INSPECTION_ENTRIES)
                    || items
                        .iter()
                        .any(|item| item.transaction.is_nil() || item.object.starts_with('/')) =>
            {
                return Err(Status::invalid_argument("invalid batched prepared delete finalization"));
            }
            DeleteRecoveryRpcOperation::ApplyVersion { opts, .. } | DeleteRecoveryRpcOperation::ApplyVersions { opts, .. }
                if opts.old_data_dir.is_none_or(|transaction| transaction.is_nil())
                    || opts.undo_delete
                    || opts.undo_write
                    || opts.recursive
                    || opts.immediate
                    || opts.orphan_data_dir
                    || opts.expected_delete_marker.is_some()
                    || opts
                        .delete_recovery_bucket_incarnation
                        .is_some_and(|incarnation| incarnation.is_nil()) =>
            {
                return Err(Status::invalid_argument(
                    "recoverable delete requires a non-nil transaction and valid apply options",
                ));
            }
            DeleteRecoveryRpcOperation::ApplyVersion { object, .. } if object.starts_with('/') => {
                return Err(Status::invalid_argument("recoverable delete requires a relative object key"));
            }
            DeleteRecoveryRpcOperation::ApplyVersions { versions, .. }
                if versions.iter().any(|version| version.name.starts_with('/')) =>
            {
                return Err(Status::invalid_argument("recoverable delete requires relative object keys"));
            }
            _ => {}
        }
        let result = if let Some(disk) = self.find_disk(&request.disk).await? {
            match operation {
                DeleteRecoveryRpcOperation::Exists { object } => disk
                    .has_delete_transaction_evidence(&request.volume, &object)
                    .await
                    .map(|present| DeleteRecoveryRpcReply::Evidence { present }),
                DeleteRecoveryRpcOperation::InspectBucketEmpty => disk
                    .is_bucket_directory_empty(&request.volume)
                    .await
                    .map(|empty| DeleteRecoveryRpcReply::BucketEmpty { empty }),
                DeleteRecoveryRpcOperation::InspectOrphanDataDir { path } => disk
                    .is_plain_orphan_data_dir(&request.volume, &path)
                    .await
                    .map(|plain| DeleteRecoveryRpcReply::OrphanDataDir { plain }),
                DeleteRecoveryRpcOperation::ApplyVersion {
                    object,
                    file_info,
                    force_del_marker,
                    opts,
                } => disk
                    .delete_version_recoverable(&request.volume, &object, *file_info, force_del_marker, opts)
                    .await
                    .map(|()| DeleteRecoveryRpcReply::AppliedVersion),
                DeleteRecoveryRpcOperation::ApplyVersions { versions, opts } => {
                    let errors = disk.delete_versions_recoverable(&request.volume, versions, opts).await;
                    Ok(DeleteRecoveryRpcReply::AppliedVersions(
                        errors
                            .into_iter()
                            .map(|error| error.map(|error| error.peer_wire_code()))
                            .collect(),
                    ))
                }
                DeleteRecoveryRpcOperation::ProbeEmptyBoundedBatch { objects } => {
                    let volume = &request.volume;
                    let disk = &disk;
                    let probes = objects.into_iter().map(|(object, limit)| async move {
                        match disk.discover_delete_transactions_bounded(volume, &object, limit).await {
                            Ok(page) => (object, page.visited, page.complete && page.transactions.is_empty()),
                            Err(_) => (object, 0, false),
                        }
                    });
                    Ok(DeleteRecoveryRpcReply::ProbedEmptyBoundedBatch(
                        futures_util::future::join_all(probes).await,
                    ))
                }
                DeleteRecoveryRpcOperation::ListResidueOnDisk { disk_id, cursor, limit } => disk
                    .list_delete_residue_on_disk(&request.volume, disk_id, cursor, limit)
                    .await
                    .map(|page| DeleteRecoveryRpcReply::ListedResidueOnDisk { disk_id, page }),
                DeleteRecoveryRpcOperation::ReadResidueOnDisk {
                    object,
                    disk_id,
                    transaction,
                    max_entries,
                } => {
                    disk.read_delete_residue_on_disk(&request.volume, &object, disk_id, transaction, max_entries)
                        .await
                }
                DeleteRecoveryRpcOperation::ProbeLegacyDiscardGroup(operation) => disk
                    .probe_delete_residue_group_disk(&request.volume, operation)
                    .await
                    .map(|(disk_id, visited)| DeleteRecoveryRpcReply::LegacyDiscardGroupDisk { disk_id, visited }),
                DeleteRecoveryRpcOperation::ProbeLegacyDiscard => disk
                    .probe_delete_residue_disk(&request.volume)
                    .await
                    .map(|disk_id| DeleteRecoveryRpcReply::LegacyDiscardDisk { disk_id }),
                DeleteRecoveryRpcOperation::DiscoverBounded { object, max_entries } => disk
                    .discover_delete_transactions_bounded(&request.volume, &object, max_entries)
                    .await
                    .map(DeleteRecoveryRpcReply::DiscoveredBounded),
                DeleteRecoveryRpcOperation::DiscoverPrefix { prefix, cursor, limit } => disk
                    .discover_delete_prefix_transactions(&request.volume, &prefix, cursor, limit)
                    .await
                    .map(DeleteRecoveryRpcReply::Discovered),
                DeleteRecoveryRpcOperation::Discover { object, cursor, limit } => disk
                    .discover_delete_transactions(&request.volume, object.as_deref(), cursor, limit)
                    .await
                    .map(DeleteRecoveryRpcReply::Discovered),
                DeleteRecoveryRpcOperation::InspectBounded {
                    object,
                    transaction,
                    max_entries,
                } => disk
                    .inspect_delete_transaction_bounded(&request.volume, &object, transaction, max_entries)
                    .await
                    .map(DeleteRecoveryRpcReply::InspectedBounded),
                DeleteRecoveryRpcOperation::Inspect { object, transaction } => disk
                    .inspect_delete_transaction(&request.volume, &object, transaction)
                    .await
                    .map(DeleteRecoveryRpcReply::Inspected),
                DeleteRecoveryRpcOperation::SettleBounded(operation) => disk
                    .settle_delete_transaction_bounded(&request.volume, operation, None)
                    .await
                    .map(DeleteRecoveryRpcReply::SettledBounded),
                DeleteRecoveryRpcOperation::Settle {
                    object,
                    transaction,
                    expected_fingerprint,
                    action,
                } => disk
                    .settle_delete_transaction(&request.volume, &object, transaction, expected_fingerprint, action)
                    .await
                    .map(DeleteRecoveryRpcReply::Settled),
                DeleteRecoveryRpcOperation::TryPublishPrepared { object, transaction } => disk
                    .try_publish_prepared_delete_for_rpc(&request.volume, &object, transaction)
                    .await
                    .map(|opt| {
                        DeleteRecoveryRpcReply::TryPublishedPrepared(
                            opt.map(|(journal, sole, satisfied)| (Box::new(journal), sole, satisfied)),
                        )
                    }),
                DeleteRecoveryRpcOperation::TryFinishAndFinalizePrepared {
                    object,
                    transaction,
                    journal,
                } => disk
                    .try_finish_and_finalize_prepared_delete_for_rpc(&request.volume, &object, transaction, &journal)
                    .await
                    .map(DeleteRecoveryRpcReply::TryFinishedAndFinalizedPrepared),
                DeleteRecoveryRpcOperation::TryPublishPreparedBatch { items, max_entries } => {
                    disk.try_publish_prepared_delete_batch_for_rpc(&request.volume, items, max_entries)
                        .await
                }
                DeleteRecoveryRpcOperation::TryFinishAndFinalizePreparedBatch { items, max_entries } => {
                    disk.try_finish_and_finalize_prepared_delete_batch_for_rpc(&request.volume, items, max_entries)
                        .await
                }
            }
        } else {
            Err(DiskError::DiskNotFound)
        };
        match result {
            Ok(reply) => {
                let result = encode_msgpack_named(&reply, "delete recovery reply")
                    .map_err(|_| Status::internal("cannot encode delete recovery reply"))?;
                if result.len() > rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES {
                    return Err(Status::resource_exhausted("delete recovery reply exceeds payload limit"));
                }
                Ok(Response::new(RecoverDeleteTransactionResponse {
                    success: true,
                    protocol_version,
                    result: result.into(),
                    error: None,
                }))
            }
            Err(error) => Ok(Response::new(RecoverDeleteTransactionResponse {
                success: false,
                protocol_version,
                result: Bytes::new(),
                error: Some(error.into()),
            })),
        }
    }

    pub(super) async fn handle_settle_part_transaction(
        &self,
        request: Request<SettlePartTransactionRequest>,
    ) -> Result<Response<SettlePartTransactionResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_settle_part_transaction_request_body(request.get_ref()),
            "settle_part_transaction",
        )?;
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let action = if request.rollback {
                PartTransactionAction::Rollback
            } else {
                PartTransactionAction::Commit
            };
            match disk.settle_part_transaction(&request.volume, &request.path, action).await {
                Ok(()) => Ok(Response::new(SettlePartTransactionResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(SettlePartTransactionResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(SettlePartTransactionResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_check_parts(
        &self,
        request: Request<CheckPartsRequest>,
    ) -> Result<Response<CheckPartsResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let file_info = match serde_json::from_str::<FileInfo>(&request.file_info) {
                Ok(file_info) => file_info,
                Err(err) => {
                    return Ok(Response::new(CheckPartsResponse {
                        success: false,
                        check_parts_resp: "".to_string(),
                        error: Some(DiskError::other(format!("decode FileInfo failed: {err}")).into()),
                    }));
                }
            };
            match disk.check_parts(&request.volume, &request.path, &file_info).await {
                Ok(check_parts_resp) => {
                    let check_parts_resp = match serde_json::to_string(&check_parts_resp) {
                        Ok(check_parts_resp) => check_parts_resp,
                        Err(err) => {
                            return Ok(Response::new(CheckPartsResponse {
                                success: false,
                                check_parts_resp: String::new(),
                                error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                            }));
                        }
                    };
                    Ok(Response::new(CheckPartsResponse {
                        success: true,
                        check_parts_resp,
                        error: None,
                    }))
                }
                Err(err) => Ok(Response::new(CheckPartsResponse {
                    success: false,
                    check_parts_resp: "".to_string(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(CheckPartsResponse {
                success: false,
                check_parts_resp: "".to_string(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_read_parts(
        &self,
        request: Request<ReadPartsRequest>,
    ) -> Result<Response<ReadPartsResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.read_parts(&request.bucket, &request.paths).await {
                Ok(data) => {
                    let data = match rmp_serde::to_vec(&data) {
                        Ok(data) => data,
                        Err(err) => {
                            return Ok(Response::new(ReadPartsResponse {
                                success: false,
                                object_part_infos: Bytes::new(),
                                error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                            }));
                        }
                    };
                    Ok(Response::new(ReadPartsResponse {
                        success: true,
                        object_part_infos: Bytes::copy_from_slice(&data),
                        error: None,
                    }))
                }

                Err(err) => Ok(Response::new(ReadPartsResponse {
                    success: false,
                    object_part_infos: Bytes::new(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(ReadPartsResponse {
                success: false,
                object_part_infos: Bytes::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_verify_file(
        &self,
        request: Request<VerifyFileRequest>,
    ) -> Result<Response<VerifyFileResponse>, Status> {
        let request = request.into_inner();
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let file_info = match serde_json::from_str::<FileInfo>(&request.file_info) {
                Ok(file_info) => file_info,
                Err(err) => {
                    return Ok(Response::new(VerifyFileResponse {
                        success: false,
                        check_parts_resp: "".to_string(),
                        error: Some(DiskError::other(format!("decode FileInfo failed: {err}")).into()),
                    }));
                }
            };
            match disk.verify_file(&request.volume, &request.path, &file_info).await {
                Ok(check_parts_resp) => {
                    let check_parts_resp = match serde_json::to_string(&check_parts_resp) {
                        Ok(check_parts_resp) => check_parts_resp,
                        Err(err) => {
                            return Ok(Response::new(VerifyFileResponse {
                                success: false,
                                check_parts_resp: String::new(),
                                error: Some(DiskError::other(format!("encode data failed: {err}")).into()),
                            }));
                        }
                    };
                    Ok(Response::new(VerifyFileResponse {
                        success: true,
                        check_parts_resp,
                        error: None,
                    }))
                }
                Err(err) => Ok(Response::new(VerifyFileResponse {
                    success: false,
                    check_parts_resp: "".to_string(),
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(VerifyFileResponse {
                success: false,
                check_parts_resp: "".to_string(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        if !request.get_ref().scanner_publication_lease_token.is_empty() {
            let has_body_digest = request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value != "UNSIGNED-PAYLOAD");
            if !has_body_digest {
                return Err(Status::permission_denied("scanner publication lease delete requires a body-bound digest"));
            }
        }
        verify_disk_mutation_digest(&request, rustfs_protos::canonical_delete_request_body(request.get_ref()), "delete")?;
        #[cfg(feature = "e2e-test-hooks")]
        let request_id = super::e2e_rpc_delay::request_id(&request);
        let request = request.into_inner();
        if !request.bucket_incarnation_id.is_empty() {
            if !request.scanner_publication_lease_token.is_empty() {
                return Err(Status::invalid_argument("heal incarnation and scanner lease cannot be combined"));
            }
            let expected = Uuid::from_slice(&request.bucket_incarnation_id)
                .ok()
                .filter(|id| !id.is_nil())
                .ok_or_else(|| Status::invalid_argument("bucket incarnation must be a non-nil UUID"))?;
            let LocalMutationTarget::Ready(store) = self.local_mutation_target() else {
                return Err(Status::failed_precondition("bucket heal requires a ready storage instance"));
            };
            let value = serde_json::from_str::<DeleteOptions>(&request.options)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::Delete,
                &request.volume,
                &request.path,
                request_id.as_deref(),
            )
            .await;
            let result = store
                .delete_local_path_at_incarnation(&request.disk, (&request.volume, &request.path), value, expected)
                .await;
            return Ok(Response::new(DeleteResponse {
                success: result.is_ok(),
                error: result.err().map(Into::into),
            }));
        }
        if let Some(disk) = self.find_disk(&request.disk).await? {
            let options = match serde_json::from_str::<DeleteOptions>(&request.options) {
                Ok(options) => options,
                Err(err) => {
                    return Ok(Response::new(DeleteResponse {
                        success: false,
                        error: Some(DiskError::other(format!("decode DeleteOptions failed: {err}")).into()),
                    }));
                }
            };
            let scanner_publication_lease_token = if request.scanner_publication_lease_token.is_empty() {
                None
            } else {
                let token = Uuid::from_slice(&request.scanner_publication_lease_token)
                    .map_err(|_| Status::invalid_argument("scanner publication lease token must be a UUID"))?;
                if token.is_nil() {
                    return Err(Status::invalid_argument("scanner publication lease token must not be nil"));
                }
                Some(token)
            };
            // The target-side guard spans the complete delete operation. A
            // lease expiry or movement transition cannot occur between this
            // validation and the disk delete linearization point.
            let scanner_publication_lease_guard: Option<Arc<dyn Send + Sync>> =
                if let Some(token) = scanner_publication_lease_token {
                    let Some(store) = self.resolve_object_store() else {
                        return Ok(Response::new(DeleteResponse {
                            success: false,
                            error: Some(DiskError::other("scanner publication lease owner is unavailable").into()),
                        }));
                    };
                    match store.acquire_scanner_publication_lease_guard(token).await {
                        Ok(guard) => Some(guard as Arc<dyn Send + Sync>),
                        Err(err) => {
                            return Ok(Response::new(DeleteResponse {
                                success: false,
                                error: Some(DiskError::other(err.to_string()).into()),
                            }));
                        }
                    }
                } else {
                    None
                };
            #[cfg(feature = "e2e-test-hooks")]
            super::e2e_rpc_delay::disk(
                super::e2e_rpc_delay::Method::Delete,
                &request.volume,
                &request.path,
                request_id.as_deref(),
            )
            .await;
            match disk
                .delete_with_scanner_publication_lease_and_guard(
                    &request.volume,
                    &request.path,
                    options,
                    scanner_publication_lease_token,
                    scanner_publication_lease_guard,
                )
                .await
            {
                Ok(_) => Ok(Response::new(DeleteResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => Ok(Response::new(DeleteResponse {
                    success: false,
                    error: Some(err.into()),
                })),
            }
        } else {
            Ok(Response::new(DeleteResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_write_all(&self, request: Request<WriteAllRequest>) -> Result<Response<WriteAllResponse>, Status> {
        let _duration = InternodeRpcDurationGuard::handler(INTERNODE_OPERATION_GRPC_WRITE_ALL);
        verify_disk_mutation_digest(&request, rustfs_protos::canonical_write_all_request_body(request.get_ref()), "write_all")?;
        let request = request.into_inner();
        let data_len = request.data.len();
        let metrics = runtime_sources::current_internode_metrics();
        metrics.record_incoming_request_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_WRITE_ALL,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
        );
        metrics.record_recv_bytes_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_WRITE_ALL,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
            data_len,
        );
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.write_all(&request.volume, &request.path, request.data).await {
                Ok(_) => Ok(Response::new(WriteAllResponse {
                    success: true,
                    error: None,
                })),
                Err(err) => {
                    metrics.record_error_for_operation_and_backend(
                        INTERNODE_OPERATION_GRPC_WRITE_ALL,
                        INTERNODE_TRANSPORT_BACKEND_GRPC,
                    );
                    Ok(Response::new(WriteAllResponse {
                        success: false,
                        error: Some(err.into()),
                    }))
                }
            }
        } else {
            metrics.record_error_for_operation_and_backend(INTERNODE_OPERATION_GRPC_WRITE_ALL, INTERNODE_TRANSPORT_BACKEND_GRPC);
            Ok(Response::new(WriteAllResponse {
                success: false,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_write_format_control(
        &self,
        request: Request<WriteFormatControlRequest>,
    ) -> Result<Response<WriteAllResponse>, Status> {
        let _duration = InternodeRpcDurationGuard::handler(INTERNODE_OPERATION_GRPC_WRITE_ALL);
        let canonical = rustfs_protos::canonical_write_format_control_request_body(request.get_ref())
            .map_err(|_| Status::invalid_argument("format control request length cannot be represented"))?;
        verify_tonic_canonical_body_digest(&request, &canonical)
            .map_err(|_| Status::permission_denied("format control requires a signed canonical body"))?;
        validate_format_control_path(&request.get_ref().path)
            .map_err(|_| Status::invalid_argument("unsupported format control filename"))?;
        let request = request.into_inner();
        let metrics = runtime_sources::current_internode_metrics();
        metrics.record_incoming_request_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_WRITE_ALL,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
        );
        metrics.record_recv_bytes_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_WRITE_ALL,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
            request.data.len(),
        );
        let target = self.local_mutation_target();
        let result = target
            .write_local_format_control(&request.disk, &request.path, request.data)
            .await;
        match result {
            Ok(()) => Ok(Response::new(WriteAllResponse {
                success: true,
                error: None,
            })),
            Err(error) => {
                metrics
                    .record_error_for_operation_and_backend(INTERNODE_OPERATION_GRPC_WRITE_ALL, INTERNODE_TRANSPORT_BACKEND_GRPC);
                Ok(Response::new(WriteAllResponse {
                    success: false,
                    error: Some(error.into()),
                }))
            }
        }
    }

    pub(super) async fn handle_compare_and_update_file(
        &self,
        request: Request<CompareAndUpdateFileRequest>,
    ) -> Result<Response<CompareAndUpdateFileResponse>, Status> {
        verify_disk_mutation_digest(
            &request,
            rustfs_protos::canonical_compare_and_update_file_request_body(request.get_ref()),
            "compare_and_update_file",
        )?;
        let request = request.into_inner();
        let data_len = request
            .expected
            .as_ref()
            .map_or(0, Bytes::len)
            .saturating_add(request.replacement.as_ref().map_or(0, Bytes::len));
        let metrics = runtime_sources::current_internode_metrics();
        metrics.record_incoming_request_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
        );
        metrics.record_recv_bytes_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
            data_len,
        );
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk
                .compare_and_update_file(&request.volume, &request.path, request.expected, request.replacement)
                .await
            {
                Ok(outcome) => Ok(Response::new(CompareAndUpdateFileResponse {
                    success: true,
                    outcome: match outcome {
                        ConditionalFileUpdate::Updated => CompareAndUpdateFileOutcome::CompareAndUpdateFileUpdated as i32,
                        ConditionalFileUpdate::Missing => CompareAndUpdateFileOutcome::CompareAndUpdateFileMissing as i32,
                        ConditionalFileUpdate::Mismatch => CompareAndUpdateFileOutcome::CompareAndUpdateFileMismatch as i32,
                    },
                    error: None,
                })),
                Err(err) => {
                    metrics.record_error_for_operation_and_backend(
                        INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
                        INTERNODE_TRANSPORT_BACKEND_GRPC,
                    );
                    Ok(Response::new(CompareAndUpdateFileResponse {
                        success: false,
                        outcome: CompareAndUpdateFileOutcome::CompareAndUpdateFileUnspecified as i32,
                        error: Some(err.into()),
                    }))
                }
            }
        } else {
            metrics.record_error_for_operation_and_backend(
                INTERNODE_OPERATION_GRPC_COMPARE_AND_UPDATE_FILE,
                INTERNODE_TRANSPORT_BACKEND_GRPC,
            );
            Ok(Response::new(CompareAndUpdateFileResponse {
                success: false,
                outcome: CompareAndUpdateFileOutcome::CompareAndUpdateFileUnspecified as i32,
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }

    pub(super) async fn handle_read_all(&self, request: Request<ReadAllRequest>) -> Result<Response<ReadAllResponse>, Status> {
        let _duration = InternodeRpcDurationGuard::handler(INTERNODE_OPERATION_GRPC_READ_ALL);
        debug!("read all");

        let request = request.into_inner();
        let metrics = runtime_sources::current_internode_metrics();
        metrics.record_incoming_request_for_operation_and_backend(
            INTERNODE_OPERATION_GRPC_READ_ALL,
            INTERNODE_TRANSPORT_BACKEND_GRPC,
        );
        if let Some(disk) = self.find_disk(&request.disk).await? {
            match disk.read_all(&request.volume, &request.path).await {
                Ok(data) => {
                    metrics.record_sent_bytes_for_operation_and_backend(
                        INTERNODE_OPERATION_GRPC_READ_ALL,
                        INTERNODE_TRANSPORT_BACKEND_GRPC,
                        data.len(),
                    );
                    Ok(Response::new(ReadAllResponse {
                        success: true,
                        data,
                        error: None,
                    }))
                }
                Err(err) => {
                    metrics.record_error_for_operation_and_backend(
                        INTERNODE_OPERATION_GRPC_READ_ALL,
                        INTERNODE_TRANSPORT_BACKEND_GRPC,
                    );
                    Ok(Response::new(ReadAllResponse {
                        success: false,
                        data: Bytes::new(),
                        error: Some(err.into()),
                    }))
                }
            }
        } else {
            metrics.record_error_for_operation_and_backend(INTERNODE_OPERATION_GRPC_READ_ALL, INTERNODE_TRANSPORT_BACKEND_GRPC);
            Ok(Response::new(ReadAllResponse {
                success: false,
                data: Bytes::new(),
                error: Some(DiskError::other("cannot find disk".to_string()).into()),
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DeleteOptions, INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION, INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
        InternodeRpcDurationGuard, compat_response_json, decode_delete_versions_request_versions, decode_msgpack_or_json,
        decode_multipart_rename_request_file_info, decode_rename_data_request_file_info,
        encode_batch_read_version_response_payloads, encode_delete_versions_errors, encode_file_info_msgpack, encode_msgpack,
        encode_msgpack_named, encode_read_multiple_response_payloads, encode_rename_data_response_payloads,
        rejects_legacy_delete_transaction,
    };
    use crate::storage::DiskError;
    use crate::storage::rpc::node_service::make_server;
    use crate::storage::storage_api::ReadMultipleResp;
    use crate::storage::storage_api::RenameDataResp;
    use crate::storage::storage_api::rpc_consumer::node_service::BatchReadVersionResp;
    use rustfs_filemeta::{FileInfo, FileInfoVersions};
    use rustfs_io_metrics::internode_metrics::global_internode_metrics;
    use rustfs_protos::proto_gen::node_service::{DeleteVersionsRequest, ReadVersionRequest};
    use serde::{Deserialize, Serialize};
    use serial_test::serial;
    use tonic::Request;
    use uuid::Uuid;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct SamplePayload {
        name: String,
        count: u32,
    }

    fn delete_versions_group(name: &str) -> FileInfoVersions {
        FileInfoVersions {
            volume: "bucket".to_string(),
            name: name.to_string(),
            versions: vec![FileInfo {
                name: name.to_string(),
                version_id: Some(Uuid::from_u128(1)),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn delete_versions_msgpack_only_decodes_every_binary_item() {
        let groups = [delete_versions_group("first"), delete_versions_group("second")];
        let request = DeleteVersionsRequest {
            versions_bin: groups
                .iter()
                .map(|group| {
                    encode_msgpack_named(group, "FileInfoVersions")
                        .expect("encode delete group")
                        .into()
                })
                .collect(),
            ..Default::default()
        };

        let decoded = decode_delete_versions_request_versions(&request).expect("decode msgpack-only batch");
        assert_eq!(decoded.len(), groups.len());
        for (actual, expected) in decoded.iter().zip(&groups) {
            assert_eq!(actual.name, expected.name);
            assert_eq!(actual.versions, expected.versions);
        }
    }

    #[test]
    fn delete_versions_msgpack_list_controls_length_and_values_with_legacy_json_present() {
        for json_count in [0, 1, 2, 3] {
            let request = DeleteVersionsRequest {
                versions: vec!["invalid legacy JSON".to_string(); json_count],
                versions_bin: ["first", "second"]
                    .iter()
                    .map(|name| {
                        encode_msgpack_named(&delete_versions_group(name), "FileInfoVersions")
                            .expect("encode binary delete group")
                            .into()
                    })
                    .collect(),
                ..Default::default()
            };

            let decoded = decode_delete_versions_request_versions(&request).expect("binary batch must take precedence");
            assert_eq!(decoded.iter().map(|group| group.name.as_str()).collect::<Vec<_>>(), ["first", "second"]);
        }
    }

    #[test]
    fn delete_versions_json_only_preserves_legacy_batch() {
        let groups = [delete_versions_group("first"), delete_versions_group("second")];
        let request = DeleteVersionsRequest {
            versions: groups
                .iter()
                .map(|group| serde_json::to_string(group).expect("encode legacy delete group"))
                .collect(),
            ..Default::default()
        };

        let decoded = decode_delete_versions_request_versions(&request).expect("decode legacy JSON batch");
        assert_eq!(decoded.len(), groups.len());
        for (actual, expected) in decoded.iter().zip(&groups) {
            assert_eq!(actual.name, expected.name);
            assert_eq!(actual.versions, expected.versions);
        }
    }

    #[test]
    fn delete_versions_invalid_binary_item_never_uses_valid_json() {
        let json = serde_json::to_string(&delete_versions_group("legacy")).expect("encode legacy group");
        for invalid in [bytes::Bytes::new(), bytes::Bytes::from_static(b"invalid-msgpack")] {
            let request = DeleteVersionsRequest {
                versions: vec![json.clone(), json.clone()],
                versions_bin: vec![
                    encode_msgpack_named(&delete_versions_group("first"), "FileInfoVersions")
                        .expect("encode valid first group")
                        .into(),
                    invalid,
                ],
                ..Default::default()
            };

            assert!(
                decode_delete_versions_request_versions(&request).is_err(),
                "malformed binary batch must fail"
            );
        }
    }

    #[test]
    fn delete_versions_invalid_json_only_batch_fails_and_empty_batch_stays_empty() {
        let invalid = DeleteVersionsRequest {
            versions: vec!["invalid JSON".to_string()],
            ..Default::default()
        };
        assert!(decode_delete_versions_request_versions(&invalid).is_err());
        assert!(
            decode_delete_versions_request_versions(&DeleteVersionsRequest::default())
                .expect("empty legacy batch")
                .is_empty()
        );
    }

    #[test]
    fn legacy_delete_transaction_policy_preserves_rollback_and_internal_maintenance() {
        let mut opts = DeleteOptions {
            old_data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        assert!(rejects_legacy_delete_transaction("bucket", &opts));
        assert!(!rejects_legacy_delete_transaction(".rustfs.sys", &opts));
        assert!(!rejects_legacy_delete_transaction(".rustfs.sys/tmp", &opts));
        assert!(!rejects_legacy_delete_transaction(".minio.sys", &opts));
        opts.undo_write = true;
        assert!(!rejects_legacy_delete_transaction("bucket", &opts));
        opts.undo_write = false;
        opts.recoverable_delete = true;
        assert!(!rejects_legacy_delete_transaction("bucket", &opts));
        opts.recoverable_delete = false;
        opts.old_data_dir = None;
        assert!(!rejects_legacy_delete_transaction("bucket", &opts));
    }

    #[test]
    fn response_compat_send_sites_keep_manifest_json_encoders() {
        // Rolling-upgrade contract (rustfs-protos compat manifest): every
        // dual-write response field must keep producing its JSON side with the
        // exact encoder the manifest pins. The manifest itself is pinned
        // against node.proto by tests in rustfs-protos; this test keeps the
        // send-site assertion in the crate that owns the source file.
        let source = rustfs_protos::compat_manifest::production_source(include_str!("disk.rs"), "disk.rs");

        for send_site in rustfs_protos::compat_manifest::RESPONSE_COMPAT_SEND_SITES {
            assert!(
                source.contains(send_site.json_encoder),
                "{}.{} must keep its manifest encoder: {}",
                send_site.field.message,
                send_site.field.json_field,
                send_site.json_encoder
            );
        }
    }

    #[test]
    fn delete_versions_response_dual_writes_typed_item_errors() {
        let raw_not_found = super::DiskError::Io(std::io::Error::from(std::io::ErrorKind::NotFound));
        let (errors, item_errors) = encode_delete_versions_errors(vec![Some(raw_not_found), None]);

        assert!(errors[0].starts_with("io error "));
        assert!(errors[1].is_empty());
        assert_eq!(item_errors[0].code, super::DiskError::FileNotFound.to_u32());
        assert_eq!(item_errors[0].error_info, errors[0]);
        assert_eq!(item_errors[1].code, 0);
    }

    #[tokio::test]
    #[serial]
    async fn handle_read_version_records_attribution_for_missing_disk() {
        let metrics = global_internode_metrics();
        let previous_stage_metrics = rustfs_io_metrics::get_stage_metrics_enabled();
        metrics.reset_for_test();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        let response = make_server()
            .handle_read_version(Request::new(ReadVersionRequest {
                disk: "missing-disk".to_string(),
                volume: "bucket".to_string(),
                path: "object".to_string(),
                version_id: String::new(),
                opts: String::new(),
                opts_bin: Vec::new().into(),
            }))
            .await
            .expect("ReadVersion handler should return a response")
            .into_inner();

        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_stage_metrics);
        let snapshot = metrics.snapshot();
        assert!(!response.success);
        assert_eq!(snapshot.incoming_requests_total, 1);
        assert_eq!(snapshot.errors_total, 1);
        assert!(snapshot.recv_bytes_total > 0);
        metrics.reset_for_test();
    }

    #[test]
    fn unary_duration_guard_records_read_multiple_and_batch_operations() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            for operation in [
                INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
                INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION,
            ] {
                rustfs_io_metrics::internode_metrics::global_internode_metrics().record_duration_for_operation_and_backend(
                    operation,
                    super::INTERNODE_TRANSPORT_BACKEND_GRPC,
                    std::time::Duration::from_secs(1),
                );
                drop(InternodeRpcDurationGuard::handler(operation));
            }
        });

        let entries = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(composite, _, _, _)| {
                matches!(
                    composite.key().name(),
                    "rustfs_system_network_internode_operation_duration_ms"
                        | "rustfs_system_network_internode_operation_server_duration_ms"
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            entries.len(),
            4,
            "client RTT and server latency must have distinct series for each operation"
        );
        for (composite, _, _, value) in entries {
            let operation = composite
                .key()
                .labels()
                .find(|label| label.key() == "operation")
                .map(|label| label.value().to_string())
                .expect("duration metric should carry an operation label");
            assert!(
                operation == INTERNODE_OPERATION_GRPC_READ_MULTIPLE || operation == INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION
            );
            match value {
                DebugValue::Histogram(samples) => {
                    assert_eq!(samples.len(), 1, "client RTT and server latency must not share a histogram");
                    if composite.key().name() == "rustfs_system_network_internode_operation_duration_ms" {
                        assert_eq!(samples[0].0, 1000.0);
                    }
                }
                other => panic!("duration metric must be a histogram, got {other:?}"),
            }
        }
    }

    #[test]
    #[serial]
    fn format_control_handler_metrics_count_admitted_payload_once() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_protos::proto_gen::node_service::WriteFormatControlRequest;
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let enabled = rustfs_io_metrics::metrics_enabled();
        rustfs_io_metrics::set_metrics_enabled(true);
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("handler metrics runtime");
            runtime.block_on(async {
                let server = make_server();
                let message = WriteFormatControlRequest {
                    disk: "missing-format-target".into(),
                    path: "format.json.bootstrap".into(),
                    data: bytes::Bytes::from_static(b"format-plan"),
                };
                let mut request = Request::new(message.clone());
                let canonical =
                    rustfs_protos::canonical_write_format_control_request_body(request.get_ref()).expect("canonical control");
                crate::storage::storage_api::set_tonic_canonical_body_digest(&mut request, &canonical).expect("control digest");
                request
                    .metadata_mut()
                    .insert("x-rustfs-rpc-auth-version", "2".parse().expect("v2 header"));
                let response = server
                    .handle_write_format_control(request)
                    .await
                    .expect("typed target failure")
                    .into_inner();
                assert!(!response.success);
                let error = server
                    .handle_write_format_control(Request::new(message))
                    .await
                    .expect_err("unsigned control rejection");
                assert_eq!(error.code(), tonic::Code::PermissionDenied);
            });
        });
        rustfs_io_metrics::set_metrics_enabled(enabled);
        let entries = snapshotter.snapshot().into_vec();
        let value = |name: &str| {
            &entries
                .iter()
                .find(|(key, _, _, _)| {
                    key.key().name() == name
                        && key
                            .key()
                            .labels()
                            .any(|label| label.key() == "operation" && label.value() == "grpc_write_all")
                })
                .expect("format-control handler metric")
                .3
        };
        for (name, expected) in [
            ("rustfs_system_network_internode_operation_requests_incoming_total", 1),
            ("rustfs_system_network_internode_operation_recv_bytes_total", 11),
            ("rustfs_system_network_internode_operation_errors_total", 1),
        ] {
            assert!(matches!(value(name), DebugValue::Counter(count) if *count == expected), "{name}");
        }
        assert!(
            matches!(value("rustfs_system_network_internode_operation_server_duration_ms"), DebugValue::Histogram(samples) if samples.len() == 2)
        );
        assert!(
            matches!(value("rustfs_system_network_internode_rpc_active"), DebugValue::Gauge(active) if active.into_inner() == 0.0)
        );
        assert!(
            entries
                .iter()
                .all(|(key, _, _, _)| key.key().name() != "rustfs_system_network_internode_operation_duration_ms")
        );
    }

    #[test]
    #[serial]
    fn handlers_record_duration_on_missing_disk_errors() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_protos::proto_gen::node_service::{
            BatchReadVersionRequest, ReadAllRequest, ReadMultipleRequest, WriteAllRequest,
        };

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("handler-level metrics test runtime");
            runtime.block_on(async {
                let server = make_server();
                let read_multiple = server
                    .handle_read_multiple(Request::new(ReadMultipleRequest {
                        disk: "missing-disk".to_owned(),
                        read_multiple_req: String::new(),
                        read_multiple_req_bin: Vec::new().into(),
                    }))
                    .await
                    .expect("ReadMultiple handler should return a response")
                    .into_inner();
                assert!(!read_multiple.success);

                let batch_read_version = server
                    .handle_batch_read_version(Request::new(BatchReadVersionRequest {
                        disk: "missing-disk".to_owned(),
                        batch_read_version_req: String::new(),
                        batch_read_version_req_bin: Vec::new().into(),
                    }))
                    .await
                    .expect("BatchReadVersion handler should return a response")
                    .into_inner();
                assert!(!batch_read_version.success);
                let read_all = server
                    .handle_read_all(Request::new(ReadAllRequest {
                        disk: "missing-disk".to_owned(),
                        volume: "bucket".to_owned(),
                        path: "key".to_owned(),
                    }))
                    .await
                    .expect("ReadAll failure response")
                    .into_inner();
                assert!(!read_all.success);
                let write_all = server
                    .handle_write_all(Request::new(WriteAllRequest {
                        disk: "missing-disk".to_owned(),
                        volume: "bucket".to_owned(),
                        path: "key".to_owned(),
                        data: bytes::Bytes::new(),
                    }))
                    .await;
                assert!(!write_all.is_ok_and(|response| response.into_inner().success));
            });
        });

        let entries = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(composite, _, _, _)| {
                composite.key().name() == "rustfs_system_network_internode_operation_server_duration_ms"
            })
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 4);
        for (composite, _, _, value) in entries {
            let operation = composite
                .key()
                .labels()
                .find(|label| label.key() == "operation")
                .map(|label| label.value().to_string())
                .expect("handler duration metric should carry an operation label");
            assert!(
                [
                    INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
                    INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION,
                    rustfs_io_metrics::internode_metrics::INTERNODE_OPERATION_GRPC_READ_ALL,
                    rustfs_io_metrics::internode_metrics::INTERNODE_OPERATION_GRPC_WRITE_ALL,
                ]
                .contains(&operation.as_str())
            );
            assert!(matches!(value, DebugValue::Histogram(samples) if !samples.is_empty()));
        }
    }

    #[test]
    fn decode_msgpack_or_json_prefers_binary_payload() {
        let payload = SamplePayload {
            name: "rustfs".to_string(),
            count: 3,
        };

        let binary = encode_msgpack(&payload, "SamplePayload").unwrap();
        let before = global_internode_metrics().msgpack_json_decode_total_for_test();
        let decoded =
            decode_msgpack_or_json::<SamplePayload>(&binary, r#"{"name":"ignored","count":1}"#, "SamplePayload").unwrap();
        let after = global_internode_metrics().msgpack_json_decode_total_for_test();

        assert_eq!(decoded, payload);
        assert!(after > before, "successful request msgpack decode should increment traffic metrics");
    }

    #[test]
    fn decode_msgpack_or_json_falls_back_to_json() {
        let before = global_internode_metrics().msgpack_json_decode_total_for_test();
        let decoded = decode_msgpack_or_json::<SamplePayload>(&[], r#"{"name":"compat","count":7}"#, "SamplePayload").unwrap();
        let after = global_internode_metrics().msgpack_json_decode_total_for_test();

        assert_eq!(
            decoded,
            SamplePayload {
                name: "compat".to_string(),
                count: 7,
            }
        );
        assert!(after > before, "successful request JSON fallback decode should increment traffic metrics");
    }

    fn with_internode_msgpack_env<R>(vars: [(&'static str, Option<&'static str>); 2], f: impl FnOnce() -> R) -> R {
        temp_env::with_vars(vars, || {
            rustfs_protos::reset_internode_rpc_msgpack_only_cache();
            let result = f();
            rustfs_protos::reset_internode_rpc_msgpack_only_cache();
            result
        })
    }

    #[test]
    fn compat_response_json_keeps_json_when_msgpack_only_lacks_fleet_confirmation() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let payload = SamplePayload {
                    name: "legacy-json".to_string(),
                    count: 9,
                };
                let json = compat_response_json(&payload, false).expect("compat response json should encode");

                assert!(!json.is_empty(), "old JSON clients must remain compatible without fleet confirmation");
                assert_eq!(json, serde_json::to_string(&payload).expect("json should encode"));
            },
        );
    }

    #[test]
    fn compat_response_json_omits_json_only_after_fleet_confirmation() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let payload = SamplePayload {
                    name: "msgpack-only".to_string(),
                    count: 10,
                };
                let json = compat_response_json(&payload, false).expect("compat response json should encode");

                assert!(json.is_empty(), "msgpack-only may empty JSON only after explicit fleet confirmation");
            },
        );
    }

    #[test]
    fn compat_response_json_restores_json_when_either_msgpack_only_gate_is_removed() {
        let payload = SamplePayload {
            name: "rollback".to_string(),
            count: 12,
        };

        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let json = compat_response_json(&payload, false).expect("compat response json should encode");

                assert!(json.is_empty(), "both gates should enter msgpack-only response mode");
            },
        );

        for vars in [
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("false")),
            ],
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("false")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
        ] {
            with_internode_msgpack_env(vars, || {
                let json = compat_response_json(&payload, false).expect("compat response json should encode");

                assert!(!json.is_empty(), "removing either gate should restore old-peer JSON compatibility");
                assert_eq!(json, serde_json::to_string(&payload).expect("json should encode"));
            });
        }
    }

    #[test]
    fn compat_response_json_omits_json_for_msgpack_capable_request_without_fleet_gate() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let payload = SamplePayload {
                    name: "request-local-bin".to_string(),
                    count: 13,
                };
                let json = compat_response_json(&payload, true).expect("compat response json should encode");

                assert!(json.is_empty(), "a request-local msgpack payload may receive a bin-only response");
            },
        );
    }

    #[test]
    fn compat_response_json_keeps_json_for_legacy_json_request() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let payload = SamplePayload {
                    name: "legacy-request-json".to_string(),
                    count: 14,
                };
                let json = compat_response_json(&payload, false).expect("compat response json should encode");

                assert!(!json.is_empty(), "legacy JSON-only callers must keep receiving response JSON");
                assert_eq!(json, serde_json::to_string(&payload).expect("json should encode"));
            },
        );
    }

    #[test]
    fn rename_data_response_payloads_follow_successful_request_codec() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let response = RenameDataResp::default();
                let file_info = FileInfo::default();
                let legacy_file_info_json = serde_json::to_string(&file_info).expect("FileInfo JSON should encode");
                let legacy_request = decode_rename_data_request_file_info(&[], &legacy_file_info_json)
                    .expect("legacy FileInfo JSON should decode");

                let (legacy_json, legacy_bin) = encode_rename_data_response_payloads(&response, legacy_request.from_msgpack)
                    .expect("legacy response payloads should encode");
                assert!(!legacy_json.is_empty(), "JSON-only requests must retain response JSON");
                assert!(!legacy_bin.is_empty(), "all callers must receive response msgpack");

                let file_info_bin = encode_file_info_msgpack(&file_info).expect("FileInfo msgpack should encode");
                let msgpack_request = decode_rename_data_request_file_info(&file_info_bin, &legacy_file_info_json)
                    .expect("FileInfo msgpack should decode");
                let (msgpack_json, msgpack_bin) = encode_rename_data_response_payloads(&response, msgpack_request.from_msgpack)
                    .expect("msgpack response payloads should encode");
                assert!(msgpack_json.is_empty(), "successfully decoded msgpack requests may omit response JSON");
                let decoded: RenameDataResp =
                    rmp_serde::from_slice(&msgpack_bin).expect("response msgpack should remain decodable");
                assert_eq!(decoded.old_data_dir, response.old_data_dir);
                assert_eq!(decoded.rollback_data_dir, response.rollback_data_dir);
                assert_eq!(decoded.cleanup_data_dir, response.cleanup_data_dir);
                assert_eq!(decoded.sign, response.sign);
                assert_eq!(decoded.old_current_size, response.old_current_size);

                let error = match decode_rename_data_request_file_info(b"not-msgpack", &legacy_file_info_json) {
                    Ok(_) => panic!("malformed request msgpack must fail closed before response negotiation"),
                    Err(error) => error,
                };
                assert!(error.to_string().contains("decode FileInfo msgpack failed"), "unexpected error: {error}");
            },
        );
    }

    #[test]
    fn directory_segment_batch_only_shares_ordinary_multi_disk_staging() {
        let tmp = super::RUSTFS_META_TMP_BUCKET;
        let sys = super::RUSTFS_META_BUCKET;
        let key = "__rustfs_dir_internal__/example";
        let mut items = vec![
            (0, "disk0".to_owned(), FileInfo::default()),
            (3, "disk1".to_owned(), FileInfo::default()),
        ];
        assert!(super::directory_batch_can_share(tmp, sys, key, &items));
        assert!(!super::directory_batch_can_share(tmp, sys, key, &items[..1]));
        assert!(!super::directory_batch_can_share(tmp, "bucket", key, &items));
        assert!(!super::directory_batch_can_share(tmp, sys, "s3express/state.json", &items));
        assert!(!super::directory_batch_can_share("source", sys, key, &items));
        items[1].2.deleted = true;
        assert!(!super::directory_batch_can_share(tmp, sys, key, &items));
        items[1].2.deleted = false;
        items[0].2.set_healing();
        assert!(!super::directory_batch_can_share(tmp, sys, key, &items));
    }

    #[test]
    fn directory_checkpoint_read_version_reserves_the_inline_shard_without_changing_wire_bytes() {
        let mut request = ReadVersionRequest {
            volume: super::RUSTFS_META_BUCKET.into(),
            path: "s3express/state.json".into(),
            ..Default::default()
        };
        let mut info = FileInfo {
            size: i64::MAX,
            ..Default::default()
        };
        for len in [0, 2048, 32 * 1024, 128 * 1024] {
            info.data = (len != 0).then(|| vec![0xfe; len].into());
            let original = encode_file_info_msgpack(&info).expect("original encoder");
            let encoded = super::encode_read_version_file_info(&request, &info).expect("checkpoint encoder");
            assert_eq!(encoded, original);
            let reserved = super::FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT + len;
            assert_eq!(encoded.capacity(), Vec::<u8>::with_capacity(reserved).capacity());
        }
        let original = encode_file_info_msgpack(&info).expect("original encoder");
        for (volume, path) in [
            ("ordinary-bucket", "s3express/state.json"),
            (super::RUSTFS_META_BUCKET, "s3express/state.json.old"),
            (super::RUSTFS_META_BUCKET, "pool.bin"),
        ] {
            request.volume = volume.into();
            request.path = path.into();
            let encoded = super::encode_read_version_file_info(&request, &info).expect("unchanged response");
            assert_eq!(encoded, original);
            assert_eq!(encoded.capacity(), original.capacity());
        }
    }

    #[test]
    fn rename_data_inline_object_data_decodes_from_every_sender_encoding() {
        let mut file_info = FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            size: 256 * 1024,
            ..Default::default()
        };
        let inline: Vec<u8> = (0..128 * 1024).map(|index| (index % 251) as u8).collect();
        file_info.data = Some(inline.clone().into());
        let json = file_info.to_json_string_fast().expect("legacy FileInfo JSON should encode");
        let binary = encode_file_info_msgpack(&file_info).expect("FileInfo msgpack should encode");

        // Previous senders dual-write; JSON-only senders predate `file_info_bin`; current senders
        // leave JSON empty for a peer that proved it decodes the binary field first.
        for (sender, binary, json, from_msgpack) in [
            ("dual-write", binary.as_slice(), json.as_str(), true),
            ("json-only", &[][..], json.as_str(), false),
            ("binary-only", binary.as_slice(), "", true),
        ] {
            let decoded = decode_rename_data_request_file_info(binary, json)
                .unwrap_or_else(|err| panic!("{sender} request should decode: {err}"));
            assert_eq!(decoded.from_msgpack, from_msgpack, "{sender}");
            assert_eq!(decoded.value.data.as_deref(), Some(inline.as_slice()), "{sender} inline data");
            assert_eq!(decoded.value, file_info, "{sender}");
        }
        assert!(
            decode_rename_data_request_file_info(&[], "").is_err(),
            "a request without either encoding must fail closed"
        );
    }

    #[test]
    fn multipart_rename_file_info_requires_exactly_one_msgpack_value() {
        let file_info = FileInfo::default();
        let encoded = rmp_serde::to_vec_named(&file_info).expect("multipart FileInfo encoding");
        let decoded = decode_multipart_rename_request_file_info(&encoded).expect("valid multipart FileInfo");
        assert!(decoded.from_msgpack);
        for invalid in [Vec::new(), b"not-msgpack".to_vec(), {
            let mut trailing = encoded;
            trailing.push(0xc0);
            trailing
        }] {
            assert!(
                decode_multipart_rename_request_file_info(&invalid).is_err(),
                "new multipart rename must not accept absent, malformed or trailing FileInfo bytes"
            );
        }
    }

    #[test]
    fn decode_msgpack_or_json_fails_closed_on_corrupt_non_empty_msgpack() {
        let before = global_internode_metrics().msgpack_json_decode_error_total_for_test();
        let err = decode_msgpack_or_json::<SamplePayload>(b"not-msgpack", r#"{"name":"json","count":1}"#, "SamplePayload")
            .expect_err("corrupt non-empty msgpack must not fall back to JSON");
        let after = global_internode_metrics().msgpack_json_decode_error_total_for_test();

        assert!(err.to_string().contains("decode SamplePayload msgpack failed"), "unexpected error: {err}");
        assert!(after > before, "corrupt msgpack should increment decode-error metrics");
    }

    #[test]
    fn decode_msgpack_or_json_reports_corrupt_json_item_when_msgpack_absent() {
        let before = global_internode_metrics().msgpack_json_decode_error_total_for_test();
        let err = decode_msgpack_or_json::<SamplePayload>(&[], "{not-json", "SamplePayload")
            .expect_err("corrupt json item should fail in fallback branch");
        let after = global_internode_metrics().msgpack_json_decode_error_total_for_test();

        assert!(err.to_string().contains("decode SamplePayload failed"), "unexpected error: {err}");
        assert!(after > before, "corrupt fallback JSON should increment decode-error metrics");
    }

    #[test]
    fn decode_msgpack_or_json_accepts_named_msgpack_and_legacy_json() {
        let payload = SamplePayload {
            name: "named".to_string(),
            count: 11,
        };
        let named_msgpack = encode_msgpack_named(&payload, "SamplePayload").expect("named msgpack should encode");
        let decoded_msgpack =
            decode_msgpack_or_json::<SamplePayload>(&named_msgpack, "", "SamplePayload").expect("named msgpack should decode");
        let decoded_json = decode_msgpack_or_json::<SamplePayload>(&[], r#"{"name":"legacy-json","count":12}"#, "SamplePayload")
            .expect("legacy json should decode");

        assert_eq!(decoded_msgpack, payload);
        assert_eq!(
            decoded_json,
            SamplePayload {
                name: "legacy-json".to_string(),
                count: 12
            }
        );
    }

    #[test]
    fn encode_read_multiple_response_payloads_keeps_json_and_msgpack_in_sync() {
        let responses = vec![
            ReadMultipleResp {
                bucket: "bucket".to_string(),
                prefix: "prefix".to_string(),
                file: "a".to_string(),
                exists: true,
                data: b"alpha".to_vec(),
                ..Default::default()
            },
            ReadMultipleResp {
                bucket: "bucket".to_string(),
                prefix: "prefix".to_string(),
                file: "b".to_string(),
                exists: true,
                data: b"beta".to_vec(),
                ..Default::default()
            },
        ];

        let (json_payloads, msgpack_payloads) =
            encode_read_multiple_response_payloads(&responses).expect("read multiple responses should encode");

        assert_eq!(json_payloads.len(), responses.len());
        assert_eq!(msgpack_payloads.len(), responses.len());

        let json_decoded: ReadMultipleResp =
            serde_json::from_str(&json_payloads[0]).expect("json read multiple response should decode");
        let msgpack_decoded = decode_msgpack_or_json::<ReadMultipleResp>(&msgpack_payloads[0], "", "ReadMultipleResp")
            .expect("msgpack read multiple response should decode");

        assert_eq!(json_decoded.file, responses[0].file);
        assert_eq!(msgpack_decoded.file, responses[0].file);
        assert_eq!(msgpack_decoded.data, responses[0].data);
    }

    #[test]
    fn encode_read_multiple_response_payloads_respects_msgpack_only_gate_and_rollback() {
        let responses = vec![ReadMultipleResp {
            bucket: "bucket".to_string(),
            prefix: "prefix".to_string(),
            file: "gate".to_string(),
            exists: true,
            data: b"payload".to_vec(),
            ..Default::default()
        }];

        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let (json_payloads, msgpack_payloads) =
                    encode_read_multiple_response_payloads(&responses).expect("read multiple responses should encode");

                assert_eq!(json_payloads, vec![String::new()]);
                assert_eq!(msgpack_payloads.len(), responses.len());
                let decoded = decode_msgpack_or_json::<ReadMultipleResp>(&msgpack_payloads[0], "", "ReadMultipleResp")
                    .expect("msgpack read multiple response should decode");
                assert_eq!(decoded.file, responses[0].file);
            },
        );

        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("false")),
            ],
            || {
                let (json_payloads, msgpack_payloads) =
                    encode_read_multiple_response_payloads(&responses).expect("read multiple responses should encode");

                assert!(!json_payloads[0].is_empty(), "rollback should restore response JSON");
                assert_eq!(msgpack_payloads.len(), responses.len());
                let json_decoded: ReadMultipleResp =
                    serde_json::from_str(&json_payloads[0]).expect("json read multiple response should decode");
                assert_eq!(json_decoded.file, responses[0].file);
            },
        );
    }

    #[test]
    fn encode_batch_read_version_response_payloads_keeps_json_and_msgpack_in_sync() {
        let responses = vec![BatchReadVersionResp {
            index: 3,
            path: "object-a".to_string(),
            version_id: "version-a".to_string(),
            success: false,
            error: DiskError::FileVersionNotFound.to_string(),
            error_code: DiskError::FileVersionNotFound.to_u32(),
            ..Default::default()
        }];

        let (json_payloads, msgpack_payloads) =
            encode_batch_read_version_response_payloads(&responses, false).expect("batch read version responses should encode");

        assert_eq!(json_payloads.len(), responses.len());
        assert_eq!(msgpack_payloads.len(), responses.len());

        let json_decoded: BatchReadVersionResp =
            serde_json::from_str(&json_payloads[0]).expect("json batch read version response should decode");
        let msgpack_decoded = decode_msgpack_or_json::<BatchReadVersionResp>(&msgpack_payloads[0], "", "BatchReadVersionResp")
            .expect("msgpack batch read version response should decode");

        assert_eq!(json_decoded.index, responses[0].index);
        assert_eq!(json_decoded.error_code, responses[0].error_code);
        assert_eq!(msgpack_decoded.path, responses[0].path);
        assert_eq!(msgpack_decoded.error, responses[0].error);
        assert_eq!(msgpack_decoded.error_code, responses[0].error_code);
    }

    #[test]
    fn batch_read_version_response_decode_accepts_legacy_payload_without_error_code() {
        #[derive(Serialize)]
        struct LegacyBatchReadVersionResp {
            index: usize,
            path: String,
            version_id: String,
            success: bool,
            file_info: FileInfo,
            error: String,
        }

        let legacy = LegacyBatchReadVersionResp {
            index: 2,
            path: "object-legacy".to_string(),
            version_id: "version-legacy".to_string(),
            success: false,
            file_info: FileInfo::default(),
            error: "legacy error".to_string(),
        };
        let legacy_json = serde_json::to_string(&legacy).expect("legacy json should encode");
        let legacy_msgpack = encode_msgpack(&legacy, "LegacyBatchReadVersionResp").expect("legacy msgpack should encode");

        let json_decoded: BatchReadVersionResp =
            decode_msgpack_or_json(&[], &legacy_json, "BatchReadVersionResp").expect("legacy json should decode");
        let msgpack_decoded: BatchReadVersionResp =
            decode_msgpack_or_json(&legacy_msgpack, "", "BatchReadVersionResp").expect("legacy msgpack should decode");

        assert_eq!(json_decoded.error_code, 0);
        assert_eq!(msgpack_decoded.error_code, 0);
        assert_eq!(msgpack_decoded.error, legacy.error);
    }

    #[test]
    fn encode_batch_read_version_response_payloads_respects_msgpack_only_gate_and_rollback() {
        let responses = vec![BatchReadVersionResp {
            index: 4,
            path: "object-b".to_string(),
            version_id: "version-b".to_string(),
            success: true,
            ..Default::default()
        }];

        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let (json_payloads, msgpack_payloads) = encode_batch_read_version_response_payloads(&responses, false)
                    .expect("batch read version responses should encode");

                assert_eq!(json_payloads, vec![String::new()]);
                assert_eq!(msgpack_payloads.len(), responses.len());
                let decoded = decode_msgpack_or_json::<BatchReadVersionResp>(&msgpack_payloads[0], "", "BatchReadVersionResp")
                    .expect("msgpack batch read version response should decode");
                assert_eq!(decoded.path, responses[0].path);
            },
        );

        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("false")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let (json_payloads, msgpack_payloads) = encode_batch_read_version_response_payloads(&responses, false)
                    .expect("batch read version responses should encode");

                assert!(!json_payloads[0].is_empty(), "rollback should restore response JSON");
                assert_eq!(msgpack_payloads.len(), responses.len());
                let json_decoded: BatchReadVersionResp =
                    serde_json::from_str(&json_payloads[0]).expect("json batch read version response should decode");
                assert_eq!(json_decoded.path, responses[0].path);
            },
        );
    }

    #[test]
    fn encode_batch_read_version_response_payloads_omits_json_for_msgpack_decoded_request() {
        let responses = vec![BatchReadVersionResp {
            index: 5,
            path: "object-c".to_string(),
            version_id: "version-c".to_string(),
            success: true,
            ..Default::default()
        }];

        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let (json_payloads, msgpack_payloads) = encode_batch_read_version_response_payloads(&responses, true)
                    .expect("batch read version responses should encode");

                assert_eq!(json_payloads, vec![String::new()]);
                assert_eq!(msgpack_payloads.len(), responses.len());
                let decoded = decode_msgpack_or_json::<BatchReadVersionResp>(&msgpack_payloads[0], "", "BatchReadVersionResp")
                    .expect("msgpack batch read version response should decode");
                assert_eq!(decoded.path, responses[0].path);
            },
        );
    }
}

#[cfg(test)]
mod multipart_index_tests {
    use super::{DiskInfoOptions, DiskInfoRequest, FileInfo, RUSTFS_META_MULTIPART_BUCKET};
    use crate::storage::storage_api::ecstore_disk::{MultipartIndexRpcReply, MultipartIndexRpcRequest};
    use crate::storage::storage_api::{StorageDiskRpcExt as _, set_tonic_canonical_body_digest, verify_tonic_rpc_response_proof};
    use sha2::{Digest, Sha256};
    use tonic::Request;
    use uuid::Uuid;

    fn request(target: &str, query: &MultipartIndexRpcRequest) -> Request<DiskInfoRequest> {
        let mut request = Request::new(DiskInfoRequest {
            disk: target.into(),
            opts: serde_json::to_string(query).expect("index request JSON"),
        });
        set_tonic_canonical_body_digest(&mut request, &query.canonical_request(target).expect("canonical index request"))
            .expect("body digest");
        request
            .metadata_mut()
            .insert("x-rustfs-rpc-auth-version", "2".parse().expect("version metadata"));
        request
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn multipart_index_disk_info_handler_roundtrip_is_signed_fresh_and_keeps_ordinary_disk_info() {
        let _ = rustfs_credentials::set_global_rpc_secret("multipart-index-handler-test-secret".to_owned());
        let root = tempfile::tempdir().expect("RPC storage root");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(root.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let service = super::super::make_server();
        let target = env.endpoint_pools.as_ref()[0].endpoints.as_ref()[0].to_string();
        let disk = service.find_disk(&target).await.expect("disk lookup").expect("local disk");
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::storage::storage_api::ecstore_disk::wait_for_multipart_index_bootstrap(&disk),
        )
        .await
        .expect("bootstrap completes")
        .expect("local bootstrap worker");
        let bucket = "multipart-index-rpc-bucket";
        disk.make_volume(bucket).await.expect("fixture bucket");
        let query = MultipartIndexRpcRequest::new(bucket, None);
        let first = service
            .handle_disk_info(request(&target, &query))
            .await
            .expect("new operation handler")
            .into_inner();
        assert!(first.success);
        let reply: MultipartIndexRpcReply = serde_json::from_str(&first.disk_info).expect("dedicated signed response");
        let id = reply.page.disk_id;
        reply.validate(&query, id).expect("validated page");
        verify_tonic_rpc_response_proof(
            &query.canonical_response(&target, &reply.page).expect("canonical response"),
            &reply.proof,
        )
        .expect("actual handler response proof");
        assert!(reply.page.roots.is_empty());

        let key = "old-coordinator-write";
        let sha = rustfs_utils::crypto::hex(Sha256::digest(format!("{bucket}/{key}")));
        let path = format!("{sha}/{}x1", Uuid::new_v4());
        let mut info = FileInfo::new(&path, 2, 2);
        info.erasure.index = 1;
        info.data_dir = Some(Uuid::new_v4());
        info.mod_time = Some(time::OffsetDateTime::now_utc());
        info.fresh = true;
        info.metadata
            .insert("x-rustfs-internal-multipart-bucket".into(), bucket.into());
        info.metadata.insert("x-rustfs-internal-multipart-object".into(), key.into());
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, info)
            .await
            .expect("old disk write API");
        let second_query = MultipartIndexRpcRequest::new(bucket, None);
        let second = service
            .handle_disk_info(request(&target, &second_query))
            .await
            .expect("fresh page")
            .into_inner();
        assert!(second.success);
        let second: MultipartIndexRpcReply = serde_json::from_str(&second.disk_info).expect("fresh signed response");
        second.validate(&second_query, id).expect("current challenge");
        assert_eq!(second.page.roots, vec![sha]);
        assert!(
            reply.validate(&second_query, id).is_err(),
            "prior empty page cannot replay as current readiness"
        );
        let ordinary = service
            .handle_disk_info(Request::new(DiskInfoRequest {
                disk: target,
                opts: serde_json::to_string(&DiskInfoOptions::default()).expect("ordinary options"),
            }))
            .await
            .expect("ordinary DiskInfo unchanged")
            .into_inner();
        assert!(ordinary.success);
        serde_json::from_str::<crate::storage::storage_api::DiskInfo>(&ordinary.disk_info)
            .expect("ordinary response schema unchanged");
    }

    #[tokio::test]
    async fn multipart_index_disk_info_rejects_invalid_operation_or_unsigned_request() {
        let service = super::super::make_server();
        let query = MultipartIndexRpcRequest::new("bucket", None);
        let unsigned = Request::new(DiskInfoRequest {
            disk: "disk".into(),
            opts: serde_json::to_string(&query).expect("query"),
        });
        assert_eq!(
            service
                .handle_disk_info(unsigned)
                .await
                .expect_err("mandatory body-bound authentication")
                .code(),
            tonic::Code::Unauthenticated
        );
        let mut invalid = query;
        invalid.multipart_index.page_cap += 1;
        let invalid = Request::new(DiskInfoRequest {
            disk: "disk".into(),
            opts: serde_json::to_string(&invalid).expect("query"),
        });
        assert_eq!(
            service.handle_disk_info(invalid).await.expect_err("fixed page cap").code(),
            tonic::Code::InvalidArgument
        );
        let duplicate = Request::new(DiskInfoRequest {
            disk: "disk".into(),
            opts: serde_json::to_string(&MultipartIndexRpcRequest::new("bucket", None))
                .expect("valid query")
                .replacen("\"version\":1", "\"version\":1,\"version\":1", 1),
        });
        assert_eq!(
            service
                .handle_disk_info(duplicate)
                .await
                .expect_err("duplicate query fields")
                .code(),
            tonic::Code::InvalidArgument
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn recover_delete_transaction_batched_prepared_validation_and_budget_enforcement() {
        use super::{DELETE_RECOVERY_MAX_INSPECTION_ENTRIES, DeleteOptions, RecoverDeleteTransactionRequest};
        use crate::storage::storage_api::{DELETE_RECOVERY_PROTOCOL_VERSION, DeleteRecoveryRpcOperation, DeleteRecoveryRpcReply};

        let _ = rustfs_credentials::set_global_rpc_secret("batched-prepared-rpc-test-secret".to_owned());

        let make_signed = |disk: &str, volume: &str, op: &DeleteRecoveryRpcOperation| {
            let mut request = Request::new(RecoverDeleteTransactionRequest {
                disk: disk.to_owned(),
                volume: volume.to_owned(),
                protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
                operation: rmp_serde::to_vec_named(op).expect("encode batch op").into(),
            });
            let body =
                rustfs_protos::canonical_recover_delete_transaction_request_body(request.get_ref()).expect("canonical body");
            set_tonic_canonical_body_digest(&mut request, &body).expect("body digest");
            request
                .metadata_mut()
                .insert("x-rustfs-rpc-auth-version", "2".parse().expect("version metadata"));
            request
        };

        // 1. Validation rejections (empty, nil tx, leading '/', max_entries > cap).
        let service = super::super::make_server();
        let valid_tx = Uuid::new_v4();
        let invalid_ops = vec![
            DeleteRecoveryRpcOperation::try_publish_prepared_batch(Vec::new(), Some(16)),
            DeleteRecoveryRpcOperation::try_publish_prepared_batch(vec![("/abs".into(), valid_tx)], Some(16)),
            DeleteRecoveryRpcOperation::try_publish_prepared_batch(vec![("rel".into(), Uuid::nil())], Some(16)),
            DeleteRecoveryRpcOperation::try_publish_prepared_batch(
                vec![("rel".into(), valid_tx)],
                Some(DELETE_RECOVERY_MAX_INSPECTION_ENTRIES + 1),
            ),
            DeleteRecoveryRpcOperation::try_finish_and_finalize_prepared_batch(Vec::new(), Some(16)),
        ];
        for op in invalid_ops {
            let err = service
                .handle_recover_delete_transaction(make_signed("unknown", "bucket", &op))
                .await
                .expect_err("invalid batched prepared op must fail validation");
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }

        // 2. Real local disk end-to-end RPC execution: prepare 2 objects, publish via
        //    TryPublishPreparedBatch with max_entries=Some(0) (cached fast path), then
        //    finalize via TryFinishAndFinalizePreparedBatch with max_entries=Some(128).
        let root = tempfile::tempdir().expect("RPC batch delete root");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(root.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let service = super::super::make_server();
        let target = env.endpoint_pools.as_ref()[0].endpoints.as_ref()[0].to_string();
        let disk = service.find_disk(&target).await.expect("disk lookup").expect("local disk");
        let bucket = "batched-prepared-rpc-bucket";
        disk.make_volume(bucket).await.expect("create bucket");
        let keys = ["obj-a", "obj-b"];
        for key in keys {
            let mut info = FileInfo::new(key, 1, 0);
            info.volume = bucket.to_owned();
            info.name = key.to_owned();
            info.version_id = Some(Uuid::nil());
            info.erasure.index = 1;
            info.size = 4;
            info.parts = vec![rustfs_filemeta::ObjectPartInfo {
                number: 1,
                size: 4,
                actual_size: 4,
                ..Default::default()
            }];
            info.data = Some(bytes::Bytes::from_static(b"data"));
            info.set_inline_data();
            info.mod_time = Some(time::OffsetDateTime::now_utc());
            info.fresh = true;
            disk.write_metadata(bucket, bucket, key, info).await.expect("write metadata");
        }
        let tx = Uuid::new_v4();
        for key in keys {
            disk.delete_version_recoverable(
                bucket,
                key,
                FileInfo::default(),
                false,
                DeleteOptions {
                    old_data_dir: Some(tx),
                    recoverable_delete: true,
                    ..Default::default()
                },
            )
            .await
            .expect("prepare recoverable delete");
        }

        let pub_op = DeleteRecoveryRpcOperation::try_publish_prepared_batch(
            keys.iter().map(|key| ((*key).to_owned(), tx)).collect(),
            Some(0),
        );
        let pub_resp = service
            .handle_recover_delete_transaction(make_signed(&target, bucket, &pub_op))
            .await
            .expect("batch publish RPC")
            .into_inner();
        assert!(pub_resp.success, "batch publish must succeed: {:?}", pub_resp.error);
        let pub_reply: DeleteRecoveryRpcReply =
            rustfs_protos::decode_delete_recovery_payload(&pub_resp.result).expect("decode batch publish reply");
        let finish_items = match pub_reply {
            DeleteRecoveryRpcReply::TryPublishedPreparedBatch {
                results,
                visited,
                work_limit_exceeded,
            } => {
                assert_eq!(results.len(), keys.len());
                assert_eq!(visited, 0, "cached prepared publish should scan zero entries");
                assert!(!work_limit_exceeded);
                keys.iter()
                    .zip(results)
                    .map(|(key, entry)| {
                        let entry = entry.expect("published entry");
                        assert!(entry.sole && entry.satisfied);
                        ((*key).to_owned(), tx, entry.journal)
                    })
                    .collect::<Vec<_>>()
            }
            other => panic!("unexpected publish batch reply: {other:?}"),
        };

        let fin_op = DeleteRecoveryRpcOperation::try_finish_and_finalize_prepared_batch(finish_items, Some(128));
        let fin_resp = service
            .handle_recover_delete_transaction(make_signed(&target, bucket, &fin_op))
            .await
            .expect("batch finalize RPC")
            .into_inner();
        assert!(fin_resp.success, "batch finalize must succeed: {:?}", fin_resp.error);
        let fin_reply: DeleteRecoveryRpcReply =
            rustfs_protos::decode_delete_recovery_payload(&fin_resp.result).expect("decode batch finalize reply");
        match fin_reply {
            DeleteRecoveryRpcReply::TryFinishedAndFinalizedPreparedBatch {
                results,
                visited,
                work_limit_exceeded,
            } => {
                assert_eq!(results, vec![true, true]);
                assert!(visited <= 128);
                assert!(!work_limit_exceeded);
            }
            other => panic!("unexpected finalize batch reply: {other:?}"),
        }
    }
}
