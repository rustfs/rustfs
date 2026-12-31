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

use crate::cluster::rpc::client::{
    AuthenticatedChannel, MsgpackPayload, MsgpackSendPolicy, TonicInterceptor, embedded_tonic_status,
    gen_tonic_signature_interceptor, is_network_like_disk_error, node_service_delete_recovery_client,
    node_service_time_out_client, node_service_time_out_client_for_class,
    node_service_time_out_client_for_class_with_msgpack_policy,
};
use crate::cluster::rpc::http_auth::{current_rpc_background_request, with_rpc_background_request};
use crate::cluster::rpc::internode_data_transport::{
    InternodeDataTransport, NsScannerCapabilityRequest, NsScannerStreamRequest, ReadStreamRequest, WalkDirStreamRequest,
    WriteStreamRequest,
};
use crate::disk::error::{Error, Result};
use crate::disk::multipart_source::{
    MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION, MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation,
    MultipartSourceRequest, MultipartSourceResponse, MultipartSourceV2Operation, MultipartSourceV2Request,
    MultipartSourceV2Response,
};
use crate::disk::{
    BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION, BatchReadVersionReq, BatchReadVersionResp, CheckPartsResp, ConditionalFileUpdate,
    DELETE_RECOVERY_PROTOCOL_VERSION, DeleteOptions, DeleteRecoveryAction, DeleteRecoveryCursor, DeleteRecoveryDigest,
    DeleteRecoveryInspection, DeleteRecoveryPage, DeleteRecoveryRpcOperation, DeleteRecoveryRpcReply, DiskAPI, DiskInfo,
    DiskInfoOptions, DiskLocation, DiskOption, FileInfoVersions, FileReader, FileWriter, GuardedDeleteVersionsPayload,
    GuardedFileInfoVersions, PartTransactionAction, PoolMetaNativeRecoveryRequest, PoolMetaNativeRecoveryResponse,
    ReadMultipleReq, ReadMultipleResp, ReadOptions, RenameDataGuards, RenameDataObservation, RenameDataResp,
    RenameDispatchDeadline, SnapshotLeaseToken, UpdateMetadataOpts, VolumeInfo, WalkDirOptions, batch_read_version_one_by_one,
    disk_store::{
        DEFAULT_RUSTFS_DRIVE_ACTIVE_MONITORING, ENV_RUSTFS_DRIVE_ACTIVE_MONITORING, SKIP_IF_SUCCESS_BEFORE,
        get_drive_active_check_interval, get_drive_active_check_timeout, get_drive_disk_info_timeout, get_drive_list_dir_timeout,
        get_drive_metadata_timeout, get_drive_walkdir_stall_timeout, get_drive_walkdir_timeout, get_max_timeout_duration,
        get_object_disk_read_timeout,
    },
    endpoint::Endpoint,
    health_state::{RuntimeDriveHealthState, get_drive_returning_probe_interval, record_drive_runtime_state},
    validate_batch_read_version_item_count,
};
use crate::disk::{
    disk_store::DiskHealthTracker,
    error::{DiskError, is_terminal_read_error, terminal_read_error_to_io},
    local::ScanGuard,
};
use crate::layout::format::FormatV3;
use crate::set_disk::DEFAULT_READ_BUFFER_SIZE;
use bytes::Bytes;
use futures::lock::Mutex;
use metrics::counter;
use rustfs_filemeta::{FileInfo, ObjectPartInfo, RawFileInfo};
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION, INTERNODE_OPERATION_GRPC_READ_ALL, INTERNODE_OPERATION_GRPC_READ_MULTIPLE,
    INTERNODE_OPERATION_GRPC_WRITE_ALL, measure_client_rpc,
};
use rustfs_io_metrics::internode_metrics::{
    INTERNODE_STAGE_BATCH_READ_VERSION_REQUEST_ENCODE, INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_DECODE,
    INTERNODE_STAGE_BATCH_READ_VERSION_RPC_ROUNDTRIP, INTERNODE_STAGE_READ_VERSION_REQUEST_ENCODE,
    INTERNODE_STAGE_READ_VERSION_RESPONSE_DECODE, INTERNODE_STAGE_READ_VERSION_RPC_ROUNDTRIP,
};
use rustfs_io_metrics::walk_metrics::{RemoteWalkFailureReason, RemoteWalkGuard};
use rustfs_protos::proto_gen::node_service::RenamePartRequest;
use rustfs_protos::proto_gen::node_service::{
    BatchReadVersionRequest, BatchReadVersionResponse, CheckPartsRequest, CompareAndUpdateFileOutcome,
    CompareAndUpdateFileRequest, DeletePathsRequest, DeleteRequest, DeleteVersionRequest, DeleteVersionsRequest,
    DeleteVersionsResponse, DeleteVolumeRequest, DiskInfoRequest, Error as NodeRpcError, GuardedDeleteVersionsRequest,
    ListDirRequest, ListVolumesRequest, MakeVolumeRequest, MakeVolumesRequest,
    PoolMetaNativeRecoveryRequest as PoolMetaNativeRecoveryRpcRequest, PreparePartTransactionRequest, ReadAllRequest,
    ReadAllResponse, ReadMetadataRequest, ReadMultipleRequest, ReadMultipleResponse, ReadPartsRequest, ReadVersionRequest,
    ReadXlRequest, RecoverDeleteTransactionRequest, RecoverMultipartSourceRequest as RecoverMultipartSourceRpcRequest,
    RecoverMultipartSourceResponse as RecoverMultipartSourceRpcResponse, RenameDataBatchItem, RenameDataBatchRequest,
    RenameDataBatchResult, RenameDataRequest, RenameFileRequest, SettlePartTransactionRequest, SnapshotLeaseReleaseRequest,
    SnapshotLeaseRenewRequest, SnapshotLeaseRequest, SnapshotLeaseResponse, StatVolumeRequest, UpdateMetadataRequest,
    VerifyFileRequest, WriteAllRequest, WriteAllResponse, WriteFormatControlRequest, WriteMetadataRequest,
    node_service_client::NodeServiceClient,
};
use rustfs_protos::{
    ChannelClass, ChannelRebuildReason, ConnectionEvictionLogLevel, evict_failed_connection_with_reason, prewarm_channel_class,
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    borrow::Cow,
    collections::HashMap,
    future::Future,
    io::Cursor,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time;
use tokio::{
    io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    task::{JoinError, JoinHandle},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Request, Streaming, service::interceptor::InterceptedService};
use tracing::{debug, trace, warn};
use uuid::Uuid;

type NodeRpcClient = NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailureHealthAction {
    MarkFailure,
    IgnoreFailure,
}

const REMOTE_DISK_OPEN_WRITE_MAX_ATTEMPTS: usize = 2;
const REMOTE_DISK_OPEN_WRITE_RETRY_BACKOFF: Duration = Duration::from_millis(20);
const REMOTE_DISK_OPEN_READ_MAX_ATTEMPTS: usize = 2;
const REMOTE_DISK_OPEN_READ_RETRY_BACKOFF: Duration = Duration::from_millis(20);
const REMOTE_READ_TIMEOUT_PARTS: u32 = 3;
const NS_SCANNER_CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Base backoff for idempotent read-only RPC retries (grpc-optimization P3-3); doubles per attempt.
const REMOTE_DISK_READ_RETRY_BASE_BACKOFF: Duration = Duration::from_millis(50);
const ENV_RUSTFS_METADATA_BATCH_READ: &str = "RUSTFS_METADATA_BATCH_READ";
const LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC: &str = "RUSTFS_BATCH_METADATA_RPC";
const ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE: &str = "RUSTFS_GET_METADATA_READ_VERSION_COALESCE";
const BATCH_METADATA_RPC_OFF: &str = "off";
const BATCH_METADATA_RPC_AUTO: &str = "auto";
const BATCH_METADATA_RPC_ON: &str = "on";
const BATCH_READ_VERSION_GATE_ATTEMPT: &str = "attempt";
const BATCH_READ_VERSION_GATE_OFF_UNARY: &str = "off_unary";
const BATCH_READ_VERSION_GATE_FALLBACK_UNIMPLEMENTED: &str = "fallback_unimplemented";
const BATCH_READ_VERSION_GATE_UNSUPPORTED_NO_FALLBACK: &str = "unsupported_no_fallback";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_REMOTE_DISK: &str = "remote_disk";
const EVENT_REMOTE_DISK_HEALTH: &str = "remote_disk_health";
const EVENT_REMOTE_DISK_RPC: &str = "remote_disk_rpc";
const SNAPSHOT_LEASE_PROTOCOL_VERSION: u32 = 1;
pub const REMOTE_SNAPSHOT_LEASE_TTL: Duration = Duration::from_secs(60);

fn decode_delete_versions_errors(response: DeleteVersionsResponse, expected_len: usize) -> Vec<Option<Error>> {
    if !response.item_errors.is_empty() {
        if response.item_errors.len() != expected_len {
            return vec![Some(Error::other("malformed delete_versions item errors")); expected_len];
        }
        return response
            .item_errors
            .into_iter()
            .map(|error| (error.code != 0).then(|| error.into()))
            .collect();
    }

    if response.errors.len() != expected_len {
        return vec![Some(Error::other("malformed delete_versions errors")); expected_len];
    }
    response
        .errors
        .into_iter()
        .map(|error| (!error.is_empty()).then(|| Error::other(error)))
        .collect()
}

fn decode_delete_recovery_batch_errors(codes: Vec<Option<u32>>, expected_len: usize) -> Result<Vec<Option<DiskError>>> {
    if codes.len() != expected_len {
        return Err(Error::other("malformed recoverable batch delete response length"));
    }
    codes
        .into_iter()
        .map(|code| match code {
            None => Ok(None),
            Some(code) => DiskError::from_u32(code)
                .map(Some)
                .ok_or_else(|| Error::other("invalid recoverable batch delete error code")),
        })
        .collect()
}

fn log_delete_recovery_batch_result(
    endpoint: &Endpoint,
    expected_len: usize,
    started: Instant,
    result: &Result<Vec<Option<DiskError>>>,
) {
    let elapsed_ms = started.elapsed().as_millis();
    let mut disk_error_counts = std::collections::BTreeMap::<u32, usize>::new();
    let (failure_scope, rpc_status) = match result {
        Ok(errors) => {
            for error in errors.iter().flatten() {
                *disk_error_counts.entry(error.to_u32()).or_default() += 1;
            }
            ("object_group", None)
        }
        Err(error) => {
            disk_error_counts.insert(error.to_u32(), expected_len);
            let rpc_status = match error {
                DiskError::Io(source) => crate::cluster::rpc::client::embedded_tonic_status(source).map(tonic::Status::code),
                _ => None,
            };
            ("rpc_or_reply", rpc_status)
        }
    };
    let failed_group_count = disk_error_counts.values().sum::<usize>();
    let result = if result.is_err() || failed_group_count > 0 {
        "failed"
    } else {
        "ok"
    };
    if result == "failed" || elapsed_ms >= 1_000 {
        warn!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            result,
            operation = "apply_versions",
            failure_scope,
            pool_index = endpoint.pool_idx,
            set_index = endpoint.set_idx,
            disk_index = endpoint.disk_idx,
            attempted_group_count = expected_len,
            failed_group_count,
            disk_error_counts = ?disk_error_counts,
            rpc_status = ?rpc_status,
            elapsed_ms,
            "Recoverable batch delete RPC completed"
        );
    } else {
        debug!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            result,
            operation = "apply_versions",
            pool_index = endpoint.pool_idx,
            set_index = endpoint.set_idx,
            disk_index = endpoint.disk_idx,
            attempted_group_count = expected_len,
            failed_group_count,
            elapsed_ms,
            "Recoverable batch delete RPC completed"
        );
    }
}

const PREPARED_DELETE_BATCH_MAX_ITEMS: usize = 32;

fn is_prepared_delete_batch_fallback_error(error: &Error) -> bool {
    matches!(error, Error::MethodNotAllowed | Error::UnsupportedDisk)
        || matches!(error, Error::Io(source) if crate::cluster::rpc::client::embedded_tonic_status(source)
        .is_some_and(|status| matches!(
            status.code(),
            tonic::Code::Unimplemented | tonic::Code::InvalidArgument | tonic::Code::ResourceExhausted
        )))
}

fn encode_finish_prepared_delete_chunk(
    items: &[crate::disk::FinishPreparedDeleteBatchItem],
    max_entries: Option<u32>,
    max_bytes: usize,
) -> Option<(usize, Vec<u8>)> {
    // Borrow the journal slice until the exact wire size is known. This variant must match
    // DeleteRecoveryRpcOperation byte for byte, including named fields on older peers.
    #[derive(Serialize)]
    enum BorrowedOperation<'a> {
        TryFinishAndFinalizePreparedBatch {
            items: &'a [crate::disk::FinishPreparedDeleteBatchItem],
            max_entries: Option<u32>,
        },
    }

    let mut len = items.len().min(PREPARED_DELETE_BATCH_MAX_ITEMS);
    while len != 0 {
        // A typical finalization carries one FileInfo plus the journal per key. Bound the
        // initial reservation by the 32-key chunk cap, independent of peer metadata lengths.
        let capacity = len * (FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT + MSGPACK_ENCODE_CAPACITY_HINT);
        let mut serializer = rmp_serde::Serializer::new(Vec::with_capacity(capacity)).with_struct_map();
        let operation = BorrowedOperation::TryFinishAndFinalizePreparedBatch {
            items: &items[..len],
            max_entries,
        };
        if operation.serialize(&mut serializer).is_ok() {
            let payload = serializer.into_inner();
            if payload.len() <= max_bytes / 2 || (len == 1 && payload.len() <= max_bytes) {
                return Some((len, payload));
            }
        }
        len /= 2;
    }
    None
}

fn validate_and_charge_prepared_batch_reply<T>(
    results: Vec<T>,
    expected_len: usize,
    visited: u32,
    max_entries: Option<u32>,
    work_budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> Result<Vec<T>> {
    if results.len() != expected_len || max_entries.is_some_and(|admitted| visited > admitted) {
        return Err(Error::FileCorrupt);
    }
    if let Some(budget) = work_budget
        && visited > 0
    {
        budget.charge(visited);
    }
    Ok(results)
}

// Older peers reject unknown residue operations while decoding the request.
// Apply this only after any compatible, identity-bound retry has been exhausted.
fn delete_residue_rpc_error(error: Error) -> Error {
    match error {
        Error::MethodNotAllowed => Error::UnsupportedDisk,
        Error::Io(source)
            if embedded_tonic_status(&source)
                .is_some_and(|status| matches!(status.code(), Code::Unimplemented | Code::InvalidArgument)) =>
        {
            Error::UnsupportedDisk
        }
        error => error,
    }
}

fn validate_delete_residue_page(reply: DeleteRecoveryRpcReply, expected: Uuid, limit: u32) -> Result<DeleteRecoveryPage> {
    let DeleteRecoveryRpcReply::ListedResidueOnDisk { disk_id, page } = reply else {
        return Err(Error::FileCorrupt);
    };
    if disk_id != expected
        || disk_id.is_nil()
        || page.transactions.len() > usize::try_from(limit).map_err(|_| Error::InvalidPath)?
        || page.next.as_ref().is_some_and(|cursor| cursor.token.is_nil())
        || page
            .transactions
            .iter()
            .any(|id| id.transaction.is_nil() || id.object.is_empty() || id.object.starts_with('/'))
    {
        return Err(Error::FileCorrupt);
    }
    Ok(page)
}

fn validate_delete_recovery_inspection(
    volume: &str,
    object: &str,
    transaction: Uuid,
    inspection: &DeleteRecoveryInspection,
) -> Result<()> {
    if inspection.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
        || inspection.id.object != object
        || inspection.id.transaction != transaction
        || transaction.is_nil()
    {
        return Err(Error::other("delete recovery inspection does not match request"));
    }
    if let Some(journal) = &inspection.journal
        && (journal.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
            || journal.volume != volume
            || journal.object != object
            || journal.transaction != transaction)
    {
        return Err(Error::other("delete recovery journal does not match request"));
    }
    Ok(())
}

fn snapshot_lease_token_from_response(response: SnapshotLeaseResponse) -> Result<SnapshotLeaseToken> {
    if !response.success {
        return Err(response.error.unwrap_or_default().into());
    }
    if response.protocol_version != SNAPSHOT_LEASE_PROTOCOL_VERSION {
        return Err(Error::other("remote snapshot lease protocol is incompatible"));
    }
    SnapshotLeaseToken::from_slice(&response.token)
}

fn format_control_write_response(response: WriteAllResponse) -> Result<()> {
    match (response.success, response.error) {
        (true, None) => Ok(()),
        (false, Some(error)) if DiskError::from_u32(error.code).is_some() => Err(error.into()),
        _ => Err(DiskError::FileCorrupt),
    }
}

// One dispatched format-control attempt ends at its validated durable reply.
// Keeping response validation in the measured future classifies remote and
// malformed replies as failures and accounts for cancellation through Drop.
async fn complete_format_control_write(
    data_len: usize,
    future: impl std::future::Future<Output = std::result::Result<tonic::Response<WriteAllResponse>, tonic::Status>>,
) -> Result<()> {
    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_request();
    measure_client_rpc(INTERNODE_OPERATION_GRPC_WRITE_ALL, async {
        let response = match future.await {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == Code::Unimplemented => return Err(DiskError::MethodNotAllowed),
            Err(status) => return Err(status.into()),
        };
        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_sent_bytes(data_len);
        format_control_write_response(response)
    })
    .await
    .inspect_err(|_| crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_error())
}

fn conditional_file_update_from_wire(outcome: i32) -> Result<ConditionalFileUpdate> {
    match CompareAndUpdateFileOutcome::try_from(outcome) {
        Ok(CompareAndUpdateFileOutcome::CompareAndUpdateFileUpdated) => Ok(ConditionalFileUpdate::Updated),
        Ok(CompareAndUpdateFileOutcome::CompareAndUpdateFileMissing) => Ok(ConditionalFileUpdate::Missing),
        Ok(CompareAndUpdateFileOutcome::CompareAndUpdateFileMismatch) => Ok(ConditionalFileUpdate::Mismatch),
        Ok(CompareAndUpdateFileOutcome::CompareAndUpdateFileUnspecified) => {
            Err(Error::other("unspecified compare-and-update-file outcome"))
        }
        Err(_) => Err(Error::other("invalid compare-and-update-file outcome")),
    }
}

/// Bind a mutating disk RPC to its canonical body: the digest lands in the request metadata, and
/// the signing interceptor folds it (plus a replay-protected nonce) into the v2 signature scope
/// (backlog#1327).
fn attach_mutation_body_digest<T>(
    request: &mut Request<T>,
    canonical_body: std::result::Result<Vec<u8>, std::num::TryFromIntError>,
    op: &'static str,
) -> Result<()> {
    let canonical_body = canonical_body.map_err(|_| Error::other(format!("{op} request length cannot be represented")))?;
    crate::cluster::rpc::set_tonic_rolling_canonical_body_digest(request, &canonical_body).map_err(Error::other)
}

fn attach_mutation_body_sha256<T>(
    request: &mut Request<T>,
    sha256: std::result::Result<[u8; 32], std::num::TryFromIntError>,
    err_msg: &'static str,
) -> Result<()> {
    let sha256 = sha256.map_err(|_| Error::other(err_msg))?;
    crate::cluster::rpc::set_tonic_rolling_canonical_body_sha256(request, sha256).map_err(Error::other)
}

fn attach_quota_mutation_body_digest<T>(
    request: &mut Request<T>,
    canonical_body: std::result::Result<Vec<u8>, std::num::TryFromIntError>,
) -> Result<()> {
    let topology = crate::services::notification_sys::configured_fleet_topology_fingerprint()
        .ok_or_else(|| Error::other("quota mutation topology is not initialized or conflicts with startup"))?;
    let body = canonical_body.map_err(|_| Error::other("quota request length cannot be represented"))?;
    let body = rustfs_protos::canonical_quota_mutation_request_body(&topology, &body)
        .map_err(|_| Error::other("quota topology envelope length cannot be represented"))?;
    request.metadata_mut().insert(
        rustfs_protos::QUOTA_MUTATION_TOPOLOGY_HEADER,
        topology
            .parse()
            .map_err(|_| Error::other("quota topology cannot be encoded"))?,
    );
    crate::cluster::rpc::set_tonic_canonical_body_digest(request, &body).map_err(Error::other)
}

fn decode_multipart_source_recovery_response(
    request: &MultipartSourceRequest,
    response: RecoverMultipartSourceRpcResponse,
) -> Result<MultipartSourceResponse> {
    if response.protocol_version != u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION) {
        return Err(DiskError::UnsupportedDisk);
    }
    if response.result.len() > MultipartSourceOperation::max_wire_payload_bytes() {
        return Err(DiskError::FileCorrupt);
    }
    if !response.success {
        if !response.result.is_empty() {
            return Err(DiskError::FileCorrupt);
        }
        let error = response.error.ok_or(DiskError::FileCorrupt)?;
        if DiskError::from_u32(error.code).is_none() {
            return Err(DiskError::FileCorrupt);
        }
        return Err(error.into());
    }
    if response.error.is_some() {
        return Err(DiskError::FileCorrupt);
    }
    let result: MultipartSourceResponse =
        rustfs_protos::decode_multipart_source_recovery_payload(&response.result).map_err(|_| DiskError::FileCorrupt)?;
    result.validate_wire()?;
    result.validate_for(request)?;
    Ok(result)
}

fn decode_multipart_source_v2_recovery_response(
    request: &MultipartSourceV2Request,
    response: RecoverMultipartSourceRpcResponse,
) -> Result<Option<MultipartSourceV2Response>> {
    if response.protocol_version != u32::from(MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION) {
        return Ok(None);
    }
    if response.result.len() > MultipartSourceV2Operation::max_wire_payload_bytes() {
        return Err(DiskError::FileCorrupt);
    }
    if !response.success {
        if !response.result.is_empty() {
            return Err(DiskError::FileCorrupt);
        }
        let error = response.error.ok_or(DiskError::FileCorrupt)?;
        if DiskError::from_u32(error.code).is_none() {
            return Err(DiskError::FileCorrupt);
        }
        return Err(error.into());
    }
    if response.error.is_some() {
        return Err(DiskError::FileCorrupt);
    }
    let result: MultipartSourceV2Response =
        rustfs_protos::decode_multipart_source_recovery_payload(&response.result).map_err(|_| DiskError::FileCorrupt)?;
    result.validate_wire()?;
    result.validate_for(request)?;
    Ok(Some(result))
}

fn decode_volume_infos(volume_infos: Vec<String>) -> Result<Vec<VolumeInfo>> {
    volume_infos
        .into_iter()
        .enumerate()
        .map(|(index, json)| {
            serde_json::from_str::<VolumeInfo>(&json)
                .map_err(|err| Error::other(format!("decode list volumes entry {index} failed: {err}")))
        })
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BatchMetadataRpcMode {
    Off,
    Auto,
    On,
}

impl BatchMetadataRpcMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Off => BATCH_METADATA_RPC_OFF,
            Self::Auto => BATCH_METADATA_RPC_AUTO,
            Self::On => BATCH_METADATA_RPC_ON,
        }
    }

    fn should_attempt(self) -> bool {
        matches!(self, Self::Auto | Self::On)
    }

    fn should_fallback_on_unimplemented(self) -> bool {
        matches!(self, Self::Auto)
    }
}

fn parse_batch_metadata_rpc_mode(raw: &str) -> BatchMetadataRpcMode {
    match raw.trim() {
        value if value.eq_ignore_ascii_case(BATCH_METADATA_RPC_AUTO) => BatchMetadataRpcMode::Auto,
        value if value.eq_ignore_ascii_case(BATCH_METADATA_RPC_ON) => BatchMetadataRpcMode::On,
        value if value.eq_ignore_ascii_case(BATCH_METADATA_RPC_OFF) => BatchMetadataRpcMode::Off,
        _ => BatchMetadataRpcMode::Off,
    }
}

fn configured_batch_metadata_rpc_mode() -> Option<BatchMetadataRpcMode> {
    rustfs_utils::get_env_opt_str(ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE)
        .or_else(|| rustfs_utils::get_env_opt_str(ENV_RUSTFS_METADATA_BATCH_READ))
        .or_else(|| rustfs_utils::get_env_opt_str(LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC))
        .as_deref()
        .map(parse_batch_metadata_rpc_mode)
}

fn batch_metadata_rpc_mode_from_env() -> BatchMetadataRpcMode {
    configured_batch_metadata_rpc_mode().unwrap_or(BatchMetadataRpcMode::Off)
}

// An explicit batch needs no GET aggregation window. Honor the operator's
// existing override and negotiate with older peers when it is unset.
fn absence_batch_mode_from_env() -> BatchMetadataRpcMode {
    configured_batch_metadata_rpc_mode().unwrap_or(BatchMetadataRpcMode::Auto)
}

fn absence_batch_mode() -> BatchMetadataRpcMode {
    static MODE: std::sync::LazyLock<BatchMetadataRpcMode> = std::sync::LazyLock::new(absence_batch_mode_from_env);
    *MODE
}

pub(crate) fn absence_batch_enabled() -> bool {
    absence_batch_mode().should_attempt()
}

fn batch_metadata_rpc_mode() -> BatchMetadataRpcMode {
    // The gate cannot change at runtime; parse it once instead of re-reading
    // the environment on every batch RPC.
    static MODE: std::sync::LazyLock<BatchMetadataRpcMode> = std::sync::LazyLock::new(batch_metadata_rpc_mode_from_env);
    *MODE
}

fn record_batch_read_version_gate_decision(mode: BatchMetadataRpcMode, decision: &'static str) {
    counter!(
        "rustfs_remote_disk_batch_read_version_gate_total",
        "mode" => mode.as_str(),
        "decision" => decision
    )
    .increment(1);
}

struct ObservedWalkWriter<'a, W> {
    inner: &'a mut W,
    observation: &'a mut RemoteWalkGuard,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for ObservedWalkWriter<'_, W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match Pin::new(&mut *self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                self.observation.written(written);
                Poll::Ready(Ok(written))
            }
            result => result,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

#[derive(Debug)]
struct WalkCopyError {
    reason: RemoteWalkFailureReason,
    source: io::Error,
}

impl WalkCopyError {
    fn into_disk_error(self) -> DiskError {
        // Only a local output write/flush proves the metacache consumer closed.
        // An identical I/O kind from the remote input remains a transport failure.
        if matches!(self.reason, RemoteWalkFailureReason::Write | RemoteWalkFailureReason::Flush)
            && self.source.kind() == io::ErrorKind::BrokenPipe
            && self.source.get_ref().is_none()
        {
            DiskError::metacache_output_stream_closed()
        } else {
            DiskError::Io(self.source)
        }
    }
}

async fn copy_stream_with_buffer<R, W>(
    reader: &mut R,
    writer: &mut W,
    buffer_size: usize,
    observation: &mut RemoteWalkGuard,
) -> std::result::Result<u64, WalkCopyError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut copied = 0_u64;
    let mut buffer = vec![0_u8; buffer_size];
    let _scratch = observation.scratch_allocated(buffer.capacity());

    loop {
        let bytes_read = reader.read(&mut buffer).await.map_err(|source| WalkCopyError {
            reason: RemoteWalkFailureReason::Read,
            source,
        })?;
        observation.read(bytes_read);
        if bytes_read == 0 {
            writer.flush().await.map_err(|source| WalkCopyError {
                reason: RemoteWalkFailureReason::Flush,
                source,
            })?;
            return Ok(copied);
        }

        ObservedWalkWriter {
            inner: writer,
            observation,
        }
        .write_all(&buffer[..bytes_read])
        .await
        .map_err(|source| WalkCopyError {
            reason: RemoteWalkFailureReason::Write,
            source,
        })?;
        copied += u64::try_from(bytes_read).unwrap_or(u64::MAX);
    }
}

fn is_retryable_remote_body_error(error: &io::Error) -> bool {
    if error
        .get_ref()
        .and_then(|source| source.downcast_ref::<rustfs_rio::BodyStalled>())
        .is_some()
    {
        return true;
    }

    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::UnexpectedEof
    )
}

fn resumed_read_request(request: &ReadStreamRequest, emitted: usize) -> io::Result<ReadStreamRequest> {
    let offset = request
        .offset
        .checked_add(emitted)
        .ok_or_else(|| io::Error::other("remote read resume offset overflow"))?;
    let length = if request.length == 0 {
        0
    } else {
        request
            .length
            .checked_sub(emitted)
            .ok_or_else(|| io::Error::other("remote read resume offset exceeds requested length"))?
    };
    Ok(ReadStreamRequest {
        offset,
        length,
        ..request.clone()
    })
}

#[derive(Clone, Copy)]
struct RemoteReadTimeouts {
    body_stall: Option<Duration>,
    initial_read: Option<Duration>,
    recovery: Option<Duration>,
}

fn remote_read_timeouts(read_timeout: Duration) -> RemoteReadTimeouts {
    let Some(recovery) = read_timeout
        .checked_div(REMOTE_READ_TIMEOUT_PARTS)
        .filter(|timeout| !timeout.is_zero())
    else {
        return RemoteReadTimeouts {
            body_stall: None,
            initial_read: None,
            recovery: None,
        };
    };
    RemoteReadTimeouts {
        body_stall: Some(recovery),
        initial_read: Some(read_timeout.saturating_sub(recovery)),
        recovery: Some(recovery),
    }
}

async fn with_remote_read_recovery_timeout<T, F>(recovery_timeout: Option<Duration>, future: F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    match recovery_timeout {
        Some(recovery_timeout) => match time::timeout(recovery_timeout, future).await {
            Ok(result) => result,
            Err(_) => Err(DiskError::Timeout),
        },
        None => future.await,
    }
}

/// Mark a terminal fresh-shard recovery failure for adaptive retirement while
/// retaining its typed `DiskError` and original I/O kind. The decoder checks
/// the marker independently of the kind because not-found and transport
/// failures are terminal too, but must not be reported as timeouts.
fn remote_read_error_to_io(error: DiskError) -> io::Error {
    terminal_read_error_to_io(error)
}

/// Retire a remote shard after its stream can no longer be trusted.  A body
/// error that arrives after the one permitted resume is terminal: retaining
/// the reader would let the next stripe poll an already misaligned stream.
fn remote_terminal_io_error(error: io::Error) -> io::Error {
    if is_terminal_read_error(&error) {
        return error;
    }
    terminal_read_error_to_io(DiskError::from(error))
}

fn remote_terminal_message_to_io(message: &'static str) -> io::Error {
    terminal_read_error_to_io(DiskError::Io(io::Error::other(message)))
}

fn remote_terminal_eof_to_io() -> io::Error {
    terminal_read_error_to_io(DiskError::Io(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "remote read ended before requested length",
    )))
}

fn remote_terminal_task_error_to_io(error: JoinError) -> io::Error {
    terminal_read_error_to_io(DiskError::other(error))
}

struct AbortOnDropTask<T>(JoinHandle<T>);

impl<T> AbortOnDropTask<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self(handle)
    }
}

impl<T> Future for AbortOnDropTask<T>
where
    T: Send + 'static,
{
    type Output = std::result::Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().0).poll(cx)
    }
}

impl<T> Drop for AbortOnDropTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn retry_cutoff_elapsed(
    initial_read_timeout: &mut Option<Duration>,
    cutoff: &mut Option<Pin<Box<time::Sleep>>>,
    cx: &mut Context<'_>,
) -> bool {
    if cutoff.is_none()
        && let Some(timeout) = initial_read_timeout.take()
    {
        *cutoff = Some(Box::pin(time::sleep(timeout)));
    }
    cutoff.as_mut().is_some_and(|cutoff| cutoff.as_mut().poll(cx).is_ready())
}

type ReadResumeFuture = AbortOnDropTask<Result<FileReader>>;

struct RetryingRemoteReader {
    reader: Option<FileReader>,
    transport: Arc<dyn InternodeDataTransport>,
    request: ReadStreamRequest,
    background: bool,
    emitted: usize,
    retried: bool,
    initial_read_timeout: Option<Duration>,
    retry_cutoff: Option<Pin<Box<time::Sleep>>>,
    recovery_timeout: Option<Duration>,
    resume: Option<ReadResumeFuture>,
}

impl RetryingRemoteReader {
    fn new_with_timeouts(
        reader: FileReader,
        transport: Arc<dyn InternodeDataTransport>,
        request: ReadStreamRequest,
        initial_read_timeout: Option<Duration>,
        recovery_timeout: Option<Duration>,
    ) -> Self {
        Self {
            reader: Some(reader),
            transport,
            request,
            background: current_rpc_background_request(),
            emitted: 0,
            retried: false,
            initial_read_timeout,
            retry_cutoff: None,
            recovery_timeout,
            resume: None,
        }
    }

    fn start_resume(&mut self) -> io::Result<()> {
        if self.request.length != 0 && self.emitted >= self.request.length {
            self.reader = None;
            return Ok(());
        }
        let request = resumed_read_request(&self.request, self.emitted)?;
        let recovery_timeout = self.recovery_timeout;
        let transport = Arc::clone(&self.transport);
        self.resume = Some(AbortOnDropTask::new(tokio::spawn(with_rpc_background_request(
            self.background,
            async move { with_remote_read_recovery_timeout(recovery_timeout, transport.open_read_fresh(request)).await },
        ))));
        Ok(())
    }

    fn retry_cutoff_elapsed(&mut self, cx: &mut Context<'_>) -> bool {
        retry_cutoff_elapsed(&mut self.initial_read_timeout, &mut self.retry_cutoff, cx)
    }
}

impl AsyncRead for RetryingRemoteReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            // After the absolute cutoff, let initial progress win over a stale fresh-open.
            let resume_pending = if let Some(resume) = self.resume.as_mut() {
                match Pin::new(resume).poll(cx) {
                    Poll::Pending => true,
                    Poll::Ready(Ok(Ok(reader))) => {
                        self.resume = None;
                        self.reader = Some(reader);
                        false
                    }
                    Poll::Ready(Ok(Err(error))) => {
                        self.resume = None;
                        if self.reader.is_none() {
                            return Poll::Ready(Err(remote_read_error_to_io(error)));
                        }
                        continue;
                    }
                    Poll::Ready(Err(error)) => {
                        self.resume = None;
                        if self.reader.is_none() {
                            return Poll::Ready(Err(remote_terminal_task_error_to_io(error)));
                        }
                        continue;
                    }
                }
            } else {
                false
            };

            if !self.retried && self.retry_cutoff_elapsed(cx) {
                self.retried = true;
                if let Err(resume_error) = self.start_resume() {
                    return Poll::Ready(Err(resume_error));
                }
                continue;
            }

            let Some(reader) = self.reader.as_mut() else {
                if resume_pending {
                    return Poll::Pending;
                }
                return Poll::Ready(Ok(()));
            };
            let before = buf.filled().len();
            match Pin::new(reader).poll_read(cx, buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => {
                    let produced = buf.filled().len() - before;
                    self.emitted = match self.emitted.checked_add(produced) {
                        Some(emitted) => emitted,
                        None => return Poll::Ready(Err(io::Error::other("remote read emitted byte count overflow"))),
                    };
                    if resume_pending {
                        if produced == 0 && (self.request.length == 0 || self.emitted >= self.request.length) {
                            self.resume = None;
                        } else if produced == 0 {
                            self.reader = None;
                            continue;
                        } else {
                            self.resume = None;
                        }
                    } else if produced == 0 && self.request.length != 0 && self.emitted < self.request.length {
                        self.reader = None;
                        return Poll::Ready(Err(remote_terminal_eof_to_io()));
                    }
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Err(error)) if !self.retried && is_retryable_remote_body_error(&error) => {
                    self.retried = true;
                    self.reader = None;
                    if let Err(resume_error) = self.start_resume() {
                        return Poll::Ready(Err(resume_error));
                    }
                    continue;
                }
                Poll::Ready(Err(error)) if resume_pending && is_retryable_remote_body_error(&error) => {
                    self.reader = None;
                    continue;
                }
                Poll::Ready(Err(error)) => {
                    self.reader = None;
                    return Poll::Ready(Err(remote_terminal_io_error(error)));
                }
            }
        }
    }
}

type ChunkResumeFuture = AbortOnDropTask<Result<Option<rustfs_rio::ChunkReaderBox>>>;

struct RetryingRemoteChunkReader {
    reader: Option<rustfs_rio::ChunkReaderBox>,
    transport: Arc<dyn InternodeDataTransport>,
    request: ReadStreamRequest,
    background: bool,
    emitted: usize,
    retried: bool,
    initial_read_timeout: Option<Duration>,
    retry_cutoff: Option<Pin<Box<time::Sleep>>>,
    recovery_timeout: Option<Duration>,
    resume: Option<ChunkResumeFuture>,
}

impl RetryingRemoteChunkReader {
    fn new_with_timeouts(
        reader: rustfs_rio::ChunkReaderBox,
        transport: Arc<dyn InternodeDataTransport>,
        request: ReadStreamRequest,
        initial_read_timeout: Option<Duration>,
        recovery_timeout: Option<Duration>,
    ) -> Self {
        Self {
            reader: Some(reader),
            transport,
            request,
            background: current_rpc_background_request(),
            emitted: 0,
            retried: false,
            initial_read_timeout,
            retry_cutoff: None,
            recovery_timeout,
            resume: None,
        }
    }

    fn start_resume(&mut self) -> io::Result<()> {
        if self.request.length != 0 && self.emitted >= self.request.length {
            self.reader = None;
            return Ok(());
        }
        let request = resumed_read_request(&self.request, self.emitted)?;
        let recovery_timeout = self.recovery_timeout;
        let transport = Arc::clone(&self.transport);
        self.resume = Some(AbortOnDropTask::new(tokio::spawn(with_rpc_background_request(
            self.background,
            async move { with_remote_read_recovery_timeout(recovery_timeout, transport.open_read_chunks_fresh(request)).await },
        ))));
        Ok(())
    }

    fn retry_cutoff_elapsed(&mut self, cx: &mut Context<'_>) -> bool {
        retry_cutoff_elapsed(&mut self.initial_read_timeout, &mut self.retry_cutoff, cx)
    }
}

impl AsyncRead for RetryingRemoteChunkReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        match rustfs_rio::ChunkReader::poll_read_chunk(self.as_mut(), cx, buf.remaining()) {
            Poll::Ready(Ok(Some(chunk))) => {
                buf.put_slice(&chunk);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Ok(None)) => Poll::Ready(Ok(())),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl rustfs_rio::ChunkReader for RetryingRemoteChunkReader {
    fn poll_read_chunk(mut self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
        loop {
            let resume_pending = if let Some(resume) = self.resume.as_mut() {
                match Pin::new(resume).poll(cx) {
                    Poll::Pending => true,
                    Poll::Ready(Ok(Ok(Some(reader)))) => {
                        self.resume = None;
                        self.reader = Some(reader);
                        false
                    }
                    Poll::Ready(Ok(Ok(None))) => {
                        self.resume = None;
                        if self.reader.is_none() {
                            return Poll::Ready(Err(remote_terminal_message_to_io(
                                "remote resume transport did not provide a chunk reader",
                            )));
                        }
                        continue;
                    }
                    Poll::Ready(Ok(Err(error))) => {
                        self.resume = None;
                        if self.reader.is_none() {
                            return Poll::Ready(Err(remote_read_error_to_io(error)));
                        }
                        continue;
                    }
                    Poll::Ready(Err(error)) => {
                        self.resume = None;
                        if self.reader.is_none() {
                            return Poll::Ready(Err(remote_terminal_task_error_to_io(error)));
                        }
                        continue;
                    }
                }
            } else {
                false
            };

            if !self.retried && self.retry_cutoff_elapsed(cx) {
                self.retried = true;
                if let Err(resume_error) = self.start_resume() {
                    return Poll::Ready(Err(resume_error));
                }
                continue;
            }

            let Some(reader) = self.reader.as_mut() else {
                if resume_pending {
                    return Poll::Pending;
                }
                return Poll::Ready(Ok(None));
            };
            match rustfs_rio::ChunkReader::poll_read_chunk(Pin::new(reader.as_mut()), cx, max) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(Some(chunk))) => {
                    self.emitted = match self.emitted.checked_add(chunk.len()) {
                        Some(emitted) => emitted,
                        None => return Poll::Ready(Err(io::Error::other("remote read emitted byte count overflow"))),
                    };
                    if resume_pending {
                        self.resume = None;
                    }
                    return Poll::Ready(Ok(Some(chunk)));
                }
                Poll::Ready(Ok(None)) if resume_pending => {
                    // A clean EOF from the original stream wins when the
                    // request is unbounded (or has already emitted its full
                    // bounded length).  Waiting for a speculative fresh open
                    // in that case can turn a successful read into a recovery
                    // timeout, especially on the read_file/unbounded path.
                    if self.request.length == 0 || self.emitted >= self.request.length {
                        self.reader = None;
                        self.resume = None;
                        return Poll::Ready(Ok(None));
                    }
                    self.reader = None;
                    continue;
                }
                Poll::Ready(Ok(None)) => {
                    if self.request.length != 0 && self.emitted < self.request.length {
                        self.reader = None;
                        return Poll::Ready(Err(remote_terminal_eof_to_io()));
                    }
                    return Poll::Ready(Ok(None));
                }
                Poll::Ready(Err(error)) if !self.retried && is_retryable_remote_body_error(&error) => {
                    self.retried = true;
                    self.reader = None;
                    if let Err(resume_error) = self.start_resume() {
                        return Poll::Ready(Err(resume_error));
                    }
                    continue;
                }
                Poll::Ready(Err(error)) if resume_pending && is_retryable_remote_body_error(&error) => {
                    self.reader = None;
                    continue;
                }
                Poll::Ready(Err(error)) => {
                    self.reader = None;
                    return Poll::Ready(Err(remote_terminal_io_error(error)));
                }
            }
        }
    }
}

#[derive(Debug)]
pub struct RemoteDisk {
    /// Stable identity for this handle instance; replacement handles receive a new identity.
    handle_id: Uuid,
    pub id: Mutex<Option<Uuid>>,
    pub addr: String,
    endpoint: Endpoint,
    pub scanning: Arc<AtomicU32>,
    /// Whether health checking is enabled
    health_check: bool,
    /// Ensures `enable_health_check` spawns at most one active monitor per handle
    health_monitor_started: AtomicBool,
    /// Health tracker for connection monitoring
    health: Arc<DiskHealthTracker>,
    /// Per-peer RPC progress and multi-disk timeout correlation state
    peer_health: Arc<PeerHealthState>,
    /// Cancellation token for monitoring tasks
    cancel_token: CancellationToken,
    recovery_monitor_active: Arc<AtomicBool>,
    #[cfg(test)]
    recovery_monitor_start_count: Arc<AtomicU32>,
    #[cfg(test)]
    recovery_monitor_teardown_hook: Arc<tokio::sync::Mutex<Option<Arc<RecoveryMonitorTeardownHook>>>>,
    data_transport: Arc<dyn InternodeDataTransport>,
    #[cfg(feature = "internode-transport")]
    external_streams: bool,
    /// Bound the per-operation failure warnings of this peer. An unreachable
    /// peer fails every in-flight shard operation; the counters keep the exact
    /// numbers per operation. Per handle, so one peer cannot hide another's.
    timeout_logs: rustfs_utils::LogThrottle,
    network_error_logs: rustfs_utils::LogThrottle,
    /// Optional per-peer gate held through complete bulk-unary decoding and validation.
    bulk_body_admission: Option<Arc<Semaphore>>,
    bulk_body_wait_timeout: Duration,
    rename_admission: Option<Arc<Semaphore>>,
}

impl Drop for RemoteDisk {
    fn drop(&mut self) {
        self.cancel_token.cancel();
    }
}

/// Shortest gap between two failure warnings of one kind from one remote disk.
const REMOTE_DISK_RPC_FAILURE_LOG_INTERVAL_MS: u64 = 5_000;
const BULK_BODY_ADMISSION_REGISTRY_CAPACITY: usize = 512;

#[derive(Default)]
struct BulkBodyAdmissionRegistry {
    peers: HashMap<String, Weak<Semaphore>>,
    overflow: Option<Arc<Semaphore>>,
}

static BULK_BODY_ADMISSION_REGISTRY: std::sync::LazyLock<StdMutex<BulkBodyAdmissionRegistry>> =
    std::sync::LazyLock::new(|| StdMutex::new(BulkBodyAdmissionRegistry::default()));

const ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH: &str = "RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH";
const RENAME_ADMISSION_REGISTRY_CAPACITY: usize = 512;

#[derive(Default)]
struct RenameAdmissionRegistry {
    peers: HashMap<String, Weak<Semaphore>>,
    overflow: Option<Arc<Semaphore>>,
}

static RENAME_ADMISSION_REGISTRY: std::sync::LazyLock<StdMutex<RenameAdmissionRegistry>> =
    std::sync::LazyLock::new(|| StdMutex::new(RenameAdmissionRegistry::default()));

fn peer_rename_admission(addr: &str, enabled: bool) -> Option<Arc<Semaphore>> {
    if !enabled {
        return None;
    }
    let mut registry = RENAME_ADMISSION_REGISTRY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(semaphore) = registry.peers.get(addr).and_then(Weak::upgrade) {
        return Some(semaphore);
    }
    if registry.peers.len() >= RENAME_ADMISSION_REGISTRY_CAPACITY {
        registry.peers.retain(|_, semaphore| semaphore.strong_count() > 0);
    }
    if registry.peers.len() >= RENAME_ADMISSION_REGISTRY_CAPACITY {
        return Some(Arc::clone(registry.overflow.get_or_insert_with(|| {
            Arc::new(Semaphore::new(rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT))
        })));
    }
    let semaphore = Arc::new(Semaphore::new(rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT));
    registry.peers.insert(addr.to_owned(), Arc::downgrade(&semaphore));
    Some(semaphore)
}

struct RenameAdmissionGrant {
    permit: Option<OwnedSemaphorePermit>,
    batch: bool,
}

struct QuarantinedRenamePermit {
    permit: Option<OwnedSemaphorePermit>,
    batch: bool,
    items: usize,
}

impl Drop for QuarantinedRenamePermit {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };
        drop(permit);
        rustfs_io_metrics::record_ecstore_rename_quarantine_released(self.batch, self.items);
    }
}

impl RenameAdmissionGrant {
    fn release_one(&mut self) -> bool {
        self.permit.as_mut().is_some_and(|permit| permit.split(1).is_some())
    }

    fn release_all(mut self) {
        drop(self.permit.take());
    }

    fn quarantine_after_ambiguity(mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };
        let items = permit.num_permits();
        if items == 0 {
            return;
        }
        // The RPC deadline has already expired when timeout ambiguity is
        // detected. Hold admission for another operation timeout so detached
        // server-side disk work cannot immediately be replaced by new work.
        let hold = get_max_timeout_duration();
        let release_at = tokio::time::Instant::now() + hold;
        rustfs_io_metrics::record_ecstore_rename_quarantine(self.batch, items, hold);
        let permit = QuarantinedRenamePermit {
            permit: Some(permit),
            batch: self.batch,
            items,
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                tokio::time::sleep_until(release_at).await;
                drop(permit);
            });
        } else {
            // Without a runtime there is no safe deadline task. Leaking until
            // process exit is safer than admitting work over a still-running mutation.
            rustfs_io_metrics::record_ecstore_rename_quarantine_no_runtime(self.batch, items);
            std::mem::forget(permit);
        }
    }
}

struct RenameBatchCallGuard {
    admission: Option<RenameAdmissionGrant>,
    deadline: tokio::time::Instant,
    dispatch_state: RenameAdmissionDispatchState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RenameAdmissionDispatchState {
    NotDispatched,
    MayHavePublished,
}

impl RenameBatchCallGuard {
    fn mark_dispatched(&mut self) {
        self.dispatch_state = RenameAdmissionDispatchState::MayHavePublished;
    }

    fn complete(mut self) {
        debug_assert_eq!(self.dispatch_state, RenameAdmissionDispatchState::MayHavePublished);
        if let Some(admission) = self.admission.take() {
            admission.release_all();
        }
    }

    fn release_without_quarantine(mut self) {
        if let Some(admission) = self.admission.take() {
            admission.release_all();
        }
    }

    fn into_stream(
        mut self,
        inner: RenameReplies,
        expected_mask: u16,
        dispatch_deadline: Option<RenameDispatchDeadline>,
    ) -> RemoteRenameBatchStream {
        debug_assert_eq!(self.dispatch_state, RenameAdmissionDispatchState::MayHavePublished);
        RemoteRenameBatchStream {
            inner,
            expected_mask,
            seen_mask: 0,
            admission: self.admission.take(),
            deadline: self.deadline,
            dispatch_deadline,
            terminal: false,
            stream_started_at: rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now),
            first_item_at: None,
        }
    }
}

impl Drop for RenameBatchCallGuard {
    fn drop(&mut self) {
        if self.dispatch_state == RenameAdmissionDispatchState::MayHavePublished
            && let Some(admission) = self.admission.take()
        {
            admission.quarantine_after_ambiguity();
        }
    }
}

pub(crate) struct RenameBatchClientItem<'a> {
    pub slot: usize,
    pub disk: String,
    pub file_info: &'a FileInfo,
}

pub(crate) enum RenameBatchStartError {
    NotDispatched(Error),
    UnsupportedBeforeStream,
    MayHavePublished(Error),
}

pub(crate) struct RemoteRenameBatchOutcome {
    pub slot: usize,
    pub result: Result<RenameDataResp>,
}

#[derive(Debug)]
pub(crate) enum RenameBatchFailure {
    Rejected(Error),
    Ambiguous(Error),
}

enum RenameReplies {
    Batch(Streaming<RenameDataBatchResult>),
    Session(super::rename_stream::Replies),
}

impl RenameReplies {
    async fn message(&mut self) -> std::result::Result<Option<RenameDataBatchResult>, RenameBatchFailure> {
        match self {
            Self::Batch(stream) => stream
                .message()
                .await
                .map_err(|status| RenameBatchFailure::Ambiguous(status.into())),
            Self::Session(replies) => replies.rx.recv().await.transpose(),
        }
    }
}

pub(crate) struct RemoteRenameBatchStream {
    inner: RenameReplies,
    expected_mask: u16,
    seen_mask: u16,
    admission: Option<RenameAdmissionGrant>,
    deadline: tokio::time::Instant,
    dispatch_deadline: Option<RenameDispatchDeadline>,
    terminal: bool,
    stream_started_at: Option<Instant>,
    first_item_at: Option<Instant>,
}

impl RemoteRenameBatchStream {
    pub(crate) fn first_reply(&self) -> Option<super::rename_stream::FirstReply> {
        match &self.inner {
            RenameReplies::Session(replies) => Some(replies.first.clone()),
            RenameReplies::Batch(_) => None,
        }
    }

    fn terminate_ambiguous(&mut self, error: Error) -> RenameBatchFailure {
        if !self.terminal {
            let missing = (self.expected_mask & !self.seen_mask).count_ones() as usize;
            rustfs_io_metrics::record_ecstore_rename_batch_terminal_missing(missing);
        }
        self.terminal = true;
        if let Some(admission) = self.admission.take() {
            admission.quarantine_after_ambiguity();
        }
        RenameBatchFailure::Ambiguous(error)
    }

    pub(crate) async fn next_outcome(&mut self) -> std::result::Result<Option<RemoteRenameBatchOutcome>, RenameBatchFailure> {
        if self.terminal {
            return Ok(None);
        }
        let dispatch_deadline = self.dispatch_deadline.clone();
        let response = tokio::select! {
            biased;
            response = tokio::time::timeout_at(self.deadline, self.inner.message()) => match response {
                Err(_) => return Err(self.terminate_ambiguous(DiskError::Timeout)),
                Ok(Err(RenameBatchFailure::Ambiguous(error))) => return Err(self.terminate_ambiguous(error)),
                Ok(Err(rejection @ RenameBatchFailure::Rejected(_))) => {
                    if self.seen_mask != 0 {
                        return Err(self.terminate_ambiguous(DiskError::Unexpected));
                    }
                    self.terminal = true;
                    if let Some(admission) = self.admission.take() {
                        admission.release_all();
                    }
                    return Err(rejection);
                }
                Ok(Ok(response)) => response,
            },
            () = wait_for_rename_dispatch_deadline(dispatch_deadline) => {
                return Err(self.terminate_ambiguous(DiskError::Timeout));
            }
        };
        let response = match response {
            None if self.seen_mask == self.expected_mask => {
                self.terminal = true;
                return Ok(None);
            }
            None => return Err(self.terminate_ambiguous(DiskError::Unexpected)),
            Some(response) => response,
        };
        let Ok(slot) = usize::try_from(response.item_index) else {
            return Err(self.terminate_ambiguous(DiskError::Unexpected));
        };
        if slot >= 16 {
            return Err(self.terminate_ambiguous(DiskError::Unexpected));
        }
        let bit = 1_u16 << slot;
        if self.expected_mask & bit == 0 || self.seen_mask & bit != 0 {
            return Err(self.terminate_ambiguous(DiskError::Unexpected));
        }
        self.seen_mask |= bit;
        if self.admission.as_mut().is_some_and(|admission| !admission.release_one()) {
            return Err(self.terminate_ambiguous(DiskError::Unexpected));
        }
        if let Some(stream_started_at) = self.stream_started_at {
            let completed_at = Instant::now();
            match self.first_item_at {
                Some(first_item_at) if self.seen_mask == self.expected_mask => {
                    rustfs_io_metrics::record_ecstore_rename_batch_client_first_to_last(
                        completed_at.saturating_duration_since(first_item_at),
                    );
                }
                Some(_) => {}
                None => {
                    rustfs_io_metrics::record_ecstore_rename_batch_client_stream_to_first(
                        completed_at.saturating_duration_since(stream_started_at),
                    );
                    self.first_item_at = Some(completed_at);
                    if self.seen_mask == self.expected_mask {
                        rustfs_io_metrics::record_ecstore_rename_batch_client_first_to_last(Duration::ZERO);
                    }
                }
            }
        }
        rustfs_io_metrics::record_ecstore_rename_batch_item_completed();
        let result = if response.success {
            if response.error.is_some() {
                Err(DiskError::FileCorrupt)
            } else {
                decode_msgpack_strict(&response.rename_data_resp_msgpack)
            }
        } else {
            Err(response.error.unwrap_or_default().into())
        };
        Ok(Some(RemoteRenameBatchOutcome { slot, result }))
    }
}

impl Drop for RemoteRenameBatchStream {
    fn drop(&mut self) {
        if !self.terminal {
            let missing = (self.expected_mask & !self.seen_mask).count_ones() as usize;
            rustfs_io_metrics::record_ecstore_rename_batch_terminal_missing(missing);
        }
        if let Some(admission) = self.admission.take() {
            admission.quarantine_after_ambiguity();
        }
    }
}

struct BulkBodyPermit {
    _metrics: rustfs_io_metrics::internode_metrics::InternodeBulkBodyAdmissionGuard,
    _permit: OwnedSemaphorePermit,
}

fn bulk_body_concurrency_limit() -> Result<usize> {
    let limit = rustfs_utils::get_env_usize(
        rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT,
        rustfs_config::DEFAULT_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT,
    );
    if limit > Semaphore::MAX_PERMITS {
        return Err(Error::other("internode bulk-body concurrency exceeds the semaphore capacity limit"));
    }
    Ok(limit)
}

fn bulk_body_wait_timeout() -> Duration {
    Duration::from_millis(
        rustfs_utils::get_env_u64(
            rustfs_config::ENV_INTERNODE_BULK_BODY_WAIT_TIMEOUT_MS,
            rustfs_config::DEFAULT_INTERNODE_BULK_BODY_WAIT_TIMEOUT_MS,
        )
        .max(1),
    )
}

fn peer_bulk_body_admission(addr: &str, limit: usize) -> Option<Arc<Semaphore>> {
    if limit == 0 {
        return None;
    }
    let mut registry = BULK_BODY_ADMISSION_REGISTRY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(semaphore) = registry.peers.get(addr).and_then(Weak::upgrade) {
        return Some(semaphore);
    }
    if registry.peers.len() >= BULK_BODY_ADMISSION_REGISTRY_CAPACITY {
        registry.peers.retain(|_, semaphore| semaphore.strong_count() > 0);
    }
    if registry.peers.len() >= BULK_BODY_ADMISSION_REGISTRY_CAPACITY {
        return Some(Arc::clone(registry.overflow.get_or_insert_with(|| Arc::new(Semaphore::new(limit)))));
    }
    let semaphore = Arc::new(Semaphore::new(limit));
    registry.peers.insert(addr.to_owned(), Arc::downgrade(&semaphore));
    Some(semaphore)
}

// The monitor owns both health views without retaining the RemoteDisk handle.
struct HealthMonitorState {
    disk: Arc<DiskHealthTracker>,
    peer: Arc<PeerHealthState>,
}

struct RecoveryMonitorLease {
    active: Arc<AtomicBool>,
}

impl Drop for RecoveryMonitorLease {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
struct RecoveryMonitorTeardownHook {
    arrived: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(test)]
#[derive(Clone)]
struct RecoveryMonitorTestState {
    start_count: Arc<AtomicU32>,
    teardown_hook: Arc<tokio::sync::Mutex<Option<Arc<RecoveryMonitorTeardownHook>>>>,
}

// ── Connection lifecycle (grpc-optimization P3) ──

/// Whether to prewarm the internode control channel in the background at construction (default off).
fn internode_prewarm_enabled() -> bool {
    rustfs_utils::get_env_bool(rustfs_config::ENV_INTERNODE_PREWARM, rustfs_config::DEFAULT_INTERNODE_PREWARM)
}

/// Whether to fast-fail RPCs to peers already marked offline (default off).
fn internode_offline_bypass_enabled() -> bool {
    rustfs_utils::get_env_bool(
        rustfs_config::ENV_INTERNODE_OFFLINE_BYPASS,
        rustfs_config::DEFAULT_INTERNODE_OFFLINE_BYPASS,
    )
}

/// Re-probe interval for the offline bypass (>= 1s).
fn internode_offline_reprobe_interval() -> Duration {
    Duration::from_secs(
        rustfs_utils::get_env_u64(
            rustfs_config::ENV_INTERNODE_OFFLINE_REPROBE_SECS,
            rustfs_config::DEFAULT_INTERNODE_OFFLINE_REPROBE_SECS,
        )
        .max(1),
    )
}

/// If the offline bypass is enabled and `addr` is marked offline, return a reason string to
/// fast-fail with instead of paying the connect timeout (grpc-optimization P3-2). Self-healing:
/// one request per re-probe interval is let through so the peer can recover. Shared by the data
/// path (`remote_disk`) and the lock path (`remote_locker`).
pub(crate) fn internode_offline_bypass_reason(addr: &str) -> Option<String> {
    if internode_offline_bypass_enabled()
        && rustfs_io_metrics::internode_metrics::cluster_peer_should_bypass(addr, internode_offline_reprobe_interval())
    {
        return Some(format!("internode peer {addr} offline; fast-fail bypass (P3)"));
    }
    None
}

/// Number of extra attempts for idempotent read-only control-plane and object-read RPCs on
/// transient network failures (grpc-optimization P3-3). Defaults to `1` so a single reset-by-peer
/// during the read-after-write window does not erode read quorum (#2761). Write/lock RPCs never retry.
fn internode_idempotent_read_retries() -> usize {
    rustfs_utils::get_env_usize(
        rustfs_config::ENV_INTERNODE_IDEMPOTENT_READ_RETRIES,
        rustfs_config::DEFAULT_INTERNODE_IDEMPOTENT_READ_RETRIES,
    )
}

/// Peers for which a control-channel prewarm has already been triggered, to dedup the N remote
/// disks that map to a single peer address.
static PREWARMED_PEERS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

/// Returns `true` when an RPC outcome proves that the target drive itself executed the
/// operation (`Ok(_)` or a definitive remote drive domain error).
pub(crate) fn is_drive_operation_progress<T>(result: &Result<T>) -> bool {
    match result {
        Ok(_) => true,
        Err(err) => crate::disk::disk_store::is_drive_domain_error_progress(err),
    }
}

pub(super) fn is_boot_epoch_changed_status(status: &tonic::Status) -> bool {
    status.code() == Code::Unavailable && status.message() == "RPC boot epoch changed"
}

fn is_boot_epoch_changed_disk_error(err: &DiskError) -> bool {
    matches!(
        err,
        DiskError::Io(io_err)
            if crate::cluster::rpc::client::embedded_tonic_status(io_err).is_some_and(is_boot_epoch_changed_status)
    )
}

fn did_peer_restart_since_online(
    current_boot_epoch: Option<Uuid>,
    last_online_boot_epoch: Option<Uuid>,
    initial_boot_epoch: Option<Uuid>,
    last_restarted_boot_epoch: Option<Uuid>,
) -> bool {
    let Some(epoch) = current_boot_epoch else {
        return false;
    };
    match last_online_boot_epoch {
        Some(last_online) => last_online != epoch,
        None => initial_boot_epoch.is_some_and(|init| init != epoch) || last_restarted_boot_epoch == Some(epoch),
    }
}

enum RecoveryProbeAttempt {
    Succeeded(rustfs_protos::proto_gen::node_service::DiskInfoResponse),
    RetryBootEpochChanged,
    Failed { error: Error, should_evict: bool },
}

fn classify_recovery_disk_info_attempt(
    result: std::result::Result<tonic::Response<rustfs_protos::proto_gen::node_service::DiskInfoResponse>, tonic::Status>,
    allow_epoch_retry: bool,
) -> RecoveryProbeAttempt {
    match result {
        Ok(response) => RecoveryProbeAttempt::Succeeded(response.into_inner()),
        Err(status) if allow_epoch_retry && is_boot_epoch_changed_status(&status) => RecoveryProbeAttempt::RetryBootEpochChanged,
        Err(status) => {
            let should_evict = !is_boot_epoch_changed_status(&status);
            RecoveryProbeAttempt::Failed {
                error: Error::from(status),
                should_evict,
            }
        }
    }
}

/// Returns `true` when an RPC outcome proves that the remote peer's gRPC server answered
/// cleanly (`is_drive_operation_progress`, an authenticated `boot_epoch` rotation rejection,
/// OR a definitive drive-unavailable / unsupported RPC reply from that peer), rather than a
/// timeout, transport failure, local admission rejection, or corrupt/unexpected envelope.
pub(crate) fn is_host_rpc_progress<T>(result: &Result<T>) -> bool {
    match result {
        Ok(_) => true,
        Err(error) => is_host_rpc_reply_error(error),
    }
}

fn is_host_rpc_reply_error(error: &DiskError) -> bool {
    crate::disk::disk_store::is_drive_domain_error_progress(error)
        || is_boot_epoch_changed_disk_error(error)
        || matches!(
            error,
            DiskError::FaultyDisk
                | DiskError::DiskNotFound
                | DiskError::UnformattedDisk
                | DiskError::DiskFull
                | DiskError::GuardedDeleteUnsupported
                | DiskError::UnsupportedDisk
                | DiskError::DeleteRecoveryWorkLimit
        )
}

/// Tracks multi-disk timeout bursts per peer `addr` so that when a single host
/// stops answering across multiple drives (e.g. `SIGSTOP` grey failure in 3x4),
/// sibling drives on that host fast-fail instead of each paying independent 5-10s
/// timeouts. A single disk timing out never triggers host-level fast-fail, and
/// any successful RPC or periodic re-probe advances progress and clears degradation
/// inside the same per-peer synchronization boundary.
#[derive(Debug, Default)]
struct PeerTimeoutInner {
    progress: u64,
    timed_out_endpoints: std::collections::HashMap<String, tokio::time::Instant>,
    degraded_until: Option<tokio::time::Instant>,
    last_probe_allowed: Option<tokio::time::Instant>,
    last_restarted_boot_epoch: Option<Uuid>,
    quorum_probe_in_flight: std::collections::HashSet<String>,
    quorum_probe_failed_until: std::collections::HashMap<String, tokio::time::Instant>,
    degraded_token: CancellationToken,
    last_tcp_probe_ok: Option<tokio::time::Instant>,
}

struct QuorumProbeFlightGuard<'a> {
    peer_health: &'a PeerHealthState,
    endpoint: String,
    progress_before: u64,
    succeeded: bool,
}

impl Drop for QuorumProbeFlightGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.peer_health.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.quorum_probe_in_flight.remove(&self.endpoint);
        if self.succeeded {
            inner.quorum_probe_failed_until.remove(&self.endpoint);
        }
    }
}

#[derive(Debug)]
pub(crate) struct PeerHealthState {
    reads: super::read_version_stream::PeerReads,
    writes: super::rename_stream::PeerWrites,
    progress_atomic: AtomicU64,
    degraded_flag: AtomicBool,
    inner: std::sync::Mutex<PeerTimeoutInner>,
    recovery_probe_tx: tokio::sync::watch::Sender<u64>,
}

impl Default for PeerHealthState {
    fn default() -> Self {
        let (recovery_probe_tx, _) = tokio::sync::watch::channel(0_u64);
        Self {
            reads: Default::default(),
            writes: Default::default(),
            progress_atomic: AtomicU64::new(0),
            degraded_flag: AtomicBool::new(false),
            inner: std::sync::Mutex::new(PeerTimeoutInner::default()),
            recovery_probe_tx,
        }
    }
}

impl PeerHealthState {
    fn reset_degraded_token_locked(inner: &mut PeerTimeoutInner) {
        if inner.degraded_token.is_cancelled() {
            inner.degraded_token = CancellationToken::new();
        }
    }

    #[inline]
    pub(crate) fn dispatch_progress(&self) -> u64 {
        self.progress_atomic.load(Ordering::Acquire)
    }

    pub(crate) fn notify_recovery_probe(&self) {
        self.recovery_probe_tx.send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    pub(crate) fn subscribe_recovery_probe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.recovery_probe_tx.subscribe()
    }

    pub(crate) fn has_recent_tcp_probe_ok(&self, window: Duration) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .last_tcp_probe_ok
            .is_some_and(|at| tokio::time::Instant::now().saturating_duration_since(at) < window)
    }

    pub(crate) fn record_tcp_probe_ok(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.last_tcp_probe_ok = Some(tokio::time::Instant::now());
    }

    pub(crate) fn record_authenticated_restart(&self, new_epoch: Uuid) {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            inner.last_restarted_boot_epoch = Some(new_epoch);
            inner.progress = inner.progress.wrapping_add(1);
            self.progress_atomic.store(inner.progress, Ordering::Release);
            inner.timed_out_endpoints.clear();
            inner.degraded_until = None;
            inner.last_probe_allowed = None;
            inner.quorum_probe_failed_until.clear();
            self.degraded_flag.store(false, Ordering::Release);
            Self::reset_degraded_token_locked(&mut inner);
        }
        self.notify_recovery_probe();
    }

    pub(crate) fn last_restarted_boot_epoch(&self) -> Option<Uuid> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .last_restarted_boot_epoch
    }

    pub(crate) fn has_progressed_since(&self, progress_before: u64) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.progress != progress_before
    }

    pub(crate) fn record_success(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.progress = inner.progress.wrapping_add(1);
        self.progress_atomic.store(inner.progress, Ordering::Release);
        inner.timed_out_endpoints.clear();
        inner.degraded_until = None;
        inner.last_probe_allowed = None;
        inner.quorum_probe_failed_until.clear();
        self.degraded_flag.store(false, Ordering::Release);
        Self::reset_degraded_token_locked(&mut inner);
    }

    /// Admit at most one in-flight on-demand quorum recovery probe per endpoint,
    /// and suppress repeated probes against an endpoint whose recovery probe recently
    /// failed (`QUORUM_RECOVERY_PROBE_FAIL_COOLDOWN`). Keyed per endpoint so one
    /// faulty/unmounted disk never suppresses probes on healthy sibling disks on the
    /// same peer, while preventing probe storms and 1s tail pileups under concurrent
    /// requests when a disk or peer is black-holed.
    fn try_begin_quorum_recovery_probe(&self, endpoint: &str) -> Option<QuorumProbeFlightGuard<'_>> {
        let now = tokio::time::Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.quorum_probe_failed_until.retain(|_, until| now < *until);
        if inner.quorum_probe_failed_until.contains_key(endpoint) {
            return None;
        }
        if inner.quorum_probe_in_flight.contains(endpoint) {
            return None;
        }
        let endpoint = endpoint.to_owned();
        let progress_before = inner.progress;
        inner.quorum_probe_in_flight.insert(endpoint.clone());
        Some(QuorumProbeFlightGuard {
            peer_health: self,
            endpoint,
            progress_before,
            succeeded: false,
        })
    }

    /// Arm the per-endpoint failed-probe cooldown only if the peer has made zero
    /// RPC progress since `progress_before`, verified inside the per-peer mutex so
    /// a stale timed-out probe cannot re-arm cooldown after `record_success()` or
    /// `record_authenticated_restart()` cleared it.
    fn record_quorum_recovery_probe_failure(&self, endpoint: &str, progress_before: u64) -> bool {
        let now = tokio::time::Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.progress != progress_before {
            return false;
        }
        inner.quorum_probe_failed_until.retain(|_, until| now < *until);
        inner
            .quorum_probe_failed_until
            .insert(endpoint.to_owned(), now + QUORUM_RECOVERY_PROBE_FAIL_COOLDOWN);
        true
    }

    /// Record a timed-out endpoint only if this peer has made zero RPC progress since
    /// `progress_before`, verified inside the per-peer mutex so concurrent successes
    /// and timeouts cannot interleave out of order. Returns `true` iff the peer stalled.
    pub(crate) fn record_timeout_if_stalled(&self, endpoint: &str, progress_before: u64) -> bool {
        let now = tokio::time::Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.progress != progress_before {
            return false;
        }
        Self::insert_timeout_locked(&mut inner, &self.degraded_flag, endpoint, now);
        true
    }

    #[cfg(test)]
    fn record_unconditional_timeout(&self, endpoint: &str) {
        let now = tokio::time::Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::insert_timeout_locked(&mut inner, &self.degraded_flag, endpoint, now);
    }

    fn insert_timeout_locked(
        inner: &mut PeerTimeoutInner,
        degraded_flag: &AtomicBool,
        endpoint: &str,
        now: tokio::time::Instant,
    ) {
        inner
            .timed_out_endpoints
            .retain(|_, ts| now.saturating_duration_since(*ts) <= HOST_TIMEOUT_CORRELATION_WINDOW);
        inner.timed_out_endpoints.insert(endpoint.to_owned(), now);
        if inner.timed_out_endpoints.len() >= HOST_TIMEOUT_MIN_DISTINCT_DISKS {
            inner.degraded_until = Some(now + HOST_TIMEOUT_DEGRADATION_TTL);
            inner.last_probe_allowed.get_or_insert(now);
            degraded_flag.store(true, Ordering::Release);
            inner.degraded_token.cancel();
        }
    }

    #[cfg(test)]
    fn clear_degradation(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.timed_out_endpoints.clear();
        inner.degraded_until = None;
        inner.last_probe_allowed = None;
        inner.quorum_probe_failed_until.clear();
        self.degraded_flag.store(false, Ordering::Release);
        Self::reset_degraded_token_locked(&mut inner);
    }

    /// Returns a cancellation token that is cancelled as soon as this peer host
    /// enters timeout-based degradation (and already cancelled if currently degraded).
    /// After recovery or TTL expiration, subsequent calls receive a fresh token.
    pub(crate) fn degraded_token(&self) -> CancellationToken {
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(until) = inner.degraded_until
            && tokio::time::Instant::now() >= until
        {
            inner.degraded_until = None;
            self.degraded_flag.store(false, Ordering::Release);
            Self::reset_degraded_token_locked(&mut inner);
        }
        inner.degraded_token.clone()
    }

    pub(crate) fn is_degraded(&self) -> bool {
        if !self.degraded_flag.load(Ordering::Acquire) {
            return false;
        }
        let now = tokio::time::Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match inner.degraded_until {
            Some(until) if now < until => true,
            Some(_) => {
                inner.degraded_until = None;
                self.degraded_flag.store(false, Ordering::Release);
                Self::reset_degraded_token_locked(&mut inner);
                false
            }
            None => {
                self.degraded_flag.store(false, Ordering::Release);
                Self::reset_degraded_token_locked(&mut inner);
                false
            }
        }
    }

    pub(crate) fn should_fast_fail_bypass(&self) -> bool {
        if !self.degraded_flag.load(Ordering::Acquire) {
            return false;
        }
        let now = tokio::time::Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(until) = inner.degraded_until else {
            self.degraded_flag.store(false, Ordering::Release);
            Self::reset_degraded_token_locked(&mut inner);
            return false;
        };
        if now >= until {
            inner.degraded_until = None;
            self.degraded_flag.store(false, Ordering::Release);
            Self::reset_degraded_token_locked(&mut inner);
            inner
                .timed_out_endpoints
                .retain(|_, ts| now.saturating_duration_since(*ts) <= HOST_TIMEOUT_CORRELATION_WINDOW);
            return false;
        }
        if inner
            .last_probe_allowed
            .is_none_or(|last| now.saturating_duration_since(last) >= HOST_TIMEOUT_REPROBE_INTERVAL)
        {
            inner.last_probe_allowed = Some(now);
            return false;
        }
        true
    }
}

/// Wraps a remote streaming [`FileWriter`] so pending writes, flushes, or HTTP/2
/// shutdowns abort promptly once the peer host enters multi-disk timeout degradation
/// (e.g. network partition / blackhole) or the target disk becomes faulty.
///
/// Healthy slow disks and single-disk I/O faults do not trigger host-level degradation
/// (`HOST_TIMEOUT_MIN_DISTINCT_DISKS = 2`), so multipart uploads preserve their full
/// per-disk slow-disk tolerance while avoiding 30s hangs against partitioned hosts or
/// individually faulted drives (including `Nx1` topologies).
struct PeerHealthAwareWriter {
    inner: Option<FileWriter>,
    health: Arc<DiskHealthTracker>,
    faulty_wait: StdMutex<Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>>,
    degraded_wait: StdMutex<Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>>,
    aborted_kind: Option<io::ErrorKind>,
}

impl PeerHealthAwareWriter {
    fn new(
        inner: FileWriter,
        health: Arc<DiskHealthTracker>,
        faulty_token: CancellationToken,
        degraded_token: CancellationToken,
    ) -> Self {
        Self {
            inner: Some(inner),
            health,
            faulty_wait: StdMutex::new(Box::pin(faulty_token.cancelled_owned())),
            degraded_wait: StdMutex::new(Box::pin(degraded_token.cancelled_owned())),
            aborted_kind: None,
        }
    }

    fn aborted_error(kind: io::ErrorKind) -> io::Error {
        match kind {
            io::ErrorKind::BrokenPipe => io::Error::new(io::ErrorKind::BrokenPipe, DiskError::FaultyDisk),
            _ => io::Error::new(io::ErrorKind::TimedOut, DiskError::Timeout),
        }
    }

    fn poll_abort_if_unhealthy(&mut self, cx: &mut Context<'_>) -> Option<io::Error> {
        if let Some(kind) = self.aborted_kind {
            return Some(Self::aborted_error(kind));
        }
        if self.health.is_faulty() {
            self.inner = None;
            self.aborted_kind = Some(io::ErrorKind::BrokenPipe);
            return Some(Self::aborted_error(io::ErrorKind::BrokenPipe));
        }
        let faulty_wait = self.faulty_wait.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner());
        if faulty_wait.as_mut().poll(cx).is_ready() {
            self.inner = None;
            self.aborted_kind = Some(io::ErrorKind::BrokenPipe);
            return Some(Self::aborted_error(io::ErrorKind::BrokenPipe));
        }
        let wait = self.degraded_wait.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner());
        if wait.as_mut().poll(cx).is_ready() {
            self.inner = None;
            self.aborted_kind = Some(io::ErrorKind::TimedOut);
            return Some(Self::aborted_error(io::ErrorKind::TimedOut));
        }
        None
    }
}

impl AsyncWrite for PeerHealthAwareWriter {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(Self::aborted_error(this.aborted_kind.unwrap_or(io::ErrorKind::TimedOut))));
        };
        match Pin::new(inner).poll_write(cx, buf) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => match this.poll_abort_if_unhealthy(cx) {
                Some(err) => Poll::Ready(Err(err)),
                None => Poll::Pending,
            },
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(Self::aborted_error(this.aborted_kind.unwrap_or(io::ErrorKind::TimedOut))));
        };
        match Pin::new(inner).poll_flush(cx) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => match this.poll_abort_if_unhealthy(cx) {
                Some(err) => Poll::Ready(Err(err)),
                None => Poll::Pending,
            },
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(Self::aborted_error(this.aborted_kind.unwrap_or(io::ErrorKind::TimedOut))));
        };
        match Pin::new(inner).poll_shutdown(cx) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => match this.poll_abort_if_unhealthy(cx) {
                Some(err) => Poll::Ready(Err(err)),
                None => Poll::Pending,
            },
        }
    }

    fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[std::io::IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(Self::aborted_error(this.aborted_kind.unwrap_or(io::ErrorKind::TimedOut))));
        };
        match Pin::new(inner).poll_write_vectored(cx, bufs) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => match this.poll_abort_if_unhealthy(cx) {
                Some(err) => Poll::Ready(Err(err)),
                None => Poll::Pending,
            },
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.as_ref().is_some_and(|writer| writer.is_write_vectored())
    }
}

const HOST_TIMEOUT_CORRELATION_WINDOW: Duration = Duration::from_secs(15);
// Keep degradation TTL > HOST_TIMEOUT_REPROBE_INTERVAL (2s) + a 5s unary probe timeout
// so a sustained partition never hits a mid-partition gap where `is_degraded()` clears
// before the periodic re-probe times out and extends `degraded_until`.
const HOST_TIMEOUT_DEGRADATION_TTL: Duration = Duration::from_secs(10);
const HOST_TIMEOUT_REPROBE_INTERVAL: Duration = Duration::from_secs(2);
const HOST_TIMEOUT_MIN_DISTINCT_DISKS: usize = 2;
const QUORUM_RECOVERY_PROBE_FAIL_COOLDOWN: Duration = Duration::from_secs(2);

type PeerHealthRegistry = StdMutex<HashMap<String, Weak<PeerHealthState>>>;

static PEER_HEALTH_REGISTRY: std::sync::LazyLock<PeerHealthRegistry> = std::sync::LazyLock::new(PeerHealthRegistry::default);

pub(crate) fn peer_health_for_addr(addr: &str) -> Arc<PeerHealthState> {
    let mut map = PEER_HEALTH_REGISTRY.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(state) = map.get(addr).and_then(Weak::upgrade) {
        return state;
    }
    map.retain(|_, state| state.strong_count() != 0);
    let state = Arc::new(PeerHealthState::default());
    map.insert(addr.to_owned(), Arc::downgrade(&state));
    state
}

fn endpoint_matches_audience(endpoint: &str, audience: &str) -> bool {
    endpoint
        .parse::<http::Uri>()
        .ok()
        .and_then(|uri| {
            uri.authority()
                .map(|authority| crate::cluster::rpc::normalize_tonic_rpc_audience(authority.as_str()))
        })
        .and_then(std::result::Result::ok)
        .is_some_and(|normalized| normalized == audience)
}

pub(crate) fn on_authenticated_peer_boot_epoch_changed(audience: &str, old_epoch: Uuid, new_epoch: Uuid) {
    if old_epoch == new_epoch {
        return;
    }
    let peers: Vec<Arc<PeerHealthState>> = PEER_HEALTH_REGISTRY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .filter(|(addr, _)| endpoint_matches_audience(addr, audience))
        .filter_map(|(_, state)| state.upgrade())
        .collect();
    for state in peers {
        state.record_authenticated_restart(new_epoch);
    }
}

#[cfg(test)]
fn record_host_rpc_success(addr: &str) {
    peer_health_for_addr(addr).record_success();
}

#[cfg(test)]
fn record_host_disk_timeout(addr: &str, endpoint: &str) {
    peer_health_for_addr(addr).record_unconditional_timeout(endpoint);
}

#[cfg(test)]
fn is_host_timeout_degraded(addr: &str) -> bool {
    peer_health_for_addr(addr).is_degraded()
}

#[cfg(test)]
fn clear_host_timeout_degradation(addr: &str) {
    peer_health_for_addr(addr).clear_degradation();
}

/// Tracks peer hosts that recently exhibited slow RPC/stream-open latency or
/// lost a reader-setup hedge so `DataBlocksFirst` opens healthy fast drives
/// first without marking the peer offline. Scoped by Tokio runtime ID so
/// parallel tests (including paused-clock tests) stay isolated.
const HOST_SLOW_READ_THRESHOLD: Duration = Duration::from_millis(500);
const HOST_SLOW_READ_RECOVERY_THRESHOLD: Duration = Duration::from_millis(250);
const HOST_SLOW_READ_TTL: Duration = Duration::from_secs(10);

type HostSlowReadKey = (Option<tokio::runtime::Id>, String);

static HOST_SLOW_READ_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static HOST_SLOW_READ_PEERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<HostSlowReadKey, tokio::time::Instant>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

fn current_slow_read_runtime() -> Option<tokio::runtime::Id> {
    tokio::runtime::Handle::try_current().ok().map(|handle| handle.id())
}

fn is_slow_read_entry_active(now: tokio::time::Instant, until: tokio::time::Instant) -> bool {
    until > now && until.saturating_duration_since(now) <= HOST_SLOW_READ_TTL
}

fn record_host_slow_read(addr: &str) {
    let runtime_id = current_slow_read_runtime();
    let now = tokio::time::Instant::now();
    let until = now + HOST_SLOW_READ_TTL;
    let Ok(mut map) = HOST_SLOW_READ_PEERS.lock() else {
        return;
    };
    map.retain(|(entry_rt, _), existing| *entry_rt != runtime_id || is_slow_read_entry_active(now, *existing));
    map.insert((runtime_id, addr.to_owned()), until);
    HOST_SLOW_READ_COUNT.store(map.len(), Ordering::Release);
}

fn clear_host_slow_read(addr: &str) {
    if HOST_SLOW_READ_COUNT.load(Ordering::Acquire) == 0 {
        return;
    }
    let runtime_id = current_slow_read_runtime();
    let Ok(mut map) = HOST_SLOW_READ_PEERS.lock() else {
        return;
    };
    if map.remove(&(runtime_id, addr.to_owned())).is_some() {
        HOST_SLOW_READ_COUNT.store(map.len(), Ordering::Release);
    }
}

fn is_host_slow_read(addr: &str) -> bool {
    if HOST_SLOW_READ_COUNT.load(Ordering::Acquire) == 0 {
        return false;
    }
    let runtime_id = current_slow_read_runtime();
    let now = tokio::time::Instant::now();
    let Ok(mut map) = HOST_SLOW_READ_PEERS.lock() else {
        return false;
    };
    let key = (runtime_id, addr.to_owned());
    match map.get(&key).copied() {
        Some(until) if is_slow_read_entry_active(now, until) => true,
        Some(_) => {
            map.remove(&key);
            HOST_SLOW_READ_COUNT.store(map.len(), Ordering::Release);
            false
        }
        None => false,
    }
}

fn observe_host_read_latency(addr: &str, elapsed: Duration) {
    if elapsed >= HOST_SLOW_READ_THRESHOLD {
        record_host_slow_read(addr);
    } else if elapsed < HOST_SLOW_READ_RECOVERY_THRESHOLD {
        clear_host_slow_read(addr);
    }
}

fn claim_control_channel_prewarm(addr: &str) -> bool {
    let Ok(mut prewarmed) = PREWARMED_PEERS.lock() else {
        return false;
    };
    prewarmed.insert(addr.to_owned())
}

fn release_control_channel_prewarm(addr: &str) {
    if let Ok(mut prewarmed) = PREWARMED_PEERS.lock() {
        prewarmed.remove(addr);
    }
}

/// Best-effort background prewarm of a peer's control channel (grpc-optimization P3-1). Deduped per
/// peer; a dial failure releases the marker so a later disk construction can retry the prewarm.
fn spawn_control_channel_prewarm(addr: String) {
    if !claim_control_channel_prewarm(&addr) {
        return;
    }
    tokio::spawn(async move {
        let control = prewarm_channel_class(&addr, ChannelClass::Control)
            .await
            .map_err(|err| err.to_string());
        let bulk = if control.is_ok() {
            prewarm_channel_class(&addr, ChannelClass::Bulk)
                .await
                .map_err(|err| err.to_string())
        } else {
            Ok(())
        };
        match (control, bulk) {
            (Ok(()), Ok(())) => debug!(addr = %addr, "internode control and bulk channels prewarmed"),
            (Err(err), _) | (_, Err(err)) => {
                release_control_channel_prewarm(&addr);
                debug!(addr = %addr, error = %err, "internode control channel prewarm failed (best-effort)");
            }
        }
    });
}

impl RemoteDisk {
    pub(crate) fn host_port_ref(&self) -> &str {
        &self.endpoint.url[url::Position::BeforeHost..url::Position::AfterPort]
    }

    pub(crate) fn rename_stream_batch_enabled(&self) -> bool {
        self.rename_admission.is_some()
    }

    async fn guarded_delete_versions_rpc(
        &self,
        volume: &str,
        payload: Vec<u8>,
        probe_only: bool,
        bounded_prepare: bool,
    ) -> Result<DeleteVersionsResponse> {
        if payload.len() > rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES {
            return Err(DiskError::FileCorrupt);
        }
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(GuardedDeleteVersionsRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_owned(),
                    payload: payload.into(),
                    probe_only,
                });
                let body = rustfs_protos::canonical_guarded_delete_versions_request_body(request.get_ref())
                    .map_err(|_| DiskError::FileCorrupt)?;
                crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &body).map_err(Error::other)?;
                // The additive method is mandatory: an old peer cannot safely delete
                // a guarded request through any legacy batch method.
                let response = client
                    .guarded_delete_versions(request)
                    .await
                    .map_err(|status| {
                        if status.code() == Code::Unimplemented {
                            DiskError::GuardedDeleteUnsupported
                        } else if bounded_prepare && status.code() == Code::InvalidArgument {
                            DiskError::UnsupportedDisk
                        } else {
                            status.into()
                        }
                    })?
                    .into_inner();
                if !response.success {
                    return Err(response.error.ok_or(DiskError::FileCorrupt)?.into());
                }
                if response.error.is_some() {
                    return Err(DiskError::FileCorrupt);
                }
                Ok(response)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    pub(crate) async fn is_bucket_directory_empty(&self, volume: &str) -> Result<bool> {
        match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::InspectBucketEmpty)
            .await?
        {
            DeleteRecoveryRpcReply::BucketEmpty { empty } => Ok(empty),
            _ => Err(DiskError::FileCorrupt),
        }
    }

    pub(crate) async fn is_plain_orphan_data_dir(&self, volume: &str, path: &str) -> Result<bool> {
        match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::InspectOrphanDataDir { path: path.to_owned() })
            .await?
        {
            DeleteRecoveryRpcReply::OrphanDataDir { plain } => Ok(plain),
            _ => Err(Error::other("unexpected orphan data directory inspection reply")),
        }
    }

    pub(crate) async fn try_publish_prepared_delete_batch(
        &self,
        volume: &str,
        items: &[crate::disk::PreparedDeleteBatchItem],
        work_budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
    ) -> Result<(Vec<Option<crate::disk::TryPublishedPreparedBatchEntry>>, bool)> {
        if items.is_empty() {
            return Ok((Vec::new(), false));
        }
        let mut results = Vec::with_capacity(items.len());
        let mut any_work_limit_exceeded = false;
        for chunk in items.chunks(PREPARED_DELETE_BATCH_MAX_ITEMS) {
            let max_entries =
                work_budget.map(|budget| budget.remaining().min(crate::disk::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES));
            match self
                .recover_delete_transaction(
                    volume,
                    DeleteRecoveryRpcOperation::TryPublishPreparedBatch {
                        items: chunk.to_vec(),
                        max_entries,
                    },
                )
                .await
            {
                Ok(DeleteRecoveryRpcReply::TryPublishedPreparedBatch {
                    results: chunk_results,
                    visited,
                    work_limit_exceeded,
                }) => {
                    let chunk_results =
                        validate_and_charge_prepared_batch_reply(chunk_results, chunk.len(), visited, max_entries, work_budget)?;
                    any_work_limit_exceeded |= work_limit_exceeded;
                    results.extend(chunk_results);
                }
                Ok(_) => return Err(Error::FileCorrupt),
                Err(error) if is_prepared_delete_batch_fallback_error(&error) => {
                    results.resize_with(items.len(), || None);
                    return Ok((results, any_work_limit_exceeded));
                }
                Err(error) => {
                    if results.is_empty() {
                        return Err(error);
                    }
                    results.resize_with(items.len(), || None);
                    return Ok((results, any_work_limit_exceeded));
                }
            }
        }
        Ok((results, any_work_limit_exceeded))
    }

    pub(crate) async fn try_finish_and_finalize_prepared_delete_batch(
        &self,
        volume: &str,
        items: Vec<crate::disk::FinishPreparedDeleteBatchItem>,
        work_budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
    ) -> Result<(Vec<bool>, bool)> {
        if items.is_empty() {
            return Ok((Vec::new(), false));
        }
        let total = items.len();
        let mut results = Vec::with_capacity(total);
        let mut any_work_limit_exceeded = false;
        let mut pending = items.into_iter();
        let recovery_timeout = Some(crate::disk::get_delete_recovery_timeout()?);
        while !pending.as_slice().is_empty() {
            let max_entries =
                work_budget.map(|budget| budget.remaining().min(crate::disk::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES));
            let Some((chunk_len, payload)) = encode_finish_prepared_delete_chunk(
                pending.as_slice(),
                max_entries,
                rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES,
            ) else {
                // Single item exceeds RPC payload budget; fall back to inspect/settle for it.
                results.push(false);
                pending.next();
                continue;
            };
            // Release the encoded journals before waiting for the peer.
            drop(pending.nth(chunk_len - 1));
            match self
                .send_delete_recovery_payload(volume, DELETE_RECOVERY_PROTOCOL_VERSION, payload, recovery_timeout, None)
                .await
            {
                Ok(DeleteRecoveryRpcReply::TryFinishedAndFinalizedPreparedBatch {
                    results: chunk_results,
                    visited,
                    work_limit_exceeded,
                }) => {
                    let chunk_results =
                        validate_and_charge_prepared_batch_reply(chunk_results, chunk_len, visited, max_entries, work_budget)?;
                    any_work_limit_exceeded |= work_limit_exceeded;
                    results.extend(chunk_results);
                }
                Ok(_) => return Err(Error::FileCorrupt),
                Err(error) if is_prepared_delete_batch_fallback_error(&error) => {
                    results.resize(total, false);
                    return Ok((results, any_work_limit_exceeded));
                }
                Err(error) => {
                    if results.is_empty() {
                        return Err(error);
                    }
                    results.resize(total, false);
                    return Ok((results, any_work_limit_exceeded));
                }
            }
        }
        Ok((results, any_work_limit_exceeded))
    }

    /// None means this peer only understands the single-key bounded protocol.
    pub(crate) async fn probe_empty_delete_batch(
        &self,
        volume: &str,
        objects: Vec<(String, u32)>,
    ) -> Result<Option<Vec<(String, u32, bool)>>> {
        match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::ProbeEmptyBoundedBatch { objects })
            .await
        {
            Ok(DeleteRecoveryRpcReply::ProbedEmptyBoundedBatch(rows)) => Ok(Some(rows)),
            Ok(_) => Err(Error::FileCorrupt),
            Err(Error::UnsupportedDisk | Error::MethodNotAllowed) => Ok(None),
            Err(Error::Io(source))
                if crate::cluster::rpc::client::embedded_tonic_status(&source)
                    .is_some_and(|status| matches!(status.code(), Code::Unimplemented | Code::InvalidArgument)) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn probe_delete_residue_disk(&self, volume: &str) -> Result<Uuid> {
        match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::ProbeLegacyDiscard)
            .await
            .map_err(delete_residue_rpc_error)?
        {
            DeleteRecoveryRpcReply::LegacyDiscardDisk { disk_id } if !disk_id.is_nil() => Ok(disk_id),
            _ => Err(Error::FileCorrupt),
        }
    }

    pub(crate) async fn probe_delete_residue_group_disk(
        &self,
        volume: &str,
        request: crate::disk::BoundedDeleteRecoverySettlement,
    ) -> Result<(Uuid, u32)> {
        let expected = request.residue_group_disk_id().ok_or(Error::InvalidPath)?;
        let limit = request.max_entries;
        match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::ProbeLegacyDiscardGroup(request))
            .await
            .map_err(delete_residue_rpc_error)?
        {
            DeleteRecoveryRpcReply::LegacyDiscardGroupDisk { disk_id, visited }
                if disk_id == expected && (1..=limit).contains(&visited) =>
            {
                Ok((disk_id, visited))
            }
            _ => Err(Error::FileCorrupt),
        }
    }

    pub(crate) async fn list_delete_residue_on_disk(
        &self,
        volume: &str,
        disk_id: Uuid,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<DeleteRecoveryPage> {
        let operation = DeleteRecoveryRpcOperation::ListResidueOnDisk { disk_id, cursor, limit };
        let reply = self.recover_delete_transaction(volume, operation).await?;
        validate_delete_residue_page(reply, disk_id, limit)
    }

    pub(crate) async fn read_delete_residue_on_disk(
        &self,
        volume: &str,
        object: &str,
        disk_id: Uuid,
        transaction: Option<Uuid>,
        max_entries: u32,
    ) -> Result<DeleteRecoveryRpcReply> {
        let read = |max_entries| {
            self.recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::ReadResidueOnDisk {
                    object: object.to_owned(),
                    disk_id,
                    transaction,
                    max_entries,
                },
            )
        };
        // The first identity-bound implementation accepts at most 4096 discovery entries.
        // Retry only the same bounded operation. Never downgrade to an unbound read.
        const LEGACY_DISCOVERY_LIMIT: u32 = 4096;
        let (reply, admitted) = match read(max_entries).await {
            Err(Error::Io(source))
                if transaction.is_none()
                    && max_entries > LEGACY_DISCOVERY_LIMIT
                    && embedded_tonic_status(&source).is_some_and(|status| status.code() == Code::InvalidArgument) =>
            {
                (read(LEGACY_DISCOVERY_LIMIT).await, LEGACY_DISCOVERY_LIMIT)
            }
            result => (result, max_entries),
        };
        let reply = reply.map_err(delete_residue_rpc_error)?;
        match (&reply, transaction) {
            (DeleteRecoveryRpcReply::DiscoveredBounded(page), None) if page.visited <= admitted => {}
            (DeleteRecoveryRpcReply::InspectedBounded(page), Some(id)) if page.visited <= admitted => {
                validate_delete_recovery_inspection(volume, object, id, &page.inspection)?;
            }
            _ => return Err(Error::FileCorrupt),
        }
        Ok(reply)
    }

    async fn recover_delete_transaction(
        &self,
        volume: &str,
        operation: DeleteRecoveryRpcOperation,
    ) -> Result<DeleteRecoveryRpcReply> {
        let protocol_version = match &operation {
            DeleteRecoveryRpcOperation::ApplyVersion { opts, .. } | DeleteRecoveryRpcOperation::ApplyVersions { opts, .. }
                if opts.requires_bounded_delete_recovery =>
            {
                BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION
            }
            _ => DELETE_RECOVERY_PROTOCOL_VERSION,
        };
        let payload = rmp_serde::to_vec_named(&operation)?;
        if payload.len() > operation.max_wire_payload_bytes() {
            return Err(Error::other("delete recovery operation exceeds payload limit"));
        }
        // Batch prepare returns one reply after staging every group on the drive.
        let recovery_timeout = if matches!(
            &operation,
            DeleteRecoveryRpcOperation::ApplyVersions { .. }
                | DeleteRecoveryRpcOperation::Settle { .. }
                | DeleteRecoveryRpcOperation::SettleBounded(_)
                | DeleteRecoveryRpcOperation::TryPublishPrepared { .. }
                | DeleteRecoveryRpcOperation::TryFinishAndFinalizePrepared { .. }
                | DeleteRecoveryRpcOperation::TryPublishPreparedBatch { .. }
                | DeleteRecoveryRpcOperation::TryFinishAndFinalizePreparedBatch { .. }
        ) {
            Some(crate::disk::get_delete_recovery_timeout()?)
        } else {
            None
        };
        let reply_limit = matches!(
            operation,
            DeleteRecoveryRpcOperation::ListResidueOnDisk { .. }
                | DeleteRecoveryRpcOperation::ProbeLegacyDiscard
                | DeleteRecoveryRpcOperation::ProbeLegacyDiscardGroup(_)
        )
        .then_some(rustfs_protos::DELETE_RECOVERY_MAX_CONTROL_PAYLOAD_BYTES);
        self.send_delete_recovery_payload(volume, protocol_version, payload, recovery_timeout, reply_limit)
            .await
    }

    async fn send_delete_recovery_payload(
        &self,
        volume: &str,
        protocol_version: u32,
        payload: Vec<u8>,
        recovery_timeout: Option<Duration>,
        reply_limit: Option<usize>,
    ) -> Result<DeleteRecoveryRpcReply> {
        self.execute_with_timeout(
            || async {
                let mut client = if let Some(timeout) = recovery_timeout {
                    if let Some(error) = self.offline_bypass_error() {
                        return Err(error);
                    }
                    node_service_delete_recovery_client(
                        &self.addr,
                        TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
                        timeout,
                    )
                    .await?
                } else {
                    self.get_client().await?
                };
                if let Some(limit) = reply_limit {
                    client = client.max_decoding_message_size(limit);
                }
                let mut request = Request::new(RecoverDeleteTransactionRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_owned(),
                    protocol_version,
                    operation: payload.into(),
                });
                let sha256 = crate::cluster::rpc::hash_canonical_body(|sink| {
                    rustfs_protos::write_canonical_recover_delete_transaction_request_body(request.get_ref(), sink)
                })
                .map_err(|_| Error::other("recover_delete_transaction request length cannot be represented"))?;
                crate::cluster::rpc::set_tonic_canonical_body_sha256(&mut request, sha256).map_err(Error::other)?;
                // UNIMPLEMENTED is deliberately propagated: older peers cannot settle transactions.
                let response = client
                    .recover_delete_transaction(request)
                    .await
                    .map_err(|status| {
                        if status.code() == Code::Unimplemented {
                            DiskError::UnsupportedDisk
                        } else {
                            status.into()
                        }
                    })?
                    .into_inner();
                if response.protocol_version != protocol_version {
                    return Err(DiskError::UnsupportedDisk);
                }
                if !response.success {
                    return Err(response
                        .error
                        .ok_or_else(|| Error::other("missing delete recovery error"))?
                        .into());
                }
                if response.error.is_some() {
                    return Err(Error::other("malformed delete recovery success"));
                }
                rustfs_protos::decode_delete_recovery_payload(&response.result).map_err(Into::into)
            },
            recovery_timeout.unwrap_or_else(get_max_timeout_duration),
        )
        .await
    }

    async fn rename_file_with_durability(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        durable: bool,
    ) -> Result<()> {
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(RenameFileRequest {
                    durable,
                    disk: self.endpoint.to_string(),
                    src_volume: src_volume.to_string(),
                    src_path: src_path.to_string(),
                    dst_volume: dst_volume.to_string(),
                    dst_path: dst_path.to_string(),
                });
                let canonical_body = rustfs_protos::canonical_rename_file_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "rename_file")?;

                let response = client.rename_file(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                if durable && !response.durability_applied {
                    return Err(DiskError::MethodNotAllowed);
                }
                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    pub(crate) async fn ns_scanner_server_epoch(&self) -> Result<Option<Uuid>> {
        Ok(self
            .ns_scanner_progress_capability()
            .await?
            .map(|capability| capability.server_epoch))
    }

    pub(crate) async fn ns_scanner_progress_capability(
        &self,
    ) -> Result<Option<crate::storage_api_contracts::internode::NsScannerCapabilities>> {
        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        let probe = self.data_transport.probe_ns_scanner_capability(NsScannerCapabilityRequest {
            endpoint: self.endpoint.grid_host(),
            supports_tier_registry_generation: true,
            supports_checkpoint_coverage: true,
            supports_durable_progress: true,
            supports_complete_observation: true,
            supports_usage_watch: true,
            supports_tier_registry_preflight: true,
        });
        let result = timeout(NS_SCANNER_CAPABILITY_PROBE_TIMEOUT, probe)
            .await
            .map_err(|_| DiskError::other("remote namespace scanner capability probe timed out"))?;
        match result {
            // RUSTFS_COMPAT_TODO(ns-scanner-checkpoint-coverage): old strict readers cannot accept the coverage field. Remove after every supported peer authenticates both scanner capabilities.
            Ok(response)
                if response.supports_tier_registry_generation == Some(true)
                    && response.supports_checkpoint_coverage == Some(true) =>
            {
                Ok(Some(crate::storage_api_contracts::internode::NsScannerCapabilities {
                    server_epoch: response.server_epoch,
                    supports_durable_progress: response.supports_durable_progress == Some(true),
                    supports_complete_observation: response.supports_complete_observation == Some(true),
                    supports_usage_watch: response.usage_watch_proof.is_some(),
                    supports_tier_registry_preflight: response.tier_registry_preflight_proof.is_some(),
                }))
            }
            Ok(_) => Ok(None),
            // RUSTFS_COMPAT_TODO(ns-scanner-rpc-v3): old peers and legacy transports lack the authenticated startup-epoch handshake. Remove after every supported peer implements namespace scanner protocol v3.
            Err(DiskError::MethodNotAllowed) => Ok(None),
            Err(err)
                if matches!(
                    err.internode_http_error_kind(),
                    Some(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status))
                        if matches!(status.as_u16(), 404 | 405)
                ) =>
            {
                Ok(None)
            }
            Err(err)
                if matches!(
                    err.internode_http_error_kind(),
                    Some(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status)) if status.as_u16() == 426
                ) =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn open_ns_scanner_stream(&self, request: crate::disk::NsScannerOpenRequest) -> Result<FileReader> {
        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        let crate::disk::NsScannerOpenRequest {
            request_id,
            server_epoch,
            session_id,
            session_sequence,
            next_cycle,
            leader_epoch,
            body,
            stall_timeout,
        } = request;
        self.data_transport
            .open_ns_scanner(NsScannerStreamRequest {
                endpoint: self.endpoint.grid_host(),
                disk: self.disk_ref().await,
                request_id,
                server_epoch,
                session_id,
                session_sequence,
                next_cycle,
                leader_epoch,
                body,
                stall_timeout,
            })
            .await
    }

    fn recovery_monitor_span(addr: &str, endpoint: &Endpoint, handle_id: Uuid) -> tracing::Span {
        tracing::info_span!(
            "recovery-monitor",
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            kind = "remote_disk",
            endpoint = %endpoint,
            addr = %addr,
            handle_id = %handle_id
        )
    }

    fn is_retryable_walk_dir_error(err: &DiskError) -> bool {
        if is_network_like_disk_error(err) {
            return true;
        }

        let err_text = err.to_string().to_ascii_lowercase();
        err_text.contains("httpreader stream error") || err_text.contains("error decoding response body")
    }

    fn is_retryable_open_write_error(err: &DiskError) -> bool {
        err.is_retryable_internode_write_failure()
    }

    fn is_retryable_open_read_error(err: &DiskError) -> bool {
        // Opening a read stream is idempotent (no data has been consumed yet), so any transient
        // internode transport failure classified as retryable can be safely re-dialed. The
        // classifier is direction-agnostic — it inspects the InternodeHttpError kind — so it is
        // reused here from the write path.
        if err.is_retryable_internode_write_failure() {
            return true;
        }
        // Header wait uses the body stall budget. That error is `BodyStalled`, not an
        // `InternodeHttpError`, and the open has not consumed a shard byte yet.
        matches!(
            err,
            DiskError::Io(error)
                if error
                    .get_ref()
                    .and_then(|source| source.downcast_ref::<rustfs_rio::BodyStalled>())
                    .is_some()
        )
    }

    /// Read the format through the authenticated control channel without creating a drive handle.
    pub(crate) async fn probe_reconnect_format(endpoint: &Endpoint) -> Result<Option<FormatV3>> {
        let addr = endpoint.grid_host();
        if Self::defer_background_recovery_probe(&addr) {
            return Ok(None);
        }
        let reply = timeout(get_drive_active_check_timeout(), async {
            let mut client = node_service_time_out_client(&addr, TonicInterceptor::Signature(gen_tonic_signature_interceptor()))
                .await
                .map_err(|err| DiskError::RemoteClientUnavailable(err.to_string()))
                .inspect_err(|_| crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_error())?;
            read_all_reply(
                &mut client,
                endpoint.to_string(),
                crate::disk::RUSTFS_META_BUCKET,
                crate::disk::FORMAT_CONFIG_FILE,
            )
            .await
        })
        .await
        .map_err(|_| DiskError::Timeout)??;
        rustfs_io_metrics::internode_metrics::record_peer_reachable_if_offline(&addr);
        if !reply.success {
            return Err(match DiskError::from(reply.error.unwrap_or_default()) {
                DiskError::FileNotFound | DiskError::DiskNotFound => DiskError::UnformattedDisk,
                err => err,
            });
        }
        Ok(Some(FormatV3::try_from(reply.data.as_ref())?))
    }

    pub(crate) async fn new(ep: &Endpoint, opt: &DiskOption, data_transport: Arc<dyn InternodeDataTransport>) -> Result<Self> {
        let addr = ep.grid_host();

        let env_health_check =
            rustfs_utils::get_env_bool(ENV_RUSTFS_DRIVE_ACTIVE_MONITORING, DEFAULT_RUSTFS_DRIVE_ACTIVE_MONITORING);
        let bulk_body_admission = peer_bulk_body_admission(&addr, bulk_body_concurrency_limit()?);
        let bulk_body_wait_timeout = bulk_body_wait_timeout();
        let rename_admission =
            peer_rename_admission(&addr, rustfs_utils::get_env_bool(ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, true));
        let peer_health = peer_health_for_addr(&addr);

        let disk = Self {
            handle_id: Uuid::new_v4(),
            id: Mutex::new(None),
            addr,
            endpoint: ep.clone(),
            scanning: Arc::new(AtomicU32::new(0)),
            health_check: opt.health_check && env_health_check,
            health_monitor_started: AtomicBool::new(false),
            health: Arc::new(DiskHealthTracker::new()),
            peer_health,
            cancel_token: CancellationToken::new(),
            recovery_monitor_active: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            recovery_monitor_start_count: Arc::new(AtomicU32::new(0)),
            #[cfg(test)]
            recovery_monitor_teardown_hook: Arc::new(tokio::sync::Mutex::new(None)),
            data_transport,
            #[cfg(feature = "internode-transport")]
            external_streams: false,
            timeout_logs: rustfs_utils::LogThrottle::new(REMOTE_DISK_RPC_FAILURE_LOG_INTERVAL_MS),
            network_error_logs: rustfs_utils::LogThrottle::new(REMOTE_DISK_RPC_FAILURE_LOG_INTERVAL_MS),
            bulk_body_admission,
            bulk_body_wait_timeout,
            rename_admission,
        };
        disk.health
            .record_online_boot_epoch(crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&disk.addr));
        record_drive_runtime_state(ep, RuntimeDriveHealthState::Online);

        // P3-1: move the connect cost off the first RPC by prewarming the control channel in the
        // background. Deduped per peer, best-effort, opt-in.
        if internode_prewarm_enabled() {
            spawn_control_channel_prewarm(disk.addr.clone());
        }

        Ok(disk)
    }

    #[cfg(feature = "internode-transport")]
    pub(crate) fn with_instance_transport(mut self) -> Self {
        // Built-in names are reserved by the instance registration API. A host provider
        // owns its open, data verification and cancellation as one operation.
        self.external_streams = !rustfs_config::KNOWN_INTERNODE_DATA_TRANSPORT_BACKENDS.contains(&self.data_transport.name());
        self
    }

    pub fn runtime_state(&self) -> RuntimeDriveHealthState {
        self.health.runtime_state()
    }

    pub fn online_recovery_epoch(&self) -> u64 {
        self.health.online_recovery_epoch()
    }

    pub(crate) fn is_faulty(&self) -> bool {
        self.health.is_faulty()
    }

    pub(crate) fn request_recovery_probe(&self) {
        if self.runtime_state() == RuntimeDriveHealthState::Online {
            return;
        }
        self.spawn_recovery_monitor_if_needed();
        self.peer_health.notify_recovery_probe();
    }

    #[cfg(test)]
    fn recovery_monitor_is_active(&self) -> bool {
        self.recovery_monitor_active.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn recovery_monitor_start_count(&self) -> u32 {
        self.recovery_monitor_start_count.load(Ordering::Acquire)
    }

    pub fn offline_duration_secs(&self) -> Option<u64> {
        self.health.offline_duration().map(|duration| duration.as_secs())
    }

    pub fn last_capacity_snapshot(&self) -> Option<(u64, u64, u64, u64)> {
        self.health.last_capacity_snapshot()
    }

    async fn open_write_with_retry(&self, request: WriteStreamRequest) -> Result<FileWriter> {
        let faulty_token = self.health.faulty_token();
        if faulty_token.is_cancelled() {
            return Err(DiskError::FaultyDisk);
        }
        let degraded_token = self.peer_health.degraded_token();
        if degraded_token.is_cancelled() {
            return Err(DiskError::Timeout);
        }
        #[cfg(feature = "internode-transport")]
        if self.external_streams {
            let writer = self.data_transport.open_write(request).await?;
            self.record_peer_reply();
            return Ok(writer);
        }
        let mut attempt = 1;
        let mut last_retry_classification = None;
        loop {
            let open_res = tokio::select! {
                biased;
                _ = faulty_token.cancelled() => return Err(DiskError::FaultyDisk),
                _ = degraded_token.cancelled() => return Err(DiskError::Timeout),
                res = self.data_transport.open_write(request.clone()) => res,
            };
            match open_res {
                Ok(writer) => {
                    self.record_peer_reply();
                    if attempt > 1
                        && let Some(classification) = last_retry_classification
                    {
                        crate::cluster::rpc::runtime_sources::record_remote_disk_open_write_retry_success(classification);
                    }
                    return Ok(Box::new(PeerHealthAwareWriter::new(
                        writer,
                        Arc::clone(&self.health),
                        faulty_token,
                        degraded_token,
                    )));
                }
                Err(err) if attempt < REMOTE_DISK_OPEN_WRITE_MAX_ATTEMPTS && Self::is_retryable_open_write_error(&err) => {
                    if let Some(classification) = err.internode_http_error_kind() {
                        let classification = classification.metric_label();
                        crate::cluster::rpc::runtime_sources::record_remote_disk_open_write_retry(classification);
                        last_retry_classification = Some(classification);
                    }
                    debug!(
                        endpoint = %request.endpoint,
                        volume = %request.volume,
                        path = %request.path,
                        append = request.append,
                        size = request.size,
                        attempt,
                        "retrying remote open_write after retryable transport error"
                    );
                    tokio::select! {
                        biased;
                        _ = faulty_token.cancelled() => return Err(DiskError::FaultyDisk),
                        _ = degraded_token.cancelled() => return Err(DiskError::Timeout),
                        _ = tokio::time::sleep(REMOTE_DISK_OPEN_WRITE_RETRY_BACKOFF) => {}
                    }
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub(crate) async fn read_format_control(&self, volume: &str, path: &str) -> Result<FileReader> {
        if self.data_transport.requires_bounded_reads() {
            let control = Arc::new(super::internode_data_transport::TcpHttpInternodeDataTransport);
            return self.open_file_range(control, volume, path, 0, 0).await;
        }
        self.read_file(volume, path).await
    }

    async fn open_file_range(
        &self,
        transport: Arc<dyn InternodeDataTransport>,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
    ) -> Result<FileReader> {
        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        let disk = self.disk_ref().await;
        let timeouts = remote_read_timeouts(get_object_disk_read_timeout());
        let request = ReadStreamRequest {
            endpoint: self.endpoint.grid_host(),
            disk,
            volume: volume.to_string(),
            path: path.to_string(),
            offset,
            length,
            stall_timeout: timeouts.body_stall,
        };
        #[cfg(feature = "internode-transport")]
        if self.external_streams {
            let reader = transport.open_read(request).await?;
            self.record_peer_reply();
            return Ok(reader);
        }
        let open_started = time::Instant::now();
        let reader = match Self::open_read_with_retry(transport.as_ref(), request.clone()).await {
            Ok(reader) => {
                self.record_peer_reply();
                observe_host_read_latency(&self.addr, open_started.elapsed());
                reader
            }
            Err(err) => {
                if matches!(err, DiskError::Timeout)
                    || Self::is_retryable_open_read_error(&err)
                    || is_network_like_disk_error(&err)
                {
                    record_host_slow_read(&self.addr);
                }
                return Err(err);
            }
        };
        Ok(Box::new(RetryingRemoteReader::new_with_timeouts(
            reader,
            transport,
            request,
            timeouts.initial_read,
            timeouts.recovery,
        )))
    }

    /// Open a remote read stream with a bounded retry on transient transport failures, mirroring
    /// [`Self::open_write_with_retry`]. A freshly-committed object exists on only `write_quorum`
    /// disks until background heal reconstructs the rest, so a single transient network error
    /// (BrokenPipe/ConnectionReset/reset-by-peer) on a shard read during that read-after-write
    /// window can drop the readable-shard count below `data_shards` and surface as a spurious
    /// `InsufficientReadQuorum`. Opening the stream is idempotent, so re-dialing once absorbs the
    /// transient failure instead of eroding quorum. See issue #2761.
    async fn open_read_with_retry(transport: &dyn InternodeDataTransport, request: ReadStreamRequest) -> Result<FileReader> {
        let mut attempt = 1;
        let mut last_retry_classification = None;
        loop {
            // The second attempt bypasses the pool. The first failure is often a
            // stale kept-alive connection to a peer that just restarted.
            let opened = if attempt == 1 {
                transport.open_read(request.clone()).await
            } else {
                transport.open_read_fresh(request.clone()).await
            };
            match opened {
                Ok(reader) => {
                    if attempt > 1
                        && let Some(classification) = last_retry_classification
                    {
                        crate::cluster::rpc::runtime_sources::record_remote_disk_open_read_retry_success(classification);
                    }
                    return Ok(reader);
                }
                Err(err) if attempt < REMOTE_DISK_OPEN_READ_MAX_ATTEMPTS && Self::is_retryable_open_read_error(&err) => {
                    if let Some(classification) = err.internode_http_error_kind() {
                        let classification = classification.metric_label();
                        crate::cluster::rpc::runtime_sources::record_remote_disk_open_read_retry(classification);
                        last_retry_classification = Some(classification);
                    }
                    debug!(
                        endpoint = %request.endpoint,
                        volume = %request.volume,
                        path = %request.path,
                        offset = request.offset,
                        length = request.length,
                        attempt,
                        "retrying remote open_read after retryable transport error"
                    );
                    tokio::time::sleep(REMOTE_DISK_OPEN_READ_RETRY_BACKOFF).await;
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn open_read_chunks_with_retry(&self, request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
        let mut attempt = 1;
        let mut last_retry_classification = None;
        loop {
            let opened = if attempt == 1 {
                self.data_transport.open_read_chunks(request.clone()).await
            } else {
                self.data_transport.open_read_chunks_fresh(request.clone()).await
            };
            match opened {
                Ok(reader) => {
                    if attempt > 1
                        && let Some(classification) = last_retry_classification
                    {
                        crate::cluster::rpc::runtime_sources::record_remote_disk_open_read_retry_success(classification);
                    }
                    return Ok(reader);
                }
                Err(err) if attempt < REMOTE_DISK_OPEN_READ_MAX_ATTEMPTS && Self::is_retryable_open_read_error(&err) => {
                    if let Some(classification) = err.internode_http_error_kind() {
                        let classification = classification.metric_label();
                        crate::cluster::rpc::runtime_sources::record_remote_disk_open_read_retry(classification);
                        last_retry_classification = Some(classification);
                    }
                    tokio::time::sleep(REMOTE_DISK_OPEN_READ_RETRY_BACKOFF).await;
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub fn record_capacity_probe(&self, total: u64, used: u64, free: u64) {
        self.health.record_capacity_probe(total, used, free);
    }

    #[cfg(test)]
    pub fn force_runtime_state_for_test(&self, state: RuntimeDriveHealthState) {
        self.health.force_runtime_state_for_test(state);
    }

    #[cfg(test)]
    pub fn force_offline_for_test(&self) {
        self.health.force_offline_for_test();
    }

    /// Same as [`DiskHealthTracker::reset_for_store_init_retry`]: undo a transient faulty mark before another format load attempt.
    pub fn reset_health_for_store_init_retry(&self) {
        self.health.reset_for_store_init_retry(&self.endpoint);
    }

    #[cfg(test)]
    pub fn health_check_enabled_for_test(&self) -> bool {
        self.health_check
    }

    fn spawn_recovery_monitor_if_needed(&self) {
        if !self.health_check {
            return;
        }

        Self::schedule_recovery_monitor(
            self.addr.clone(),
            self.endpoint.clone(),
            self.handle_id,
            Arc::clone(&self.health),
            self.cancel_token.clone(),
            Arc::clone(&self.recovery_monitor_active),
            #[cfg(test)]
            RecoveryMonitorTestState {
                start_count: Arc::clone(&self.recovery_monitor_start_count),
                teardown_hook: Arc::clone(&self.recovery_monitor_teardown_hook),
            },
        );
    }

    fn schedule_recovery_monitor(
        addr: String,
        endpoint: Endpoint,
        handle_id: Uuid,
        health: Arc<DiskHealthTracker>,
        cancel_token: CancellationToken,
        active: Arc<AtomicBool>,
        #[cfg(test)] test_state: RecoveryMonitorTestState,
    ) {
        if active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        // Own the flag before spawning: shutdown can drop the task without polling it.
        let lease = RecoveryMonitorLease {
            active: Arc::clone(&active),
        };
        let span = Self::recovery_monitor_span(&addr, &endpoint, handle_id);
        super::spawn_background_monitor(span, async move {
            #[cfg(test)]
            test_state.start_count.fetch_add(1, Ordering::AcqRel);
            Self::monitor_remote_disk_recovery(addr.clone(), endpoint.clone(), Arc::clone(&health), cancel_token.clone()).await;
            #[cfg(test)]
            if let Some(hook) = test_state.teardown_hook.lock().await.take() {
                hook.arrived.notify_one();
                hook.release.notified().await;
            }
            drop(lease);
            if !cancel_token.is_cancelled() && health.runtime_state() != RuntimeDriveHealthState::Online {
                Self::schedule_recovery_monitor(
                    addr,
                    endpoint,
                    handle_id,
                    health,
                    cancel_token,
                    active,
                    #[cfg(test)]
                    test_state,
                );
            }
        });
    }

    #[cfg(test)]
    fn spawn_recovery_monitor_log_probe_for_test(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let endpoint = self.endpoint.clone();
        let addr = self.addr.clone();
        let span = Self::recovery_monitor_span(&addr, &endpoint, self.handle_id);
        super::spawn_background_monitor(span, async move {
            warn!(
                event = EVENT_REMOTE_DISK_HEALTH,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                endpoint = %endpoint,
                addr,
                state = "probe",
                "remote disk recovery monitor log probe"
            );
            let _ = tx.send(());
        });
        rx
    }

    /// Enable health monitoring after disk creation.
    /// Used to defer health checks until after startup format loading completes,
    /// so that remote peers have time to come online.
    pub fn enable_health_check(&self) {
        if !self.health_check || self.health_monitor_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let health = HealthMonitorState {
            disk: Arc::clone(&self.health),
            peer: Arc::clone(&self.peer_health),
        };
        let cancel_token = self.cancel_token.clone();
        let addr = self.addr.clone();
        let endpoint = self.endpoint.clone();
        let handle_id = self.handle_id;
        let recovery_monitor_active = Arc::clone(&self.recovery_monitor_active);
        #[cfg(test)]
        let recovery_test_state = RecoveryMonitorTestState {
            start_count: Arc::clone(&self.recovery_monitor_start_count),
            teardown_hook: Arc::clone(&self.recovery_monitor_teardown_hook),
        };

        tokio::spawn(async move {
            Self::monitor_remote_disk_health(
                addr,
                endpoint,
                handle_id,
                health,
                cancel_token,
                recovery_monitor_active,
                #[cfg(test)]
                recovery_test_state,
            )
            .await;
        });
    }

    /// Sample peer reachability and hand disk recovery to the disk-specific probe.
    async fn monitor_remote_disk_health(
        addr: String,
        endpoint: Endpoint,
        handle_id: Uuid,
        health: HealthMonitorState,
        cancel_token: CancellationToken,
        recovery_monitor_active: Arc<AtomicBool>,
        #[cfg(test)] recovery_test_state: RecoveryMonitorTestState,
    ) {
        let HealthMonitorState {
            disk: health,
            peer: peer_health,
        } = health;
        let mut interval = time::interval(get_drive_active_check_interval());
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut initial_probe = true;
        let mut next_tcp_probe = time::Instant::now();

        loop {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => {
                    debug!(
                        event = EVENT_REMOTE_DISK_HEALTH,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                        endpoint = %endpoint,
                        addr,
                        state = "monitor_cancelled",
                        "Remote disk health monitor cancelled"
                    );
                    return;
                }
                _ = interval.tick() => {}
            }
            let initial = std::mem::replace(&mut initial_probe, false);
            if recovery_monitor_active.load(Ordering::Acquire)
                || (!initial
                    && (health.is_faulty()
                        || time::Instant::now() < next_tcp_probe
                        || health.time_since_success() < SKIP_IF_SUCCESS_BEFORE))
            {
                continue;
            }

            let completed_before = health.completed_ops();
            let probe_ok = if peer_health.has_recent_tcp_probe_ok(SKIP_IF_SUCCESS_BEFORE) {
                true
            } else if Self::perform_connectivity_check(&addr).await.is_ok() {
                peer_health.record_tcp_probe_ok();
                true
            } else {
                false
            };
            if probe_ok {
                // TCP reachability can throttle connectivity probes. A DiskInfo
                // reply owns the recovery decision and the drive's I/O timestamp.
                next_tcp_probe = time::Instant::now() + SKIP_IF_SUCCESS_BEFORE;
                rustfs_io_metrics::internode_metrics::record_peer_reachable_if_offline(&addr);
                if health.runtime_state() == RuntimeDriveHealthState::Online {
                    continue;
                }
            } else {
                if health.mark_failure_unless_progressed(&endpoint, "connectivity_probe_failed", completed_before) != Some(true) {
                    continue;
                }
                warn!(
                    event = EVENT_REMOTE_DISK_HEALTH,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                    endpoint = %endpoint,
                    addr,
                    state = if initial { "initial_probe_failed" } else { "probe_failed" },
                    result = "mark_faulty",
                    "Remote disk health probe failed"
                );
            }

            Self::schedule_recovery_monitor(
                addr.clone(),
                endpoint.clone(),
                handle_id,
                Arc::clone(&health),
                cancel_token.clone(),
                Arc::clone(&recovery_monitor_active),
                #[cfg(test)]
                recovery_test_state.clone(),
            );
        }
    }

    // Format discovery and installed-drive recovery share the peer's offline
    // probe window. An online peer still requires independent drive validation.
    fn defer_background_recovery_probe(addr: &str) -> bool {
        rustfs_io_metrics::internode_metrics::cluster_peer_should_bypass(
            addr,
            get_drive_returning_probe_interval().max(Duration::from_secs(1)),
        )
    }

    /// Monitor remote disk recovery and mark as healthy when recovered
    async fn monitor_remote_disk_recovery(
        addr: String,
        endpoint: Endpoint,
        health: Arc<DiskHealthTracker>,
        cancel_token: CancellationToken,
    ) {
        const MIN_PROBE_GAP: Duration = Duration::from_millis(50);
        let mut interval = time::interval(get_drive_returning_probe_interval());
        let peer_health = peer_health_for_addr(&addr);
        let mut probe_rx = peer_health.subscribe_recovery_probe();
        let initial_boot_epoch = crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&addr);
        let mut last_probe_completed: Option<time::Instant> = None;
        let mut wakeup = None;
        debug!(
            event = EVENT_REMOTE_DISK_HEALTH,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %endpoint,
            addr,
            state = "recovery_monitor_started",
            "Remote disk recovery monitor started"
        );

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    debug!(
                        event = EVENT_REMOTE_DISK_HEALTH,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                        endpoint = %endpoint,
                        addr,
                        state = "recovery_monitor_cancelled",
                        "Remote disk recovery monitor cancelled"
                    );
                    return;
                }
                _ = interval.tick() => {}
                changed = probe_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    if let Some(last) = last_probe_completed {
                        let elapsed = last.elapsed();
                        if elapsed < MIN_PROBE_GAP {
                            tokio::select! {
                                _ = cancel_token.cancelled() => return,
                                _ = time::sleep(MIN_PROBE_GAP - elapsed) => {}
                            }
                        }
                    }
                    let _ = probe_rx.borrow_and_update();
                    wakeup = Some(time::Instant::now());
                    interval.reset();
                }
            }

            // Keep a wakeup pending for at most one normal interval. A sibling
            // may own the offline peer's probe slot when connectivity returns.
            let expedited = wakeup.is_some_and(|at| at.elapsed() < interval.period());
            if Self::defer_background_recovery_probe(&addr) {
                if expedited {
                    interval.reset_after(MIN_PROBE_GAP);
                }
                continue;
            }
            let completed_before = health.completed_ops();
            let result = tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return,
                result = Self::perform_recovery_probe(&addr, &endpoint, &peer_health) => result,
            };
            last_probe_completed = Some(time::Instant::now());
            if result.is_ok() {
                clear_host_slow_read(&addr);
                rustfs_io_metrics::internode_metrics::record_peer_reachable(&addr);
                let current_boot_epoch = crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&addr);
                let peer_restarted = did_peer_restart_since_online(
                    current_boot_epoch,
                    health.last_online_boot_epoch(),
                    initial_boot_epoch,
                    peer_health.last_restarted_boot_epoch(),
                );
                let became_online = if peer_restarted {
                    health.mark_peer_restarted_online(&endpoint, "peer_restarted_disk_info_probe_success")
                } else {
                    health.mark_recovery_success(&endpoint, "disk_info_probe_success")
                };
                debug!(
                    event = EVENT_REMOTE_DISK_HEALTH,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                    endpoint = %endpoint,
                    addr,
                    peer_restarted,
                    state = "recovery_probe_succeeded",
                    "Remote disk recovery probe succeeded"
                );
                if became_online {
                    health.record_online_boot_epoch(current_boot_epoch);
                    super::remote_locker::expedite_lock_probe_for_peer(&addr);
                    debug!(
                        event = EVENT_REMOTE_DISK_HEALTH,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                        endpoint = %endpoint,
                        addr,
                        state = "recovered",
                        "Remote disk recovered"
                    );
                    return;
                }
                // Complete probation on this monitor. Only consecutive successful
                // disk RPCs advance the drive, even when transport is reachable.
                if expedited && health.runtime_state() == RuntimeDriveHealthState::Returning {
                    interval.reset_after(MIN_PROBE_GAP);
                }
            } else {
                health.mark_failure_unless_progressed(&endpoint, "disk_info_probe_failed", completed_before);
                if wakeup.take().is_some() {
                    interval.reset();
                }
            }
        }
    }

    /// Record a post-quorum straggler cancellation observed during metadata fanout.
    ///
    /// Post-quorum straggler grace windows are short (250-350ms) and can fire during
    /// routine disk flush bursts or brief scheduling pauses on an otherwise healthy
    /// peer. Deprioritize the peer for speculative read setup via `record_host_slow_read`,
    /// without engaging `PeerHealthState` host-level fast-fail; genuine full-timeout RPC
    /// failures still engage host-level fast-fail directly.
    pub(crate) fn record_straggler_timeout_if_stalled(&self, _host_completed_before: u64) {
        record_host_slow_read(&self.addr);
    }

    /// Record that this remote disk lost a `DataBlocksFirst` reader-setup hedge
    /// so subsequent GETs open healthy fast drives first.
    pub(crate) fn record_read_setup_straggler(&self) {
        record_host_slow_read(&self.addr);
    }

    /// Whether this remote disk should be deprioritized behind healthy fast
    /// drives during `DataBlocksFirst` reader setup.
    pub(crate) fn is_deprioritized_for_read_setup(&self) -> bool {
        self.health.is_faulty()
            || self.runtime_state() != RuntimeDriveHealthState::Online
            || self.peer_health.is_degraded()
            || is_host_slow_read(&self.addr)
    }

    pub(crate) fn host_completed_ops(&self) -> u64 {
        self.peer_health.dispatch_progress()
    }

    // A decoded refusal proves peer liveness. Common reply errors are counted
    // by the operation wrapper, which also classifies results from other paths.
    fn rejected_peer_read(&self, error: Option<NodeRpcError>) -> Error {
        let error: Error = error.unwrap_or_default().into();
        if !is_host_rpc_reply_error(&error) {
            self.record_peer_reply();
        }
        error
    }

    fn record_peer_reply(&self) {
        self.peer_health.record_success();
        rustfs_io_metrics::internode_metrics::record_peer_reachable_if_offline(&self.addr);
    }

    pub(crate) fn is_quorum_recovery_bypassed(&self) -> bool {
        self.health.is_faulty() || self.peer_health.is_degraded()
    }

    pub(crate) fn peer_addr(&self) -> &str {
        &self.addr
    }

    /// On-demand bounded recovery probe used only when a read is about to fail read quorum due to
    /// `FaultyDisk` remote drives (e.g., drives waiting in `Returning` right after a rolling restart).
    #[cfg(test)]
    pub(crate) async fn probe_quorum_recovery_if_faulty(&self) -> bool {
        if !self.health.is_faulty() {
            return false;
        }
        self.probe_quorum_recovery_if_bypassed().await
    }

    /// On-demand bounded recovery probe used when metadata or data quorum is about to fail
    /// because a remote drive is either faulty (`Offline`/`Returning`) or speculatively bypassed
    /// by host-level timeout degradation (`PeerHealthState::is_degraded`).
    pub(crate) async fn probe_quorum_recovery_if_bypassed(&self) -> bool {
        let was_faulty = self.health.is_faulty();
        let was_degraded = self.peer_health.is_degraded();
        if !was_faulty && !was_degraded {
            return false;
        }
        let endpoint_key = self.endpoint.to_string();
        let Some(mut flight_guard) = self.peer_health.try_begin_quorum_recovery_probe(&endpoint_key) else {
            return false;
        };
        let progress_before = flight_guard.progress_before;
        let Ok(Ok(())) = timeout(
            Duration::from_millis(1000),
            Self::perform_recovery_probe(&self.addr, &self.endpoint, &self.peer_health),
        )
        .await
        else {
            self.peer_health
                .record_quorum_recovery_probe_failure(&endpoint_key, progress_before);
            return false;
        };
        flight_guard.succeeded = true;
        drop(flight_guard);
        clear_host_slow_read(&self.addr);
        rustfs_io_metrics::internode_metrics::record_peer_reachable(&self.addr);
        if was_faulty {
            let became_online = self
                .health
                .mark_peer_restarted_online(&self.endpoint, "on_demand_quorum_recovery_probe_success");
            if became_online {
                self.health
                    .record_online_boot_epoch(crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&self.addr));
                super::remote_locker::expedite_lock_probe_for_peer(&self.addr);
            }
            became_online || was_degraded
        } else {
            super::remote_locker::expedite_lock_probe_for_peer(&self.addr);
            true
        }
    }

    async fn perform_recovery_probe(addr: &str, endpoint: &Endpoint, peer_health: &PeerHealthState) -> Result<()> {
        let host_completed_before = peer_health.dispatch_progress();
        let mut evict_cached_connection = false;
        let result = match timeout(get_drive_active_check_timeout(), async {
            let opts = serde_json::to_string(&DiskInfoOptions {
                noop: true,
                ..Default::default()
            })
            .map_err(|err| (Error::other(format!("encode DiskInfoOptions failed: {err}")), false))?;
            let addr = addr.to_string();
            let disk = endpoint.to_string();
            let mut client = node_service_time_out_client(&addr, TonicInterceptor::Signature(gen_tonic_signature_interceptor()))
                .await
                .map_err(|err| (Error::RemoteClientUnavailable(err.to_string()), true))?;
            let first = client
                .disk_info(Request::new(DiskInfoRequest {
                    disk: disk.clone(),
                    opts: opts.clone(),
                }))
                .await;
            let response = match classify_recovery_disk_info_attempt(first, true) {
                RecoveryProbeAttempt::Succeeded(response) => response,
                RecoveryProbeAttempt::RetryBootEpochChanged => {
                    let retry = client.disk_info(Request::new(DiskInfoRequest { disk, opts })).await;
                    match classify_recovery_disk_info_attempt(retry, false) {
                        RecoveryProbeAttempt::Succeeded(response) => response,
                        RecoveryProbeAttempt::Failed { error, should_evict } => return Err((error, should_evict)),
                        RecoveryProbeAttempt::RetryBootEpochChanged => unreachable!(),
                    }
                }
                RecoveryProbeAttempt::Failed { error, should_evict } => return Err((error, should_evict)),
            };
            peer_health.record_success();
            rustfs_io_metrics::internode_metrics::record_peer_reachable_if_offline(&addr);
            if !response.success {
                return Err((response.error.unwrap_or_default().into(), false));
            }
            Ok(())
        })
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err((err, should_evict))) => {
                evict_cached_connection = should_evict;
                Err(err)
            }
            Err(_) => {
                evict_cached_connection = true;
                Err(DiskError::Timeout)
            }
        };

        if evict_cached_connection && peer_health.dispatch_progress() == host_completed_before {
            // Cache contention must not hold the recovery lease indefinitely.
            let _ = timeout(
                get_drive_active_check_timeout(),
                evict_failed_connection_with_reason(addr, ChannelRebuildReason::PeerProbe, ConnectionEvictionLogLevel::Debug),
            )
            .await;
        }

        result
    }

    /// Perform basic connectivity check for remote disk
    async fn perform_connectivity_check(addr: &str) -> Result<()> {
        let url = url::Url::parse(addr).map_err(|e| Error::other(format!("Invalid URL: {e}")))?;

        let Some(host) = url.host_str() else {
            return Err(Error::other("No host in URL".to_string()));
        };

        let port = url.port_or_known_default().unwrap_or(80);

        // Try to establish TCP connection
        match timeout(get_drive_active_check_timeout(), TcpStream::connect((host, port))).await {
            Ok(Ok(stream)) => {
                drop(stream);
                Ok(())
            }
            _ => Err(Error::other(format!("Cannot connect to {host}:{port}"))),
        }
    }

    /// Execute operation with timeout and health tracking
    async fn execute_with_timeout<T, F, Fut>(&self, operation: F, timeout_duration: Duration) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.execute_with_timeout_for_op("unknown", operation, timeout_duration).await
    }

    pub(crate) fn record_operation_outcome_progress<T>(&self, operation_result: &Result<T>) {
        if is_host_rpc_progress(operation_result) {
            self.record_peer_reply();
        }
        if operation_result.is_ok() {
            self.health.record_operation_success(&self.endpoint, "operation_success");
            self.health
                .record_online_boot_epoch(crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&self.addr));
        } else if is_drive_operation_progress(operation_result) {
            self.health.record_domain_progress();
        }
    }

    fn record_host_only_outcome_progress<T>(&self, operation_result: &Result<T>) {
        if is_host_rpc_progress(operation_result) {
            self.record_peer_reply();
        }
    }

    /// Execute an **idempotent, read-only/reentrant** RPC with a bounded number of retries on
    /// transient network failures, with exponential backoff (grpc-optimization P3-3). Retries
    /// default to 1 (see [`internode_idempotent_read_retries`]). MUST NOT be used for write/lock
    /// RPCs — those must never auto-retry (quorum/idempotency safety). The `operation` closure is
    /// re-invoked per attempt, so it must be `Fn` (rebuild the request from borrowed inputs, do not
    /// move captured state out). Attempts and backoff share one total timeout budget.
    async fn execute_read_with_retry<T, F, Fut>(&self, op: &'static str, operation: F, timeout_duration: Duration) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let deadline = (!timeout_duration.is_zero()).then(|| {
            time::Instant::now()
                .checked_add(timeout_duration)
                .unwrap_or_else(|| time::sleep(timeout_duration).deadline())
        });
        let max_retries = internode_idempotent_read_retries();
        let drive_completed_before = self.health.completed_ops();
        let host_completed_before = self.peer_health.dispatch_progress();
        let mut attempt = 0usize;
        loop {
            let attempt_timeout = deadline
                .map(|deadline| deadline.saturating_duration_since(time::Instant::now()))
                .unwrap_or(Duration::ZERO);
            if deadline.is_some() && attempt_timeout.is_zero() {
                self.record_timeout(op, timeout_duration);
                self.record_operation_timeout_if_stalled(
                    "read_operation_deadline",
                    drive_completed_before,
                    host_completed_before,
                    false,
                )
                .await;
                return Err(DiskError::Timeout);
            }

            let health_action = if attempt >= max_retries {
                FailureHealthAction::MarkFailure
            } else {
                FailureHealthAction::IgnoreFailure
            };
            match self
                .execute_with_timeout_for_op_and_health_action(op, &operation, attempt_timeout, health_action)
                .await
            {
                Err(err) if attempt < max_retries && is_boot_epoch_changed_disk_error(&err) => {
                    attempt += 1;
                    if self.health.is_faulty() {
                        return Err(DiskError::FaultyDisk);
                    }
                }
                Err(err) if attempt < max_retries && is_network_like_disk_error(&err) => {
                    if matches!(err, DiskError::Timeout) && self.peer_health.is_degraded() {
                        return Err(err);
                    }
                    if matches!(err, DiskError::Timeout) && deadline.is_some_and(|deadline| time::Instant::now() >= deadline) {
                        self.record_operation_timeout_if_stalled(
                            "read_operation_deadline",
                            drive_completed_before,
                            host_completed_before,
                            false,
                        )
                        .await;
                        return Err(err);
                    }
                    attempt += 1;
                    let backoff = REMOTE_DISK_READ_RETRY_BASE_BACKOFF
                        .saturating_mul(1u32 << u32::try_from(attempt - 1).unwrap_or(4).min(4));
                    if deadline.is_some_and(|deadline| deadline.saturating_duration_since(time::Instant::now()) <= backoff) {
                        attempt = max_retries;
                        continue;
                    }
                    debug!(
                        endpoint = %self.endpoint,
                        addr = %self.addr,
                        op,
                        attempt,
                        "retrying idempotent read-only RPC after transient network error"
                    );
                    if let Some(deadline) = deadline {
                        if time::timeout_at(deadline, time::sleep(backoff)).await.is_err() {
                            self.record_timeout(op, timeout_duration);
                            self.record_operation_timeout_if_stalled(
                                "read_operation_deadline",
                                drive_completed_before,
                                host_completed_before,
                                false,
                            )
                            .await;
                            return Err(DiskError::Timeout);
                        }
                    } else {
                        time::sleep(backoff).await;
                    }
                    if self.health.is_faulty() {
                        return Err(DiskError::FaultyDisk);
                    }
                }
                other => return other,
            }
        }
    }

    async fn execute_with_timeout_for_op<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.execute_with_timeout_for_op_and_health_action(op, operation, timeout_duration, FailureHealthAction::MarkFailure)
            .await
    }

    async fn execute_with_timeout_for_op_and_health_action<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
        failure_health_action: FailureHealthAction,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        // Check if disk is faulty
        if self.health.is_faulty() {
            debug!(
                event = EVENT_REMOTE_DISK_HEALTH,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                endpoint = %self.endpoint,
                addr = %self.addr,
                handle_id = %self.handle_id,
                op,
                state = "faulty_short_circuit",
                "Remote disk operation short-circuited by faulty state"
            );
            return Err(DiskError::FaultyDisk);
        }

        // Host-level grey-failure fast-fail: when multiple distinct drives on the
        // same peer host recently timed out, short-circuit sibling drives (including
        // idempotent read attempts whose attempt-0 health action is IgnoreFailure)
        // so quorum operations stay sub-second while allowing periodic self-healing probes.
        if self.peer_health.should_fast_fail_bypass() {
            debug!(
                event = EVENT_REMOTE_DISK_HEALTH,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                endpoint = %self.endpoint,
                addr = %self.addr,
                handle_id = %self.handle_id,
                op,
                state = "host_timeout_fast_fail",
                "Remote disk operation short-circuited by host timeout degradation"
            );
            return Err(DiskError::Timeout);
        }

        // Record operation start
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("operation should succeed")
            .as_nanos() as i64;
        self.health.last_started.store(now, std::sync::atomic::Ordering::Relaxed);
        let _waiting_guard = self.health.waiting_guard();

        let op_started = time::Instant::now();
        let drive_completed_before = self.health.completed_ops();
        let host_completed_before = self.peer_health.dispatch_progress();

        if timeout_duration == Duration::ZERO {
            let operation_result = operation().await;
            if operation_result.is_ok() {
                if op != "walk_dir" {
                    observe_host_read_latency(&self.addr, op_started.elapsed());
                }
            } else if operation_result
                .as_ref()
                .err()
                .is_some_and(|err| !err.is_metacache_output_stream_closed() && is_network_like_disk_error(err))
            {
                record_host_slow_read(&self.addr);
            }
            self.record_operation_outcome_progress(&operation_result);
            self.handle_network_like_error(
                op,
                timeout_duration,
                &operation_result,
                failure_health_action,
                drive_completed_before,
                host_completed_before,
            )
            .await;
            return operation_result;
        }

        // Execute operation with timeout
        let result = time::timeout(timeout_duration, operation()).await;

        match result {
            Ok(operation_result) => {
                // Log success/progress; the waiting guard balances every exit path.
                if operation_result.is_ok() {
                    if op != "walk_dir" {
                        observe_host_read_latency(&self.addr, op_started.elapsed());
                    }
                } else if operation_result
                    .as_ref()
                    .err()
                    .is_some_and(|err| !err.is_metacache_output_stream_closed() && is_network_like_disk_error(err))
                {
                    record_host_slow_read(&self.addr);
                }
                self.record_operation_outcome_progress(&operation_result);
                self.handle_network_like_error(
                    op,
                    timeout_duration,
                    &operation_result,
                    failure_health_action,
                    drive_completed_before,
                    host_completed_before,
                )
                .await;
                operation_result
            }
            Err(_) => {
                record_host_slow_read(&self.addr);
                self.record_timeout(op, timeout_duration);
                if failure_health_action == FailureHealthAction::MarkFailure {
                    self.record_operation_timeout_if_stalled(
                        "operation_timeout",
                        drive_completed_before,
                        host_completed_before,
                        true,
                    )
                    .await;
                }
                Err(DiskError::Timeout)
            }
        }
    }

    async fn execute_peer_batch_with_timeout<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        if timeout_duration == Duration::ZERO {
            self.record_timeout(op, timeout_duration);
            return Err(DiskError::Timeout);
        }
        let op_started = time::Instant::now();
        let drive_completed_before = self.health.completed_ops();
        let host_completed_before = self.peer_health.dispatch_progress();
        match time::timeout(timeout_duration, operation()).await {
            Ok(operation_result) => {
                if operation_result.is_ok() {
                    observe_host_read_latency(&self.addr, op_started.elapsed());
                } else if operation_result
                    .as_ref()
                    .err()
                    .is_some_and(|err| !err.is_metacache_output_stream_closed() && is_network_like_disk_error(err))
                {
                    record_host_slow_read(&self.addr);
                }
                // Server-streaming batch headers prove the peer's gRPC server responded, NOT
                // that the representative drive `self` has executed its individual disk item yet.
                self.record_host_only_outcome_progress(&operation_result);
                let evict = operation_result.as_ref().err().is_some_and(|error| {
                    !error.is_metacache_output_stream_closed()
                        && !is_boot_epoch_changed_disk_error(error)
                        && is_network_like_disk_error(error)
                }) && self.health.completed_ops() == drive_completed_before
                    && !self.peer_health.has_progressed_since(host_completed_before);
                self.handle_network_like_error(
                    op,
                    timeout_duration,
                    &operation_result,
                    FailureHealthAction::IgnoreFailure,
                    drive_completed_before,
                    host_completed_before,
                )
                .await;
                if evict {
                    evict_failed_connection_with_reason(
                        &self.addr,
                        ChannelRebuildReason::RpcFailure,
                        ConnectionEvictionLogLevel::Debug,
                    )
                    .await;
                }
                operation_result
            }
            Err(_) => {
                record_host_slow_read(&self.addr);
                self.record_timeout(op, timeout_duration);
                if self.health.completed_ops() == drive_completed_before
                    && !self.peer_health.has_progressed_since(host_completed_before)
                {
                    evict_failed_connection_with_reason(
                        &self.addr,
                        ChannelRebuildReason::OperationTimeout,
                        ConnectionEvictionLogLevel::Debug,
                    )
                    .await;
                }
                Err(DiskError::Timeout)
            }
        }
    }

    fn record_timeout(&self, op: &'static str, timeout_duration: Duration) {
        counter!(
            "rustfs_drive_op_timeout_total",
            "endpoint" => self.endpoint.to_string(),
            "op" => op.to_string()
        )
        .increment(1);
        if let Some(suppressed) = self.timeout_logs.claim() {
            warn!(
                event = EVENT_REMOTE_DISK_RPC,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                endpoint = %self.endpoint,
                addr = %self.addr,
                op,
                timeout_ms = timeout_duration.as_millis(),
                suppressed,
                state = "timeout",
                "Remote disk operation timed out"
            );
        }
    }

    async fn handle_network_like_error<T>(
        &self,
        op: &'static str,
        timeout_duration: Duration,
        operation_result: &Result<T>,
        failure_health_action: FailureHealthAction,
        drive_completed_before: u64,
        host_completed_before: u64,
    ) {
        if let Err(err) = operation_result
            && !err.is_metacache_output_stream_closed()
            && !is_boot_epoch_changed_disk_error(err)
            && is_network_like_disk_error(err)
        {
            counter!(
                "rustfs_drive_op_network_error_total",
                "endpoint" => self.endpoint.to_string(),
                "op" => op.to_string()
            )
            .increment(1);
            if let Some(suppressed) = self.network_error_logs.claim() {
                warn!(
                    event = EVENT_REMOTE_DISK_RPC,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                    endpoint = %self.endpoint,
                    addr = %self.addr,
                    op,
                    timeout_ms = timeout_duration.as_millis(),
                    suppressed,
                    state = "network_like_error",
                    "Remote disk operation returned network-like error"
                );
            }
            if failure_health_action == FailureHealthAction::MarkFailure
                && let Some(state_changed) = self.mark_faulty_unless_progressed("operation_network_error", drive_completed_before)
                && state_changed
                && !self.peer_health.has_progressed_since(host_completed_before)
            {
                self.evict_cached_connection("operation_network_error").await;
            }
        }
    }

    fn emit_drive_faulty_transition(
        &self,
        reason: &'static str,
        previous_state: RuntimeDriveHealthState,
        state: RuntimeDriveHealthState,
    ) -> bool {
        if state != previous_state {
            self.spawn_recovery_monitor_if_needed();
            counter!(
                "rustfs_drive_faulty_mark_total",
                "endpoint" => self.endpoint.to_string(),
                "reason" => reason.to_string()
            )
            .increment(1);
            if state == RuntimeDriveHealthState::Offline {
                warn!(
                    event = EVENT_REMOTE_DISK_HEALTH,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                    endpoint = %self.endpoint,
                    addr = %self.addr,
                    reason,
                    state = "marked_faulty",
                    "Remote disk marked faulty"
                );
            } else {
                warn!(
                    event = EVENT_REMOTE_DISK_HEALTH,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                    endpoint = %self.endpoint,
                    addr = %self.addr,
                    reason,
                    runtime_state = ?state,
                    state = "marked_suspect",
                    "Remote disk marked suspect"
                );
            }
            return true;
        }
        false
    }

    fn mark_faulty_unless_progressed(&self, reason: &'static str, drive_completed_before: u64) -> Option<bool> {
        let (previous_state, state) =
            self.health
                .mark_failure_transition_unless_progressed(&self.endpoint, reason, drive_completed_before)?;
        Some(self.emit_drive_faulty_transition(reason, previous_state, state))
    }

    async fn evict_cached_connection(&self, reason: &'static str) {
        counter!(
            "rustfs_drive_connection_evict_total",
            "endpoint" => self.endpoint.to_string(),
            "reason" => reason.to_string()
        )
        .increment(1);
        debug!(
            event = EVENT_REMOTE_DISK_HEALTH,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            addr = %self.addr,
            reason,
            state = "evict_cached_connection",
            "Remote disk cached connection evicted"
        );
        let rebuild_reason = if reason == "operation_timeout" {
            ChannelRebuildReason::OperationTimeout
        } else {
            ChannelRebuildReason::TransportFailure
        };
        evict_failed_connection_with_reason(&self.addr, rebuild_reason, ConnectionEvictionLogLevel::Debug).await;
    }

    async fn record_operation_timeout_if_stalled(
        &self,
        reason: &'static str,
        drive_completed_before: u64,
        host_completed_before: u64,
        evict_connection: bool,
    ) {
        let Some(state_changed) = self.mark_faulty_unless_progressed(reason, drive_completed_before) else {
            return;
        };
        let host_stalled = self
            .peer_health
            .record_timeout_if_stalled(&self.endpoint.to_string(), host_completed_before);
        if state_changed && evict_connection && host_stalled {
            self.evict_cached_connection(reason).await;
        }
    }

    /// P3-2 offline bypass: when enabled and this peer is marked offline, fast-fail instead of
    /// paying the connect timeout, so the erasure layer proceeds on quorum sooner. This does not
    /// change quorum. Self-healing — one request per re-probe interval is let through so the peer
    /// recovers even without a background monitor. The recovery monitor's own probe path calls the
    /// client directly and is unaffected.
    fn offline_bypass_error(&self) -> Option<Error> {
        internode_offline_bypass_reason(&self.addr).map(Error::RemoteClientUnavailable)
    }

    async fn get_client(&self) -> Result<NodeRpcClient> {
        if let Some(err) = self.offline_bypass_error() {
            return Err(err);
        }
        node_service_time_out_client(&self.addr, TonicInterceptor::Signature(gen_tonic_signature_interceptor()))
            .await
            .map_err(|err| Error::RemoteClientUnavailable(err.to_string()))
    }

    /// Read a small control/transaction metadata file through the control channel
    /// using the metadata timeout and full `RemoteDisk` timeout/grey-failure accounting,
    /// avoiding bulk-channel queuing and 30s bulk timeouts on small multipart metadata probes.
    pub(crate) async fn read_all_control_metadata(&self, volume: &str, path: &str) -> Result<Bytes> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "read_all_control_metadata",
            state = "started",
            "Remote disk RPC started"
        );
        self.execute_read_with_retry(
            "read_all_control_metadata",
            || async {
                let disk = self.disk_ref().await;
                let mut client = self.get_client().await.inspect_err(|_| {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_error();
                })?;
                let response = read_all_reply(&mut client, disk, volume, path).await?;
                if !response.success {
                    return Err(self.rejected_peer_read(response.error));
                }
                Ok(response.data)
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    /// Read a small prefix (such as a shard-integrity index header) using the
    /// metadata timeout and full `RemoteDisk` timeout/grey-failure accounting
    /// (including `PeerHealthState` fast-fail).
    pub(crate) async fn read_part_integrity_header(&self, volume: &str, path: &str, length: usize) -> Result<Vec<u8>> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "read_part_integrity_header",
            state = "started",
            "Remote disk RPC started"
        );
        self.execute_with_timeout_for_op(
            "read_part_integrity_header",
            || async {
                let mut reader = self
                    .open_file_range(self.data_transport.clone(), volume, path, 0, length)
                    .await?;
                let mut header = vec![0u8; length];
                tokio::io::AsyncReadExt::read_exact(&mut reader, &mut header)
                    .await
                    .map_err(DiskError::from)?;
                Ok(header)
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    pub(crate) async fn verify_staged_part(&self, directory: &str, fi: &FileInfo, encoded_size: usize) -> Result<CheckPartsResp> {
        // The reply arrives after the complete disk scan. A fixed control-RPC
        // deadline would reject healthy large shards even while reads progress.
        let scan_seconds = u64::try_from(encoded_size)
            .map_err(Error::other)?
            .div_ceil(rustfs_config::DEFAULT_OBJECT_BYTES_PER_SECOND);
        let base = get_max_timeout_duration();
        // gRPC encodes deadlines with at most eight digits and hours as its largest unit.
        let timeout = if base.is_zero() {
            Duration::ZERO
        } else {
            base.saturating_add(Duration::from_secs(scan_seconds))
                .min(Duration::from_secs(99_999_999 * 3600))
        };
        self.verify_file_rpc(crate::disk::RUSTFS_META_TMP_BUCKET, directory, fi, Some(timeout))
            .await
    }

    async fn verify_file_rpc(
        &self,
        volume: &str,
        path: &str,
        fi: &FileInfo,
        scan_timeout: Option<Duration>,
    ) -> Result<CheckPartsResp> {
        self.execute_with_timeout_for_op(
            "verify_file",
            || async {
                let file_info = serde_json::to_string(fi)?;
                let mut client = if scan_timeout.is_some() {
                    if let Some(err) = self.offline_bypass_error() {
                        return Err(err);
                    }
                    super::client::staged_shard_verification_client(
                        &self.addr,
                        TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
                    )
                    .await
                    .map_err(|err| Error::RemoteClientUnavailable(err.to_string()))?
                } else {
                    self.get_client().await?
                };
                let mut request = Request::new(VerifyFileRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    file_info,
                });

                if let Some(timeout) = scan_timeout.filter(|duration| !duration.is_zero()) {
                    request.set_timeout(timeout);
                }
                let response = client.verify_file(request).await?.into_inner();
                if let Some(error) = response.error {
                    return Err(error.into());
                }
                if !response.success {
                    return Err(Error::other("peer failed file verification without an error"));
                }

                let check_parts_resp = serde_json::from_str::<CheckPartsResp>(&response.check_parts_resp)?;

                Ok(check_parts_resp)
            },
            scan_timeout.unwrap_or_else(get_max_timeout_duration),
        )
        .await
    }

    async fn get_client_with_msgpack_policy(&self, payload: MsgpackPayload) -> Result<(NodeRpcClient, MsgpackSendPolicy)> {
        if let Some(err) = self.offline_bypass_error() {
            return Err(err);
        }
        node_service_time_out_client_for_class_with_msgpack_policy(
            &self.addr,
            TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
            ChannelClass::Control,
            payload,
        )
        .await
        .map_err(|err| Error::RemoteClientUnavailable(err.to_string()))
    }

    /// Client for large `bytes`-carrying RPCs, including native pool metadata recovery inventories.
    /// Routes onto the isolated bulk channel pool so large transfers cannot head-of-line block
    /// lock/health RPCs (grpc-optimization P1). Falls back to the control channel when isolation
    /// is disabled.
    async fn acquire_bulk_body(&self) -> Result<Option<BulkBodyPermit>> {
        let Some(semaphore) = &self.bulk_body_admission else {
            return Ok(None);
        };
        if let Some(err) = self.offline_bypass_error() {
            return Err(err);
        }
        let mut metrics = rustfs_io_metrics::internode_metrics::InternodeBulkBodyAdmissionGuard::waiting();
        let permit = match tokio::time::timeout(self.bulk_body_wait_timeout, Arc::clone(semaphore).acquire_owned()).await {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Err(Error::RemoteClientUnavailable("internode bulk-body admission closed".to_owned())),
            Err(_) => {
                metrics.timed_out();
                return Err(DiskError::DiskOngoingReq);
            }
        };
        metrics.admitted();
        Ok(Some(BulkBodyPermit {
            _metrics: metrics,
            _permit: permit,
        }))
    }

    async fn acquire_rename_admission_until(
        &self,
        item_count: usize,
        deadline: tokio::time::Instant,
    ) -> Result<Option<RenameAdmissionGrant>> {
        let Some(semaphore) = &self.rename_admission else {
            return Ok(None);
        };
        if item_count == 0 || item_count > rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT {
            return Err(Error::other("invalid internode rename admission weight"));
        }
        if let Some(err) = self.offline_bypass_error() {
            return Err(err);
        }
        let weight = u32::try_from(item_count).map_err(Error::other)?;
        let started = rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now);
        let (result, timed_out) = match tokio::time::timeout_at(deadline, Arc::clone(semaphore).acquire_many_owned(weight)).await
        {
            Ok(Ok(permit)) => (Ok(permit), false),
            Ok(Err(_)) => (Err(Error::RemoteClientUnavailable("internode rename admission closed".to_owned())), false),
            Err(_) => {
                if started.is_none() {
                    rustfs_io_metrics::record_ecstore_rename_admission(item_count > 1, item_count, Duration::ZERO, true);
                }
                (Err(DiskError::DiskOngoingReq), true)
            }
        };
        if let Some(started) = started {
            rustfs_io_metrics::record_ecstore_rename_admission(item_count > 1, item_count, started.elapsed(), timed_out);
        }
        let permit = result?;
        Ok(Some(RenameAdmissionGrant {
            permit: Some(permit),
            batch: item_count > 1,
        }))
    }

    async fn get_bulk_client(&self) -> Result<NodeRpcClient> {
        if let Some(err) = self.offline_bypass_error() {
            return Err(err);
        }
        node_service_time_out_client_for_class(
            &self.addr,
            TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
            ChannelClass::Bulk,
        )
        .await
        .map_err(|err| Error::RemoteClientUnavailable(err.to_string()))
    }

    async fn get_bulk_client_with_msgpack_policy(&self) -> Result<(NodeRpcClient, MsgpackSendPolicy)> {
        if let Some(err) = self.offline_bypass_error() {
            return Err(err);
        }
        node_service_time_out_client_for_class_with_msgpack_policy(
            &self.addr,
            TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
            ChannelClass::Bulk,
            MsgpackPayload::Metadata,
        )
        .await
        .map_err(|err| Error::RemoteClientUnavailable(err.to_string()))
    }

    async fn disk_ref(&self) -> String {
        self.disk_ref_with_buffer(&mut Uuid::encode_buffer()).await.into_owned()
    }

    async fn disk_ref_with_buffer<'a>(&self, uuid_buffer: &'a mut [u8]) -> Cow<'a, str> {
        match *self.id.lock().await {
            Some(id) => Cow::Borrowed(id.as_hyphenated().encode_lower(uuid_buffer)),
            None => Cow::Owned(self.endpoint.to_string()),
        }
    }
}

async fn read_all_reply(client: &mut NodeRpcClient, disk: String, volume: &str, path: &str) -> Result<ReadAllResponse> {
    let request = Request::new(ReadAllRequest {
        disk,
        volume: volume.to_string(),
        path: path.to_string(),
    });
    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_request();
    let reply = measure_client_rpc(INTERNODE_OPERATION_GRPC_READ_ALL, client.read_all(request))
        .await
        .inspect_err(|_| crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_error())?
        .into_inner();
    if reply.success {
        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_recv_bytes(reply.data.len());
    } else {
        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_error();
    }
    Ok(reply)
}

/// Initial capacity hint (bytes) for msgpack encode buffers, sized to cover a typical single-
/// request without repeated growth reallocations. Larger payloads still grow as needed.
const MSGPACK_ENCODE_CAPACITY_HINT: usize = 512;
const FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT: usize = 1024;

fn encode_msgpack_with_capacity<T: Serialize>(value: &T, capacity: usize) -> Result<Vec<u8>> {
    let mut serializer = rmp_serde::Serializer::new(Vec::with_capacity(capacity));
    value.serialize(&mut serializer)?;
    Ok(serializer.into_inner())
}

fn encode_msgpack<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    encode_msgpack_with_capacity(value, MSGPACK_ENCODE_CAPACITY_HINT)
}

struct ReadVersionOptionEncoding {
    msgpack: Bytes,
    json: String,
}

fn encode_read_version_options(opts: &ReadOptions) -> Result<&'static ReadVersionOptionEncoding> {
    // Keep the serde encodings for each combination of the three wire booleans.
    let ReadOptions {
        incl_free_versions,
        read_data,
        healing,
    } = *opts;
    let index = usize::from(incl_free_versions) | (usize::from(read_data) << 1) | (usize::from(healing) << 2);
    static ENCODINGS: [OnceLock<Result<ReadVersionOptionEncoding>>; 8] = [const { OnceLock::new() }; 8];
    ENCODINGS[index]
        .get_or_init(|| {
            Ok(ReadVersionOptionEncoding {
                msgpack: Bytes::from(encode_msgpack(opts)?),
                json: serde_json::to_string(opts)?,
            })
        })
        .as_ref()
        .map_err(Clone::clone)
}

// Optional fields are omitted by serde; named maps keep rollback flags and
// transaction UUIDs independent of field order across peer versions.
fn encode_delete_options_msgpack(value: &DeleteOptions) -> Result<Vec<u8>> {
    Ok(rmp_serde::to_vec_named(value)?)
}

fn encode_update_metadata_options_msgpack(value: &UpdateMetadataOpts) -> Result<Vec<u8>> {
    if value.audited_replica_patch.is_some() {
        // The omitted transition repair must not shift the audited patch into its slot.
        return Ok(rmp_serde::to_vec_named(value)?);
    }
    encode_msgpack(value)
}

fn encode_file_info_msgpack(value: &FileInfo) -> Result<Vec<u8>> {
    // Inline shards dominate the encoded payload. Reserving their known size
    // avoids repeated growth while retaining the bounded base hint for metadata.
    let inline_bytes = value.data.as_ref().map_or(0, Bytes::len);
    let capacity = FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT.saturating_add(inline_bytes);
    encode_msgpack_with_capacity(value, capacity)
}

fn encode_file_info_versions_msgpack(value: &FileInfoVersions) -> Result<Vec<u8>> {
    let version_count = value.versions.len().saturating_add(value.free_versions.len());
    let capacity =
        MSGPACK_ENCODE_CAPACITY_HINT.saturating_add(FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT.saturating_mul(version_count));
    encode_msgpack_with_capacity(value, capacity)
}

fn encode_delete_versions_request(
    disk: String,
    volume: &str,
    versions: &[FileInfoVersions],
    opts: &DeleteOptions,
) -> Result<DeleteVersionsRequest> {
    // Binary-only batches require fleet-confirmed receivers that traverse the
    // binary list. Capture that policy for the complete batch and its options.
    let msgpack_only = rustfs_protos::internode_rpc_msgpack_only();
    let opts_json = if msgpack_only {
        String::new()
    } else {
        serde_json::to_string(opts)?
    };
    let mut versions_json = if msgpack_only {
        Vec::new()
    } else {
        Vec::with_capacity(versions.len())
    };
    let mut versions_bin = Vec::with_capacity(versions.len());
    for version in versions {
        if !msgpack_only {
            versions_json.push(serde_json::to_string(version)?);
        }
        versions_bin.push(encode_file_info_versions_msgpack(version)?.into());
    }
    Ok(DeleteVersionsRequest {
        disk,
        volume: volume.to_owned(),
        versions: versions_json,
        opts: opts_json,
        versions_bin,
        opts_bin: encode_delete_options_msgpack(opts)?.into(),
    })
}

trait CompatJsonEncode {
    fn encode_compat_json(&self) -> Result<String>;
}

impl CompatJsonEncode for FileInfo {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(self.to_json_string_fast()?)
    }
}

impl CompatJsonEncode for &FileInfo {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(self.to_json_string_fast()?)
    }
}

impl CompatJsonEncode for BatchReadVersionReq {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

impl CompatJsonEncode for UpdateMetadataOpts {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

impl CompatJsonEncode for ReadOptions {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

impl CompatJsonEncode for ReadMultipleReq {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

#[cfg(test)]
impl CompatJsonEncode for ReadMultipleResp {
    fn encode_compat_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
}

/// JSON compatibility string for a dual-encoded request field. The captured
/// send policy selects the encoding, and its generation guard binds dispatch.
fn compat_json<T: CompatJsonEncode>(value: &T, policy: &MsgpackSendPolicy) -> Result<String> {
    if policy.omit_eligible_json() {
        return Ok(String::new());
    }
    value.encode_compat_json()
}

fn decode_msgpack_or_json<T: DeserializeOwned>(binary: &[u8], json: &str, value_name: &'static str) -> Result<T> {
    if !binary.is_empty() {
        let mut deserializer = rmp_serde::Deserializer::new(Cursor::new(binary));
        return match T::deserialize(&mut deserializer) {
            Ok(value) => {
                crate::cluster::rpc::runtime_sources::record_response_msgpack_decode(value_name);
                Ok(value)
            }
            Err(err) => {
                crate::cluster::rpc::runtime_sources::record_response_msgpack_decode_error(value_name);
                Err(Error::from(err))
            }
        };
    }

    // The msgpack payload was absent, so fall back to the JSON compatibility field. This branch
    // must read zero across a release window before the redundant JSON fields can be dropped (P2).
    crate::cluster::rpc::runtime_sources::record_response_json_fallback(value_name);
    match serde_json::from_str(json) {
        Ok(value) => {
            crate::cluster::rpc::runtime_sources::record_response_json_decode(value_name);
            Ok(value)
        }
        Err(err) => {
            crate::cluster::rpc::runtime_sources::record_response_json_decode_error(value_name);
            Err(Error::from(err))
        }
    }
}

fn decode_read_version_file_info(volume: &str, path: &str, binary: &[u8], json: &str) -> Result<FileInfo> {
    // A checkpoint reply often contains an entire inline shard. Decode the
    // immutable frame directly to avoid the stream reader's scratch copy.
    // Keep the original decoder for legacy replies and exact wire errors.
    let info = if !binary.is_empty()
        && crate::disk::local::express_checkpoint::is_checkpoint(volume, path)
        && let Ok(info) = FileInfo::unmarshal(binary)
    {
        crate::cluster::rpc::runtime_sources::record_response_msgpack_decode("FileInfo");
        info
    } else {
        decode_msgpack_or_json::<FileInfo>(binary, json, "FileInfo")?
    };
    validate_decoded_file_info(&info)?;
    Ok(info)
}

fn decode_msgpack_strict<T: DeserializeOwned>(binary: &[u8]) -> Result<T> {
    if binary.is_empty() {
        return Err(DiskError::FileCorrupt);
    }
    let mut cursor = Cursor::new(binary);
    let value = rmp_serde::from_read(&mut cursor).map_err(|_| DiskError::FileCorrupt)?;
    if cursor.position() != u64::try_from(binary.len()).map_err(Error::other)? {
        return Err(DiskError::FileCorrupt);
    }
    Ok(value)
}

fn decode_multipart_publication_response(binary: &[u8]) -> Result<RenameDataResp> {
    let result = if binary.len() > MultipartSourceOperation::max_wire_payload_bytes() {
        Err(DiskError::FileCorrupt)
    } else {
        rustfs_protos::decode_multipart_source_recovery_payload(binary).map_err(|_| DiskError::FileCorrupt)
    };
    if result.is_ok() {
        crate::cluster::rpc::runtime_sources::record_response_msgpack_decode("RenameDataResp");
    } else {
        crate::cluster::rpc::runtime_sources::record_response_msgpack_decode_error("RenameDataResp");
    }
    // A codec error must never echo a malformed opaque capability.
    result
}

fn validate_multipart_publication_envelope(response: &rustfs_protos::proto_gen::node_service::RenameDataResponse) -> Result<()> {
    if !response.success {
        if !response.rename_data_resp.is_empty() || !response.rename_data_resp_bin.is_empty() {
            return Err(DiskError::FileCorrupt);
        }
        let error = response.error.as_ref().ok_or(DiskError::FileCorrupt)?;
        if DiskError::from_u32(error.code).is_none() {
            return Err(DiskError::FileCorrupt);
        }
        return Err(error.clone().into());
    }
    if response.error.is_some() {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

fn read_version_stage_timer(attribution_enabled: bool) -> Option<Instant> {
    attribution_enabled.then(Instant::now)
}

fn record_read_version_stage(stage: &'static str, started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_stage(stage, started_at.elapsed());
    }
}

fn record_batch_read_version_stage(stage: &'static str, started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_stage(stage, started_at.elapsed());
    }
}

/// Aggregate encoded size (bytes) of a `ReadMultiple` response, preferring the msgpack payloads
/// and falling back to the JSON compatibility strings. Used to size the RPC for the payload
/// histogram / large-payload alerting (grpc-optimization P0 instrumentation).
fn read_multiple_response_payload_len(response: &ReadMultipleResponse) -> usize {
    if !response.read_multiple_resps_bin.is_empty() {
        response.read_multiple_resps_bin.iter().map(|buf| buf.len()).sum()
    } else {
        response.read_multiple_resps.iter().map(|item| item.len()).sum()
    }
}

fn decode_read_multiple_response_items(response: ReadMultipleResponse, endpoint: &Endpoint) -> Result<Vec<ReadMultipleResp>> {
    if !response.read_multiple_resps_bin.is_empty() {
        if !response.read_multiple_resps.is_empty()
            && response.read_multiple_resps.len() != response.read_multiple_resps_bin.len()
        {
            warn!(
                event = EVENT_REMOTE_DISK_RPC,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                endpoint = %endpoint,
                json_count = response.read_multiple_resps.len(),
                msgpack_count = response.read_multiple_resps_bin.len(),
                op = "read_multiple",
                state = "response_count_mismatch",
                "Remote disk ReadMultiple compatibility payload counts differ"
            );
        }

        let mut read_multiple_resps = Vec::with_capacity(response.read_multiple_resps_bin.len());
        for (index, buf) in response.read_multiple_resps_bin.iter().enumerate() {
            let resp = decode_msgpack_or_json::<ReadMultipleResp>(buf, "", "ReadMultipleResp").map_err(|err| {
                Error::other(format!("decode ReadMultipleResp msgpack item {index} from {endpoint} failed: {err}"))
            })?;
            read_multiple_resps.push(resp);
        }
        return Ok(read_multiple_resps);
    }

    // No msgpack payloads present: the whole list fell back to the JSON compatibility field (P2).
    if !response.read_multiple_resps.is_empty() {
        crate::cluster::rpc::runtime_sources::record_response_json_fallback("ReadMultipleResp");
    }
    let mut read_multiple_resps = Vec::with_capacity(response.read_multiple_resps.len());
    for (index, json_str) in response.read_multiple_resps.iter().enumerate() {
        let resp = serde_json::from_str::<ReadMultipleResp>(json_str).map_err(|err| {
            crate::cluster::rpc::runtime_sources::record_response_json_decode_error("ReadMultipleResp");
            Error::other(format!("decode ReadMultipleResp json item {index} from {endpoint} failed: {err}"))
        })?;
        crate::cluster::rpc::runtime_sources::record_response_json_decode("ReadMultipleResp");
        read_multiple_resps.push(resp);
    }

    Ok(read_multiple_resps)
}

fn decode_batch_read_version_response_items(
    response: BatchReadVersionResponse,
    endpoint: &Endpoint,
) -> Result<Vec<BatchReadVersionResp>> {
    if !response.batch_read_version_resps_bin.is_empty() {
        if !response.batch_read_version_resps.is_empty()
            && response.batch_read_version_resps.len() != response.batch_read_version_resps_bin.len()
        {
            warn!(
                event = EVENT_REMOTE_DISK_RPC,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                endpoint = %endpoint,
                json_count = response.batch_read_version_resps.len(),
                msgpack_count = response.batch_read_version_resps_bin.len(),
                op = "batch_read_version",
                state = "response_count_mismatch",
                "Remote disk BatchReadVersion compatibility payload counts differ"
            );
        }

        // The binary payload is authoritative. Release any compatibility copy
        // before allocating decoded metadata for the batch.
        drop(response.batch_read_version_resps);
        let mut batch_read_version_resps = Vec::with_capacity(response.batch_read_version_resps_bin.len());
        for (index, buf) in response.batch_read_version_resps_bin.into_iter().enumerate() {
            let resp = decode_msgpack_or_json::<BatchReadVersionResp>(&buf, "", "BatchReadVersionResp").map_err(|err| {
                Error::other(format!("decode BatchReadVersionResp msgpack item {index} from {endpoint} failed: {err}"))
            })?;
            if resp.success {
                validate_decoded_file_info(&resp.file_info)?;
            }
            batch_read_version_resps.push(resp);
        }
        return Ok(batch_read_version_resps);
    }

    // No msgpack payloads present: the whole list fell back to the JSON compatibility field (P2).
    if !response.batch_read_version_resps.is_empty() {
        crate::cluster::rpc::runtime_sources::record_response_json_fallback("BatchReadVersionResp");
    }
    let mut batch_read_version_resps = Vec::with_capacity(response.batch_read_version_resps.len());
    for (index, json_str) in response.batch_read_version_resps.into_iter().enumerate() {
        let resp = serde_json::from_str::<BatchReadVersionResp>(&json_str).map_err(|err| {
            crate::cluster::rpc::runtime_sources::record_response_json_decode_error("BatchReadVersionResp");
            Error::other(format!("decode BatchReadVersionResp json item {index} from {endpoint} failed: {err}"))
        })?;
        crate::cluster::rpc::runtime_sources::record_response_json_decode("BatchReadVersionResp");
        if resp.success {
            validate_decoded_file_info(&resp.file_info)?;
        }
        batch_read_version_resps.push(resp);
    }

    Ok(batch_read_version_resps)
}

fn batch_read_version_request_payload_len(req: &BatchReadVersionReq, req_json: &str, req_bin: &[u8]) -> usize {
    req.items
        .iter()
        .fold(req_json.len().saturating_add(req_bin.len()), |total, item| {
            total
                .saturating_add(item.org_volume.len())
                .saturating_add(item.volume.len())
                .saturating_add(item.path.len())
                .saturating_add(item.version_id.len())
        })
}

fn batch_read_version_response_payload_len(response: &BatchReadVersionResponse) -> usize {
    response
        .batch_read_version_resps
        .iter()
        .map(String::len)
        .sum::<usize>()
        .saturating_add(response.batch_read_version_resps_bin.iter().map(Bytes::len).sum::<usize>())
}

fn validate_decoded_file_info(file_info: &FileInfo) -> Result<()> {
    file_info.validate_for_metadata_read().map_err(Into::into)
}

/// Inline object data lets a proven peer receive the rename once; an absent or empty buffer is
/// metadata and keeps the operator-gated policy.
fn rename_data_msgpack_payload(fi: &FileInfo) -> MsgpackPayload {
    if fi.data.as_ref().is_some_and(|data| !data.is_empty()) {
        MsgpackPayload::InlineObjectData
    } else {
        MsgpackPayload::Metadata
    }
}

/// Bind a `RenameData` request to the canonical body of the encoding it carries, using the digest
/// scheme of the RPC that publishes it: quota-fenced renames add the topology envelope, while
/// pool-metadata CAS, multipart, scanner-lease and incarnation-bound renames require the digest
/// and ordinary renames keep the rolling-upgrade digest.
fn bind_rename_data_request_body(
    request: &mut Request<RenameDataRequest>,
    multipart_rename: bool,
    pool_meta_cas: bool,
    quota_fenced: bool,
) -> Result<()> {
    if quota_fenced && !pool_meta_cas {
        let canonical_body = rustfs_protos::canonical_rename_data_request_body(request.get_ref());
        return attach_quota_mutation_body_digest(request, canonical_body);
    }
    let sha256 = crate::cluster::rpc::hash_canonical_body(|sink| {
        rustfs_protos::write_canonical_rename_data_request_body(request.get_ref(), sink)
    });
    let body = request.get_ref();
    if pool_meta_cas {
        let sha256 = sha256.map_err(|_| Error::other("pool metadata CAS body length cannot be represented"))?;
        crate::cluster::rpc::set_tonic_canonical_body_sha256(request, sha256).map_err(Error::other)
    } else if multipart_rename || !body.scanner_publication_lease_token.is_empty() || !body.bucket_incarnation_id.is_empty() {
        let sha256 = sha256.map_err(|_| Error::other("rename_data request length cannot be represented"))?;
        crate::cluster::rpc::set_tonic_canonical_body_sha256(request, sha256).map_err(Error::other)
    } else {
        attach_mutation_body_sha256(request, sha256, "rename_data request length cannot be represented")
    }
}

/// Whether the fanout already published a post-quorum deadline that has elapsed.
fn rename_dispatch_deadline_reached(deadline: Option<&RenameDispatchDeadline>) -> bool {
    deadline
        .and_then(|deadline| *deadline.borrow())
        .is_some_and(|at| tokio::time::Instant::now() >= at)
}

/// Resolves when the fanout's post-quorum deadline has elapsed; without one it never resolves.
async fn wait_for_rename_dispatch_deadline(mut deadline: Option<RenameDispatchDeadline>) {
    let Some(deadline) = deadline.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    let at = deadline.wait_for(Option::is_some).await.ok().and_then(|deadline| *deadline);
    if let Some(at) = at {
        if at > tokio::time::Instant::now() {
            time::sleep_until(at).await;
        }
    } else {
        std::future::pending::<()>().await;
    }
}

// Dropping preparation is safe only before the mutation enters the transport.
async fn before_rename_dispatch<T>(deadline: Option<RenameDispatchDeadline>, prepare: impl Future<Output = T>) -> Option<T> {
    if deadline.is_none() {
        return Some(prepare.await);
    }
    tokio::select! {
        biased;
        result = prepare => Some(result),
        () = wait_for_rename_dispatch_deadline(deadline) => None,
    }
}

impl RemoteDisk {
    #[tracing::instrument(level = "trace", skip_all)]
    pub(crate) async fn rename_data_borrowed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        self.rename_data_borrowed_with_fence(src_volume, src_path, fi, dst_volume, dst_path, None)
            .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    pub(crate) async fn start_rename_data_batch(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        items: Vec<RenameBatchClientItem<'_>>,
        dispatch_deadline: Option<RenameDispatchDeadline>,
    ) -> std::result::Result<RemoteRenameBatchStream, RenameBatchStartError> {
        if self.rename_admission.is_none() || items.is_empty() || items.len() > 16 {
            return Err(RenameBatchStartError::NotDispatched(DiskError::UnsupportedDisk));
        }
        let deadline = tokio::time::Instant::now() + get_max_timeout_duration();
        let mut expected_mask = 0_u16;
        for item in &items {
            if item.slot >= 16 {
                return Err(RenameBatchStartError::NotDispatched(DiskError::Unexpected));
            }
            let bit = 1_u16 << item.slot;
            if expected_mask & bit != 0 {
                return Err(RenameBatchStartError::NotDispatched(DiskError::Unexpected));
            }
            expected_mask |= bit;
        }
        if let Some(error) = self.offline_bypass_error() {
            return Err(RenameBatchStartError::NotDispatched(error));
        }
        let post_dispatch_deadline = dispatch_deadline.clone();
        let prepare_client = || async {
            let routing = super::client::prepare_rename_batch_client(
                &self.addr,
                TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
            );
            match tokio::time::timeout_at(deadline, routing).await {
                Ok(Ok(Some(client))) => Ok(client),
                Ok(Ok(None)) => Err(RenameBatchStartError::UnsupportedBeforeStream),
                Ok(Err(error)) => Err(RenameBatchStartError::NotDispatched(DiskError::RemoteClientUnavailable(
                    error.to_string(),
                ))),
                Err(_) => Err(RenameBatchStartError::NotDispatched(DiskError::Timeout)),
            }
        };
        let prepared = before_rename_dispatch(dispatch_deadline, async {
            let client = prepare_client().await?;
            let admission = self
                .acquire_rename_admission_until(items.len(), deadline)
                .await
                .map_err(RenameBatchStartError::NotDispatched)?;
            let guard = RenameBatchCallGuard {
                admission,
                deadline,
                dispatch_state: RenameAdmissionDispatchState::NotDispatched,
            };
            Ok((client, guard))
        })
        .await
        .ok_or(RenameBatchStartError::NotDispatched(DiskError::DiskNotFound))?;
        let (batch_client, mut guard) = prepared?;
        let mut request_items = Vec::with_capacity(items.len());
        for item in items {
            let item_index = u32::try_from(item.slot)
                .map_err(Error::other)
                .map_err(RenameBatchStartError::NotDispatched)?;
            let file_info_msgpack = encode_file_info_msgpack(item.file_info).map_err(RenameBatchStartError::NotDispatched)?;
            request_items.push(RenameDataBatchItem {
                item_index,
                disk: item.disk,
                file_info_msgpack: file_info_msgpack.into(),
            });
        }
        let mut request = Request::new(RenameDataBatchRequest {
            src_volume: src_volume.to_owned(),
            src_path: src_path.to_owned(),
            dst_volume: dst_volume.to_owned(),
            dst_path: dst_path.to_owned(),
            items: request_items,
        });
        let batch_client = if rustfs_protos::rename_stream_enabled()
            && self.addr.starts_with("https://")
            && !current_rpc_background_request()
            && request.get_ref().fits_rename_stream()
        {
            let started = rustfs_io_metrics::put_stage_timer();
            let channel =
                before_rename_dispatch(post_dispatch_deadline.clone(), self.peer_health.writes.channel(&self.addr, deadline))
                    .await
                    .ok_or(RenameBatchStartError::NotDispatched(DiskError::Timeout))?
                    .map_err(RenameBatchStartError::NotDispatched)?;
            if let Some(channel) = channel {
                let submission = channel.submit(request.into_inner(), expected_mask, deadline, || {
                    if tokio::time::Instant::now() >= deadline
                        || rename_dispatch_deadline_reached(post_dispatch_deadline.as_ref())
                    {
                        return Err(DiskError::Timeout);
                    }
                    guard.mark_dispatched();
                    Ok(())
                });
                let submission = before_rename_dispatch(post_dispatch_deadline.clone(), submission)
                    .await
                    .ok_or(RenameBatchStartError::NotDispatched(DiskError::Timeout))?
                    .map_err(RenameBatchStartError::NotDispatched)?;
                match submission {
                    super::rename_stream::Submission::Sent(replies) => {
                        let stream = guard.into_stream(RenameReplies::Session(replies), expected_mask, post_dispatch_deadline);
                        rustfs_io_metrics::record_put_object_stage_duration_from(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_STREAM_SUBMIT,
                            started,
                        );
                        return Ok(stream);
                    }
                    super::rename_stream::Submission::Unsent(batch) => request = Request::new(batch),
                }
            }
            // The control connection obtained before admission may also have
            // retired while waiting for the stream. Reuse the original budget.
            before_rename_dispatch(post_dispatch_deadline.clone(), prepare_client())
                .await
                .ok_or(RenameBatchStartError::NotDispatched(DiskError::Timeout))??
        } else {
            batch_client
        };
        let mut client = batch_client();
        let canonical_body = rustfs_protos::canonical_rename_data_batch_request_body(request.get_ref())
            .map_err(Error::other)
            .map_err(RenameBatchStartError::NotDispatched)?;
        crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &canonical_body)
            .map_err(Error::other)
            .map_err(RenameBatchStartError::NotDispatched)?;
        let call_timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
        if call_timeout == Duration::ZERO || rename_dispatch_deadline_reached(post_dispatch_deadline.as_ref()) {
            guard.release_without_quarantine();
            return Err(RenameBatchStartError::NotDispatched(DiskError::Timeout));
        }
        guard.mark_dispatched();
        let response = match tokio::select! {
            biased;
            result = self.execute_peer_batch_with_timeout(
                "rename_data_batch",
                || async {
                    let open_started = rustfs_io_metrics::put_stage_timer();
                    match client.rename_data_batch(request).await {
                        Ok(response) => {
                            // The existing stream-to-first timer starts only after we receive the response headers.
                            rustfs_io_metrics::record_put_object_stage_duration_from(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_BATCH_RPC_OPEN,
                                open_started,
                            );
                            Ok(response)
                        }
                        Err(status) if status.code() == Code::Unimplemented => Err(DiskError::UnsupportedDisk),
                        Err(status) => Err(status.into()),
                    }
                },
                call_timeout,
            ) => result,
            () = wait_for_rename_dispatch_deadline(post_dispatch_deadline.clone()) => Err(DiskError::Timeout),
        } {
            Err(DiskError::UnsupportedDisk) => {
                guard.release_without_quarantine();
                return Err(RenameBatchStartError::UnsupportedBeforeStream);
            }
            Err(error) => return Err(RenameBatchStartError::MayHavePublished(error)),
            Ok(response) => response,
        };
        Ok(guard.into_stream(RenameReplies::Batch(response.into_inner()), expected_mask, post_dispatch_deadline))
    }

    pub(crate) async fn rename_data_borrowed_with_fence(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
        scanner_publication_lease_token: Option<Uuid>,
    ) -> Result<RenameDataResp> {
        self.rename_data_observed(
            src_volume,
            src_path,
            fi,
            dst_volume,
            dst_path,
            RenameDataGuards {
                scanner_publication_lease_token,
                ..Default::default()
            },
        )
        .await
        .result
    }

    #[tracing::instrument(level = "trace", skip_all)]
    pub(crate) async fn rename_data_observed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
        guards: RenameDataGuards,
    ) -> RenameDataObservation {
        let RenameDataGuards {
            scanner_publication_lease_token,
            dispatch_deadline,
            ..
        } = guards;
        let multipart_rename = src_volume == crate::disk::RUSTFS_META_MULTIPART_BUCKET;
        let pool_meta_cas = rustfs_utils::http::metadata_compat::contains_key_str(
            &fi.metadata,
            crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX,
        );
        if pool_meta_cas
            && (dst_volume != crate::disk::RUSTFS_META_BUCKET
                || dst_path != "pool.bin"
                || scanner_publication_lease_token.is_some())
        {
            return RenameDataObservation::unknown(Err(DiskError::UnsupportedDisk));
        }
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            src_volume,
            src_path,
            dst_volume,
            dst_path,
            op = "rename_data",
            state = "started",
            "Remote disk RPC started"
        );

        let mut dispatch_expired = false;
        let post_dispatch_deadline = dispatch_deadline.clone();
        let result = Self::execute_with_timeout_for_op(
            self,
            "rename_data",
            || async {
                let prepare_started = rustfs_io_metrics::put_stage_timer();
                let collect_prepare_timing = prepare_started.is_some();
                let prepared = before_rename_dispatch(dispatch_deadline, async {
                    let get_client_started = collect_prepare_timing.then(Instant::now);
                    let client = self.get_client_with_msgpack_policy(rename_data_msgpack_payload(fi)).await;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_GET_CLIENT,
                        get_client_started,
                    );
                    let (client, policy) = client?;
                    let rename_deadline = tokio::time::Instant::now() + get_max_timeout_duration();
                    let rename_admission = self.acquire_rename_admission_until(1, rename_deadline).await?;
                    let rename_admission_guard = RenameBatchCallGuard {
                        admission: rename_admission,
                        deadline: rename_deadline,
                        dispatch_state: RenameAdmissionDispatchState::NotDispatched,
                    };
                    Ok::<_, DiskError>((client, policy, rename_admission_guard))
                })
                .await;
                let Some(prepared) = prepared else {
                    dispatch_expired = true;
                    return Err(DiskError::DiskOngoingReq);
                };
                let (mut client, mut policy, mut rename_admission_guard) = prepared?;
                if rename_dispatch_deadline_reached(post_dispatch_deadline.as_ref()) {
                    rename_admission_guard.release_without_quarantine();
                    dispatch_expired = true;
                    return Err(DiskError::DiskOngoingReq);
                }
                let msgpack_encode_started = collect_prepare_timing.then(Instant::now);
                let file_info_bin = Bytes::from(encode_file_info_msgpack(fi)?);
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_MSGPACK_ENCODE,
                    msgpack_encode_started,
                );
                if collect_prepare_timing {
                    rustfs_io_metrics::record_put_object_stage_bytes(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_MSGPACK_BYTES,
                        file_info_bin.len(),
                    );
                }
                let bucket_incarnation_id = crate::store::bucket_heal_scope_for_object(dst_volume, dst_path)
                    .map(|scope| Bytes::copy_from_slice(scope.incarnation.as_bytes()))
                    .unwrap_or_default();
                let incarnation_bound = !bucket_incarnation_id.is_empty();
                let quota_fenced = rustfs_utils::http::metadata_compat::contains_key_str(
                    &fi.metadata,
                    crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
                );
                let scanner_publication_lease = scanner_publication_lease_token
                    .map(|token| Bytes::copy_from_slice(token.as_bytes()))
                    .unwrap_or_default();
                let rpc_kind = if multipart_rename {
                    rustfs_io_metrics::ECSTORE_RENAME_RPC_KIND_MULTIPART
                } else if pool_meta_cas {
                    rustfs_io_metrics::ECSTORE_RENAME_RPC_KIND_POOL_META_CAS
                } else if quota_fenced {
                    rustfs_io_metrics::ECSTORE_RENAME_RPC_KIND_QUOTA_FENCE
                } else if incarnation_bound {
                    rustfs_io_metrics::ECSTORE_RENAME_RPC_KIND_INCARNATION
                } else if scanner_publication_lease_token.is_some() {
                    rustfs_io_metrics::ECSTORE_RENAME_RPC_KIND_SCANNER_LEASE
                } else {
                    rustfs_io_metrics::ECSTORE_RENAME_RPC_KIND_ORDINARY
                };
                rustfs_io_metrics::record_ecstore_rename_remote_rpc(rpc_kind);
                let rpc_started = rustfs_io_metrics::put_stage_timer();
                let mut retried_dual_write = false;
                let response = loop {
                    let attempt_prepare_started = if retried_dual_write {
                        rustfs_io_metrics::put_stage_timer()
                    } else {
                        prepare_started
                    };
                    let json_encode_started = collect_prepare_timing.then(Instant::now);
                    let file_info = compat_json(&fi, &policy)?;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_JSON_ENCODE,
                        json_encode_started,
                    );
                    if collect_prepare_timing {
                        rustfs_io_metrics::record_put_object_stage_bytes(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_JSON_BYTES,
                            file_info.len(),
                        );
                    }
                    let mut request = Request::new(RenameDataRequest {
                        bucket_incarnation_id: bucket_incarnation_id.clone(),
                        disk: self.endpoint.to_string(),
                        src_volume: src_volume.to_string(),
                        src_path: src_path.to_string(),
                        file_info,
                        dst_volume: dst_volume.to_string(),
                        dst_path: dst_path.to_string(),
                        file_info_bin: file_info_bin.clone(),
                        scanner_publication_lease_token: scanner_publication_lease.clone(),
                    });
                    let canonical_body_digest_started = collect_prepare_timing.then(Instant::now);
                    policy.guard_request(&mut request);
                    bind_rename_data_request_body(&mut request, multipart_rename, pool_meta_cas, quota_fenced)?;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_CANONICAL_BODY_DIGEST,
                        canonical_body_digest_started,
                    );
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_PREPARE,
                        attempt_prepare_started,
                    );
                    if rename_dispatch_deadline_reached(post_dispatch_deadline.as_ref()) {
                        if retried_dual_write {
                            return Err(DiskError::Timeout);
                        }
                        rename_admission_guard.release_without_quarantine();
                        dispatch_expired = true;
                        return Err(DiskError::DiskOngoingReq);
                    }
                    rename_admission_guard.mark_dispatched();
                    let mut post_quorum_expired = false;
                    let result = tokio::select! {
                        biased;
                        result = rustfs_io_metrics::observe_put_stage_future(
                            async {
                                if multipart_rename {
                                    client.rename_multipart_data(request).await
                                } else if pool_meta_cas {
                                    client.rename_data_with_pool_meta_cas(request).await
                                } else if quota_fenced {
                                    client.rename_data_with_quota_fence(request).await
                                } else if incarnation_bound {
                                    client.rename_data_at_incarnation(request).await
                                } else {
                                    client.rename_data(request).await
                                }
                            },
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT,
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_POLL_PENDING_COUNT,
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_FIRST_PENDING_TO_READY,
                        ) => result,
                        () = wait_for_rename_dispatch_deadline(post_dispatch_deadline.clone()) => {
                            post_quorum_expired = true;
                            Err(tonic::Status::deadline_exceeded("rename data post-quorum deadline elapsed"))
                        }
                    };
                    match result {
                        Ok(response) => break response,
                        Err(_) if post_quorum_expired => return Err(DiskError::Timeout),
                        Err(_) if !retried_dual_write && policy.retry_dual_write_after_local_rejection() => {
                            retried_dual_write = true;
                        }
                        Err(status) if (multipart_rename || pool_meta_cas) && status.code() == Code::Unimplemented => {
                            rename_admission_guard.release_without_quarantine();
                            return Err(DiskError::UnsupportedDisk);
                        }
                        Err(status) => {
                            if matches!(
                                status.code(),
                                Code::Unimplemented | Code::InvalidArgument | Code::PermissionDenied | Code::Unauthenticated
                            ) {
                                rename_admission_guard.release_without_quarantine();
                            }
                            return Err(status.into());
                        }
                    }
                };
                rename_admission_guard.complete();
                let response_process_started = rustfs_io_metrics::put_stage_timer();
                let response_headers_started = rustfs_io_metrics::put_stage_timer();
                let _ = response.metadata().len();
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RESPONSE_HEADERS,
                    response_headers_started,
                );
                let into_inner_started = rustfs_io_metrics::put_stage_timer();
                let response = response.into_inner();
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_INTO_INNER,
                    into_inner_started,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC,
                    rpc_started,
                );

                let success_check_started = rustfs_io_metrics::put_stage_timer();
                if multipart_rename {
                    validate_multipart_publication_envelope(&response)?;
                } else if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_SUCCESS_CHECK,
                    success_check_started,
                );

                let decode_started = rustfs_io_metrics::put_stage_timer();
                let rename_data_resp = if multipart_rename {
                    decode_multipart_publication_response(&response.rename_data_resp_bin)?
                } else {
                    decode_msgpack_or_json::<RenameDataResp>(
                        &response.rename_data_resp_bin,
                        &response.rename_data_resp,
                        "RenameDataResp",
                    )?
                };
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_DECODE,
                    decode_started,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RESPONSE_PROCESS,
                    response_process_started,
                );

                if multipart_rename {
                    let publication = rename_data_resp.multipart_source.as_ref().ok_or(DiskError::FileCorrupt)?;
                    publication.validate_wire()?;
                    let expected = crate::disk::multipart_source::publication_identity(fi)?.ok_or(DiskError::FileCorrupt)?;
                    if publication.publication != expected {
                        return Err(DiskError::FileCorrupt);
                    }
                }
                Ok(rename_data_resp)
            },
            get_max_timeout_duration(),
        )
        .await;
        let result = if dispatch_expired {
            Err(DiskError::DiskNotFound)
        } else {
            result
        };
        RenameDataObservation {
            result,
            rejected_before_publication: dispatch_expired,
        }
    }

    /// Delete a path while binding the target-side operation to a scanner
    /// publication lease. The ordinary `DiskAPI::delete` path keeps the
    /// legacy digest/compatibility behavior by passing no token.
    #[tracing::instrument(level = "trace", skip_all)]
    pub(crate) async fn delete_with_scanner_publication_lease(
        &self,
        volume: &str,
        path: &str,
        opt: DeleteOptions,
        scanner_publication_lease_token: Option<Uuid>,
    ) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            recursive = opt.recursive,
            immediate = opt.immediate,
            fenced = scanner_publication_lease_token.is_some(),
            op = "delete",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let options = serde_json::to_string(&opt)?;
                let mut client = self.get_client().await?;
                let mut request = Request::new(DeleteRequest {
                    bucket_incarnation_id: crate::store::bucket_heal_scope(volume)
                        .map(|scope| scope.incarnation.as_bytes().to_vec().into())
                        .unwrap_or_default(),
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    options,
                    scanner_publication_lease_token: scanner_publication_lease_token
                        .map(|token| token.as_bytes().to_vec().into())
                        .unwrap_or_default(),
                });
                let canonical_body = rustfs_protos::canonical_delete_request_body(request.get_ref());
                if scanner_publication_lease_token.is_some() || !request.get_ref().bucket_incarnation_id.is_empty() {
                    let canonical_body =
                        canonical_body.map_err(|_| Error::other("delete request length cannot be represented"))?;
                    crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &canonical_body).map_err(Error::other)?;
                } else {
                    attach_mutation_body_digest(&mut request, canonical_body, "delete")?;
                }

                let response = if request.get_ref().bucket_incarnation_id.is_empty() {
                    client.delete(request).await?
                } else {
                    client.delete_at_incarnation(request).await?
                }
                .into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    pub(crate) async fn batch_read_version_for_absence(&self, req: BatchReadVersionReq) -> Result<Vec<BatchReadVersionResp>> {
        self.batch_read_version_with_mode(req, absence_batch_mode()).await
    }

    async fn batch_read_version_with_mode(
        &self,
        req: BatchReadVersionReq,
        mode: BatchMetadataRpcMode,
    ) -> Result<Vec<BatchReadVersionResp>> {
        validate_batch_read_version_item_count(req.items.len())?;

        if !mode.should_attempt() {
            record_batch_read_version_gate_decision(mode, BATCH_READ_VERSION_GATE_OFF_UNARY);
            return batch_read_version_one_by_one(self, req).await;
        }
        record_batch_read_version_gate_decision(mode, BATCH_READ_VERSION_GATE_ATTEMPT);

        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            item_count = req.items.len(),
            batch_metadata_rpc_mode = mode.as_str(),
            op = "batch_read_version",
            state = "started",
            "Remote disk RPC started"
        );
        let batch_result = {
            let _bulk_body = self.acquire_bulk_body().await?;
            let batch_read_version_attribution_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
            let encode_started = read_version_stage_timer(batch_read_version_attribution_enabled);
            let batch_read_version_req_bin = Bytes::from(encode_msgpack(&req)?);
            record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_REQUEST_ENCODE, encode_started);
            self.execute_with_timeout_for_op(
                "batch_read_version",
                || async {
                    let mut uuid_buffer = Uuid::encode_buffer();
                    let disk = self.disk_ref_with_buffer(&mut uuid_buffer).await;
                    let disk_len = disk.len();
                    let (mut client, mut policy) = self.get_bulk_client_with_msgpack_policy().await?;
                    let mut retried_dual_write = false;
                    let response = loop {
                        let batch_read_version_req = compat_json(&req, &policy)?;
                        let request_payload_bytes = batch_read_version_attribution_enabled.then(|| {
                            batch_read_version_request_payload_len(&req, &batch_read_version_req, &batch_read_version_req_bin)
                        });
                        let mut request = Request::new(BatchReadVersionRequest {
                            disk: disk.as_ref().to_owned(),
                            batch_read_version_req,
                            batch_read_version_req_bin: batch_read_version_req_bin.clone(),
                        });
                        policy.guard_request(&mut request);
                        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_request(&req.opts);
                        if let Some(request_payload_bytes) = request_payload_bytes {
                            crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_sent_bytes(
                                request_payload_bytes.saturating_add(disk_len),
                            );
                        }
                        let rpc_started = read_version_stage_timer(batch_read_version_attribution_enabled);
                        let response_result =
                            measure_client_rpc(INTERNODE_OPERATION_GRPC_BATCH_READ_VERSION, client.batch_read_version(request))
                                .await;
                        match response_result {
                            Ok(response) => {
                                record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RPC_ROUNDTRIP, rpc_started);
                                break response.into_inner();
                            }
                            Err(_) if !retried_dual_write && policy.retry_dual_write_after_local_rejection() => {
                                record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RPC_ROUNDTRIP, rpc_started);
                                retried_dual_write = true;
                            }
                            Err(status) => {
                                record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RPC_ROUNDTRIP, rpc_started);
                                if status.code() != Code::Unimplemented {
                                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_error();
                                }
                                return Err(Error::from(status));
                            }
                        }
                    };

                    if !response.success {
                        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_error();
                        return Err(self.rejected_peer_read(response.error));
                    }

                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_recv_bytes(
                        batch_read_version_response_payload_len(&response),
                    );
                    let decode_started = read_version_stage_timer(batch_read_version_attribution_enabled);
                    match decode_batch_read_version_response_items(response, &self.endpoint) {
                        Ok(batch_read_version_resps) => {
                            record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_DECODE, decode_started);
                            Ok(batch_read_version_resps)
                        }
                        Err(err) => {
                            record_batch_read_version_stage(INTERNODE_STAGE_BATCH_READ_VERSION_RESPONSE_DECODE, decode_started);
                            crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_error();
                            Err(err)
                        }
                    }
                },
                get_max_timeout_duration(),
            )
            .await
        };

        match batch_result {
            Err(error)
                if matches!(&error, DiskError::Io(io_error) if embedded_tonic_status(io_error)
                    .is_some_and(|status| status.code() == Code::Unimplemented)) =>
            {
                if mode.should_fallback_on_unimplemented() {
                    record_batch_read_version_gate_decision(mode, BATCH_READ_VERSION_GATE_FALLBACK_UNIMPLEMENTED);
                    warn!(
                        event = EVENT_REMOTE_DISK_RPC,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                        endpoint = %self.endpoint,
                        batch_metadata_rpc_mode = mode.as_str(),
                        op = "batch_read_version",
                        state = "fallback_unimplemented",
                        "Remote disk BatchReadVersion unsupported; falling back to unary read_version"
                    );
                    // Each unary request has its own deadline and drives its own health accounting.
                    return batch_read_version_one_by_one(self, req).await;
                }

                record_batch_read_version_gate_decision(mode, BATCH_READ_VERSION_GATE_UNSUPPORTED_NO_FALLBACK);
                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_batch_read_version_error();
                warn!(
                    event = EVENT_REMOTE_DISK_RPC,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
                    endpoint = %self.endpoint,
                    batch_metadata_rpc_mode = mode.as_str(),
                    op = "batch_read_version",
                    state = "unsupported_no_fallback",
                    "Remote disk BatchReadVersion unsupported and explicit batch RPC mode forbids fallback"
                );
                Err(error)
            }
            result => result,
        }
    }

    pub(crate) async fn recover_multipart_source_v2_negotiated(
        &self,
        mut source: MultipartSourceV2Request,
    ) -> Result<Option<MultipartSourceV2Response>> {
        source.prepare_wire()?;
        let payload = rmp_serde::to_vec_named(&source.operation).map_err(Error::other)?;
        if payload.len() > MultipartSourceV2Operation::max_wire_payload_bytes() {
            return Err(DiskError::FileCorrupt);
        }
        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_with_timeout_for_op(
            "recover_multipart_source",
            || async {
                let mut client = self.get_bulk_client().await?;
                let mut request = Request::new(RecoverMultipartSourceRpcRequest {
                    disk: self.endpoint.to_string(),
                    path: source.path.clone(),
                    protocol_version: u32::from(source.protocol_version),
                    operation: payload.into(),
                });
                let body = rustfs_protos::canonical_recover_multipart_source_request_body(request.get_ref())
                    .map_err(|_| Error::other("multipart source recovery request length cannot be represented"))?;
                crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &body).map_err(Error::other)?;
                match client.recover_multipart_source(request).await {
                    Ok(response) => decode_multipart_source_v2_recovery_response(&source, response.into_inner()),
                    // Old v1 peers reject `protocol_version = 2` with `Code::Unimplemented`
                    // before decoding or mutating local source state.
                    Err(status) if status.code() == Code::Unimplemented => Ok(None),
                    Err(status) => Err(status.into()),
                }
            },
            get_max_timeout_duration(),
        )
        .await
    }
}

#[async_trait::async_trait]
impl DiskAPI for RemoteDisk {
    async fn list_multipart_index_roots(
        &self,
        bucket: &str,
        marker: Option<&str>,
    ) -> Result<crate::disk::multipart_index::MultipartIndexPage> {
        use crate::disk::multipart_index::{MULTIPART_INDEX_RPC_MAX_BYTES, MultipartIndexRpcReply, MultipartIndexRpcRequest};
        let expected_disk = self
            .id
            .lock()
            .await
            .filter(|id| !id.is_nil())
            .ok_or(DiskError::DiskNotFound)?;
        let query = MultipartIndexRpcRequest::new(bucket, marker);
        let endpoint = self.endpoint.to_string();
        let canonical = query.canonical_request(&endpoint)?;
        let opts = serde_json::to_string(&query)?;
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(DiskInfoRequest {
                    disk: endpoint.clone(),
                    opts: opts.clone(),
                });
                crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &canonical).map_err(Error::other)?;
                let response = client.disk_info(request).await?.into_inner();
                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }
                if response.disk_info.len() > MULTIPART_INDEX_RPC_MAX_BYTES {
                    return Err(DiskError::FileCorrupt);
                }
                // An old server ignores the additive query and returns ordinary DiskInfo.
                // It cannot satisfy the dedicated reply schema or the fresh challenge.
                let reply: MultipartIndexRpcReply =
                    serde_json::from_str(&response.disk_info).map_err(|_| DiskError::MethodNotAllowed)?;
                reply.validate(&query, expected_disk)?;
                crate::cluster::rpc::verify_tonic_rpc_response_proof(
                    &query.canonical_response(&endpoint, &reply.page)?,
                    &reply.proof,
                )
                .map_err(Error::other)?;
                Ok(reply.page)
            },
            get_drive_disk_info_timeout(),
        )
        .await
    }

    async fn supports_guarded_delete_versions(&self) -> Result<()> {
        let response = self.guarded_delete_versions_rpc("", Vec::new(), true, false).await?;
        if !response.errors.is_empty() || !response.item_errors.is_empty() {
            return Err(DiskError::FileCorrupt);
        }
        Ok(())
    }
    async fn delete_versions_guarded_recoverable(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        let count = versions.len();
        let bounded_prepare = opts.requires_bounded_delete_recovery;
        let payload = GuardedDeleteVersionsPayload {
            versions,
            opts,
            bounded_recovery_protocol: bounded_prepare.then_some(BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION),
        };
        if let Err(error) = payload.validate() {
            return vec![Some(error); count];
        }
        let encoded = match rmp_serde::to_vec_named(&payload) {
            Ok(encoded) => encoded,
            Err(error) => return vec![Some(error.into()); count],
        };
        match self
            .guarded_delete_versions_rpc(volume, encoded, false, bounded_prepare)
            .await
        {
            Ok(response) => {
                // New guarded peers must return typed errors, never lossy strings.
                if response.item_errors.len() != count {
                    return vec![Some(DiskError::FileCorrupt); count];
                }
                decode_delete_versions_errors(response, count)
            }
            Err(error) => vec![Some(error); count],
        }
    }
    #[tracing::instrument(level = "trace", skip_all)]
    fn to_string(&self) -> String {
        self.endpoint.to_string()
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn is_online(&self) -> bool {
        !self.is_faulty()
    }

    #[tracing::instrument(level = "trace", skip_all)]
    fn is_local(&self) -> bool {
        false
    }
    #[tracing::instrument(level = "trace", skip_all)]
    fn host_name(&self) -> String {
        self.endpoint.host_port()
    }
    #[tracing::instrument(level = "trace", skip_all)]
    fn endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn close(&self) -> Result<()> {
        self.cancel_token.cancel();
        Ok(())
    }
    #[tracing::instrument(level = "trace", skip_all)]
    async fn get_disk_id(&self) -> Result<Option<Uuid>> {
        Ok(*self.id.lock().await)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn set_disk_id(&self, id: Option<Uuid>) -> Result<()> {
        let mut lock = self.id.lock().await;
        *lock = id;

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    fn path(&self) -> PathBuf {
        PathBuf::from(self.endpoint.get_file_path())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    fn get_disk_location(&self) -> DiskLocation {
        DiskLocation {
            pool_idx: {
                if self.endpoint.pool_idx < 0 {
                    None
                } else {
                    Some(self.endpoint.pool_idx as usize)
                }
            },
            set_idx: {
                if self.endpoint.set_idx < 0 {
                    None
                } else {
                    Some(self.endpoint.set_idx as usize)
                }
            },
            disk_idx: {
                if self.endpoint.disk_idx < 0 {
                    None
                } else {
                    Some(self.endpoint.disk_idx as usize)
                }
            },
        }
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn make_volume(&self, volume: &str) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            op = "make_volume",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(MakeVolumeRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                });
                let canonical_body = rustfs_protos::canonical_make_volume_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "make_volume")?;

                let response = client.make_volume(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn make_volumes(&self, volumes: Vec<&str>) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume_count = volumes.len(),
            op = "make_volumes",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(MakeVolumesRequest {
                    disk: self.endpoint.to_string(),
                    volumes: volumes.iter().map(|s| (*s).to_string()).collect(),
                });
                let canonical_body = rustfs_protos::canonical_make_volumes_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "make_volumes")?;

                let response = client.make_volumes(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn list_volumes(&self) -> Result<Vec<VolumeInfo>> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            op = "list_volumes",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let request = Request::new(ListVolumesRequest {
                    disk: self.endpoint.to_string(),
                });

                let response = client.list_volumes(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                let infos = decode_volume_infos(response.volume_infos)?;

                Ok(infos)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn stat_volume(&self, volume: &str) -> Result<VolumeInfo> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            op = "stat_volume",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout_for_op(
            "stat_volume",
            || async {
                let mut client = self.get_client().await?;
                let request = Request::new(StatVolumeRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                });

                let response = client.stat_volume(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                let volume_info = serde_json::from_str::<VolumeInfo>(&response.volume_info)?;

                Ok(volume_info)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_volume(&self, volume: &str, force_delete: bool) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            op = "delete_volume",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(DeleteVolumeRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    force: force_delete,
                });
                let canonical_body = rustfs_protos::canonical_delete_volume_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "delete_volume")?;

                let response = client.delete_volume(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_version(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "delete_version",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                // `_bin` support for DeleteVersion is new (grpc-optimization P2); always dual-write
                // JSON + msgpack until its fallback counter has read zero across a release window.
                let file_info_bin = encode_file_info_msgpack(&fi)?;
                let opts_bin = encode_delete_options_msgpack(&opts)?;
                let conditional_marker = opts.expected_delete_marker.is_some();
                let pool_meta_undo = rustfs_utils::http::metadata_compat::contains_key_str(
                    &fi.metadata,
                    crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX,
                );
                if pool_meta_undo
                    && (volume != crate::disk::RUSTFS_META_BUCKET
                        || path != "pool.bin"
                        || !opts.undo_write
                        || opts.undo_delete
                        || force_del_marker
                        || conditional_marker)
                {
                    return Err(DiskError::UnsupportedDisk);
                }
                // Older servers reject all incarnation-bound undo operations.
                // Sending a guarded repair over legacy DeleteVersion would lose its CAS.
                if opts.expected_overwrite.is_some() && crate::store::bucket_heal_scope(volume).is_none() {
                    return Err(DiskError::UnsupportedDisk);
                }
                let original_overwrite_undo = opts.original_overwrite.is_some();
                let requires_rollback_proof = original_overwrite_undo || opts.expected_overwrite.is_some();
                let file_info = serde_json::to_string(&fi)?;
                let opts = serde_json::to_string(&opts)?;

                let mut client = self.get_client().await?;
                let mut request = Request::new(DeleteVersionRequest {
                    bucket_incarnation_id: crate::store::bucket_heal_scope(volume)
                        .map(|scope| scope.incarnation.as_bytes().to_vec().into())
                        .unwrap_or_default(),
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    file_info,
                    force_del_marker,
                    opts,
                    file_info_bin: file_info_bin.into(),
                    opts_bin: opts_bin.into(),
                });
                let sha256 = crate::cluster::rpc::hash_canonical_body(|sink| {
                    rustfs_protos::write_canonical_delete_version_request_body(request.get_ref(), sink)
                });
                let incarnation_bound = !request.get_ref().bucket_incarnation_id.is_empty();
                if incarnation_bound || pool_meta_undo || requires_rollback_proof {
                    let sha256 = sha256.map_err(|_| Error::other("delete-version body length cannot be represented"))?;
                    crate::cluster::rpc::set_tonic_canonical_body_sha256(&mut request, sha256).map_err(Error::other)?;
                } else {
                    attach_mutation_body_sha256(&mut request, sha256, "delete_version request length cannot be represented")?;
                }

                // The marker-specific method rejects older peers; its body digest
                // also binds any incarnation, so neither precondition can be lost.
                let response = if pool_meta_undo {
                    client.undo_pool_meta_write(request).await.map_err(|status| {
                        if status.code() == Code::Unimplemented {
                            DiskError::UnsupportedDisk
                        } else {
                            status.into()
                        }
                    })?
                } else if original_overwrite_undo {
                    // Older targets do not check the failed writer's generation.
                    // Never retry this operation through generic DeleteVersion.
                    client.undo_failed_overwrite(request).await.map_err(|status| {
                        if status.code() == Code::Unimplemented {
                            DiskError::UnsupportedDisk
                        } else {
                            status.into()
                        }
                    })?
                } else if conditional_marker {
                    client.delete_retired_marker(request).await?
                } else if incarnation_bound {
                    client.delete_version_at_incarnation(request).await?
                } else {
                    client.delete_version(request).await?
                }
                .into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                // let raw_file_info = serde_json::from_str::<RawFileInfo>(&response.raw_file_info)?;

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_versions(&self, volume: &str, versions: Vec<FileInfoVersions>, opts: DeleteOptions) -> Vec<Option<Error>> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            version_count = versions.len(),
            op = "delete_versions",
            state = "started",
            "Remote disk RPC started"
        );

        if self.health.is_faulty() {
            return vec![Some(DiskError::FaultyDisk); versions.len()];
        }

        let request = match encode_delete_versions_request(self.endpoint.to_string(), volume, &versions, &opts) {
            Ok(request) => request,
            Err(err) => return vec![Some(Error::other(err.to_string())); versions.len()],
        };
        let mut client = match self.get_client().await {
            Ok(client) => client,
            Err(err) => {
                let mut errors = Vec::with_capacity(versions.len());
                for _ in 0..versions.len() {
                    errors.push(Some(Error::other(err.to_string())));
                }
                return errors;
            }
        };

        let mut request = Request::new(request);
        let canonical_body = rustfs_protos::canonical_delete_versions_request_body(request.get_ref());
        if let Err(err) = attach_mutation_body_digest(&mut request, canonical_body, "delete_versions") {
            let mut errors = Vec::with_capacity(versions.len());
            for _ in 0..versions.len() {
                errors.push(Some(err.clone()));
            }
            return errors;
        }

        let result = self
            .execute_with_timeout(
                || async {
                    client
                        .delete_versions(request)
                        .await
                        .map_err(|err| Error::other(format!("delete_versions failed: {err}")))
                },
                get_max_timeout_duration(),
            )
            .await;

        let response = match result {
            Ok(response) => response,
            Err(err) => {
                let mut errors = Vec::with_capacity(versions.len());
                for _ in 0..versions.len() {
                    errors.push(Some(err.clone()));
                }
                return errors;
            }
        };

        let response = response.into_inner();
        if !response.success {
            let mut errors = Vec::with_capacity(versions.len());
            for _ in 0..versions.len() {
                errors.push(Some(Error::other(response.error.clone().map(|e| e.error_info).unwrap_or_default())));
            }
            return errors;
        }
        decode_delete_versions_errors(response, versions.len())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_paths(&self, volume: &str, paths: &[String]) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path_count = paths.len(),
            op = "delete_paths",
            state = "started",
            "Remote disk RPC started"
        );
        let paths = paths.to_owned();

        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(DeletePathsRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    paths: paths.clone(),
                });
                let canonical_body = rustfs_protos::canonical_delete_paths_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "delete_paths")?;

                let response = client.delete_paths(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn acquire_snapshot_lease(&self, volume: &str, path: &str) -> Result<SnapshotLeaseToken> {
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(SnapshotLeaseRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    ttl_ms: u64::try_from(REMOTE_SNAPSHOT_LEASE_TTL.as_millis())
                        .map_err(|_| Error::other("snapshot lease TTL cannot be represented"))?,
                });
                let canonical_body = rustfs_protos::canonical_snapshot_lease_request_body(request.get_ref());
                let quota_fence = volume == crate::disk::RUSTFS_META_BUCKET && crate::disk::is_quota_mutation_fence_path(path);
                let response = if quota_fence {
                    attach_quota_mutation_body_digest(&mut request, canonical_body)?;
                    client.acquire_quota_mutation_fence(request).await?
                } else {
                    attach_mutation_body_digest(&mut request, canonical_body, "acquire_snapshot_lease")?;
                    client.acquire_snapshot_lease(request).await?
                }
                .into_inner();
                snapshot_lease_token_from_response(response)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn renew_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> Result<SnapshotLeaseToken> {
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(SnapshotLeaseRenewRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    token: token.as_bytes().to_vec().into(),
                    ttl_ms: u64::try_from(REMOTE_SNAPSHOT_LEASE_TTL.as_millis())
                        .map_err(|_| Error::other("snapshot lease TTL cannot be represented"))?,
                });
                let canonical_body = rustfs_protos::canonical_snapshot_lease_renew_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "renew_snapshot_lease")?;
                let response = client.renew_snapshot_lease(request).await?.into_inner();
                snapshot_lease_token_from_response(response)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn release_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> Result<()> {
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(SnapshotLeaseReleaseRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    token: token.as_bytes().to_vec().into(),
                });
                let canonical_body = rustfs_protos::canonical_snapshot_lease_release_request_body(request.get_ref());
                let quota_fence = volume == crate::disk::RUSTFS_META_BUCKET && crate::disk::is_quota_mutation_fence_path(path);
                let response = if quota_fence {
                    attach_quota_mutation_body_digest(&mut request, canonical_body)?;
                    client.release_quota_mutation_fence(request).await?
                } else {
                    attach_mutation_body_digest(&mut request, canonical_body, "release_snapshot_lease")?;
                    client.release_snapshot_lease(request).await?
                }
                .into_inner();
                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }
                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn write_metadata(&self, _org_volume: &str, volume: &str, path: &str, fi: FileInfo) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "write_metadata",
            state = "started",
            "Remote disk RPC started"
        );
        let file_info_bin = Bytes::from(encode_file_info_msgpack(&fi)?);

        self.execute_with_timeout_for_op(
            "write_metadata",
            move || async move {
                let disk = self.disk_ref().await;
                let (mut client, mut policy) = self.get_client_with_msgpack_policy(MsgpackPayload::Metadata).await?;
                let mut retried_dual_write = false;
                let response = loop {
                    let file_info = compat_json(&fi, &policy)?;
                    let mut request = Request::new(WriteMetadataRequest {
                        bucket_incarnation_id: crate::store::bucket_heal_scope(volume)
                            .map(|scope| scope.incarnation.as_bytes().to_vec().into())
                            .unwrap_or_default(),
                        disk: disk.clone(),
                        volume: volume.to_string(),
                        path: path.to_string(),
                        file_info,
                        file_info_bin: file_info_bin.clone(),
                    });
                    let sha256 = crate::cluster::rpc::hash_canonical_body(|sink| {
                        rustfs_protos::write_canonical_write_metadata_request_body(request.get_ref(), sink)
                    });
                    policy.guard_request(&mut request);
                    let result = if request.get_ref().bucket_incarnation_id.is_empty() {
                        attach_mutation_body_sha256(&mut request, sha256, "write_metadata request length cannot be represented")?;
                        client.write_metadata(request).await
                    } else {
                        let sha256 = sha256.map_err(|_| Error::other("write metadata request length cannot be represented"))?;
                        crate::cluster::rpc::set_tonic_canonical_body_sha256(&mut request, sha256).map_err(Error::other)?;
                        client.write_metadata_at_incarnation(request).await
                    };
                    match result {
                        Ok(response) => break response.into_inner(),
                        Err(_) if !retried_dual_write && policy.retry_dual_write_after_local_rejection() => {
                            retried_dual_write = true;
                        }
                        Err(status) => return Err(status.into()),
                    }
                };

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn read_metadata(&self, volume: &str, path: &str) -> Result<Bytes> {
        // Idempotent metadata read: eligible for the bounded transient-network retry so a single
        // reset-by-peer during the read-after-write window does not erode the metadata read
        // quorum (see issue #2761).
        self.execute_read_with_retry(
            "read_metadata",
            || async {
                let disk = self.disk_ref().await;
                let mut client = self.get_client().await?;
                let request = Request::new(ReadMetadataRequest {
                    volume: volume.to_string(),
                    path: path.to_string(),
                    disk,
                });

                let response = client.read_metadata(request).await?.into_inner();

                if !response.success {
                    return Err(self.rejected_peer_read(response.error));
                }

                Ok(response.data)
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn update_metadata(&self, volume: &str, path: &str, fi: FileInfo, opts: &UpdateMetadataOpts) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "update_metadata",
            state = "started",
            "Remote disk RPC started"
        );
        let file_info_bin = Bytes::from(encode_file_info_msgpack(&fi)?);
        let opts_bin = Bytes::from(encode_update_metadata_options_msgpack(opts)?);

        self.execute_with_timeout_for_op(
            "update_metadata",
            move || async move {
                let disk = self.disk_ref().await;
                let (mut client, mut policy) = self.get_client_with_msgpack_policy(MsgpackPayload::Metadata).await?;
                let mut retried_dual_write = false;
                let response = loop {
                    let file_info = compat_json(&fi, &policy)?;
                    let opts_str = compat_json(opts, &policy)?;
                    let mut request = Request::new(UpdateMetadataRequest {
                        disk: disk.clone(),
                        volume: volume.to_string(),
                        path: path.to_string(),
                        file_info,
                        opts: opts_str,
                        file_info_bin: file_info_bin.clone(),
                        opts_bin: opts_bin.clone(),
                    });
                    let sha256 = crate::cluster::rpc::hash_canonical_body(|sink| {
                        rustfs_protos::write_canonical_update_metadata_request_body(request.get_ref(), sink)
                    });
                    policy.guard_request(&mut request);
                    attach_mutation_body_sha256(&mut request, sha256, "update_metadata request length cannot be represented")?;
                    match client.update_metadata(request).await {
                        Ok(response) => break response.into_inner(),
                        Err(_) if !retried_dual_write && policy.retry_dual_write_after_local_rejection() => {
                            retried_dual_write = true;
                        }
                        Err(status) => return Err(status.into()),
                    }
                };

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_version(
        &self,
        _org_volume: &str,
        volume: &str,
        path: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> Result<FileInfo> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            version_id,
            op = "read_version",
            state = "started",
            "Remote disk RPC started"
        );
        let read_version_attribution_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let encode_started = read_version_stage_timer(read_version_attribution_enabled);
        let encoding = encode_read_version_options(opts)?;
        record_read_version_stage(INTERNODE_STAGE_READ_VERSION_REQUEST_ENCODE, encode_started);

        let timeout = get_drive_metadata_timeout();
        let stream = super::read_version_stream::GET_MODE
            .try_with(|mode| *mode)
            .ok()
            .filter(|_| !current_rpc_background_request())
            .map(|mode| {
                let budget = if timeout.is_zero() {
                    rustfs_protos::READ_STREAM_LIFETIME
                } else {
                    timeout.min(rustfs_protos::READ_STREAM_LIFETIME)
                };
                (mode, tokio::time::Instant::now() + budget)
            });

        // Idempotent version read: eligible for the bounded transient-network retry so a single
        // reset-by-peer during the read-after-write window does not erode the metadata read
        // quorum (see issue #2761). The request payload is rebuilt (cloned) per attempt so the
        // operation closure stays re-invocable (`Fn`).
        self.execute_read_with_retry(
            "read_version",
            || async {
                let mut uuid_buffer = Uuid::encode_buffer();
                let disk = self.disk_ref_with_buffer(&mut uuid_buffer).await;
                let streamed = if let Some((mode, deadline)) = stream {
                    if let Some(err) = self.offline_bypass_error() {
                        return Err(err);
                    }
                    let request = ReadVersionRequest {
                        disk: disk.as_ref().to_owned(),
                        volume: volume.to_owned(),
                        path: path.to_owned(),
                        version_id: version_id.to_owned(),
                        opts: String::new(),
                        opts_bin: encoding.msgpack.clone(),
                    };
                    let started = read_version_stage_timer(read_version_attribution_enabled);
                    let result = self.peer_health.reads.read(&self.addr, mode, request, deadline).await;
                    record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RPC_ROUNDTRIP, started);
                    result?
                } else {
                    None
                };
                let response = if let Some(response) = streamed {
                    response
                } else {
                    let (mut client, mut policy) = self.get_client_with_msgpack_policy(MsgpackPayload::Metadata).await?;
                    let mut retried_dual_write = false;
                    loop {
                        let opts_str = if policy.omit_eligible_json() {
                            String::new()
                        } else {
                            encoding.json.clone()
                        };
                        let request_payload_bytes = read_version_attribution_enabled.then(|| {
                            disk.len()
                                .saturating_add(volume.len())
                                .saturating_add(path.len())
                                .saturating_add(version_id.len())
                                .saturating_add(opts_str.len())
                                .saturating_add(encoding.msgpack.len())
                        });
                        let mut request = Request::new(ReadVersionRequest {
                            disk: disk.as_ref().to_owned(),
                            volume: volume.to_string(),
                            path: path.to_string(),
                            version_id: version_id.to_string(),
                            opts: opts_str,
                            opts_bin: encoding.msgpack.clone(),
                        });
                        policy.guard_request(&mut request);
                        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_request(opts);
                        if let Some(request_payload_bytes) = request_payload_bytes {
                            crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_sent_bytes(
                                request_payload_bytes,
                            );
                        }
                        let rpc_started = read_version_stage_timer(read_version_attribution_enabled);
                        match client.read_version(request).await {
                            Ok(response) => {
                                record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RPC_ROUNDTRIP, rpc_started);
                                break response.into_inner();
                            }
                            Err(_) if !retried_dual_write && policy.retry_dual_write_after_local_rejection() => {
                                record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RPC_ROUNDTRIP, rpc_started);
                                retried_dual_write = true;
                            }
                            Err(err) => {
                                record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RPC_ROUNDTRIP, rpc_started);
                                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_error(
                                    crate::cluster::rpc::runtime_sources::ReadVersionErrorStage::RpcStatus,
                                );
                                return Err(err.into());
                            }
                        }
                    }
                };

                if !response.success {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_error(
                        crate::cluster::rpc::runtime_sources::ReadVersionErrorStage::RemoteResponse,
                    );
                    return Err(self.rejected_peer_read(response.error));
                }

                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_recv_bytes(
                    response.file_info.len().saturating_add(response.file_info_bin.len()),
                );
                let decode_started = read_version_stage_timer(read_version_attribution_enabled);
                let file_info = match decode_read_version_file_info(volume, path, &response.file_info_bin, &response.file_info) {
                    Ok(file_info) => {
                        record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RESPONSE_DECODE, decode_started);
                        file_info
                    }
                    Err(err) => {
                        record_read_version_stage(INTERNODE_STAGE_READ_VERSION_RESPONSE_DECODE, decode_started);
                        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_error(
                            crate::cluster::rpc::runtime_sources::ReadVersionErrorStage::ResponseDecode,
                        );
                        return Err(err);
                    }
                };

                Ok(file_info)
            },
            timeout,
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn batch_read_version(&self, req: BatchReadVersionReq) -> Result<Vec<BatchReadVersionResp>> {
        self.batch_read_version_with_mode(req, batch_metadata_rpc_mode()).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_xl(&self, volume: &str, path: &str, read_data: bool) -> Result<RawFileInfo> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            read_data,
            op = "read_xl",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let disk = self.disk_ref().await;
                let mut client = self.get_client().await?;
                let request = Request::new(ReadXlRequest {
                    disk,
                    volume: volume.to_string(),
                    path: path.to_string(),
                    read_data,
                });

                let response = client.read_xl(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                let raw_file_info =
                    decode_msgpack_or_json::<RawFileInfo>(&response.raw_file_info_bin, &response.raw_file_info, "RawFileInfo")?;

                Ok(raw_file_info)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_data(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        self.rename_data_borrowed(src_volume, src_path, &fi, dst_volume, dst_path)
            .await
    }

    async fn rename_data_with_pool_meta_cas(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        if !rustfs_utils::http::metadata_compat::contains_key_str(&fi.metadata, crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX)
        {
            return Err(DiskError::UnsupportedDisk);
        }
        self.rename_data_borrowed(src_volume, src_path, &fi, dst_volume, dst_path)
            .await
    }

    async fn undo_pool_meta_write(&self, volume: &str, path: &str, fi: FileInfo, opts: DeleteOptions) -> Result<()> {
        if !rustfs_utils::http::metadata_compat::contains_key_str(&fi.metadata, crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX)
        {
            return Err(DiskError::UnsupportedDisk);
        }
        self.delete_version(volume, path, fi, false, opts).await
    }

    async fn pool_meta_native_recovery(
        &self,
        operation: PoolMetaNativeRecoveryRequest,
    ) -> Result<PoolMetaNativeRecoveryResponse> {
        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_with_timeout_for_op(
            "pool_meta_native_recovery",
            || async {
                let payload = rmp_serde::to_vec_named(&operation).map_err(Error::other)?;
                if payload.len() > rustfs_protos::POOL_META_NATIVE_RECOVERY_MAX_PAYLOAD_BYTES {
                    return Err(DiskError::FileCorrupt);
                }
                let mut client = self.get_bulk_client().await?;
                let mut request = Request::new(PoolMetaNativeRecoveryRpcRequest {
                    disk: self.endpoint.to_string(),
                    payload: payload.into(),
                });
                let body = rustfs_protos::canonical_pool_meta_native_recovery_request_body(request.get_ref())
                    .map_err(|_| Error::other("pool metadata recovery body length cannot be represented"))?;
                crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &body).map_err(Error::other)?;
                let response = client
                    .pool_meta_native_recovery(request)
                    .await
                    .map_err(|status| {
                        if status.code() == Code::Unimplemented {
                            DiskError::UnsupportedDisk
                        } else {
                            status.into()
                        }
                    })?
                    .into_inner();
                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }
                rustfs_protos::decode_pool_meta_native_recovery_payload(&response.payload).map_err(Error::other)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn recover_multipart_source(&self, mut source: MultipartSourceRequest) -> Result<MultipartSourceResponse> {
        source.prepare_wire()?;
        let payload = rmp_serde::to_vec_named(&source.operation).map_err(Error::other)?;
        if payload.len() > MultipartSourceOperation::max_wire_payload_bytes() {
            return Err(DiskError::FileCorrupt);
        }
        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_with_timeout_for_op(
            "recover_multipart_source",
            || async {
                let mut client = self.get_bulk_client().await?;
                let mut request = Request::new(RecoverMultipartSourceRpcRequest {
                    disk: self.endpoint.to_string(),
                    path: source.path.clone(),
                    protocol_version: u32::from(source.protocol_version),
                    operation: payload.into(),
                });
                let body = rustfs_protos::canonical_recover_multipart_source_request_body(request.get_ref())
                    .map_err(|_| Error::other("multipart source recovery request length cannot be represented"))?;
                crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &body).map_err(Error::other)?;
                let response = client
                    .recover_multipart_source(request)
                    .await
                    .map_err(|status| {
                        if status.code() == Code::Unimplemented {
                            DiskError::UnsupportedDisk
                        } else {
                            status.into()
                        }
                    })?
                    .into_inner();
                decode_multipart_source_recovery_response(&source, response)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn recover_multipart_source_v2(&self, source: MultipartSourceV2Request) -> Result<MultipartSourceV2Response> {
        self.recover_multipart_source_v2_negotiated(source)
            .await?
            .ok_or(DiskError::UnsupportedDisk)
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn list_dir(&self, _origvolume: &str, volume: &str, dir_path: &str, count: i32) -> Result<Vec<String>> {
        trace!(volume, dir_path, "Remote disk list_dir RPC started");

        self.execute_with_timeout(
            || async {
                let disk = self.disk_ref().await;

                let mut client = self.get_client().await?;
                let request = Request::new(ListDirRequest {
                    disk,
                    volume: volume.to_string(),
                    dir_path: dir_path.to_string(),
                    count,
                });

                let response = client.list_dir(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(response.volumes)
            },
            get_drive_list_dir_timeout(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn walk_dir<W: AsyncWrite + Unpin + Send>(&self, opts: WalkDirOptions, wr: &mut W) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            bucket = %opts.bucket,
            base_dir = %opts.base_dir,
            op = "walk_dir",
            state = "started",
            "Remote disk RPC started"
        );

        let mut observation = RemoteWalkGuard::start();
        let disk = self.disk_ref().await;
        let body = match serde_json::to_vec(&opts) {
            Ok(body) => body,
            Err(err) => {
                observation.finish_error(RemoteWalkFailureReason::Encoding);
                return Err(err.into());
            }
        };
        let stall_timeout = opts.stall_timeout_duration().unwrap_or_else(get_drive_walkdir_stall_timeout);
        let bucket = opts.bucket.clone();
        let base_dir = opts.base_dir.clone();
        let disk_for_log = disk.clone();
        let timeout_duration = if opts.skip_total_timeout {
            Duration::ZERO
        } else {
            opts.timeout_duration().unwrap_or_else(get_drive_walkdir_timeout)
        };

        let mut failure_reason = None;
        let result = self
            .execute_with_timeout_for_op_and_health_action(
                "walk_dir",
                || async {
                    let mut last_err = None;

                    for attempt in 1..=2 {
                        let mut reader = match self
                            .data_transport
                            .open_walk_dir(WalkDirStreamRequest {
                                endpoint: self.endpoint.grid_host(),
                                disk: disk.clone(),
                                body: body.clone(),
                                stall_timeout: Some(stall_timeout),
                            })
                            .await
                        {
                            Ok(reader) => reader,
                            Err(err) => {
                                if attempt == 1 && Self::is_retryable_walk_dir_error(&err) {
                                    record_host_slow_read(&self.addr);
                                    debug!(
                                        endpoint = %self.endpoint,
                                        addr = %self.addr,
                                        disk = %disk_for_log,
                                        bucket = %bucket,
                                        base_dir = %base_dir,
                                        attempt,
                                        stall_timeout_ms = stall_timeout.as_millis(),
                                        error = %err,
                                        "remote walk_dir returned retryable transport error; retrying"
                                    );
                                    last_err = Some(err);
                                    continue;
                                }

                                failure_reason = Some(RemoteWalkFailureReason::Open);
                                return Err(err);
                            }
                        };

                        match copy_stream_with_buffer(&mut reader, wr, DEFAULT_READ_BUFFER_SIZE, &mut observation).await {
                            Ok(_) => return Ok(()),
                            Err(error) => {
                                failure_reason = Some(error.reason);
                                return Err(error.into_disk_error());
                            }
                        }
                    }

                    Err(last_err.unwrap_or_else(|| DiskError::other("walk_dir retry exhausted without captured error")))
                },
                timeout_duration,
                FailureHealthAction::IgnoreFailure,
            )
            .await;
        match &result {
            Ok(()) => observation.finish(true),
            Err(error) => observation.finish_error(failure_reason.unwrap_or(match error {
                DiskError::Timeout => RemoteWalkFailureReason::OperationTimeout,
                DiskError::FaultyDisk => RemoteWalkFailureReason::FaultyAdmission,
                _ => RemoteWalkFailureReason::Other,
            })),
        }
        result
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file(&self, volume: &str, path: &str) -> Result<FileReader> {
        self.read_file_stream(volume, path, 0, 0).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<FileReader> {
        self.open_file_range(self.data_transport.clone(), volume, path, offset, length)
            .await
    }

    async fn read_file_stream_chunks(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
    ) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        let disk = self.disk_ref().await;
        let timeouts = remote_read_timeouts(get_object_disk_read_timeout());
        let request = ReadStreamRequest {
            endpoint: self.endpoint.grid_host(),
            disk,
            volume: volume.to_string(),
            path: path.to_string(),
            offset,
            length,
            stall_timeout: timeouts.body_stall,
        };
        #[cfg(feature = "internode-transport")]
        if self.external_streams {
            let reader = self.data_transport.open_read_chunks(request).await?;
            self.record_peer_reply();
            return Ok(reader);
        }
        let open_started = time::Instant::now();
        let reader = match self.open_read_chunks_with_retry(request.clone()).await {
            Ok(reader) => {
                self.record_peer_reply();
                observe_host_read_latency(&self.addr, open_started.elapsed());
                reader
            }
            Err(err) => {
                if matches!(err, DiskError::Timeout)
                    || Self::is_retryable_open_read_error(&err)
                    || is_network_like_disk_error(&err)
                {
                    record_host_slow_read(&self.addr);
                }
                return Err(err);
            }
        };
        Ok(reader.map(|reader| {
            Box::new(RetryingRemoteChunkReader::new_with_timeouts(
                reader,
                Arc::clone(&self.data_transport),
                request,
                timeouts.initial_read,
                timeouts.recovery,
            )) as rustfs_rio::ChunkReaderBox
        }))
    }

    /// Buffered read for remote disks.
    /// The transport stream is collected into owned Bytes for caller sharing.
    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_file_mmap_copy(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<Bytes> {
        // For remote disks, use the regular reader and read into Bytes
        let reader = self.read_file_stream(volume, path, offset, length).await?;

        use tokio::io::AsyncReadExt;
        let mut reader = reader;

        // Read all data into Bytes (single allocation)
        let mut buffer = Vec::with_capacity(length);
        reader.read_to_end(&mut buffer).await?;

        Ok(Bytes::from(buffer))
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn append_file(&self, volume: &str, path: &str) -> Result<FileWriter> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "append_file",
            state = "started",
            "Remote disk RPC started"
        );

        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        if self.peer_health.is_degraded() {
            return Err(DiskError::Timeout);
        }
        let disk = self.disk_ref().await;
        self.open_write_with_retry(WriteStreamRequest {
            endpoint: self.endpoint.grid_host(),
            disk,
            volume: volume.to_string(),
            path: path.to_string(),
            append: true,
            size: 0,
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn create_file(&self, _origvolume: &str, volume: &str, path: &str, file_size: i64) -> Result<FileWriter> {
        // warn!(
        //     "disk remote create_file {}/{}/{} file_size={}",
        //     self.endpoint.to_string(),
        //     volume,
        //     path,
        //     file_size
        // );

        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        if self.peer_health.is_degraded() {
            return Err(DiskError::Timeout);
        }
        let disk = self.disk_ref().await;
        self.open_write_with_retry(WriteStreamRequest {
            endpoint: self.endpoint.grid_host(),
            disk,
            volume: volume.to_string(),
            path: path.to_string(),
            append: false,
            size: file_size,
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_file(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            src_volume,
            src_path,
            dst_volume,
            dst_path,
            op = "rename_file",
            state = "started",
            "Remote disk RPC started"
        );

        self.rename_file_with_durability(src_volume, src_path, dst_volume, dst_path, false)
            .await
    }

    async fn rename_file_durable(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        self.rename_file_with_durability(src_volume, src_path, dst_volume, dst_path, true)
            .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn rename_part(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str, meta: Bytes) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            src_volume,
            src_path,
            dst_volume,
            dst_path,
            op = "rename_part",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout_for_op(
            "rename_part",
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(RenamePartRequest {
                    disk: self.endpoint.to_string(),
                    src_volume: src_volume.to_string(),
                    src_path: src_path.to_string(),
                    dst_volume: dst_volume.to_string(),
                    dst_path: dst_path.to_string(),
                    meta,
                });
                let canonical_body = rustfs_protos::canonical_rename_part_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "rename_part")?;

                let response = client.rename_part(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn prepare_part_transaction(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: Bytes,
    ) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            src_volume,
            src_path,
            dst_volume,
            dst_path,
            op = "prepare_part_transaction",
            state = "started",
            "Remote disk RPC started"
        );
        self.execute_with_timeout_for_op(
            "prepare_part_transaction",
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(PreparePartTransactionRequest {
                    disk: self.endpoint.to_string(),
                    src_volume: src_volume.to_string(),
                    src_path: src_path.to_string(),
                    dst_volume: dst_volume.to_string(),
                    dst_path: dst_path.to_string(),
                    meta,
                });
                let canonical_body = rustfs_protos::canonical_prepare_part_transaction_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "prepare_part_transaction")?;

                let response = client.prepare_part_transaction(request).await?.into_inner();
                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }
                Ok(())
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete_version_recoverable(
        &self,
        volume: &str,
        object: &str,
        file_info: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> Result<()> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::ApplyVersion {
                    object: object.to_owned(),
                    file_info: Box::new(file_info),
                    force_del_marker,
                    opts,
                },
            )
            .await?
        {
            DeleteRecoveryRpcReply::AppliedVersion => Ok(()),
            _ => Err(Error::other("unexpected recoverable delete reply")),
        }
    }

    async fn delete_versions_recoverable(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        let expected_len = versions.len();
        let started = Instant::now();
        let result = match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::ApplyVersions { versions, opts })
            .await
        {
            Ok(DeleteRecoveryRpcReply::AppliedVersions(codes)) => decode_delete_recovery_batch_errors(codes, expected_len),
            Ok(_) => Err(Error::other("unexpected recoverable batch delete reply")),
            Err(error) => Err(error),
        };
        log_delete_recovery_batch_result(&self.endpoint, expected_len, started, &result);
        match result {
            Ok(errors) => errors,
            Err(error) => vec![Some(error); expected_len],
        }
    }

    async fn has_delete_transaction_evidence(&self, volume: &str, object: &str) -> Result<bool> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::Exists {
                    object: object.to_owned(),
                },
            )
            .await?
        {
            DeleteRecoveryRpcReply::Evidence { present } => Ok(present),
            _ => Err(Error::other("unexpected delete recovery existence reply")),
        }
    }

    async fn discover_delete_transactions_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> Result<crate::disk::BoundedDeleteRecoveryDiscovery> {
        // Older peers reject this variant. Do not retry through the unbounded protocol;
        // they are reported as unsupported participants (rolling-upgrade contract).
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::DiscoverBounded {
                    object: object.to_owned(),
                    max_entries,
                },
            )
            .await
        {
            Ok(DeleteRecoveryRpcReply::DiscoveredBounded(page)) => Ok(page),
            Ok(_) => Err(Error::FileCorrupt),
            Err(error)
                if matches!(error, Error::MethodNotAllowed | Error::UnsupportedDisk)
                    || matches!(&error, Error::Io(source) if crate::cluster::rpc::client::embedded_tonic_status(source)
                    .is_some_and(|status| matches!(status.code(), tonic::Code::Unimplemented | tonic::Code::InvalidArgument))) =>
            {
                // No paginated fallback through the unbounded protocol; the peer
                // is an unsupported participant until it is upgraded.
                Err(Error::UnsupportedDisk)
            }
            Err(error) => Err(error),
        }
    }
    async fn discover_delete_prefix_transactions(
        &self,
        volume: &str,
        prefix: &str,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<DeleteRecoveryPage> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::DiscoverPrefix {
                    prefix: prefix.to_owned(),
                    cursor,
                    limit,
                },
            )
            .await
        {
            Ok(DeleteRecoveryRpcReply::Discovered(page)) => {
                if page.transactions.len() > usize::try_from(limit).map_err(|_| Error::FileCorrupt)?
                    || page.transactions.iter().any(|id| {
                        id.transaction.is_nil()
                            || id.object.is_empty()
                            || !crate::disk::delete_recovery_key_matches_prefix(&id.object, prefix)
                    })
                {
                    return Err(Error::FileCorrupt);
                }
                Ok(page)
            }
            // Older peers reject the unknown operation before dispatch.
            Err(Error::Io(ref source))
                if crate::cluster::rpc::client::embedded_tonic_status(source).is_some_and(|status| {
                    status.code() == tonic::Code::InvalidArgument && status.message() == "invalid delete recovery operation"
                }) =>
            {
                Err(Error::MethodNotAllowed)
            }
            Ok(_) => Err(Error::FileCorrupt),
            Err(error) => Err(error),
        }
    }
    async fn discover_delete_transactions(
        &self,
        volume: &str,
        object: Option<&str>,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<DeleteRecoveryPage> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::Discover {
                    object: object.map(str::to_owned),
                    cursor,
                    limit,
                },
            )
            .await?
        {
            DeleteRecoveryRpcReply::Discovered(page) => {
                if object.is_some_and(|object| page.transactions.iter().any(|id| id.object != object)) {
                    return Err(Error::other("delete recovery discovery escaped requested object"));
                }
                if page.transactions.len() > usize::try_from(limit).map_err(|_| Error::other("invalid discovery limit"))?
                    || page
                        .transactions
                        .iter()
                        .any(|id| id.transaction.is_nil() || id.object.is_empty())
                {
                    return Err(Error::other("malformed delete discovery page"));
                }
                Ok(page)
            }
            _ => Err(Error::other("unexpected delete discovery reply")),
        }
    }
    async fn settle_delete_transaction_bounded(
        &self,
        volume: &str,
        request: crate::disk::BoundedDeleteRecoverySettlement,
        _namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<crate::disk::BoundedDeleteRecoverySettlementReply> {
        match self
            .recover_delete_transaction(volume, DeleteRecoveryRpcOperation::SettleBounded(request))
            .await
        {
            Ok(DeleteRecoveryRpcReply::SettledBounded(reply)) => Ok(reply),
            Ok(_) => Err(Error::FileCorrupt),
            Err(error)
                if matches!(error, Error::MethodNotAllowed | Error::UnsupportedDisk)
                    || matches!(&error, Error::Io(source) if crate::cluster::rpc::client::embedded_tonic_status(source)
                    .is_some_and(|status| matches!(status.code(), tonic::Code::Unimplemented | tonic::Code::InvalidArgument))) =>
            {
                // No paginated fallback through the unbounded protocol; the peer
                // is an unsupported participant until it is upgraded.
                Err(Error::UnsupportedDisk)
            }
            Err(error) => Err(error),
        }
    }
    async fn inspect_delete_transaction_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        max_entries: u32,
    ) -> Result<crate::disk::BoundedDeleteRecoveryInspection> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::InspectBounded {
                    object: object.to_owned(),
                    transaction,
                    max_entries,
                },
            )
            .await
        {
            Ok(DeleteRecoveryRpcReply::InspectedBounded(page)) => Ok(page),
            Ok(_) => Err(Error::FileCorrupt),
            Err(error)
                if matches!(error, Error::MethodNotAllowed | Error::UnsupportedDisk)
                    || matches!(&error, Error::Io(source) if crate::cluster::rpc::client::embedded_tonic_status(source)
                    .is_some_and(|status| matches!(status.code(), tonic::Code::Unimplemented | tonic::Code::InvalidArgument))) =>
            {
                // No paginated fallback through the unbounded protocol; the peer
                // is an unsupported participant until it is upgraded.
                Err(Error::UnsupportedDisk)
            }
            Err(error) => Err(error),
        }
    }
    async fn inspect_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
    ) -> Result<DeleteRecoveryInspection> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::Inspect {
                    object: object.to_owned(),
                    transaction,
                },
            )
            .await?
        {
            DeleteRecoveryRpcReply::Inspected(inspection) => {
                validate_delete_recovery_inspection(volume, object, transaction, &inspection)?;
                Ok(inspection)
            }
            _ => Err(Error::other("unexpected delete inspection reply")),
        }
    }
    async fn settle_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: Uuid,
        expected_fingerprint: DeleteRecoveryDigest,
        action: DeleteRecoveryAction,
    ) -> Result<DeleteRecoveryInspection> {
        match self
            .recover_delete_transaction(
                volume,
                DeleteRecoveryRpcOperation::Settle {
                    object: object.to_owned(),
                    transaction,
                    expected_fingerprint,
                    action,
                },
            )
            .await?
        {
            DeleteRecoveryRpcReply::Settled(inspection) => {
                validate_delete_recovery_inspection(volume, object, transaction, &inspection)?;
                Ok(inspection)
            }
            _ => Err(Error::other("unexpected delete settlement reply")),
        }
    }

    async fn settle_part_transaction(&self, volume: &str, path: &str, action: PartTransactionAction) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "settle_part_transaction",
            state = "started",
            "Remote disk RPC started"
        );
        self.execute_with_timeout_for_op(
            "settle_part_transaction",
            || async {
                let mut client = self.get_client().await?;
                let mut request = Request::new(SettlePartTransactionRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    rollback: action == PartTransactionAction::Rollback,
                });
                let canonical_body = rustfs_protos::canonical_settle_part_transaction_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "settle_part_transaction")?;

                let response = client.settle_part_transaction(request).await?.into_inner();
                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }
                Ok(())
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn delete(&self, volume: &str, path: &str, opt: DeleteOptions) -> Result<()> {
        self.delete_with_scanner_publication_lease(volume, path, opt, None).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn verify_file(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "verify_file",
            state = "started",
            "Remote disk RPC started"
        );

        self.verify_file_rpc(volume, path, fi, None).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_parts(&self, bucket: &str, paths: &[String]) -> Result<Vec<ObjectPartInfo>> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            bucket,
            path_count = paths.len(),
            op = "read_parts",
            state = "started",
            "Remote disk RPC started"
        );
        self.execute_with_timeout(
            || async {
                let mut client = self.get_client().await?;
                let request = Request::new(ReadPartsRequest {
                    disk: self.endpoint.to_string(),
                    bucket: bucket.to_string(),
                    paths: paths.to_vec(),
                });

                let response = client.read_parts(request).await?.into_inner();
                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                let read_parts_resp = rmp_serde::from_slice::<Vec<ObjectPartInfo>>(&response.object_part_infos)?;

                Ok(read_parts_resp)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn check_parts(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "check_parts",
            state = "started",
            "Remote disk RPC started"
        );

        self.execute_with_timeout(
            || async {
                let file_info = serde_json::to_string(&fi)?;
                let mut client = self.get_client().await?;
                let request = Request::new(CheckPartsRequest {
                    disk: self.endpoint.to_string(),
                    volume: volume.to_string(),
                    path: path.to_string(),
                    file_info,
                });

                let response = client.check_parts(request).await?.into_inner();

                if !response.success {
                    return Err(response.error.unwrap_or_default().into());
                }

                let check_parts_resp = serde_json::from_str::<CheckPartsResp>(&response.check_parts_resp)?;

                Ok(check_parts_resp)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_multiple(&self, req: ReadMultipleReq) -> Result<Vec<ReadMultipleResp>> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            bucket = %req.bucket,
            prefix = %req.prefix,
            op = "read_multiple",
            state = "started",
            "Remote disk RPC started"
        );

        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_with_timeout(
            || async {
                let read_multiple_req_bin = Bytes::from(encode_msgpack(&req)?);
                let disk = self.disk_ref().await;
                let (mut client, mut policy) = self.get_bulk_client_with_msgpack_policy().await?;
                let mut retried_dual_write = false;
                let response = loop {
                    let read_multiple_req = compat_json(&req, &policy)?;
                    let mut request = Request::new(ReadMultipleRequest {
                        disk: disk.clone(),
                        read_multiple_req,
                        read_multiple_req_bin: read_multiple_req_bin.clone(),
                    });
                    policy.guard_request(&mut request);
                    let result = measure_client_rpc(INTERNODE_OPERATION_GRPC_READ_MULTIPLE, client.read_multiple(request)).await;
                    match result {
                        Ok(response) => break response.into_inner(),
                        Err(_) if !retried_dual_write && policy.retry_dual_write_after_local_rejection() => {
                            retried_dual_write = true;
                        }
                        Err(status) => return Err(status.into()),
                    }
                };

                if !response.success {
                    return Err(self.rejected_peer_read(response.error));
                }

                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_multiple_recv_bytes(
                    read_multiple_response_payload_len(&response),
                );

                let read_multiple_resps = decode_read_multiple_response_items(response, &self.endpoint)?;

                Ok(read_multiple_resps)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn write_all(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            bytes = data.len(),
            op = "write_all",
            state = "started",
            "Remote disk RPC started"
        );

        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_with_timeout(
            || async {
                let data_len = data.len();
                let disk = self.disk_ref().await;
                let mut client = self.get_bulk_client().await.inspect_err(|_| {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_error();
                })?;
                let mut request = Request::new(WriteAllRequest {
                    disk,
                    volume: volume.to_string(),
                    path: path.to_string(),
                    data,
                });
                let canonical_body = rustfs_protos::canonical_write_all_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "write_all")?;

                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_request();
                let response = match measure_client_rpc(INTERNODE_OPERATION_GRPC_WRITE_ALL, client.write_all(request)).await {
                    Ok(response) => response.into_inner(),
                    Err(err) => {
                        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_error();
                        return Err(err.into());
                    }
                };

                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_sent_bytes(data_len);

                if !response.success {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_error();
                    return Err(response.error.unwrap_or_default().into());
                }

                Ok(())
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn write_format_control(&self, path: &str, data: Bytes) -> Result<()> {
        crate::disk::validate_format_control_path(path)?;
        self.execute_with_timeout(
            || async {
                let data_len = data.len();
                let disk = self.disk_ref().await;
                let mut client = self.get_client().await.inspect_err(|_| {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_write_all_error();
                })?;
                let mut request = Request::new(WriteFormatControlRequest {
                    disk,
                    path: path.to_owned(),
                    data,
                });
                let canonical = rustfs_protos::canonical_write_format_control_request_body(request.get_ref())
                    .map_err(|_| DiskError::InvalidPath)?;
                crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, &canonical).map_err(Error::other)?;
                complete_format_control_write(data_len, client.write_format_control(request)).await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn compare_and_update_file(
        &self,
        volume: &str,
        path: &str,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> Result<ConditionalFileUpdate> {
        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_with_timeout(
            || async {
                let data_len = expected
                    .as_ref()
                    .map_or(0, Bytes::len)
                    .saturating_add(replacement.as_ref().map_or(0, Bytes::len));
                let disk = self.disk_ref().await;
                let mut client = self.get_bulk_client().await.inspect_err(|_| {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_compare_and_update_file_error();
                })?;
                let mut request = Request::new(CompareAndUpdateFileRequest {
                    disk,
                    volume: volume.to_string(),
                    path: path.to_string(),
                    expected,
                    replacement,
                });
                let canonical_body = rustfs_protos::canonical_compare_and_update_file_request_body(request.get_ref());
                attach_mutation_body_digest(&mut request, canonical_body, "compare_and_update_file")?;

                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_compare_and_update_file_request();
                let response = match client.compare_and_update_file(request).await {
                    Ok(response) => response.into_inner(),
                    Err(err) => {
                        crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_compare_and_update_file_error();
                        return Err(err.into());
                    }
                };

                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_compare_and_update_file_sent_bytes(data_len);

                if !response.success {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_compare_and_update_file_error();
                    return Err(response.error.unwrap_or_default().into());
                }

                conditional_file_update_from_wire(response.outcome).inspect_err(|_| {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_compare_and_update_file_error();
                })
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn read_all(&self, volume: &str, path: &str) -> Result<Bytes> {
        trace!(
            event = EVENT_REMOTE_DISK_RPC,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_DISK,
            endpoint = %self.endpoint,
            volume,
            path,
            op = "read_all",
            state = "started",
            "Remote disk RPC started"
        );

        // Idempotent full read: eligible for the bounded transient-network retry so a single
        // reset-by-peer during the read-after-write window does not erode the read quorum
        // (see issue #2761).
        let _bulk_body = self.acquire_bulk_body().await?;
        self.execute_read_with_retry(
            "read_all",
            || async {
                let disk = self.disk_ref().await;
                let mut client = self.get_bulk_client().await.inspect_err(|_| {
                    crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_all_error();
                })?;
                let response = read_all_reply(&mut client, disk, volume, path).await?;
                if !response.success {
                    return Err(self.rejected_peer_read(response.error));
                }
                Ok(response.data)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn disk_info(&self, opts: &DiskInfoOptions) -> Result<DiskInfo> {
        // disk_info is idempotent/read-only, so it is eligible for the P3-3 bounded retry.
        self.execute_read_with_retry(
            "disk_info",
            || async {
                let opts = serde_json::to_string(&opts)?;
                let mut client = self.get_client().await?;
                let request = Request::new(DiskInfoRequest {
                    disk: self.endpoint.to_string(),
                    opts,
                });

                let response = client.disk_info(request).await?.into_inner();

                if !response.success {
                    return Err(self.rejected_peer_read(response.error));
                }

                let disk_info = serde_json::from_str::<DiskInfo>(&response.disk_info)?;

                Ok(disk_info)
            },
            get_drive_disk_info_timeout(),
        )
        .await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    fn start_scan(&self) -> ScanGuard {
        self.scanning.fetch_add(1, Ordering::Relaxed);
        ScanGuard(Arc::clone(&self.scanning))
    }
}

#[cfg(test)]
pub(crate) use tests::{RenameBatchFallbackPeer, with_lost_staged_shard_peer, with_staged_part_peer};

#[cfg(test)]
mod tests {
    #[test]
    #[serial_test::serial]
    fn format_control_attempt_metrics_count_each_outcome_once() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use std::future::{Future, pending};
        use std::task::{Context, Poll, Waker};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let enabled = rustfs_io_metrics::metrics_enabled();
        rustfs_io_metrics::set_metrics_enabled(true);
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("metrics runtime");
            runtime.block_on(async {
                super::complete_format_control_write(7, async {
                    Ok(tonic::Response::new(super::WriteAllResponse {
                        success: true,
                        error: None,
                    }))
                })
                .await
                .expect("durable reply succeeds");
                let error = super::complete_format_control_write(9, async {
                    Ok(tonic::Response::new(super::WriteAllResponse {
                        success: false,
                        error: Some(super::DiskError::FileNotFound.into()),
                    }))
                })
                .await
                .expect_err("typed remote failure is measured as an error");
                assert!(matches!(error, super::DiskError::FileNotFound));
                let error = super::complete_format_control_write(11, async { Err(tonic::Status::unimplemented("old peer")) })
                    .await
                    .expect_err("unsupported transport fails closed");
                assert!(matches!(error, super::DiskError::MethodNotAllowed));
                let mut cancelled = Box::pin(super::complete_format_control_write(13, pending()));
                assert!(matches!(cancelled.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
                drop(cancelled);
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
                .expect("format-control metric")
                .3
        };
        for (name, expected) in [
            ("rustfs_system_network_internode_operation_requests_outgoing_total", 4),
            ("rustfs_system_network_internode_operation_sent_bytes_total", 16),
            ("rustfs_system_network_internode_operation_errors_total", 2),
        ] {
            assert!(matches!(value(name), DebugValue::Counter(count) if *count == expected), "{name}");
        }
        assert!(
            matches!(value("rustfs_system_network_internode_operation_duration_ms"), DebugValue::Histogram(samples) if samples.len() == 4)
        );
        let mut outcomes = std::collections::HashMap::new();
        for (key, _, _, sample) in &entries {
            if key.key().name() == "rustfs_system_network_internode_rpc_completions_total" {
                let outcome = key
                    .key()
                    .labels()
                    .find(|label| label.key() == "outcome")
                    .expect("outcome label");
                let DebugValue::Counter(count) = sample else {
                    panic!("completion counter");
                };
                outcomes.insert(outcome.value(), *count);
            }
            if key.key().name() == "rustfs_system_network_internode_rpc_active" {
                assert!(matches!(sample, DebugValue::Gauge(value) if value.into_inner() == 0.0));
            }
        }
        assert_eq!(
            outcomes,
            std::collections::HashMap::from([("success", 1), ("error", 2), ("cancelled", 1)])
        );
    }

    #[test]
    fn format_control_requires_explicit_durable_success_response() {
        use super::{DiskError, WriteAllResponse, format_control_write_response};
        format_control_write_response(WriteAllResponse {
            success: true,
            error: None,
        })
        .expect("explicit durable success");
        for response in [
            WriteAllResponse {
                success: false,
                error: None,
            },
            WriteAllResponse {
                success: true,
                error: Some(DiskError::FileNotFound.into()),
            },
            WriteAllResponse {
                success: false,
                error: Some(rustfs_protos::proto_gen::node_service::Error {
                    code: u32::MAX,
                    error_info: "unknown peer error".into(),
                }),
            },
        ] {
            assert!(matches!(format_control_write_response(response), Err(DiskError::FileCorrupt)));
        }
        assert!(matches!(
            format_control_write_response(WriteAllResponse {
                success: false,
                error: Some(DiskError::FileNotFound.into())
            }),
            Err(DiskError::FileNotFound)
        ));
    }

    use super::*;
    use crate::cluster::rpc::internode_data_transport::{InternodeDataTransportCapabilities, TcpHttpInternodeDataTransport};
    use crate::erasure::coding::{BitrotReader, Erasure, decode::ParallelReader};
    use crate::io_support::bitrot::ShardReader;
    use crate::runtime::sources as runtime_sources;
    use rustfs_protos::proto_gen::node_service::{DiskInfoResponse, ReadAllResponse};
    use serde_json::Value;
    use serial_test::serial;
    use std::convert::Infallible;
    use std::future::Future;
    use std::io::{self as std_io, Write};
    use std::pin::Pin;
    use std::sync::{Arc, Mutex, Mutex as StdMutex, Once, atomic::AtomicUsize};
    use std::task::{Context, Poll};
    use tokio::io::{ReadBuf, duplex};
    use tokio::net::TcpListener;
    use tonic::transport::{Endpoint as TonicEndpoint, Server};
    use tonic::{Response, Status};
    use tonic::{
        codegen::{Body as HttpBody, BoxFuture, StdError, http},
        server::NamedService,
    };
    use tracing::Level;
    use tracing_subscriber::{Registry, fmt::MakeWriter, layer::SubscriberExt};
    use uuid::Uuid;

    static INIT: Once = Once::new();

    fn multipart_source_claim_request() -> MultipartSourceRequest {
        use crate::disk::multipart_source::{
            MultipartRecoveryRound, MultipartSourcePhase, MultipartSourceSnapshot, SourceGeneration, SourceGeometry,
            SourceLineage,
        };
        let original_data_dir = Uuid::new_v4();
        let lineage = SourceLineage {
            bucket: "bucket".to_string(),
            object: "object".to_string(),
            path: "upload".to_string(),
            original_data_dir,
            original_version_id: None,
            created_unix_nanos: 1,
            original_identity: [1; 32],
            geometry: SourceGeometry {
                data_blocks: 2,
                parity_blocks: 2,
                block_size: 1024,
                distribution: vec![1, 2, 3, 4],
            },
        };
        let generation = SourceGeneration {
            epoch: 0,
            nonce: original_data_dir,
        };
        MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: lineage.path.clone(),
            operation: MultipartSourceOperation::Claim {
                expected: MultipartSourceSnapshot {
                    disk_id: Uuid::new_v4(),
                    physical_slot: 0,
                    lineage: lineage.clone(),
                    generation,
                    revision: 0,
                    phase: MultipartSourcePhase::Active,
                    state_sha256: [2; 32],
                    head_sha256: Some([3; 32]),
                    inventory_sha256: [4; 32],
                    capability_sha256: None,
                    publication: None,
                },
                round: MultipartRecoveryRound {
                    lineage,
                    from_generation: generation,
                    old_attempt: Uuid::new_v4(),
                    generation: SourceGeneration {
                        epoch: 1,
                        nonce: Uuid::new_v4(),
                    },
                    round: Uuid::new_v4(),
                },
            },
        }
    }

    proptest::proptest! {
        #[test]
        fn delete_residue_rpc_page_rejects_malformed_replies(
            limit in 1u32..=crate::disk::MAX_DELETE_RESIDUE_PAGE_SIZE,
            count in 0usize..=65,
            wrong_disk in proptest::bool::ANY,
            bad_cursor in proptest::bool::ANY,
            bad_transaction in proptest::bool::ANY,
            cut in 1usize..128,
        ) {
            let expected = Uuid::from_u128(1);
            let disk_id = if wrong_disk { Uuid::from_u128(2) } else { expected };
            let page = DeleteRecoveryPage {
                transactions: (0..count).map(|i| crate::disk::DeleteTransactionId {
                    object: format!("key/{i}"),
                    transaction: if bad_transaction { Uuid::nil() } else { Uuid::from_u128(3) },
                }).collect(),
                next: Some(DeleteRecoveryCursor { token: if bad_cursor { Uuid::nil() } else { Uuid::from_u128(4) } }),
            };
            let reply = DeleteRecoveryRpcReply::ListedResidueOnDisk { disk_id, page };
            let wire = rmp_serde::to_vec_named(&reply).expect("encode page");
            let partial = &wire[..wire.len().saturating_sub(cut)];
            proptest::prop_assert!(rustfs_protos::decode_delete_recovery_payload::<DeleteRecoveryRpcReply>(partial).is_err());
            let decoded = rustfs_protos::decode_delete_recovery_payload(&wire).expect("decode page");
            let valid = !wrong_disk && !bad_cursor && (!bad_transaction || count == 0) && count <= usize::try_from(limit).unwrap();
            proptest::prop_assert_eq!(validate_delete_residue_page(decoded, expected, limit).is_ok(), valid);
        }
    }

    #[tokio::test]
    async fn delete_residue_rpc_rejects_old_peer_without_unbound_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        let disk_id = Uuid::new_v4();
        assert!(matches!(
            remote
                .probe_delete_residue_group_disk(
                    "bucket",
                    crate::disk::BoundedDeleteRecoverySettlement {
                        object: "key".to_owned(),
                        transaction: Uuid::from_u128(1),
                        expected_fingerprint: [0; 32],
                        action: DeleteRecoveryAction::DiscardLegacyGroupOnDisk {
                            disk_id,
                            siblings: vec![(Uuid::from_u128(2), [0; 32])],
                        },
                        max_entries: 128,
                    }
                )
                .await,
            Err(DiskError::UnsupportedDisk)
        ));
        assert!(matches!(
            remote.probe_delete_residue_disk("bucket").await,
            Err(DiskError::UnsupportedDisk)
        ));
        assert!(matches!(
            remote.list_delete_residue_on_disk("bucket", disk_id, None, 1).await,
            Err(DiskError::UnsupportedDisk)
        ));
        assert!(matches!(
            remote
                .read_delete_residue_on_disk("bucket", "key", disk_id, None, crate::disk::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES)
                .await,
            Err(DiskError::UnsupportedDisk)
        ));
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed methods"),
            vec!["/node_service.NodeService/RecoverDeleteTransaction"; 4]
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn delete_residue_rpc_retries_only_identity_bound_discovery_at_legacy_limit() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new()).await.expect("peer must bind");
        let directory = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(directory.path().to_str().expect("disk path")).expect("endpoint");
        let disk = Arc::new(
            crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("local disk"),
        );
        disk.make_volume("bucket").await.expect("bucket");
        std::fs::create_dir(directory.path().join("bucket/key")).expect("key directory");
        let disk_id = Uuid::new_v4();
        let install_peer = |residue_disk| {
            let fixture = Arc::new(TestBoundedDiscovery {
                disk: Arc::clone(&disk),
                response_gate: TestFormatReadGate::default(),
                residue_disk,
                prefix_discovery: false,
            });
            fixture.response_gate.release.cancel();
            *peer.peer.bounded_discovery.lock().expect("bounded fixture") = Some(fixture);
        };
        install_peer(Some(disk_id));
        let remote = remote_disk_for_addr(&peer.addr).await;
        let reply = remote
            .read_delete_residue_on_disk("bucket", "key", disk_id, None, crate::disk::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES)
            .await
            .expect("legacy discovery");
        let DeleteRecoveryRpcReply::DiscoveredBounded(page) = reply else {
            panic!("expected a bounded inventory");
        };
        assert!(page.complete && page.transactions.is_empty());
        assert!(
            remote
                .read_delete_residue_on_disk("bucket", "key", Uuid::new_v4(), None, 4096)
                .await
                .is_err()
        );

        // This peer accepts unbound discovery but rejects identity-bound reads
        // with InvalidArgument, including the smaller discovery request.
        install_peer(None);
        for (transaction, limit) in [
            (None, crate::disk::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES),
            (None, 4096),
            (Some(Uuid::new_v4()), crate::disk::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES),
        ] {
            assert!(matches!(
                remote
                    .read_delete_residue_on_disk("bucket", "key", disk_id, transaction, limit)
                    .await,
                Err(DiskError::UnsupportedDisk)
            ));
        }
        peer.stop().await;
    }

    #[test]
    fn delete_residue_rpc_error_distinguishes_capability_from_other_failures() {
        assert!(matches!(
            delete_residue_rpc_error(DiskError::MethodNotAllowed),
            DiskError::UnsupportedDisk
        ));
        assert!(matches!(delete_residue_rpc_error(DiskError::OutdatedXLMeta), DiskError::OutdatedXLMeta));
        for status in [Status::permission_denied("denied"), Status::resource_exhausted("limit")] {
            let code = status.code();
            let DiskError::Io(source) = delete_residue_rpc_error(status.into()) else {
                panic!("the original RPC status must survive");
            };
            assert_eq!(embedded_tonic_status(&source).map(Status::code), Some(code));
        }
    }

    #[tokio::test]
    async fn prefix_delete_discovery_remote_pages_match_legacy_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new()).await.expect("peer must bind");
        let directory = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(directory.path().to_str().expect("disk path")).expect("endpoint");
        let disk = Arc::new(
            crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("local disk"),
        );
        disk.make_volume("bucket").await.expect("bucket");
        let expected: std::collections::BTreeSet<_> = (0..300).map(|index| format!("target/key-{index}")).collect();
        for key in expected.iter().map(String::as_str).chain([
            "target/other",
            "dir__XLDIR__",
            "a/b__XLDIR__",
            "literal/__XLDIR__",
            "repeat__XLDIR____XLDIR__",
        ]) {
            let proof = directory.path().join("bucket").join(key).join(Uuid::new_v4().to_string());
            std::fs::create_dir_all(&proof).expect("transaction directory");
            std::fs::write(proof.join("xl.meta.bkp"), b"legacy backup").expect("discoverable evidence");
        }
        let remote = Arc::new(crate::disk::Disk::Remote(Box::new(remote_disk_for_addr(&peer.addr).await)));
        for prefix_discovery in [true, false] {
            let fixture = Arc::new(TestBoundedDiscovery {
                disk: Arc::clone(&disk),
                response_gate: TestFormatReadGate::default(),
                residue_disk: None,
                prefix_discovery,
            });
            fixture.response_gate.release.cancel();
            *peer.peer.bounded_discovery.lock().expect("discovery fixture") = Some(fixture);
            // The aggregate starts the bucket walk only when the first
            // scoped request is rejected, never by reusing its cursor.
            let keys: std::collections::BTreeSet<_> = crate::set_disk::discover_scoped(&remote, "bucket", None, "target/key")
                .await
                .expect("complete remote discovery")
                .into_iter()
                .map(|id| id.object)
                .collect();
            assert_eq!(keys, expected);
            for (prefix, matching) in [
                ("dir/", Some("dir__XLDIR__")),
                ("dir_", None),
                ("a/b/", Some("a/b__XLDIR__")),
                ("a/b_", None),
                ("literal/__XLDIR__", Some("literal/__XLDIR__")),
                ("repeat__XLDIR__/", Some("repeat__XLDIR____XLDIR__")),
            ] {
                let ids = crate::set_disk::discover_scoped(&remote, "bucket", None, prefix)
                    .await
                    .expect("directory marker discovery");
                assert_eq!(
                    ids.iter().map(|id| id.object.as_str()).collect::<Vec<_>>(),
                    matching.into_iter().collect::<Vec<_>>(),
                    "prefix {prefix}"
                );
            }
        }
        peer.stop().await;
    }

    #[tokio::test]
    async fn bounded_delete_discovery_lost_remote_reply_leaves_no_cursor() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("test peer must bind");
        let directory = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(directory.path().to_str().expect("disk path")).expect("endpoint");
        let disk = Arc::new(
            crate::disk::local::LocalDisk::new(&endpoint, false)
                .await
                .expect("local disk"),
        );
        disk.make_volume("bucket").await.expect("bucket");
        let prefix = directory.path().join("bucket/prefix");
        std::fs::create_dir(&prefix).expect("prefix");
        for index in 0..64 {
            std::fs::create_dir(prefix.join(format!("child-{index}"))).expect("legitimate child");
        }
        let fixture = Arc::new(TestBoundedDiscovery {
            disk: Arc::clone(&disk),
            response_gate: TestFormatReadGate::default(),
            residue_disk: None,
            prefix_discovery: false,
        });
        *peer.peer.bounded_discovery.lock().expect("bounded fixture") = Some(Arc::clone(&fixture));
        let remote = remote_disk_for_addr(&peer.addr).await;
        // This peer implements only the original single-key bounded variant.
        let unsupported = remote
            .probe_empty_delete_batch("bucket", vec![("prefix".into(), 8), ("missing".into(), 8)])
            .await
            .expect("legacy peer should select bounded single-key fallback");
        assert!(unsupported.is_none());
        let task = tokio::spawn(async move { remote.discover_delete_transactions_bounded("bucket", "prefix", 8).await });
        tokio::time::timeout(Duration::from_secs(5), fixture.response_gate.entered.notified())
            .await
            .expect("disk completed bounded scan");
        task.abort();
        assert!(task.await.expect_err("caller cancelled").is_cancelled());
        assert_eq!(disk.public_delete_discovery_sessions_for_test(), 0);
        fixture.response_gate.release.cancel();
        peer.stop().await;
        assert_eq!(disk.public_delete_discovery_sessions_for_test(), 0);
        assert!(prefix.join("child-63").is_dir());
    }

    #[tokio::test]
    async fn multipart_index_old_disk_info_handler_is_not_a_ready_empty_index() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        remote
            .set_disk_id(Some(Uuid::new_v4()))
            .await
            .expect("expected disk identity");
        assert!(matches!(
            remote.list_multipart_index_roots("bucket", None).await,
            Err(DiskError::MethodNotAllowed)
        ));
        assert_eq!(
            peer.peer.disk_info_calls.load(Ordering::Acquire),
            1,
            "exercise the actual legacy JSON handler"
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn bounded_delete_discovery_old_peer_rejects_without_paginated_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        assert_eq!(
            remote
                .discover_delete_transactions_bounded("bucket", "prefix", 4096)
                .await
                .expect_err("old peer cannot prove a bounded inventory"),
            DiskError::UnsupportedDisk
        );
        let transaction = Uuid::new_v4();
        assert_eq!(
            remote
                .inspect_delete_transaction_bounded("bucket", "prefix", transaction, 65536)
                .await
                .expect_err("old peer cannot inspect with a budget"),
            DiskError::UnsupportedDisk
        );
        assert_eq!(
            remote
                .settle_delete_transaction_bounded(
                    "bucket",
                    crate::disk::BoundedDeleteRecoverySettlement {
                        object: "prefix".to_owned(),
                        transaction,
                        expected_fingerprint: [0; 32],
                        action: DeleteRecoveryAction::PublishCommit,
                        max_entries: 65536,
                    },
                    None
                )
                .await
                .expect_err("old peer cannot settle with a budget"),
            DiskError::UnsupportedDisk
        );
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed methods"),
            vec!["/node_service.NodeService/RecoverDeleteTransaction"; 3]
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn multipart_source_recovery_old_peer_rejects_without_generic_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        for request in [
            MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: "upload".to_string(),
                operation: MultipartSourceOperation::Inspect { lineage: None },
            },
            multipart_source_claim_request(),
        ] {
            assert_eq!(
                remote
                    .recover_multipart_source(request)
                    .await
                    .expect_err("old peer must reject before recovery work"),
                DiskError::UnsupportedDisk
            );
        }
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed methods lock"),
            vec!["/node_service.NodeService/RecoverMultipartSource"; 2],
            "read and mutation requests must never fall back to generic reads, writes or legacy recovery",
        );
        peer.stop().await;
    }

    #[test]
    fn multipart_publication_response_is_strict_and_redacts_codec_errors() {
        let encoded = rmp_serde::to_vec_named(&RenameDataResp::default()).expect("publication response");
        assert!(decode_multipart_publication_response(&encoded).is_ok());
        let mut trailing = encoded;
        trailing.push(0xc0);
        let secret = "private-undo-capability";
        let malformed =
            rmp_serde::to_vec_named(&serde_json::json!({ "multipart_source": secret })).expect("malformed capability response");
        for binary in [Vec::new(), trailing, malformed] {
            let error = decode_multipart_publication_response(&binary).expect_err("invalid publication response");
            assert!(matches!(error, DiskError::FileCorrupt));
            assert!(!error.to_string().contains(secret));
        }
        use rustfs_protos::proto_gen::node_service::RenameDataResponse;
        for response in [
            RenameDataResponse {
                success: true,
                error: Some(DiskError::FileNotFound.into()),
                ..Default::default()
            },
            RenameDataResponse::default(),
            RenameDataResponse {
                success: false,
                error: Some(rustfs_protos::proto_gen::node_service::Error {
                    code: 0,
                    error_info: secret.to_string(),
                }),
                ..Default::default()
            },
        ] {
            assert!(matches!(validate_multipart_publication_envelope(&response), Err(DiskError::FileCorrupt)));
        }
        let response = RenameDataResponse {
            success: false,
            error: Some(DiskError::ConditionalDeleteConflict.into()),
            ..Default::default()
        };
        assert!(matches!(
            validate_multipart_publication_envelope(&response),
            Err(DiskError::ConditionalDeleteConflict)
        ));
    }

    #[test]
    fn multipart_source_recovery_rejects_malformed_and_unrelated_replies() {
        use crate::disk::multipart_source::MultipartSourceInspection;
        let source = MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: "upload".to_string(),
            operation: MultipartSourceOperation::Inspect { lineage: None },
        };
        let result = MultipartSourceResponse::Inspected(MultipartSourceInspection {
            disk_id: Uuid::new_v4(),
            snapshot: None,
            original: None,
            recovery: None,
            negative_certificate: None,
            ready_certificate: None,
            terminal_certificate: Vec::new(),
            root_missing: false,
            abort_round: None,
            abort_certificate: None,
        });
        let valid = RecoverMultipartSourceRpcResponse {
            success: true,
            protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
            result: rmp_serde::to_vec_named(&result).expect("inspection reply").into(),
            error: None,
        };
        assert!(decode_multipart_source_recovery_response(&source, valid.clone()).is_ok());
        let claim = multipart_source_claim_request();
        let MultipartSourceOperation::Claim { mut expected, .. } = claim.operation else { unreachable!() };
        expected.lineage.path = "other-upload".to_string();
        let wrong_scope = MultipartSourceResponse::Inspected(MultipartSourceInspection {
            disk_id: expected.disk_id,
            snapshot: Some(expected),
            original: None,
            recovery: None,
            negative_certificate: None,
            ready_certificate: None,
            terminal_certificate: Vec::new(),
            root_missing: false,
            abort_round: None,
            abort_certificate: None,
        });
        let wrong_scope = RecoverMultipartSourceRpcResponse {
            result: rmp_serde::to_vec_named(&wrong_scope).expect("unrelated inspection").into(),
            ..valid.clone()
        };
        assert!(decode_multipart_source_recovery_response(&source, wrong_scope).is_err());
        let mut wrong_version = valid.clone();
        wrong_version.protocol_version += 1;
        assert!(matches!(
            decode_multipart_source_recovery_response(&source, wrong_version),
            Err(DiskError::UnsupportedDisk)
        ));
        for invalid in [
            RecoverMultipartSourceRpcResponse {
                error: Some(DiskError::FileNotFound.into()),
                ..valid.clone()
            },
            RecoverMultipartSourceRpcResponse {
                success: false,
                error: None,
                result: Bytes::new(),
                ..valid.clone()
            },
            RecoverMultipartSourceRpcResponse {
                success: false,
                error: Some(rustfs_protos::proto_gen::node_service::Error {
                    code: 0,
                    error_info: "invalid code".to_string(),
                }),
                result: Bytes::new(),
                ..valid.clone()
            },
            RecoverMultipartSourceRpcResponse {
                success: false,
                error: Some(DiskError::FileNotFound.into()),
                ..valid.clone()
            },
            RecoverMultipartSourceRpcResponse {
                result: Bytes::from_static(b"invalid-msgpack"),
                ..valid.clone()
            },
            {
                let mut trailing = valid;
                let mut bytes = trailing.result.to_vec();
                bytes.push(0xc0);
                trailing.result = bytes.into();
                trailing
            },
        ] {
            assert!(decode_multipart_source_recovery_response(&source, invalid).is_err());
        }
        let native_error = RecoverMultipartSourceRpcResponse {
            success: false,
            protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
            result: Bytes::new(),
            error: Some(DiskError::ConditionalDeleteConflict.into()),
        };
        assert!(matches!(
            decode_multipart_source_recovery_response(&source, native_error),
            Err(DiskError::ConditionalDeleteConflict)
        ));
    }

    #[test]
    fn multipart_source_recovery_does_not_accept_caller_constructed_claim_proofs() {
        use crate::disk::multipart_source::{MultipartProofKind, MultipartSourcePhase, MultipartSourceProof};
        runtime_sources::ensure_test_rpc_secret();
        let request = multipart_source_claim_request();
        let MultipartSourceOperation::Claim { expected, round } = &request.operation else {
            unreachable!()
        };
        let mut snapshot = expected.clone();
        snapshot.generation = round.generation;
        snapshot.phase = MultipartSourcePhase::Recovering;
        snapshot.revision += 1;
        for authentication in [
            serde_json::json!({ "class": "cluster_hmac", "mac": vec![0_u8; 32] }),
            serde_json::json!({ "class": "native_local" }),
        ] {
            let proof: MultipartSourceProof = serde_json::from_value(serde_json::json!({
                "kind": MultipartProofKind::Claimed,
                "challenge": round.round,
                "recovery": round,
                "snapshot": snapshot,
                "authentication": authentication,
            }))
            .expect("untrusted wire fields can decode without gaining native authority");
            let response = RecoverMultipartSourceRpcResponse {
                success: true,
                protocol_version: u32::from(MULTIPART_SOURCE_PROTOCOL_VERSION),
                result: rmp_serde::to_vec_named(&MultipartSourceResponse::Claimed(proof))
                    .expect("forged claim fields")
                    .into(),
                error: None,
            };
            assert!(
                decode_multipart_source_recovery_response(&request, response).is_err(),
                "matching caller fields cannot mint a native H vote"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rename_dispatch_budget_only_starts_after_the_quorum_signal() {
        use futures::FutureExt as _;

        let (tx, rx) = tokio::sync::watch::channel(None);
        let mut dial = std::pin::pin!(before_rename_dispatch(Some(rx), std::future::pending::<()>()));
        assert!(dial.as_mut().now_or_never().is_none());
        time::advance(Duration::from_secs(2)).await;
        assert!(dial.as_mut().now_or_never().is_none(), "quorum has not been reached");

        tx.send_replace(Some(time::Instant::now() + Duration::from_secs(1)));
        assert!(dial.as_mut().now_or_never().is_none(), "quorum grants a connection grace period");
        time::advance(Duration::from_secs(1)).await;
        assert_eq!(dial.await, None, "only the unresolved connection expires");
        assert_eq!(before_rename_dispatch(Some(tx.subscribe()), std::future::ready(8)).await, Some(8));
    }

    #[tokio::test]
    async fn rename_post_quorum_deadline_allows_a_dispatched_reply_before_it_expires() {
        use futures::FutureExt as _;

        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind rename peer");
        peer.peer.serve_rename_data();
        let gate = Arc::new(TestFormatReadGate::default());
        *peer.peer.rename_data_reply_gate.lock().expect("rename reply gate") = Some(gate.clone());
        let disk = remote_disk_for_addr(&peer.addr).await;
        let (tx, rx) = tokio::sync::watch::channel(None);
        let file_info = sample_rename_data_file_info();
        let mut rename = std::pin::pin!(disk.rename_data_observed(
            "tmp",
            "source",
            &file_info,
            "bucket",
            "object",
            RenameDataGuards {
                dispatch_deadline: Some(rx),
                ..Default::default()
            },
        ));
        time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = gate.entered.notified() => {},
                _ = rename.as_mut() => panic!("rename completed before the peer received it"),
            }
        })
        .await
        .expect("peer should receive the authenticated mutation");

        tx.send_replace(Some(time::Instant::now() + Duration::from_secs(5)));
        assert!(
            rename.as_mut().now_or_never().is_none(),
            "a reply that arrives before the post-quorum deadline must still be joined"
        );
        gate.release.cancel();
        let observed = rename.await;
        assert!(!observed.rejected_before_publication());
        observed.result.expect("remote rename should return success");
        peer.stop().await;
    }

    #[tokio::test]
    async fn rename_post_quorum_deadline_stops_waiting_for_a_dispatched_reply_that_never_arrives() {
        use futures::FutureExt as _;

        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind rename peer");
        peer.peer.serve_rename_data();
        let gate = Arc::new(TestFormatReadGate::default());
        *peer.peer.rename_data_reply_gate.lock().expect("rename reply gate") = Some(gate.clone());
        let disk = remote_disk_for_addr(&peer.addr).await;
        let (tx, rx) = tokio::sync::watch::channel(None);
        let file_info = sample_rename_data_file_info();
        let mut rename = std::pin::pin!(disk.rename_data_observed(
            "tmp",
            "source",
            &file_info,
            "bucket",
            "object",
            RenameDataGuards {
                dispatch_deadline: Some(rx),
                ..Default::default()
            },
        ));
        time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = gate.entered.notified() => {},
                _ = rename.as_mut() => panic!("rename completed before the peer received it"),
            }
        })
        .await
        .expect("peer should receive the authenticated mutation");

        tx.send_replace(Some(time::Instant::now()));
        let observed = rename
            .as_mut()
            .now_or_never()
            .expect("the post-quorum deadline must stop waiting for a dispatched reply");
        assert!(
            !observed.rejected_before_publication(),
            "a dispatched request may have published and must stay commit-ambiguous"
        );
        assert!(
            matches!(observed.result, Err(DiskError::Timeout)),
            "the expired post-quorum wait must report a timeout: {:?}",
            observed.result
        );
        gate.release.cancel();
        peer.stop().await;
    }

    /// A remote disk whose peer served one rename, then stopped and closed its connections, and
    /// whose address now drops new connection attempts. A stopped Docker Swarm task leaves its
    /// virtual IP like that (rustfs#9586); Linux drops a SYN while the accept queue is full.
    #[cfg(target_os = "linux")]
    async fn disk_whose_peer_stopped_answering()
    -> (RemoteDisk, String, FileInfo, (tokio::net::TcpListener, tokio::net::TcpStream)) {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind rename peer");
        peer.peer.serve_rename_data();
        let addr = peer.addr.clone();
        let disk = remote_disk_for_addr(&addr).await;
        let file_info = sample_rename_data_file_info();
        disk.rename_data_observed("tmp", "source", &file_info, "bucket", "object", RenameDataGuards::default())
            .await
            .result
            .expect("a rename over the cached channel should succeed");
        let cached = rustfs_protos::get_internode_channel_for_class(&addr, ChannelClass::Control)
            .await
            .expect("the rename cached its channel");
        let transport = cached.connection_state().expect("cached channels are tracked");
        drop(cached);
        let socket_addr: std::net::SocketAddr = addr.trim_start_matches("http://").parse().expect("peer socket address");
        peer.stop().await;
        time::timeout(Duration::from_secs(5), async {
            while !transport.transport_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the client should observe that the stopped peer closed its transport");

        let socket = tokio::net::TcpSocket::new_v4().expect("unanswered socket");
        socket.set_reuseaddr(true).expect("reuse the peer port");
        socket.bind(socket_addr).expect("bind the peer port");
        let unanswered = socket.listen(0).expect("listen without accepting");
        let queued = tokio::net::TcpStream::connect(socket_addr)
            .await
            .expect("one connection fills the accept queue");
        assert!(
            time::timeout(Duration::from_millis(200), tokio::net::TcpStream::connect(socket_addr))
                .await
                .is_err(),
            "a full accept queue must leave new connection attempts unanswered (net.ipv4.tcp_abort_on_overflow=0)"
        );
        (disk, addr, file_info, (unanswered, queued))
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[serial_test::serial]
    async fn rename_dispatch_budget_bounds_the_redial_after_the_peer_closed_its_transport() {
        // Without the shorter redial timeout, only the dispatch budget bounds the redial.
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_REDIAL_CONNECT_TIMEOUT_MS, Some("0"))], async {
            let (disk, _addr, file_info, _unanswered) = disk_whose_peer_stopped_answering().await;
            let (_quorum, deadline) = tokio::sync::watch::channel(Some(time::Instant::now() + Duration::from_millis(300)));
            let observed = time::timeout(
                Duration::from_secs(2),
                disk.rename_data_observed(
                    "tmp",
                    "source",
                    &file_info,
                    "bucket",
                    "object",
                    RenameDataGuards {
                        dispatch_deadline: Some(deadline),
                        ..Default::default()
                    },
                ),
            )
            .await
            .expect("the rename waited past its dispatch deadline for a reconnect to a peer that does not answer");
            assert!(
                observed.rejected_before_publication(),
                "the unresolved connection must expire before dispatch: {:?}",
                observed.result
            );
        })
        .await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[serial_test::serial]
    async fn rename_to_a_peer_that_closed_its_connections_fails_within_the_redial_timeout() {
        let (disk, _addr, file_info, _unanswered) = disk_whose_peer_stopped_answering().await;
        let (_quorum, deadline) = tokio::sync::watch::channel(Some(time::Instant::now() + Duration::from_secs(2)));
        let observed = time::timeout(
            Duration::from_secs(1),
            disk.rename_data_observed(
                "tmp",
                "source",
                &file_info,
                "bucket",
                "object",
                RenameDataGuards {
                    dispatch_deadline: Some(deadline),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("the rename waited for its whole dispatch budget although the peer had closed its connections");
        let error = observed.result.expect_err("a peer that drops new connections cannot rename");
        assert!(
            is_network_like_disk_error(&error),
            "the failed redial must count against the drive: {error:?}"
        );
        assert_eq!(
            disk.runtime_state(),
            RuntimeDriveHealthState::Suspect,
            "the first failed redial marks the drive suspect"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[serial_test::serial]
    async fn lock_online_check_of_a_peer_that_closed_its_connections_is_bounded_by_the_redial_timeout() {
        use rustfs_lock::LockClient;

        let (_disk, addr, _file_info, _unanswered) = disk_whose_peer_stopped_answering().await;
        let client = crate::cluster::rpc::remote_locker::RemoteClient::new(addr);
        let started = time::Instant::now();
        let online = client.is_online().await;
        let elapsed = started.elapsed();
        assert!(!online, "a peer that drops new connections is not online");
        assert!(
            elapsed < Duration::from_millis(700),
            "the canonical lock coordinator probe waited {elapsed:?} to redial a peer that closed its connections"
        );
    }

    #[tokio::test]
    async fn multipart_rename_old_peer_rejects_without_legacy_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        let file_info = sample_rename_data_file_info();
        for scanner_lease in [None, Some(Uuid::new_v4())] {
            assert_eq!(
                remote
                    .rename_data_borrowed_with_fence(
                        crate::disk::RUSTFS_META_MULTIPART_BUCKET,
                        "upload",
                        &file_info,
                        "bucket",
                        "object",
                        scanner_lease,
                    )
                    .await
                    .expect_err("old peer cannot preserve multipart source data"),
                DiskError::UnsupportedDisk,
            );
        }
        assert!(
            remote
                .rename_data("tmp", "source", file_info, "bucket", "object")
                .await
                .is_err()
        );
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed methods lock"),
            vec![
                "/node_service.NodeService/RenameMultipartData",
                "/node_service.NodeService/RenameMultipartData",
                "/node_service.NodeService/RenameData",
            ],
            "each dispatch must use exactly one method; multipart publication must never downgrade",
        );
        peer.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn rename_batch_unimplemented_releases_real_tonic_admission() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("rename batch peer must bind");
        temp_env::async_with_vars([(ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, Some("true"))], async {
            let remote = remote_disk_for_addr(&peer.addr).await;
            let gate = Arc::clone(remote.rename_admission.as_ref().expect("rename admission enabled"));
            let file_infos = vec![sample_rename_data_file_info(), sample_rename_data_file_info()];

            for (object, calls) in [("object", 1), ("other-object", 2)] {
                let recorder = crate::test_metrics::CapturingRecorder::default();
                let _recorder_guard = metrics::set_default_local_recorder(&recorder);
                let previous = rustfs_io_metrics::put_stage_metrics_enabled();
                rustfs_io_metrics::set_put_stage_metrics_enabled(true);
                let result = remote
                    .start_rename_data_batch("tmp", "source", "bucket", object, rename_batch_client_items(&file_infos), None)
                    .await;
                rustfs_io_metrics::set_put_stage_metrics_enabled(previous);
                assert!(matches!(result, Err(RenameBatchStartError::UnsupportedBeforeStream)));
                assert!(
                    recorder
                        .histogram_values(
                            "rustfs_s3_put_object_stage_duration_ms",
                            &[("stage", "set_disk_rename_batch_rpc_open")]
                        )
                        .is_empty()
                );
                assert_eq!(
                    peer.peer.rename_batch_calls(),
                    calls,
                    "an unproved rejection must not suppress the next probe"
                );
                assert_eq!(
                    gate.available_permits(),
                    rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT,
                    "call-level UNIMPLEMENTED must release every batch permit without quarantine"
                );
            }

            remote.cancel_token.cancel();
            rustfs_protos::evict_failed_connection(&peer.addr).await;
        })
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn rename_stream_peer_without_boot_epoch_can_still_use_authenticated_batch() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        peer.peer.serve_rename_batch_results(2);
        temp_env::async_with_vars([(ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, Some("true"))], async {
            let remote = remote_disk_for_addr(&peer.addr).await;
            let end = tokio::time::Instant::now() + Duration::from_secs(3);
            let channel = remote.peer_health.writes.channel(&peer.addr, end).await.expect("probe");
            assert!(channel.is_none());
            let concurrent = (0..16).map(|_| remote.peer_health.writes.channel(&peer.addr, end));
            for fallback in futures::future::join_all(concurrent).await {
                assert!(fallback.expect("cached fallback").is_none());
            }
            assert_eq!(peer.peer.rename_batch_calls(), 0);
            assert_eq!(
                *peer.peer.unsupported_methods.lock().expect("methods"),
                ["/node_service.NodeService/Ping"]
            );
            let file_infos = [sample_rename_data_file_info(), sample_rename_data_file_info()];
            let mut stream = remote
                .start_rename_data_batch("tmp", "source", "bucket", "object", rename_batch_client_items(&file_infos), None)
                .await
                .unwrap_or_else(|_| panic!("ordinary batch must start"));
            for slot in [1, 0] {
                let outcome = stream.next_outcome().await.expect("reply").expect("slot");
                assert_eq!(outcome.slot, slot);
                outcome.result.expect("successful rename");
            }
            assert!(stream.next_outcome().await.expect("end").is_none());
            assert_eq!(peer.peer.rename_batch_calls(), 1);
            remote.cancel_token.cancel();
            rustfs_protos::evict_failed_connection(&peer.addr).await;
        })
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn rename_batch_real_tonic_stream_decodes_out_of_order_items_and_releases_permits() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("rename batch peer must bind");
        peer.peer.serve_rename_batch_results(usize::MAX);
        temp_env::async_with_vars([(ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, Some("true"))], async {
            let remote = remote_disk_for_addr(&peer.addr).await;
            let gate = Arc::clone(remote.rename_admission.as_ref().expect("rename admission enabled"));

            for (width, enabled) in [(2_usize, false), (4, true)] {
                let file_infos = (0..width).map(|_| sample_rename_data_file_info()).collect::<Vec<_>>();
                let recorder = crate::test_metrics::CapturingRecorder::default();
                let _recorder_guard = metrics::set_default_local_recorder(&recorder);
                let previous = rustfs_io_metrics::put_stage_metrics_enabled();
                rustfs_io_metrics::set_put_stage_metrics_enabled(enabled);
                let result = remote
                    .start_rename_data_batch("tmp", "source", "bucket", "object", rename_batch_client_items(&file_infos), None)
                    .await;
                rustfs_io_metrics::set_put_stage_metrics_enabled(previous);
                let mut stream = result.unwrap_or_else(|_| panic!("{width}-item real batch must start"));
                assert_eq!(
                    recorder
                        .histogram_values(
                            "rustfs_s3_put_object_stage_duration_ms",
                            &[("stage", "set_disk_rename_batch_rpc_open")]
                        )
                        .len(),
                    usize::from(enabled),
                    "one sample per opened batch before consuming any disk results"
                );
                assert_eq!(
                    gate.available_permits(),
                    rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - width,
                    "the batch owns one permit per pending item"
                );

                for completed in 1..=width {
                    let expected_slot = width - completed;
                    let outcome = stream
                        .next_outcome()
                        .await
                        .expect("real batch stream item must decode")
                        .expect("real batch stream must contain every item");
                    assert_eq!(outcome.slot, expected_slot, "the test peer returns items in reverse order");
                    let response = outcome.result.expect("real batch result payload must decode");
                    assert_eq!(response.sign, Some(u32::try_from(expected_slot).unwrap().to_be_bytes().to_vec()));
                    assert_eq!(
                        gate.available_permits(),
                        rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - width + completed,
                        "each decoded item releases exactly one permit"
                    );
                }
                assert!(stream.next_outcome().await.expect("complete real stream EOF").is_none());
                drop(stream);
                assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
            }
            assert_eq!(peer.peer.rename_batch_calls(), 2);

            remote.cancel_token.cancel();
            rustfs_protos::evict_failed_connection(&peer.addr).await;
        })
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn rename_dispatch_budget_releases_waiting_batch_admission_without_dispatch() {
        use std::task::Poll;

        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind rename batch peer");
        peer.peer.serve_rename_batch_results(usize::MAX);
        temp_env::async_with_vars([(ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, Some("true"))], async {
            let remote = remote_disk_for_addr(&peer.addr).await;
            let gate = Arc::clone(remote.rename_admission.as_ref().expect("rename admission enabled"));
            let capacity = rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT;
            let held = Arc::clone(&gate)
                .acquire_many_owned(u32::try_from(capacity - 1).expect("valid permit count"))
                .await
                .expect("reserve all but one permit");
            let file_infos = [sample_rename_data_file_info(), sample_rename_data_file_info()];
            let (tx, rx) = tokio::sync::watch::channel(None);
            let mut rename = std::pin::pin!(remote.start_rename_data_batch(
                "tmp",
                "source",
                "bucket",
                "object",
                rename_batch_client_items(&file_infos),
                Some(rx),
            ));
            time::timeout(
                Duration::from_secs(5),
                std::future::poll_fn(|cx| {
                    assert!(rename.as_mut().poll(cx).is_pending(), "batch must wait for two permits");
                    if gate.available_permits() == 0 {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            )
            .await
            .expect("the queued batch must reserve the spare permit");

            tx.send_replace(Some(time::Instant::now()));
            let result = time::timeout(Duration::from_secs(5), rename)
                .await
                .expect("elapsed dispatch budget must release the batch waiter");
            assert!(matches!(result, Err(RenameBatchStartError::NotDispatched(DiskError::DiskNotFound))));
            assert_eq!(peer.peer.rename_batch_calls(), 0, "expiry must not send a mutation to the peer");
            assert_eq!(gate.available_permits(), 1, "the cancelled acquire must release its reservation");
            drop(held);
            assert_eq!(gate.available_permits(), capacity);
        })
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    #[serial]
    async fn rename_batch_real_partial_eof_quarantines_only_missing_items() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("rename batch peer must bind");
        peer.peer.serve_rename_batch_results(1);
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, Some("true")),
                (rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("1")),
            ],
            async {
                let remote = remote_disk_for_addr(&peer.addr).await;
                let gate = Arc::clone(remote.rename_admission.as_ref().expect("rename admission enabled"));
                let file_infos = (0..4).map(|_| sample_rename_data_file_info()).collect::<Vec<_>>();
                let mut stream = remote
                    .start_rename_data_batch("tmp", "source", "bucket", "object", rename_batch_client_items(&file_infos), None)
                    .await
                    .unwrap_or_else(|_| panic!("real partial batch must start"));

                let outcome = stream
                    .next_outcome()
                    .await
                    .expect("the first real response must decode")
                    .expect("the partial stream must return one response");
                assert_eq!(outcome.slot, 3);
                assert!(outcome.result.is_ok());
                assert_eq!(
                    gate.available_permits(),
                    rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3,
                    "the completed item releases one permit before EOF"
                );

                let error = match stream.next_outcome().await {
                    Err(error) => error,
                    Ok(_) => panic!("real partial EOF must be commit-ambiguous"),
                };
                assert!(matches!(error, RenameBatchFailure::Ambiguous(DiskError::Unexpected)));
                assert_eq!(peer.peer.rename_batch_calls(), 1);
                assert_eq!(
                    gate.available_permits(),
                    rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3,
                    "only missing item permits enter the fresh ambiguity quarantine"
                );

                drop(stream);
                remote.cancel_token.cancel();
                rustfs_protos::evict_failed_connection(&peer.addr).await;
            },
        )
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    async fn quota_fence_old_peer_rejects_without_legacy_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let _without_proof = crate::services::notification_sys::without_live_cross_pool_fence_fleet_proof_for_test();
        assert!(crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().is_none());
        assert!(crate::services::notification_sys::configured_fleet_topology_fingerprint().is_some());
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        let fence_path = crate::disk::quota_mutation_fence_path("bucket", "object");
        assert!(
            remote
                .acquire_snapshot_lease(crate::disk::RUSTFS_META_BUCKET, &fence_path)
                .await
                .is_err()
        );
        assert!(
            remote
                .release_snapshot_lease(crate::disk::RUSTFS_META_BUCKET, &fence_path, SnapshotLeaseToken::revoke_all())
                .await
                .is_err()
        );
        let mut file_info = sample_rename_data_file_info();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut file_info.metadata,
            crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            Uuid::new_v4().to_string(),
        );
        assert!(
            remote
                .rename_data("tmp", "source", file_info, "bucket", "object")
                .await
                .is_err()
        );
        let methods = peer
            .peer
            .unsupported_methods
            .lock()
            .expect("unsupported method list lock")
            .clone();
        assert_eq!(
            methods,
            vec![
                "/node_service.NodeService/AcquireQuotaMutationFence",
                "/node_service.NodeService/ReleaseQuotaMutationFence",
                "/node_service.NodeService/RenameDataWithQuotaFence",
            ],
            "quota operations must never fall back to snapshot or unfenced rename methods"
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn pool_meta_native_recovery_uses_bulk_channel_without_replacing_control() {
        runtime_sources::ensure_test_rpc_secret();
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_INTERNODE_CHANNEL_ISOLATION, Some("true")),
                (rustfs_config::ENV_INTERNODE_BULK_CHANNELS, Some("1")),
            ],
            async {
                let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
                    .await
                    .expect("route test peer must bind");
                let remote = remote_disk_for_addr(&peer.addr).await;
                let bulk_key = format!("{}\u{0}bulk\u{0}0", peer.addr);
                drop(remote.get_client().await.expect("control channel must connect"));
                assert!(rustfs_common::has_cached_connection(&peer.addr).await, "control channel must be warm");
                assert!(
                    !rustfs_common::has_cached_connection(&bulk_key).await,
                    "the unique peer must have no bulk channel yet"
                );

                assert_eq!(
                    remote
                        .pool_meta_native_recovery(PoolMetaNativeRecoveryRequest::Probe {})
                        .await,
                    Err(DiskError::UnsupportedDisk),
                    "the old-peer response must still traverse the real recovery RPC route",
                );
                assert!(
                    rustfs_common::has_cached_connection(&peer.addr).await,
                    "recovery must retain the control cache"
                );
                assert!(
                    rustfs_common::has_cached_connection(&bulk_key).await,
                    "recovery must establish its isolated bulk channel"
                );
                for request in [
                    MultipartSourceRequest {
                        protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                        path: "upload".to_owned(),
                        operation: MultipartSourceOperation::Inspect { lineage: None },
                    },
                    multipart_source_claim_request(),
                ] {
                    rustfs_common::evict_connection(&bulk_key).await;
                    assert!(
                        !rustfs_common::has_cached_connection(&bulk_key).await,
                        "each multipart recovery must establish its own observed bulk route"
                    );
                    assert_eq!(
                        remote
                            .recover_multipart_source(request)
                            .await
                            .expect_err("old peer must reject before recovery work"),
                        DiskError::UnsupportedDisk,
                    );
                    assert!(
                        rustfs_common::has_cached_connection(&peer.addr).await,
                        "multipart recovery must retain the control channel"
                    );
                    assert!(
                        rustfs_common::has_cached_connection(&bulk_key).await,
                        "multipart inspection and mutation must both establish an isolated bulk channel"
                    );
                }
                assert_eq!(
                    *peer.peer.unsupported_methods.lock().expect("observed methods lock"),
                    vec![
                        "/node_service.NodeService/PoolMetaNativeRecovery",
                        "/node_service.NodeService/RecoverMultipartSource",
                        "/node_service.NodeService/RecoverMultipartSource",
                    ],
                );

                remote.cancel_token.cancel();
                drop(remote);
                rustfs_common::evict_connection(&peer.addr).await;
                rustfs_common::evict_connection(&bulk_key).await;
                peer.stop().await;
            },
        )
        .await;
    }

    #[tokio::test]
    async fn failed_overwrite_receipt_old_peer_rejects_without_legacy_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new()).await.expect("bind old peer");
        let remote = remote_disk_for_addr(&peer.addr).await;
        use crate::disk::OriginalOverwriteUndo::{CheckGeneration, RecordAbort};
        for mode in [CheckGeneration, RecordAbort] {
            let result = remote
                .delete_version(
                    "bucket",
                    "object",
                    FileInfo::default(),
                    false,
                    DeleteOptions {
                        undo_write: true,
                        original_overwrite: Some(mode),
                        old_data_dir: Some(Uuid::new_v4()),
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(result, Err(DiskError::UnsupportedDisk));
        }
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed RPC methods"),
            ["/node_service.NodeService/UndoFailedOverwrite"; 2]
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn pool_meta_native_old_peer_rejects_without_legacy_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        let mut file_info = sample_rename_data_file_info();
        crate::disk::PoolMetaNativeCasCondition {
            attempt_id: Uuid::new_v4(),
            parent: None,
            parent_raw_sha256: None,
        }
        .insert_into(&mut file_info.metadata)
        .expect("native condition must encode");
        assert_eq!(
            remote
                .rename_data_borrowed_with_fence(
                    crate::disk::RUSTFS_META_TMP_BUCKET,
                    "staged",
                    &file_info,
                    crate::disk::RUSTFS_META_BUCKET,
                    "pool.bin",
                    None
                )
                .await
                .expect_err("old peer must reject native CAS"),
            DiskError::UnsupportedDisk,
        );
        assert_eq!(
            remote
                .delete_version(
                    crate::disk::RUSTFS_META_BUCKET,
                    "pool.bin",
                    file_info,
                    false,
                    DeleteOptions {
                        undo_write: true,
                        old_data_dir: Some(Uuid::new_v4()),
                        ..Default::default()
                    }
                )
                .await,
            Err(DiskError::UnsupportedDisk),
        );
        assert_eq!(
            remote
                .pool_meta_native_recovery(PoolMetaNativeRecoveryRequest::Inspect {
                    object: crate::disk::PoolMetaNativeObject::PoolBin,
                })
                .await,
            Err(DiskError::UnsupportedDisk),
        );
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed methods lock"),
            vec![
                "/node_service.NodeService/RenameDataWithPoolMetaCas",
                "/node_service.NodeService/UndoPoolMetaWrite",
                "/node_service.NodeService/PoolMetaNativeRecovery"
            ],
            "protected mutations and native inspection must never fall back to legacy RPCs",
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn guarded_delete_old_peer_rejects_without_legacy_fallback() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        assert_eq!(remote.supports_guarded_delete_versions().await, Err(DiskError::GuardedDeleteUnsupported));
        let group = GuardedFileInfoVersions {
            group: FileInfoVersions {
                name: "object".into(),
                versions: vec![FileInfo::default()],
                ..Default::default()
            },
            expected_current: crate::disk::CurrentDeleteGeneration::Absent,
        };
        let errors = remote
            .delete_versions_guarded_recoverable(
                "bucket",
                vec![group],
                DeleteOptions {
                    old_data_dir: Some(Uuid::new_v4()),
                    ..Default::default()
                },
            )
            .await;
        assert_eq!(errors, vec![Some(DiskError::GuardedDeleteUnsupported)]);
        let methods = peer
            .peer
            .unsupported_methods
            .lock()
            .expect("unsupported method list lock")
            .clone();
        assert_eq!(
            methods,
            vec!["/node_service.NodeService/GuardedDeleteVersions"; 2],
            "neither capability failure nor guarded application may call a legacy deletion method"
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn recoverable_batch_delete_deadline_fails_one_drive_for_all_window_keys() {
        use crate::disk::error_reduce::{OBJECT_OP_IGNORED_ERRS, reduce_write_quorum_errs};

        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind delete peer");
        let gate = Arc::new(TestFormatReadGate {
            prepare_deadline: true,
            ..Default::default()
        });
        *peer.peer.batch_prepare_gate.lock().expect("prepare fixture") = Some(Arc::clone(&gate));
        let remote = remote_disk_for_addr(&peer.addr).await;
        let versions = (0..25)
            .map(|index| FileInfoVersions {
                name: format!("key-{index}"),
                versions: vec![FileInfo::default()],
                ..Default::default()
            })
            .collect();
        let results = tokio::time::timeout(
            Duration::from_secs(5),
            remote.delete_versions_recoverable(
                "bucket",
                versions,
                DeleteOptions {
                    old_data_dir: Some(Uuid::new_v4()),
                    requires_bounded_delete_recovery: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("injected deadline must return without waiting for the recovery timeout");
        peer.stop().await;
        assert_eq!(results.len(), 25);
        for result in results {
            let Some(DiskError::Io(error)) = &result else { panic!("expected transport error: {result:?}") };
            assert_eq!(
                crate::cluster::rpc::client::embedded_tonic_status(error)
                    .expect("RPC status")
                    .code(),
                Code::DeadlineExceeded
            );
            // Replay the same failed reply across the 16-drive quorum boundary.
            let mut votes = vec![None; 16];
            votes[..7].fill(result.clone());
            assert_eq!(reduce_write_quorum_errs(&votes, OBJECT_OP_IGNORED_ERRS, 9), None);
            votes[7] = result;
            assert_eq!(
                reduce_write_quorum_errs(&votes, OBJECT_OP_IGNORED_ERRS, 9),
                Some(DiskError::ErasureWriteQuorum)
            );
        }
    }

    #[tokio::test]
    async fn recoverable_batch_delete_survives_the_control_rpc_deadline() {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("delete recovery peer must bind");
        let gate = Arc::new(TestFormatReadGate::default());
        *peer.peer.batch_prepare_gate.lock().expect("batch prepare fixture") = Some(Arc::clone(&gate));
        let control = TonicEndpoint::from_shared(peer.addr.clone())
            .expect("control endpoint")
            .timeout(Duration::from_millis(100))
            .connect()
            .await
            .expect("connect control channel");
        runtime_sources::cache_test_node_channel(peer.addr.clone(), control).await;
        let remote = Arc::new(remote_disk_for_addr(&peer.addr).await);
        let prepare_disk = Arc::clone(&remote);
        let mut prepare = tokio::spawn(async move {
            let versions = (0..1_000)
                .map(|index| FileInfoVersions {
                    name: format!("object-{index:04}"),
                    versions: vec![FileInfo::default()],
                    ..Default::default()
                })
                .collect();
            prepare_disk
                .delete_versions_recoverable(
                    "bucket",
                    versions,
                    DeleteOptions {
                        old_data_dir: Some(Uuid::new_v4()),
                        requires_bounded_delete_recovery: true,
                        ..Default::default()
                    },
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .expect("peer receives batch preparation");
        let control_error =
            tokio::time::timeout(Duration::from_secs(5), remote.has_delete_transaction_evidence("bucket", "object-0000"))
                .await
                .expect("ordinary RPC deadline must still apply")
                .expect_err("ordinary RPC expires while the peer holds the reply");
        let DiskError::Io(error) = control_error else {
            panic!("expected a tonic deadline, got {control_error:?}");
        };
        let status = crate::cluster::rpc::client::embedded_tonic_status(&error).expect("tonic deadline status");
        assert!(matches!(status.code(), Code::Cancelled | Code::DeadlineExceeded));

        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut prepare).await.is_err(),
            "the batch stays pending past the ordinary deadline"
        );
        gate.release.cancel();
        let results = tokio::time::timeout(Duration::from_secs(5), prepare)
            .await
            .expect("batch reply must arrive after the ordinary deadline")
            .expect("batch prepare task");
        let mut expected = vec![None; 1_000];
        expected[999] = Some(DiskError::FileNotFound);
        assert_eq!(results, expected, "the batch retains each group's result");
        peer.stop().await;
    }

    #[test]
    fn recoverable_batch_delete_rejects_invalid_error_codes_and_length() {
        let errors = decode_delete_recovery_batch_errors(vec![None, Some(DiskError::FileNotFound.to_u32())], 2)
            .expect("valid per-item errors");
        assert!(errors[0].is_none());
        assert_eq!(errors[1], Some(DiskError::FileNotFound));
        assert!(decode_delete_recovery_batch_errors(vec![None], 2).is_err());
        assert!(decode_delete_recovery_batch_errors(vec![Some(0)], 1).is_err());
        assert!(decode_delete_recovery_batch_errors(vec![Some(u32::MAX)], 1).is_err());
    }

    #[test]
    fn recoverable_batch_delete_diagnostics_preserve_context_and_redact_error_details() {
        let logs = CapturedLogs::default();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .with_writer(logs.clone())
                .with_ansi(false)
                .without_time()
                .json()
                .flatten_event(true)
                .with_span_list(true),
        );
        let _guard = tracing::subscriber::set_default(subscriber);
        let _callsite_pin = crate::test_tracing::pin_callsite_interest_for_test();
        let endpoint = Endpoint {
            url: url::Url::parse("http://127.0.0.1:9000/private-disk-path").expect("valid diagnostic endpoint"),
            is_local: false,
            pool_idx: 1,
            set_idx: 2,
            disk_idx: 3,
        };
        let rpc_failure = Err(DiskError::from(Status::deadline_exceeded("private-error-detail")));
        let group_failures = Ok(vec![None, Some(DiskError::FileNotFound), Some(DiskError::FileNotFound)]);
        tracing::info_span!("request-span", request_id = "req-batch-delete-diagnostics").in_scope(|| {
            log_delete_recovery_batch_result(&endpoint, 1000, Instant::now(), &rpc_failure);
            log_delete_recovery_batch_result(&endpoint, 3, Instant::now(), &group_failures);
        });
        let entries = logs.lines();
        assert_eq!(entries.len(), 2, "one summary per disk batch, never per object");
        assert_eq!(entries[0]["failure_scope"], "rpc_or_reply");
        assert_eq!(entries[0]["failed_group_count"], 1000);
        assert_eq!(entries[0]["rpc_status"], "Some(DeadlineExceeded)");
        assert_eq!(entries[1]["failure_scope"], "object_group");
        assert_eq!(entries[1]["failed_group_count"], 2);
        for entry in entries {
            assert_eq!(entry["pool_index"], 1);
            assert_eq!(entry["set_index"], 2);
            assert_eq!(entry["disk_index"], 3);
            assert!(
                entry["spans"]
                    .as_array()
                    .expect("request spans recorded")
                    .iter()
                    .any(|span| { span["request_id"] == "req-batch-delete-diagnostics" })
            );
            let text = entry.to_string();
            assert!(!text.contains("private-error-detail"));
            assert!(!text.contains("private-disk-path"));
        }
        assert!(rpc_failure.is_err(), "diagnostics borrow and preserve the original failure");
        assert_eq!(
            group_failures,
            Ok(vec![None, Some(DiskError::FileNotFound), Some(DiskError::FileNotFound)])
        );
    }

    #[test]
    fn delete_recovery_inspection_rejects_wrong_transaction_object_and_protocol() {
        let transaction = Uuid::new_v4();
        let inspection = DeleteRecoveryInspection {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            id: crate::disk::DeleteTransactionId {
                object: "object".into(),
                transaction,
            },
            state: crate::disk::DeleteRecoveryState::Absent,
            journal: None,
            current_digest: None,
            current_versions: Vec::new(),
            backup_digest: None,
            rollback_data_complete: false,
            commit_data_safe: false,
            explicit_delete_safe: false,
            fingerprint: [0; 32],
        };
        validate_delete_recovery_inspection("bucket", "object", transaction, &inspection).expect("matching inspection");
        assert!(validate_delete_recovery_inspection("bucket", "other", transaction, &inspection).is_err());
        assert!(validate_delete_recovery_inspection("bucket", "object", Uuid::new_v4(), &inspection).is_err());
        assert!(validate_delete_recovery_inspection("bucket", "object", Uuid::nil(), &inspection).is_err());
        let mut incompatible = inspection;
        incompatible.protocol_version += 1;
        assert!(validate_delete_recovery_inspection("bucket", "object", transaction, &incompatible).is_err());
    }

    #[test]
    fn compare_and_update_wire_outcome_fails_closed() {
        assert_eq!(
            conditional_file_update_from_wire(CompareAndUpdateFileOutcome::CompareAndUpdateFileUpdated as i32)
                .expect("updated outcome"),
            ConditionalFileUpdate::Updated
        );
        assert!(conditional_file_update_from_wire(CompareAndUpdateFileOutcome::CompareAndUpdateFileUnspecified as i32).is_err());
        assert!(conditional_file_update_from_wire(i32::MAX).is_err());
    }

    #[test]
    fn request_compat_send_sites_keep_manifest_json_encoders() {
        // Rolling-upgrade contract (rustfs-protos compat manifest): every
        // dual-write request field must keep producing its JSON side with the
        // exact encoder the manifest pins, until the msgpack-only switch (and
        // fallback-zero confirmation) retires it. The manifest itself is
        // pinned against node.proto by tests in rustfs-protos; this test keeps
        // the send-site assertion in the crate that owns the source file.
        let source = rustfs_protos::compat_manifest::production_source(include_str!("remote_disk.rs"), "remote_disk.rs");

        for send_site in rustfs_protos::compat_manifest::REQUEST_COMPAT_SEND_SITES {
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
    fn delete_versions_request_encoding_preserves_batches_and_fleet_guards() {
        use tonic_prost::prost::Message;
        let groups: Vec<_> = ["first", "second"]
            .into_iter()
            .map(|name| FileInfoVersions {
                volume: "bucket".to_owned(),
                name: name.to_owned(),
                versions: vec![sample_rename_data_file_info()],
                ..Default::default()
            })
            .collect();
        let opts = DeleteOptions {
            undo_write: true,
            old_data_dir: Some(Uuid::from_u128(7)),
            ..Default::default()
        };
        let mut binary_wire_size = 0;
        let mut compat_wire_size = 0;
        for (requested, confirmed, peer_capability, binary_only) in [
            (None, None, None, false),
            (Some("true"), None, None, false),
            (Some("false"), Some("true"), None, false),
            (Some("true"), Some("false"), None, false),
            (Some("true"), None, Some("true"), false),
            (Some("true"), Some("false"), Some("true"), false),
            (Some("true"), Some("true"), None, true),
            (Some("true"), Some("true"), Some("true"), true),
        ] {
            with_internode_msgpack_env(
                [
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, requested),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, confirmed),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY, peer_capability),
                ],
                || {
                    for batch in [&groups[..], &[]] {
                        let disk = "disk".to_owned();
                        let disk_buffer = disk.as_ptr();
                        let request = encode_delete_versions_request(disk, "bucket", batch, &opts).expect("encode batch");
                        assert_eq!(request.disk, "disk");
                        assert_eq!(request.disk.as_ptr(), disk_buffer, "move the prepared endpoint into the request");
                        assert_eq!(request.volume, "bucket");
                        assert_eq!(request.versions_bin.len(), batch.len());
                        assert_eq!(request.opts.is_empty(), binary_only);
                        let decoded_opts: DeleteOptions = rmp_serde::from_slice(&request.opts_bin).expect("binary options");
                        assert!(decoded_opts.undo_write);
                        assert_eq!(decoded_opts.old_data_dir, opts.old_data_dir);
                        for (encoded, expected) in request.versions_bin.iter().zip(batch) {
                            let decoded: FileInfoVersions = rmp_serde::from_slice(encoded).expect("binary batch item");
                            assert_eq!(decoded.name, expected.name);
                            assert_eq!(decoded.versions, expected.versions);
                        }
                        if binary_only {
                            assert!(request.versions.is_empty());
                        } else {
                            assert_eq!(request.opts, serde_json::to_string(&opts).expect("legacy options"));
                            assert_eq!(request.versions.len(), batch.len());
                            for (encoded, expected) in request.versions.iter().zip(batch) {
                                let decoded: FileInfoVersions = serde_json::from_str(encoded).expect("legacy batch item");
                                assert_eq!(decoded.name, expected.name);
                                assert_eq!(decoded.versions, expected.versions);
                            }
                        }
                        let canonical = rustfs_protos::canonical_delete_versions_request_body(&request).expect("bound batch");
                        let mut modified = request.clone();
                        modified.opts_bin = encode_delete_options_msgpack(&DeleteOptions::default())
                            .expect("other options")
                            .into();
                        assert_ne!(
                            canonical,
                            rustfs_protos::canonical_delete_versions_request_body(&modified).expect("other bound batch")
                        );
                        if !batch.is_empty() {
                            if binary_only {
                                binary_wire_size = request.encoded_len();
                            } else {
                                compat_wire_size = request.encoded_len();
                            }
                        }
                    }
                },
            );
        }
        assert!(binary_wire_size > 0 && binary_wire_size < compat_wire_size);
        println!("delete batch encoded bytes compat={compat_wire_size} msgpack_only={binary_wire_size}");
    }

    #[test]
    fn msgpack_eligible_requests_bind_one_policy_and_bounded_local_retry() {
        let source = rustfs_protos::compat_manifest::production_source(include_str!("remote_disk.rs"), "remote_disk.rs");
        for function in [
            "rename_data_observed",
            "write_metadata",
            "update_metadata",
            "read_version",
            "batch_read_version_with_mode",
            "read_multiple",
        ] {
            let start = source
                .find(&format!("async fn {function}("))
                .unwrap_or_else(|| panic!("missing {function}"));
            let tail = &source[start..];
            let (body, _) = tail
                .split_once("\n    }")
                .unwrap_or_else(|| panic!("missing end of {function}"));
            assert_eq!(body.matches("_with_msgpack_policy(").count(), 1, "{function} must capture one RPC policy");
            assert!(
                body.contains("policy.guard_request(&mut request)"),
                "{function} must bind the generation guard"
            );
            assert!(
                body.contains("policy.retry_dual_write_after_local_rejection()"),
                "{function} must allow only the bounded local dual-write retry"
            );
            assert!(
                body.contains("let mut retried_dual_write = false;"),
                "{function} must bound retry to one attempt"
            );
        }
    }

    #[test]
    fn rename_data_payload_is_inline_only_for_non_empty_data() {
        let mut file_info = sample_rename_data_file_info();
        assert_eq!(rename_data_msgpack_payload(&file_info), MsgpackPayload::Metadata);
        file_info.data = Some(Bytes::new());
        assert_eq!(
            rename_data_msgpack_payload(&file_info),
            MsgpackPayload::Metadata,
            "an empty inline buffer is metadata"
        );
        file_info.data = Some(Bytes::from_static(b"x"));
        assert_eq!(rename_data_msgpack_payload(&file_info), MsgpackPayload::InlineObjectData);
    }

    #[test]
    fn every_rename_data_rpc_binds_the_binary_only_inline_body() {
        use crate::cluster::rpc::http_auth::{RPC_CONTENT_SHA256_HEADER, RollingMutationBodyDigest};
        use sha2::{Digest as _, Sha256};

        runtime_sources::ensure_test_rpc_secret();
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let topology = crate::services::notification_sys::configured_fleet_topology_fingerprint()
            .expect("quota renames need the configured fleet topology");
        let inline: Bytes = (0..64 * 1024).map(|index| (index % 251) as u8).collect::<Vec<_>>().into();
        let incarnation = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());

        // (RPC, source volume, metadata marker, incarnation, quota envelope, rolling digest)
        for (rpc, src_volume, marker, bucket_incarnation_id, quota, rolling) in [
            ("RenameData", "tmp", None, Bytes::new(), false, true),
            ("RenameDataAtIncarnation", "tmp", None, incarnation, false, false),
            (
                "RenameDataWithQuotaFence",
                "tmp",
                Some(crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX),
                Bytes::new(),
                true,
                false,
            ),
            (
                "RenameDataWithPoolMetaCas",
                "tmp",
                Some(crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX),
                Bytes::new(),
                false,
                false,
            ),
            (
                "RenameMultipartData",
                crate::disk::RUSTFS_META_MULTIPART_BUCKET,
                None,
                Bytes::new(),
                false,
                false,
            ),
        ] {
            let mut file_info = sample_rename_data_file_info();
            file_info.data = Some(inline.clone());
            if let Some(marker) = marker {
                rustfs_utils::http::metadata_compat::insert_str(&mut file_info.metadata, marker, Uuid::new_v4().to_string());
            }
            assert_eq!(rename_data_msgpack_payload(&file_info), MsgpackPayload::InlineObjectData, "{rpc}");
            // Same flags as `rename_data_observed`.
            let multipart_rename = src_volume == crate::disk::RUSTFS_META_MULTIPART_BUCKET;
            let pool_meta_cas = rustfs_utils::http::metadata_compat::contains_key_str(
                &file_info.metadata,
                crate::disk::POOL_META_NATIVE_CAS_METADATA_SUFFIX,
            );
            let quota_fenced = rustfs_utils::http::metadata_compat::contains_key_str(
                &file_info.metadata,
                crate::disk::QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
            );
            let file_info_bin = Bytes::from(encode_file_info_msgpack(&file_info).expect("FileInfo msgpack"));
            let bound = |omit_json: bool| {
                let mut request = Request::new(RenameDataRequest {
                    bucket_incarnation_id: bucket_incarnation_id.clone(),
                    disk: "http://peer:9000/data".to_string(),
                    src_volume: src_volume.to_string(),
                    src_path: "upload".to_string(),
                    file_info: compat_json(&file_info, &MsgpackSendPolicy::for_test(omit_json)).expect("compat JSON"),
                    dst_volume: "bucket".to_string(),
                    dst_path: "object".to_string(),
                    file_info_bin: file_info_bin.clone(),
                    scanner_publication_lease_token: Bytes::new(),
                });
                bind_rename_data_request_body(&mut request, multipart_rename, pool_meta_cas, quota_fenced)
                    .unwrap_or_else(|err| panic!("{rpc} body must bind: {err}"));
                let canonical = rustfs_protos::canonical_rename_data_request_body(request.get_ref()).expect("canonical body");
                let canonical = if quota {
                    rustfs_protos::canonical_quota_mutation_request_body(&topology, &canonical).expect("quota envelope")
                } else {
                    canonical
                };
                let digest = request
                    .metadata()
                    .get(RPC_CONTENT_SHA256_HEADER)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_else(|| panic!("{rpc} must carry a body digest"))
                    .to_owned();
                assert_eq!(
                    digest,
                    hex_simd::encode_to_string(Sha256::digest(&canonical), hex_simd::AsciiCase::Lower),
                    "{rpc}"
                );
                assert_eq!(request.extensions().get::<RollingMutationBodyDigest>().is_some(), rolling, "{rpc}");
                (request.into_inner(), digest)
            };

            let (binary_only, binary_digest) = bound(true);
            let (dual_write, dual_digest) = bound(false);
            assert!(binary_only.file_info.is_empty(), "{rpc} must omit JSON for a proven peer");
            assert!(!dual_write.file_info.is_empty(), "{rpc} keeps JSON otherwise");
            assert_ne!(binary_digest, dual_digest, "{rpc}: the digest covers the encoding actually sent");
            let decoded: FileInfo =
                decode_msgpack_or_json(&binary_only.file_info_bin, &binary_only.file_info, "FileInfo").expect("binary FileInfo");
            assert_eq!(decoded.data.as_deref(), Some(&inline[..]), "{rpc} carries the inline data once");
        }
    }

    #[test]
    fn delete_options_named_wire_preserves_rollback_and_legacy_marker_fields() {
        #[derive(Debug, serde::Serialize, serde::Deserialize, PartialEq)]
        struct LegacyDeleteOptions {
            recursive: bool,
            immediate: bool,
            undo_write: bool,
            #[serde(default)]
            undo_delete: bool,
            old_data_dir: Option<Uuid>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            expected_delete_marker: Option<rustfs_filemeta::MetaDeleteMarker>,
        }
        let transaction = Uuid::new_v4();
        let mut marker = FileInfo {
            deleted: true,
            version_id: Some(Uuid::new_v4()),
            mod_time: Some(::time::OffsetDateTime::now_utc()),
            ..Default::default()
        };
        marker.set_delete_marker_incarnation(Uuid::new_v4());
        let marker = rustfs_filemeta::MetaDeleteMarker::from(marker);
        for expected_delete_marker in [None, Some(marker)] {
            for (undo_write, undo_delete) in [(true, false), (false, true)] {
                let legacy = LegacyDeleteOptions {
                    recursive: false,
                    immediate: false,
                    undo_write,
                    undo_delete,
                    old_data_dir: Some(transaction),
                    expected_delete_marker: expected_delete_marker.clone(),
                };
                // Older senders use positional arrays. Their unchanged field prefix and
                // missing optional fields must also decode on the named-map sender's peer.
                for (encoding, payload) in [
                    ("positional", rmp_serde::to_vec(&legacy).expect("encode legacy positional options")),
                    ("named", rmp_serde::to_vec_named(&legacy).expect("encode legacy named options")),
                ] {
                    let decoded: DeleteOptions = rmp_serde::from_slice(&payload).expect("decode legacy options on current peer");
                    assert_eq!(decoded.undo_write, undo_write, "{encoding} undo-write flag");
                    assert_eq!(decoded.undo_delete, undo_delete, "{encoding} undo-delete flag");
                    assert_eq!(decoded.old_data_dir, Some(transaction), "{encoding} transaction UUID");
                    assert_eq!(decoded.expected_delete_marker, expected_delete_marker, "{encoding} marker precondition");
                    assert!(decoded.delete_recovery_bucket_incarnation.is_none(), "{encoding} omitted incarnation");
                    assert!(!decoded.recoverable_delete, "{encoding} omitted recovery flag");
                }
                for incarnation in [None, Some(Uuid::new_v4())] {
                    let current = DeleteOptions {
                        undo_write,
                        undo_delete,
                        old_data_dir: Some(transaction),
                        expected_delete_marker: expected_delete_marker.clone(),
                        delete_recovery_bucket_incarnation: incarnation,
                        recoverable_delete: true,
                        ..Default::default()
                    };
                    let payload = encode_delete_options_msgpack(&current).expect("encode current named options");
                    let decoded: DeleteOptions = rmp_serde::from_slice(&payload).expect("decode current options on current peer");
                    assert_eq!(decoded.undo_write, undo_write);
                    assert_eq!(decoded.undo_delete, undo_delete);
                    assert_eq!(decoded.old_data_dir, Some(transaction));
                    assert_eq!(decoded.expected_delete_marker, expected_delete_marker);
                    assert_eq!(decoded.delete_recovery_bucket_incarnation, incarnation);
                    assert!(decoded.recoverable_delete);
                    let decoded: LegacyDeleteOptions =
                        rmp_serde::from_slice(&payload).expect("decode current options on legacy peer");
                    assert_eq!(decoded, legacy, "unknown recovery fields cannot shift rollback or marker values");
                }
            }
        }
    }

    #[test]
    fn audited_replica_metadata_rpc_preserves_optional_fields_and_legacy_encoding() {
        use rustfs_filemeta::{ReplicaMetadataChange, ReplicaMetadataPatch, ReplicaMetadataPatchPhase};

        let mut opts = UpdateMetadataOpts::default();
        assert_eq!(
            encode_update_metadata_options_msgpack(&opts).expect("encode ordinary metadata options"),
            encode_msgpack(&opts).expect("encode the established positional format")
        );
        let data_dir = Uuid::new_v4();
        let mod_time = ::time::OffsetDateTime::now_utc();
        opts.audited_replica_patch = Some(Box::new(ReplicaMetadataPatch {
            data_dir,
            mod_time,
            expected_metadata: Default::default(),
            expected_checksum: Some(Bytes::from_static(&[8, 1, 2, 3, 4])),
            change: ReplicaMetadataChange::Tags {
                encoded: "team=storage".to_owned(),
                authored_timestamp: "2026-01-01T00:00:00Z".to_owned(),
            },
            phase: ReplicaMetadataPatchPhase::Validate,
        }));
        let payload = encode_update_metadata_options_msgpack(&opts).expect("encode audited metadata options");
        let decoded: UpdateMetadataOpts = rmp_serde::from_slice(&payload).expect("decode audited options on the disk");
        assert!(decoded.transition_reconcile.is_none());
        let patch = decoded.audited_replica_patch.expect("audited patch occupies its own field");
        assert_eq!(patch.data_dir, data_dir);
        assert_eq!(patch.mod_time, mod_time);
        assert_eq!(patch.expected_checksum, Some(Bytes::from_static(&[8, 1, 2, 3, 4])));
        assert_eq!(patch.phase, ReplicaMetadataPatchPhase::Validate);
        assert!(matches!(patch.change, ReplicaMetadataChange::Tags { encoded, .. } if encoded == "team=storage"));
    }

    #[test]
    fn malformed_nonempty_delete_options_do_not_fall_back_to_json() {
        let options = DeleteOptions {
            undo_write: true,
            old_data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let json = serde_json::to_string(&options).expect("valid compatibility JSON");
        assert!(decode_msgpack_or_json::<DeleteOptions>(&[0xc1], &json, "DeleteOptions").is_err());
        let decoded: DeleteOptions =
            decode_msgpack_or_json(&[], &json, "DeleteOptions").expect("absent MessagePack permits JSON compatibility");
        assert!(decoded.undo_write);
        assert_eq!(decoded.old_data_dir, options.old_data_dir);
    }

    #[test]
    fn delete_versions_response_preserves_typed_item_errors() {
        let errors = decode_delete_versions_errors(
            DeleteVersionsResponse {
                success: true,
                errors: vec!["file not found".to_string(), String::new()],
                error: None,
                item_errors: vec![
                    rustfs_protos::proto_gen::node_service::Error {
                        code: DiskError::FileNotFound.to_u32(),
                        error_info: "file not found".to_string(),
                    },
                    rustfs_protos::proto_gen::node_service::Error::default(),
                ],
            },
            2,
        );

        assert!(matches!(errors.as_slice(), [Some(DiskError::FileNotFound), None]));
    }

    #[test]
    fn delete_versions_response_accepts_legacy_string_errors() {
        let errors = decode_delete_versions_errors(
            DeleteVersionsResponse {
                success: true,
                errors: vec!["legacy error".to_string(), String::new()],
                error: None,
                item_errors: Vec::new(),
            },
            2,
        );

        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0].as_ref().map(ToString::to_string).as_deref(), Some("io error legacy error"));
        assert!(errors[1].is_none());
    }

    #[test]
    fn delete_versions_response_rejects_misaligned_item_errors() {
        let errors = decode_delete_versions_errors(
            DeleteVersionsResponse {
                success: true,
                errors: vec!["file not found".to_string()],
                error: None,
                item_errors: vec![rustfs_protos::proto_gen::node_service::Error {
                    code: DiskError::FileNotFound.to_u32(),
                    error_info: "file not found".to_string(),
                }],
            },
            2,
        );

        assert_eq!(errors.len(), 2);
        assert!(errors.iter().all(Option::is_some));
    }

    #[test]
    fn disk_mutation_digest_marks_rolling_compatibility() {
        let mut request = Request::new(());

        attach_mutation_body_digest(&mut request, Ok(b"canonical disk mutation".to_vec()), "WriteAll")
            .expect("disk mutation digest must be attached");

        assert!(
            request
                .extensions()
                .get::<crate::cluster::rpc::http_auth::RollingMutationBodyDigest>()
                .is_some(),
            "remote-disk mutations must reach the cache-free compatibility gate"
        );
    }

    // `#[serial(internode_metrics)]` marks every test that observes
    // `global_internode_metrics()`. Those counters are a process-wide singleton:
    // some of these tests snapshot a counter, run one decode, and assert on the
    // delta, while others deliberately record decode errors or call
    // `reset_internode_metrics_for_test()`. Run concurrently in one process they
    // corrupt each other's deltas — a sibling's error bumps the "no decode error"
    // assertion off zero, and a sibling's reset can drive an `after > before`
    // assertion backwards.
    //
    // The marker only takes effect under the `cargo test` fallback; nextest
    // already isolates each test in its own process, so every test there gets its
    // own copy of the counters (see `docs/testing/README.md`). Any new test that
    // reads or mutates the global internode metrics belongs in this group.

    #[test]
    fn snapshot_lease_response_requires_current_protocol_and_valid_token() {
        let token = SnapshotLeaseToken::new();
        let response = SnapshotLeaseResponse {
            success: true,
            token: token.as_bytes().to_vec().into(),
            protocol_version: SNAPSHOT_LEASE_PROTOCOL_VERSION,
            error: None,
        };
        assert_eq!(snapshot_lease_token_from_response(response).unwrap(), token);

        let incompatible = SnapshotLeaseResponse {
            success: true,
            token: token.as_bytes().to_vec().into(),
            protocol_version: SNAPSHOT_LEASE_PROTOCOL_VERSION + 1,
            error: None,
        };
        assert!(snapshot_lease_token_from_response(incompatible).is_err());

        let malformed = SnapshotLeaseResponse {
            success: true,
            token: Bytes::from_static(b"not-a-uuid"),
            protocol_version: SNAPSHOT_LEASE_PROTOCOL_VERSION,
            error: None,
        };
        assert!(snapshot_lease_token_from_response(malformed).is_err());
    }

    #[test]
    fn list_volumes_decode_rejects_a_malformed_entry() {
        let valid = serde_json::to_string(&VolumeInfo {
            name: "bucket".to_string(),
            created: None,
        })
        .expect("volume info should serialize");
        let err = decode_volume_infos(vec![valid, "{".to_string()])
            .expect_err("a malformed volume entry must fail the complete response");

        assert!(err.to_string().contains("entry 1"));
    }

    #[test]
    fn decoded_remote_metadata_rejects_default_like_delete_marker() {
        let forged = FileInfo {
            deleted: true,
            ..Default::default()
        };
        assert!(matches!(validate_decoded_file_info(&forged), Err(DiskError::FileCorrupt)));

        let marker = FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            deleted: true,
            mod_time: Some(::time::OffsetDateTime::now_utc()),
            ..Default::default()
        };
        validate_decoded_file_info(&marker).expect("canonical remote delete marker should validate");
    }

    #[derive(Clone, Default)]
    struct CapturedLogs {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    struct CapturedLogWriter {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl CapturedLogs {
        fn lines(&self) -> Vec<Value> {
            let buffer = self
                .buffer
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .clone();
            String::from_utf8(buffer)
                .expect("captured logs should be valid UTF-8")
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).expect("captured log line should be valid JSON"))
                .collect()
        }
    }

    impl Write for CapturedLogWriter {
        fn write(&mut self, buf: &[u8]) -> std_io::Result<usize> {
            self.buffer
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std_io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'a self) -> Self::Writer {
            CapturedLogWriter {
                buffer: Arc::clone(&self.buffer),
            }
        }
    }

    #[derive(Debug, Clone)]
    enum RecordedTransportCall {
        Read(ReadStreamRequest),
        Write(WriteStreamRequest),
        WalkDir(WalkDirStreamRequest),
        NsScanner(NsScannerStreamRequest),
        NsScannerProbe(NsScannerCapabilityRequest),
    }

    #[derive(Debug, Clone)]
    struct RecordingInternodeDataTransport {
        calls: Arc<StdMutex<Vec<RecordedTransportCall>>>,
        ns_scanner_probe_status: Arc<StdMutex<Option<u16>>>,
        ns_scanner_generation_support: Arc<StdMutex<Option<bool>>>,
        ns_scanner_checkpoint_support: Arc<StdMutex<Option<bool>>>,
    }

    impl Default for RecordingInternodeDataTransport {
        fn default() -> Self {
            Self {
                calls: Arc::default(),
                ns_scanner_probe_status: Arc::default(),
                ns_scanner_generation_support: Arc::new(StdMutex::new(Some(true))),
                ns_scanner_checkpoint_support: Arc::new(StdMutex::new(Some(true))),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct AuthenticatedReadPeer {
        audience: String,
        disk_info_calls: Arc<AtomicU32>,
        reject_disk_info_call: Arc<AtomicU32>,
        read_all_calls: Arc<AtomicU32>,
        rename_batch_calls: Arc<AtomicU32>,
        rename_batch_disks: Arc<StdMutex<Vec<String>>>,
        rename_batch_result_limit: Arc<StdMutex<Option<usize>>>,
        serve_rename_data: Arc<AtomicBool>,
        rename_data_disks: Arc<StdMutex<Vec<String>>>,
        rename_data_reply_gate: Arc<StdMutex<Option<Arc<TestFormatReadGate>>>>,
        object_read_all_disks: Arc<StdMutex<Vec<String>>>,
        format_data: Bytes,
        read_all_data: Bytes,
        fail_format_reads: Arc<AtomicBool>,
        next_format_read_gate: Arc<StdMutex<Option<Arc<TestFormatReadGate>>>>,
        batch_prepare_gate: Arc<StdMutex<Option<Arc<TestFormatReadGate>>>>,
        bounded_discovery: Arc<StdMutex<Option<Arc<TestBoundedDiscovery>>>>,
        verify_disk: Arc<StdMutex<Option<crate::disk::DiskStore>>>,
        unsupported_methods: Arc<StdMutex<Vec<String>>>,
    }

    #[derive(Debug)]
    struct TestBoundedDiscovery {
        disk: Arc<crate::disk::local::LocalDisk>,
        response_gate: TestFormatReadGate,
        residue_disk: Option<Uuid>,
        prefix_discovery: bool,
    }

    #[derive(Debug, Default)]
    struct TestFormatReadGate {
        prepare_deadline: bool,
        entered: tokio::sync::Notify,
        release: CancellationToken,
    }

    impl AuthenticatedReadPeer {
        fn new(audience: String, format_data: Bytes, read_all_data: Bytes) -> Self {
            Self {
                audience,
                disk_info_calls: Arc::new(AtomicU32::new(0)),
                reject_disk_info_call: Arc::default(),
                read_all_calls: Arc::new(AtomicU32::new(0)),
                rename_batch_calls: Arc::new(AtomicU32::new(0)),
                rename_batch_disks: Arc::default(),
                rename_batch_result_limit: Arc::default(),
                serve_rename_data: Arc::default(),
                rename_data_disks: Arc::default(),
                rename_data_reply_gate: Arc::default(),
                object_read_all_disks: Arc::default(),
                format_data,
                read_all_data,
                fail_format_reads: Arc::default(),
                next_format_read_gate: Arc::default(),
                batch_prepare_gate: Arc::default(),
                bounded_discovery: Arc::default(),
                verify_disk: Arc::default(),
                unsupported_methods: Arc::default(),
            }
        }

        fn pause_next_format_read(&self) -> Arc<TestFormatReadGate> {
            let gate = Arc::new(TestFormatReadGate::default());
            *self.next_format_read_gate.lock().expect("format gate lock poisoned") = Some(Arc::clone(&gate));
            gate
        }

        fn disk_info_calls(&self) -> u32 {
            self.disk_info_calls.load(Ordering::Acquire)
        }

        fn read_all_calls(&self) -> u32 {
            self.read_all_calls.load(Ordering::Acquire)
        }

        fn serve_rename_batch_results(&self, limit: usize) {
            *self
                .rename_batch_result_limit
                .lock()
                .expect("rename batch result limit lock poisoned") = Some(limit);
        }

        fn rename_batch_calls(&self) -> u32 {
            self.rename_batch_calls.load(Ordering::Acquire)
        }

        fn rename_batch_disks(&self) -> Vec<String> {
            self.rename_batch_disks
                .lock()
                .expect("rename batch disks lock poisoned")
                .clone()
        }

        fn serve_rename_data(&self) {
            self.serve_rename_data.store(true, Ordering::Release);
        }

        fn legacy_epoch_proof<T>(&self, request: &Request<T>) -> tonic::metadata::MetadataMap {
            let headers = request.metadata().clone().into_headers();
            let challenge = crate::cluster::rpc::tonic_boot_epoch_challenge(&headers)
                .expect("valid test epoch challenge")
                .expect("signed client must send a challenge");
            let proof = crate::cluster::rpc::tonic_boot_epoch_response_headers(&self.audience, challenge)
                .expect("legacy peer boot epoch proof");
            tonic::metadata::MetadataMap::from_headers(proof)
        }

        fn rename_data_disks(&self) -> Vec<String> {
            self.rename_data_disks
                .lock()
                .expect("rename data disks lock poisoned")
                .clone()
        }

        fn object_read_all_disks(&self) -> Vec<String> {
            self.object_read_all_disks
                .lock()
                .expect("object read_all disk list lock poisoned")
                .clone()
        }

        fn verify_auth<T>(&self, request: &Request<T>, path: &str) -> std::result::Result<(), Status> {
            let headers = request.metadata().clone().into_headers();
            crate::cluster::rpc::verify_tonic_rpc_signature(&self.audience, path, &headers)
                .map_err(|err| Status::unauthenticated(err.to_string()))
        }
    }

    #[derive(Clone, Debug)]
    struct AuthenticatedReadPeerService {
        peer: AuthenticatedReadPeer,
    }

    impl NamedService for AuthenticatedReadPeerService {
        const NAME: &'static str = "node_service.NodeService";
    }

    impl<B> tower::Service<http::Request<B>> for AuthenticatedReadPeerService
    where
        B: HttpBody + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<B>) -> Self::Future {
            match request.uri().path() {
                "/node_service.NodeService/RenameData" if self.peer.serve_rename_data.load(Ordering::Acquire) => {
                    #[derive(Clone)]
                    struct RenameDataSvc(AuthenticatedReadPeer);

                    impl tonic::server::UnaryService<RenameDataRequest> for RenameDataSvc {
                        type Response = rustfs_protos::proto_gen::node_service::RenameDataResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;

                        fn call(&mut self, request: Request<RenameDataRequest>) -> Self::Future {
                            let peer = self.0.clone();
                            Box::pin(async move {
                                peer.verify_auth(&request, "/node_service.NodeService/RenameData")?;
                                let canonical_body = rustfs_protos::canonical_rename_data_request_body(request.get_ref())
                                    .map_err(|_| Status::invalid_argument("rename data body length"))?;
                                crate::cluster::rpc::verify_tonic_mutation_body_digest(&request, &canonical_body)
                                    .map_err(|_| Status::permission_denied("rename data body digest"))?;
                                let proof = peer.legacy_epoch_proof(&request);
                                let request = request.into_inner();
                                serde_json::from_str::<FileInfo>(&request.file_info)
                                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                                peer.rename_data_disks
                                    .lock()
                                    .expect("rename data disks lock poisoned")
                                    .push(request.disk);
                                let gate = peer.rename_data_reply_gate.lock().expect("rename reply gate lock").take();
                                if let Some(gate) = gate {
                                    gate.entered.notify_one();
                                    gate.release.cancelled().await;
                                }
                                let payload = serde_json::to_string(&RenameDataResp {
                                    sign: Some(vec![1]),
                                    ..Default::default()
                                })
                                .map_err(|error| Status::internal(error.to_string()))?;
                                let mut response = Response::new(rustfs_protos::proto_gen::node_service::RenameDataResponse {
                                    success: true,
                                    rename_data_resp: payload,
                                    error: None,
                                    rename_data_resp_bin: Bytes::new(),
                                });
                                *response.metadata_mut() = proof;
                                Ok(response)
                            })
                        }
                    }

                    let peer = self.peer.clone();
                    Box::pin(async move {
                        let method = RenameDataSvc(peer);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec);
                        Ok(grpc.unary(method, request).await)
                    })
                }
                "/node_service.NodeService/RenameDataBatch" => {
                    type RenameBatchStream = Pin<
                        Box<dyn futures_util::Stream<Item = std::result::Result<RenameDataBatchResult, Status>> + Send + 'static>,
                    >;

                    #[derive(Clone)]
                    struct RenameDataBatchSvc(AuthenticatedReadPeer);

                    impl tonic::server::ServerStreamingService<RenameDataBatchRequest> for RenameDataBatchSvc {
                        type Response = RenameDataBatchResult;
                        type ResponseStream = RenameBatchStream;
                        type Future =
                            Pin<Box<dyn Future<Output = std::result::Result<Response<Self::ResponseStream>, Status>> + Send>>;

                        fn call(&mut self, request: Request<RenameDataBatchRequest>) -> Self::Future {
                            let peer = self.0.clone();
                            Box::pin(async move {
                                peer.rename_batch_calls.fetch_add(1, Ordering::AcqRel);
                                peer.rename_batch_disks
                                    .lock()
                                    .expect("rename batch disks lock poisoned")
                                    .extend(request.get_ref().items.iter().map(|item| item.disk.clone()));
                                let Some(limit) = *peer
                                    .rename_batch_result_limit
                                    .lock()
                                    .expect("rename batch result limit lock poisoned")
                                else {
                                    let message = "test peer does not support rename batch";
                                    if peer.serve_rename_data.load(Ordering::Acquire) {
                                        return Err(Status::with_metadata(
                                            Code::Unimplemented,
                                            message,
                                            peer.legacy_epoch_proof(&request),
                                        ));
                                    }
                                    return Err(Status::unimplemented(message));
                                };
                                peer.verify_auth(&request, "/node_service.NodeService/RenameDataBatch")?;
                                let canonical_body = rustfs_protos::canonical_rename_data_batch_request_body(request.get_ref())
                                    .map_err(|_| Status::invalid_argument("rename batch body length"))?;
                                crate::cluster::rpc::verify_tonic_canonical_body_digest(&request, &canonical_body)
                                    .map_err(|_| Status::permission_denied("rename batch body digest"))?;
                                let responses = request
                                    .into_inner()
                                    .items
                                    .into_iter()
                                    .rev()
                                    .take(limit)
                                    .map(|item| {
                                        let response = RenameDataResp {
                                            sign: Some(item.item_index.to_be_bytes().to_vec()),
                                            ..Default::default()
                                        };
                                        let payload = rmp_serde::to_vec_named(&response)
                                            .map_err(|error| Status::internal(error.to_string()))?;
                                        Ok(RenameDataBatchResult {
                                            item_index: item.item_index,
                                            success: true,
                                            error: None,
                                            rename_data_resp_msgpack: payload.into(),
                                        })
                                    })
                                    .collect::<Vec<_>>();
                                Ok(Response::new(Box::pin(tokio_stream::iter(responses)) as RenameBatchStream))
                            })
                        }
                    }

                    let peer = self.peer.clone();
                    Box::pin(async move {
                        let method = RenameDataBatchSvc(peer);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec);
                        Ok(grpc.server_streaming(method, request).await)
                    })
                }
                "/node_service.NodeService/DiskInfo" => {
                    #[derive(Clone)]
                    struct DiskInfoSvc(AuthenticatedReadPeer);

                    impl tonic::server::UnaryService<DiskInfoRequest> for DiskInfoSvc {
                        type Response = DiskInfoResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;

                        fn call(&mut self, request: Request<DiskInfoRequest>) -> Self::Future {
                            let peer = self.0.clone();
                            Box::pin(async move {
                                peer.verify_auth(&request, "/node_service.NodeService/DiskInfo")?;
                                let request = request.into_inner();
                                let opts = serde_json::from_str::<DiskInfoOptions>(&request.opts)
                                    .map_err(|err| Status::invalid_argument(err.to_string()))?;
                                if !opts.noop {
                                    return Err(Status::invalid_argument("recovery probe must use noop disk_info"));
                                }
                                let call = peer.disk_info_calls.fetch_add(1, Ordering::AcqRel) + 1;
                                if call == peer.reject_disk_info_call.load(Ordering::Acquire) {
                                    return Ok(Response::new(DiskInfoResponse {
                                        success: false,
                                        disk_info: String::new(),
                                        error: Some(DiskError::FaultyDisk.into()),
                                    }));
                                }
                                let disk_info = serde_json::to_string(&DiskInfo {
                                    total: 1,
                                    free: 1,
                                    endpoint: request.disk,
                                    ..Default::default()
                                })
                                .map_err(|err| Status::internal(err.to_string()))?;
                                Ok(Response::new(DiskInfoResponse {
                                    success: true,
                                    disk_info,
                                    error: None,
                                }))
                            })
                        }
                    }

                    let peer = self.peer.clone();
                    Box::pin(async move {
                        let method = DiskInfoSvc(peer);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec);
                        Ok(grpc.unary(method, request).await)
                    })
                }
                "/node_service.NodeService/ReadVersion"
                    if self.peer.verify_disk.lock().expect("verification fixture").is_some() =>
                {
                    struct ReadVersionSvc(AuthenticatedReadPeer);
                    impl tonic::server::UnaryService<ReadVersionRequest> for ReadVersionSvc {
                        type Response = rustfs_protos::proto_gen::node_service::ReadVersionResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;

                        fn call(&mut self, request: Request<ReadVersionRequest>) -> Self::Future {
                            let peer = self.0.clone();
                            Box::pin(async move {
                                peer.verify_auth(&request, "/node_service.NodeService/ReadVersion")?;
                                let req = request.into_inner();
                                let disk = peer.verify_disk.lock().expect("verification fixture").clone().expect("disk");
                                let opts = rmp_serde::from_slice(&req.opts_bin).expect("read options");
                                let mut response = Self::Response::default();
                                match disk.read_version("", &req.volume, &req.path, &req.version_id, &opts).await {
                                    Ok(fi) => {
                                        response.success = true;
                                        response.file_info_bin = encode_file_info_msgpack(&fi).expect("encode file info").into();
                                    }
                                    Err(err) => response.error = Some(err.into()),
                                }
                                Ok(Response::new(response))
                            })
                        }
                    }
                    let method = ReadVersionSvc(self.peer.clone());
                    Box::pin(async move {
                        Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                            .unary(method, request)
                            .await)
                    })
                }
                "/node_service.NodeService/VerifyFile" => {
                    struct VerifySvc(AuthenticatedReadPeer);
                    impl tonic::server::UnaryService<VerifyFileRequest> for VerifySvc {
                        type Response = rustfs_protos::proto_gen::node_service::VerifyFileResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;
                        fn call(&mut self, request: Request<VerifyFileRequest>) -> Self::Future {
                            let peer = self.0.clone();
                            Box::pin(async move {
                                peer.verify_auth(&request, "/node_service.NodeService/VerifyFile")?;
                                let request = request.into_inner();
                                let disk = peer
                                    .verify_disk
                                    .lock()
                                    .expect("verification fixture")
                                    .clone()
                                    .expect("verification disk");
                                let fi: FileInfo = serde_json::from_str(&request.file_info).expect("verification layout");
                                assert!(fi.data.is_none());
                                let result = disk
                                    .verify_file(&request.volume, &request.path, &fi)
                                    .await
                                    .expect("disk verification");
                                Ok(Response::new(Self::Response {
                                    success: true,
                                    check_parts_resp: serde_json::to_string(&result).expect("verification result"),
                                    error: None,
                                }))
                            })
                        }
                    }
                    let method = VerifySvc(self.peer.clone());
                    Box::pin(async move {
                        Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                            .unary(method, request)
                            .await)
                    })
                }
                "/node_service.NodeService/RecoverDeleteTransaction"
                    if self.peer.batch_prepare_gate.lock().expect("batch prepare fixture").is_some() =>
                {
                    struct BatchPrepareSvc(Arc<TestFormatReadGate>);
                    impl tonic::server::UnaryService<RecoverDeleteTransactionRequest> for BatchPrepareSvc {
                        type Response = rustfs_protos::proto_gen::node_service::RecoverDeleteTransactionResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;
                        fn call(&mut self, request: Request<RecoverDeleteTransactionRequest>) -> Self::Future {
                            let gate = Arc::clone(&self.0);
                            Box::pin(async move {
                                let request = request.into_inner();
                                let operation: DeleteRecoveryRpcOperation =
                                    rustfs_protos::decode_delete_recovery_payload(&request.operation)
                                        .map_err(|_| Status::invalid_argument("invalid recovery operation"))?;
                                if let DeleteRecoveryRpcOperation::ApplyVersions { versions, .. } = operation {
                                    if gate.prepare_deadline {
                                        assert_eq!(versions.len(), 25);
                                        return Err(Status::deadline_exceeded("injected batch prepare timeout"));
                                    }
                                    assert_eq!(versions.len(), 1_000);
                                    assert_eq!(request.protocol_version, BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION);
                                    gate.entered.notify_one();
                                    gate.release.cancelled().await;
                                    let mut errors = vec![None; versions.len()];
                                    errors[999] = Some(DiskError::FileNotFound.to_u32());
                                    let result = rmp_serde::to_vec_named(&DeleteRecoveryRpcReply::AppliedVersions(errors))
                                        .expect("encode batch reply");
                                    return Ok(Response::new(Self::Response {
                                        success: true,
                                        protocol_version: request.protocol_version,
                                        result: result.into(),
                                        error: None,
                                    }));
                                }
                                gate.release.cancelled().await;
                                Err(Status::invalid_argument("unexpected recovery operation"))
                            })
                        }
                    }

                    let gate = self
                        .peer
                        .batch_prepare_gate
                        .lock()
                        .expect("batch prepare fixture")
                        .clone()
                        .expect("gate");
                    Box::pin(async move {
                        let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
                        Ok(grpc.unary(BatchPrepareSvc(gate), request).await)
                    })
                }
                "/node_service.NodeService/RecoverDeleteTransaction"
                    if self.peer.bounded_discovery.lock().expect("bounded fixture").is_some() =>
                {
                    #[derive(Clone)]
                    struct BoundedSvc(Arc<TestBoundedDiscovery>);
                    impl tonic::server::UnaryService<RecoverDeleteTransactionRequest> for BoundedSvc {
                        type Response = rustfs_protos::proto_gen::node_service::RecoverDeleteTransactionResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;
                        fn call(&mut self, request: Request<RecoverDeleteTransactionRequest>) -> Self::Future {
                            let fixture = Arc::clone(&self.0);
                            Box::pin(async move {
                                let request = request.into_inner();
                                let operation: DeleteRecoveryRpcOperation =
                                    rustfs_protos::decode_delete_recovery_payload(&request.operation)
                                        .map_err(|_| Status::invalid_argument("invalid bounded request"))?;
                                let reply = match (fixture.residue_disk, operation) {
                                    (None, DeleteRecoveryRpcOperation::DiscoverPrefix { prefix, cursor, limit }) => {
                                        if !fixture.prefix_discovery {
                                            return Err(Status::invalid_argument("invalid delete recovery operation"));
                                        }
                                        DeleteRecoveryRpcReply::Discovered(
                                            fixture
                                                .disk
                                                .discover_delete_prefix_transactions(&request.volume, &prefix, cursor, limit)
                                                .await
                                                .map_err(|_| Status::internal("prefix discovery failed"))?,
                                        )
                                    }
                                    (None, DeleteRecoveryRpcOperation::Discover { object, cursor, limit }) => {
                                        DeleteRecoveryRpcReply::Discovered(
                                            fixture
                                                .disk
                                                .discover_delete_transactions(&request.volume, object.as_deref(), cursor, limit)
                                                .await
                                                .map_err(|_| Status::internal("legacy discovery failed"))?,
                                        )
                                    }
                                    (None, DeleteRecoveryRpcOperation::DiscoverBounded { object, max_entries }) => {
                                        DeleteRecoveryRpcReply::DiscoveredBounded(
                                            fixture
                                                .disk
                                                .discover_delete_transactions_bounded(&request.volume, &object, max_entries)
                                                .await
                                                .map_err(|_| Status::internal("bounded discovery failed"))?,
                                        )
                                    }
                                    (
                                        Some(expected),
                                        DeleteRecoveryRpcOperation::ReadResidueOnDisk {
                                            object,
                                            disk_id,
                                            transaction: None,
                                            max_entries: 4096,
                                        },
                                    ) if disk_id == expected => DeleteRecoveryRpcReply::DiscoveredBounded(
                                        fixture
                                            .disk
                                            .discover_delete_transactions_bounded(&request.volume, &object, 4096)
                                            .await
                                            .map_err(|_| Status::internal("bounded discovery failed"))?,
                                    ),
                                    _ => return Err(Status::invalid_argument("unexpected fallback or budget")),
                                };
                                // Lose the response only after the real disk operation has completed.
                                fixture.response_gate.entered.notify_one();
                                fixture.response_gate.release.cancelled().await;
                                let result =
                                    rmp_serde::to_vec_named(&reply).map_err(|_| Status::internal("encode discovery reply"))?;
                                Ok(Response::new(rustfs_protos::proto_gen::node_service::RecoverDeleteTransactionResponse {
                                    success: true,
                                    protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
                                    result: result.into(),
                                    error: None,
                                }))
                            })
                        }
                    }
                    let fixture = self
                        .peer
                        .bounded_discovery
                        .lock()
                        .expect("bounded fixture")
                        .clone()
                        .expect("configured fixture");
                    Box::pin(async move {
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec);
                        Ok(grpc.unary(BoundedSvc(fixture), request).await)
                    })
                }
                "/node_service.NodeService/ReadAll" => {
                    #[derive(Clone)]
                    struct ReadAllSvc(AuthenticatedReadPeer);

                    impl tonic::server::UnaryService<ReadAllRequest> for ReadAllSvc {
                        type Response = ReadAllResponse;
                        type Future = Pin<Box<dyn Future<Output = std::result::Result<Response<Self::Response>, Status>> + Send>>;

                        fn call(&mut self, request: Request<ReadAllRequest>) -> Self::Future {
                            let peer = self.0.clone();
                            Box::pin(async move {
                                peer.verify_auth(&request, "/node_service.NodeService/ReadAll")?;
                                let request = request.into_inner();
                                let is_format_read = request.volume == crate::disk::RUSTFS_META_BUCKET
                                    && request.path == crate::disk::FORMAT_CONFIG_FILE;
                                let disk = request.disk;
                                peer.read_all_calls.fetch_add(1, Ordering::AcqRel);
                                let data = if is_format_read {
                                    let gate = peer.next_format_read_gate.lock().expect("format gate lock poisoned").take();
                                    if let Some(gate) = gate {
                                        gate.entered.notify_one();
                                        gate.release.cancelled().await;
                                    }
                                    if peer.fail_format_reads.load(Ordering::Acquire) {
                                        return Err(Status::unavailable("format read temporarily unavailable"));
                                    }
                                    peer.format_data.clone()
                                } else {
                                    peer.object_read_all_disks
                                        .lock()
                                        .expect("object read_all disk list lock poisoned")
                                        .push(disk);
                                    peer.read_all_data.clone()
                                };
                                Ok(Response::new(ReadAllResponse {
                                    success: true,
                                    data,
                                    error: None,
                                }))
                            })
                        }
                    }

                    let peer = self.peer.clone();
                    Box::pin(async move {
                        let method = ReadAllSvc(peer);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec);
                        Ok(grpc.unary(method, request).await)
                    })
                }
                _ => {
                    self.peer
                        .unsupported_methods
                        .lock()
                        .expect("unsupported method list lock")
                        .push(request.uri().path().to_owned());
                    Box::pin(async move {
                        let mut response = http::Response::new(tonic::body::Body::default());
                        let headers = response.headers_mut();
                        headers.insert(tonic::Status::GRPC_STATUS, (tonic::Code::Unimplemented as i32).into());
                        headers.insert(http::header::CONTENT_TYPE, tonic::metadata::GRPC_CONTENT_TYPE);
                        Ok(response)
                    })
                }
            }
        }
    }

    struct TestGrpcPeer {
        addr: String,
        peer: AuthenticatedReadPeer,
        shutdown: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    impl TestGrpcPeer {
        async fn spawn(format_data: Bytes, read_all_data: Bytes) -> Option<Self> {
            let listener = match TcpListener::bind("127.0.0.1:0").await {
                Ok(listener) => listener,
                Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
                Err(err) => panic!("test gRPC listener should bind: {err}"),
            };
            let socket_addr = listener.local_addr().expect("listener local address should be available");
            let addr = format!("http://{socket_addr}");
            let audience = crate::cluster::rpc::normalize_tonic_rpc_audience(&socket_addr.to_string())
                .expect("test audience should normalize");
            let peer = AuthenticatedReadPeer::new(audience, format_data, read_all_data);
            let service = AuthenticatedReadPeerService { peer: peer.clone() };
            let shutdown = CancellationToken::new();
            let shutdown_for_task = shutdown.clone();
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            let task = tokio::spawn(async move {
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming_shutdown(incoming, shutdown_for_task.cancelled_owned())
                    .await
                    .expect("test gRPC peer should serve");
            });

            Some(Self {
                addr,
                peer,
                shutdown,
                task,
            })
        }

        async fn stop(self) {
            self.shutdown.cancel();
            let _ = self.task.await;
        }
    }

    pub(crate) struct RenameBatchFallbackPeer(TestGrpcPeer);

    impl RenameBatchFallbackPeer {
        pub(crate) async fn spawn() -> Self {
            let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
                .await
                .expect("rename fallback peer must bind");
            peer.peer.serve_rename_data();
            Self(peer)
        }

        pub(crate) fn addr(&self) -> &str {
            &self.0.addr
        }

        pub(crate) fn batch_calls(&self) -> u32 {
            self.0.peer.rename_batch_calls()
        }

        pub(crate) fn batch_disks(&self) -> Vec<String> {
            self.0.peer.rename_batch_disks()
        }

        pub(crate) fn unary_disks(&self) -> Vec<String> {
            self.0.peer.rename_data_disks()
        }

        pub(crate) fn available_permits(&self) -> usize {
            peer_rename_admission(&self.0.addr, true)
                .expect("rename fallback admission enabled")
                .available_permits()
        }

        pub(crate) async fn stop(self) {
            self.0.stop().await;
        }
    }

    pub(crate) async fn with_staged_part_peer<F, Fut>(disk: crate::disk::DiskStore, exercise: F)
    where
        F: FnOnce(RemoteDisk, RemoteDisk) -> Fut,
        Fut: Future<Output = ()>,
    {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind verification peer");
        *peer.peer.verify_disk.lock().expect("verification fixture") = Some(disk);
        let tcp = remote_disk_for_addr(&peer.addr).await;
        let mut nixl = remote_disk_for_addr(&peer.addr).await;
        nixl.data_transport = Arc::new(crate::cluster::rpc::nixl_internode::NixlInternodeDataTransport::from_env());
        // Ordinary control RPCs have a fixed deadline. Verification must use
        // its own channel even when a short-lived control channel is cached.
        let control = tonic::transport::Endpoint::from_shared(peer.addr.clone())
            .expect("peer URI")
            .timeout(Duration::from_nanos(1))
            .connect()
            .await
            .expect("connect control channel");
        rustfs_common::cache_connection(peer.addr.clone(), control).await;
        exercise(tcp, nixl).await;
        assert_eq!(peer.peer.read_all_calls(), 0);
        assert!(peer.peer.unsupported_methods.lock().expect("unexpected requests").is_empty());
        peer.stop().await;
    }

    /// The peer acknowledges the stream but loses the staged shard. Its signed VerifyFile
    /// handler reads the actual backing disk, so the upload receives a missing-part status.
    pub(crate) async fn with_lost_staged_shard_peer<F, Fut>(disk: crate::disk::DiskStore, exercise: F)
    where
        F: FnOnce(RemoteDisk) -> Fut,
        Fut: Future<Output = ()>,
    {
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("bind verification peer");
        *peer.peer.verify_disk.lock().expect("verification fixture") = Some(disk);
        let writes = Arc::new(RecordingInternodeDataTransport::default());
        let mut remote = remote_disk_for_addr(&peer.addr).await;
        remote.data_transport = writes.clone();
        exercise(remote).await;
        assert!(
            writes
                .calls()
                .iter()
                .any(|call| matches!(call, RecordedTransportCall::Write(_)))
        );
        let methods = peer.peer.unsupported_methods.lock().expect("peer requests").clone();
        assert!(
            !methods
                .iter()
                .any(|path| path.contains("Rename") || path.ends_with("/PreparePartTransaction")),
            "{methods:?}"
        );
        peer.stop().await;
    }

    impl RecordingInternodeDataTransport {
        fn with_ns_scanner_probe_status(status: u16) -> Self {
            Self {
                calls: Arc::default(),
                ns_scanner_probe_status: Arc::new(StdMutex::new(Some(status))),
                ns_scanner_generation_support: Arc::new(StdMutex::new(Some(true))),
                ns_scanner_checkpoint_support: Arc::new(StdMutex::new(Some(true))),
            }
        }

        fn with_ns_scanner_generation_support(support: Option<bool>) -> Self {
            Self {
                calls: Arc::default(),
                ns_scanner_probe_status: Arc::default(),
                ns_scanner_generation_support: Arc::new(StdMutex::new(support)),
                ns_scanner_checkpoint_support: Arc::new(StdMutex::new(Some(true))),
            }
        }

        fn set_ns_scanner_probe_status(&self, status: Option<u16>) {
            *self
                .ns_scanner_probe_status
                .lock()
                .expect("namespace scanner probe status lock poisoned") = status;
        }

        fn calls(&self) -> Vec<RecordedTransportCall> {
            self.calls.lock().expect("recorded transport calls lock poisoned").clone()
        }

        fn record(&self, call: RecordedTransportCall) {
            self.calls.lock().expect("recorded transport calls lock poisoned").push(call);
        }
    }

    #[derive(Debug)]
    enum WalkDirTestStep {
        Error(DiskError),
        Data(Vec<u8>),
        PartialDataThenError { data: Vec<u8>, error: io::Error },
    }

    #[derive(Debug, Clone, Default)]
    struct RetryingWalkDirInternodeDataTransport {
        calls: Arc<StdMutex<Vec<RecordedTransportCall>>>,
        steps: Arc<StdMutex<Vec<WalkDirTestStep>>>,
    }

    impl RetryingWalkDirInternodeDataTransport {
        fn with_steps(steps: Vec<WalkDirTestStep>) -> Self {
            Self {
                calls: Arc::new(StdMutex::new(Vec::new())),
                steps: Arc::new(StdMutex::new(steps)),
            }
        }

        fn calls(&self) -> Vec<RecordedTransportCall> {
            self.calls.lock().expect("recorded transport calls lock poisoned").clone()
        }

        fn record(&self, call: RecordedTransportCall) {
            self.calls.lock().expect("recorded transport calls lock poisoned").push(call);
        }
    }

    #[derive(Debug, Clone)]
    enum OpenWriteTestStep {
        Error(DiskError),
        Success,
    }

    #[derive(Debug, Clone, Default)]
    struct RetryingOpenWriteInternodeDataTransport {
        calls: Arc<StdMutex<Vec<RecordedTransportCall>>>,
        steps: Arc<StdMutex<Vec<OpenWriteTestStep>>>,
    }

    impl RetryingOpenWriteInternodeDataTransport {
        fn with_steps(steps: Vec<OpenWriteTestStep>) -> Self {
            Self {
                calls: Arc::new(StdMutex::new(Vec::new())),
                steps: Arc::new(StdMutex::new(steps)),
            }
        }

        fn calls(&self) -> Vec<RecordedTransportCall> {
            self.calls.lock().expect("recorded transport calls lock poisoned").clone()
        }

        fn record(&self, call: RecordedTransportCall) {
            self.calls.lock().expect("recorded transport calls lock poisoned").push(call);
        }
    }

    #[derive(Debug, Clone, Default)]
    struct RetryingOpenReadInternodeDataTransport {
        calls: Arc<StdMutex<Vec<RecordedTransportCall>>>,
        // Reuses OpenWriteTestStep as a transport-agnostic open outcome (Error | Success).
        steps: Arc<StdMutex<Vec<OpenWriteTestStep>>>,
    }

    impl RetryingOpenReadInternodeDataTransport {
        fn with_steps(steps: Vec<OpenWriteTestStep>) -> Self {
            Self {
                calls: Arc::new(StdMutex::new(Vec::new())),
                steps: Arc::new(StdMutex::new(steps)),
            }
        }

        fn calls(&self) -> Vec<RecordedTransportCall> {
            self.calls.lock().expect("recorded transport calls lock poisoned").clone()
        }

        fn record(&self, call: RecordedTransportCall) {
            self.calls.lock().expect("recorded transport calls lock poisoned").push(call);
        }
    }

    #[derive(Debug, Default)]
    struct EmptyTestReader;

    impl AsyncRead for EmptyTestReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn sample_rename_data_file_info() -> FileInfo {
        FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            data_dir: Some(Uuid::new_v4()),
            size: 64 * 1024,
            mod_time: Some(::time::OffsetDateTime::UNIX_EPOCH + ::time::Duration::seconds(1)),
            metadata: [
                ("etag".to_string(), "etag-value".to_string()),
                ("content-type".to_string(), "application/octet-stream".to_string()),
            ]
            .into_iter()
            .collect(),
            erasure: rustfs_filemeta::ErasureInfo {
                algorithm: rustfs_filemeta::ERASURE_ALGORITHM.to_string(),
                data_blocks: 4,
                parity_blocks: 2,
                block_size: 1024 * 1024,
                index: 1,
                distribution: vec![1, 2, 3, 4, 5, 6],
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn rename_batch_client_items(file_infos: &[FileInfo]) -> Vec<RenameBatchClientItem<'_>> {
        file_infos
            .iter()
            .enumerate()
            .map(|(slot, file_info)| RenameBatchClientItem {
                slot,
                disk: format!("disk-{slot}"),
                file_info,
            })
            .collect()
    }

    fn sample_read_multiple_resp(file: &str, data: &[u8]) -> ReadMultipleResp {
        ReadMultipleResp {
            bucket: "bucket".to_string(),
            prefix: "prefix".to_string(),
            file: file.to_string(),
            exists: true,
            data: data.to_vec(),
            ..Default::default()
        }
    }

    fn sample_remote_endpoint() -> Endpoint {
        Endpoint {
            url: url::Url::parse("http://server:9000/disk-a").expect("endpoint URL should parse"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        }
    }

    #[test]
    #[serial(internode_metrics)]
    fn read_multiple_response_decode_prefers_msgpack_payloads() {
        let endpoint = sample_remote_endpoint();
        let msgpack_resp = sample_read_multiple_resp("msgpack", b"binary");
        let json_resp = sample_read_multiple_resp("json", b"fallback");
        let response = ReadMultipleResponse {
            success: true,
            read_multiple_resps: vec![serde_json::to_string(&json_resp).expect("json fallback should encode")],
            read_multiple_resps_bin: vec![encode_msgpack(&msgpack_resp).expect("msgpack response should encode").into()],
            error: None,
        };
        let before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_total_for_test();

        let decoded = decode_read_multiple_response_items(response, &endpoint).expect("msgpack response should decode");
        let after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_total_for_test();

        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].file, "msgpack");
        assert_eq!(decoded[0].data, b"binary");
        assert!(after > before, "successful response msgpack decode should increment traffic metrics");
    }

    #[test]
    #[serial(internode_metrics)]
    fn read_multiple_response_decode_falls_back_to_json_payloads() {
        let endpoint = sample_remote_endpoint();
        let json_resp = sample_read_multiple_resp("json", b"fallback");
        let response = ReadMultipleResponse {
            success: true,
            read_multiple_resps: vec![serde_json::to_string(&json_resp).expect("json fallback should encode")],
            read_multiple_resps_bin: Vec::new(),
            error: None,
        };
        let before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_total_for_test();

        let decoded = decode_read_multiple_response_items(response, &endpoint).expect("json response should decode");
        let after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_total_for_test();

        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].file, "json");
        assert_eq!(decoded[0].data, b"fallback");
        assert!(after > before, "successful response JSON decode should increment traffic metrics");
    }

    #[test]
    #[serial(internode_metrics)]
    fn rename_data_response_accepts_legacy_json_without_decode_error() {
        crate::cluster::rpc::runtime_sources::reset_internode_metrics_for_test();
        let response = RenameDataResp {
            multipart_source: None,
            old_data_dir: Some(Uuid::new_v4()),
            rollback_data_dir: Some(Uuid::new_v4()),
            cleanup_data_dir: Some(Uuid::new_v4()),
            sign: Some(vec![0x14, 0x35]),
            old_current_size: Some(crate::disk::OldCurrentSize::Present(64 * 1024)),
            old_current_source_checked: false,
            old_current_source: None,
        };
        let json = serde_json::to_string(&response).expect("legacy rename_data JSON response should encode");
        let decode_before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_total_for_test();
        let decode_errors_before = crate::cluster::rpc::runtime_sources::internode_msgpack_json_decode_error_total_for_test();

        let decoded = decode_msgpack_or_json::<RenameDataResp>(&[], &json, "RenameDataResp")
            .expect("legacy rename_data JSON response should decode");
        let decode_after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_total_for_test();
        let decode_errors_after = crate::cluster::rpc::runtime_sources::internode_msgpack_json_decode_error_total_for_test();

        assert_eq!(decoded.old_data_dir, response.old_data_dir);
        assert_eq!(decoded.rollback_data_dir, response.rollback_data_dir);
        assert_eq!(decoded.cleanup_data_dir, response.cleanup_data_dir);
        assert_eq!(decoded.sign, response.sign);
        assert_eq!(decoded.old_current_size, response.old_current_size);
        assert!(
            decode_after > decode_before,
            "legacy JSON response should increment successful decode traffic"
        );
        assert_eq!(
            decode_errors_after, decode_errors_before,
            "legacy JSON compatibility fallback must stay observable without becoming a decode error"
        );
    }

    #[test]
    fn read_multiple_response_payload_len_prefers_msgpack_and_falls_back_to_json() {
        let bin_a = encode_msgpack(&sample_read_multiple_resp("a", b"binary")).expect("msgpack should encode");
        let bin_b = encode_msgpack(&sample_read_multiple_resp("b", b"more")).expect("msgpack should encode");
        let json = serde_json::to_string(&sample_read_multiple_resp("j", b"fallback")).expect("json should encode");

        // When msgpack bins are present, the length is their aggregate size (JSON strings ignored).
        let with_bin = ReadMultipleResponse {
            success: true,
            read_multiple_resps: vec![json.clone()],
            read_multiple_resps_bin: vec![bin_a.clone().into(), bin_b.clone().into()],
            error: None,
        };
        assert_eq!(read_multiple_response_payload_len(&with_bin), bin_a.len() + bin_b.len());

        // With no msgpack bins, the JSON compatibility strings are summed instead.
        let json_only = ReadMultipleResponse {
            success: true,
            read_multiple_resps: vec![json.clone()],
            read_multiple_resps_bin: Vec::new(),
            error: None,
        };
        assert_eq!(read_multiple_response_payload_len(&json_only), json.len());

        // An empty response has zero payload.
        assert_eq!(read_multiple_response_payload_len(&ReadMultipleResponse::default()), 0);
    }

    fn checkpoint_read_fixture() -> FileInfo {
        let mut info = sample_rename_data_file_info();
        info.volume = crate::disk::RUSTFS_META_BUCKET.into();
        info.name = "s3express/state.json".into();
        info.version_id = None;
        info.add_object_part(1, "etag-value".into(), 64 * 1024, info.mod_time, info.size, None, None);
        validate_decoded_file_info(&info).expect("valid checkpoint layout");
        info
    }

    #[test]
    fn directory_checkpoint_read_version_decodes_each_reply_without_reusing_shards() {
        let volume = crate::disk::RUSTFS_META_BUCKET;
        let path = "s3express/state.json";
        let mut info = checkpoint_read_fixture();
        let mut replies = Vec::new();
        for (index, inline) in [(1, Some(vec![0xf1_u8; 32 * 1024])), (2, Some(vec![0x00_u8; 2048])), (3, None)] {
            info.erasure.index = index;
            info.data = inline.map(Bytes::from);
            let binary = encode_file_info_msgpack(&info).expect("encode shard");
            let json = serde_json::to_string(&info).expect("encode legacy shard");
            for (bytes, text) in [
                (binary.as_slice(), ""),
                (binary.as_slice(), "invalid"),
                (&[][..], json.as_str()),
            ] {
                let got = decode_read_version_file_info(volume, path, bytes, text).expect("valid shard");
                assert_eq!(got, info);
            }
            replies.push(decode_read_version_file_info(volume, path, &binary, "").expect("owned response"));
        }
        assert_eq!(replies[0].data.as_deref(), Some(&[0xf1_u8; 32 * 1024][..]));
        assert_eq!(replies[1].erasure.index, 2);
        assert!(replies[2].data.is_none());
    }

    #[test]
    fn directory_checkpoint_read_version_preserves_binary_errors_and_layout_checks() {
        let mut info = checkpoint_read_fixture();
        let json = serde_json::to_string(&info).expect("valid fallback");
        let binary = encode_file_info_msgpack(&info).expect("valid shard");
        for invalid in [&binary[..1], &binary[..binary.len() - 1], &[0xc1][..]] {
            let original = decode_msgpack_or_json::<FileInfo>(invalid, &json, "FileInfo").expect_err("bad binary");
            for (volume, path) in [
                (crate::disk::RUSTFS_META_BUCKET, "s3express/state.json"),
                ("ordinary-bucket", "s3express/state.json"),
                (crate::disk::RUSTFS_META_BUCKET, "s3express/state.json.old"),
            ] {
                let err = decode_read_version_file_info(volume, path, invalid, &json).expect_err("no fallback to valid JSON");
                assert_eq!(err.peer_wire_code(), original.peer_wire_code());
                assert_eq!(err.to_string(), original.to_string());
            }
        }
        info.erasure.index = 0;
        let invalid = encode_file_info_msgpack(&info).expect("encode invalid layout");
        let expected = validate_decoded_file_info(&info).expect_err("invalid index");
        let error = decode_read_version_file_info(crate::disk::RUSTFS_META_BUCKET, "s3express/state.json", &invalid, &json)
            .expect_err("reject invalid layout even with valid fallback");
        assert_eq!(error, expected);
    }

    #[test]
    fn read_version_encodings_match_serde_for_every_option_combination() {
        for index in 0..8 {
            let options = ReadOptions {
                incl_free_versions: index & 1 != 0,
                read_data: index & 2 != 0,
                healing: index & 4 != 0,
            };
            let encoded = encode_read_version_options(&options).expect("encode ReadVersion options");
            let expected_msgpack = encode_msgpack(&options).expect("encode uncached MessagePack options");
            let expected_json = serde_json::to_string(&options).expect("encode uncached JSON options");
            assert_eq!(&encoded.msgpack[..], expected_msgpack);
            assert_eq!(encoded.json, expected_json);
            let repeated = encode_read_version_options(&options).expect("reuse ReadVersion encoding");
            assert!(std::ptr::eq(encoded, repeated));
        }
    }

    #[test]
    fn compat_json_dual_writes_by_default() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let resp = sample_read_multiple_resp("file", b"data");
                let policy = MsgpackSendPolicy::for_test(rustfs_protos::internode_rpc_msgpack_only());
                let json = compat_json(&resp, &policy).expect("compat_json should encode");
                assert!(!json.is_empty());
                assert_eq!(json, serde_json::to_string(&resp).expect("json should encode"));
            },
        );
    }

    fn with_internode_msgpack_env<R, const N: usize>(
        vars: [(&'static str, Option<&'static str>); N],
        f: impl FnOnce() -> R,
    ) -> R {
        temp_env::with_vars(vars, || {
            rustfs_protos::reset_internode_rpc_msgpack_only_cache();
            let result = f();
            rustfs_protos::reset_internode_rpc_msgpack_only_cache();
            result
        })
    }

    #[test]
    fn compat_json_keeps_json_when_msgpack_only_lacks_fleet_confirmation() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None::<&str>),
            ],
            || {
                let resp = sample_read_multiple_resp("file", b"data");
                let policy = MsgpackSendPolicy::for_test(rustfs_protos::internode_rpc_msgpack_only());
                let json = compat_json(&resp, &policy).expect("compat_json should encode");

                assert!(!json.is_empty(), "old JSON peers must remain compatible without fleet confirmation");
                assert_eq!(json, serde_json::to_string(&resp).expect("json should encode"));
            },
        );
    }

    #[test]
    fn compat_json_omits_json_only_after_fleet_confirmation() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let resp = sample_read_multiple_resp("file", b"data");
                let policy = MsgpackSendPolicy::for_test(rustfs_protos::internode_rpc_msgpack_only());
                let json = compat_json(&resp, &policy).expect("compat_json should encode");

                assert!(json.is_empty(), "msgpack-only may empty JSON only after explicit fleet confirmation");
            },
        );
    }

    #[test]
    fn compat_json_restores_json_when_either_msgpack_only_gate_is_removed() {
        with_internode_msgpack_env(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, Some("true")),
            ],
            || {
                let resp = sample_read_multiple_resp("file", b"data");
                let policy = MsgpackSendPolicy::for_test(rustfs_protos::internode_rpc_msgpack_only());
                let json = compat_json(&resp, &policy).expect("compat_json should encode");

                assert!(json.is_empty(), "both gates should enter msgpack-only send mode");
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
                let resp = sample_read_multiple_resp("file", b"data");
                let policy = MsgpackSendPolicy::for_test(rustfs_protos::internode_rpc_msgpack_only());
                let json = compat_json(&resp, &policy).expect("compat_json should encode");

                assert!(!json.is_empty(), "removing either gate should restore old-peer JSON compatibility");
                assert_eq!(json, serde_json::to_string(&resp).expect("json should encode"));
            });
        }
    }

    #[test]
    #[serial(internode_metrics)]
    fn read_multiple_response_decode_reports_corrupt_msgpack_item() {
        let endpoint = sample_remote_endpoint();
        let response = ReadMultipleResponse {
            success: true,
            read_multiple_resps: Vec::new(),
            read_multiple_resps_bin: vec![
                encode_msgpack(&sample_read_multiple_resp("ok", b"data"))
                    .expect("msgpack response should encode")
                    .into(),
                bytes::Bytes::from_static(b"not-msgpack"),
            ],
            error: None,
        };
        let before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();

        let err = decode_read_multiple_response_items(response, &endpoint).expect_err("corrupt msgpack item should fail");
        let after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();
        let err = err.to_string();

        assert!(err.contains("ReadMultipleResp msgpack item 1"), "unexpected error: {err}");
        assert!(err.contains("server:9000"), "unexpected error: {err}");
        assert!(after > before, "corrupt response msgpack should increment decode-error metrics");
    }

    #[test]
    #[serial(internode_metrics)]
    fn read_multiple_response_decode_reports_corrupt_json_item() {
        let endpoint = sample_remote_endpoint();
        let response = ReadMultipleResponse {
            success: true,
            read_multiple_resps: vec![
                serde_json::to_string(&sample_read_multiple_resp("good", b"ok")).expect("json response should encode"),
                "{not-json".to_string(),
            ],
            read_multiple_resps_bin: Vec::new(),
            error: None,
        };
        let before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();

        let err = decode_read_multiple_response_items(response, &endpoint).expect_err("corrupt json item should fail");
        let after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();
        let err = err.to_string();

        assert!(err.contains("ReadMultipleResp json item 1"), "unexpected error: {err}");
        assert!(err.contains("server:9000"), "unexpected error: {err}");
        assert!(after > before, "corrupt response JSON should increment decode-error metrics");
    }

    fn sample_batch_read_version_resp(index: usize, path: &str, success: bool) -> BatchReadVersionResp {
        let mut file_info = FileInfo::new(path, 1, 0);
        file_info.erasure.index = 1;
        BatchReadVersionResp {
            index,
            path: path.to_string(),
            version_id: "version-a".to_string(),
            success,
            file_info,
            error: if success {
                String::new()
            } else {
                "file version not found".to_string()
            },
            error_code: if success { 0 } else { DiskError::FileVersionNotFound.to_u32() },
        }
    }

    #[test]
    #[serial(internode_metrics)]
    fn batch_read_version_response_decode_prefers_msgpack_payloads() {
        let endpoint = sample_remote_endpoint();
        let msgpack_resp = sample_batch_read_version_resp(7, "msgpack-object", true);
        let json_resp = sample_batch_read_version_resp(1, "json-object", false);
        let response = BatchReadVersionResponse {
            success: true,
            batch_read_version_resps: vec![serde_json::to_string(&json_resp).expect("json fallback should encode")],
            batch_read_version_resps_bin: vec![encode_msgpack(&msgpack_resp).expect("msgpack response should encode").into()],
            error: None,
        };

        let decoded = decode_batch_read_version_response_items(response, &endpoint).expect("msgpack response should decode");

        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].index, 7);
        assert_eq!(decoded[0].path, "msgpack-object");
        assert!(decoded[0].success);
    }

    #[test]
    #[serial(internode_metrics)]
    fn batch_read_version_response_rejects_invalid_success_metadata() {
        let endpoint = sample_remote_endpoint();
        let mut response_item = sample_batch_read_version_resp(0, "invalid-object", true);
        response_item.file_info.erasure.data_blocks = 0;
        response_item.file_info.erasure.parity_blocks = 2;
        let response = BatchReadVersionResponse {
            success: true,
            batch_read_version_resps: Vec::new(),
            batch_read_version_resps_bin: vec![encode_msgpack(&response_item).expect("msgpack response should encode").into()],
            error: None,
        };

        let err = decode_batch_read_version_response_items(response, &endpoint)
            .expect_err("successful remote response with invalid metadata must fail closed");

        assert_eq!(err, DiskError::FileCorrupt);
    }

    #[test]
    #[serial(internode_metrics)]
    fn batch_read_version_response_decode_reports_corrupt_msgpack_item() {
        let endpoint = sample_remote_endpoint();
        let response = BatchReadVersionResponse {
            success: true,
            batch_read_version_resps: Vec::new(),
            batch_read_version_resps_bin: vec![
                encode_msgpack(&sample_batch_read_version_resp(0, "ok", true))
                    .expect("msgpack response should encode")
                    .into(),
                bytes::Bytes::from_static(b"not-msgpack"),
            ],
            error: None,
        };
        let before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();

        let err = decode_batch_read_version_response_items(response, &endpoint)
            .expect_err("corrupt msgpack item should fail")
            .to_string();
        let after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();

        assert!(err.contains("BatchReadVersionResp msgpack item 1"), "unexpected error: {err}");
        assert!(err.contains("server:9000"), "unexpected error: {err}");
        assert!(after > before, "corrupt batch response msgpack should increment decode-error metrics");
    }

    #[test]
    #[serial(internode_metrics)]
    fn batch_read_version_response_decode_reports_corrupt_json_item() {
        let endpoint = sample_remote_endpoint();
        let response = BatchReadVersionResponse {
            success: true,
            batch_read_version_resps: vec![
                serde_json::to_string(&sample_batch_read_version_resp(0, "ok", false)).expect("json should encode"),
                "{not-json".to_string(),
            ],
            batch_read_version_resps_bin: Vec::new(),
            error: None,
        };
        let before = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();

        let err = decode_batch_read_version_response_items(response, &endpoint)
            .expect_err("corrupt json item should fail")
            .to_string();
        let after = rustfs_io_metrics::internode_metrics::global_internode_metrics().msgpack_json_decode_error_total_for_test();

        assert!(err.contains("BatchReadVersionResp json item 1"), "unexpected error: {err}");
        assert!(err.contains("server:9000"), "unexpected error: {err}");
        assert!(after > before, "corrupt batch response JSON should increment decode-error metrics");
    }

    #[test]
    fn batch_metadata_rpc_mode_defaults_to_off_and_parses_supported_values() {
        assert_eq!(parse_batch_metadata_rpc_mode(""), BatchMetadataRpcMode::Off);
        assert_eq!(parse_batch_metadata_rpc_mode("off"), BatchMetadataRpcMode::Off);
        assert_eq!(parse_batch_metadata_rpc_mode("auto"), BatchMetadataRpcMode::Auto);
        assert_eq!(parse_batch_metadata_rpc_mode("on"), BatchMetadataRpcMode::On);
        assert_eq!(parse_batch_metadata_rpc_mode("unknown"), BatchMetadataRpcMode::Off);
        assert_eq!(BatchMetadataRpcMode::Off.as_str(), "off");
        assert_eq!(BatchMetadataRpcMode::Auto.as_str(), "auto");
        assert_eq!(BatchMetadataRpcMode::On.as_str(), "on");
        assert!(!BatchMetadataRpcMode::Off.should_attempt());
        assert!(BatchMetadataRpcMode::Auto.should_attempt());
        assert!(BatchMetadataRpcMode::On.should_attempt());
        assert_eq!(BATCH_READ_VERSION_GATE_ATTEMPT, "attempt");
        assert_eq!(BATCH_READ_VERSION_GATE_OFF_UNARY, "off_unary");
        assert_eq!(BATCH_READ_VERSION_GATE_FALLBACK_UNIMPLEMENTED, "fallback_unimplemented");
        assert_eq!(BATCH_READ_VERSION_GATE_UNSUPPORTED_NO_FALLBACK, "unsupported_no_fallback");
    }

    #[test]
    fn catalog_control_batch_negotiates_by_default_and_honors_explicit_off() {
        for (value, expected) in [
            (None, BatchMetadataRpcMode::Auto),
            (Some("off"), BatchMetadataRpcMode::Off),
            (Some("invalid"), BatchMetadataRpcMode::Off),
        ] {
            temp_env::with_vars(
                [
                    (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, value),
                    (ENV_RUSTFS_METADATA_BATCH_READ, None),
                    (LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC, None),
                ],
                || {
                    assert_eq!(absence_batch_mode_from_env(), expected);
                    assert_eq!(batch_metadata_rpc_mode_from_env(), BatchMetadataRpcMode::Off);
                },
            );
        }
    }

    #[test]
    fn bulk_delete_probe_batches_by_default_and_respects_explicit_opt_out() {
        for (setting, expected) in [
            (None, BatchMetadataRpcMode::Auto),
            (Some("off"), BatchMetadataRpcMode::Off),
            (Some("unknown"), BatchMetadataRpcMode::Off),
            (Some("auto"), BatchMetadataRpcMode::Auto),
            (Some("on"), BatchMetadataRpcMode::On),
        ] {
            temp_env::with_vars(
                [
                    (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, None),
                    (ENV_RUSTFS_METADATA_BATCH_READ, setting),
                    (LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC, None),
                ],
                || {
                    assert_eq!(absence_batch_mode_from_env(), expected);
                    if setting.is_none() {
                        assert_eq!(batch_metadata_rpc_mode_from_env(), BatchMetadataRpcMode::Off);
                    }
                },
            );
        }
    }

    #[test]
    fn batch_metadata_rpc_mode_uses_documented_env_before_legacy_alias() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, None::<&str>),
                (ENV_RUSTFS_METADATA_BATCH_READ, Some("auto")),
                (LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC, Some("on")),
            ],
            || {
                assert_eq!(batch_metadata_rpc_mode_from_env(), BatchMetadataRpcMode::Auto);
            },
        );
    }

    #[test]
    fn batch_metadata_rpc_mode_uses_get_coalescer_env_before_batch_env() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, Some("on")),
                (ENV_RUSTFS_METADATA_BATCH_READ, Some("off")),
                (LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC, Some("off")),
            ],
            || {
                assert_eq!(batch_metadata_rpc_mode_from_env(), BatchMetadataRpcMode::On);
            },
        );
    }

    #[test]
    fn batch_metadata_rpc_mode_falls_back_to_legacy_env_alias() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_METADATA_READ_VERSION_COALESCE, None::<&str>),
                (ENV_RUSTFS_METADATA_BATCH_READ, None::<&str>),
                (LEGACY_ENV_RUSTFS_BATCH_METADATA_RPC, Some("on")),
            ],
            || {
                assert_eq!(batch_metadata_rpc_mode_from_env(), BatchMetadataRpcMode::On);
            },
        );
    }

    #[test]
    fn batch_metadata_rpc_mode_only_auto_falls_back_on_unimplemented() {
        assert!(!BatchMetadataRpcMode::Off.should_fallback_on_unimplemented());
        assert!(BatchMetadataRpcMode::Auto.should_fallback_on_unimplemented());
        assert!(!BatchMetadataRpcMode::On.should_fallback_on_unimplemented());
    }

    #[test]
    fn rename_data_file_info_named_msgpack_is_smaller_than_json() {
        let file_info = sample_rename_data_file_info();
        let json = serde_json::to_vec(&file_info).expect("file info json should encode");
        let named_msgpack = encode_file_info_msgpack(&file_info).expect("file info named msgpack should encode");

        assert!(
            named_msgpack.len() <= FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT,
            "typical FileInfo should fit the msgpack capacity hint (msgpack={}, hint={FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT})",
            named_msgpack.len()
        );
        assert!(
            named_msgpack.len() < json.len(),
            "expected named msgpack payload to be smaller than json (msgpack={}, json={})",
            named_msgpack.len(),
            json.len()
        );
    }

    #[test]
    fn rename_data_inline_file_info_msgpack_reserves_known_payloads() {
        for (object_size, inline_len) in [(32 * 1024, 2_763), (100 * 1024, 8_566), (12 * (32 * 1024 - 32), 32 * 1024)] {
            let mut file_info = sample_rename_data_file_info();
            file_info.size = object_size;
            file_info.erasure.data_blocks = 12;
            file_info.erasure.parity_blocks = 4;
            file_info.erasure.distribution = (1..=16).collect();
            file_info.data = Some(Bytes::from(vec![0x5a; inline_len]));

            let fixed_hint = encode_msgpack_with_capacity(&file_info, FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT)
                .expect("fixed-hint inline file info should encode");
            assert!(
                fixed_hint.capacity() > Vec::<u8>::with_capacity(FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT).capacity(),
                "the fixed hint must grow for the representative inline shard"
            );
            let encoded = encode_file_info_msgpack(&file_info).expect("inline file info should encode");
            let reserved = FILE_INFO_MSGPACK_ENCODE_CAPACITY_HINT + inline_len;
            assert!(
                encoded.len() <= reserved,
                "the payload-aware capacity must cover a representative inline shard"
            );
            assert_eq!(
                encoded.capacity(),
                Vec::<u8>::with_capacity(reserved).capacity(),
                "encoding the inline shard must not grow the initial buffer"
            );
            let decoded: FileInfo = rmp_serde::from_slice(&encoded).expect("inline file info should decode");
            assert_eq!(decoded, file_info);
        }
    }

    #[test]
    fn rename_data_resp_named_msgpack_is_smaller_than_json() {
        let response = RenameDataResp {
            multipart_source: None,
            old_data_dir: Some(Uuid::new_v4()),
            rollback_data_dir: Some(Uuid::new_v4()),
            cleanup_data_dir: Some(Uuid::new_v4()),
            sign: Some(vec![1_u8; 32]),
            old_current_size: Some(crate::disk::OldCurrentSize::Present(4096)),
            old_current_source_checked: false,
            old_current_source: None,
        };
        let json = serde_json::to_vec(&response).expect("rename data response json should encode");
        let named_msgpack = rmp_serde::encode::to_vec_named(&response).expect("rename data response named msgpack should encode");

        assert!(
            named_msgpack.len() < json.len(),
            "expected named msgpack payload to be smaller than json (msgpack={}, json={})",
            named_msgpack.len(),
            json.len()
        );
    }

    #[derive(Debug, Default)]
    struct SinkTestWriter;

    impl AsyncWrite for SinkTestWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for RecordingInternodeDataTransport {
        async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader> {
            self.record(RecordedTransportCall::Read(request));
            Ok(Box::new(EmptyTestReader))
        }

        async fn open_write(&self, request: WriteStreamRequest) -> Result<FileWriter> {
            self.record(RecordedTransportCall::Write(request));
            Ok(Box::new(SinkTestWriter))
        }

        async fn open_walk_dir(&self, request: WalkDirStreamRequest) -> Result<FileReader> {
            self.record(RecordedTransportCall::WalkDir(request));
            Ok(Box::new(EmptyTestReader))
        }

        async fn open_ns_scanner(&self, request: NsScannerStreamRequest) -> Result<FileReader> {
            self.record(RecordedTransportCall::NsScanner(request));
            Ok(Box::new(EmptyTestReader))
        }

        async fn probe_ns_scanner(&self, request: NsScannerCapabilityRequest) -> Result<Uuid> {
            self.record(RecordedTransportCall::NsScannerProbe(request));
            if let Some(status) = *self
                .ns_scanner_probe_status
                .lock()
                .expect("namespace scanner probe status lock poisoned")
            {
                let status = reqwest::StatusCode::from_u16(status).expect("test status code should be valid");
                return Err(
                    rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status)).into(),
                );
            }
            Ok(Uuid::from_u128(1))
        }

        async fn probe_ns_scanner_capability(
            &self,
            request: NsScannerCapabilityRequest,
        ) -> Result<crate::storage_api_contracts::internode::NsScannerCapabilityResponse> {
            let server_epoch = self.probe_ns_scanner(request).await?;
            let supports_tier_registry_generation = *self
                .ns_scanner_generation_support
                .lock()
                .expect("namespace scanner generation support lock poisoned");
            Ok(crate::storage_api_contracts::internode::NsScannerCapabilityResponse {
                version: crate::storage_api_contracts::internode::NS_SCANNER_PROTOCOL_VERSION,
                server_epoch,
                proof: Vec::new(),
                supports_tier_registry_generation,
                supports_checkpoint_coverage: *self.ns_scanner_checkpoint_support.lock().expect("checkpoint capability lock"),
                supports_durable_progress: None,
                supports_complete_observation: None,
                usage_watch_proof: None,
                tier_registry_preflight_proof: None,
            })
        }

        fn name(&self) -> &'static str {
            "recording"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for RetryingWalkDirInternodeDataTransport {
        async fn open_read(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            panic!("open_read should not be used in walk_dir retry test");
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            panic!("open_write should not be used in walk_dir retry test");
        }

        async fn open_walk_dir(&self, request: WalkDirStreamRequest) -> Result<FileReader> {
            self.record(RecordedTransportCall::WalkDir(request));
            let step = self.steps.lock().expect("walk_dir retry steps lock poisoned").remove(0);
            match step {
                WalkDirTestStep::Error(err) => Err(err),
                WalkDirTestStep::Data(data) => Ok(Box::new(Cursor::new(data))),
                WalkDirTestStep::PartialDataThenError { data, error } => Ok(Box::new(PartialThenErrorReader {
                    cursor: Cursor::new(data),
                    error: Some(error),
                })),
            }
        }

        async fn open_ns_scanner(&self, _request: NsScannerStreamRequest) -> Result<FileReader> {
            panic!("open_ns_scanner should not be used in walk_dir retry test");
        }

        async fn probe_ns_scanner(&self, _request: NsScannerCapabilityRequest) -> Result<Uuid> {
            Ok(Uuid::from_u128(1))
        }

        fn name(&self) -> &'static str {
            "retrying-walk-dir"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for RetryingOpenWriteInternodeDataTransport {
        async fn open_read(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            panic!("open_read should not be used in open_write retry test");
        }

        async fn open_write(&self, request: WriteStreamRequest) -> Result<FileWriter> {
            self.record(RecordedTransportCall::Write(request));
            let step = self.steps.lock().expect("open_write retry steps lock poisoned").remove(0);
            match step {
                OpenWriteTestStep::Error(err) => Err(err),
                OpenWriteTestStep::Success => Ok(Box::new(SinkTestWriter)),
            }
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir should not be used in open_write retry test");
        }

        async fn open_ns_scanner(&self, _request: NsScannerStreamRequest) -> Result<FileReader> {
            panic!("open_ns_scanner should not be used in open_write retry test");
        }

        async fn probe_ns_scanner(&self, _request: NsScannerCapabilityRequest) -> Result<Uuid> {
            Ok(Uuid::from_u128(1))
        }

        fn name(&self) -> &'static str {
            "retrying-open-write"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for RetryingOpenReadInternodeDataTransport {
        async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader> {
            self.record(RecordedTransportCall::Read(request));
            let step = self.steps.lock().expect("open_read retry steps lock poisoned").remove(0);
            match step {
                OpenWriteTestStep::Error(err) => Err(err),
                OpenWriteTestStep::Success => Ok(Box::new(EmptyTestReader)),
            }
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            panic!("open_write should not be used in open_read retry test");
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir should not be used in open_read retry test");
        }

        fn name(&self) -> &'static str {
            "retrying-open-read"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    async fn new_remote_disk_with_transport(data_transport: Arc<dyn InternodeDataTransport>) -> RemoteDisk {
        let endpoint = Endpoint {
            url: url::Url::parse("http://remote-node:9000/data/rustfs0").expect("operation should succeed"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        RemoteDisk::new(&endpoint, &disk_option, data_transport)
            .await
            .expect("operation should succeed")
    }

    #[tokio::test]
    async fn remote_disk_health_wrapper_balances_task_cancellation() {
        let disk = Arc::new(new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await);
        let task_disk = Arc::clone(&disk);
        let task = tokio::spawn(async move {
            task_disk
                .execute_with_timeout_for_op(
                    "cancellation-test",
                    || async { std::future::pending::<Result<()>>().await },
                    Duration::ZERO,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), async {
            while disk.health.waiting_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("operation should enter remote disk health tracking");
        task.abort();
        let _ = task.await;

        assert_eq!(disk.health.waiting_count(), 0);
    }

    #[derive(Debug)]
    struct PartialThenErrorReader {
        cursor: Cursor<Vec<u8>>,
        error: Option<io::Error>,
    }

    impl AsyncRead for PartialThenErrorReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let filled_before = buf.filled().len();
            match Pin::new(&mut self.cursor).poll_read(cx, buf) {
                Poll::Ready(Ok(())) => {
                    if buf.filled().len() > filled_before {
                        return Poll::Ready(Ok(()));
                    }

                    if let Some(err) = self.error.take() {
                        return Poll::Ready(Err(err));
                    }

                    Poll::Ready(Ok(()))
                }
                other => other,
            }
        }
    }

    #[derive(Debug, Clone)]
    enum ResumeReadStep {
        PartialThenReset(Vec<u8>),
        Data(Vec<u8>),
        Eof,
    }

    #[derive(Debug, Default)]
    struct ResumeTransport {
        read_steps: Mutex<Vec<ResumeReadStep>>,
        chunk_steps: Mutex<Vec<ResumeReadStep>>,
        read_requests: Mutex<Vec<ReadStreamRequest>>,
        chunk_requests: Mutex<Vec<ReadStreamRequest>>,
        fresh_read_requests: Mutex<Vec<ReadStreamRequest>>,
        fresh_chunk_requests: Mutex<Vec<ReadStreamRequest>>,
    }

    impl ResumeTransport {
        fn with_read_steps(read_steps: Vec<ResumeReadStep>) -> Self {
            Self {
                read_steps: Mutex::new(read_steps),
                ..Self::default()
            }
        }

        fn with_chunk_steps(chunk_steps: Vec<ResumeReadStep>) -> Self {
            Self {
                chunk_steps: Mutex::new(chunk_steps),
                ..Self::default()
            }
        }
    }

    #[derive(Debug)]
    struct ChunkPartialThenErrorReader {
        data: Option<Bytes>,
        error: Option<io::Error>,
    }

    impl rustfs_rio::ChunkReader for ChunkPartialThenErrorReader {
        fn poll_read_chunk(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
            if let Some(mut data) = self.data.take() {
                let take = data.len().min(max);
                let chunk = data.split_to(take);
                if !data.is_empty() {
                    self.data = Some(data);
                }
                return Poll::Ready(Ok(Some(chunk)));
            }
            if let Some(error) = self.error.take() {
                return Poll::Ready(Err(error));
            }
            Poll::Ready(Ok(None))
        }
    }

    impl AsyncRead for ChunkPartialThenErrorReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::other("chunk reader must use chunk handoff")))
        }
    }

    #[derive(Debug)]
    struct BodyStallTestReader {
        data: Option<Bytes>,
        next_data: Option<(Bytes, Pin<Box<time::Sleep>>)>,
        initial_delay: Option<Pin<Box<time::Sleep>>>,
        timeout: Duration,
        stall_timer: Option<Pin<Box<time::Sleep>>>,
    }

    impl BodyStallTestReader {
        fn new(data: Bytes, initial_delay: Duration, timeout: Option<Duration>) -> Self {
            let timeout = timeout.expect("parallel resume test requires a body stall timeout");
            Self {
                data: Some(data),
                next_data: None,
                initial_delay: Some(Box::pin(time::sleep(initial_delay))),
                timeout,
                stall_timer: None,
            }
        }

        fn with_next_data(
            data: Bytes,
            initial_delay: Duration,
            next_data: Bytes,
            next_delay: Duration,
            timeout: Option<Duration>,
        ) -> Self {
            let mut reader = Self::new(data, initial_delay, timeout);
            reader.next_data = Some((next_data, Box::pin(time::sleep(next_delay))));
            reader
        }

        fn poll_chunk(&mut self, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
            if let Some(delay) = self.initial_delay.as_mut() {
                if delay.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                self.initial_delay = None;
            }
            if let Some(mut data) = self.data.take() {
                let chunk = data.split_to(data.len().min(max));
                if !data.is_empty() {
                    self.data = Some(data);
                }
                return Poll::Ready(Ok(Some(chunk)));
            }
            if let Some((_, delay)) = self.next_data.as_mut()
                && delay.as_mut().poll(cx).is_pending()
            {
                return Poll::Pending;
            }
            if let Some((mut data, _)) = self.next_data.take() {
                let chunk = data.split_to(data.len().min(max));
                if !data.is_empty() {
                    self.next_data = Some((data, Box::pin(time::sleep(Duration::ZERO))));
                }
                return Poll::Ready(Ok(Some(chunk)));
            }
            let timer = self.stall_timer.get_or_insert_with(|| Box::pin(time::sleep(self.timeout)));
            match timer.as_mut().poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(()) => Poll::Ready(Err(io::Error::new(
                    std_io::ErrorKind::TimedOut,
                    rustfs_rio::BodyStalled { timeout: self.timeout },
                ))),
            }
        }
    }

    impl AsyncRead for BodyStallTestReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            match self.poll_chunk(cx, buf.remaining()) {
                Poll::Ready(Ok(Some(chunk))) => {
                    buf.put_slice(&chunk);
                    Poll::Ready(Ok(()))
                }
                Poll::Ready(Ok(None)) => Poll::Ready(Ok(())),
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    impl rustfs_rio::ChunkReader for BodyStallTestReader {
        fn poll_read_chunk(mut self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
            self.poll_chunk(cx, max)
        }
    }

    struct CountOnDrop(Arc<AtomicUsize>);

    impl Drop for CountOnDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[derive(Debug)]
    struct ParallelResumeTransport {
        initial_data: Bytes,
        resumed_data: Bytes,
        initial_delay: Duration,
        fresh_delay: Duration,
        fresh_read_requests: Mutex<Vec<ReadStreamRequest>>,
        fresh_chunk_requests: Mutex<Vec<ReadStreamRequest>>,
        initial_next_data: Option<(Bytes, Duration)>,
    }

    impl ParallelResumeTransport {
        fn new(initial_delay: Duration, fresh_delay: Duration) -> Self {
            Self {
                initial_data: Bytes::from_static(b"da"),
                resumed_data: Bytes::from_static(b"ta"),
                initial_delay,
                fresh_delay,
                fresh_read_requests: Mutex::new(Vec::new()),
                fresh_chunk_requests: Mutex::new(Vec::new()),
                initial_next_data: None,
            }
        }

        fn with_initial_next_data(initial_delay: Duration, next_delay: Duration, fresh_delay: Duration) -> Self {
            let mut transport = Self::new(initial_delay, fresh_delay);
            transport.initial_next_data = Some((Bytes::from_static(b"ta"), next_delay));
            transport
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for ParallelResumeTransport {
        async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader> {
            let reader = match self.initial_next_data.as_ref() {
                Some((next_data, next_delay)) => BodyStallTestReader::with_next_data(
                    self.initial_data.clone(),
                    self.initial_delay,
                    next_data.clone(),
                    *next_delay,
                    request.stall_timeout,
                ),
                None => BodyStallTestReader::new(self.initial_data.clone(), self.initial_delay, request.stall_timeout),
            };
            Ok(Box::new(reader))
        }

        async fn open_read_fresh(&self, request: ReadStreamRequest) -> Result<FileReader> {
            self.fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .push(request);
            time::sleep(self.fresh_delay).await;
            Ok(Box::new(Cursor::new(self.resumed_data.clone())))
        }

        async fn open_read_chunks(&self, request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            let reader = match self.initial_next_data.as_ref() {
                Some((next_data, next_delay)) => BodyStallTestReader::with_next_data(
                    self.initial_data.clone(),
                    self.initial_delay,
                    next_data.clone(),
                    *next_delay,
                    request.stall_timeout,
                ),
                None => BodyStallTestReader::new(self.initial_data.clone(), self.initial_delay, request.stall_timeout),
            };
            Ok(Some(Box::new(reader)))
        }

        async fn open_read_chunks_fresh(&self, request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            self.fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .push(request);
            time::sleep(self.fresh_delay).await;
            Ok(Some(Box::new(ChunkPartialThenErrorReader {
                data: Some(self.resumed_data.clone()),
                error: None,
            })))
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            panic!("open_write should not be used in parallel resume tests");
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir should not be used in parallel resume tests");
        }

        fn name(&self) -> &'static str {
            "parallel-resume-test"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    #[derive(Debug, Default)]
    struct PendingFreshOpenTransport {
        fresh_read_drops: Arc<AtomicUsize>,
        fresh_chunk_drops: Arc<AtomicUsize>,
        initial_chunk_eof: bool,
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for PendingFreshOpenTransport {
        async fn open_read(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            Ok(Box::new(PartialThenErrorReader {
                cursor: Cursor::new(Vec::new()),
                error: Some(io::Error::new(std_io::ErrorKind::ConnectionReset, "stream reset")),
            }))
        }

        async fn open_read_fresh(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            let _drop = CountOnDrop(Arc::clone(&self.fresh_read_drops));
            std::future::pending().await
        }

        async fn open_read_chunks(&self, _request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            if self.initial_chunk_eof {
                return Ok(Some(resume_step_chunk_reader(ResumeReadStep::Eof)));
            }
            Ok(Some(Box::new(ChunkPartialThenErrorReader {
                data: None,
                error: Some(io::Error::new(std_io::ErrorKind::ConnectionReset, "stream reset")),
            })))
        }

        async fn open_read_chunks_fresh(&self, _request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            let _drop = CountOnDrop(Arc::clone(&self.fresh_chunk_drops));
            std::future::pending().await
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            panic!("open_write should not be used in fresh open cancellation tests");
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir should not be used in fresh open cancellation tests");
        }

        fn name(&self) -> &'static str {
            "pending-fresh-open-test"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    #[derive(Debug)]
    struct TerminalFreshOpenTransport {
        fresh_read_opens: Arc<AtomicUsize>,
        fresh_chunk_opens: Arc<AtomicUsize>,
        chunk_returns_none: bool,
    }

    impl TerminalFreshOpenTransport {
        fn new(chunk_returns_none: bool) -> Self {
            Self {
                fresh_read_opens: Arc::new(AtomicUsize::new(0)),
                fresh_chunk_opens: Arc::new(AtomicUsize::new(0)),
                chunk_returns_none,
            }
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for TerminalFreshOpenTransport {
        async fn open_read(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            Ok(Box::new(PartialThenErrorReader {
                cursor: Cursor::new(Vec::new()),
                error: Some(io::Error::new(std_io::ErrorKind::ConnectionReset, "stream reset")),
            }))
        }

        async fn open_read_fresh(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            self.fresh_read_opens.fetch_add(1, Ordering::Relaxed);
            Err(DiskError::FileNotFound)
        }

        async fn open_read_chunks(&self, _request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            Ok(Some(Box::new(ChunkPartialThenErrorReader {
                data: Some(Bytes::from_static(b"x")),
                error: Some(io::Error::new(std_io::ErrorKind::ConnectionReset, "stream reset")),
            })))
        }

        async fn open_read_chunks_fresh(&self, _request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            self.fresh_chunk_opens.fetch_add(1, Ordering::Relaxed);
            if self.chunk_returns_none {
                Ok(None)
            } else {
                Err(DiskError::FileNotFound)
            }
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            panic!("open_write should not be used in terminal fresh-open tests");
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir should not be used in terminal fresh-open tests");
        }

        fn name(&self) -> &'static str {
            "terminal-fresh-open-test"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    fn resume_step_reader(step: ResumeReadStep) -> FileReader {
        match step {
            ResumeReadStep::PartialThenReset(data) => Box::new(PartialThenErrorReader {
                cursor: Cursor::new(data),
                error: Some(io::Error::new(std_io::ErrorKind::ConnectionReset, "stream reset")),
            }),
            ResumeReadStep::Data(data) => Box::new(Cursor::new(data)),
            ResumeReadStep::Eof => Box::new(Cursor::new(Vec::new())),
        }
    }

    fn resume_step_chunk_reader(step: ResumeReadStep) -> rustfs_rio::ChunkReaderBox {
        match step {
            ResumeReadStep::PartialThenReset(data) => Box::new(ChunkPartialThenErrorReader {
                data: Some(Bytes::from(data)),
                error: Some(io::Error::new(std_io::ErrorKind::ConnectionReset, "stream reset")),
            }),
            ResumeReadStep::Data(data) => Box::new(ChunkPartialThenErrorReader {
                data: Some(Bytes::from(data)),
                error: None,
            }),
            ResumeReadStep::Eof => Box::new(ChunkPartialThenErrorReader { data: None, error: None }),
        }
    }

    #[async_trait::async_trait]
    impl InternodeDataTransport for ResumeTransport {
        async fn open_read(&self, request: ReadStreamRequest) -> Result<FileReader> {
            self.read_requests
                .lock()
                .expect("read request lock should not be poisoned")
                .push(request);
            let step = self
                .read_steps
                .lock()
                .expect("read steps lock should not be poisoned")
                .remove(0);
            Ok(resume_step_reader(step))
        }

        async fn open_read_fresh(&self, request: ReadStreamRequest) -> Result<FileReader> {
            self.fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .push(request.clone());
            self.open_read(request).await
        }

        async fn open_read_chunks(&self, request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            self.chunk_requests
                .lock()
                .expect("chunk request lock should not be poisoned")
                .push(request);
            let step = self
                .chunk_steps
                .lock()
                .expect("chunk steps lock should not be poisoned")
                .remove(0);
            Ok(Some(resume_step_chunk_reader(step)))
        }

        async fn open_read_chunks_fresh(&self, request: ReadStreamRequest) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
            self.fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .push(request.clone());
            self.open_read_chunks(request).await
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            panic!("open_write should not be used in remote read resume tests");
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir should not be used in remote read resume tests");
        }

        fn name(&self) -> &'static str {
            "resume-test"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    fn resume_request(length: usize) -> ReadStreamRequest {
        ReadStreamRequest {
            endpoint: "http://remote".to_string(),
            disk: "disk".to_string(),
            volume: "volume".to_string(),
            path: "path".to_string(),
            offset: 7,
            length,
            stall_timeout: None,
        }
    }

    fn partial_hashed_shard(shard_size: usize) -> (rustfs_utils::HashAlgorithm, Vec<u8>, usize) {
        let checksum = rustfs_utils::HashAlgorithm::HighwayHash256S;
        let data = vec![0x5a; shard_size];
        let hash_bytes = {
            let hash = checksum.hash_encode(&data);
            hash.as_ref().to_vec()
        };
        let hash_len = hash_bytes.len();
        let encoded_length = hash_len + data.len();
        let mut prefix = Vec::with_capacity(hash_len + shard_size / 2);
        prefix.extend_from_slice(&hash_bytes);
        prefix.extend_from_slice(&data[..shard_size / 2]);
        (checksum, prefix, encoded_length)
    }

    #[test]
    fn remote_read_error_conversion_preserves_recovery_classification() {
        for disk_error in [DiskError::Timeout, DiskError::SourceStalled] {
            let error = remote_read_error_to_io(disk_error);
            assert_eq!(error.kind(), std_io::ErrorKind::TimedOut);
        }

        let error = remote_read_error_to_io(DiskError::Timeout);
        assert!(
            error
                .get_ref()
                .and_then(|source| source.downcast_ref::<crate::disk::error::TerminalReadError>())
                .is_some()
        );
        assert!(matches!(DiskError::from(error), DiskError::Timeout));

        let error = remote_read_error_to_io(DiskError::SourceStalled);
        assert!(matches!(DiskError::from(error), DiskError::SourceStalled));

        let error =
            remote_read_error_to_io(DiskError::Io(io::Error::new(std_io::ErrorKind::ConnectionReset, "connection reset")));
        assert_eq!(error.kind(), std_io::ErrorKind::ConnectionReset);
        assert!(crate::disk::error::is_terminal_read_error(&error));
        assert!(matches!(DiskError::from(error), DiskError::Io(inner) if inner.kind() == std_io::ErrorKind::ConnectionReset));
    }

    #[test]
    fn remote_reader_zero_capacity_poll_is_a_noop() {
        let transport: Arc<dyn InternodeDataTransport> = Arc::new(PendingFreshOpenTransport::default());
        let mut reader = RetryingRemoteReader::new_with_timeouts(
            Box::new(Cursor::new(b"x".to_vec())),
            transport,
            resume_request(1),
            None,
            None,
        );
        let mut empty = [];
        let mut read_buf = ReadBuf::new(&mut empty);
        let mut cx = Context::from_waker(std::task::Waker::noop());

        assert!(matches!(Pin::new(&mut reader).poll_read(&mut cx, &mut read_buf), Poll::Ready(Ok(()))));
        assert!(reader.reader.is_some(), "zero-capacity polls must not retire the remote reader");

        let mut output = Vec::new();
        futures::executor::block_on(reader.read_to_end(&mut output)).expect("the reader should remain usable");
        assert_eq!(output, b"x");
    }

    #[tokio::test(start_paused = true)]
    async fn remote_reader_fresh_open_timeout_preserves_timed_out_kind() {
        let transport = Arc::new(PendingFreshOpenTransport::default());
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let mut reader = RetryingRemoteReader::new_with_timeouts(
            resume_step_reader(ResumeReadStep::PartialThenReset(Vec::new())),
            transport_for_reader,
            resume_request(1),
            None,
            Some(Duration::from_secs(1)),
        );

        let error = reader
            .read_to_end(&mut Vec::new())
            .await
            .expect_err("a hung fresh open must surface its recovery timeout");

        assert_eq!(error.kind(), std_io::ErrorKind::TimedOut);
        assert!(
            error
                .get_ref()
                .and_then(|source| source.downcast_ref::<crate::disk::error::TerminalReadError>())
                .is_some()
        );
        assert!(matches!(DiskError::from(error), DiskError::Timeout));
        assert_eq!(transport.fresh_read_drops.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn remote_chunk_reader_fresh_open_timeout_preserves_timed_out_kind() {
        let transport = Arc::new(PendingFreshOpenTransport::default());
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let mut reader = RetryingRemoteChunkReader::new_with_timeouts(
            resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"x".to_vec())),
            transport_for_reader,
            resume_request(2),
            None,
            Some(Duration::from_secs(1)),
        );

        let error = reader
            .read_to_end(&mut Vec::new())
            .await
            .expect_err("a hung fresh chunk open must surface its recovery timeout");

        assert_eq!(error.kind(), std_io::ErrorKind::TimedOut);
        assert!(
            error
                .get_ref()
                .and_then(|source| source.downcast_ref::<crate::disk::error::TerminalReadError>())
                .is_some()
        );
        assert!(matches!(DiskError::from(error), DiskError::Timeout));
        assert_eq!(transport.fresh_chunk_drops.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn remote_chunk_reader_unbounded_clean_eof_wins_over_speculative_resume() {
        let transport = Arc::new(PendingFreshOpenTransport {
            initial_chunk_eof: true,
            ..PendingFreshOpenTransport::default()
        });
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let mut reader = RetryingRemoteChunkReader::new_with_timeouts(
            resume_step_chunk_reader(ResumeReadStep::Eof),
            transport_for_reader,
            resume_request(0),
            Some(Duration::ZERO),
            Some(Duration::from_secs(1)),
        );

        let mut output = Vec::new();
        reader
            .read_to_end(&mut output)
            .await
            .expect("clean EOF from an unbounded original stream should finish the read");
        assert!(output.is_empty());
        // The executor may abort the speculative task before it is first
        // polled, in which case the pending-open future never constructs its
        // drop probe.  The dedicated drop-cancellation tests cover the
        // already-polled case; this regression only needs to establish that a
        // clean unbounded EOF is not converted into a recovery timeout.
    }

    #[tokio::test(start_paused = true)]
    async fn remote_reader_fresh_open_non_timeout_error_is_retired_from_adaptive_decode() {
        let transport = Arc::new(TerminalFreshOpenTransport::new(false));
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let retry = RetryingRemoteReader::new_with_timeouts(
            resume_step_reader(ResumeReadStep::PartialThenReset(Vec::new())),
            transport_for_reader,
            resume_request(8),
            None,
            Some(Duration::from_secs(1)),
        );
        let shard = BitrotReader::new(ShardReader::Stream(Box::new(retry)), 8, rustfs_utils::HashAlgorithm::None, false);
        let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, 8), 0, 16);

        let (_, first_errors) = parallel.read().await;
        assert!(matches!(first_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(transport.fresh_read_opens.load(Ordering::Relaxed), 1);

        let (_, second_errors) = parallel.read().await;
        assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(transport.fresh_read_opens.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn remote_chunk_reader_missing_fresh_reader_is_retired_from_adaptive_decode() {
        let transport = Arc::new(TerminalFreshOpenTransport::new(true));
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let retry = RetryingRemoteChunkReader::new_with_timeouts(
            resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"x".to_vec())),
            transport_for_reader,
            resume_request(8),
            None,
            Some(Duration::from_secs(1)),
        );
        let shard = BitrotReader::new(ShardReader::Chunked(Box::new(retry)), 8, rustfs_utils::HashAlgorithm::None, false);
        let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, 8), 0, 16);

        let (_, first_errors) = parallel.read().await;
        assert!(
            matches!(first_errors.first().and_then(Option::as_ref), Some(DiskError::Io(error)) if error.kind() == std_io::ErrorKind::Other),
            "unexpected first errors: {first_errors:?}"
        );
        assert_eq!(transport.fresh_chunk_opens.load(Ordering::Relaxed), 1);

        let (_, second_errors) = parallel.read().await;
        assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(transport.fresh_chunk_opens.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn remote_reader_fresh_open_short_eof_is_retired_from_adaptive_decode() {
        // A successful fresh open can still end before the bounded request.
        // Treat that as terminal immediately so the next stripe does not poll
        // an already exhausted reader and defer the failure to BitrotReader.
        let transport = Arc::new(ResumeTransport::with_read_steps(vec![ResumeReadStep::Eof]));
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let retry = RetryingRemoteReader::new_with_timeouts(
            resume_step_reader(ResumeReadStep::PartialThenReset(b"01".to_vec())),
            transport_for_reader,
            resume_request(7),
            None,
            None,
        );
        let shard = BitrotReader::new(ShardReader::Stream(Box::new(retry)), 7, rustfs_utils::HashAlgorithm::None, false);
        let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, 7), 0, 14);

        let (_, first_errors) = parallel.read().await;
        assert!(matches!(
            first_errors.first().and_then(Option::as_ref),
            Some(DiskError::Io(error)) if error.kind() == std_io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(
            transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .len(),
            1
        );

        let (_, second_errors) = parallel.read().await;
        assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(
            transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn remote_chunk_reader_fresh_open_short_eof_is_retired_from_adaptive_decode() {
        let transport = Arc::new(ResumeTransport::with_chunk_steps(vec![ResumeReadStep::Eof]));
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let retry = RetryingRemoteChunkReader::new_with_timeouts(
            resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"01".to_vec())),
            transport_for_reader,
            resume_request(7),
            None,
            None,
        );
        let shard = BitrotReader::new(ShardReader::Chunked(Box::new(retry)), 7, rustfs_utils::HashAlgorithm::None, false);
        let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, 7), 0, 14);

        let (_, first_errors) = parallel.read().await;
        assert!(matches!(
            first_errors.first().and_then(Option::as_ref),
            Some(DiskError::Io(error)) if error.kind() == std_io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(
            transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .len(),
            1
        );

        let (_, second_errors) = parallel.read().await;
        assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(
            transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn remote_reader_second_body_reset_is_retired_from_adaptive_decode() {
        // The first connection emits a prefix, the one permitted fresh
        // connection emits another prefix, and then resets again.  The second
        // reset must retire the reader so the next stripe cannot consume a
        // misaligned stream.
        let transport = Arc::new(ResumeTransport::with_read_steps(vec![ResumeReadStep::PartialThenReset(b"23".to_vec())]));
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let retry = RetryingRemoteReader::new_with_timeouts(
            resume_step_reader(ResumeReadStep::PartialThenReset(b"01".to_vec())),
            transport_for_reader,
            resume_request(7),
            None,
            None,
        );
        let shard = BitrotReader::new(ShardReader::Stream(Box::new(retry)), 7, rustfs_utils::HashAlgorithm::None, false);
        let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, 7), 0, 14);

        let (_, first_errors) = parallel.read().await;
        assert!(matches!(
            first_errors.first().and_then(Option::as_ref),
            Some(DiskError::Io(error)) if error.kind() == std_io::ErrorKind::ConnectionReset
        ));
        assert_eq!(
            transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .len(),
            1
        );

        let (_, second_errors) = parallel.read().await;
        assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(
            transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn remote_chunk_reader_second_body_reset_is_retired_from_adaptive_decode() {
        let transport = Arc::new(ResumeTransport::with_chunk_steps(vec![ResumeReadStep::PartialThenReset(b"23".to_vec())]));
        let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
        let retry = RetryingRemoteChunkReader::new_with_timeouts(
            resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"01".to_vec())),
            transport_for_reader,
            resume_request(7),
            None,
            None,
        );
        let shard = BitrotReader::new(ShardReader::Chunked(Box::new(retry)), 7, rustfs_utils::HashAlgorithm::None, false);
        let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, 7), 0, 14);

        let (_, first_errors) = parallel.read().await;
        assert!(matches!(
            first_errors.first().and_then(Option::as_ref),
            Some(DiskError::Io(error)) if error.kind() == std_io::ErrorKind::ConnectionReset
        ));
        assert_eq!(
            transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .len(),
            1
        );

        let (_, second_errors) = parallel.read().await;
        assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        assert_eq!(
            transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .len(),
            1
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remote_reader_hashed_timeout_is_retired_from_adaptive_decode() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("5"))], async {
            const SHARD_SIZE: usize = 64;
            let (checksum, encoded_prefix, encoded_length) = partial_hashed_shard(SHARD_SIZE);
            let transport = Arc::new(PendingFreshOpenTransport::default());
            let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
            let retry = RetryingRemoteReader::new_with_timeouts(
                resume_step_reader(ResumeReadStep::PartialThenReset(encoded_prefix)),
                transport_for_reader,
                resume_request(encoded_length),
                None,
                Some(Duration::from_secs(1)),
            );
            let shard = BitrotReader::new(ShardReader::Stream(Box::new(retry)), SHARD_SIZE, checksum, false);
            let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, SHARD_SIZE), 0, SHARD_SIZE * 2);

            let (first_buffers, first_errors) = parallel.read().await;
            assert!(first_buffers.first().and_then(Option::as_ref).is_none());
            assert!(matches!(first_errors.first().and_then(Option::as_ref), Some(DiskError::Timeout)));
            assert_eq!(transport.fresh_read_drops.load(Ordering::Relaxed), 1);

            // A TimedOut error retires the dead slot. The next stripe therefore
            // reports the slot as unavailable instead of polling a reader whose
            // fresh connection already timed out.
            let (_, second_errors) = parallel.read().await;
            assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remote_chunk_reader_hashed_timeout_is_retired_from_adaptive_decode() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("5"))], async {
            const SHARD_SIZE: usize = 64;
            let (checksum, encoded_prefix, encoded_length) = partial_hashed_shard(SHARD_SIZE);
            let transport = Arc::new(PendingFreshOpenTransport::default());
            let transport_for_reader: Arc<dyn InternodeDataTransport> = transport.clone();
            let retry = RetryingRemoteChunkReader::new_with_timeouts(
                resume_step_chunk_reader(ResumeReadStep::PartialThenReset(encoded_prefix)),
                transport_for_reader,
                resume_request(encoded_length),
                None,
                Some(Duration::from_secs(1)),
            );
            let shard = BitrotReader::new(ShardReader::Chunked(Box::new(retry)), SHARD_SIZE, checksum, false);
            let mut parallel = ParallelReader::new(vec![Some(shard)], Erasure::new(1, 0, SHARD_SIZE), 0, SHARD_SIZE * 2);

            let (first_buffers, first_errors) = parallel.read().await;
            assert!(first_buffers.first().and_then(Option::as_ref).is_none());
            assert!(matches!(first_errors.first().and_then(Option::as_ref), Some(DiskError::Timeout)));
            assert_eq!(transport.fresh_chunk_drops.load(Ordering::Relaxed), 1);

            let (_, second_errors) = parallel.read().await;
            assert!(matches!(second_errors.first().and_then(Option::as_ref), Some(DiskError::FileNotFound)));
        })
        .await;
    }

    #[tokio::test]
    async fn remote_read_retries_preserve_signed_admission_after_sender_scope_ends() {
        use crate::cluster::rpc::{rpc_background_admission, verify_rpc_signature};
        use crate::disk::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        crate::runtime::sources::ensure_test_rpc_secret();
        for background in [false, true] {
            for chunked in [false, true] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("retry listener");
                let address = listener.local_addr().expect("retry address");
                let server = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.expect("fresh connection");
                    let mut bytes = Vec::new();
                    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        let mut chunk = [0; 1024];
                        let read = socket.read(&mut chunk).await.expect("retry request");
                        assert!(read > 0 && bytes.len() < 16 * 1024, "bounded complete headers");
                        bytes.extend_from_slice(&chunk[..read]);
                    }
                    let request = std::str::from_utf8(&bytes).expect("HTTP request");
                    let mut lines = request.split("\r\n");
                    let target = lines
                        .next()
                        .expect("request line")
                        .split_whitespace()
                        .nth(1)
                        .expect("target")
                        .to_owned();
                    let mut headers = http::HeaderMap::new();
                    for line in lines.take_while(|line| !line.is_empty()) {
                        let (name, value) = line.split_once(':').expect("header");
                        headers.append(
                            http::header::HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                            http::HeaderValue::from_str(value.trim()).expect("header value"),
                        );
                    }
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 6\r\nconnection: close\r\n\r\n456789")
                        .await
                        .expect("retry response");
                    (target, headers)
                });
                let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
                let request = ReadStreamRequest {
                    endpoint: format!("http://{address}"),
                    ..resume_request(10)
                };
                let create = async {
                    let transport = Arc::new(TcpHttpInternodeDataTransport);
                    if chunked {
                        Box::new(RetryingRemoteChunkReader::new_with_timeouts(
                            resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec())),
                            transport,
                            request,
                            None,
                            None,
                        )) as FileReader
                    } else {
                        Box::new(RetryingRemoteReader::new_with_timeouts(
                            resume_step_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec())),
                            transport,
                            request,
                            None,
                            None,
                        )) as FileReader
                    }
                };
                let mut reader = if background {
                    with_background_resource_unit(gate.try_acquire().expect("sender admission"), create).await
                } else {
                    create.await
                };
                assert_eq!(gate.snapshot().active, 0, "retry reader cannot retain sender disk capacity");
                let mut output = Vec::new();
                tokio::time::timeout(
                    Duration::from_secs(5),
                    with_rpc_background_request(!background, reader.read_to_end(&mut output)),
                )
                .await
                .expect("bounded retry")
                .expect("resumed body");
                assert_eq!(output, b"0123456789", "chunked={chunked}, background={background}");
                let (target, headers) = server.await.expect("captured retry");
                assert!(target.contains("offset=11") && target.contains("length=6"), "{target}");
                assert_eq!(rpc_background_admission(&headers).expect("admission marker"), background);
                verify_rpc_signature(&target, &http::Method::GET, &headers).expect("signed retry class");
            }
        }
    }

    #[tokio::test]
    async fn remote_reader_resumes_from_emitted_bytes_without_duplicates() {
        let transport = Arc::new(ResumeTransport::with_read_steps(vec![ResumeReadStep::Data(b"456789".to_vec())]));
        let request = resume_request(10);
        let reader = resume_step_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec()));
        let mut reader = RetryingRemoteReader::new_with_timeouts(reader, transport.clone(), request, None, None);
        let mut output = Vec::new();
        reader
            .read_to_end(&mut output)
            .await
            .expect("one body reset should be resumed");

        assert_eq!(output, b"0123456789");
        let requests = transport
            .read_requests
            .lock()
            .expect("read request lock should not be poisoned");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].offset, 11);
        assert_eq!(requests[0].length, 6);
        assert_eq!(
            transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn remote_chunk_reader_resumes_from_emitted_bytes_without_duplicates() {
        let transport = Arc::new(ResumeTransport::with_chunk_steps(vec![ResumeReadStep::Data(b"456789".to_vec())]));
        let request = resume_request(10);
        let reader = resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec()));
        let mut reader = RetryingRemoteChunkReader::new_with_timeouts(reader, transport.clone(), request, None, None);
        let mut output = Vec::new();
        reader
            .read_to_end(&mut output)
            .await
            .expect("chunk body reset should be resumed");

        assert_eq!(output, b"0123456789");
        let requests = transport
            .chunk_requests
            .lock()
            .expect("chunk request lock should not be poisoned");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].offset, 11);
        assert_eq!(requests[0].length, 6);
        assert_eq!(
            transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .len(),
            1
        );
    }

    #[derive(Clone, Copy)]
    enum ParallelResumePath {
        Regular,
        Chunk,
    }

    async fn assert_parallel_resume_case(
        path: ParallelResumePath,
        initial_delay: Duration,
        initial_next_delay: Option<Duration>,
        fresh_delay: Duration,
        expect_success: bool,
    ) {
        const DATA: &[u8] = b"data";
        let transport = Arc::new(match initial_next_delay {
            Some(next_delay) => ParallelResumeTransport::with_initial_next_data(initial_delay, next_delay, fresh_delay),
            None => ParallelResumeTransport::new(initial_delay, fresh_delay),
        });
        let remote_disk = new_remote_disk_with_transport(transport.clone()).await;
        let erasure = Erasure::new(1, 1, DATA.len());
        let (buffers, errors) = match path {
            ParallelResumePath::Regular => {
                let reader = remote_disk
                    .read_file_stream("bucket", "object/part.1", 0, DATA.len())
                    .await
                    .expect("initial remote reader should open");
                let readers = vec![
                    Some(BitrotReader::new(reader, DATA.len(), rustfs_utils::HashAlgorithm::None, false)),
                    None,
                ];
                ParallelReader::new_with_metrics_path_and_reconstruction_verification(readers, erasure, 0, DATA.len(), None)
                    .read()
                    .await
            }
            ParallelResumePath::Chunk => {
                let reader = remote_disk
                    .read_file_stream_chunks("bucket", "object/part.1", 0, DATA.len())
                    .await
                    .expect("initial remote chunk reader should open")
                    .expect("chunk transport should return a reader");
                let readers = vec![
                    Some(BitrotReader::new(
                        ShardReader::Chunked(reader),
                        DATA.len(),
                        rustfs_utils::HashAlgorithm::None,
                        false,
                    )),
                    None,
                ];
                ParallelReader::new_with_metrics_path_and_reconstruction_verification(readers, erasure, 0, DATA.len(), None)
                    .read()
                    .await
            }
        };

        if expect_success {
            assert_eq!(buffers[0].as_deref(), Some(DATA));
            assert!(errors[0].is_none());
        } else {
            assert!(buffers[0].is_none());
            assert!(matches!(errors[0], Some(DiskError::Timeout)));
        }
        let requests = match path {
            ParallelResumePath::Regular => transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned"),
            ParallelResumePath::Chunk => transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned"),
        };
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].offset, 2);
        assert_eq!(requests[0].length, 2);
    }

    async fn assert_parallel_resume_path(path: ParallelResumePath) {
        assert_parallel_resume_case(path, Duration::ZERO, None, Duration::from_millis(100), true).await;
        assert_parallel_resume_case(path, Duration::from_millis(500), None, Duration::from_millis(100), true).await;
        assert_parallel_resume_case(path, Duration::ZERO, None, Duration::from_millis(500), false).await;
        assert_parallel_resume_case(
            path,
            Duration::from_millis(650),
            Some(Duration::from_millis(700)),
            Duration::from_millis(500),
            true,
        )
        .await;
    }

    async fn assert_retry_drop_cancels_fresh_open(path: ParallelResumePath) {
        let transport = Arc::new(PendingFreshOpenTransport::default());
        let remote_disk = new_remote_disk_with_transport(transport.clone()).await;
        let mut output = [0_u8; 1];
        match path {
            ParallelResumePath::Regular => {
                let mut reader = remote_disk
                    .read_file_stream("bucket", "object/part.1", 0, 1)
                    .await
                    .expect("initial remote reader should open");
                assert!(
                    time::timeout(Duration::from_millis(20), reader.read(&mut output))
                        .await
                        .is_err()
                );
                drop(reader);
            }
            ParallelResumePath::Chunk => {
                let mut reader = remote_disk
                    .read_file_stream_chunks("bucket", "object/part.1", 0, 1)
                    .await
                    .expect("initial remote chunk reader should open")
                    .expect("chunk transport should return a reader");
                assert!(
                    time::timeout(Duration::from_millis(20), reader.read(&mut output))
                        .await
                        .is_err()
                );
                drop(reader);
            }
        }
        time::timeout(Duration::from_secs(1), async {
            loop {
                let drops = match path {
                    ParallelResumePath::Regular => transport.fresh_read_drops.load(Ordering::Relaxed),
                    ParallelResumePath::Chunk => transport.fresh_chunk_drops.load(Ordering::Relaxed),
                };
                if drops == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the retrying reader should cancel the pending fresh open");
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remote_reader_recovers_body_stall_through_parallel_reader() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("1"))], async {
            assert_parallel_resume_path(ParallelResumePath::Regular).await;
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remote_chunk_reader_recovers_body_stall_through_parallel_reader() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("1"))], async {
            assert_parallel_resume_path(ParallelResumePath::Chunk).await;
        })
        .await;
    }

    #[tokio::test]
    async fn remote_reader_drop_cancels_pending_fresh_open() {
        assert_retry_drop_cancels_fresh_open(ParallelResumePath::Regular).await;
    }

    #[tokio::test]
    async fn remote_chunk_reader_drop_cancels_pending_fresh_open() {
        assert_retry_drop_cancels_fresh_open(ParallelResumePath::Chunk).await;
    }

    #[tokio::test]
    async fn remote_reader_treats_error_after_requested_length_as_eof() {
        let transport = Arc::new(ResumeTransport::default());
        let reader = resume_step_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec()));
        let mut reader = RetryingRemoteReader::new_with_timeouts(reader, transport.clone(), resume_request(4), None, None);
        let mut output = Vec::new();

        reader
            .read_to_end(&mut output)
            .await
            .expect("error after the requested bytes should not trigger a redundant resume");
        assert_eq!(output, b"0123");
        assert!(
            transport
                .fresh_read_requests
                .lock()
                .expect("fresh read request lock should not be poisoned")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn remote_chunk_reader_treats_error_after_requested_length_as_eof() {
        let transport = Arc::new(ResumeTransport::default());
        let reader = resume_step_chunk_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec()));
        let mut reader = RetryingRemoteChunkReader::new_with_timeouts(reader, transport.clone(), resume_request(4), None, None);
        let mut output = Vec::new();

        reader
            .read_to_end(&mut output)
            .await
            .expect("error after the requested bytes should not trigger a redundant chunk resume");
        assert_eq!(output, b"0123");
        assert!(
            transport
                .fresh_chunk_requests
                .lock()
                .expect("fresh chunk request lock should not be poisoned")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn remote_reader_retries_at_most_once_and_preserves_non_retryable_errors() {
        let transport = Arc::new(ResumeTransport::with_read_steps(vec![ResumeReadStep::PartialThenReset(b"456".to_vec())]));
        let mut reader = RetryingRemoteReader::new_with_timeouts(
            resume_step_reader(ResumeReadStep::PartialThenReset(b"0123".to_vec())),
            transport.clone(),
            resume_request(7),
            None,
            None,
        );
        let error = reader
            .read_to_end(&mut Vec::new())
            .await
            .expect_err("second reset must not retry");
        assert_eq!(error.kind(), std_io::ErrorKind::ConnectionReset);
        assert_eq!(
            transport
                .read_requests
                .lock()
                .expect("read request lock should not be poisoned")
                .len(),
            1
        );

        let transport = Arc::new(ResumeTransport::default());
        let reader = PartialThenErrorReader {
            cursor: Cursor::new(b"data".to_vec()),
            error: Some(io::Error::new(std_io::ErrorKind::PermissionDenied, "permission denied")),
        };
        let mut reader =
            RetryingRemoteReader::new_with_timeouts(Box::new(reader), transport.clone(), resume_request(4), None, None);
        let error = reader
            .read_to_end(&mut Vec::new())
            .await
            .expect_err("non-retryable errors must not retry");
        assert_eq!(error.kind(), std_io::ErrorKind::PermissionDenied);
        assert!(
            transport
                .read_requests
                .lock()
                .expect("read request lock should not be poisoned")
                .is_empty()
        );
    }

    #[test]
    fn resumed_read_request_checks_large_offsets() {
        let request = ReadStreamRequest {
            offset: usize::MAX - 1,
            length: 0,
            ..resume_request(0)
        };
        assert!(resumed_read_request(&request, 2).is_err());

        let request = resume_request(4);
        assert!(resumed_read_request(&request, 5).is_err());
    }

    fn init_tracing(filter_level: Level) {
        INIT.call_once(|| {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .with_max_level(filter_level)
                .with_timer(tracing_subscriber::fmt::time::UtcTime::rfc_3339())
                .with_thread_names(true)
                .try_init();
        });
    }

    #[tokio::test]
    async fn test_remote_disk_creation() {
        let url = url::Url::parse("http://example.com:9000/path").expect("operation should succeed");
        let endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: 0,
            set_idx: 1,
            disk_idx: 2,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");

        assert!(!remote_disk.is_local());
        assert_eq!(remote_disk.endpoint.url, url);
        assert_eq!(remote_disk.endpoint.pool_idx, 0);
        assert_eq!(remote_disk.endpoint.set_idx, 1);
        assert_eq!(remote_disk.endpoint.disk_idx, 2);
        assert_eq!(remote_disk.host_name(), "example.com:9000");
    }

    #[tokio::test]
    async fn test_remote_disk_basic_properties() {
        let url = url::Url::parse("http://remote-server:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: -1,
            set_idx: -1,
            disk_idx: -1,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");

        // Test basic properties
        assert!(!remote_disk.is_local());
        assert_eq!(remote_disk.host_name(), "remote-server:9000");
        assert!(remote_disk.to_string().contains("remote-server"));
        assert!(remote_disk.to_string().contains("9000"));

        // Test disk location
        let location = remote_disk.get_disk_location();
        assert_eq!(location.pool_idx, None);
        assert_eq!(location.set_idx, None);
        assert_eq!(location.disk_idx, None);
        assert!(!location.valid()); // None values make it invalid
    }

    #[tokio::test]
    async fn test_remote_disk_path() {
        let url = url::Url::parse("http://remote-server:9000/storage").expect("operation should succeed");
        let endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");
        let path = remote_disk.path();

        // Remote disk path should be based on the URL path
        assert!(path.to_string_lossy().contains("storage"));
    }

    #[tokio::test]
    async fn test_remote_disk_is_online_detects_active_listener() {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");

        let url =
            url::Url::parse(&format!("http://{}:{}/data/rustfs0", addr.ip(), addr.port())).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");
        assert!(remote_disk.is_online().await);

        drop(listener);
    }

    #[tokio::test]
    async fn test_remote_disk_is_online_detects_missing_listener() {
        init_tracing(Level::ERROR);

        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");
        let ip = addr.ip();
        let port = addr.port();

        drop(listener);

        let url = url::Url::parse(&format!("http://{ip}:{port}/data/rustfs0")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_ACTIVE_CHECK_INTERVAL_SECS, Some("1")),
                (rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, Some("1")),
            ],
            async {
                let disk_option = DiskOption {
                    cleanup: false,
                    health_check: true,
                };

                let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
                    .await
                    .expect("operation should succeed");
                remote_disk.enable_health_check();

                // Wait out the initial success-grace window so the active probe loop
                // actually attempts a connectivity check. Under the new
                // suspect-first semantics we only need to prove that the drive
                // transitions away from a clean Online state at least once.
                tokio::time::sleep(SKIP_IF_SUCCESS_BEFORE + Duration::from_secs(2)).await;
                assert!(
                    remote_disk.offline_duration_secs().is_some(),
                    "missing listener should transition the drive through suspect/offline tracking"
                );
                assert_ne!(
                    remote_disk.runtime_state(),
                    RuntimeDriveHealthState::Online,
                    "missing listener should not remain in a clean Online state after probing"
                );
            },
        )
        .await;
    }

    #[tokio::test]
    async fn tcp_reachability_leaves_suspect_drive_to_disk_info_recovery() {
        runtime_sources::ensure_test_rpc_secret();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind TCP-only peer");
        let addr = listener.local_addr().expect("listen address");
        let endpoint = Endpoint::try_from(format!("http://{addr}/data/rustfs0").as_str()).expect("remote endpoint");
        let disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk");
        disk.health.mark_failure(&endpoint, "test_drive_timeout");
        assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        let last_drive_success = disk.health.last_success.load(Ordering::Relaxed);
        let completed_before = disk.health.completed_ops();

        disk.enable_health_check();
        let (stream, _) = time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("active monitor makes a TCP connection")
            .expect("accept TCP connection");
        let observed = time::timeout(Duration::from_secs(2), async {
            while disk.runtime_state() == RuntimeDriveHealthState::Suspect
                && !disk.recovery_monitor_active.load(Ordering::Acquire)
            {
                tokio::task::yield_now().await;
            }
        })
        .await;

        assert!(observed.is_ok(), "the TCP-only peer must leave recovery to a drive RPC");
        assert_ne!(disk.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(disk.recovery_monitor_active.load(Ordering::Acquire));
        assert_eq!(disk.health.last_success.load(Ordering::Relaxed), last_drive_success);
        assert_eq!(disk.health.completed_ops(), completed_before);
        drop(stream);
    }

    #[tokio::test]
    async fn test_remote_disk_recovery_requires_disk_rpc_readiness() {
        init_tracing(Level::ERROR);
        runtime_sources::ensure_test_rpc_secret();

        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");
        let accept_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });

        let base_addr = format!("http://{}:{}", addr.ip(), addr.port());
        let url = url::Url::parse(&format!("{base_addr}/data/rustfs0")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let health = Arc::new(DiskHealthTracker::new());
        health.mark_failure(&endpoint, "test_failure");
        health.mark_failure(&endpoint, "test_failure");
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);
        let channel = TonicEndpoint::from_shared(base_addr.clone())
            .expect("operation should succeed")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(base_addr.clone(), channel).await;
        assert!(runtime_sources::test_node_channel_is_cached(&base_addr).await);

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_RETURNING_PROBE_INTERVAL_SECS, Some("1")),
                (rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, Some("1")),
            ],
            async {
                let cancel_token = CancellationToken::new();
                let monitor = tokio::spawn(RemoteDisk::monitor_remote_disk_recovery(
                    base_addr.clone(),
                    endpoint,
                    Arc::clone(&health),
                    cancel_token.clone(),
                ));

                tokio::time::sleep(Duration::from_millis(2_500)).await;
                cancel_token.cancel();
                let _ = monitor.await;

                assert_ne!(
                    health.runtime_state(),
                    RuntimeDriveHealthState::Online,
                    "a plain TCP listener without disk_info RPC readiness must not restore the remote disk online"
                );
                assert!(
                    !runtime_sources::test_node_channel_is_cached(&base_addr).await,
                    "failed recovery probes should evict stale cached gRPC channels"
                );
            },
        )
        .await;

        accept_task.abort();
    }

    #[tokio::test]
    async fn faulty_handle_runs_only_one_recovery_monitor() {
        let endpoint = Endpoint {
            url: url::Url::parse("http://remote-node:9000/data/rustfs0").expect("endpoint should parse"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk should construct");
        if !disk.health_check {
            return;
        }

        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        disk.spawn_recovery_monitor_if_needed();
        disk.spawn_recovery_monitor_if_needed();
        tokio::time::timeout(Duration::from_secs(1), async {
            while disk.recovery_monitor_start_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recovery monitor should start");

        assert!(disk.recovery_monitor_is_active(), "only one recovery monitor should own the handle");
        assert_eq!(
            disk.recovery_monitor_start_count(),
            1,
            "the failed compare-exchange path must not start a second monitor"
        );

        disk.cancel_token.cancel();
        tokio::time::timeout(Duration::from_secs(1), async {
            while disk.recovery_monitor_is_active() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled recovery monitor should release its single-flight state");
        assert!(!disk.recovery_monitor_is_active());
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn recovery_monitor_rearms_if_disk_fails_during_teardown() {
        runtime_sources::ensure_test_rpc_secret();
        let Some(peer) = TestGrpcPeer::spawn(Bytes::new(), Bytes::new()).await else {
            return;
        };
        let endpoint = Endpoint {
            url: url::Url::parse(&format!("{}/data/rustfs0", peer.addr)).expect("endpoint should parse"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk should construct");
        if !disk.health_check {
            peer.stop().await;
            return;
        }

        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        let hook = Arc::new(RecoveryMonitorTeardownHook::default());
        *disk.recovery_monitor_teardown_hook.lock().await = Some(Arc::clone(&hook));

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_RETURNING_PROBE_INTERVAL_SECS, Some("1")),
                (rustfs_config::ENV_DRIVE_RETURNING_SUCCESS_THRESHOLD, Some("1")),
                (rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, Some("1")),
            ],
            async {
                disk.spawn_recovery_monitor_if_needed();
                tokio::time::timeout(Duration::from_secs(5), hook.arrived.notified())
                    .await
                    .expect("first recovery monitor should reach teardown");
                assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Online);

                disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
                hook.release.notify_one();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while disk.recovery_monitor_start_count() < 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("teardown failure should re-arm recovery monitoring");
                assert!(
                    disk.recovery_monitor_is_active(),
                    "re-armed monitor should retain single-flight ownership"
                );

                disk.cancel_token.cancel();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while disk.recovery_monitor_is_active() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("cancelled re-armed monitor should release single-flight state");
            },
        )
        .await;

        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn recovery_wakeup_requires_consecutive_drive_probes_and_respects_peer_cooldown() {
        use rustfs_io_metrics::internode_metrics::{cluster_peer_should_bypass, record_peer_reachable, record_peer_unreachable};

        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("authenticated recovery peer must bind");
        let endpoint = Endpoint::try_from(format!("{}/data1", peer.addr).as_str()).expect("valid endpoint");
        let health = Arc::new(DiskHealthTracker::new());
        health.mark_offline(&endpoint, "test_outage");
        let peer_health = peer_health_for_addr(&peer.addr);
        peer.peer.reject_disk_info_call.store(3, Ordering::Release);
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_RETURNING_PROBE_INTERVAL_SECS, Some("30")),
                (rustfs_config::ENV_DRIVE_RETURNING_SUCCESS_THRESHOLD, Some("3")),
            ],
            async {
                let monitor = tokio::spawn(RemoteDisk::monitor_remote_disk_recovery(
                    peer.addr.clone(),
                    endpoint,
                    Arc::clone(&health),
                    CancellationToken::new(),
                ));
                time::timeout(Duration::from_secs(3), async {
                    while health.runtime_state() != RuntimeDriveHealthState::Returning {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("first disk_info must enter probation");
                assert!(health.is_faulty());
                assert_eq!(peer.peer.disk_info_calls(), 1);

                record_peer_unreachable(&peer.addr, 1);
                assert!(!cluster_peer_should_bypass(&peer.addr, Duration::from_secs(30)));
                peer_health.notify_recovery_probe();
                time::sleep(Duration::from_millis(150)).await;
                assert_eq!(peer.peer.disk_info_calls(), 1, "wake must respect the shared offline probe window");
                record_peer_reachable(&peer.addr);
                time::timeout(Duration::from_secs(3), async {
                    while health.runtime_state() != RuntimeDriveHealthState::Offline {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("third disk_info rejection must restart probation");
                assert_eq!(peer.peer.disk_info_calls(), 3);
                assert!(health.is_faulty());
                assert_eq!(health.online_recovery_epoch(), 0);

                peer_health.notify_recovery_probe();
                time::timeout(Duration::from_secs(3), monitor)
                    .await
                    .expect("one wake must drive all remaining checks before the normal interval")
                    .expect("recovery monitor must finish");
                assert_eq!(peer.peer.disk_info_calls(), 6, "three fresh successes required after rejection");
                assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
                assert_eq!(health.online_recovery_epoch(), 1);
            },
        )
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn recovery_monitor_restores_online_then_real_reads_use_replacement_handle() {
        runtime_sources::ensure_test_rpc_secret();
        let mut format = crate::layout::format::FormatV3::new(1, 1);
        let disk_id = format.erasure.sets[0][0];
        format.erasure.this = disk_id;
        let format_data = Bytes::from(format.to_json().expect("test format should serialize"));
        let Some(peer) = TestGrpcPeer::spawn(format_data, Bytes::from_static(b"replacement-data")).await else {
            return;
        };
        let url = url::Url::parse(&format!("{}/data/rustfs0", peer.addr)).expect("endpoint should parse");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk should construct");
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_RETURNING_PROBE_INTERVAL_SECS, Some("1")),
                (rustfs_config::ENV_DRIVE_RETURNING_SUCCESS_THRESHOLD, Some("3")),
                (rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, Some("1")),
            ],
            async {
                let monitor = tokio::spawn(RemoteDisk::monitor_remote_disk_recovery(
                    disk.addr.clone(),
                    endpoint.clone(),
                    Arc::clone(&disk.health),
                    disk.cancel_token.clone(),
                ));

                tokio::time::timeout(Duration::from_secs(5), async {
                    while disk.runtime_state() != RuntimeDriveHealthState::Online {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .expect("three authenticated recovery probes should restore the disk online");
                monitor.await.expect("recovery monitor should exit after restoring Online");

                assert_eq!(
                    peer.peer.disk_info_calls(),
                    3,
                    "RemoteDisk recovery requires the configured three successful disk_info probes"
                );
                let recovered_read = disk.read_all("bucket", "object").await.expect("recovered handle should read");
                assert_eq!(recovered_read, Bytes::from_static(b"replacement-data"));

                let old_disk = crate::disk::new_disk(
                    &endpoint,
                    &DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("old slot disk should construct");
                let set_disks = crate::set_disk::SetDisks::new(
                    "remote-recovery-test".to_string(),
                    Arc::new(tokio::sync::RwLock::new(vec![Some(old_disk.clone())])),
                    1,
                    0,
                    0,
                    0,
                    vec![endpoint.clone()],
                    format,
                    Vec::new(),
                )
                .await;
                set_disks.disks.write().await[0] = None;
                set_disks.renew_disk(&endpoint).await;

                let slots = set_disks.disks.read().await;
                let replacement = slots[0]
                    .as_ref()
                    .expect("renew_disk should publish the replacement slot")
                    .clone();
                drop(slots);
                assert!(!Arc::ptr_eq(&replacement, &old_disk), "renew_disk must replace the stale slot handle");
                let replacement_read = replacement
                    .read_all("bucket", "object")
                    .await
                    .expect("production slot should route real reads through the replacement");
                assert_eq!(replacement_read, Bytes::from_static(b"replacement-data"));
                let object_reads = peer.peer.object_read_all_disks();
                assert_eq!(object_reads.len(), 2, "standalone and production-slot reads should both reach the peer");
                assert_eq!(object_reads[1], disk_id.to_string(), "production slot must use the renewed disk identity");
                assert!(peer.peer.read_all_calls() >= 3, "renewal must read format metadata before the slot read");
                disk.cancel_token.cancel();
                old_disk.close().await.expect("old slot disk should close");
                replacement.close().await.expect("replacement slot disk should close");
            },
        )
        .await;

        peer.stop().await;
    }

    async fn missing_read_set(peer: &TestGrpcPeer, format: crate::layout::format::FormatV3) -> Arc<crate::set_disk::SetDisks> {
        let count = format.erasure.sets[0].len();
        let endpoints = (0..count)
            .map(|index| Endpoint {
                url: url::Url::parse(&format!("{}/data/rustfs{index}", peer.addr)).expect("endpoint should parse"),
                is_local: false,
                pool_idx: 0,
                set_idx: 0,
                disk_idx: i32::try_from(index).expect("fixture index fits"),
            })
            .collect();
        crate::set_disk::SetDisks::new(
            "missing-read-test".to_string(),
            Arc::new(tokio::sync::RwLock::new(vec![None; count])),
            count,
            0,
            0,
            0,
            endpoints,
            format,
            Vec::new(),
        )
        .await
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_reconnect_before_periodic_monitor_and_coalesce() {
        runtime_sources::ensure_test_rpc_secret();
        let mut format = crate::layout::format::FormatV3::new(1, 1);
        let disk_id = format.erasure.sets[0][0];
        format.erasure.this = disk_id;
        let Some(peer) = TestGrpcPeer::spawn(
            Bytes::from(format.to_json().expect("format should serialize")),
            Bytes::from_static(b"startup-recovered-data"),
        )
        .await
        else {
            panic!("authenticated regression peer is required");
        };
        let set = missing_read_set(&peer, format).await;
        let snapshots = futures::future::join_all((0..8).map(|_| set.get_disks_for_data_read())).await;
        let disk = snapshots[0][0]
            .as_ref()
            .expect("a ready peer must be usable before the periodic reconnect");
        for snapshot in &snapshots {
            assert!(Arc::ptr_eq(
                disk,
                snapshot[0]
                    .as_ref()
                    .expect("every waiting read should observe the same handle")
            ));
        }
        assert_eq!(peer.peer.read_all_calls(), 1, "concurrent requests must share the format probe");
        assert_eq!(disk.get_disk_id().await.expect("disk identity should be available"), Some(disk_id));
        let raw = disk
            .read_all("bucket", "object")
            .await
            .expect("reconnected handle should read data");
        assert_eq!(raw, Bytes::from_static(b"startup-recovered-data"));
        assert_eq!(peer.peer.object_read_all_disks(), vec![disk_id.to_string()]);
        let healthy = set.get_disks_for_data_read().await;
        assert!(Arc::ptr_eq(disk, healthy[0].as_ref().expect("healthy handle must remain registered")));
        assert_eq!(peer.peer.read_all_calls(), 2, "healthy reads must not re-probe the format");
        disk.close().await.expect("reconnected disk should close");
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_reject_foreign_format_and_back_off() {
        runtime_sources::ensure_test_rpc_secret();
        let reference = crate::layout::format::FormatV3::new(1, 1);
        let mut foreign = reference.clone();
        foreign.id = Uuid::new_v4();
        foreign.erasure.this = reference.erasure.sets[0][0];
        let Some(peer) = TestGrpcPeer::spawn(
            Bytes::from(foreign.to_json().expect("foreign format should serialize")),
            Bytes::from_static(b"foreign-data"),
        )
        .await
        else {
            panic!("authenticated regression peer is required");
        };
        let set = missing_read_set(&peer, reference).await;
        assert!(
            set.get_disks_for_data_read().await[0].is_none(),
            "a matching disk ID cannot authorize a foreign deployment"
        );
        assert_eq!(peer.peer.read_all_calls(), 1, "the foreign format must actually be inspected");
        assert!(set.get_disks_for_data_read().await[0].is_none());
        assert_eq!(peer.peer.read_all_calls(), 1, "failed probes must not repeat on every degraded GET");
        assert!(peer.peer.object_read_all_disks().is_empty(), "foreign object data must never be read");
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_reject_wrong_slot_and_invalid_formats() {
        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 2);
        reference.erasure.this = reference.erasure.sets[0][0];
        let mut nil = reference.clone();
        nil.erasure.this = Uuid::nil();
        let mut unknown = reference.clone();
        unknown.erasure.this = Uuid::new_v4();
        let mut future = reference.clone();
        future.erasure.version = crate::layout::format::FormatErasureVersion::Unknown;
        for (name, payload, first_accepted) in [
            ("duplicate slot zero", reference.to_json().expect("format should serialize"), true),
            ("nil drive", nil.to_json().expect("nil format should serialize"), false),
            ("unknown drive", unknown.to_json().expect("unknown format should serialize"), false),
            ("future version", future.to_json().expect("future format should serialize"), false),
            ("malformed", "not-json".to_string(), false),
        ] {
            let peer = TestGrpcPeer::spawn(Bytes::from(payload), Bytes::new())
                .await
                .expect("authenticated regression peer is required");
            let set = missing_read_set(&peer, reference.clone()).await;
            let disks = set.get_disks_for_data_read().await;
            assert_eq!(disks[0].is_some(), first_accepted, "{name}: slot zero identity decision");
            assert!(disks[1].is_none(), "{name}: a peer cannot claim another topology slot");
            assert_eq!(peer.peer.read_all_calls(), 2, "{name}: both missing slots must be probed");
            assert!(peer.peer.object_read_all_disks().is_empty(), "{name}: no object payload may be read");
            for disk in disks.into_iter().flatten() {
                disk.close().await.expect("accepted disk should close");
            }
            peer.stop().await;
        }
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_do_not_claim_local_or_misconfigured_endpoints() {
        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 1);
        reference.erasure.this = reference.erasure.sets[0][0];
        let peer = TestGrpcPeer::spawn(Bytes::from(reference.to_json().expect("format should serialize")), Bytes::new())
            .await
            .expect("authenticated regression peer is required");
        for (local, pool, set_index, disk_index) in [(true, 0, 0, 0), (false, -1, 0, 0), (false, 0, 1, 0), (false, 0, 0, 1)] {
            let mut set = missing_read_set(&peer, reference.clone()).await;
            let endpoint = &mut Arc::get_mut(&mut set)
                .expect("fixture set must be uniquely owned")
                .set_endpoints[0];
            endpoint.is_local = local;
            endpoint.pool_idx = pool;
            endpoint.set_idx = set_index;
            endpoint.disk_idx = disk_index;
            assert!(set.get_disks_for_data_read().await[0].is_none());
        }
        assert_eq!(peer.peer.read_all_calls(), 0, "invalid endpoint ownership must fail before I/O");
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn endpoint_reconnect_failure_preserves_registered_remote_recovery() {
        temp_env::async_with_vars(
            [
                (crate::disk::disk_store::ENV_RUSTFS_DRIVE_ACTIVE_MONITORING, Some("true")),
                (rustfs_config::ENV_DRIVE_RETURNING_SUCCESS_THRESHOLD, Some("1")),
            ],
            async {
                runtime_sources::ensure_test_rpc_secret();
                let mut reference = crate::layout::format::FormatV3::new(1, 1);
                reference.erasure.this = reference.erasure.sets[0][0];
                let peer = TestGrpcPeer::spawn(
                    Bytes::from(reference.to_json().expect("format should serialize")),
                    Bytes::from_static(b"recovered-peer-data"),
                )
                .await
                .expect("authenticated regression peer is required");
                let set = missing_read_set(&peer, reference).await;
                let disk = crate::disk::new_disk(
                    &set.set_endpoints[0],
                    &DiskOption {
                        cleanup: false,
                        health_check: true,
                    },
                )
                .await
                .expect("registered remote disk should construct");
                let crate::disk::Disk::Remote(remote) = disk.as_ref() else {
                    panic!("fixture must create a remote disk");
                };
                assert!(remote.health_check);
                remote.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
                set.disks.write().await[0] = Some(Arc::clone(&disk));

                peer.peer.fail_format_reads.store(true, Ordering::Release);
                let recorder = metrics_util::debugging::DebuggingRecorder::new();
                let mut reconnect = std::pin::pin!(set.connect_disks());
                std::future::poll_fn(|cx| metrics::with_local_recorder(&recorder, || reconnect.as_mut().poll(cx))).await;
                peer.peer.fail_format_reads.store(false, Ordering::Release);
                assert!(
                    recorder
                        .snapshotter()
                        .snapshot()
                        .into_vec()
                        .iter()
                        .all(|(key, ..)| { key.key().name() != "rustfs_drive_runtime_state" }),
                    "a failed format probe cannot publish a throwaway drive's health state"
                );
                let cancelled_after_failure = remote.cancel_token.is_cancelled();
                assert!(peer.peer.read_all_calls() > 0, "reconnect must attempt the failing format RPC");
                assert!(
                    Arc::ptr_eq(&disk, set.disks.read().await[0].as_ref().expect("existing slot must remain")),
                    "a failed reconnect must not publish its unvalidated candidate"
                );
                remote.spawn_recovery_monitor_if_needed();
                let recovery = time::timeout(Duration::from_secs(5), async {
                    while !disk.is_online().await {
                        tokio::task::yield_now().await;
                    }
                    disk.read_all("bucket", "object").await
                })
                .await;
                disk.close().await.expect("stop the registered disk's monitoring");
                peer.stop().await;
                assert!(!cancelled_after_failure, "failed replacement must retain the registered monitor");
                assert_eq!(
                    recovery
                        .expect("failed reconnect must leave the registered disk able to recover without another sweep")
                        .expect("the recovered registered disk must serve real I/O"),
                    Bytes::from_static(b"recovered-peer-data")
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn endpoint_reconnect_shares_offline_probe_window_and_reads_returning_slot() {
        use rustfs_io_metrics::internode_metrics::{cluster_peer_should_bypass, record_peer_reachable, record_peer_unreachable};

        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 1);
        reference.erasure.this = reference.erasure.sets[0][0];
        let peer = TestGrpcPeer::spawn(Bytes::from(reference.to_json().expect("format should serialize")), Bytes::new())
            .await
            .expect("authenticated regression peer is required");
        let set = missing_read_set(&peer, reference).await;

        record_peer_unreachable(&peer.addr, 1);
        assert!(
            !cluster_peer_should_bypass(&peer.addr, Duration::from_secs(1)),
            "the first request owns the shared offline probe window"
        );
        set.connect_disks().await;
        assert_eq!(peer.peer.read_all_calls(), 0, "the reconnect sweep must share that peer probe window");
        assert!(set.disks.read().await[0].is_none(), "a skipped probe must leave the slot absent");

        record_peer_reachable(&peer.addr);
        set.connect_disks().await;
        assert_eq!(peer.peer.read_all_calls(), 1, "returning peer must still validate its drive format");
        let replacement = set.disks.read().await[0]
            .clone()
            .expect("validated remote drive must be installed");
        replacement.close().await.expect("stop replacement monitoring");
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn endpoint_reconnect_stops_old_remote_monitor_only_after_publication() {
        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 1);
        reference.erasure.this = reference.erasure.sets[0][0];
        let peer = TestGrpcPeer::spawn(
            Bytes::from(reference.to_json().expect("format should serialize")),
            Bytes::from_static(b"replacement-peer-data"),
        )
        .await
        .expect("authenticated regression peer is required");
        let set = missing_read_set(&peer, reference).await;
        let disk = crate::disk::new_disk(
            &set.set_endpoints[0],
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
        )
        .await
        .expect("registered remote disk should construct");
        let crate::disk::Disk::Remote(remote) = disk.as_ref() else {
            panic!("fixture must create a remote disk");
        };
        remote.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        set.disks.write().await[0] = Some(Arc::clone(&disk));
        let gate = peer.peer.pause_next_format_read();
        let pending_set = Arc::clone(&set);
        let pending = tokio::spawn(async move { pending_set.connect_disks().await });
        time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .expect("replacement must reach the format validation barrier");
        let cancelled_before_publication = remote.cancel_token.is_cancelled();
        gate.release.cancel();
        pending.await.expect("validated replacement must finish publication");
        let replacement = set.disks.read().await[0].clone().expect("replacement must occupy the slot");
        let readback = replacement.read_all("bucket", "object").await;
        replacement.close().await.expect("stop replacement monitoring");
        peer.stop().await;
        assert!(
            !cancelled_before_publication,
            "the registered monitor must survive pending format validation"
        );
        assert!(!Arc::ptr_eq(&disk, &replacement), "validated replacement must be published");
        assert!(remote.cancel_token.is_cancelled(), "the displaced monitor must stop after publication");
        assert_eq!(
            readback.expect("replacement must serve real I/O"),
            Bytes::from_static(b"replacement-peer-data")
        );
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn endpoint_reconnect_admits_ready_drive_while_another_format_probe_is_blocked() {
        runtime_sources::ensure_test_rpc_secret();
        let reference = crate::layout::format::FormatV3::new(1, 2);
        let mut peers = Vec::new();
        let mut endpoints = Vec::new();
        for index in 0..2 {
            let mut format = reference.clone();
            format.erasure.this = reference.erasure.sets[0][index];
            let peer = TestGrpcPeer::spawn(
                Bytes::from(format.to_json().expect("format should serialize")),
                Bytes::from_static(b"recovered-peer-data"),
            )
            .await
            .expect("authenticated regression peer is required");
            endpoints.push(Endpoint {
                url: url::Url::parse(&format!("{}/data/rustfs{index}", peer.addr)).expect("endpoint should parse"),
                is_local: false,
                pool_idx: 0,
                set_idx: 0,
                disk_idx: i32::try_from(index).expect("fixture index fits"),
            });
            peers.push(peer);
        }
        let set = crate::set_disk::SetDisks::new(
            "independent-reconnect-test".to_owned(),
            Arc::new(tokio::sync::RwLock::new(vec![None; 2])),
            2,
            1,
            0,
            0,
            endpoints,
            reference.clone(),
            Vec::new(),
        )
        .await;
        let gate = peers[0].peer.pause_next_format_read();
        let pending_set = Arc::clone(&set);
        let pending = tokio::spawn(async move { pending_set.connect_disks().await });
        time::timeout(Duration::from_secs(10), gate.entered.notified())
            .await
            .expect("the first endpoint must reach the format barrier");

        let ready = time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(disk) = set.disks.read().await[1].clone() {
                    return disk;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        if let Ok(disk) = &ready {
            assert!(set.disks.read().await[0].is_none(), "the blocked endpoint must remain unpublished");
            assert!(!pending.is_finished(), "the sweep still owns its blocked endpoint probe");
            assert_eq!(
                disk.read_all("bucket", "object")
                    .await
                    .expect("the ready endpoint must serve real I/O"),
                Bytes::from_static(b"recovered-peer-data")
            );
            assert_eq!(
                peers[1].peer.object_read_all_disks(),
                vec![reference.erasure.sets[0][1].to_string()],
                "the usable handle must carry its validated slot identity"
            );
        }
        gate.release.cancel();
        pending.await.expect("all endpoint probes must finish after release");
        for disk in set.disks.read().await.iter().flatten() {
            disk.close().await.expect("stop each published handle's monitoring");
        }
        for peer in peers {
            peer.stop().await;
        }
        ready.expect("a blocked earlier endpoint must not delay a ready drive in the same set");
        assert!(
            set.disks.read().await.iter().all(Option::is_some),
            "both endpoints must eventually be admitted"
        );
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_preserve_concurrently_published_handles() {
        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 1);
        reference.erasure.this = reference.erasure.sets[0][0];
        for reader_first in [false, true] {
            let peer = TestGrpcPeer::spawn(Bytes::from(reference.to_json().expect("format should serialize")), Bytes::new())
                .await
                .expect("authenticated regression peer is required");
            let set = missing_read_set(&peer, reference.clone()).await;
            let gate = peer.peer.pause_next_format_read();
            let pending_set = Arc::clone(&set);
            let pending = tokio::spawn(async move {
                if reader_first {
                    pending_set.get_disks_for_data_read().await;
                } else {
                    pending_set.renew_disk(&pending_set.set_endpoints[0]).await;
                }
            });
            time::timeout(Duration::from_secs(2), gate.entered.notified())
                .await
                .expect("the first reconnect must reach the format barrier");
            if reader_first {
                set.renew_disk(&set.set_endpoints[0]).await;
            } else {
                set.get_disks_for_data_read().await;
            }
            let published = set.disks.read().await[0]
                .clone()
                .expect("the competing reconnect must publish");
            gate.release.cancel();
            pending.await.expect("paused reconnect must complete");
            assert!(
                Arc::ptr_eq(&published, set.disks.read().await[0].as_ref().expect("published slot must remain")),
                "neither reconnect may replace a handle published while its format I/O was pending"
            );
            published.close().await.expect("published disk should close");
            peer.stop().await;
        }
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe, internode_metrics)]
    async fn missing_read_disks_expired_waiter_does_not_start_another_probe() {
        // Disable cooldown so this independently proves deadline admission,
        // rather than passing only because the leader has just finished.
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_RETURNING_PROBE_INTERVAL_SECS, Some("0"))], async {
            runtime_sources::ensure_test_rpc_secret();
            let mut reference = crate::layout::format::FormatV3::new(1, 1);
            reference.erasure.this = reference.erasure.sets[0][0];
            let peer = TestGrpcPeer::spawn(Bytes::from(reference.to_json().expect("format should serialize")), Bytes::new())
                .await
                .expect("authenticated regression peer is required");
            let set = missing_read_set(&peer, reference).await;
            let gate = peer.peer.pause_next_format_read();
            let mut leader = Box::pin(set.get_disks_for_data_read());
            time::timeout(Duration::from_secs(2), async {
                tokio::select! {
                    _ = gate.entered.notified() => {}
                    _ = &mut leader => panic!("leader must remain blocked in its format RPC"),
                }
            })
            .await
            .expect("leader must reach the format barrier");
            time::pause();
            let mut waiter = Box::pin(set.get_disks_for_data_read());
            assert!(futures::poll!(&mut waiter).is_pending(), "waiter must queue behind the leader");
            let requests_before =
                crate::cluster::rpc::runtime_sources::internode_metrics_snapshot_for_test().outgoing_requests_total;

            time::advance(crate::disk::disk_store::get_drive_active_check_timeout()).await;
            assert!(leader.await[0].is_none(), "expired leader must not publish a disk");
            assert!(waiter.await[0].is_none(), "expired waiter must not publish a disk");
            time::resume();

            // Count client dispatches, not server arrivals: a cancelled RPC can still
            // be buffered in the transport when the expired waiter returns.
            assert_eq!(
                crate::cluster::rpc::runtime_sources::internode_metrics_snapshot_for_test().outgoing_requests_total,
                requests_before,
                "an expired waiter must not dispatch another format RPC after the leader releases the lock"
            );
            gate.release.cancel();
            peer.stop().await;
        })
        .await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_timeout_releases_singleflight_and_allows_retry() {
        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 1);
        reference.erasure.this = reference.erasure.sets[0][0];
        let peer = TestGrpcPeer::spawn(Bytes::from(reference.to_json().expect("format should serialize")), Bytes::new())
            .await
            .expect("authenticated regression peer is required");
        let set = missing_read_set(&peer, reference).await;
        let gate = peer.peer.pause_next_format_read();
        let deadline = crate::disk::disk_store::get_drive_active_check_timeout();
        let snapshots = time::timeout(
            deadline + Duration::from_secs(2),
            futures::future::join_all((0..4).map(|_| set.get_disks_for_data_read())),
        )
        .await
        .expect("all waiting requests must respect the bounded probe deadline");
        assert!(snapshots.iter().all(|snapshot| snapshot[0].is_none()));
        assert_eq!(peer.peer.read_all_calls(), 1, "only one format RPC may remain stalled");
        gate.release.cancel();
        time::pause();
        time::advance(crate::disk::health_state::get_drive_returning_probe_interval()).await;
        time::resume();
        let disks = set.get_disks_for_data_read().await;
        let disk = disks[0]
            .as_ref()
            .expect("a timed-out probe must not prevent a later read from reconnecting");
        assert_eq!(peer.peer.read_all_calls(), 2, "retry must validate the format again");
        disk.close().await.expect("reconnected disk should close");
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn missing_read_disks_cancellation_leaves_no_published_handle() {
        runtime_sources::ensure_test_rpc_secret();
        let mut reference = crate::layout::format::FormatV3::new(1, 1);
        reference.erasure.this = reference.erasure.sets[0][0];
        let peer = TestGrpcPeer::spawn(Bytes::from(reference.to_json().expect("format should serialize")), Bytes::new())
            .await
            .expect("authenticated regression peer is required");
        let set = missing_read_set(&peer, reference).await;
        let gate = peer.peer.pause_next_format_read();
        let pending_set = Arc::clone(&set);
        let pending = tokio::spawn(async move { pending_set.get_disks_for_data_read().await });
        time::timeout(Duration::from_secs(2), gate.entered.notified())
            .await
            .expect("probe must reach the format barrier");
        // Cancellation can happen after the start-based cooldown has elapsed.
        // It must still cool down before another caller probes the same peer.
        time::pause();
        time::advance(crate::disk::health_state::get_drive_returning_probe_interval()).await;
        time::resume();
        pending.abort();
        assert!(pending.await.expect_err("probe must be cancelled").is_cancelled());
        assert!(
            set.disks.read().await[0].is_none(),
            "cancelled format I/O must not publish an unvalidated handle"
        );
        let waiting = time::timeout(Duration::from_secs(1), set.get_disks_for_data_read())
            .await
            .expect("cancelled probe must release the singleflight lock");
        assert!(waiting[0].is_none(), "retry cooldown must still apply after cancellation");
        assert_eq!(peer.peer.read_all_calls(), 1);
        gate.release.cancel();
        peer.stop().await;
    }

    #[tokio::test]
    async fn test_copy_stream_with_buffer_copies_full_payload() {
        let payload = b"walk-dir-stream".repeat(1024);
        let expected = payload.clone();
        let (mut write_half, mut read_half) = duplex(128);

        let copy_task = tokio::spawn(async move {
            let mut cursor = Cursor::new(payload);
            copy_stream_with_buffer(&mut cursor, &mut write_half, 4 * 1024, &mut RemoteWalkGuard::default())
                .await
                .expect("operation should succeed");
        });

        let mut copied = Vec::new();
        read_half.read_to_end(&mut copied).await.expect("operation should succeed");
        copy_task.await.expect("operation should succeed");

        assert_eq!(copied, expected);
    }

    struct WalkTestWriter {
        bytes: Vec<u8>,
        accept_limit: usize,
        zero_write: bool,
        fail_flush: bool,
        flushed: bool,
        write_error: Option<io::Error>,
        flush_error: Option<io::Error>,
    }

    impl WalkTestWriter {
        fn new(accept_limit: usize) -> Self {
            Self {
                bytes: Vec::new(),
                accept_limit,
                zero_write: false,
                fail_flush: false,
                flushed: false,
                write_error: None,
                flush_error: None,
            }
        }
    }

    impl AsyncWrite for WalkTestWriter {
        fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            if self.zero_write {
                return Poll::Ready(Ok(0));
            }
            let remaining = self.accept_limit.saturating_sub(self.bytes.len());
            if remaining == 0 {
                return Poll::Ready(Err(self
                    .write_error
                    .take()
                    .unwrap_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "injected downstream failure"))));
            }
            let written = remaining.min(buf.len()).min(7);
            self.bytes.extend_from_slice(&buf[..written]);
            Poll::Ready(Ok(written))
        }

        fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flushed = true;
            if let Some(error) = self.flush_error.take() {
                return Poll::Ready(Err(error));
            }
            Poll::Ready(if self.fail_flush {
                Err(io::Error::other("injected flush failure"))
            } else {
                Ok(())
            })
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.poll_flush(cx)
        }
    }

    #[tokio::test]
    async fn walk_stream_preserves_boundaries_and_short_writes() {
        for size in [
            0,
            1,
            DEFAULT_READ_BUFFER_SIZE - 1,
            DEFAULT_READ_BUFFER_SIZE,
            DEFAULT_READ_BUFFER_SIZE + 1,
            4 * 1024 * 1024,
        ] {
            let payload: Vec<u8> = (0..=250).cycle().take(size).collect();
            let mut reader = Cursor::new(&payload);
            let mut writer = WalkTestWriter::new(usize::MAX);
            let copied =
                copy_stream_with_buffer(&mut reader, &mut writer, DEFAULT_READ_BUFFER_SIZE, &mut RemoteWalkGuard::default())
                    .await
                    .expect("walk boundary copy");
            assert_eq!(copied, u64::try_from(size).expect("test size fits"));
            assert_eq!(writer.bytes, payload);
            assert!(writer.flushed, "EOF must flush even an empty walk");
        }
    }

    #[tokio::test]
    async fn walk_stream_propagates_write_zero_and_flush_failures() {
        for (zero_write, fail_flush, expected) in [(true, false, io::ErrorKind::WriteZero), (false, true, io::ErrorKind::Other)] {
            let mut reader = Cursor::new(b"walk payload");
            let mut writer = WalkTestWriter::new(usize::MAX);
            writer.zero_write = zero_write;
            writer.fail_flush = fail_flush;
            let error =
                copy_stream_with_buffer(&mut reader, &mut writer, DEFAULT_READ_BUFFER_SIZE, &mut RemoteWalkGuard::default())
                    .await
                    .expect_err("injected write/flush failure must propagate");
            assert_eq!(error.source.kind(), expected);
            assert!(matches!(
                (error.reason, fail_flush),
                (RemoteWalkFailureReason::Flush, true) | (RemoteWalkFailureReason::Write, false)
            ));
            if fail_flush {
                assert_eq!(writer.bytes, b"walk payload");
            }
        }
    }

    #[tokio::test]
    async fn remote_walk_preserves_local_metacache_consumer_close() {
        let transport =
            RetryingWalkDirInternodeDataTransport::with_steps(vec![WalkDirTestStep::Data(b"metacache payload".to_vec())]);
        let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let (mut writer, reader) = tokio::io::duplex(1);
        drop(reader);
        let error = disk
            .walk_dir(WalkDirOptions::default(), &mut writer)
            .await
            .expect_err("a dropped metacache consumer must stop the producer");
        assert!(
            error.is_metacache_output_stream_closed(),
            "preserve the benign completion marker: {error:?}"
        );
        assert_eq!(transport.calls().len(), 1, "local consumer closure is not a remote open retry");
        assert!(!disk.health.is_faulty());
    }

    #[tokio::test]
    async fn remote_walk_keeps_remote_read_broken_pipe_as_transport_failure() {
        let transport = RetryingWalkDirInternodeDataTransport::with_steps(vec![WalkDirTestStep::PartialDataThenError {
            data: b"partial metacache".to_vec(),
            error: io::ErrorKind::BrokenPipe.into(),
        }]);
        let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let mut writer = Vec::new();
        let error = disk
            .walk_dir(WalkDirOptions::default(), &mut writer)
            .await
            .expect_err("an upstream close after partial output is a failed walk");
        assert!(!error.is_metacache_output_stream_closed());
        assert!(error.contains_io_error_kind(io::ErrorKind::BrokenPipe));
        assert_eq!(writer, b"partial metacache");
        assert_eq!(transport.calls().len(), 1, "partial output must not be replayed");
    }

    #[tokio::test]
    async fn walk_stream_backpressure_limits_read_ahead_and_is_cancellable() {
        let mut reader = Cursor::new(vec![5; 4 * DEFAULT_READ_BUFFER_SIZE]);
        let (mut writer, mut consumer) = duplex(64);
        {
            let mut observation = RemoteWalkGuard::default();
            let copy = copy_stream_with_buffer(&mut reader, &mut writer, DEFAULT_READ_BUFFER_SIZE, &mut observation);
            tokio::pin!(copy);
            assert!(futures::poll!(&mut copy).is_pending(), "a stalled consumer must backpressure the walk");
        }
        assert_eq!(reader.position(), u64::try_from(DEFAULT_READ_BUFFER_SIZE).expect("buffer fits"));
        drop(writer);
        let mut published = Vec::new();
        consumer
            .read_to_end(&mut published)
            .await
            .expect("read published prefix after cancellation");
        assert_eq!(published, vec![5; 64], "cancellation must not publish additional buffered bytes");
    }

    struct WalkMetricsTestGate(bool);

    impl WalkMetricsTestGate {
        fn enable() -> Self {
            let previous = rustfs_io_metrics::metrics_enabled();
            rustfs_io_metrics::set_metrics_enabled(true);
            Self(previous)
        }
    }

    impl Drop for WalkMetricsTestGate {
        fn drop(&mut self) {
            rustfs_io_metrics::set_metrics_enabled(self.0);
        }
    }

    fn assert_walk_failure_reason(recorder: &crate::test_metrics::CapturingRecorder, expected: Option<&str>) {
        for reason in [
            "encoding",
            "open",
            "read",
            "write",
            "flush",
            "operation_timeout",
            "faulty_admission",
            "other",
            "abandoned",
        ] {
            assert_eq!(
                recorder.counter_value("rustfs_remote_walk_failures_total", &[("reason", reason)]),
                u64::from(expected == Some(reason)),
                "one logical terminal reason: {reason}",
            );
        }
    }

    #[derive(Debug)]
    struct WalkFailureSource(u8);

    impl std::fmt::Display for WalkFailureSource {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "original walk source {}", self.0)
        }
    }

    impl std::error::Error for WalkFailureSource {}

    #[test]
    #[serial_test::serial]
    fn walk_terminal_reasons_distinguish_identical_io_kinds_and_retain_error_sources() {
        let _gate = WalkMetricsTestGate::enable();
        for reason in ["read", "write", "flush"] {
            let recorder = crate::test_metrics::CapturingRecorder::default();
            metrics::with_local_recorder(&recorder, || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("walk failure runtime");
                runtime.block_on(async {
                    let source: Box<dyn std::error::Error + Send + Sync> = Box::new(WalkFailureSource(7));
                    let original_source = std::ptr::from_ref(source.as_ref());
                    let error = io::Error::new(io::ErrorKind::BrokenPipe, source);
                    let payload = b"walk payload".to_vec();
                    let mut writer = WalkTestWriter::new(usize::MAX);
                    let step = match reason {
                        "read" => WalkDirTestStep::PartialDataThenError { data: payload, error },
                        "write" => {
                            writer.accept_limit = 9;
                            writer.write_error = Some(error);
                            WalkDirTestStep::Data(payload)
                        }
                        "flush" => {
                            writer.flush_error = Some(error);
                            WalkDirTestStep::Data(payload)
                        }
                        _ => unreachable!("the fixture only covers three copy boundaries"),
                    };
                    let transport = RetryingWalkDirInternodeDataTransport::with_steps(vec![step]);
                    let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
                    let error = disk
                        .walk_dir(WalkDirOptions::default(), &mut writer)
                        .await
                        .expect_err("the actual walk must retain the injected failure");
                    let DiskError::Io(error) = error else {
                        panic!("copy failures must keep their existing DiskError::Io shape");
                    };
                    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                    assert_eq!(error.to_string(), "original walk source 7");
                    let returned_source = error.get_ref().expect("original typed failure source");
                    assert!(returned_source.downcast_ref::<WalkFailureSource>().is_some());
                    assert!(
                        std::ptr::addr_eq(std::ptr::from_ref(returned_source), original_source),
                        "observation must move the original boxed source rather than wrap or clone it",
                    );
                    let expected = if reason == "write" {
                        &b"walk payl"[..]
                    } else {
                        &b"walk payload"[..]
                    };
                    assert_eq!(writer.bytes, expected);
                    assert_eq!(writer.flushed, reason == "flush");
                    assert_eq!(transport.calls().len(), 1, "a copy failure must never retry an already-used writer");
                    assert_eq!(disk.health.waiting_count(), 0);
                    assert!(!disk.health.is_faulty(), "walk output errors retain IgnoreFailure health policy");
                });
            });
            assert_walk_failure_reason(&recorder, Some(reason));
            assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", "error")]), 1);
            assert_eq!(recorder.counter_value("rustfs_remote_walk_read_bytes_total", &[]), 12);
            assert_eq!(
                recorder.counter_value("rustfs_remote_walk_written_bytes_total", &[]),
                if reason == "write" { 9 } else { 12 },
            );
            assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocated_bytes_total", &[]), 1_048_576);
        }
    }

    #[test]
    #[serial_test::serial]
    fn walk_terminal_reasons_keep_final_open_errors_separate_from_wrapper_admission_and_deadline() {
        let _gate = WalkMetricsTestGate::enable();
        for (steps, expected, calls) in [
            (vec![WalkDirTestStep::Error(DiskError::FileNotFound)], DiskError::FileNotFound, 1),
            (
                vec![
                    WalkDirTestStep::Error(DiskError::Timeout),
                    WalkDirTestStep::Error(DiskError::Timeout),
                ],
                DiskError::Timeout,
                2,
            ),
            (vec![WalkDirTestStep::Error(DiskError::FaultyDisk)], DiskError::FaultyDisk, 1),
        ] {
            let recorder = crate::test_metrics::CapturingRecorder::default();
            metrics::with_local_recorder(&recorder, || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("open failure runtime");
                runtime.block_on(async {
                    let transport = RetryingWalkDirInternodeDataTransport::with_steps(steps);
                    let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
                    let mut writer = Vec::new();
                    let actual = disk
                        .walk_dir(WalkDirOptions::default(), &mut writer)
                        .await
                        .expect_err("the final open failure must propagate");
                    assert_eq!(actual, expected);
                    assert_eq!(transport.calls().len(), calls);
                    assert!(writer.is_empty());
                    assert_eq!(disk.health.waiting_count(), 0);
                });
            });
            assert_walk_failure_reason(&recorder, Some("open"));
            assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", "error")]), 1);
            assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocations_total", &[]), 0);
        }
    }

    #[test]
    #[serial_test::serial]
    fn walk_terminal_reasons_record_faulty_admission_without_opening_a_stream() {
        let _gate = WalkMetricsTestGate::enable();
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("faulty admission runtime");
            runtime.block_on(async {
                let transport = RetryingWalkDirInternodeDataTransport::with_steps(Vec::new());
                let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
                disk.health.mark_offline(&disk.endpoint, "walk-admission-fixture");
                let mut writer = Vec::new();
                assert!(matches!(
                    disk.walk_dir(WalkDirOptions::default(), &mut writer).await,
                    Err(DiskError::FaultyDisk)
                ));
                assert!(transport.calls().is_empty());
                assert!(writer.is_empty());
                assert_eq!(disk.health.waiting_count(), 0);
            });
        });
        assert_walk_failure_reason(&recorder, Some("faulty_admission"));
        assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", "error")]), 1);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocations_total", &[]), 0);
    }

    #[test]
    #[serial_test::serial]
    fn walk_stream_counts_partial_output_before_failure() {
        let recorder = crate::test_metrics::CapturingRecorder::default();
        let _gate = WalkMetricsTestGate::enable();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread().build().expect("test runtime");
            runtime.block_on(async {
                let mut observation = RemoteWalkGuard::start();
                let mut reader = Cursor::new(b"walk payload");
                let mut writer = WalkTestWriter::new(9);
                let result = copy_stream_with_buffer(&mut reader, &mut writer, DEFAULT_READ_BUFFER_SIZE, &mut observation).await;
                observation.finish(result.is_ok());
                assert_eq!(result.expect_err("partial downstream failure").source.kind(), io::ErrorKind::BrokenPipe);
                assert_eq!(writer.bytes, b"walk payl");
            });
        });
        assert_eq!(recorder.counter_value("rustfs_remote_walk_read_bytes_total", &[]), 12);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_written_bytes_total", &[]), 9);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", "error")]), 1);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocated_bytes_total", &[]), 1_048_576);
    }

    #[test]
    #[serial_test::serial]
    fn walk_stream_open_retry_is_one_logical_observation() {
        let _gate = WalkMetricsTestGate::enable();
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("test runtime");
            runtime.block_on(async {
                let transport = RetryingWalkDirInternodeDataTransport::with_steps(vec![
                    WalkDirTestStep::Error(DiskError::Io(io::Error::new(io::ErrorKind::ConnectionReset, "retryable open"))),
                    WalkDirTestStep::Data(b"walk payload".to_vec()),
                ]);
                let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
                let mut output = Vec::new();
                disk.walk_dir(WalkDirOptions::default(), &mut output)
                    .await
                    .expect("retried walk must complete");
                assert_eq!(output, b"walk payload");
                assert_eq!(transport.calls().len(), 2);
            });
        });
        assert_walk_failure_reason(&recorder, None);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_started_total", &[]), 1);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", "ok")]), 1);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_read_bytes_total", &[]), 12);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_written_bytes_total", &[]), 12);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocations_total", &[]), 1);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocated_bytes_total", &[]), 1_048_576);
    }

    #[test]
    #[serial_test::serial]
    fn walk_stream_counts_partial_input_before_reader_failure() {
        let _gate = WalkMetricsTestGate::enable();
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("test runtime");
            runtime.block_on(async {
                let transport = RetryingWalkDirInternodeDataTransport::with_steps(vec![WalkDirTestStep::PartialDataThenError {
                    data: b"walk payload".to_vec(),
                    error: io::Error::new(io::ErrorKind::ConnectionReset, "partial input failure"),
                }]);
                let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
                let mut output = Vec::new();
                let error = disk
                    .walk_dir(WalkDirOptions::default(), &mut output)
                    .await
                    .expect_err("partial input must fail");
                assert!(matches!(error, DiskError::Io(error) if error.kind() == io::ErrorKind::ConnectionReset));
                assert_eq!(output, b"walk payload");
                assert_eq!(transport.calls().len(), 1);
            });
        });
        assert_walk_failure_reason(&recorder, Some("read"));
        assert_eq!(recorder.counter_value("rustfs_remote_walk_read_bytes_total", &[]), 12);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_written_bytes_total", &[]), 12);
        assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", "error")]), 1);
    }

    #[test]
    #[serial_test::serial]
    fn walk_stream_remote_cancellation_and_timeout_release_tracking() {
        let _gate = WalkMetricsTestGate::enable();
        for (cancelled, retried_open) in [(true, false), (false, false), (true, true), (false, true)] {
            let recorder = crate::test_metrics::CapturingRecorder::default();
            metrics::with_local_recorder(&recorder, || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .start_paused(true)
                    .build()
                    .expect("paused runtime");
                runtime.block_on(async {
                    let mut steps = Vec::new();
                    if retried_open {
                        steps.push(WalkDirTestStep::Error(DiskError::Io(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            "transient open before an unfinished copy",
                        ))));
                    }
                    steps.push(WalkDirTestStep::Data(vec![6; DEFAULT_READ_BUFFER_SIZE * 4]));
                    let transport = RetryingWalkDirInternodeDataTransport::with_steps(steps);
                    let disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
                    let opts = WalkDirOptions {
                        timeout_ms: Some(1000),
                        ..Default::default()
                    };
                    let (mut writer, mut consumer) = duplex(64);
                    let mut walk = Box::pin(disk.walk_dir(opts, &mut writer));
                    assert!(futures::poll!(&mut walk).is_pending(), "walk must reach a backpressured await");
                    assert_eq!(transport.calls().len(), if retried_open { 2 } else { 1 });
                    if cancelled {
                        drop(walk);
                    } else {
                        tokio::time::advance(Duration::from_secs(1)).await;
                        assert!(matches!(walk.await, Err(DiskError::Timeout)));
                    }
                    assert_eq!(disk.health.waiting_count(), 0, "health tracking must be released");
                    drop(writer);
                    let mut published = Vec::new();
                    consumer.read_to_end(&mut published).await.expect("published prefix");
                    assert_eq!(published, vec![6; 64]);
                });
            });
            assert_walk_failure_reason(&recorder, Some(if cancelled { "abandoned" } else { "operation_timeout" }));
            let outcome = if cancelled { "cancelled" } else { "error" };
            assert_eq!(recorder.counter_value("rustfs_remote_walk_started_total", &[]), 1);
            assert_eq!(recorder.counter_value("rustfs_remote_walk_completed_total", &[("outcome", outcome)]), 1);
            assert_eq!(recorder.counter_value("rustfs_remote_walk_read_bytes_total", &[]), 1_048_576);
            assert_eq!(recorder.counter_value("rustfs_remote_walk_written_bytes_total", &[]), 64);
            assert_eq!(recorder.counter_value("rustfs_remote_walk_scratch_allocations_total", &[]), 1);
        }
    }

    #[tokio::test]
    async fn test_remote_disk_disk_id() {
        let url = url::Url::parse("http://remote-server:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");

        // Initially, disk ID should be None
        let initial_id = remote_disk.get_disk_id().await.expect("operation should succeed");
        assert!(initial_id.is_none());

        // Set a disk ID
        let test_id = Uuid::new_v4();
        remote_disk
            .set_disk_id(Some(test_id))
            .await
            .expect("operation should succeed");

        // Verify the disk ID was set
        let retrieved_id = remote_disk.get_disk_id().await.expect("operation should succeed");
        assert_eq!(retrieved_id, Some(test_id));

        // Clear the disk ID
        remote_disk.set_disk_id(None).await.expect("operation should succeed");
        let cleared_id = remote_disk.get_disk_id().await.expect("operation should succeed");
        assert!(cleared_id.is_none());
    }

    #[tokio::test]
    async fn test_remote_disk_ref_prefers_disk_id() {
        let url = url::Url::parse("http://remote-server:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");
        assert_eq!(remote_disk.disk_ref().await, endpoint.to_string());

        let disk_id = Uuid::new_v4();
        remote_disk
            .set_disk_id(Some(disk_id))
            .await
            .expect("operation should succeed");

        let mut uuid_buffer = Uuid::encode_buffer();
        let disk = remote_disk.disk_ref_with_buffer(&mut uuid_buffer).await;
        assert!(matches!(disk, Cow::Borrowed(value) if value == disk_id.to_string()));
        assert_eq!(remote_disk.disk_ref().await, disk_id.to_string());
    }

    #[tokio::test]
    async fn test_remote_disk_read_file_stream_uses_configured_data_transport() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, None::<&str>)], async {
            let transport = RecordingInternodeDataTransport::default();
            let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
            let expected_disk = remote_disk.disk_ref().await;

            let _reader = remote_disk
                .read_file_stream("bucket", "object/part.1", 7, 11)
                .await
                .expect("operation should succeed");

            let calls = transport.calls();
            assert_eq!(calls.len(), 1);
            match &calls[0] {
                RecordedTransportCall::Read(request) => {
                    assert_eq!(request.endpoint, "http://remote-node:9000");
                    assert_eq!(request.disk, expected_disk);
                    assert_eq!(request.volume, "bucket");
                    assert_eq!(request.path, "object/part.1");
                    assert_eq!(request.offset, 7);
                    assert_eq!(request.length, 11);
                    assert_eq!(request.stall_timeout, remote_read_timeouts(get_object_disk_read_timeout()).body_stall);
                }
                other => panic!("expected read transport call, got {other:?}"),
            }
        })
        .await;
    }

    #[tokio::test]
    async fn test_remote_disk_read_file_stream_disables_stall_timeout_when_configured_zero() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("0"))], async {
            let transport = RecordingInternodeDataTransport::default();
            let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;

            let _reader = remote_disk
                .read_file_stream("bucket", "object/part.1", 7, 11)
                .await
                .expect("operation should succeed");

            let calls = transport.calls();
            assert_eq!(calls.len(), 1);
            match &calls[0] {
                RecordedTransportCall::Read(request) => assert_eq!(request.stall_timeout, None),
                other => panic!("expected read transport call, got {other:?}"),
            }
        })
        .await;
    }

    #[tokio::test]
    async fn test_remote_disk_create_and_append_file_use_configured_data_transport() {
        let transport = RecordingInternodeDataTransport::default();
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let expected_disk = remote_disk.disk_ref().await;

        let _created = remote_disk
            .create_file("orig-bucket", "bucket", "object/part.1", 4096)
            .await
            .expect("operation should succeed");
        let _appended = remote_disk
            .append_file("bucket", "object/part.2")
            .await
            .expect("operation should succeed");

        let calls = transport.calls();
        assert_eq!(calls.len(), 2);

        match &calls[0] {
            RecordedTransportCall::Write(request) => {
                assert_eq!(request.endpoint, "http://remote-node:9000");
                assert_eq!(request.disk, expected_disk);
                assert_eq!(request.volume, "bucket");
                assert_eq!(request.path, "object/part.1");
                assert!(!request.append);
                assert_eq!(request.size, 4096);
            }
            other => panic!("expected create write transport call, got {other:?}"),
        }

        match &calls[1] {
            RecordedTransportCall::Write(request) => {
                assert_eq!(request.endpoint, "http://remote-node:9000");
                assert_eq!(request.disk, expected_disk);
                assert_eq!(request.volume, "bucket");
                assert_eq!(request.path, "object/part.2");
                assert!(request.append);
                assert_eq!(request.size, 0);
            }
            other => panic!("expected append write transport call, got {other:?}"),
        }
    }

    #[cfg(feature = "internode-transport")]
    #[tokio::test]
    async fn peer_transport_open_returns_the_original_error_after_one_attempt() {
        let failure = || {
            OpenWriteTestStep::Error(DiskError::from(rustfs_rio::new_test_internode_http_io_error(
                rustfs_rio::InternodeHttpErrorKind::HttpStatus(reqwest::StatusCode::SERVICE_UNAVAILABLE),
            )))
        };
        let writer = RetryingOpenWriteInternodeDataTransport::with_steps(vec![failure(), OpenWriteTestStep::Success]);
        let disk = new_remote_disk_with_transport(Arc::new(writer.clone()))
            .await
            .with_instance_transport();
        let error = disk
            .create_file("", "bucket", "shard", 3)
            .await
            .err()
            .expect("provider write failure");
        assert_eq!(
            error.internode_http_error_kind(),
            Some(rustfs_rio::InternodeHttpErrorKind::HttpStatus(reqwest::StatusCode::SERVICE_UNAVAILABLE))
        );
        assert_eq!(writer.calls().len(), 1);
        let reader = RetryingOpenReadInternodeDataTransport::with_steps(vec![failure(), OpenWriteTestStep::Success]);
        let disk = new_remote_disk_with_transport(Arc::new(reader.clone()))
            .await
            .with_instance_transport();
        let error = disk
            .read_file_stream("bucket", "shard", 0, 3)
            .await
            .err()
            .expect("provider read failure");
        assert_eq!(
            error.internode_http_error_kind(),
            Some(rustfs_rio::InternodeHttpErrorKind::HttpStatus(reqwest::StatusCode::SERVICE_UNAVAILABLE))
        );
        assert_eq!(reader.calls().len(), 1);
    }

    #[cfg(feature = "internode-transport")]
    #[tokio::test]
    async fn peer_transport_body_failures_never_open_a_fresh_stream() {
        let provider = Arc::new(ResumeTransport::with_read_steps(vec![ResumeReadStep::PartialThenReset(b"x".to_vec())]));
        let disk = new_remote_disk_with_transport(provider.clone())
            .await
            .with_instance_transport();
        let mut reader = disk.read_file_stream("bucket", "shard", 0, 3).await.expect("reader");
        let mut bytes = Vec::new();
        let error = tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut bytes)
            .await
            .expect_err("stream reset");
        assert_eq!(error.kind(), std_io::ErrorKind::ConnectionReset);
        assert_eq!(bytes, b"x");
        assert_eq!(provider.read_requests.lock().expect("recorded transport calls").len(), 1);
        assert!(provider.fresh_read_requests.lock().expect("recorded fresh calls").is_empty());
        let provider = Arc::new(ResumeTransport::with_chunk_steps(vec![ResumeReadStep::PartialThenReset(b"x".to_vec())]));
        let disk = new_remote_disk_with_transport(provider.clone())
            .await
            .with_instance_transport();
        let mut reader = disk
            .read_file_stream_chunks("bucket", "shard", 0, 3)
            .await
            .expect("chunked stream")
            .expect("supported");
        let chunk = std::future::poll_fn(|cx| Pin::new(reader.as_mut()).poll_read_chunk(cx, 16))
            .await
            .expect("first chunk");
        assert_eq!(chunk, Some(Bytes::from_static(b"x")));
        let error = std::future::poll_fn(|cx| Pin::new(reader.as_mut()).poll_read_chunk(cx, 16))
            .await
            .expect_err("chunk stream reset");
        assert_eq!(error.kind(), std_io::ErrorKind::ConnectionReset);
        assert_eq!(provider.chunk_requests.lock().expect("recorded transport calls").len(), 1);
        assert!(provider.fresh_chunk_requests.lock().expect("recorded fresh calls").is_empty());
    }

    #[tokio::test]
    #[serial(internode_metrics)]
    async fn test_remote_disk_create_file_retries_once_on_retryable_open_write_error() {
        let transport = RetryingOpenWriteInternodeDataTransport::with_steps(vec![
            OpenWriteTestStep::Error(DiskError::from(rustfs_rio::new_test_internode_http_io_error(
                rustfs_rio::InternodeHttpErrorKind::ConnectionReset,
            ))),
            OpenWriteTestStep::Success,
        ]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        crate::cluster::rpc::runtime_sources::reset_internode_metrics_for_test();

        let _created = remote_disk
            .create_file("orig-bucket", "bucket", "object/part.1", 4096)
            .await
            .expect("retryable open_write error should recover");

        let calls = transport.calls();
        assert_eq!(calls.len(), 2, "create_file should retry exactly once");
        let snapshot = crate::cluster::rpc::runtime_sources::internode_metrics_snapshot_for_test();
        assert_eq!(snapshot.outgoing_requests_total, 0);
    }

    #[tokio::test]
    #[serial(internode_metrics)]
    async fn test_remote_disk_create_file_retries_once_on_capability_probe_timeout() {
        let transport = RetryingOpenWriteInternodeDataTransport::with_steps(vec![
            OpenWriteTestStep::Error(DiskError::from(rustfs_rio::internode_http_timeout_error(
                &http::Method::GET,
                "http://remote-node:9000/rustfs/rpc/put_file_capability",
            ))),
            OpenWriteTestStep::Success,
        ]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        crate::cluster::rpc::runtime_sources::reset_internode_metrics_for_test();

        let _created = remote_disk
            .create_file("orig-bucket", "bucket", "object/part.1", 4096)
            .await
            .expect("capability probe timeout should recover on retry");

        assert_eq!(transport.calls().len(), 2, "create_file should retry capability probe timeouts once");
    }

    #[tokio::test]
    async fn test_remote_disk_append_file_does_not_retry_non_retryable_open_write_error() {
        let transport = RetryingOpenWriteInternodeDataTransport::with_steps(vec![OpenWriteTestStep::Error(DiskError::from(
            rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::Unknown),
        ))]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;

        let err = match remote_disk.append_file("bucket", "object/part.2").await {
            Ok(_) => panic!("non-retryable open_write error should be returned directly"),
            Err(err) => err,
        };

        assert_eq!(err.internode_http_error_kind(), Some(rustfs_rio::InternodeHttpErrorKind::Unknown));
        assert_eq!(transport.calls().len(), 1, "append_file should not retry non-retryable errors");
    }

    #[derive(Debug)]
    struct PendingShutdownTestWriter {
        shutdown_gate: Option<tokio::sync::oneshot::Receiver<()>>,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for PendingShutdownTestWriter {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    impl AsyncWrite for PendingShutdownTestWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if let Some(gate) = self.shutdown_gate.as_mut() {
                match Pin::new(gate).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(_) => {
                        self.shutdown_gate = None;
                    }
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn test_peer_health_degraded_token_cancels_on_degradation_and_resets_on_recovery() {
        let peer_health = PeerHealthState::default();
        let initial_token = peer_health.degraded_token();
        assert!(!initial_token.is_cancelled());

        // A single disk timeout must not cancel the host-level degradation token.
        peer_health.record_unconditional_timeout("http://peer-token-test:9000/data/disk0");
        assert!(!initial_token.is_cancelled());

        // A second distinct disk timeout degrades the host and cancels existing waiters.
        peer_health.record_unconditional_timeout("http://peer-token-test:9000/data/disk1");
        assert!(initial_token.is_cancelled());
        assert!(peer_health.degraded_token().is_cancelled());

        // A subsequent successful RPC clears degradation and issues a fresh uncancelled token.
        peer_health.record_success();
        let recovered_token = peer_health.degraded_token();
        assert!(!recovered_token.is_cancelled());
        assert!(initial_token.is_cancelled(), "previously cancelled waiters stay cancelled");
    }

    #[tokio::test]
    async fn test_peer_health_aware_writer_aborts_pending_shutdown_on_host_degradation() {
        let peer_health = Arc::new(PeerHealthState::default());
        let disk_health = Arc::new(DiskHealthTracker::new());
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let inner: FileWriter = Box::new(PendingShutdownTestWriter {
            shutdown_gate: Some(rx),
            dropped: Arc::clone(&dropped),
        });
        let mut writer =
            PeerHealthAwareWriter::new(inner, Arc::clone(&disk_health), disk_health.faulty_token(), peer_health.degraded_token());
        writer
            .write_all(b"part-payload")
            .await
            .expect("buffered write should succeed");

        let peer_health_bg = Arc::clone(&peer_health);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            peer_health_bg.record_unconditional_timeout("http://peer-writer-abort:9000/data/disk0");
            peer_health_bg.record_unconditional_timeout("http://peer-writer-abort:9000/data/disk1");
        });

        let err = tokio::time::timeout(Duration::from_secs(2), writer.shutdown())
            .await
            .expect("shutdown should abort promptly on peer degradation")
            .expect_err("shutdown should return TimedOut when peer degrades");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(
            matches!(DiskError::from(err), DiskError::Timeout),
            "degraded-peer write abort must downcast to typed DiskError::Timeout for 503 quorum reduction"
        );
        assert!(dropped.load(Ordering::Acquire), "underlying stream writer should be dropped on abort");

        // Subsequent polls after abort must continue returning TimedOut rather than hanging.
        let follow_up = writer.shutdown().await.expect_err("follow-up shutdown should remain failed");
        assert_eq!(follow_up.kind(), io::ErrorKind::TimedOut);
        assert!(matches!(DiskError::from(follow_up), DiskError::Timeout));
    }

    #[tokio::test]
    async fn test_peer_health_aware_writer_wakes_and_aborts_on_single_disk_faulty_transition() {
        let peer_health = Arc::new(PeerHealthState::default());
        let disk_health = Arc::new(DiskHealthTracker::new());
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let inner: FileWriter = Box::new(PendingShutdownTestWriter {
            shutdown_gate: Some(rx),
            dropped: Arc::clone(&dropped),
        });
        let mut writer =
            PeerHealthAwareWriter::new(inner, Arc::clone(&disk_health), disk_health.faulty_token(), peer_health.degraded_token());
        writer
            .write_all(b"single-disk-payload")
            .await
            .expect("buffered write should succeed");

        let disk_health_bg = Arc::clone(&disk_health);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            disk_health_bg.set_faulty();
        });

        let err = tokio::time::timeout(Duration::from_secs(2), writer.shutdown())
            .await
            .expect("shutdown should wake and abort promptly when DiskHealthTracker marks drive faulty")
            .expect_err("shutdown should return BrokenPipe when drive faults");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert!(
            matches!(DiskError::from(err), DiskError::FaultyDisk),
            "faulty-disk write abort must downcast to typed DiskError::FaultyDisk"
        );
        assert!(dropped.load(Ordering::Acquire), "underlying stream writer should be dropped on abort");

        // Verify quorum reduction classifies majority FaultyDisk aborts as ErasureWriteQuorum
        // (HTTP 503 storage_write_quorum) rather than raw DiskError::Io (HTTP 500).
        let quorum_errs = vec![
            None,
            None,
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::BrokenPipe))),
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::BrokenPipe))),
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::BrokenPipe))),
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::BrokenPipe))),
        ];
        assert_eq!(
            crate::disk::error_reduce::reduce_write_quorum_errs(
                &quorum_errs,
                crate::disk::error_reduce::OBJECT_OP_IGNORED_ERRS,
                4,
            ),
            Some(DiskError::ErasureWriteQuorum)
        );
        // And verify majority HostDegraded aborts reduce to typed DiskError::Timeout (HTTP 503 storage_timeout).
        let timeout_errs = vec![
            None,
            None,
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::TimedOut))),
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::TimedOut))),
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::TimedOut))),
            Some(DiskError::from(PeerHealthAwareWriter::aborted_error(io::ErrorKind::TimedOut))),
        ];
        assert_eq!(
            crate::disk::error_reduce::reduce_write_quorum_errs(
                &timeout_errs,
                crate::disk::error_reduce::OBJECT_OP_IGNORED_ERRS,
                4,
            ),
            Some(DiskError::Timeout)
        );

        // Once the drive recovers, DiskHealthTracker issues a fresh uncancelled faulty_token.
        disk_health.set_ok();
        assert!(!disk_health.faulty_token().is_cancelled());
    }

    #[tokio::test]
    async fn test_peer_health_aware_writer_allows_slow_healthy_shutdown_to_complete() {
        let peer_health = Arc::new(PeerHealthState::default());
        let disk_health = Arc::new(DiskHealthTracker::new());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let inner: FileWriter = Box::new(PendingShutdownTestWriter {
            shutdown_gate: Some(rx),
            dropped: Arc::clone(&dropped),
        });
        let mut writer =
            PeerHealthAwareWriter::new(inner, Arc::clone(&disk_health), disk_health.faulty_token(), peer_health.degraded_token());
        writer.write_all(b"slow-healthy-part").await.expect("write should succeed");

        // A single slow/timed-out sibling disk does not degrade the host; shutdown completes.
        peer_health.record_unconditional_timeout("http://peer-writer-slow:9000/data/disk0");
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let _ = tx.send(());
        });

        tokio::time::timeout(Duration::from_secs(2), writer.shutdown())
            .await
            .expect("healthy slow shutdown should complete")
            .expect("healthy slow shutdown should succeed");
        assert!(!dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn test_remote_disk_create_and_append_file_fast_fail_when_peer_degraded() {
        let transport = RecordingInternodeDataTransport::default();
        let endpoint = Endpoint {
            url: url::Url::parse("http://peer-degraded-create-test:9000/data/rustfs0").expect("valid test url"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };
        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(transport.clone()))
            .await
            .expect("remote disk should initialize");

        record_host_disk_timeout(
            "http://peer-degraded-create-test:9000",
            "http://peer-degraded-create-test:9000/data/rustfs0",
        );
        record_host_disk_timeout(
            "http://peer-degraded-create-test:9000",
            "http://peer-degraded-create-test:9000/data/rustfs1",
        );

        let create_err = match remote_disk.create_file("orig-bucket", "bucket", "object/part.1", 4096).await {
            Ok(_) => panic!("create_file should fast-fail when peer host is degraded"),
            Err(err) => err,
        };
        assert!(matches!(create_err, DiskError::Timeout), "expected Timeout, got {create_err:?}");

        let append_err = match remote_disk.append_file("bucket", "object/part.2").await {
            Ok(_) => panic!("append_file should fast-fail when peer host is degraded"),
            Err(err) => err,
        };
        assert!(matches!(append_err, DiskError::Timeout), "expected Timeout, got {append_err:?}");
        assert!(transport.calls().is_empty(), "degraded peer should skip opening transport streams");

        clear_host_timeout_degradation("http://peer-degraded-create-test:9000");
        remote_disk
            .create_file("orig-bucket", "bucket", "object/part.3", 4096)
            .await
            .expect("create_file should succeed once peer recovers");
        assert_eq!(transport.calls().len(), 1);
    }

    #[tokio::test]
    #[serial(internode_metrics)]
    async fn test_remote_disk_read_file_stream_retries_once_on_retryable_open_read_error() {
        // A transient reset-by-peer on a shard read during the read-after-write window must be
        // absorbed by one re-dial rather than eroding read quorum (issue #2761).
        let transport = RetryingOpenReadInternodeDataTransport::with_steps(vec![
            OpenWriteTestStep::Error(DiskError::from(rustfs_rio::new_test_internode_http_io_error(
                rustfs_rio::InternodeHttpErrorKind::ConnectionReset,
            ))),
            OpenWriteTestStep::Success,
        ]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        crate::cluster::rpc::runtime_sources::reset_internode_metrics_for_test();

        let _reader = remote_disk
            .read_file_stream("bucket", "object/part.1", 0, 4096)
            .await
            .expect("retryable open_read error should recover");

        assert_eq!(transport.calls().len(), 2, "read_file_stream should retry exactly once");
    }

    #[tokio::test]
    async fn test_remote_disk_read_file_stream_retries_header_stall_on_fresh_connection() {
        let stall = rustfs_rio::BodyStalled {
            timeout: Duration::from_millis(50),
        };
        let transport = RetryingOpenReadInternodeDataTransport::with_steps(vec![
            OpenWriteTestStep::Error(DiskError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, stall))),
            OpenWriteTestStep::Success,
        ]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;

        let _reader = remote_disk
            .read_file_stream("bucket", "object/part.1", 0, 4096)
            .await
            .expect("a header stall must be retried once before the shard is failed");

        assert_eq!(transport.calls().len(), 2, "header stall should re-dial exactly once");
    }

    #[tokio::test]
    async fn test_remote_disk_read_file_stream_does_not_retry_non_retryable_open_read_error() {
        let transport = RetryingOpenReadInternodeDataTransport::with_steps(vec![OpenWriteTestStep::Error(DiskError::from(
            rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::Unknown),
        ))]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;

        let err = match remote_disk.read_file_stream("bucket", "object/part.2", 0, 4096).await {
            Ok(_) => panic!("non-retryable open_read error should be returned directly"),
            Err(err) => err,
        };

        assert_eq!(err.internode_http_error_kind(), Some(rustfs_rio::InternodeHttpErrorKind::Unknown));
        assert_eq!(transport.calls().len(), 1, "read_file_stream should not retry non-retryable errors");
    }

    #[tokio::test]
    async fn test_remote_disk_walk_dir_uses_configured_data_transport() {
        let transport = RecordingInternodeDataTransport::default();
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let expected_disk = remote_disk.disk_ref().await;
        let opts = WalkDirOptions {
            bucket: "bucket".to_string(),
            base_dir: "prefix".to_string(),
            recursive: true,
            report_notfound: false,
            filter_prefix: Some("part".to_string()),
            forward_to: None,
            limit: 10,
            disk_id: String::new(),
            ..Default::default()
        };
        let expected_body = serde_json::to_vec(&opts).expect("operation should succeed");
        let mut writer = Vec::new();

        remote_disk
            .walk_dir(opts, &mut writer)
            .await
            .expect("operation should succeed");

        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        match &calls[0] {
            RecordedTransportCall::WalkDir(request) => {
                assert_eq!(request.endpoint, "http://remote-node:9000");
                assert_eq!(request.disk, expected_disk);
                assert_eq!(request.body, expected_body);
                assert_eq!(request.stall_timeout, Some(get_drive_walkdir_stall_timeout()));
            }
            other => panic!("expected walk-dir transport call, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_uses_configured_data_transport() {
        let transport = RecordingInternodeDataTransport::default();
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let expected_disk = remote_disk.disk_ref().await;
        let expected_body = b"namespace-scanner-request".to_vec();
        let expected_request_id = Uuid::new_v4();
        let expected_server_epoch = Uuid::new_v4();
        let expected_session_id = Uuid::new_v4();

        let _reader = remote_disk
            .open_ns_scanner_stream(crate::disk::NsScannerOpenRequest {
                request_id: expected_request_id,
                server_epoch: expected_server_epoch,
                session_id: expected_session_id,
                session_sequence: 3,
                next_cycle: 7,
                leader_epoch: 9,
                body: expected_body.clone(),
                stall_timeout: Some(Duration::from_secs(15)),
            })
            .await
            .expect("namespace scanner stream should open");

        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        match &calls[0] {
            RecordedTransportCall::NsScanner(request) => {
                assert_eq!(request.endpoint, "http://remote-node:9000");
                assert_eq!(request.disk, expected_disk);
                assert_eq!(request.request_id, expected_request_id);
                assert_eq!(request.server_epoch, expected_server_epoch);
                assert_eq!(request.session_id, expected_session_id);
                assert_eq!(request.session_sequence, 3);
                assert_eq!(request.next_cycle, 7);
                assert_eq!(request.leader_epoch, 9);
                assert_eq!(request.body, expected_body);
                assert_eq!(request.stall_timeout, Some(Duration::from_secs(15)));
            }
            other => panic!("expected namespace scanner transport call, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_capability_uses_configured_data_transport() {
        let transport = RecordingInternodeDataTransport::default();
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;

        assert_eq!(
            remote_disk
                .ns_scanner_server_epoch()
                .await
                .expect("namespace scanner capability probe should succeed"),
            Some(Uuid::from_u128(1))
        );

        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        match &calls[0] {
            RecordedTransportCall::NsScannerProbe(request) => {
                assert_eq!(request.endpoint, "http://remote-node:9000");
            }
            other => panic!("expected namespace scanner capability probe, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_capability_rejects_old_and_incompatible_peers() {
        for status in [404, 405, 426] {
            let transport = RecordingInternodeDataTransport::with_ns_scanner_probe_status(status);
            let remote_disk = new_remote_disk_with_transport(Arc::new(transport)).await;

            assert_eq!(
                remote_disk
                    .ns_scanner_server_epoch()
                    .await
                    .expect("unsupported namespace scanner response should be classified"),
                None
            );
        }
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_falls_back_until_checkpoint_support_is_authenticated() {
        for support in [None, Some(false)] {
            let transport = RecordingInternodeDataTransport::default();
            *transport
                .ns_scanner_checkpoint_support
                .lock()
                .expect("checkpoint capability lock") = support;
            let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
            assert_eq!(remote_disk.ns_scanner_server_epoch().await.expect("old peer fallback"), None);
            assert!(matches!(transport.calls().as_slice(), [RecordedTransportCall::NsScannerProbe(_)]));
            *transport
                .ns_scanner_checkpoint_support
                .lock()
                .expect("checkpoint capability lock") = Some(true);
            assert_eq!(
                remote_disk.ns_scanner_server_epoch().await.expect("upgraded peer"),
                Some(Uuid::from_u128(1))
            );
        }
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_capability_falls_back_without_generation_support() {
        for support in [None, Some(false)] {
            let transport = RecordingInternodeDataTransport::with_ns_scanner_generation_support(support);
            let remote_disk = new_remote_disk_with_transport(Arc::new(transport)).await;

            assert_eq!(
                remote_disk
                    .ns_scanner_server_epoch()
                    .await
                    .expect("missing generation support should be classified as unsupported"),
                None
            );
        }
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_capability_rejects_legacy_transport() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RetryingOpenReadInternodeDataTransport::default())).await;

        assert_eq!(
            remote_disk
                .ns_scanner_server_epoch()
                .await
                .expect("legacy transport should be classified as unsupported"),
            None
        );
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_capability_reprobes_after_peer_upgrade() {
        let transport = RecordingInternodeDataTransport::with_ns_scanner_probe_status(404);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;

        assert_eq!(
            remote_disk
                .ns_scanner_server_epoch()
                .await
                .expect("old peer should be classified as unsupported"),
            None
        );
        transport.set_ns_scanner_probe_status(None);
        assert_eq!(
            remote_disk
                .ns_scanner_server_epoch()
                .await
                .expect("upgraded peer should be re-probed"),
            Some(Uuid::from_u128(1))
        );
        assert_eq!(transport.calls().len(), 2);
    }

    #[tokio::test]
    async fn test_remote_disk_namespace_scanner_capability_propagates_transient_failure() {
        let transport = RecordingInternodeDataTransport::with_ns_scanner_probe_status(503);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport)).await;

        let err = remote_disk
            .ns_scanner_server_epoch()
            .await
            .expect_err("transient capability failure must not be reported as unsupported");
        assert!(matches!(
            err.internode_http_error_kind(),
            Some(rustfs_rio::InternodeHttpErrorKind::HttpStatus(status)) if status.as_u16() == 503
        ));
    }

    #[tokio::test]
    async fn test_remote_disk_walk_dir_preserves_control_options() {
        let transport = RecordingInternodeDataTransport::default();
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let opts = WalkDirOptions {
            bucket: "bucket".to_string(),
            base_dir: "prefix".to_string(),
            recursive: true,
            skip_total_timeout: true,
            skip_hidden_prefix_check: true,
            ..Default::default()
        };
        let mut writer = Vec::new();

        remote_disk
            .walk_dir(opts, &mut writer)
            .await
            .expect("walk_dir should be sent through configured data transport");

        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        match &calls[0] {
            RecordedTransportCall::WalkDir(request) => {
                let sent_opts: WalkDirOptions =
                    serde_json::from_slice(&request.body).expect("walk_dir request body should deserialize");
                assert!(sent_opts.skip_total_timeout);
                assert!(sent_opts.skip_hidden_prefix_check);
                assert_eq!(request.stall_timeout, Some(get_drive_walkdir_stall_timeout()));
            }
            other => panic!("expected walk-dir transport call, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_remote_disk_walk_dir_uses_per_request_stall_timeout() {
        let transport = RecordingInternodeDataTransport::default();
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let opts = WalkDirOptions {
            bucket: "bucket".to_string(),
            base_dir: "prefix".to_string(),
            recursive: true,
            stall_timeout_ms: Some(60_000),
            ..Default::default()
        };
        let mut writer = Vec::new();

        remote_disk
            .walk_dir(opts, &mut writer)
            .await
            .expect("walk_dir should be sent through configured data transport");

        let calls = transport.calls();
        assert_eq!(calls.len(), 1);
        match &calls[0] {
            RecordedTransportCall::WalkDir(request) => {
                assert_eq!(request.stall_timeout, Some(Duration::from_secs(60)));
            }
            other => panic!("expected walk-dir transport call, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_remote_disk_walk_dir_retries_once_on_retryable_transport_error() {
        let transport = RetryingWalkDirInternodeDataTransport::with_steps(vec![
            WalkDirTestStep::Error(DiskError::other("HttpReader stream error: error decoding response body")),
            WalkDirTestStep::Data(b"walk-dir-retry-ok".to_vec()),
        ]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let opts = WalkDirOptions {
            bucket: "bucket".to_string(),
            base_dir: "config/iam".to_string(),
            recursive: true,
            report_notfound: false,
            filter_prefix: None,
            forward_to: None,
            limit: 10,
            disk_id: String::new(),
            ..Default::default()
        };
        let mut writer = Vec::new();

        remote_disk
            .walk_dir(opts, &mut writer)
            .await
            .expect("retryable walk_dir error should recover");

        assert_eq!(writer, b"walk-dir-retry-ok");
        assert_eq!(transport.calls().len(), 2, "walk_dir should retry exactly once");
    }

    #[tokio::test]
    async fn test_remote_disk_walk_dir_does_not_retry_after_partial_stream_failure() {
        let transport = RetryingWalkDirInternodeDataTransport::with_steps(vec![
            WalkDirTestStep::PartialDataThenError {
                data: b"partial-walk-dir".to_vec(),
                error: io::Error::new(io::ErrorKind::ConnectionReset, "connection reset"),
            },
            WalkDirTestStep::Data(b"walk-dir-retry-ok".to_vec()),
        ]);
        let remote_disk = new_remote_disk_with_transport(Arc::new(transport.clone())).await;
        let opts = WalkDirOptions {
            bucket: "bucket".to_string(),
            base_dir: "config/iam".to_string(),
            recursive: true,
            report_notfound: false,
            filter_prefix: None,
            forward_to: None,
            limit: 10,
            disk_id: String::new(),
            ..Default::default()
        };
        let mut writer = Vec::new();

        let err = remote_disk
            .walk_dir(opts, &mut writer)
            .await
            .expect_err("partial stream failure should be returned without retry");

        assert!(matches!(err, DiskError::Io(ref io_err) if io_err.kind() == io::ErrorKind::ConnectionReset));
        assert_eq!(writer, b"partial-walk-dir");
        assert_eq!(transport.calls().len(), 1, "walk_dir should not retry after writing partial bytes");
    }

    #[tokio::test]
    async fn test_remote_disk_endpoints_with_different_schemes() {
        let test_cases = vec![
            ("http://server:9000", "server:9000"),
            ("http://plain-server:80", "plain-server"),
            ("http://plain-server", "plain-server"),
            ("https://secure-server:443", "secure-server"),
            ("http://192.168.1.100:8080", "192.168.1.100:8080"),
            ("https://secure-server", "secure-server"),
        ];

        for (url_str, expected_hostname) in test_cases {
            let url = url::Url::parse(url_str).expect("operation should succeed");
            let endpoint = Endpoint {
                url: url.clone(),
                is_local: false,
                pool_idx: 0,
                set_idx: 0,
                disk_idx: 0,
            };

            let disk_option = DiskOption {
                cleanup: false,
                health_check: false,
            };

            let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
                .await
                .expect("operation should succeed");

            assert!(!remote_disk.is_local());
            assert_eq!(remote_disk.host_name(), expected_hostname);
            // Note: to_string() might not contain the exact hostname format
            assert!(!remote_disk.to_string().is_empty());
        }
    }

    #[tokio::test]
    async fn test_remote_disk_location_validation() {
        // Test valid location
        let url = url::Url::parse("http://server:9000").expect("operation should succeed");
        let valid_endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: 0,
            set_idx: 1,
            disk_idx: 2,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&valid_endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");
        let location = remote_disk.get_disk_location();
        assert!(location.valid());
        assert_eq!(location.pool_idx, Some(0));
        assert_eq!(location.set_idx, Some(1));
        assert_eq!(location.disk_idx, Some(2));

        // Test invalid location (negative indices)
        let invalid_endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: -1,
            set_idx: -1,
            disk_idx: -1,
        };

        let remote_disk_invalid = RemoteDisk::new(&invalid_endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");
        let invalid_location = remote_disk_invalid.get_disk_location();
        assert!(!invalid_location.valid());
        assert_eq!(invalid_location.pool_idx, None);
        assert_eq!(invalid_location.set_idx, None);
        assert_eq!(invalid_location.disk_idx, None);
    }

    #[tokio::test]
    async fn test_remote_disk_close() {
        let url = url::Url::parse("http://server:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let disk_option = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let remote_disk = RemoteDisk::new(&endpoint, &disk_option, Arc::new(TcpHttpInternodeDataTransport))
            .await
            .expect("operation should succeed");

        // Test close operation (should succeed)
        let result = remote_disk.close().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn successful_operation_recovers_suspect_remote_disk_without_monitor() {
        let endpoint = Endpoint {
            url: url::Url::parse("http://remote-recovery:9000/data").expect("valid endpoint"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("create remote disk");

        for duration in [Duration::ZERO, Duration::from_secs(1)] {
            disk.health.mark_failure(&endpoint, "read_operation_deadline");
            assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Suspect);
            assert!(!disk.recovery_monitor_is_active());
            let result = disk
                .execute_with_timeout(|| async { Err::<(), _>(DiskError::FileNotFound) }, duration)
                .await;
            assert!(matches!(result, Err(DiskError::FileNotFound)));
            assert_eq!(
                disk.runtime_state(),
                RuntimeDriveHealthState::Suspect,
                "a failed operation must not restore readiness"
            );

            disk.execute_with_timeout(|| async { Ok(()) }, duration)
                .await
                .expect("successful disk RPC");
            assert_eq!(
                disk.runtime_state(),
                RuntimeDriveHealthState::Online,
                "successful traffic must restore readiness without a recovery monitor"
            );
            assert!(disk.offline_duration_secs().is_none());
            assert_eq!(disk.health.waiting.load(Ordering::Acquire), 0);
        }

        disk.health.mark_offline(&endpoint, "test_offline");
        let result = disk.execute_with_timeout(|| async { Ok(()) }, Duration::from_secs(1)).await;
        assert!(
            matches!(result, Err(DiskError::FaultyDisk)),
            "offline handles still require recovery probes before data I/O"
        );
        assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Offline);
    }

    #[test]
    fn recovery_monitor_releases_lease_when_dropped_before_first_poll() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create test runtime");
        let endpoint = Endpoint {
            url: url::Url::parse("http://remote-unpolled:9000/data").expect("valid endpoint"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let active = Arc::new(AtomicBool::new(false));
        let start_count = Arc::new(AtomicU32::new(0));
        {
            let _guard = runtime.enter();
            RemoteDisk::schedule_recovery_monitor(
                "http://remote-unpolled:9000".to_string(),
                endpoint,
                Uuid::new_v4(),
                Arc::new(DiskHealthTracker::new()),
                CancellationToken::new(),
                Arc::clone(&active),
                RecoveryMonitorTestState {
                    start_count: Arc::clone(&start_count),
                    teardown_hook: Arc::new(tokio::sync::Mutex::new(None)),
                },
            );
            assert!(active.load(Ordering::Acquire));
        }
        drop(runtime);
        assert_eq!(start_count.load(Ordering::Acquire), 0, "task must never be polled");
        assert!(!active.load(Ordering::Acquire), "dropping an unpolled monitor must release its lease");
    }

    #[tokio::test]
    async fn test_execute_with_timeout_marks_remote_disk_faulty() {
        let url = url::Url::parse("http://remote-timeout:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let err = remote_disk
            .execute_with_timeout(
                || async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(10),
            )
            .await
            .expect_err("timeout should fail");

        assert!(err.to_string().contains("timeout"));
        assert!(remote_disk.is_online().await, "first timeout should keep the remote disk online");
        assert_eq!(
            remote_disk.runtime_state(),
            RuntimeDriveHealthState::Suspect,
            "first timeout should move the remote disk into suspect state"
        );
    }

    #[tokio::test]
    async fn test_execute_with_timeout_can_ignore_remote_timeout_failure() {
        let url = url::Url::parse("http://remote-timeout-ignored:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let err = remote_disk
            .execute_with_timeout_for_op_and_health_action(
                "walk_dir",
                || async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(10),
                FailureHealthAction::IgnoreFailure,
            )
            .await
            .expect_err("timeout should fail");

        assert!(err.to_string().contains("timeout"));
        assert!(remote_disk.is_online().await, "ignored timeout should not mark remote disk faulty");
    }

    #[tokio::test]
    async fn test_execute_with_timeout_zero_duration_waits_for_operation() {
        let url = url::Url::parse("http://remote-no-timeout:9000").expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        remote_disk
            .execute_with_timeout(
                || async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Ok::<(), Error>(())
                },
                Duration::ZERO,
            )
            .await
            .expect("zero duration should disable the operation timeout");

        assert!(
            remote_disk.is_online().await,
            "successful no-timeout operation should keep remote disk online"
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_reset_during_backoff_preserves_recovery() {
        let remote_disk = Arc::new(new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first_attempt = Arc::new(tokio::sync::Notify::new());
        let started = time::Instant::now();

        let task_disk = Arc::clone(&remote_disk);
        let task_attempts = Arc::clone(&attempts);
        let task_first_attempt = Arc::clone(&first_attempt);
        let task = tokio::spawn(async move {
            task_disk
                .execute_read_with_retry(
                    "read_version",
                    move || {
                        let attempt = task_attempts.fetch_add(1, Ordering::SeqCst);
                        let first_attempt = Arc::clone(&task_first_attempt);
                        async move {
                            if attempt == 0 {
                                time::sleep(Duration::from_millis(20)).await;
                                first_attempt.notify_one();
                                return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                    std_io::ErrorKind::ConnectionRefused,
                                    "connection refused",
                                )));
                            }
                            Ok(())
                        }
                    },
                    Duration::from_millis(100),
                )
                .await
        });

        first_attempt.notified().await;
        tokio::task::yield_now().await;
        remote_disk.health.reset_for_store_init_retry(&remote_disk.endpoint);
        let channel = TonicEndpoint::from_shared(remote_disk.addr.clone())
            .expect("remote disk address should parse")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(remote_disk.addr.clone(), channel).await;
        task.await
            .expect("retry task should finish")
            .expect("the retry should succeed after the health reset");

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(started.elapsed(), Duration::from_millis(70));
        assert_eq!(
            remote_disk.health.waiting_count(),
            0,
            "health reset must not underflow the waiting counter"
        );
        assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(
            runtime_sources::test_node_channel_is_cached(&remote_disk.addr).await,
            "a recovered channel must survive the retry backoff"
        );
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_still_retries_within_shared_deadline() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let channel = TonicEndpoint::from_shared(remote_disk.addr.clone())
            .expect("remote disk address should parse")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(remote_disk.addr.clone(), channel).await;

        remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionReset,
                                "connection reset",
                            )));
                        }
                        Ok(())
                    }
                },
                Duration::from_millis(100),
            )
            .await
            .expect("a retry that fits the shared deadline should succeed");

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(runtime_sources::test_node_channel_is_cached(&remote_disk.addr).await);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_uses_remaining_budget_for_final_attempt() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started = time::Instant::now();
        let channel = TonicEndpoint::from_shared(remote_disk.addr.clone())
            .expect("remote disk address should parse")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(remote_disk.addr.clone(), channel).await;

        let err = remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            time::sleep(Duration::from_millis(20)).await;
                            return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionRefused,
                                "connection refused",
                            )));
                        }
                        std::future::pending::<Result<()>>().await
                    }
                },
                Duration::from_millis(100),
            )
            .await
            .expect_err("the final retry should consume only the remaining total budget");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert!(!runtime_sources::test_node_channel_is_cached(&remote_disk.addr).await);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_uses_final_attempt_at_exact_backoff_boundary() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started = time::Instant::now();

        let err = remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            time::sleep(Duration::from_millis(50)).await;
                            return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionRefused,
                                "connection refused",
                            )));
                        }
                        std::future::pending::<Result<()>>().await
                    }
                },
                Duration::from_millis(100),
            )
            .await
            .expect_err("the exact backoff boundary should be reserved for a final attempt");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_uses_final_attempt_below_backoff_budget() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started = time::Instant::now();

        let err = remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            time::sleep(Duration::from_millis(80)).await;
                            return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionRefused,
                                "connection refused",
                            )));
                        }
                        std::future::pending::<Result<()>>().await
                    }
                },
                Duration::from_millis(100),
            )
            .await
            .expect_err("remaining budget below backoff should be reserved for a final attempt");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_zero_timeout_disables_the_deadline() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let started = time::Instant::now();

        remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionReset,
                                "connection reset",
                            )));
                        }
                        Ok(())
                    }
                },
                Duration::ZERO,
            )
            .await
            .expect("zero timeout should allow a retry without a deadline");

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(started.elapsed(), REMOTE_DISK_READ_RETRY_BASE_BACKOFF);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_accepts_max_metadata_timeout() {
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, Some(u64::MAX.to_string()))], async {
            let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;

            remote_disk
                .execute_read_with_retry("read_version", || async { Ok::<(), Error>(()) }, get_drive_metadata_timeout())
                .await
                .expect("the maximum configured metadata timeout must not panic");

            remote_disk.cancel_token.cancel();
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_zero_retries_runs_once() {
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_IDEMPOTENT_READ_RETRIES, Some("0"))], async {
            let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
            let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let started = time::Instant::now();
            let channel = TonicEndpoint::from_shared(remote_disk.addr.clone())
                .expect("remote disk address should parse")
                .connect_lazy();
            runtime_sources::cache_test_node_channel(remote_disk.addr.clone(), channel).await;

            let err = remote_disk
                .execute_read_with_retry(
                    "read_version",
                    || {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        async {
                            Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionReset,
                                "connection reset",
                            )))
                        }
                    },
                    Duration::from_secs(1),
                )
                .await
                .expect_err("zero retries should return the first network error");

            assert!(matches!(err, DiskError::Io(ref io_err) if io_err.kind() == std_io::ErrorKind::ConnectionReset));
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            assert_eq!(started.elapsed(), Duration::ZERO);
            assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Suspect);
            assert!(!runtime_sources::test_node_channel_is_cached(&remote_disk.addr).await);
            remote_disk.cancel_token.cancel();
        })
        .await;
    }

    #[tokio::test]
    async fn part_txn_control_metadata_fast_fails_on_faulty_disk_and_degraded_host() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;

        remote_disk.peer_health.record_unconditional_timeout("disk-a");
        remote_disk.peer_health.record_unconditional_timeout("disk-b");
        assert!(matches!(
            remote_disk
                .read_all_control_metadata(".rustfs.sys/multipart", "u/part.1.meta")
                .await,
            Err(DiskError::Timeout)
        ));
        assert!(matches!(
            remote_disk
                .prepare_part_transaction(".rustfs.sys/tmp", "t/part.1", ".rustfs.sys/multipart", "u/part.1", Bytes::new())
                .await,
            Err(DiskError::Timeout)
        ));
        assert!(matches!(
            remote_disk
                .rename_part(".rustfs.sys/tmp", "t/part.1", ".rustfs.sys/multipart", "u/part.1", Bytes::new())
                .await,
            Err(DiskError::Timeout)
        ));
        assert!(matches!(
            remote_disk
                .settle_part_transaction(".rustfs.sys/multipart", "u/part.1", PartTransactionAction::Commit)
                .await,
            Err(DiskError::Timeout)
        ));
        assert!(matches!(
            remote_disk
                .read_part_integrity_header(".rustfs.sys/multipart", "u/part.1.idx", 32)
                .await,
            Err(DiskError::Timeout)
        ));

        remote_disk.peer_health.clear_degradation();
        remote_disk.health.set_faulty();
        assert!(matches!(
            remote_disk
                .read_all_control_metadata(".rustfs.sys/multipart", "u/part.1.meta")
                .await,
            Err(DiskError::FaultyDisk)
        ));
        assert!(matches!(
            remote_disk
                .settle_part_transaction(".rustfs.sys/multipart", "u/part.1", PartTransactionAction::Rollback)
                .await,
            Err(DiskError::FaultyDisk)
        ));
        assert!(matches!(
            remote_disk
                .read_part_integrity_header(".rustfs.sys/multipart", "u/part.1.idx", 32)
                .await,
            Err(DiskError::FaultyDisk)
        ));

        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_attempt_timeout_marks_health_without_evicting() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let recorder = crate::test_metrics::CapturingRecorder::default();
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let channel = TonicEndpoint::from_shared(remote_disk.addr.clone())
            .expect("remote disk address should parse")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(remote_disk.addr.clone(), channel).await;

        let err = remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<Result<()>>()
                },
                Duration::from_millis(100),
            )
            .await
            .expect_err("an in-flight attempt that consumes the deadline should time out");

        assert_eq!(err, DiskError::Timeout);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert!(runtime_sources::test_node_channel_is_cached(&remote_disk.addr).await);
        assert_eq!(
            recorder.counter_value(
                "rustfs_drive_op_timeout_total",
                &[
                    ("endpoint", remote_disk.endpoint.to_string().as_str()),
                    ("op", "read_version")
                ]
            ),
            1
        );
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_does_not_retry_business_errors() {
        let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let err = remote_disk
            .execute_read_with_retry(
                "read_version",
                || {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    async { Err::<(), Error>(DiskError::FileNotFound) }
                },
                Duration::from_secs(1),
            )
            .await
            .expect_err("business errors should be returned directly");

        assert_eq!(err, DiskError::FileNotFound);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_honors_configured_retry_count() {
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_IDEMPOTENT_READ_RETRIES, Some("2"))], async {
            let remote_disk = new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await;
            let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let started = time::Instant::now();
            let channel = TonicEndpoint::from_shared(remote_disk.addr.clone())
                .expect("remote disk address should parse")
                .connect_lazy();
            runtime_sources::cache_test_node_channel(remote_disk.addr.clone(), channel).await;

            let err = remote_disk
                .execute_read_with_retry(
                    "read_version",
                    || {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        async {
                            Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                std_io::ErrorKind::ConnectionReset,
                                "connection reset",
                            )))
                        }
                    },
                    Duration::from_secs(1),
                )
                .await
                .expect_err("exhausted retries should return the last network error");

            assert!(matches!(err, DiskError::Io(ref io_err) if io_err.kind() == std_io::ErrorKind::ConnectionReset));
            assert_eq!(attempts.load(Ordering::SeqCst), 3);
            assert_eq!(started.elapsed(), Duration::from_millis(150));
            assert_eq!(remote_disk.runtime_state(), RuntimeDriveHealthState::Suspect);
            assert!(!runtime_sources::test_node_channel_is_cached(&remote_disk.addr).await);
            remote_disk.cancel_token.cancel();
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    #[serial(remote_disk_read_retry)]
    async fn execute_read_with_retry_stops_when_disk_turns_offline_during_backoff() {
        let remote_disk = Arc::new(new_remote_disk_with_transport(Arc::new(RecordingInternodeDataTransport::default())).await);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first_attempt = Arc::new(tokio::sync::Notify::new());
        let task_disk = Arc::clone(&remote_disk);
        let task_attempts = Arc::clone(&attempts);
        let task_first_attempt = Arc::clone(&first_attempt);

        let task = tokio::spawn(async move {
            task_disk
                .execute_read_with_retry(
                    "read_version",
                    move || {
                        let attempt = task_attempts.fetch_add(1, Ordering::SeqCst);
                        let first_attempt = Arc::clone(&task_first_attempt);
                        async move {
                            if attempt == 0 {
                                first_attempt.notify_one();
                                return Err::<(), Error>(DiskError::Io(std_io::Error::new(
                                    std_io::ErrorKind::ConnectionReset,
                                    "connection reset",
                                )));
                            }
                            Ok(())
                        }
                    },
                    Duration::from_secs(1),
                )
                .await
        });

        first_attempt.notified().await;
        tokio::task::yield_now().await;
        remote_disk
            .health
            .force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        time::advance(REMOTE_DISK_READ_RETRY_BASE_BACKOFF).await;
        let err = task
            .await
            .expect("retry task should finish")
            .expect_err("an offline disk must stop before the next attempt");

        assert_eq!(err, DiskError::FaultyDisk);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        remote_disk.cancel_token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn sibling_remote_drive_progress_preserves_channel_but_faults_stalled_drive() {
        let addr = "http://sibling-drive-progress:9000";
        let stalled = remote_disk_for_addr(addr).await;
        let mut sibling_endpoint = stalled.endpoint.clone();
        sibling_endpoint.url.set_path("/data/rustfs1");
        let sibling = RemoteDisk::new(
            &sibling_endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("construct sibling drive on the same peer");

        let channel = TonicEndpoint::from_static(addr).connect_lazy();
        runtime_sources::cache_test_node_channel(addr.to_owned(), channel).await;
        let (started, wait_for_start) = tokio::sync::oneshot::channel();
        let (result, ()) = tokio::join!(
            stalled.execute_with_timeout(
                || async {
                    started.send(()).expect("signal starting disk operation");
                    std::future::pending::<Result<()>>().await
                },
                Duration::from_secs(1),
            ),
            async {
                wait_for_start.await.expect("stalled operation began");
                sibling
                    .execute_with_timeout(|| async { Ok(()) }, Duration::ZERO)
                    .await
                    .expect("sibling operation completed");
            },
        );

        assert_eq!(result, Err(DiskError::Timeout));
        assert_eq!(stalled.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert_eq!(sibling.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(runtime_sources::test_node_channel_is_cached(addr).await);
        evict_failed_connection_with_reason(addr, ChannelRebuildReason::RpcFailure, ConnectionEvictionLogLevel::Debug).await;
    }

    #[tokio::test]
    async fn peer_batch_response_does_not_recover_representative_drive() {
        let drive = remote_disk_for_addr("http://peer-batch-drive-health:9000").await;
        drive.health.mark_failure(&drive.endpoint, "test_disk_timeout");
        let peer_before = drive.host_completed_ops();

        drive
            .execute_peer_batch_with_timeout("rename_data_batch", || async { Ok(()) }, Duration::from_secs(1))
            .await
            .expect("peer returned batch response headers");

        assert_ne!(drive.host_completed_ops(), peer_before);
        assert_eq!(drive.runtime_state(), RuntimeDriveHealthState::Suspect);
    }

    #[tokio::test]
    async fn test_execute_with_timeout_evicts_cached_connection() {
        let addr = "http://127.0.0.1:59991".to_string();
        let url = url::Url::parse(&format!("{addr}/data")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("operation should succeed")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        let _ = remote_disk
            .execute_with_timeout(
                || async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(10),
            )
            .await
            .expect_err("timeout should fail");

        assert!(
            !runtime_sources::test_node_channel_is_cached(&addr).await,
            "timeout should evict cached connection"
        );
    }

    #[tokio::test]
    async fn test_execute_with_timeout_marks_faulty_on_timeout_like_error() {
        let addr = "http://127.0.0.1:59992".to_string();
        let url = url::Url::parse(&format!("{addr}/data")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("operation should succeed")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;

        let err = remote_disk
            .execute_with_timeout(
                || async { Err::<(), Error>(DiskError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "stall timeout"))) },
                Duration::from_secs(1),
            )
            .await
            .expect_err("timeout-like operation error should fail");

        assert_eq!(
            match &err {
                DiskError::Io(io_err) => io_err.kind(),
                other => panic!("expected io timeout error, got {other:?}"),
            },
            std::io::ErrorKind::TimedOut
        );
        assert!(
            remote_disk.is_online().await,
            "first timeout-like error should keep the remote disk online"
        );
        assert_eq!(
            remote_disk.runtime_state(),
            RuntimeDriveHealthState::Suspect,
            "first timeout-like error should move the remote disk into suspect state"
        );
        assert!(
            !runtime_sources::test_node_channel_is_cached(&addr).await,
            "timeout-like errors should evict cached connection"
        );
    }

    #[tokio::test]
    async fn test_execute_with_timeout_marks_faulty_on_network_like_error() {
        let addr = "http://127.0.0.1:59993".to_string();
        let url = url::Url::parse(&format!("{addr}/data")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("operation should succeed")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;

        let err = remote_disk
            .execute_with_timeout(
                || async {
                    Err::<(), Error>(DiskError::Io(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "connection refused",
                    )))
                },
                Duration::from_secs(1),
            )
            .await
            .expect_err("network-like operation error should fail");

        assert_eq!(
            match &err {
                DiskError::Io(io_err) => io_err.kind(),
                other => panic!("expected io network error, got {other:?}"),
            },
            std::io::ErrorKind::ConnectionRefused
        );
        assert!(
            remote_disk.is_online().await,
            "first network-like error should keep the remote disk online"
        );
        assert_eq!(
            remote_disk.runtime_state(),
            RuntimeDriveHealthState::Suspect,
            "first network-like error should move the remote disk into suspect state"
        );
        assert!(
            !runtime_sources::test_node_channel_is_cached(&addr).await,
            "network-like errors should evict cached connection"
        );
    }

    #[tokio::test]
    async fn test_execute_with_timeout_can_ignore_network_like_error() {
        let addr = "http://127.0.0.1:59995".to_string();
        let url = url::Url::parse(&format!("{addr}/data")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("operation should succeed")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;

        let err = remote_disk
            .execute_with_timeout_for_op_and_health_action(
                "walk_dir",
                || async { Err::<(), Error>(DiskError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "stall timeout"))) },
                Duration::from_secs(1),
                FailureHealthAction::IgnoreFailure,
            )
            .await
            .expect_err("timeout-like operation error should fail");

        assert_eq!(
            match &err {
                DiskError::Io(io_err) => io_err.kind(),
                other => panic!("expected io timeout error, got {other:?}"),
            },
            std::io::ErrorKind::TimedOut
        );
        assert!(
            remote_disk.is_online().await,
            "ignored network-like error should not mark remote disk faulty"
        );
        assert!(
            runtime_sources::test_node_channel_is_cached(&addr).await,
            "ignored network-like error should not evict cached connection"
        );
    }

    /// A peer that fails every operation logs one warning per interval, each
    /// operation still gets its own error, and another peer's first warning is
    /// not held back by the noisy one.
    #[tokio::test]
    async fn rpc_failure_warnings_are_bounded_per_remote_disk() {
        async fn remote_disk(port: u16) -> RemoteDisk {
            let url = url::Url::parse(&format!("http://127.0.0.1:{port}/data")).expect("endpoint url");
            let endpoint = Endpoint {
                url,
                is_local: false,
                pool_idx: 0,
                set_idx: 0,
                disk_idx: 0,
            };
            RemoteDisk::new(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
                Arc::new(TcpHttpInternodeDataTransport),
            )
            .await
            .expect("remote disk handle")
        }
        let noisy = remote_disk(59981).await;
        let quiet = remote_disk(59982).await;

        for _ in 0..50 {
            let error = noisy
                .execute_with_timeout_for_op_and_health_action(
                    "read_all",
                    || async {
                        Err::<(), Error>(DiskError::Io(std::io::Error::new(
                            std::io::ErrorKind::ConnectionRefused,
                            "connection refused",
                        )))
                    },
                    Duration::from_secs(1),
                    FailureHealthAction::IgnoreFailure,
                )
                .await
                .expect_err("every failing operation still fails");
            assert!(matches!(error, DiskError::Io(io) if io.kind() == std::io::ErrorKind::ConnectionRefused));
            noisy.record_timeout("read_all", Duration::from_secs(1));
        }

        assert!(
            noisy.network_error_logs.claim().is_none(),
            "the burst used this peer's network-error window"
        );
        assert!(noisy.timeout_logs.claim().is_none(), "the burst used this peer's timeout window");
        assert_eq!(
            quiet.network_error_logs.claim(),
            Some(0),
            "another peer's first warning is not suppressed"
        );
        assert_eq!(quiet.timeout_logs.claim(), Some(0));
    }

    #[tokio::test]
    async fn test_execute_with_timeout_keeps_remote_disk_online_for_business_error() {
        let addr = "http://127.0.0.1:59994".to_string();
        let url = url::Url::parse(&format!("{addr}/data")).expect("operation should succeed");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("operation should succeed");

        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("operation should succeed")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;

        let err = remote_disk
            .execute_with_timeout(|| async { Err::<(), Error>(DiskError::FileNotFound) }, Duration::from_secs(1))
            .await
            .expect_err("business error should still fail the operation");

        assert_eq!(err, DiskError::FileNotFound);
        assert!(remote_disk.is_online().await, "business errors should not mark remote disk faulty");
        assert!(
            runtime_sources::test_node_channel_is_cached(&addr).await,
            "business errors should not evict cached connection"
        );
    }

    #[test]
    fn test_remote_disk_sync_properties() {
        let url = url::Url::parse("https://secure-remote:9000/data").expect("operation should succeed");
        let endpoint = Endpoint {
            url: url.clone(),
            is_local: false,
            pool_idx: 1,
            set_idx: 2,
            disk_idx: 3,
        };

        // Test endpoint method - we can't test this without creating RemoteDisk instance
        // but we can test that the endpoint contains expected values
        assert_eq!(endpoint.url, url);
        assert!(!endpoint.is_local);
        assert_eq!(endpoint.pool_idx, 1);
        assert_eq!(endpoint.set_idx, 2);
        assert_eq!(endpoint.disk_idx, 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remote_disk_recovery_probe_logs_keep_request_id_span_context() {
        let logs = CapturedLogs::default();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .with_writer(logs.clone())
                .with_ansi(false)
                .without_time()
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(true),
        );
        let _guard = tracing::subscriber::set_default(subscriber);
        // The `recovery-monitor` span and the monitor's own log events are
        // production callsites that sibling tests exercise from subscriber-less
        // threads; without this they can be cached as `Interest::never()` and go
        // silently missing here.
        let _callsite_pin = crate::test_tracing::pin_callsite_interest_for_test();

        let endpoint = Endpoint {
            url: url::Url::parse("http://127.0.0.1:59996/data").expect("endpoint URL should parse"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk should construct");
        let replacement = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("replacement remote disk should construct");
        assert_ne!(
            remote_disk.handle_id, replacement.handle_id,
            "replacement handles need distinct log identities"
        );

        let span = tracing::info_span!("request-span", request_id = "req-remote-disk");
        let _entered = span.enter();
        let done = remote_disk.spawn_recovery_monitor_log_probe_for_test();
        done.await
            .expect("remote disk recovery monitor probe should signal completion");

        let log = logs
            .lines()
            .into_iter()
            .find(|value| value.get("message").and_then(Value::as_str) == Some("remote disk recovery monitor log probe"))
            .expect("expected remote disk recovery monitor probe log");

        assert_eq!(log["span"]["name"], Value::String("recovery-monitor".to_string()));
        assert_eq!(log["span"]["kind"], Value::String("remote_disk".to_string()));
        assert_eq!(log["span"]["handle_id"], Value::String(remote_disk.handle_id.to_string()));
        let spans = log["spans"].as_array().expect("spans should be present");
        assert!(spans.iter().any(|span| {
            span.get("name").and_then(Value::as_str) == Some("request-span")
                && span.get("request_id").and_then(Value::as_str) == Some("req-remote-disk")
        }));

        remote_disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        remote_disk
            .execute_with_timeout(|| async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await
            .expect_err("faulty handle should short-circuit");
        let faulty_log = logs
            .lines()
            .into_iter()
            .find(|value| value.get("state").and_then(Value::as_str) == Some("faulty_short_circuit"))
            .expect("expected faulty short-circuit log");
        assert_eq!(faulty_log["handle_id"], Value::String(remote_disk.handle_id.to_string()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remote_disk_network_error_starts_recovery_monitor_with_request_context() {
        let logs = CapturedLogs::default();
        let subscriber = Registry::default().with(
            tracing_subscriber::fmt::layer()
                .with_writer(logs.clone())
                .with_ansi(false)
                .without_time()
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(true),
        );
        let _guard = tracing::subscriber::set_default(subscriber);
        // The `recovery-monitor` span and the monitor's own log events are
        // production callsites that sibling tests exercise from subscriber-less
        // threads; without this they can be cached as `Interest::never()` and go
        // silently missing here.
        let _callsite_pin = crate::test_tracing::pin_callsite_interest_for_test();

        let addr = "http://127.0.0.1:59997".to_string();
        let endpoint = Endpoint {
            url: url::Url::parse(&format!("{addr}/data")).expect("endpoint URL should parse"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };

        let remote_disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: true,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk should construct");

        let span = tracing::info_span!("request-span", request_id = "req-remote-disk-e2e");
        let _entered = span.enter();

        let err = remote_disk
            .execute_with_timeout(
                || async {
                    Err::<(), Error>(DiskError::Io(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "connection refused",
                    )))
                },
                Duration::from_secs(1),
            )
            .await
            .expect_err("network-like operation error should fail");
        assert_eq!(
            match &err {
                DiskError::Io(io_err) => io_err.kind(),
                other => panic!("expected io network error, got {other:?}"),
            },
            std::io::ErrorKind::ConnectionRefused
        );

        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        remote_disk.cancel_token.cancel();
        tokio::task::yield_now().await;

        let lines = logs.lines();
        let marked_suspect = lines
            .iter()
            .find(|value| value.get("state").and_then(Value::as_str) == Some("marked_suspect"))
            .expect("expected marked_suspect log");
        assert!(
            marked_suspect["spans"]
                .as_array()
                .expect("spans should be present")
                .iter()
                .any(|span| {
                    span.get("name").and_then(Value::as_str) == Some("request-span")
                        && span.get("request_id").and_then(Value::as_str) == Some("req-remote-disk-e2e")
                })
        );

        let recovery_started = lines
            .iter()
            .find(|value| value.get("state").and_then(Value::as_str) == Some("recovery_monitor_started"))
            .expect("expected recovery_monitor_started log");
        assert_eq!(recovery_started["span"]["name"], Value::String("recovery-monitor".to_string()));
        assert_eq!(recovery_started["span"]["kind"], Value::String("remote_disk".to_string()));
        assert!(
            recovery_started["spans"]
                .as_array()
                .expect("spans should be present")
                .iter()
                .any(|span| {
                    span.get("name").and_then(Value::as_str) == Some("request-span")
                        && span.get("request_id").and_then(Value::as_str) == Some("req-remote-disk-e2e")
                })
        );
    }

    /// Peer that completes the TCP connect and then goes silent, so every RPC issued over the
    /// cached lazy channel stays pending until the caller's own deadline fires.
    async fn spawn_stalled_grpc_peer() -> Option<(String, tokio::task::JoinHandle<()>)> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = listener.local_addr().expect("listener local address should be available");
        let accept_task = tokio::spawn(async move {
            let mut accepted = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                accepted.push(stream);
            }
        });

        let base_addr = format!("http://{}:{}", addr.ip(), addr.port());
        let channel = TonicEndpoint::from_shared(base_addr.clone())
            .expect("stalled peer endpoint should parse")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(base_addr.clone(), channel).await;
        Some((base_addr, accept_task))
    }

    #[tokio::test]
    async fn borrowed_remote_host_port_matches_disk_host_name() {
        for address in ["http://127.0.0.1:9000", "https://peer.example", "http://[2001:db8::7]:9000"] {
            let disk = remote_disk_for_addr(address).await;
            assert_eq!(disk.host_port_ref(), disk.host_name());
        }
    }

    async fn remote_disk_for_addr(base_addr: &str) -> RemoteDisk {
        let url = url::Url::parse(&format!("{base_addr}/data/rustfs0")).expect("endpoint url should parse");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(TcpHttpInternodeDataTransport),
        )
        .await
        .expect("remote disk should construct")
    }

    #[tokio::test]
    async fn list_volumes_bounds_the_wait_on_a_stalled_peer() {
        runtime_sources::ensure_test_rpc_secret();
        let Some((base_addr, accept_task)) = spawn_stalled_grpc_peer().await else {
            return;
        };
        let remote_disk = remote_disk_for_addr(&base_addr).await;

        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("1"))], async {
            let err = tokio::time::timeout(Duration::from_secs(10), remote_disk.list_volumes())
                .await
                .expect("list_volumes must bound the wait on a stalled peer")
                .expect_err("a stalled peer must fail list_volumes");
            assert!(matches!(err, DiskError::Timeout), "expected the operation deadline to fire, got {err:?}");
        })
        .await;

        accept_task.abort();
    }

    #[tokio::test]
    #[serial]
    async fn read_version_uses_the_metadata_timeout_on_a_stalled_peer() {
        runtime_sources::ensure_test_rpc_secret();
        let Some((base_addr, accept_task)) = spawn_stalled_grpc_peer().await else {
            return;
        };
        let remote_disk = remote_disk_for_addr(&base_addr).await;
        let metrics = rustfs_io_metrics::internode_metrics::global_internode_metrics();
        let previous_stage_metrics = rustfs_io_metrics::get_stage_metrics_enabled();
        metrics.reset_for_test();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, Some("1")),
                (rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("10")),
            ],
            async {
                let started = time::Instant::now();
                let err = tokio::time::timeout(
                    Duration::from_secs(5),
                    remote_disk.read_version("bucket", "bucket", "object", "", &ReadOptions::default()),
                )
                .await
                .expect("read_version must use the shorter metadata deadline")
                .expect_err("a stalled peer must fail read_version");

                assert!(matches!(err, DiskError::Timeout), "expected the metadata deadline to fire, got {err:?}");
                assert!(started.elapsed() >= Duration::from_millis(900));
                assert!(started.elapsed() < Duration::from_secs(2));
            },
        )
        .await;

        rustfs_io_metrics::set_get_stage_metrics_enabled(previous_stage_metrics);
        let snapshot = metrics.snapshot();
        assert!(
            snapshot.outgoing_requests_total >= 1,
            "ReadVersion call site should record outgoing attempts when attribution is enabled"
        );
        assert!(
            snapshot.sent_bytes_total > 0,
            "ReadVersion call site should record request payload bytes when attribution is enabled"
        );
        metrics.reset_for_test();

        remote_disk.cancel_token.cancel();
        accept_task.abort();
    }

    #[tokio::test]
    async fn delete_volume_bounds_the_wait_on_a_stalled_peer() {
        runtime_sources::ensure_test_rpc_secret();
        let Some((base_addr, accept_task)) = spawn_stalled_grpc_peer().await else {
            return;
        };
        let remote_disk = remote_disk_for_addr(&base_addr).await;

        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("1"))], async {
            let err = tokio::time::timeout(Duration::from_secs(10), remote_disk.delete_volume("bucket", false))
                .await
                .expect("delete_volume must bound the wait on a stalled peer")
                .expect_err("a stalled peer must fail delete_volume");
            assert!(matches!(err, DiskError::Timeout), "expected the operation deadline to fire, got {err:?}");
        })
        .await;

        accept_task.abort();
    }

    #[test]
    fn prewarm_claim_is_deduplicated_and_released_after_failure() {
        let addr = "http://prewarm-retry-test.invalid:9000";
        release_control_channel_prewarm(addr);
        assert!(claim_control_channel_prewarm(addr));
        assert!(!claim_control_channel_prewarm(addr));
        release_control_channel_prewarm(addr);
        assert!(claim_control_channel_prewarm(addr));
        release_control_channel_prewarm(addr);
    }

    #[tokio::test]
    async fn bulk_body_admission_is_shared_per_peer_and_releases_on_drop() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let first = peer_bulk_body_admission("http://bulk-body-peer-a", 1).expect("enabled gate");
        let same = peer_bulk_body_admission("http://bulk-body-peer-a", 1).expect("same peer gate");
        let other = peer_bulk_body_admission("http://bulk-body-peer-b", 1).expect("other peer gate");
        assert!(Arc::ptr_eq(&first, &same));
        assert!(!Arc::ptr_eq(&first, &other));
        assert!(peer_bulk_body_admission("http://bulk-body-disabled", 0).is_none());

        let held = Arc::clone(&first).acquire_owned().await.expect("first permit");
        let mut waiting = Box::pin(Arc::clone(&same).acquire_owned());
        assert!(matches!(waiting.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
        drop(held);
        let _ = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("released permit wakes waiter")
            .expect("shared gate remains open");
    }

    #[tokio::test]
    async fn rename_admission_is_weighted_shared_and_released_per_item() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let first = peer_rename_admission("http://rename-peer-a", true).expect("enabled rename gate");
        let same = peer_rename_admission("http://rename-peer-a", true).expect("same peer rename gate");
        let other = peer_rename_admission("http://rename-peer-b", true).expect("other peer rename gate");
        assert!(Arc::ptr_eq(&first, &same));
        assert!(!Arc::ptr_eq(&first, &other));
        assert!(peer_rename_admission("http://rename-disabled", false).is_none());
        assert_eq!(first.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);

        let permit = Arc::clone(&first)
            .acquire_many_owned(4)
            .await
            .expect("weighted batch admission");
        let mut grant = RenameAdmissionGrant {
            permit: Some(permit),
            batch: true,
        };
        assert_eq!(first.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4);
        assert!(grant.release_one());
        assert_eq!(first.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3);
        drop(grant);
        assert_eq!(first.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);

        let held = Arc::clone(&first)
            .acquire_many_owned(u32::try_from(rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3).expect("small limit"))
            .await
            .expect("reserve all but three permits");
        let mut waiting = Box::pin(Arc::clone(&same).acquire_many_owned(4));
        assert!(matches!(waiting.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
        assert_eq!(first.available_permits(), 0, "the FIFO waiter reserves currently available permits");
        drop(waiting);
        assert_eq!(
            first.available_permits(),
            3,
            "cancelling a queued weighted acquire must return its reservation"
        );
        let waiting = Box::pin(Arc::clone(&same).acquire_many_owned(4));
        drop(held);
        let acquired = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("weighted waiter wakes")
            .expect("rename gate remains open");
        drop(acquired);
        assert_eq!(first.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial(rename_admission_metrics)]
    async fn rename_admission_timeout_is_visible_without_stage_metrics() {
        temp_env::async_with_vars([(ENV_RUSTFS_EXPERIMENTAL_RENAME_STREAM_BATCH, Some("true"))], async {
            rustfs_io_metrics::set_put_stage_metrics_enabled(false);
            let disk = remote_disk_for_addr("http://127.0.0.1:59989").await;
            let gate = Arc::clone(disk.rename_admission.as_ref().expect("configured rename admission"));
            let recorder = crate::test_metrics::CapturingRecorder::default();
            let _recorder_guard = metrics::set_default_local_recorder(&recorder);

            let admission = disk
                .acquire_rename_admission_until(1, tokio::time::Instant::now() + Duration::from_secs(1))
                .await
                .expect("available admission succeeds")
                .expect("rename admission is enabled");
            drop(admission);
            assert_eq!(
                recorder.counter_value("rustfs_ecstore_rename_admission_timeouts_total", &[("mode", "unary")]),
                0
            );

            let held = Arc::clone(&gate)
                .acquire_many_owned(
                    u32::try_from(rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT)
                        .expect("rename admission limit fits u32"),
                )
                .await
                .expect("hold every rename admission permit");
            let error = match disk
                .acquire_rename_admission_until(1, tokio::time::Instant::now() + Duration::from_secs(1))
                .await
            {
                Ok(_) => panic!("exhausted admission must time out"),
                Err(error) => error,
            };
            assert!(matches!(error, DiskError::DiskOngoingReq));
            assert_eq!(
                recorder.counter_value("rustfs_ecstore_rename_admission_timeouts_total", &[("mode", "unary")]),
                1
            );

            drop(held);
            gate.close();
            let error = match disk
                .acquire_rename_admission_until(1, tokio::time::Instant::now() + Duration::from_secs(1))
                .await
            {
                Ok(_) => panic!("closed admission must fail without a timeout"),
                Err(error) => error,
            };
            assert!(matches!(error, DiskError::RemoteClientUnavailable(_)));
            assert_eq!(
                recorder.counter_value("rustfs_ecstore_rename_admission_timeouts_total", &[("mode", "unary")]),
                1
            );
            disk.cancel_token.cancel();
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn rename_admission_quarantine_holds_after_ambiguity() {
        let gate = peer_rename_admission("http://rename-quarantine-peer", true).expect("enabled rename gate");
        let permit = Arc::clone(&gate)
            .acquire_many_owned(4)
            .await
            .expect("weighted batch admission");
        RenameAdmissionGrant {
            permit: Some(permit),
            batch: true,
        }
        .quarantine_after_ambiguity();
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4);

        let hold = get_max_timeout_duration();
        assert!(!hold.is_zero(), "the test requires a bounded positive ambiguity hold");
        tokio::time::advance(hold - Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4);
        tokio::time::advance(Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[test]
    fn rename_admission_quarantine_metrics_release_when_runtime_stops() {
        use metrics_util::MetricKind;
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let gate = peer_rename_admission("http://rename-quarantine-runtime-stop-peer", true).expect("enabled rename gate");
        metrics::with_local_recorder(&recorder, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("quarantine runtime");
            runtime.block_on(async {
                let permit = Arc::clone(&gate)
                    .acquire_many_owned(4)
                    .await
                    .expect("weighted batch admission");
                RenameAdmissionGrant {
                    permit: Some(permit),
                    batch: true,
                }
                .quarantine_after_ambiguity();
                assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4);
            });
            drop(runtime);
        });

        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
        let rows = snapshotter.snapshot().into_vec();
        let metric_value = |name: &str, kind: MetricKind| {
            &rows
                .iter()
                .find(|(composite, _, _, _)| {
                    composite.kind() == kind
                        && composite.key().name() == name
                        && composite
                            .key()
                            .labels()
                            .any(|label| label.key() == "mode" && label.value() == "batch")
                })
                .unwrap_or_else(|| panic!("missing batch quarantine metric {name}"))
                .3
        };
        assert!(matches!(
            metric_value("rustfs_ecstore_rename_quarantine_events_total", MetricKind::Counter),
            DebugValue::Counter(1)
        ));
        assert!(matches!(
            metric_value("rustfs_ecstore_rename_quarantine_released_items_total", MetricKind::Counter),
            DebugValue::Counter(4)
        ));
        assert!(matches!(
            metric_value("rustfs_ecstore_rename_quarantine_active_items", MetricKind::Gauge),
            DebugValue::Gauge(value) if value.into_inner() == 0.0
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn rename_call_guard_quarantines_only_after_dispatch() {
        let gate = peer_rename_admission("http://rename-call-guard-peer", true).expect("enabled rename gate");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let permit = Arc::clone(&gate).acquire_many_owned(4).await.expect("pre-dispatch permits");
        drop(RenameBatchCallGuard {
            admission: Some(RenameAdmissionGrant {
                permit: Some(permit),
                batch: true,
            }),
            deadline,
            dispatch_state: RenameAdmissionDispatchState::NotDispatched,
        });
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);

        let permit = Arc::clone(&gate).acquire_many_owned(4).await.expect("dispatched permits");
        let mut guard = RenameBatchCallGuard {
            admission: Some(RenameAdmissionGrant {
                permit: Some(permit),
                batch: true,
            }),
            deadline,
            dispatch_state: RenameAdmissionDispatchState::NotDispatched,
        };
        guard.mark_dispatched();
        drop(guard);
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4);
        tokio::time::advance(get_max_timeout_duration()).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);

        let permit = Arc::clone(&gate)
            .acquire_many_owned(4)
            .await
            .expect("proven pre-mutation permits");
        let mut guard = RenameBatchCallGuard {
            admission: Some(RenameAdmissionGrant {
                permit: Some(permit),
                batch: true,
            }),
            deadline,
            dispatch_state: RenameAdmissionDispatchState::NotDispatched,
        };
        guard.mark_dispatched();
        guard.release_without_quarantine();
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_call_guard_timeout_starts_a_fresh_ambiguity_hold() {
        let gate = peer_rename_admission("http://rename-expired-call-guard-peer", true).expect("enabled rename gate");
        let permit = Arc::clone(&gate).acquire_many_owned(4).await.expect("dispatched permits");
        let mut guard = RenameBatchCallGuard {
            admission: Some(RenameAdmissionGrant {
                permit: Some(permit),
                batch: true,
            }),
            deadline: tokio::time::Instant::now(),
            dispatch_state: RenameAdmissionDispatchState::NotDispatched,
        };
        guard.mark_dispatched();
        drop(guard);
        tokio::task::yield_now().await;
        assert_eq!(
            gate.available_permits(),
            rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4,
            "an RPC timeout must not immediately readmit work over detached mutations"
        );

        let hold = get_max_timeout_duration();
        assert!(!hold.is_zero(), "the test requires a bounded positive ambiguity hold");
        tokio::time::advance(hold - Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 4);
        tokio::time::advance(Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_stream_verified_rejection_releases_all_permits_without_quarantine() {
        use super::super::rename_stream::{FirstReply, Replies};
        let gate = Arc::new(Semaphore::new(2));
        let permit = Arc::clone(&gate).acquire_many_owned(2).await.expect("admit both slots");
        let guard = RenameBatchCallGuard {
            admission: Some(RenameAdmissionGrant {
                permit: Some(permit),
                batch: true,
            }),
            deadline: tokio::time::Instant::now() + Duration::from_secs(30),
            dispatch_state: RenameAdmissionDispatchState::MayHavePublished,
        };
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let mut stream = guard.into_stream(
            RenameReplies::Session(Replies {
                first: FirstReply::default(),
                rx,
            }),
            0b1001,
            None,
        );
        tx.try_send(Err(RenameBatchFailure::Rejected(
            tonic::Status::failed_precondition("incarnation required").into(),
        )))
        .expect("send correlated rejection");
        assert!(matches!(stream.next_outcome().await, Err(RenameBatchFailure::Rejected(DiskError::Io(_)))));
        assert_eq!(gate.available_permits(), 2);
        assert!(stream.next_outcome().await.expect("terminal").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn rename_batch_stream_incomplete_eof_quarantines_only_missing_items() {
        use tonic::codec::Codec;

        let gate = peer_rename_admission("http://rename-incomplete-stream-peer", true).expect("enabled rename gate");
        let permit = Arc::clone(&gate).acquire_many_owned(4).await.expect("batch permits");
        let mut admission = RenameAdmissionGrant {
            permit: Some(permit),
            batch: true,
        };
        assert!(admission.release_one(), "the completed first item releases its permit");
        let mut codec = tonic_prost::ProstCodec::<RenameDataBatchResult, RenameDataBatchResult>::default();
        let inner = Streaming::new_empty(codec.decoder(), http_body_util::Empty::<Bytes>::new());
        let mut stream = RemoteRenameBatchStream {
            inner: RenameReplies::Batch(inner),
            expected_mask: 0b1111,
            seen_mask: 0b0001,
            admission: Some(admission),
            deadline: tokio::time::Instant::now(),
            dispatch_deadline: None,
            terminal: false,
            stream_started_at: None,
            first_item_at: None,
        };

        let error = match stream.next_outcome().await {
            Err(error) => error,
            Ok(_) => panic!("incomplete EOF must be commit-ambiguous"),
        };
        assert!(matches!(error, RenameBatchFailure::Ambiguous(DiskError::Unexpected)));
        tokio::task::yield_now().await;
        assert_eq!(
            gate.available_permits(),
            rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3,
            "only the three missing item permits remain quarantined"
        );

        let hold = get_max_timeout_duration();
        tokio::time::advance(hold - Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3);
        tokio::time::advance(Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_batch_stream_post_quorum_deadline_quarantines_missing_items() {
        use tonic::codec::Codec;

        let gate = peer_rename_admission("http://rename-batch-deadline-peer", true).expect("enabled rename gate");
        let permit = Arc::clone(&gate).acquire_many_owned(4).await.expect("batch permits");
        let mut admission = RenameAdmissionGrant {
            permit: Some(permit),
            batch: true,
        };
        assert!(admission.release_one(), "the completed first item releases its permit");
        let mut codec = tonic_prost::ProstCodec::<RenameDataBatchResult, RenameDataBatchResult>::default();
        let pending_body = http_body_util::StreamBody::new(futures::stream::pending::<
            std::result::Result<http_body::Frame<Bytes>, std::io::Error>,
        >());
        let inner = Streaming::new_response(codec.decoder(), pending_body, http::StatusCode::OK, None, None);
        let (tx, rx) = tokio::sync::watch::channel(None);
        let mut stream = RemoteRenameBatchStream {
            inner: RenameReplies::Batch(inner),
            expected_mask: 0b1111,
            seen_mask: 0b0001,
            admission: Some(admission),
            deadline: tokio::time::Instant::now() + Duration::from_secs(30),
            dispatch_deadline: Some(rx),
            terminal: false,
            stream_started_at: None,
            first_item_at: None,
        };

        tx.send_replace(Some(time::Instant::now()));
        let error = match stream.next_outcome().await {
            Err(error) => error,
            Ok(_) => panic!("the post-quorum deadline must stop waiting for an unanswered batch item"),
        };
        assert!(
            matches!(error, RenameBatchFailure::Ambiguous(DiskError::Timeout)),
            "the expired batch wait must time out: {error:?}"
        );
        tokio::task::yield_now().await;
        assert_eq!(
            gate.available_permits(),
            rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3,
            "only the three unanswered item permits remain quarantined"
        );

        let hold = get_max_timeout_duration();
        tokio::time::advance(hold - Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3);
        tokio::time::advance(Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn rename_batch_stream_drop_quarantines_only_missing_items() {
        use tonic::codec::Codec;

        let gate = peer_rename_admission("http://rename-dropped-stream-peer", true).expect("enabled rename gate");
        let permit = Arc::clone(&gate).acquire_many_owned(4).await.expect("batch permits");
        let mut admission = RenameAdmissionGrant {
            permit: Some(permit),
            batch: true,
        };
        assert!(admission.release_one(), "the completed first item releases its permit");
        let mut codec = tonic_prost::ProstCodec::<RenameDataBatchResult, RenameDataBatchResult>::default();
        let inner = Streaming::new_empty(codec.decoder(), http_body_util::Empty::<Bytes>::new());
        let stream = RemoteRenameBatchStream {
            inner: RenameReplies::Batch(inner),
            expected_mask: 0b1111,
            seen_mask: 0b0001,
            admission: Some(admission),
            deadline: tokio::time::Instant::now(),
            dispatch_deadline: None,
            terminal: false,
            stream_started_at: None,
            first_item_at: None,
        };

        drop(stream);
        tokio::task::yield_now().await;
        assert_eq!(
            gate.available_permits(),
            rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3,
            "dropping an active stream quarantines only the three missing item permits"
        );

        let hold = get_max_timeout_duration();
        tokio::time::advance(hold - Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT - 3);
        tokio::time::advance(Duration::from_nanos(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), rustfs_protos::INTERNODE_CONTROL_RPC_CONCURRENCY_LIMIT);
    }

    #[tokio::test]
    async fn remote_disk_builds_optional_complete_body_gate_from_configuration() {
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT, Some("3"))], async {
            let disk = remote_disk_for_addr("http://127.0.0.1:59996").await;
            let gate = disk.bulk_body_admission.clone().expect("configured body gate");
            assert_eq!(gate.available_permits(), 3);
        })
        .await;
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT, Some("0"))], async {
            let disk = remote_disk_for_addr("http://127.0.0.1:59995").await;
            assert!(disk.bulk_body_admission.is_none());
        })
        .await;
        temp_env::with_var(
            rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT,
            Some(usize::MAX.to_string()),
            || {
                assert!(bulk_body_concurrency_limit().is_err());
            },
        );
    }

    #[tokio::test]
    async fn complete_body_gate_wait_is_cancellation_safe_before_channel_lookup() {
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT, Some("1"))], async {
            let disk = remote_disk_for_addr("http://127.0.0.1:59994").await;
            let gate = Arc::clone(disk.bulk_body_admission.as_ref().expect("configured gate"));
            let held = Arc::clone(&gate).acquire_owned().await.expect("held permit");
            assert!(
                tokio::time::timeout(Duration::from_millis(10), disk.acquire_bulk_body())
                    .await
                    .is_err()
            );
            assert_eq!(gate.available_permits(), 0);
            drop(held);
            assert_eq!(gate.available_permits(), 1);
        })
        .await;
    }

    #[tokio::test]
    async fn complete_body_wait_timeout_does_not_mark_peer_faulty() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT, Some("1")),
                (rustfs_config::ENV_INTERNODE_BULK_BODY_WAIT_TIMEOUT_MS, Some("10")),
            ],
            async {
                let disk = remote_disk_for_addr("http://127.0.0.1:59992").await;
                let gate = Arc::clone(disk.bulk_body_admission.as_ref().expect("configured gate"));
                let held = gate.acquire_owned().await.expect("held permit");
                let error = disk.read_all("bucket", "key").await.expect_err("local admission timeout");
                assert!(matches!(error, DiskError::DiskOngoingReq));
                assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Online);
                drop(held);
            },
        )
        .await;
    }

    #[tokio::test]
    async fn complete_body_permit_holds_peer_slot_until_caller_scope_ends() {
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT, Some("1"))], async {
            let disk = remote_disk_for_addr("http://127.0.0.1:59993").await;
            let first = disk
                .acquire_bulk_body()
                .await
                .expect("first admission")
                .expect("enabled gate");
            let mut second = Box::pin(disk.acquire_bulk_body());
            use std::future::Future;
            use std::task::{Context, Poll, Waker};
            assert!(matches!(second.as_mut().poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
            drop(first);
            tokio::time::timeout(Duration::from_secs(1), second)
                .await
                .expect("permit drop releases peer slot")
                .expect("second admission")
                .expect("enabled gate");
        })
        .await;
    }

    #[tokio::test]
    async fn complete_body_gate_serializes_real_unary_response_lifetimes() {
        runtime_sources::ensure_test_rpc_secret();
        let Some(peer) = TestGrpcPeer::spawn(Bytes::from_static(b"format"), Bytes::from_static(b"object")).await else {
            return;
        };
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_INTERNODE_BULK_BODY_CONCURRENCY_LIMIT, Some("1")),
                (rustfs_config::ENV_INTERNODE_BULK_BODY_WAIT_TIMEOUT_MS, Some("1000")),
            ],
            async {
                let disk = Arc::new(remote_disk_for_addr(&peer.addr).await);
                let response_gate = peer.peer.pause_next_format_read();
                let first_disk = Arc::clone(&disk);
                let first = tokio::spawn(async move {
                    first_disk
                        .read_all(crate::disk::RUSTFS_META_BUCKET, crate::disk::FORMAT_CONFIG_FILE)
                        .await
                });
                tokio::time::timeout(Duration::from_secs(1), response_gate.entered.notified())
                    .await
                    .expect("first unary reaches response body");
                let second_disk = Arc::clone(&disk);
                let second = tokio::spawn(async move {
                    second_disk
                        .read_all(crate::disk::RUSTFS_META_BUCKET, crate::disk::FORMAT_CONFIG_FILE)
                        .await
                });
                tokio::time::sleep(Duration::from_millis(20)).await;
                assert_eq!(peer.peer.read_all_calls(), 1, "second unary waits before entering tonic");
                response_gate.release.cancel();
                assert_eq!(first.await.expect("first task").expect("first read"), Bytes::from_static(b"format"));
                assert_eq!(second.await.expect("second task").expect("second read"), Bytes::from_static(b"format"));
                assert_eq!(peer.peer.read_all_calls(), 2);
                rustfs_protos::evict_failed_connection(&peer.addr).await;
            },
        )
        .await;
        peer.stop().await;
    }

    #[tokio::test]
    async fn read_version_miss_proves_peer_progress_without_recovering_the_drive() {
        runtime_sources::ensure_test_rpc_secret();
        let path = tempfile::tempdir().expect("create temporary drive");
        let local = Endpoint::try_from(path.path().to_str().expect("drive path")).expect("local drive endpoint");
        let drive = crate::disk::new_disk(
            &local,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create real drive");
        drive.make_volume("bucket").await.expect("create bucket on the drive");
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new()).await.expect("bind gRPC peer");
        *peer.peer.verify_disk.lock().expect("read fixture") = Some(drive);
        let disk = remote_disk_for_addr(&peer.addr).await;
        let sibling = Endpoint::try_from(format!("{}/another-drive", peer.addr).as_str()).expect("sibling drive endpoint");
        let host_before = disk.host_completed_ops();
        disk.health.mark_failure(&disk.endpoint, "test_drive_timeout");
        assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        let drive_before = disk.health.completed_ops();
        disk.peer_health.record_timeout_if_stalled(&sibling.to_string(), host_before);

        let error = disk
            .read_version("bucket", "bucket", "missing", "", &ReadOptions::default())
            .await
            .expect_err("the authenticated response preserves the missing-object result");
        assert_eq!(error, DiskError::FileNotFound);
        disk.record_straggler_timeout_if_stalled(host_before);

        assert!(!disk.peer_health.is_degraded(), "an earlier timeout must not degrade a peer that replied");
        assert_eq!(
            disk.host_completed_ops(),
            host_before + 1,
            "a complete negative reply proves peer progress once"
        );
        assert_eq!(
            disk.health.completed_ops(),
            drive_before,
            "a negative reply does not prove drive recovery"
        );
        assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        let request = BatchReadVersionReq {
            items: vec![crate::disk::BatchReadVersionItem {
                org_volume: "bucket".to_string(),
                volume: "bucket".to_string(),
                path: "missing".to_string(),
                version_id: String::new(),
            }],
            opts: ReadOptions::default(),
        };
        let unsupported = disk
            .batch_read_version_with_mode(request.clone(), BatchMetadataRpcMode::On)
            .await
            .expect_err("explicit batch mode must surface the old peer's Unimplemented response");
        assert!(matches!(
            unsupported,
            DiskError::Io(ref io_error) if embedded_tonic_status(io_error)
                .is_some_and(|status| status.code() == Code::Unimplemented)
        ));

        let results = disk
            .batch_read_version_with_mode(request, BatchMetadataRpcMode::Auto)
            .await
            .expect("auto mode falls back to unary for an old peer");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].error_code, DiskError::FileNotFound.to_u32());
        assert_eq!(disk.health.completed_ops(), drive_before, "falling back is not drive I/O success");
        assert_eq!(disk.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert_eq!(
            disk.host_completed_ops(),
            host_before + 2,
            "only the two decoded unary replies count as progress"
        );
        peer.stop().await;
    }

    #[test]
    fn host_timeout_fast_fail_requires_two_distinct_disks_and_clears_on_success() {
        let host = PeerHealthState::default();
        let first = Endpoint::try_from("http://127.0.0.1:19390/data1").expect("first disk endpoint");
        let second = Endpoint::try_from("http://127.0.0.1:19390/data2").expect("second disk endpoint");
        let before = host.dispatch_progress();
        host.record_timeout_if_stalled(&first.to_string(), before);
        host.record_timeout_if_stalled(&first.to_string(), before);
        assert!(!host.should_fast_fail_bypass(), "a single timed-out drive does not degrade its host");

        host.record_timeout_if_stalled(&second.to_string(), before);
        assert!(host.is_degraded(), "two distinct drives degrade the host");
        assert!(host.should_fast_fail_bypass(), "the host immediately bypasses sibling operations");

        host.record_success();
        host.record_timeout_if_stalled(&first.to_string(), before);
        host.record_timeout_if_stalled(&second.to_string(), before);
        assert!(!host.should_fast_fail_bypass(), "stale timeouts cannot reopen a recovered host");
        host.record_timeout_if_stalled(&first.to_string(), host.dispatch_progress());
        assert!(!host.should_fast_fail_bypass(), "a fresh timeout must not combine with a stale sibling");
    }

    async fn make_regression_drive(addr: &str, disk_idx: i32, health_check: bool) -> Arc<RemoteDisk> {
        let url = url::Url::parse(&format!("{addr}/data{disk_idx}")).expect("regression endpoint url");
        let endpoint = Endpoint {
            url,
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx,
        };
        Arc::new(
            RemoteDisk::new(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check,
                },
                Arc::new(TcpHttpInternodeDataTransport),
            )
            .await
            .expect("regression remote disk handle"),
        )
    }

    async fn install_test_cached_channel(addr: &str) {
        let channel = tonic::transport::Endpoint::from_shared(addr.to_owned())
            .expect("valid test endpoint")
            .connect_lazy();
        runtime_sources::cache_test_node_channel(addr.to_owned(), channel).await;
        assert!(runtime_sources::test_node_channel_is_cached(addr).await);
    }

    #[tokio::test]
    async fn peer_drive_progress_regression_sibling_disk_progress_preserves_host_and_healthy_drives() {
        let addr = "http://127.0.0.1:59810";
        clear_host_timeout_degradation(addr);
        let d0 = make_regression_drive(addr, 0, false).await;
        let d1 = make_regression_drive(addr, 1, false).await;
        let d2 = make_regression_drive(addr, 2, false).await;
        let d3 = make_regression_drive(addr, 3, false).await;
        install_test_cached_channel(addr).await;

        let started_barrier = Arc::new(tokio::sync::Barrier::new(3));
        let b0 = Arc::clone(&started_barrier);
        let d0_task = {
            let d0 = Arc::clone(&d0);
            tokio::spawn(async move {
                d0.execute_with_timeout_for_op_and_health_action(
                    "write_all",
                    || async move {
                        b0.wait().await;
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        Ok::<(), Error>(())
                    },
                    Duration::from_millis(25),
                    FailureHealthAction::MarkFailure,
                )
                .await
            })
        };
        let b1 = Arc::clone(&started_barrier);
        let d1_task = {
            let d1 = Arc::clone(&d1);
            tokio::spawn(async move {
                d1.execute_with_timeout_for_op_and_health_action(
                    "write_all",
                    || async move {
                        b1.wait().await;
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        Ok::<(), Error>(())
                    },
                    Duration::from_millis(25),
                    FailureHealthAction::MarkFailure,
                )
                .await
            })
        };

        // Wait until both d0 and d1 have snapshotted host/drive progress and entered execution,
        // then complete a healthy RPC on sibling drive d2 before d0 and d1 time out.
        started_barrier.wait().await;
        d2.execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await
            .expect("healthy sibling d2 RPC succeeds");

        let r0 = d0_task.await.expect("d0 join");
        let r1 = d1_task.await.expect("d1 join");
        assert!(matches!(r0, Err(DiskError::Timeout)));
        assert!(matches!(r1, Err(DiskError::Timeout)));

        // Second stall on d0 while sibling d3 completes a definitive domain reply (`FileNotFound`)
        // drives d0 into drive-level `Offline` (`faulty_short_circuit`) without degrading the host.
        let d3_ref = Arc::clone(&d3);
        let r0_second = d0
            .execute_with_timeout_for_op_and_health_action(
                "write_all",
                || async move {
                    let _ = d3_ref
                        .execute_with_timeout_for_op(
                            "read_version",
                            || async { Err::<(), Error>(DiskError::FileNotFound) },
                            Duration::from_secs(1),
                        )
                        .await;
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(20),
                FailureHealthAction::MarkFailure,
            )
            .await;
        assert!(matches!(r0_second, Err(DiskError::Timeout)));

        let d0_rejected = d0
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        let d2_probe = d2
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        let d3_probe = d3
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        let healthy_rejected = usize::from(d2_probe.is_err()) + usize::from(d3_probe.is_err());
        let channel_cached = runtime_sources::test_node_channel_is_cached(addr).await;
        let host_degraded = is_host_timeout_degraded(addr);

        println!(
            "[DIAG][sibling_progress] d0_state={:?} d0_faulty={} d1_state={:?} d2_state={:?} d3_state={:?} \
             d0_rejected={:?} healthy_drives_rejected={} channel_cached={} host_degraded={}",
            d0.runtime_state(),
            d0.is_faulty(),
            d1.runtime_state(),
            d2.runtime_state(),
            d3.runtime_state(),
            d0_rejected,
            healthy_rejected,
            channel_cached,
            host_degraded,
        );

        assert_eq!(d0.runtime_state(), RuntimeDriveHealthState::Offline);
        assert!(d0.is_faulty());
        assert!(matches!(d0_rejected, Err(DiskError::FaultyDisk)));
        assert_eq!(d1.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert!(!host_degraded, "sibling drive progress must prevent host-wide timeout degradation");
        assert!(channel_cached, "sibling drive progress must preserve shared gRPC channel");
        assert_eq!(
            healthy_rejected, 0,
            "healthy drives d2/d3 on an active peer must not be rejected by host_timeout_fast_fail"
        );

        rustfs_protos::evict_failed_connection(addr).await;
        clear_host_timeout_degradation(addr);
    }

    #[tokio::test]
    async fn peer_drive_progress_regression_same_disk_progress_and_domain_replies_prevent_false_fault() {
        let addr = "http://127.0.0.1:59811";
        clear_host_timeout_degradation(addr);
        let d0 = make_regression_drive(addr, 0, false).await;
        let d1 = make_regression_drive(addr, 1, false).await;
        install_test_cached_channel(addr).await;

        // 1. Definitive drive domain reply (`DiskError::FileNotFound`) on the same drive `d0`
        // while a slow queued operation on `d0` times out proves both drive and host progressed.
        let d0_concurrent = Arc::clone(&d0);
        let slow_d0 = d0
            .execute_with_timeout_for_op_and_health_action(
                "read_version",
                || async move {
                    let domain_res = d0_concurrent
                        .execute_with_timeout_for_op(
                            "read_version",
                            || async { Err::<(), Error>(DiskError::FileNotFound) },
                            Duration::from_secs(1),
                        )
                        .await;
                    assert!(matches!(domain_res, Err(DiskError::FileNotFound)));
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(20),
                FailureHealthAction::MarkFailure,
            )
            .await;
        assert!(matches!(slow_d0, Err(DiskError::Timeout)));

        // 2. Definitive host-only RPC reply (`DiskError::DiskFull`) on `d1` proves the peer's gRPC
        // server answered cleanly (advancing host progress), even though `d1` did not complete I/O.
        let d0_for_host_check = Arc::clone(&d0);
        let slow_d1 = d1
            .execute_with_timeout_for_op_and_health_action(
                "write_all",
                || async move {
                    let host_res = d0_for_host_check
                        .execute_with_timeout_for_op(
                            "write_all",
                            || async { Err::<(), Error>(DiskError::DiskFull) },
                            Duration::from_secs(1),
                        )
                        .await;
                    assert!(matches!(host_res, Err(DiskError::DiskFull)));
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(20),
                FailureHealthAction::MarkFailure,
            )
            .await;
        assert!(matches!(slow_d1, Err(DiskError::Timeout)));

        let channel_cached = runtime_sources::test_node_channel_is_cached(addr).await;
        let host_degraded = is_host_timeout_degraded(addr);

        println!(
            "[DIAG][same_disk_progress] d0_state={:?} d0_faulty={} d0_completed={} d1_state={:?} \
             host_completed={} channel_cached={} host_degraded={}",
            d0.runtime_state(),
            d0.is_faulty(),
            d0.health.completed_ops(),
            d1.runtime_state(),
            d0.host_completed_ops(),
            channel_cached,
            host_degraded,
        );

        assert_eq!(
            d0.runtime_state(),
            RuntimeDriveHealthState::Online,
            "same-drive domain reply (FileNotFound) proves drive progress and must keep d0 Online"
        );
        assert!(!d0.is_faulty());
        assert_eq!(
            d1.runtime_state(),
            RuntimeDriveHealthState::Suspect,
            "d1 itself timed out without drive-level progress so d1 becomes Suspect"
        );
        assert!(
            !host_degraded,
            "host-level RPC replies (FileNotFound/DiskFull) must prevent host degradation"
        );
        assert!(channel_cached, "host-level RPC progress must prevent shared channel eviction");

        rustfs_protos::evict_failed_connection(addr).await;
        clear_host_timeout_degradation(addr);
    }

    #[tokio::test]
    #[serial(remote_disk_read_retry)]
    async fn peer_drive_progress_regression_two_independent_peers_isolate_timeouts_and_progress() {
        let peer_a = "http://127.0.0.1:59812";
        let peer_b = "http://127.0.0.1:59813";
        clear_host_timeout_degradation(peer_a);
        clear_host_timeout_degradation(peer_b);

        let a0 = make_regression_drive(peer_a, 0, false).await;
        let a1 = make_regression_drive(peer_a, 1, false).await;
        let a2 = make_regression_drive(peer_a, 2, false).await;
        let b0 = make_regression_drive(peer_b, 0, false).await;
        let b1 = make_regression_drive(peer_b, 1, false).await;
        install_test_cached_channel(peer_a).await;
        install_test_cached_channel(peer_b).await;

        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let first_drive_barrier = Arc::clone(&barrier);
        let a0_task = {
            let a0 = Arc::clone(&a0);
            tokio::spawn(async move {
                a0.execute_read_with_retry(
                    "read_version",
                    move || {
                        let first_drive_barrier = Arc::clone(&first_drive_barrier);
                        async move {
                            first_drive_barrier.wait().await;
                            std::future::pending::<Result<()>>().await
                        }
                    },
                    Duration::from_millis(30),
                )
                .await
            })
        };
        let second_drive_barrier = Arc::clone(&barrier);
        let a1_task = {
            let a1 = Arc::clone(&a1);
            tokio::spawn(async move {
                a1.execute_read_with_retry(
                    "read_version",
                    move || {
                        let second_drive_barrier = Arc::clone(&second_drive_barrier);
                        async move {
                            second_drive_barrier.wait().await;
                            std::future::pending::<Result<()>>().await
                        }
                    },
                    Duration::from_millis(30),
                )
                .await
            })
        };

        barrier.wait().await;
        // Peer B completes multiple healthy operations while Peer A is completely stalled.
        for _ in 0..4 {
            b0.execute_read_with_retry("read_version", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
                .await
                .expect("peer B d0 healthy");
            b1.execute_read_with_retry("read_version", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
                .await
                .expect("peer B d1 healthy");
        }

        assert_eq!(a0_task.await.expect("a0 join"), Err(DiskError::Timeout));
        assert_eq!(a1_task.await.expect("a1 join"), Err(DiskError::Timeout));

        let peer_a_degraded = is_host_timeout_degraded(peer_a);
        let peer_b_degraded = is_host_timeout_degraded(peer_b);

        // Sibling a2 on stalled Peer A must fast-fail immediately without running its closure.
        let a2_invoked = Arc::new(AtomicBool::new(false));
        let a2_invoked_ref = Arc::clone(&a2_invoked);
        let a2_res = a2
            .execute_read_with_retry(
                "read_version",
                move || {
                    a2_invoked_ref.store(true, Ordering::SeqCst);
                    async { Ok::<(), Error>(()) }
                },
                Duration::from_secs(1),
            )
            .await;

        let b0_res = b0
            .execute_read_with_retry("read_version", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        let peer_b_channel_cached = runtime_sources::test_node_channel_is_cached(peer_b).await;

        println!(
            "[DIAG][two_peers] peer_a_degraded={} a0_state={:?} a1_state={:?} a2_fast_fail_res={:?} a2_closure_ran={} \
             peer_b_degraded={} peer_b_channel_cached={} b0_res={:?}",
            peer_a_degraded,
            a0.runtime_state(),
            a1.runtime_state(),
            a2_res,
            a2_invoked.load(Ordering::SeqCst),
            peer_b_degraded,
            peer_b_channel_cached,
            b0_res,
        );

        assert!(
            peer_a_degraded,
            "Peer B successes must not mask Peer A's 2-drive read_operation_deadline stall"
        );
        assert_eq!(a2_res, Err(DiskError::Timeout));
        assert!(
            !a2_invoked.load(Ordering::SeqCst),
            "a2 on degraded Peer A must be rejected by host_timeout_fast_fail before dispatch"
        );
        assert!(!peer_b_degraded, "Peer A degradation must never affect independent Peer B");
        assert!(peer_b_channel_cached);
        assert!(b0_res.is_ok());

        rustfs_protos::evict_failed_connection(peer_a).await;
        rustfs_protos::evict_failed_connection(peer_b).await;
        clear_host_timeout_degradation(peer_a);
        clear_host_timeout_degradation(peer_b);
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn peer_drive_progress_regression_single_disk_isolation_vs_whole_host_recovery_probe() {
        runtime_sources::ensure_test_rpc_secret();
        let Some(peer) = TestGrpcPeer::spawn(Bytes::new(), Bytes::from_static(b"ok")).await else {
            return;
        };
        let addr = peer.addr.clone();
        clear_host_timeout_degradation(&addr);

        let d0 = make_regression_drive(&addr, 0, false).await;
        let d1 = make_regression_drive(&addr, 1, false).await;
        let d2 = make_regression_drive(&addr, 2, false).await;

        // Phase 1a: Single disk `d0` stalls once -> enters `Suspect`.
        // A bare TCP connectivity check against the peer must not
        // promote `Suspect` back to `Online` or increment `completed_ops` without `disk_info` RPC.
        let _ = d0
            .execute_with_timeout_for_op(
                "write_all",
                || async {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(15),
            )
            .await;
        assert_eq!(d0.runtime_state(), RuntimeDriveHealthState::Suspect);
        let completed_before_tcp = d0.health.completed_ops();

        RemoteDisk::perform_connectivity_check(&addr)
            .await
            .expect("TCP connectivity to the peer");

        let state_after_tcp_only = d0.runtime_state();
        let completed_after_tcp_only = d0.health.completed_ops();

        // Phase 1b: Sustained stall on `d0` alone -> transitions `d0` to `Offline` (drive isolation),
        // while `is_host_timeout_degraded` stays `false` and `d2` remains routable.
        let _ = d0
            .execute_with_timeout_for_op(
                "write_all",
                || async {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    Ok::<(), Error>(())
                },
                Duration::from_millis(15),
            )
            .await;
        let single_disk_host_degraded = is_host_timeout_degraded(&addr);
        let d0_isolated_res = d0
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        let d2_healthy_during_single_stall = d2
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;

        // Phase 2: Whole-host stall (`d1` and `d2` both stall with zero host progress) -> engages
        // cross-disk host degradation, then `d0.probe_quorum_recovery_if_faulty()` runs real `disk_info`
        // probe against `TestGrpcPeer`, clearing host degradation and restoring `d0` to `Online`.
        install_test_cached_channel(&addr).await;
        for drive in [&d1, &d2] {
            let _ = drive
                .execute_with_timeout_for_op(
                    "write_all",
                    || async {
                        tokio::time::sleep(Duration::from_millis(60)).await;
                        Ok::<(), Error>(())
                    },
                    Duration::from_millis(15),
                )
                .await;
        }
        let whole_host_degraded = is_host_timeout_degraded(&addr);
        let channel_after_whole_stall = runtime_sources::test_node_channel_is_cached(&addr).await;
        let d3 = make_regression_drive(&addr, 3, false).await;
        let d3_rejected_while_degraded = d3
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;

        let probe_recovered = d0.probe_quorum_recovery_if_faulty().await;
        let degraded_after_probe = is_host_timeout_degraded(&addr);
        let d3_after_probe = d3
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;

        println!(
            "[DIAG][single_vs_whole_host] state_after_tcp_only={:?} completed_before_tcp={} completed_after_tcp={} \
             d0_isolated={:?} single_disk_host_degraded={} d2_during_single_stall={:?} \
             whole_host_degraded={} channel_after_whole_stall={} d3_while_degraded={:?} \
             probe_recovered={} degraded_after_probe={} d0_after_probe={:?} d3_after_probe={:?}",
            state_after_tcp_only,
            completed_before_tcp,
            completed_after_tcp_only,
            d0_isolated_res,
            single_disk_host_degraded,
            d2_healthy_during_single_stall,
            whole_host_degraded,
            channel_after_whole_stall,
            d3_rejected_while_degraded,
            probe_recovered,
            degraded_after_probe,
            d0.runtime_state(),
            d3_after_probe,
        );

        assert_eq!(
            state_after_tcp_only,
            RuntimeDriveHealthState::Suspect,
            "bare kernel TCP connect must not promote Suspect drive back to Online without disk_info RPC"
        );
        assert_eq!(
            completed_after_tcp_only, completed_before_tcp,
            "bare kernel TCP connect must not increment completed_ops"
        );
        assert!(!single_disk_host_degraded, "single-disk sustained stall must not degrade host");
        assert!(matches!(d0_isolated_res, Err(DiskError::FaultyDisk)));
        assert!(d2_healthy_during_single_stall.is_ok());
        assert!(whole_host_degraded, "two stalled drives with zero host progress must degrade host");
        assert!(!channel_after_whole_stall, "whole-host stall must evict cached connection");
        assert_eq!(d3_rejected_while_degraded, Err(DiskError::Timeout));
        assert!(probe_recovered, "authenticated disk_info recovery probe must succeed");
        assert!(!degraded_after_probe, "recovery probe must clear host timeout degradation");
        assert_eq!(d0.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(d3_after_probe.is_ok());

        d0.cancel_token.cancel();
        rustfs_protos::evict_failed_connection(&addr).await;
        clear_host_timeout_degradation(&addr);
        peer.stop().await;
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn peer_drive_progress_regression_stale_pre_recovery_requests_do_not_redegrade_or_knock_back_returning() {
        runtime_sources::ensure_test_rpc_secret();
        let Some(peer) = TestGrpcPeer::spawn(Bytes::new(), Bytes::from_static(b"ok")).await else {
            return;
        };
        let addr = peer.addr.clone();
        clear_host_timeout_degradation(&addr);

        let d0 = make_regression_drive(&addr, 0, false).await;
        let d1 = make_regression_drive(&addr, 1, false).await;
        let d2 = make_regression_drive(&addr, 2, false).await;
        let d3 = make_regression_drive(&addr, 3, false).await;

        // Dispatch slow pre-outage requests on d0, d2, d3 AND snapshot pre-outage host progress
        // for stragglers on d0 and d1 BEFORE recovery occurs.
        let entered = Arc::new(tokio::sync::Barrier::new(4));
        let pre_recovery_host_progress = d0.host_completed_ops();

        let spawn_stale = |drive: Arc<RemoteDisk>, entered: Arc<tokio::sync::Barrier>| {
            tokio::spawn(async move {
                drive
                    .execute_with_timeout_for_op_and_health_action(
                        "write_all",
                        || async move {
                            entered.wait().await;
                            std::future::pending::<Result<()>>().await
                        },
                        Duration::from_millis(250),
                        FailureHealthAction::MarkFailure,
                    )
                    .await
            })
        };

        let stale_d0 = spawn_stale(Arc::clone(&d0), Arc::clone(&entered));
        let stale_d2 = spawn_stale(Arc::clone(&d2), Arc::clone(&entered));
        let stale_d3 = spawn_stale(Arc::clone(&d3), Arc::clone(&entered));
        entered.wait().await;

        // Outage hits d0 and d1 -> d0 goes Offline, host enters timeout degradation.
        d0.health.mark_failure(&d0.endpoint, "outage_1");
        d0.health.mark_failure(&d0.endpoint, "outage_2");
        assert_eq!(d0.runtime_state(), RuntimeDriveHealthState::Offline);
        record_host_disk_timeout(&addr, &d0.endpoint.to_string());
        record_host_disk_timeout(&addr, &d1.endpoint.to_string());
        assert!(is_host_timeout_degraded(&addr));

        // Start recovery monitor on d0 with Returning threshold = 3 so 1st probe moves d0 `Offline -> Returning`!
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_RETURNING_PROBE_INTERVAL_SECS, Some("1")),
                (rustfs_config::ENV_DRIVE_RETURNING_SUCCESS_THRESHOLD, Some("3")),
                (rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, Some("1")),
            ],
            async {
                let monitor_cancel = CancellationToken::new();
                let monitor = tokio::spawn(RemoteDisk::monitor_remote_disk_recovery(
                    addr.clone(),
                    d0.endpoint.clone(),
                    Arc::clone(&d0.health),
                    monitor_cancel.clone(),
                ));
                tokio::time::timeout(Duration::from_secs(3), async {
                    while d0.runtime_state() != RuntimeDriveHealthState::Returning {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("first disk_info probe should move d0 into Returning");
                monitor_cancel.cancel();
                let _ = monitor.await;
            },
        )
        .await;

        assert_eq!(d0.runtime_state(), RuntimeDriveHealthState::Returning);
        assert!(!is_host_timeout_degraded(&addr));
        install_test_cached_channel(&addr).await;

        // Now all stale pre-recovery operations (`stale_d0`, `stale_d2`, `stale_d3`) AND pre-recovery
        // metadata fanout stragglers (`d0`, `d1`) expire AFTER the recovery probe succeeded!
        assert_eq!(stale_d0.await.expect("stale_d0 join"), Err(DiskError::Timeout));
        assert_eq!(stale_d2.await.expect("stale_d2 join"), Err(DiskError::Timeout));
        assert_eq!(stale_d3.await.expect("stale_d3 join"), Err(DiskError::Timeout));
        d0.record_straggler_timeout_if_stalled(pre_recovery_host_progress);
        d1.record_straggler_timeout_if_stalled(pre_recovery_host_progress);

        let d0_state_after_stale = d0.runtime_state();
        let host_degraded_after_stale = is_host_timeout_degraded(&addr);
        let channel_cached_after_stale = runtime_sources::test_node_channel_is_cached(&addr).await;
        let d1_probe = d1
            .execute_with_timeout_for_op("read_all", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;

        println!(
            "[DIAG][stale_pre_recovery] d0_state_after_stale={:?} d2_state={:?} d3_state={:?} \
             host_degraded_after_stale={} channel_cached_after_stale={} d1_probe={:?}",
            d0_state_after_stale,
            d2.runtime_state(),
            d3.runtime_state(),
            host_degraded_after_stale,
            channel_cached_after_stale,
            d1_probe,
        );

        assert_eq!(
            d0_state_after_stale,
            RuntimeDriveHealthState::Returning,
            "stale pre-recovery timeout must not knock Returning drive back to Offline"
        );
        assert!(
            !host_degraded_after_stale,
            "stale pre-recovery timeouts/stragglers must not re-degrade host after recovery probe succeeded"
        );
        assert!(
            channel_cached_after_stale,
            "stale pre-recovery timeouts must not evict freshly recovered gRPC channel"
        );
        assert!(d1_probe.is_ok(), "healthy sibling d1 must remain routable after recovery");

        rustfs_protos::evict_failed_connection(&addr).await;
        clear_host_timeout_degradation(&addr);
        peer.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn peer_drive_progress_regression_concurrent_success_and_timeout_toctou_linearizability() {
        let addr = "http://127.0.0.1:59816";
        clear_host_timeout_degradation(addr);
        let d0 = make_regression_drive(addr, 0, false).await;
        let d1 = make_regression_drive(addr, 1, false).await;
        let d2 = make_regression_drive(addr, 2, false).await;

        let mut false_degradations = 0usize;
        for _round in 0..128 {
            clear_host_timeout_degradation(addr);
            let before = d0.host_completed_ops();
            let start = Arc::new(std::sync::Barrier::new(3));

            let s0 = Arc::clone(&start);
            let t0_d0 = Arc::clone(&d0);
            let h0 = std::thread::spawn(move || {
                s0.wait();
                t0_d0.record_straggler_timeout_if_stalled(before);
            });

            let s1 = Arc::clone(&start);
            let t1_d1 = Arc::clone(&d1);
            let h1 = std::thread::spawn(move || {
                s1.wait();
                t1_d1.record_straggler_timeout_if_stalled(before);
            });

            let s2 = Arc::clone(&start);
            let addr_owned = addr.to_owned();
            let h2 = std::thread::spawn(move || {
                s2.wait();
                record_host_rpc_success(&addr_owned);
            });

            h0.join().expect("t0 join");
            h1.join().expect("t1 join");
            h2.join().expect("t2 join");

            if is_host_timeout_degraded(addr) {
                false_degradations += 1;
            }
        }

        // Also check drive-level atomic boundary under concurrent success + mark_failure_unless_progressed.
        let mut false_drive_suspects = 0usize;
        for _round in 0..128 {
            d2.health.set_ok();
            let before = d2.health.completed_ops();
            let start = Arc::new(std::sync::Barrier::new(2));

            let s0 = Arc::clone(&start);
            let f_d2 = Arc::clone(&d2);
            let hf = std::thread::spawn(move || {
                s0.wait();
                let _ = f_d2
                    .health
                    .mark_failure_unless_progressed(&f_d2.endpoint, "operation_timeout", before);
            });

            let s1 = Arc::clone(&start);
            let ok_d2 = Arc::clone(&d2);
            let hok = std::thread::spawn(move || {
                s1.wait();
                ok_d2.health.record_operation_success(&ok_d2.endpoint, "operation_success");
            });

            hf.join().expect("hf join");
            hok.join().expect("hok join");

            if d2.runtime_state() != RuntimeDriveHealthState::Online {
                false_drive_suspects += 1;
            }
        }

        println!(
            "[DIAG][toctou_linearizability] rounds=128 false_host_degradations={} false_drive_suspects={}",
            false_degradations, false_drive_suspects
        );

        assert_eq!(
            false_degradations, 0,
            "a concurrent host RPC success must never leave stale timeout degradation active under any interleaving"
        );
        assert_eq!(
            false_drive_suspects, 0,
            "a concurrent drive operation success must never leave the drive in Suspect under any interleaving"
        );
        clear_host_timeout_degradation(addr);
    }

    #[tokio::test]
    async fn peer_drive_progress_regression_peer_batch_headers_advance_host_only_not_representative_drive() {
        let addr = "http://127.0.0.1:59817";
        clear_host_timeout_degradation(addr);
        let rep_drive = make_regression_drive(addr, 0, false).await;
        let sibling_drive = make_regression_drive(addr, 1, false).await;

        // Representative drive is Suspect from an earlier drive-level stall, and host is degraded.
        rep_drive.health.mark_failure(&rep_drive.endpoint, "prior_drive_timeout");
        assert_eq!(rep_drive.runtime_state(), RuntimeDriveHealthState::Suspect);
        let rep_drive_completed_before = rep_drive.health.completed_ops();
        let host_completed_before = rep_drive.host_completed_ops();

        record_host_disk_timeout(addr, &rep_drive.endpoint.to_string());
        record_host_disk_timeout(addr, &sibling_drive.endpoint.to_string());
        assert!(is_host_timeout_degraded(addr));

        // Server-streaming RPC header arrival (`execute_peer_batch_with_timeout`) proves the peer's
        // gRPC server responded, NOT that `rep_drive` executed any disk I/O yet.
        rep_drive
            .execute_peer_batch_with_timeout("rename_data_batch", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await
            .expect("batch stream headers arrive");

        let rep_state_after_headers = rep_drive.runtime_state();
        let rep_completed_after_headers = rep_drive.health.completed_ops();
        let host_completed_after_headers = rep_drive.host_completed_ops();
        let host_degraded_after_headers = is_host_timeout_degraded(addr);

        println!(
            "[DIAG][peer_batch_headers] rep_state_after_headers={:?} rep_completed_before={} rep_completed_after={} \
             host_completed_before={} host_completed_after={} host_degraded_after_headers={}",
            rep_state_after_headers,
            rep_drive_completed_before,
            rep_completed_after_headers,
            host_completed_before,
            host_completed_after_headers,
            host_degraded_after_headers,
        );

        assert!(
            host_completed_after_headers > host_completed_before,
            "batch stream headers must advance host RPC progress"
        );
        assert!(!host_degraded_after_headers, "batch stream headers must clear host timeout degradation");
        assert_eq!(
            rep_state_after_headers,
            RuntimeDriveHealthState::Suspect,
            "batch stream headers must NOT prematurely promote a Suspect representative drive to Online"
        );
        assert_eq!(
            rep_completed_after_headers, rep_drive_completed_before,
            "batch stream headers must NOT increment representative drive completed_ops before its item runs"
        );

        clear_host_timeout_degradation(addr);
    }

    #[test]
    fn peer_drive_progress_regression_error_classification_separates_drive_and_host_criteria() {
        assert!(is_drive_operation_progress(&Ok::<(), Error>(())));
        assert!(is_host_rpc_progress(&Ok::<(), Error>(())));

        for drive_err in [
            DiskError::FileNotFound,
            DiskError::FileVersionNotFound,
            DiskError::PathNotFound,
            DiskError::VolumeNotFound,
            DiskError::VolumeExists,
            DiskError::VolumeNotEmpty,
            DiskError::IsNotRegular,
            DiskError::FileNameTooLong,
            DiskError::InvalidPath,
            DiskError::MethodNotAllowed,
            DiskError::ConditionalDeleteConflict,
            DiskError::MaxVersionsExceeded,
            DiskError::NoHealRequired,
        ] {
            let res: Result<()> = Err(drive_err);
            assert!(is_drive_operation_progress(&res), "{res:?} must count as drive progress");
            assert!(is_host_rpc_progress(&res), "{res:?} must also count as host progress");
        }

        for host_only_err in [
            DiskError::FaultyDisk,
            DiskError::DiskNotFound,
            DiskError::UnformattedDisk,
            DiskError::DiskFull,
            DiskError::GuardedDeleteUnsupported,
            DiskError::UnsupportedDisk,
            DiskError::DeleteRecoveryWorkLimit,
        ] {
            let res: Result<()> = Err(host_only_err);
            assert!(!is_drive_operation_progress(&res), "{res:?} must NOT count as drive progress");
            assert!(is_host_rpc_progress(&res), "{res:?} must count as host RPC progress");
        }

        for non_progress_err in [
            DiskError::Timeout,
            DiskError::FaultyRemoteDisk,
            DiskError::RemoteClientUnavailable("connect failed".to_owned()),
            DiskError::DiskOngoingReq,
            DiskError::Unexpected,
            DiskError::FileCorrupt,
            DiskError::Io(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset")),
        ] {
            let res: Result<()> = Err(non_progress_err);
            assert!(!is_drive_operation_progress(&res), "{res:?} must NOT count as drive progress");
            assert!(!is_host_rpc_progress(&res), "{res:?} must NOT count as host progress");
        }
    }

    #[test]
    fn recovery_probe_retries_once_on_authenticated_boot_epoch_change_without_evicting() {
        assert!(matches!(
            classify_recovery_disk_info_attempt(Err(tonic::Status::unavailable("RPC boot epoch changed")), true),
            RecoveryProbeAttempt::RetryBootEpochChanged
        ));
        match classify_recovery_disk_info_attempt(Err(tonic::Status::unavailable("RPC boot epoch changed")), false) {
            RecoveryProbeAttempt::Failed { should_evict, .. } => {
                assert!(!should_evict, "authenticated epoch rejection must not evict live channel");
            }
            _ => panic!("expected terminal failure after single epoch retry"),
        }
        match classify_recovery_disk_info_attempt(
            Ok(tonic::Response::new(rustfs_protos::proto_gen::node_service::DiskInfoResponse {
                success: true,
                ..Default::default()
            })),
            false,
        ) {
            RecoveryProbeAttempt::Succeeded(response) => assert!(response.success),
            _ => panic!("expected success"),
        }
        match classify_recovery_disk_info_attempt(Err(tonic::Status::unavailable("tcp connect error: connection refused")), true)
        {
            RecoveryProbeAttempt::Failed { should_evict, .. } => {
                assert!(should_evict, "genuine transport unavailability must evict cached channel");
            }
            _ => panic!("expected immediate transport failure"),
        }
    }

    #[test]
    fn peer_restart_detection_handles_pre_rotated_replay_epoch_and_preserves_disk_probation() {
        let e1 = Uuid::from_u128(1);
        let e2 = Uuid::from_u128(2);

        // Even if another RPC (e.g. UnLock or Ping) rotated PEER_REPLAY_STATES to e2 before
        // monitor_remote_disk_recovery captured `initial_boot_epoch`, `last_online_boot_epoch == e1`
        // proves this drive has not yet been online in e2.
        assert!(did_peer_restart_since_online(Some(e2), Some(e1), Some(e2), Some(e2)));

        // Cold drive that never ran a unary op before crash still detects e1 -> e2 via PeerHealthState.
        assert!(did_peer_restart_since_online(Some(e2), None, Some(e2), Some(e2)));

        // Once the drive has been Online in e2 (`last_online_boot_epoch == Some(e2)`), a later
        // single-disk fault within the same boot epoch e2 must NOT bypass Returning probation.
        assert!(!did_peer_restart_since_online(Some(e2), Some(e2), Some(e2), Some(e2)));
        assert!(!did_peer_restart_since_online(Some(e1), None, Some(e1), None));
        assert!(!did_peer_restart_since_online(None, Some(e1), None, None));
    }

    #[tokio::test]
    async fn boot_epoch_change_clears_degradation_and_wakes_all_drive_recovery_subscribers() {
        let peer_a = "http://127.0.0.1:29501";
        let peer_b = "http://127.0.0.1:29502";
        let state_a = peer_health_for_addr(peer_a);
        let state_b = peer_health_for_addr(peer_b);
        clear_host_timeout_degradation(peer_a);
        clear_host_timeout_degradation(peer_b);

        record_host_disk_timeout(peer_a, "http://127.0.0.1:29501/d1");
        record_host_disk_timeout(peer_a, "http://127.0.0.1:29501/d2");
        record_host_disk_timeout(peer_b, "http://127.0.0.1:29502/d1");
        record_host_disk_timeout(peer_b, "http://127.0.0.1:29502/d2");
        assert!(state_a.is_degraded());
        assert!(state_b.is_degraded());

        let pre_restart_progress = state_a.dispatch_progress();
        let mut receivers: Vec<_> = (0..4).map(|_| state_a.subscribe_recovery_probe()).collect();
        let audience_a = crate::cluster::rpc::normalize_tonic_rpc_audience("127.0.0.1:29501").expect("valid audience");
        let new_epoch = Uuid::new_v4();
        on_authenticated_peer_boot_epoch_changed(&audience_a, Uuid::new_v4(), new_epoch);

        assert!(!state_a.is_degraded(), "restarted peer must clear stale timeout degradation");
        assert!(!state_a.record_timeout_if_stalled("http://127.0.0.1:29501/d1", pre_restart_progress));
        assert!(!state_a.record_timeout_if_stalled("http://127.0.0.1:29501/d2", pre_restart_progress));
        assert!(!state_a.is_degraded(), "pre-restart failures must not re-degrade the peer");
        assert_eq!(state_a.last_restarted_boot_epoch(), Some(new_epoch));
        assert!(state_b.is_degraded(), "independent peer degradation must remain isolated");
        for rx in &mut receivers {
            timeout(Duration::from_millis(50), rx.changed())
                .await
                .expect("every drive recovery subscriber must wake without waiting for interval tick")
                .expect("sender remains alive");
        }
        clear_host_timeout_degradation(peer_b);
    }

    #[tokio::test]
    async fn boot_epoch_changed_rejection_advances_host_progress_without_marking_drive_suspect() {
        let ep = Endpoint::try_from("http://127.0.0.1:29503/data1").expect("valid endpoint");
        let disk = RemoteDisk::new(
            &ep,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(crate::cluster::rpc::internode_data_transport::TcpHttpInternodeDataTransport),
        )
        .await
        .expect("create remote disk");
        let host_before = disk.peer_health.dispatch_progress();

        let err = disk
            .execute_with_timeout_for_op(
                "write_metadata",
                || async { Err::<(), Error>(Error::from(tonic::Status::unavailable("RPC boot epoch changed"))) },
                Duration::from_secs(1),
            )
            .await
            .expect_err("mutating RPC must still surface pre-execution epoch rejection to caller");
        assert!(is_boot_epoch_changed_disk_error(&err));
        assert_eq!(
            disk.runtime_state(),
            RuntimeDriveHealthState::Online,
            "authenticated boot-epoch rotation on a live peer must not mark its drive Suspect/Offline"
        );
        assert!(
            disk.peer_health.dispatch_progress() > host_before,
            "authenticated boot-epoch rotation reply proves host gRPC progress"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn host_slow_read_tracking_deprioritizes_slow_peer_and_recovers_on_fast_reply_or_ttl() {
        let transport = RecordingInternodeDataTransport::default();
        let disk = new_remote_disk_with_transport(Arc::new(transport)).await;

        assert!(!disk.is_deprioritized_for_read_setup(), "healthy peer must not start deprioritized");

        disk.record_read_setup_straggler();
        assert!(
            disk.is_deprioritized_for_read_setup(),
            "straggler peer must be deprioritized for read setup"
        );

        // A fast stream open clears the slow-peer hint immediately.
        let _reader = disk
            .read_file_stream("bucket", "object/part.1", 0, 16)
            .await
            .expect("fast open should succeed");
        assert!(
            !disk.is_deprioritized_for_read_setup(),
            "fast stream open must clear slow-peer deprioritization"
        );

        // Slow-peer TTL also auto-expires without traffic.
        disk.record_read_setup_straggler();
        assert!(disk.is_deprioritized_for_read_setup());
        tokio::time::advance(HOST_SLOW_READ_TTL + Duration::from_millis(10)).await;
        assert!(
            !disk.is_deprioritized_for_read_setup(),
            "slow-peer deprioritization must expire after TTL"
        );
    }

    #[tokio::test]
    async fn prepared_delete_batch_reply_validation_budget_charging_and_rolling_upgrade_fallback() {
        use crate::object_api::DeleteRecoveryWorkBudget;

        // 1. Happy-path reply charges exact `visited` count and preserves 0-visit fast path.
        let budget = DeleteRecoveryWorkBudget::new(100);
        let zero = validate_and_charge_prepared_batch_reply(vec![true, true], 2, 0, Some(100), Some(&budget))
            .expect("zero-visit cached reply");
        assert_eq!(zero, vec![true, true]);
        assert_eq!(budget.remaining(), 100);

        let charged = validate_and_charge_prepared_batch_reply(vec![true, false], 2, 17, Some(100), Some(&budget))
            .expect("visited reply charges budget");
        assert_eq!(charged, vec![true, false]);
        assert_eq!(budget.remaining(), 83);

        // 2. Forged visited > admitted or mismatched result length fails with FileCorrupt without charging.
        let err = validate_and_charge_prepared_batch_reply(vec![true], 1, 84, Some(83), Some(&budget))
            .expect_err("visited above admitted allowance must be rejected");
        assert!(matches!(err, Error::FileCorrupt), "got {err:?}");
        assert_eq!(budget.remaining(), 83);

        let len_err = validate_and_charge_prepared_batch_reply(vec![true], 2, 1, Some(83), Some(&budget))
            .expect_err("length mismatch must be rejected");
        assert!(matches!(len_err, Error::FileCorrupt), "got {len_err:?}");
        assert_eq!(budget.remaining(), 83);

        // 3. Rolling-upgrade fallback classification.
        assert!(is_prepared_delete_batch_fallback_error(&Error::MethodNotAllowed));
        assert!(is_prepared_delete_batch_fallback_error(&Error::UnsupportedDisk));
        assert!(is_prepared_delete_batch_fallback_error(&Error::from(tonic::Status::unimplemented(
            "old peer"
        ))));
        assert!(is_prepared_delete_batch_fallback_error(&Error::from(tonic::Status::invalid_argument(
            "unknown variant"
        ))));
        assert!(is_prepared_delete_batch_fallback_error(&Error::from(tonic::Status::resource_exhausted(
            "oversized batch reply"
        ))));
        assert!(!is_prepared_delete_batch_fallback_error(&Error::from(tonic::Status::unavailable(
            "network down"
        ))));
        assert!(!is_prepared_delete_batch_fallback_error(&Error::DiskNotFound));

        // 4. Chunking caps at PREPARED_DELETE_BATCH_MAX_ITEMS.
        let tx = Uuid::new_v4();
        let make_item = |i: usize| crate::disk::FinishPreparedDeleteBatchItem {
            object: format!("k-{i}"),
            transaction: tx,
            journal: crate::disk::DeleteRecoveryJournal {
                protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
                volume: "bucket".into(),
                object: format!("k-{i}"),
                transaction: tx,
                bucket_incarnation: None,
                original_digest: None,
                target_digest: None,
                data_dirs: Vec::new(),
                deleted_versions: Vec::new(),
                requests: Vec::new(),
                original_versions: Vec::new(),
                predecessors: Vec::new(),
            },
        };
        let mut many: Vec<_> = (0..40).map(make_item).collect();
        many[0].journal.requests.push(FileInfo {
            name: "k-0".into(),
            ..Default::default()
        });
        let limit = rustfs_protos::DELETE_RECOVERY_MAX_PAYLOAD_BYTES;
        for (count, expected, entries) in [
            (40, PREPARED_DELETE_BATCH_MAX_ITEMS, Some(1024)),
            (10, 10, None),
            (5, 5, Some(1024)),
        ] {
            let (len, payload) = encode_finish_prepared_delete_chunk(&many[..count], entries, limit).expect("within limit");
            assert_eq!(len, expected);
            let owned = DeleteRecoveryRpcOperation::TryFinishAndFinalizePreparedBatch {
                items: many[..expected].to_vec(),
                max_entries: entries,
            };
            assert_eq!(payload, rmp_serde::to_vec_named(&owned).expect("v1 payload"));
        }
        let (_, one) = encode_finish_prepared_delete_chunk(&many[..1], None, limit).expect("one item");
        let (len, split) = encode_finish_prepared_delete_chunk(&many[..2], None, one.len()).expect("first item exactly fits");
        assert_eq!(len, 1);
        assert_eq!(split, one);
        assert!(encode_finish_prepared_delete_chunk(&many[..1], None, one.len() - 1).is_none());

        // An old peer rejects the first chunk after its journals have moved.
        // All input slots, including the unsent tail, still require fallback.
        runtime_sources::ensure_test_rpc_secret();
        let peer = TestGrpcPeer::spawn(Bytes::new(), Bytes::new())
            .await
            .expect("old peer must bind");
        let remote = remote_disk_for_addr(&peer.addr).await;
        let (results, exhausted) = remote
            .try_finish_and_finalize_prepared_delete_batch("bucket", many, None)
            .await
            .expect("unsupported batch should fall back");
        assert_eq!(results, vec![false; 40]);
        assert!(!exhausted);
        assert_eq!(
            *peer.peer.unsupported_methods.lock().expect("observed methods"),
            vec!["/node_service.NodeService/RecoverDeleteTransaction"]
        );
        peer.stop().await;
    }

    #[tokio::test]
    async fn straggler_cancellation_deprioritizes_read_setup_without_triggering_host_fast_fail() {
        let addr = "http://127.0.0.1:59821";
        clear_host_timeout_degradation(addr);
        clear_host_slow_read(addr);

        let d0 = make_regression_drive(addr, 0, false).await;
        let d1 = make_regression_drive(addr, 1, false).await;
        let d2 = make_regression_drive(addr, 2, false).await;
        let before = d0.host_completed_ops();

        // Post-quorum straggler cancellation across all 3 drives on one peer (250-350ms grace)
        // must deprioritize read setup, but MUST NOT engage host-level 5s fast-fail blackout.
        d0.record_straggler_timeout_if_stalled(before);
        d1.record_straggler_timeout_if_stalled(before);
        d2.record_straggler_timeout_if_stalled(before);

        assert!(
            d0.is_deprioritized_for_read_setup(),
            "straggler cancellation should still deprioritize speculative read setup"
        );
        assert!(
            !is_host_timeout_degraded(addr),
            "250-350ms post-quorum straggler cancellations must not engage host-level fast-fail"
        );
        let unary = d2
            .execute_with_timeout_for_op("read_version", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        assert!(
            unary.is_ok(),
            "subsequent unary RPC on healthy peer must not be fast-failed after straggler cancellations"
        );

        clear_host_slow_read(addr);
        clear_host_timeout_degradation(addr);
    }

    #[tokio::test]
    async fn http_data_plane_open_write_and_read_advance_peer_health_progress() {
        let transport = RecordingInternodeDataTransport::default();
        let disk = new_remote_disk_with_transport(Arc::new(transport)).await;
        let addr = disk.peer_addr().to_owned();
        clear_host_timeout_degradation(&addr);

        let before_write = disk.host_completed_ops();
        record_host_disk_timeout(&addr, &format!("{addr}/disk0"));
        // One stale timeout leaves the write admissible. Two would intentionally fast-fail.
        assert!(!is_host_timeout_degraded(&addr));

        let _writer = disk
            .create_file("bucket", "bucket", "object/part.1", 16)
            .await
            .expect("open_write must succeed");
        assert!(
            disk.host_completed_ops() > before_write,
            "successful HTTP data-plane open_write must advance host progress"
        );
        record_host_disk_timeout(&addr, &format!("{addr}/disk1"));
        assert!(
            !is_host_timeout_degraded(&addr),
            "successful HTTP data-plane open_write must clear the earlier disk timeout"
        );

        let before_read = disk.host_completed_ops();
        let _reader = disk
            .read_file_stream("bucket", "object/part.1", 0, 16)
            .await
            .expect("open_read must succeed");
        assert!(
            disk.host_completed_ops() > before_read,
            "successful HTTP data-plane open_read must advance host progress"
        );
        clear_host_timeout_degradation(&addr);
    }

    #[tokio::test]
    #[serial(remote_disk_recovery_probe)]
    async fn probe_quorum_recovery_if_bypassed_recovers_host_degraded_online_peer() {
        runtime_sources::ensure_test_rpc_secret();
        let Some(peer) = TestGrpcPeer::spawn(Bytes::new(), Bytes::from_static(b"ok")).await else {
            return;
        };
        let addr = peer.addr.clone();
        clear_host_timeout_degradation(&addr);

        let d0 = make_regression_drive(&addr, 0, false).await;
        let d1 = make_regression_drive(&addr, 1, false).await;
        assert_eq!(d0.runtime_state(), RuntimeDriveHealthState::Online);

        // Engage host-level timeout degradation while drives remain Online (not faulty).
        record_host_disk_timeout(&addr, &d0.endpoint.to_string());
        record_host_disk_timeout(&addr, &d1.endpoint.to_string());
        assert!(is_host_timeout_degraded(&addr));
        assert!(d0.is_quorum_recovery_bypassed());
        assert!(!d0.health.is_faulty());

        // Fast-fail rejects unary ops while degraded; probe_quorum_recovery_if_bypassed rescues it.
        let rejected = d0
            .execute_with_timeout_for_op("read_version", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        assert_eq!(rejected, Err(DiskError::Timeout));

        assert!(
            d0.probe_quorum_recovery_if_bypassed().await,
            "on-demand probe must rescue host-degraded online peer"
        );
        assert!(!is_host_timeout_degraded(&addr));
        assert!(!d0.is_quorum_recovery_bypassed());
        let recovered = d0
            .execute_with_timeout_for_op("read_version", || async { Ok::<(), Error>(()) }, Duration::from_secs(1))
            .await;
        assert!(recovered.is_ok(), "unary RPC must succeed immediately after recovery probe");

        rustfs_protos::evict_failed_connection(&addr).await;
        clear_host_timeout_degradation(&addr);
        peer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn quorum_recovery_probe_deduplicates_in_flight_and_applies_failure_cooldown() {
        let peer_health = PeerHealthState::default();
        let ep0 = "http://127.0.0.1:59831/data0";
        let ep1 = "http://127.0.0.1:59831/data1";

        // 1. Concurrent probe on the same endpoint is deduplicated while another is in flight,
        // while a sibling endpoint on the same peer can still probe concurrently.
        let guard0 = peer_health
            .try_begin_quorum_recovery_probe(ep0)
            .expect("first probe on ep0 must be admitted");
        let ep0_progress = guard0.progress_before;
        assert!(
            peer_health.try_begin_quorum_recovery_probe(ep0).is_none(),
            "duplicate concurrent probe on the same endpoint must be suppressed"
        );
        let guard1 = peer_health
            .try_begin_quorum_recovery_probe(ep1)
            .expect("sibling endpoint probe must be admitted concurrently when peer is not in failure cooldown");
        drop(guard0);
        drop(guard1);

        // 2. A failed recovery probe puts ONLY that endpoint in cooldown for
        // QUORUM_RECOVERY_PROBE_FAIL_COOLDOWN; healthy sibling endpoints on the same peer
        // remain probeable.
        assert!(peer_health.record_quorum_recovery_probe_failure(ep0, ep0_progress));
        assert!(
            peer_health.try_begin_quorum_recovery_probe(ep0).is_none(),
            "failed probe must suppress repeat probes on ep0 during cooldown"
        );
        let sibling_guard = peer_health
            .try_begin_quorum_recovery_probe(ep1)
            .expect("single-disk probe failure on ep0 must not suppress sibling endpoint ep1");
        drop(sibling_guard);

        // 3. Cooldown expires cleanly after QUORUM_RECOVERY_PROBE_FAIL_COOLDOWN.
        tokio::time::advance(QUORUM_RECOVERY_PROBE_FAIL_COOLDOWN + Duration::from_millis(10)).await;
        let mut recovered = peer_health
            .try_begin_quorum_recovery_probe(ep0)
            .expect("probe must be admitted again after cooldown expires");
        recovered.succeeded = true;
        drop(recovered);

        // 4. Stale timed-out probe whose progress_before predates record_success() must NOT
        // re-arm cooldown after recovery cleared it.
        let stale_guard = peer_health
            .try_begin_quorum_recovery_probe(ep0)
            .expect("admit probe before concurrent success");
        let stale_progress = stale_guard.progress_before;
        peer_health.record_success();
        drop(stale_guard);
        assert!(
            !peer_health.record_quorum_recovery_probe_failure(ep0, stale_progress),
            "stale timed-out probe after record_success() must be ignored"
        );
        assert!(
            peer_health.try_begin_quorum_recovery_probe(ep0).is_some(),
            "stale timed-out probe must not re-arm cooldown after record_success()"
        );

        // 5. Any normal peer success clears an active per-endpoint failure cooldown immediately.
        let active_guard = peer_health
            .try_begin_quorum_recovery_probe(ep0)
            .expect("admit probe for active failure test");
        let active_progress = active_guard.progress_before;
        drop(active_guard);
        assert!(peer_health.record_quorum_recovery_probe_failure(ep0, active_progress));
        assert!(peer_health.try_begin_quorum_recovery_probe(ep0).is_none());
        peer_health.record_success();
        assert!(
            peer_health.try_begin_quorum_recovery_probe(ep0).is_some(),
            "normal RPC progress must clear quorum recovery probe failure cooldown immediately"
        );
    }
}
