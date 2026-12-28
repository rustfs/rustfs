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

//! S3 Express One Zone (Directory Buckets) gateway handlers and authorization bridge.
//!
//! Responsible for:
//! - Registering the 11 S3 Express operations not served by general-purpose S3 handlers
//!   (`CreateSession`, `ListDirectoryBuckets`, `RenameObject`, 4 Inventory, 4 Metrics).
//! - Session-token admission (`x-amz-s3session-token`), `SessionMode` (ReadOnly 6-op) enforcement,
//!   Access Point scope enforcement, and `s3express:*` IAM authorization.
//! - Directory-bucket execution helpers invoked by the 27 shared gateway handlers without altering
//!   general-purpose bucket semantics.

use super::{OpRow, Served, row};
use crate::app::RequestEnvelope;
use crate::app::dto_values;
use crate::app::express_usecase::{
    DirectoryTarget, ExpressCopySource, ExpressMemoryLease, ExpressPartChecksum, ExpressUsecase, WriteSession,
    acquire_express_memory_lease, configured_account_id, express_err_to_s3_error, get_or_init_express_engine, now_unix_secs,
};
use crate::runtime_sources::{
    AppContext, ServerContextSlot, current_action_credentials, current_iam_handle, current_object_store_handle_for_context,
    current_region,
};
use crate::storage_api::server::directory_copy::{SseKmsPrincipal, SseKmsPrincipalExt as _};
use crate::storage_api::server::http::access::ReqInfo;
use crate::storage_api::server::http::access::access_owned::object_commit::CopySourceObject;
use base64_simd::STANDARD as BASE64;
use bytes::Bytes;
use futures::future::BoxFuture;
use http::{HeaderMap, HeaderName, HeaderValue};
use http_body_util::BodyExt;
use rustfs_gateway::{ExpressEndpointKind, Req, Resp, dto};
use rustfs_gateway_stream::ByteStream;
use rustfs_gateway_types::{BucketName, ETag, ObjectKey, OpaqueString, RecordedUpload, Timestamp, UploadIdClaim, resolve_upload};
use rustfs_policy::policy::action::{Action, KmsAction, S3ExpressAction};
use rustfs_policy::policy::{Args, BucketPolicy, Validator};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_s3express::ExpressError;
use rustfs_s3express::checksum::{ExpressChecksumAlgorithm, ExpressChecksumType, ObjectChecksumState};
use rustfs_s3express::encryption::{DirectoryBucketEncryptionConfig, DirectorySseAlgorithm};
use rustfs_s3express::naming::{STORAGE_CLASS_EXPRESS_ONEZONE, directory_bucket_arn, validate_directory_bucket_name};
use rustfs_s3express::ops_matrix::{DirectoryOpDisposition, TARGET_ZONAL_OPS, enforce_directory_op_allowed};
use rustfs_s3express::session::{SealedSessionPayload, SessionEncryptionSpec, SessionMode};
use rustfs_s3express::state::{
    AccessPointRecord, CommandResult, DirectoryLifecycleConfig, DirectoryLifecycleRule, DirectoryObjectEntry,
    InventoryConfiguration, InventoryEncryption, MetricsConfiguration, MultipartUploadRecord, ObjectConditions,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

fn unix_ts(secs: i64) -> Timestamp {
    let dt = time::OffsetDateTime::from_unix_timestamp(secs).unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    dto_values::timestamp(dt)
}

fn norm_etag(s: &str) -> &str {
    s.trim().trim_matches('"')
}

fn parse_checksum_type(raw: &str) -> S3Result<ExpressChecksumType> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "FULL_OBJECT" => Ok(ExpressChecksumType::FullObject),
        "COMPOSITE" => Ok(ExpressChecksumType::Composite),
        other => Err(s3_error!(InvalidArgument, "Unsupported checksum type '{other}'")),
    }
}

fn checksum_type_str(ct: ExpressChecksumType) -> &'static str {
    match ct {
        ExpressChecksumType::FullObject => "FULL_OBJECT",
        ExpressChecksumType::Composite => "COMPOSITE",
    }
}

/// Maximum buffered body bytes for a single Express PutObject / UploadPart (5 GiB AWS limit; capped safely in memory).
const MAX_SINGLE_PUT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// The 11 S3 Express One Zone operations not present in general-purpose handler families.
pub(super) const ROWS: &[OpRow] = &[
    row::<dto::CreateSession>(),
    row::<dto::ListDirectoryBuckets>(),
    row::<dto::RenameObject>(),
    row::<dto::PutBucketInventoryConfiguration>(),
    row::<dto::GetBucketInventoryConfiguration>(),
    row::<dto::ListBucketInventoryConfigurations>(),
    row::<dto::DeleteBucketInventoryConfiguration>(),
    row::<dto::PutBucketMetricsConfiguration>(),
    row::<dto::GetBucketMetricsConfiguration>(),
    row::<dto::ListBucketMetricsConfigurations>(),
    row::<dto::DeleteBucketMetricsConfiguration>(),
];

// ============================================================================
// Session Admission & Directory Bucket Authorization
// ============================================================================

/// Attempt to admit a request carrying an `x-amz-s3session-token` (header or presigned query).
/// Returns `Ok(Some((ReqInfo, Arc<SealedSessionPayload>)))` when an Express session token is present
/// and valid, `Ok(None)` when no Express session token is present, or `Err(S3Error)` on any failure
/// (never falling back to IAM user lookup!).
pub(super) async fn try_admit_express_session(
    server_ctx: &Arc<ServerContextSlot>,
    envelope: &RequestEnvelope,
    access_key: Option<&str>,
    target_bucket: Option<&str>,
    operation: &str,
    key: Option<&str>,
) -> S3Result<Option<(ReqInfo, Arc<SealedSessionPayload>)>> {
    let Some(token) = crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
        .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?
    else {
        return Ok(None);
    };
    let app_ctx = server_ctx.app_context();
    let ctx_ref = app_ctx.as_deref();
    let bucket_or_ap =
        target_bucket.ok_or_else(|| s3_error!(AccessDenied, "S3 Express session tokens require a target directory bucket"))?;

    // Reject STS + S3 Express token conflict on the same request
    if crate::auth::get_session_token(envelope.uri(), envelope.headers()).is_some() {
        return Err(s3_error!(
            InvalidRequest,
            "Cannot supply both x-amz-security-token and x-amz-s3session-token"
        ));
    }

    // Session tokens are STRICTLY forbidden on regional control-plane ops, CreateSession, and HeadBucket!
    if !TARGET_ZONAL_OPS.contains(&operation) || matches!(operation, "CreateSession" | "HeadBucket") {
        return Err(s3_error!(
            AccessDenied,
            "Operation '{}' cannot be authenticated with an S3 Express session token",
            operation
        ));
    }

    // Cross-bucket CopyObject / UploadPartCopy MUST use caller IAM credentials (not single-bucket session tokens!)
    if matches!(operation, "CopyObject" | "UploadPartCopy")
        && let Some(raw_src) = envelope.headers().get("x-amz-copy-source").and_then(|v| v.to_str().ok())
    {
        let stripped = raw_src.trim().trim_start_matches('/');
        let src_bucket = stripped.split('/').next().unwrap_or("");
        if !src_bucket.is_empty() && src_bucket != bucket_or_ap {
            return Err(s3_error!(
                AccessDenied,
                "Cross-bucket {} cannot be authenticated with a single-bucket S3 Express session token",
                operation
            ));
        }
    }

    let payload = ExpressUsecase::verify_session_token(ctx_ref, &token, access_key, bucket_or_ap)
        .await
        .map_err(express_err_to_s3_error)?;

    // Enforce ReadOnly 6-operation restriction & zonal-only check
    payload.mode.check_operation(operation).map_err(express_err_to_s3_error)?;

    // Enforce Access Point binding, scope version, and prefix/permission scope
    if let Some(ref ap_alias) = payload.access_point_alias {
        enforce_directory_op_allowed(operation, true).map_err(express_err_to_s3_error)?;
        let ap = ExpressUsecase::resolve_access_point_by_alias(ctx_ref, ap_alias)
            .await
            .map_err(express_err_to_s3_error)?
            .ok_or_else(|| s3_error!(AccessDenied, "Directory access point no longer exists"))?;
        if ap.scope_version != payload.scope_version {
            return Err(s3_error!(
                AccessDenied,
                "S3 Express session was invalidated by an access point scope or policy update"
            ));
        }
        if let Some(ref scope) = ap.scope {
            scope.check_access(operation, key).map_err(express_err_to_s3_error)?;
        }
    }

    // Reconstruct caller ReqInfo reflecting the exact parent principal, groups, and claims
    // (preserving STS/service-account session policies & federated boundaries without escalation!).
    let mut groups = payload.parent_groups.clone();
    let claims = payload.parent_claims.clone();
    let has_policy_boundary = claims.as_ref().is_some_and(rustfs_iam::sys::claims_have_policy_boundary);
    let is_owner = payload.parent_is_root && payload.parent_user.is_none() && !has_policy_boundary;
    if !is_owner {
        let Some(iam) = current_iam_handle() else {
            return Err(s3_error!(ServiceUnavailable, "IAM subsystem unavailable"));
        };
        match iam.check_key(&payload.parent_principal).await {
            Ok((Some(identity), true)) => {
                if !identity.credentials.is_valid() || identity.credentials.is_expired() {
                    return Err(s3_error!(AccessDenied, "Parent credential for S3 Express session is expired or invalid"));
                }
                let is_oidc = claims.as_ref().is_some_and(rustfs_iam::sys::is_rustfs_oidc_claims);
                let live_claims = identity.credentials.claims.as_ref().or(claims.as_ref());
                let parent_name = if !identity.credentials.parent_user.is_empty() {
                    identity.credentials.parent_user.as_str()
                } else {
                    payload.parent_user.as_deref().unwrap_or("")
                };
                let is_verified_federated_sa = identity.credentials.is_service_account()
                    && live_claims.is_some_and(|c| rustfs_iam::sys::is_verified_federated_service_account(c, parent_name));
                if (identity.credentials.is_service_account() && !is_verified_federated_sa)
                    || (identity.credentials.is_temp() && !is_oidc && !identity.credentials.is_service_account())
                {
                    if !parent_name.is_empty() {
                        match iam.check_key(parent_name).await {
                            Ok((Some(parent_id), true)) if !parent_id.credentials.is_expired() => {
                                // Adopt live parent groups so group grants/denies take effect immediately.
                                groups = parent_id.credentials.groups;
                            }
                            Ok(_) => {
                                return Err(s3_error!(AccessDenied, "Parent user for S3 Express session is inactive or deleted"));
                            }
                            Err(_) => {
                                return Err(s3_error!(ServiceUnavailable, "IAM subsystem unavailable"));
                            }
                        }
                    } else if identity.credentials.groups.is_some() {
                        groups = identity.credentials.groups;
                    }
                } else if !identity.credentials.is_temp() {
                    // Regular IAM user: adopt live group memberships immediately so added denies
                    // and removed grants take effect without waiting for session expiry.
                    groups = identity.credentials.groups;
                } else if identity.credentials.groups.is_some() {
                    groups = identity.credentials.groups;
                }
            }
            Ok((Some(_), false)) | Ok((None, _)) => {
                // Fail closed for disabled/deleted users, deleted service accounts, and generation-revoked STS sessions.
                return Err(s3_error!(
                    AccessDenied,
                    "Parent credential for S3 Express session is no longer active or has been revoked"
                ));
            }
            Err(_) => {
                return Err(s3_error!(ServiceUnavailable, "IAM subsystem unavailable"));
            }
        }
    }
    let cred = rustfs_credentials::Credentials {
        access_key: payload.parent_principal.clone(),
        parent_user: payload.parent_user.clone().unwrap_or_default(),
        groups,
        claims,
        ..Default::default()
    };
    let region = app_ctx
        .as_deref()
        .and_then(|c| c.region_ref().get())
        .or_else(crate::runtime_sources::current_region);
    let info = ReqInfo {
        cred: Some(cred),
        is_owner,
        region,
        request_context: envelope.request_context().cloned(),
        bucket: Some(payload.bucket_name.clone()),
        object: key.map(str::to_owned),
        ..Default::default()
    };
    Ok(Some((info, payload)))
}

/// Query subresources belonging to unsupported/unclassified S3 operations that might otherwise
/// fall through legacy routing into generic PutObject/GetObject/DeleteObject handlers on a directory bucket.
const UNSUPPORTED_DIRECTORY_SUBRESOURCES: &[&str] = &[
    "annotations",
    "part",
    "abac",
    "metadataConfiguration",
    "metadataTable",
    "metadataAnnotationTable",
    "metadataInventoryTable",
    "metadataJournalTable",
    "defaultStorageClass",
    "select",
    "restore",
    "torrent",
    "acl",
    "tagging",
    "legal-hold",
    "retention",
    "accelerate",
    "analytics",
    "cors",
    "intelligent-tiering",
    "logging",
    "notification",
    "object-lock",
    "ownershipControls",
    "policyStatus",
    "publicAccessBlock",
    "replication",
    "requestPayment",
    "versioning",
    "versions",
    "website",
];

fn reject_unsupported_directory_subresources(uri: &http::Uri) -> S3Result<()> {
    if let Some(query) = uri.query() {
        for pair in query.split('&') {
            if pair.is_empty() {
                continue;
            }
            let key = pair.split_once('=').map_or(pair, |(k, _)| k);
            if UNSUPPORTED_DIRECTORY_SUBRESOURCES.contains(&key) {
                return Err(s3_error!(
                    NotImplemented,
                    "Subresource '{}' is not supported on S3 Express One Zone directory buckets",
                    key
                ));
            }
        }
    }
    Ok(())
}

/// Extract requested AWS region from an Express Host header (`s3express-control.<region>.*`)
/// or from the SigV4 `Authorization` credential scope (`Credential=ak/date/<region>/...`).
fn extract_requested_express_region(envelope: &RequestEnvelope) -> Option<String> {
    if let Some(host_val) = envelope.headers().get(http::header::HOST).and_then(|v| v.to_str().ok()) {
        let host = host_val.split(':').next().unwrap_or(host_val).trim();
        let labels: Vec<&str> = host.split('.').collect();
        for (i, label) in labels.iter().enumerate() {
            if label.eq_ignore_ascii_case("s3express-control")
                && let Some(reg) = labels.get(i + 1)
                && !reg.is_empty()
            {
                return Some((*reg).to_ascii_lowercase());
            }
        }
    }
    if let Some(auth) = envelope
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        && let Some(idx) = auth.find("Credential=")
    {
        let rest = &auth[idx + "Credential=".len()..];
        let cred = rest.split(',').next().unwrap_or(rest).trim();
        let mut segs = cred.split('/');
        let _ak = segs.next();
        let _date = segs.next();
        if let Some(reg) = segs.next()
            && !reg.is_empty()
        {
            return Some(reg.to_ascii_lowercase());
        }
    }
    None
}

/// Gate and authorize any operation targeting an active directory bucket or directory AP alias.
pub(super) async fn authorize_directory_operation(
    app_context: Option<&AppContext>,
    envelope: &mut RequestEnvelope,
    target: &DirectoryTarget,
    operation: &str,
    key: Option<&str>,
    express_endpoint: Option<&ExpressEndpointKind>,
) -> S3Result<()> {
    // 0. Reject unsupported subresource query parameters that legacy routing may not classify separately
    reject_unsupported_directory_subresources(envelope.uri())?;

    // 1. Enforce authoritative 128-op classification matrix (66 unsupported + 11 unclassified + AP 17-op gate)
    let disp = enforce_directory_op_allowed(operation, target.via_access_point).map_err(express_err_to_s3_error)?;

    // 2. Enforce endpoint-class & AZ consistency when an explicit Express endpoint host is present
    let bucket_rec = target.initial_location(app_context).await.map_err(express_err_to_s3_error)?;
    if let Some(ep) = express_endpoint {
        match (disp, ep) {
            (
                DirectoryOpDisposition::TargetRegional,
                ExpressEndpointKind::ZonalData { .. } | ExpressEndpointKind::AccessPoint { .. },
            ) => {
                return Err(s3_error!(
                    InvalidRequest,
                    "Regional directory bucket operation '{}' must be sent to the regional control endpoint",
                    operation
                ));
            }
            (DirectoryOpDisposition::TargetZonal, ExpressEndpointKind::RegionalControl) => {
                return Err(s3_error!(
                    InvalidRequest,
                    "Zonal directory bucket operation '{}' must be sent to the zonal endpoint",
                    operation
                ));
            }
            (_, ExpressEndpointKind::ZonalData { zone_id } | ExpressEndpointKind::AccessPoint { zone_id, .. })
                if zone_id != &bucket_rec.zone_id =>
            {
                return Err(s3_error!(
                    InvalidRequest,
                    "Endpoint Availability Zone '{}' does not match bucket Availability Zone '{}'",
                    zone_id,
                    bucket_rec.zone_id
                ));
            }
            _ => {}
        }
    }

    // 3. Enforce AP scope when addressed via an access point alias (even with caller IAM creds!)
    if let Some(ref ap) = target.ap_record
        && let Some(ref scope) = ap.scope
    {
        scope.check_access(operation, key).map_err(express_err_to_s3_error)?;
    }

    // 4. Only allow S3 Express session admission bypass for eligible zonal data-plane ops
    //    (NEVER regional control-plane ops, CreateSession, or HeadBucket!).
    let has_express_session = crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
        .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?
        .is_some();
    if has_express_session {
        if disp != DirectoryOpDisposition::TargetZonal || matches!(operation, "CreateSession" | "HeadBucket") {
            return Err(s3_error!(
                AccessDenied,
                "Operation '{}' cannot be authenticated with an S3 Express session token",
                operation
            ));
        }
        return Ok(());
    }

    // 5. Caller IAM + Bucket Policy + AP Policy authorization (bidirectional explicit-Deny enforced!)
    let action = express_action_for_operation(operation);
    if operation == "CreateSession" {
        let requested_mode = envelope
            .headers()
            .get("x-amz-create-session-mode")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty());
        return match requested_mode {
            Some(mode) if mode.eq_ignore_ascii_case("ReadWrite") => {
                authorize_express_iam(
                    app_context,
                    envelope,
                    action,
                    &target.bucket_name,
                    Some(&bucket_rec.arn),
                    "",
                    Some(&bucket_rec.zone_id),
                    target.ap_record.as_ref(),
                    Some("ReadWrite"),
                )
                .await
            }
            Some(mode) if mode.eq_ignore_ascii_case("ReadOnly") => {
                authorize_express_iam(
                    app_context,
                    envelope,
                    action,
                    &target.bucket_name,
                    Some(&bucket_rec.arn),
                    "",
                    Some(&bucket_rec.zone_id),
                    target.ap_record.as_ref(),
                    Some("ReadOnly"),
                )
                .await
            }
            // When omitted (or invalid, which execute validates), allow if either ReadWrite or ReadOnly is granted.
            _ => {
                let rw = authorize_express_iam(
                    app_context,
                    envelope,
                    action,
                    &target.bucket_name,
                    Some(&bucket_rec.arn),
                    "",
                    Some(&bucket_rec.zone_id),
                    target.ap_record.as_ref(),
                    Some("ReadWrite"),
                )
                .await;
                if rw.is_ok() {
                    return Ok(());
                }
                authorize_express_iam(
                    app_context,
                    envelope,
                    action,
                    &target.bucket_name,
                    Some(&bucket_rec.arn),
                    "",
                    Some(&bucket_rec.zone_id),
                    target.ap_record.as_ref(),
                    Some("ReadOnly"),
                )
                .await
            }
        };
    }
    if action == Action::S3ExpressAction(S3ExpressAction::CreateSessionAction) {
        // Direct IAM-signed zonal requests must obey s3express:SessionMode scoping so ReadOnly
        // principals cannot bypass CreateSession via direct SigV4 writes/deletes.
        if is_read_only_zonal_op(operation) {
            let ro = authorize_express_iam(
                app_context,
                envelope,
                action,
                &target.bucket_name,
                Some(&bucket_rec.arn),
                key.unwrap_or(""),
                Some(&bucket_rec.zone_id),
                target.ap_record.as_ref(),
                Some("ReadOnly"),
            )
            .await;
            if ro.is_ok() {
                return Ok(());
            }
            return authorize_express_iam(
                app_context,
                envelope,
                action,
                &target.bucket_name,
                Some(&bucket_rec.arn),
                key.unwrap_or(""),
                Some(&bucket_rec.zone_id),
                target.ap_record.as_ref(),
                Some("ReadWrite"),
            )
            .await;
        }
        return authorize_express_iam(
            app_context,
            envelope,
            action,
            &target.bucket_name,
            Some(&bucket_rec.arn),
            key.unwrap_or(""),
            Some(&bucket_rec.zone_id),
            target.ap_record.as_ref(),
            Some("ReadWrite"),
        )
        .await;
    }
    authorize_express_iam(
        app_context,
        envelope,
        action,
        &target.bucket_name,
        Some(&bucket_rec.arn),
        key.unwrap_or(""),
        Some(&bucket_rec.zone_id),
        target.ap_record.as_ref(),
        None,
    )
    .await
}

fn is_read_only_zonal_op(operation: &str) -> bool {
    matches!(
        operation,
        "GetObject"
            | "HeadObject"
            | "HeadBucket"
            | "GetObjectAttributes"
            | "ListObjectsV2"
            | "ListMultipartUploads"
            | "ListParts"
    )
}

async fn authorize_express_fallback(envelope: &RequestEnvelope, bucket: Option<&BucketName>, operation: &str) -> S3Result<()> {
    let app_ctx = envelope.server_context().and_then(|s| s.app_context());
    let bucket_name = bucket.map(BucketName::as_str).unwrap_or("");
    let action = express_action_for_operation(operation);
    let session_mode = if action == Action::S3ExpressAction(S3ExpressAction::CreateSessionAction) && operation != "CreateSession"
    {
        Some(if is_read_only_zonal_op(operation) {
            "ReadOnly"
        } else {
            "ReadWrite"
        })
    } else {
        None
    };
    authorize_express_iam(app_ctx.as_deref(), envelope, action, bucket_name, None, "", None, None, session_mode).await
}

async fn authorize_express_kms(envelope: &RequestEnvelope, action: KmsAction, kms_key_id: &str) -> S3Result<()> {
    crate::app::express_usecase::authorize_express_kms_action(envelope, action, kms_key_id)
        .await
        .map_err(express_err_to_s3_error)
}

async fn authorize_directory_entry_kms_decrypt(envelope: &RequestEnvelope, entry: &DirectoryObjectEntry) -> S3Result<()> {
    if entry.encryption_algorithm == DirectorySseAlgorithm::AwsKms {
        let key_id = entry
            .kms_key_id
            .as_deref()
            .ok_or_else(|| s3_error!(AccessDenied, "Missing KMS key identifier on SSE-KMS directory object"))?;
        authorize_express_kms(envelope, KmsAction::DecryptAction, key_id).await?;
    }
    Ok(())
}

async fn authorize_express_upload_kms(
    envelope: &RequestEnvelope,
    encryption_algorithm: DirectorySseAlgorithm,
    kms_key_id: Option<&str>,
) -> S3Result<()> {
    if encryption_algorithm == DirectorySseAlgorithm::AwsKms {
        let key_id =
            kms_key_id.ok_or_else(|| s3_error!(AccessDenied, "Missing KMS key identifier on SSE-KMS multipart upload"))?;
        authorize_express_kms(envelope, KmsAction::GenerateDataKeyAction, key_id).await?;
    }
    Ok(())
}

async fn authorize_express_write_kms(
    context: Option<&AppContext>,
    envelope: &RequestEnvelope,
    bucket_name: &str,
    requested_sse: Option<DirectorySseAlgorithm>,
    requested_kms_key_id: Option<&str>,
    requested_bucket_key: Option<bool>,
    session_encryption: Option<&SessionEncryptionSpec>,
) -> S3Result<()> {
    let (encryption, lifetime_bound_kms_key) =
        ExpressUsecase::select_active_bucket(context, bucket_name, |b| (b.encryption.clone(), b.lifetime_bound_kms_key.clone()))
            .await
            .map_err(express_err_to_s3_error)?;
    let (effective_alg, effective_kms, _) = rustfs_s3express::encryption::resolve_and_validate_write_encryption(
        &encryption,
        lifetime_bound_kms_key.as_deref(),
        session_encryption,
        requested_sse,
        requested_kms_key_id,
        requested_bucket_key,
    )
    .map_err(express_err_to_s3_error)?;
    if effective_alg == DirectorySseAlgorithm::AwsKms {
        let key_id = effective_kms
            .as_deref()
            .ok_or_else(|| s3_error!(AccessDenied, "Missing KMS key identifier for SSE-KMS directory write"))?;
        authorize_express_kms(envelope, KmsAction::GenerateDataKeyAction, key_id).await?;
    }
    Ok(())
}

async fn read_authorized_copy_source_bytes(
    context: Option<&AppContext>,
    envelope: &RequestEnvelope,
    source: CopySourceObject<'_>,
    byte_range: Option<(u64, u64)>,
    principal: &str,
) -> S3Result<ExpressCopySource> {
    if let Some(src_target) = ExpressUsecase::resolve_directory_target(context, source.bucket)
        .await
        .transpose()
        .map_err(express_err_to_s3_error)?
    {
        if source.version_id.is_some_and(|version| version != "null") {
            return Err(s3_error!(InvalidArgument, "Only versionId=null is supported for a directory source"));
        }
        let snapshot = ExpressUsecase::read_snapshot(context, &src_target.bucket_name, source.key)
            .await
            .map_err(express_err_to_s3_error)?;
        authorize_directory_entry_kms_decrypt(envelope, &snapshot.entry).await?;
        let bytes = snapshot
            .collect(byte_range, principal)
            .await
            .map_err(express_err_to_s3_error)?;
        return Ok(ExpressCopySource {
            bytes,
            etag: snapshot.entry.etag,
            content_type: snapshot.entry.content_type,
            user_metadata: snapshot.entry.user_metadata,
            last_modified_unix: snapshot.entry.last_modified_unix,
            checksum_algorithm: snapshot.entry.checksum.map(|checksum| checksum.algorithm),
            source_version_id: source.version_id.map(str::to_owned),
        });
    }
    let read_principal = SseKmsPrincipal::from_request(envelope);
    ExpressUsecase::read_general_copy_source_bytes(
        context,
        source.bucket,
        source.key,
        source.version_id,
        byte_range,
        read_principal.as_ref(),
    )
    .await
    .map_err(express_err_to_s3_error)
}

fn validate_directory_policy_document(policy_json: &str) -> S3Result<BucketPolicy> {
    let policy: BucketPolicy =
        serde_json::from_str(policy_json).map_err(|e| s3_error!(MalformedPolicy, "Invalid directory bucket policy JSON: {e}"))?;
    policy
        .is_valid()
        .map_err(|e| s3_error!(MalformedPolicy, "Invalid directory bucket policy: {e}"))?;
    Ok(policy)
}

fn build_express_condition_map(
    secure_transport: bool,
    region: String,
    account_id: String,
    zone_id: Option<&str>,
    ap_arn: Option<&str>,
    session_mode: Option<&str>,
) -> HashMap<String, Vec<String>> {
    // rustfs_policy's KeyName::name() strips the "s3express:" namespace prefix before map lookup.
    let mut conditions: HashMap<String, Vec<String>> = HashMap::new();
    conditions.insert("SecureTransport".into(), vec![secure_transport.to_string()]);
    conditions.insert("RequestedRegion".into(), vec![region]);
    conditions.insert("RequestedAccountId".into(), vec![account_id]);
    if let Some(z) = zone_id {
        conditions.insert("LocationName".into(), vec![z.to_owned()]);
    }
    if let Some(arn) = ap_arn {
        conditions.insert("AccessPointArn".into(), vec![arn.to_owned()]);
    }
    if let Some(m) = session_mode {
        conditions.insert("SessionMode".into(), vec![m.to_owned()]);
    }
    conditions
}

fn express_action_for_operation(operation: &str) -> Action {
    let act = match operation {
        "CreateBucket" => S3ExpressAction::CreateBucketAction,
        "DeleteBucket" => S3ExpressAction::DeleteBucketAction,
        "ListDirectoryBuckets" => S3ExpressAction::ListAllMyDirectoryBucketsAction,
        "GetBucketPolicy" => S3ExpressAction::GetBucketPolicyAction,
        "PutBucketPolicy" => S3ExpressAction::PutBucketPolicyAction,
        "DeleteBucketPolicy" => S3ExpressAction::DeleteBucketPolicyAction,
        "GetBucketEncryption" => S3ExpressAction::GetEncryptionConfigurationAction,
        "PutBucketEncryption" | "DeleteBucketEncryption" => S3ExpressAction::PutEncryptionConfigurationAction,
        "GetBucketLifecycleConfiguration" => S3ExpressAction::GetLifecycleConfigurationAction,
        "PutBucketLifecycleConfiguration" | "DeleteBucketLifecycle" => S3ExpressAction::PutLifecycleConfigurationAction,
        "GetBucketInventoryConfiguration" | "ListBucketInventoryConfigurations" => {
            S3ExpressAction::GetBucketInventoryConfigurationAction
        }
        "PutBucketInventoryConfiguration" | "DeleteBucketInventoryConfiguration" => {
            S3ExpressAction::PutBucketInventoryConfigurationAction
        }
        "GetBucketMetricsConfiguration" | "ListBucketMetricsConfigurations" => {
            S3ExpressAction::GetBucketMetricsConfigurationAction
        }
        "PutBucketMetricsConfiguration" | "DeleteBucketMetricsConfiguration" => {
            S3ExpressAction::PutBucketMetricsConfigurationAction
        }
        // All zonal data-plane ops + HeadBucket + CreateSession map to s3express:CreateSession
        _ => S3ExpressAction::CreateSessionAction,
    };
    Action::S3ExpressAction(act)
}

fn envelope_secure_transport(envelope: &RequestEnvelope) -> bool {
    envelope
        .client_info()
        .and_then(|client| client.forwarded_proto.as_deref())
        .map(|protocol| protocol.eq_ignore_ascii_case("https"))
        .unwrap_or_else(|| envelope.native_tls_transport().unwrap_or(false))
}

fn extract_directory_bucket_policy(
    res: Result<(String, Option<String>), ExpressError>,
) -> S3Result<Option<(String, BucketPolicy)>> {
    match res {
        Ok((arn, Some(policy_json))) => {
            let policy = serde_json::from_str::<BucketPolicy>(&policy_json).map_err(|err| {
                s3_error!(AccessDenied, "Stored directory bucket policy could not be parsed (failing closed): {err}")
            })?;
            Ok(Some((arn, policy)))
        }
        Ok((_, None)) | Err(ExpressError::NoSuchBucket(_)) => Ok(None),
        Err(err) => Err(express_err_to_s3_error(err)),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn authorize_express_iam(
    app_context: Option<&AppContext>,
    envelope: &RequestEnvelope,
    action: Action,
    bucket_name: &str,
    resource_arn: Option<&str>,
    object: &str,
    zone_id: Option<&str>,
    ap_record: Option<&AccessPointRecord>,
    session_mode: Option<&str>,
) -> S3Result<()> {
    let Some(info) = envelope.req_info() else {
        return Err(s3_error!(AccessDenied, "Missing caller identity"));
    };
    let Some(cred) = info.cred.as_ref() else {
        if info.is_owner {
            return Ok(());
        }
        return Err(s3_error!(AccessDenied, "Anonymous access is not allowed on S3 Express directory buckets"));
    };
    let claims = cred.claims.clone().unwrap_or_default();
    let is_direct_root =
        info.is_owner && cred.parent_user.is_empty() && claims.is_empty() && !cred.is_service_account() && !cred.is_temp();
    if is_direct_root {
        return Ok(());
    }
    let Some(iam) = current_iam_handle() else {
        return Err(s3_error!(AccessDenied, "IAM subsystem unavailable"));
    };

    let region = current_region()
        .map(|r| r.as_str().to_owned())
        .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
    let account_id = configured_account_id();

    let canonical_target: String = if let Some(ap) = ap_record {
        ap.arn.clone()
    } else if let Some(arn) = resource_arn {
        arn.to_owned()
    } else if bucket_name.is_empty() || bucket_name == "*" {
        "*".to_owned()
    } else {
        directory_bucket_arn(&region, &account_id, bucket_name)
    };

    let conditions = build_express_condition_map(
        envelope_secure_transport(envelope),
        region,
        account_id,
        zone_id,
        ap_record.map(|ap| ap.arn.as_str()),
        session_mode,
    );

    // Load directory bucket policy fail-closed: only `NoSuchBucket` means no bucket policy exists;
    // storage/sync/quorum errors or corrupt stored JSON must never drop an explicit Deny.
    let bucket_policy_doc = if !bucket_name.is_empty() && bucket_name != "*" {
        extract_directory_bucket_policy(
            ExpressUsecase::get_bucket_settings(app_context, bucket_name)
                .await
                .map(|rec| (rec.arn, rec.policy_json)),
        )?
    } else {
        None
    };

    let ap_policy_doc = if let Some(ap) = ap_record
        && let Some(ref ap_policy_json) = ap.policy_json
    {
        let ap_policy = serde_json::from_str::<BucketPolicy>(ap_policy_json)
            .map_err(|err| s3_error!(AccessDenied, "Stored access point policy could not be parsed (failing closed): {err}"))?;
        Some((ap.arn.as_str(), ap_policy))
    } else {
        None
    };

    let root_ak = app_context
        .and_then(|c| c.action_credentials().get())
        .or_else(current_action_credentials)
        .map(|r| r.access_key);
    let is_federated_or_oidc = rustfs_iam::sys::is_rustfs_oidc_claims(&claims)
        || rustfs_iam::sys::is_verified_federated_service_account(&claims, &cred.parent_user);
    let is_owner = (info.is_owner
        || root_ak.as_deref() == Some(cred.access_key.as_str())
        || root_ak.as_deref() == Some(cred.parent_user.as_str()))
        && !is_federated_or_oidc;

    let iam_args = Args {
        account: &cred.access_key,
        groups: &cred.groups,
        action,
        bucket: &canonical_target,
        conditions: &conditions,
        is_owner,
        object,
        claims: &claims,
        deny_only: false,
    };
    let bp_ref = bucket_policy_doc.as_ref().map(|(arn, pol)| (arn.as_str(), pol));
    let ap_ref = ap_policy_doc.as_ref().map(|(arn, pol)| (*arn, pol));

    match iam.is_allowed_with_express_policies(&iam_args, bp_ref, ap_ref).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(s3_error!(AccessDenied, "Access Denied")),
        Err(rustfs_iam::error::Error::IamSysNotInitialized) => Err(s3_error!(ServiceUnavailable, "IAM subsystem unavailable")),
        Err(_) => Err(s3_error!(AccessDenied, "Access Denied")),
    }
}

type CallerSessionIdentity = (
    String,
    Option<String>,
    bool,
    Option<i64>,
    Option<Vec<String>>,
    Option<HashMap<String, serde_json::Value>>,
);

fn caller_session_identity(envelope: &RequestEnvelope) -> CallerSessionIdentity {
    match envelope.req_info() {
        Some(info) => {
            let principal = info
                .cred
                .as_ref()
                .map(|c| c.access_key.clone())
                .unwrap_or_else(|| "anonymous".to_owned());
            let parent_user = info
                .cred
                .as_ref()
                .map(|c| c.parent_user.clone())
                .filter(|pu| !pu.is_empty() && pu != &principal);
            let exp = info.cred.as_ref().and_then(|c| c.expiration.map(|t| t.unix_timestamp()));
            let groups = info.cred.as_ref().and_then(|c| c.groups.clone());
            let claims = info.cred.as_ref().and_then(|c| c.claims.clone());
            let has_boundary = claims.as_ref().is_some_and(rustfs_iam::sys::claims_have_policy_boundary);
            let is_direct_root = info.is_owner && parent_user.is_none() && !has_boundary;
            (principal, parent_user, is_direct_root, exp, groups, claims)
        }
        None => ("anonymous".to_owned(), None, false, None, None, None),
    }
}

fn caller_principal(envelope: &RequestEnvelope) -> (String, Option<String>, bool, Option<i64>) {
    let (principal, parent_user, is_root, exp, _, _) = caller_session_identity(envelope);
    (principal, parent_user, is_root, exp)
}

// ============================================================================
// 11 Dedicated S3 Express Operations (`Served`)
// ============================================================================

impl Served for dto::CreateSession {
    const METRIC: S3Operation = S3Operation::CreateSession;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        // Directory buckets are authorized in GatewayBackend::serve; fallback path (non-directory or
        // missing buckets) must still enforce IAM so unauthenticated callers receive 403 AccessDenied.
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let bucket_or_ap = input.bucket.as_str();
            let (principal, parent_user, is_root, parent_exp, parent_groups, parent_claims) = caller_session_identity(&envelope);

            let requested_mode = input
                .session_mode
                .as_ref()
                .map(|m| SessionMode::parse_header(m.as_str()))
                .transpose()
                .map_err(express_err_to_s3_error)?;

            let target = super::resolve_directory_target(ctx_ref, bucket_or_ap)
                .await?
                .ok_or_else(|| s3_error!(NoSuchBucket, "Directory bucket '{bucket_or_ap}' not found"))?;
            let bucket_rec = target.initial_location(ctx_ref).await.map_err(express_err_to_s3_error)?;

            let can_rw = if is_root {
                true
            } else {
                authorize_express_iam(
                    ctx_ref,
                    &envelope,
                    Action::S3ExpressAction(S3ExpressAction::CreateSessionAction),
                    &target.bucket_name,
                    Some(&bucket_rec.arn),
                    "",
                    Some(&bucket_rec.zone_id),
                    target.ap_record.as_ref(),
                    Some("ReadWrite"),
                )
                .await
                .is_ok()
            };
            // Always evaluate ReadOnly independently so an explicit Deny on SessionMode="ReadOnly" is honored!
            let can_ro = if is_root {
                true
            } else {
                authorize_express_iam(
                    ctx_ref,
                    &envelope,
                    Action::S3ExpressAction(S3ExpressAction::CreateSessionAction),
                    &target.bucket_name,
                    Some(&bucket_rec.arn),
                    "",
                    Some(&bucket_rec.zone_id),
                    target.ap_record.as_ref(),
                    Some("ReadOnly"),
                )
                .await
                .is_ok()
            };

            let req_enc = SessionEncryptionSpec {
                server_side_encryption: input.server_side_encryption.map(|v| v.as_str().to_owned()),
                kms_key_id: input.ssekms_key_id,
                kms_context: input.ssekms_encryption_context,
                bucket_key_enabled: input.bucket_key_enabled,
            };

            let issued = ExpressUsecase::execute_create_session(
                envelope,
                ctx_ref,
                bucket_or_ap,
                &principal,
                parent_user,
                is_root,
                parent_groups,
                parent_claims,
                parent_exp,
                requested_mode,
                can_rw,
                can_ro,
                req_enc,
            )
            .await?;

            let exp_ts = unix_ts(issued.expiration_unix);
            let output = dto::CreateSessionOutput {
                server_side_encryption: issued
                    .encryption
                    .server_side_encryption
                    .map(dto::ServerSideEncryption::custom),
                ssekms_key_id: issued.encryption.kms_key_id,
                ssekms_encryption_context: issued.encryption.kms_context,
                bucket_key_enabled: issued.encryption.bucket_key_enabled,
                credentials: dto::SessionCredentials {
                    access_key_id: issued.access_key_id,
                    secret_access_key: issued.secret_access_key,
                    session_token: issued.session_token,
                    expiration: exp_ts,
                },
            };
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::ListDirectoryBuckets {
    const METRIC: S3Operation = S3Operation::ListDirectoryBuckets;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            // Reject ListDirectoryBuckets on Zonal or Access Point endpoints
            if matches!(
                request.context().express_endpoint(),
                Some(ExpressEndpointKind::ZonalData { .. } | ExpressEndpointKind::AccessPoint { .. })
            ) {
                return Err(s3_error!(
                    InvalidRequest,
                    "ListDirectoryBuckets must be sent to the regional control endpoint"
                ));
            }
            // Reject session auth on ListDirectoryBuckets
            if crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
                .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?
                .is_some()
            {
                return Err(s3_error!(
                    AccessDenied,
                    "ListDirectoryBuckets cannot be authenticated with an S3 Express session token"
                ));
            }
            let app_ctx = envelope.server_context().and_then(|s| s.app_context());
            authorize_express_iam(
                app_ctx.as_deref(),
                envelope,
                Action::S3ExpressAction(S3ExpressAction::ListAllMyDirectoryBucketsAction),
                "*",
                Some("*"),
                "",
                None,
                None,
                None,
            )
            .await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let max_buckets = match input.max_directory_buckets {
                Some(n) if n <= 0 || n > 1000 => {
                    return Err(s3_error!(InvalidArgument, "max-directory-buckets must be between 1 and 1000"));
                }
                Some(n) => Some(n as usize),
                None => None,
            };
            let requested_region = extract_requested_express_region(&envelope);
            let (records, next_token) = ExpressUsecase::list_directory_buckets(
                context.as_deref(),
                input.continuation_token.as_deref(),
                max_buckets,
                requested_region.as_deref(),
            )
            .await
            .map_err(express_err_to_s3_error)?;

            let mut buckets = Vec::with_capacity(records.len());
            for rec in records {
                buckets.push(dto::Bucket {
                    name: dto_values::stored_bucket_name(&rec.name)?,
                    creation_date: unix_ts(rec.created_at_unix),
                    bucket_region: Some(rec.region),
                    bucket_arn: Some(rec.arn),
                });
            }
            Ok(Resp::new(dto::ListDirectoryBucketsOutput {
                buckets: Some(buckets),
                continuation_token: next_token,
            }))
        })
    }
}

impl Served for dto::RenameObject {
    const METRIC: S3Operation = S3Operation::RenameObject;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let resolved_source = request
                .resources()
                .source()
                .resolve(request.read_proof())
                .ok_or_else(|| s3_error!(AccessDenied, "RenameObject source was not authorized"))?;
            let source_key = resolved_source.key().as_str().to_owned();
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| {
                    s3_error!(NotImplemented, "RenameObject is only supported on S3 Express One Zone directory buckets")
                })?;
            if target.via_access_point {
                return Err(s3_error!(
                    NotImplemented,
                    "RenameObject is not supported via a directory bucket access point"
                ));
            }
            let (principal, _, _, _) = caller_principal(&envelope);
            let source_conditions = ObjectConditions {
                if_match: input.source_if_match.map(|e| e.opaque_tag().to_owned()),
                if_none_match: input.source_if_none_match.map(|e| e.opaque_tag().to_owned()),
                if_modified_since_unix: input.source_if_modified_since.map(|t| t.secs()),
                if_unmodified_since_unix: input.source_if_unmodified_since.map(|t| t.secs()),
                ..Default::default()
            };
            let dest_conditions = ObjectConditions {
                if_match: input.destination_if_match.map(|e| e.opaque_tag().to_owned()),
                if_none_match: input.destination_if_none_match.map(|e| e.opaque_tag().to_owned()),
                if_modified_since_unix: input.destination_if_modified_since.map(|t| t.secs()),
                if_unmodified_since_unix: input.destination_if_unmodified_since.map(|t| t.secs()),
                ..Default::default()
            };
            let client_token = match envelope.headers().get("x-amz-client-token") {
                Some(hv) => {
                    let raw = hv
                        .to_str()
                        .map_err(|_| s3_error!(InvalidArgument, "x-amz-client-token must contain valid ASCII"))?;
                    Some(raw.to_owned())
                }
                None => input.client_token,
            };
            ExpressUsecase::execute_rename_object(
                envelope,
                ctx_ref,
                &target.bucket_name,
                &principal,
                client_token,
                source_key,
                input.key.as_str().to_owned(),
                source_conditions,
                dest_conditions,
            )
            .await?;
            Ok(Resp::new(dto::RenameObjectOutput {}))
        })
    }
}

impl Served for dto::PutBucketInventoryConfiguration {
    const METRIC: S3Operation = S3Operation::PutBucketInventoryConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Inventory configuration requires a directory bucket"))?;
            let cfg = input.inventory_configuration;
            if cfg.id != input.id {
                return Err(s3_error!(InvalidArgument, "Inventory configuration ID in query does not match XML Id"));
            }
            let dest = cfg.destination.s3bucket_destination;
            let destination_encryption = match dest.encryption {
                None => None,
                Some(dto::InventoryEncryption {
                    sses3: Some(_),
                    ssekms: None,
                }) => Some(InventoryEncryption::SseS3),
                Some(dto::InventoryEncryption {
                    sses3: None,
                    ssekms: Some(kms),
                }) if !kms.key_id.is_empty() => Some(InventoryEncryption::SseKms(kms.key_id)),
                Some(_) => {
                    return Err(s3_error!(
                        InvalidArgument,
                        "Inventory encryption requires one of SSE-S3 or SSE-KMS with KeyId"
                    ));
                }
            };
            let record = InventoryConfiguration {
                id: cfg.id,
                enabled: cfg.is_enabled,
                prefix: cfg.filter.map(|f| f.prefix),
                destination_bucket: dest.bucket,
                destination_prefix: dest.prefix,
                destination_account_id: dest.account_id,
                destination_encryption,
                included_object_versions: Some(cfg.included_object_versions.as_str().to_owned()),
                optional_fields: cfg
                    .optional_fields
                    .map(|fields| fields.into_iter().map(|field| field.as_str().to_owned()).collect()),
                format: dest.format.as_str().to_owned(),
                frequency: cfg.schedule.frequency.as_str().to_owned(),
                raw_xml: String::new(),
                version: 0,
            };
            ExpressUsecase::execute_put_bucket_inventory(envelope, ctx_ref, &target.bucket_name, record).await?;
            Ok(Resp::new(dto::PutBucketInventoryConfigurationOutput {}))
        })
    }
}

fn inventory_record_to_dto(rec: &InventoryConfiguration) -> S3Result<dto::InventoryConfiguration> {
    Ok(dto::InventoryConfiguration {
        id: rec.id.clone(),
        is_enabled: rec.enabled,
        filter: rec.prefix.as_ref().map(|p| dto::InventoryFilter { prefix: p.clone() }),
        destination: dto::InventoryDestination {
            s3bucket_destination: dto::InventoryS3BucketDestination {
                account_id: rec.destination_account_id.clone(),
                bucket: rec.destination_bucket.clone(),
                format: dto::Format::custom(rec.format.clone()),
                prefix: rec.destination_prefix.clone(),
                encryption: rec.destination_encryption.as_ref().map(|encryption| match encryption {
                    InventoryEncryption::SseS3 => dto::InventoryEncryption {
                        sses3: Some(dto::Sses3 {}),
                        ssekms: None,
                    },
                    InventoryEncryption::SseKms(id) => dto::InventoryEncryption {
                        sses3: None,
                        ssekms: Some(dto::Ssekms { key_id: id.clone() }),
                    },
                }),
            },
        },
        included_object_versions: dto::IncludedObjectVersions::custom(
            rec.included_object_versions.clone().unwrap_or_else(|| "Current".to_owned()),
        ),
        optional_fields: rec
            .optional_fields
            .as_ref()
            .map(|fields| fields.iter().cloned().map(dto::OptionalFields::custom).collect()),
        schedule: dto::InventorySchedule {
            frequency: dto::Frequency::custom(rec.frequency.clone()),
        },
    })
}

impl Served for dto::GetBucketInventoryConfiguration {
    const METRIC: S3Operation = S3Operation::GetBucketInventoryConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Inventory configuration requires a directory bucket"))?;
            let id = input.id;
            let rec = ExpressUsecase::select_active_bucket(ctx_ref, &target.bucket_name, |b| b.inventories.get(&id).cloned())
                .await
                .map_err(express_err_to_s3_error)?
                .ok_or_else(|| {
                    express_err_to_s3_error(ExpressError::NoSuchConfiguration(format!(
                        "Inventory configuration '{id}' not found"
                    )))
                })?;
            Ok(Resp::new(dto::GetBucketInventoryConfigurationOutput {
                inventory_configuration: Some(inventory_record_to_dto(&rec)?),
            }))
        })
    }
}

impl Served for dto::ListBucketInventoryConfigurations {
    const METRIC: S3Operation = S3Operation::ListBucketInventoryConfigurations;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Inventory configuration requires a directory bucket"))?;
            let after = input.continuation_token.as_ref().map(|t| t.as_str().to_owned());
            let records = ExpressUsecase::select_active_bucket(ctx_ref, &target.bucket_name, |b| {
                b.inventories
                    .values()
                    .filter(|rec| !after.as_deref().is_some_and(|tok| rec.id.as_str() <= tok))
                    .take(101)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .await
            .map_err(express_err_to_s3_error)?;
            let mut list = Vec::with_capacity(records.len());
            for rec in &records {
                list.push(inventory_record_to_dto(rec)?);
            }
            let is_truncated = list.len() > 100;
            let next_token = if is_truncated {
                list.truncate(100);
                list.last().map(|c| OpaqueString::from(c.id.clone()))
            } else {
                None
            };
            Ok(Resp::new(dto::ListBucketInventoryConfigurationsOutput {
                continuation_token: input.continuation_token,
                inventory_configuration_list: list,
                is_truncated: Some(is_truncated),
                next_continuation_token: next_token,
            }))
        })
    }
}

impl Served for dto::DeleteBucketInventoryConfiguration {
    const METRIC: S3Operation = S3Operation::DeleteBucketInventoryConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Inventory configuration requires a directory bucket"))?;
            ExpressUsecase::execute_delete_bucket_inventory(envelope, ctx_ref, &target.bucket_name, &input.id).await?;
            Ok(Resp::with_status(dto::DeleteBucketInventoryConfigurationOutput {}, 204))
        })
    }
}

impl Served for dto::PutBucketMetricsConfiguration {
    const METRIC: S3Operation = S3Operation::PutBucketMetricsConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Metrics configuration requires a directory bucket"))?;
            let cfg = input.metrics_configuration;
            if cfg.id != input.id {
                return Err(s3_error!(InvalidArgument, "Metrics configuration ID in query does not match XML Id"));
            }
            let (prefix, access_point_arn) = match cfg.filter {
                Some(dto::MetricsFilter::Prefix(p)) => (Some(p), None),
                Some(dto::MetricsFilter::AccessPointArn(arn)) => (None, Some(arn)),
                Some(dto::MetricsFilter::And(and)) => {
                    if !and.tags.is_empty() {
                        return Err(s3_error!(
                            InvalidRequest,
                            "Tag filters are not supported on directory bucket metrics configurations"
                        ));
                    }
                    (and.prefix, and.access_point_arn)
                }
                Some(dto::MetricsFilter::Tag(_)) => {
                    return Err(s3_error!(
                        InvalidRequest,
                        "Tag filters are not supported on directory bucket metrics configurations"
                    ));
                }
                _ => (None, None),
            };
            let record = MetricsConfiguration {
                id: cfg.id,
                prefix,
                access_point_arn,
                raw_xml: String::new(),
                version: 0,
            };
            ExpressUsecase::execute_put_bucket_metrics(envelope, ctx_ref, &target.bucket_name, record).await?;
            Ok(Resp::new(dto::PutBucketMetricsConfigurationOutput {}))
        })
    }
}

fn metrics_record_to_dto(rec: &MetricsConfiguration) -> dto::MetricsConfiguration {
    let filter = match (&rec.prefix, &rec.access_point_arn) {
        (Some(p), Some(arn)) => Some(dto::MetricsFilter::And(dto::MetricsAndOperator {
            prefix: Some(p.clone()),
            tags: Vec::new(),
            access_point_arn: Some(arn.clone()),
        })),
        (Some(p), None) => Some(dto::MetricsFilter::Prefix(p.clone())),
        (None, Some(arn)) => Some(dto::MetricsFilter::AccessPointArn(arn.clone())),
        (None, None) => None,
    };
    dto::MetricsConfiguration {
        id: rec.id.clone(),
        filter,
    }
}

impl Served for dto::GetBucketMetricsConfiguration {
    const METRIC: S3Operation = S3Operation::GetBucketMetricsConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Metrics configuration requires a directory bucket"))?;
            let id = input.id;
            let rec = ExpressUsecase::select_active_bucket(ctx_ref, &target.bucket_name, |b| b.metrics_configs.get(&id).cloned())
                .await
                .map_err(express_err_to_s3_error)?
                .ok_or_else(|| {
                    express_err_to_s3_error(ExpressError::NoSuchConfiguration(format!("Metrics configuration '{id}' not found")))
                })?;
            Ok(Resp::new(dto::GetBucketMetricsConfigurationOutput {
                metrics_configuration: Some(metrics_record_to_dto(&rec)),
            }))
        })
    }
}

impl Served for dto::ListBucketMetricsConfigurations {
    const METRIC: S3Operation = S3Operation::ListBucketMetricsConfigurations;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Metrics configuration requires a directory bucket"))?;
            let after = input.continuation_token.as_ref().map(|t| t.as_str().to_owned());
            let mut list = ExpressUsecase::select_active_bucket(ctx_ref, &target.bucket_name, |b| {
                b.metrics_configs
                    .values()
                    .filter(|rec| !after.as_deref().is_some_and(|tok| rec.id.as_str() <= tok))
                    .take(101)
                    .map(metrics_record_to_dto)
                    .collect::<Vec<_>>()
            })
            .await
            .map_err(express_err_to_s3_error)?;
            let is_truncated = list.len() > 100;
            let next_token = if is_truncated {
                list.truncate(100);
                list.last().map(|c| OpaqueString::from(c.id.clone()))
            } else {
                None
            };
            Ok(Resp::new(dto::ListBucketMetricsConfigurationsOutput {
                is_truncated: Some(is_truncated),
                continuation_token: input.continuation_token,
                next_continuation_token: next_token,
                metrics_configuration_list: list,
            }))
        })
    }
}

impl Served for dto::DeleteBucketMetricsConfiguration {
    const METRIC: S3Operation = S3Operation::DeleteBucketMetricsConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_express_fallback(envelope, request.context().bucket(), Self::NAME).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            let ctx_ref = context.as_deref();
            let target = super::resolve_directory_target(ctx_ref, input.bucket.as_str())
                .await?
                .ok_or_else(|| s3_error!(NotImplemented, "Metrics configuration requires a directory bucket"))?;
            ExpressUsecase::execute_delete_bucket_metrics(envelope, ctx_ref, &target.bucket_name, &input.id).await?;
            Ok(Resp::with_status(dto::DeleteBucketMetricsConfigurationOutput {}, 204))
        })
    }
}

// ============================================================================
// Shared Operations — Directory Bucket Execution Helpers (27 Ops)
// ============================================================================

/// Returns `true` when `CreateBucketInput` requests an S3 Express One Zone directory bucket.
pub(super) fn is_directory_create_request(input: &dto::CreateBucketInput) -> bool {
    let Some(ref cfg) = input.create_bucket_configuration else {
        return false;
    };
    cfg.bucket
        .as_ref()
        .and_then(|b| b.r#type.as_ref())
        .is_some_and(|t| t.as_str().eq_ignore_ascii_case("Directory"))
        || cfg
            .location
            .as_ref()
            .and_then(|l| l.r#type.as_ref())
            .is_some_and(|t| t.as_str().eq_ignore_ascii_case("AvailabilityZone"))
}

pub(super) async fn authorize_create_directory_bucket(
    envelope: &mut RequestEnvelope,
    input: &dto::CreateBucketInput,
) -> S3Result<()> {
    if crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
        .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?
        .is_some()
    {
        return Err(s3_error!(
            AccessDenied,
            "CreateBucket cannot be authenticated with an S3 Express session token"
        ));
    }
    let app_ctx = envelope.server_context().and_then(|s| s.app_context());
    let zone_id = input
        .create_bucket_configuration
        .as_ref()
        .and_then(|c| c.location.as_ref())
        .and_then(|l| l.name.as_deref());
    authorize_express_iam(
        app_ctx.as_deref(),
        envelope,
        Action::S3ExpressAction(S3ExpressAction::CreateBucketAction),
        input.bucket.as_str(),
        None,
        "",
        zone_id,
        None,
        None,
    )
    .await?;
    let has_tags = input
        .create_bucket_configuration
        .as_ref()
        .and_then(|c| c.tags.as_ref())
        .is_some_and(|t| !t.is_empty());
    if has_tags {
        authorize_express_iam(
            app_ctx.as_deref(),
            envelope,
            Action::S3ExpressAction(S3ExpressAction::TagResourceAction),
            input.bucket.as_str(),
            None,
            "",
            zone_id,
            None,
            None,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn execute_create_directory_bucket(
    context: Option<&AppContext>,
    express_endpoint: Option<&ExpressEndpointKind>,
    input: dto::CreateBucketInput,
) -> S3Result<Resp<dto::CreateBucket>> {
    if matches!(
        express_endpoint,
        Some(ExpressEndpointKind::ZonalData { .. } | ExpressEndpointKind::AccessPoint { .. })
    ) {
        return Err(s3_error!(
            InvalidRequest,
            "CreateBucket for directory buckets must be sent to the regional control endpoint"
        ));
    }
    // Directory buckets reject ACLs, ObjectLock, and OwnershipControls headers
    if input.acl.is_some()
        || input.grant_full_control.is_some()
        || input.grant_read.is_some()
        || input.grant_read_acp.is_some()
        || input.grant_write.is_some()
        || input.grant_write_acp.is_some()
        || input.object_lock_enabled_for_bucket == Some(true)
        || input.object_ownership.is_some()
    {
        return Err(s3_error!(
            InvalidRequest,
            "ACLs, Object Lock, and Object Ownership headers are not supported for directory buckets"
        ));
    }

    let cfg = input
        .create_bucket_configuration
        .ok_or_else(|| s3_error!(InvalidRequest, "Directory buckets require CreateBucketConfiguration"))?;
    let loc = cfg
        .location
        .ok_or_else(|| s3_error!(InvalidRequest, "Directory buckets require Location with Type=AvailabilityZone"))?;
    if !loc.r#type.as_ref().is_some_and(|t| t.as_str() == "AvailabilityZone") {
        return Err(s3_error!(InvalidRequest, "Directory bucket Location.Type must be AvailabilityZone"));
    }
    let location_name = loc
        .name
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| s3_error!(InvalidRequest, "Directory bucket Location.Name (AZ ID) is required"))?;

    let binfo = cfg
        .bucket
        .ok_or_else(|| s3_error!(InvalidRequest, "Directory buckets require Bucket.Type=Directory"))?;
    if !binfo.r#type.as_ref().is_some_and(|t| t.as_str() == "Directory") {
        return Err(s3_error!(InvalidRequest, "Bucket.Type must be Directory"));
    }
    if !binfo
        .data_redundancy
        .as_ref()
        .is_some_and(|d| d.as_str() == "SingleAvailabilityZone")
    {
        return Err(s3_error!(InvalidRequest, "Bucket.DataRedundancy must be SingleAvailabilityZone"));
    }

    validate_directory_bucket_name(input.bucket.as_str()).map_err(express_err_to_s3_error)?;
    let mut tags = BTreeMap::new();
    if let Some(tag_list) = cfg.tags {
        for tag in tag_list {
            if let (Some(k), Some(v)) = (tag.key, tag.value) {
                tags.insert(k, v);
            }
        }
    }

    let (_instance_id, arn) = ExpressUsecase::create_directory_bucket(context, input.bucket.as_str(), location_name, tags)
        .await
        .map_err(express_err_to_s3_error)?;

    Ok(Resp::new(dto::CreateBucketOutput {
        location: Some(format!("/{}", input.bucket.as_str())),
        bucket_arn: Some(arn),
    }))
}

pub(super) async fn execute_head_bucket(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::HeadBucket>> {
    let (arn, zone_id, region) = ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| {
        (b.arn.clone(), b.zone_id.clone(), b.region.clone())
    })
    .await
    .map_err(express_err_to_s3_error)?;
    Ok(Resp::new(dto::HeadBucketOutput {
        bucket_arn: Some(arn),
        bucket_location_type: Some(dto::BucketLocationType::custom("AvailabilityZone".to_owned())),
        bucket_location_name: Some(zone_id),
        bucket_region: region,
        access_point_alias: Some(target.via_access_point),
    }))
}

pub(super) async fn execute_delete_bucket(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::DeleteBucket>> {
    ExpressUsecase::delete_directory_bucket(context, &target.bucket_name)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::DeleteBucketOutput::default(), 204))
}

pub(super) async fn execute_put_bucket_policy(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    policy_json: &str,
) -> S3Result<Resp<dto::PutBucketPolicy>> {
    // Parse and validate full BucketPolicy structure before committing.
    let _ = validate_directory_policy_document(policy_json)?;
    ExpressUsecase::put_bucket_policy(context, &target.bucket_name, policy_json.to_owned())
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::PutBucketPolicyOutput::default(), 204))
}

pub(super) async fn execute_get_bucket_policy(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::GetBucketPolicy>> {
    let policy = ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| b.policy_json.clone())
        .await
        .map_err(express_err_to_s3_error)?
        .ok_or_else(|| s3_error!(NoSuchBucketPolicy, "The bucket policy does not exist"))?;
    Ok(Resp::new(dto::GetBucketPolicyOutput { policy: Some(policy) }))
}

pub(super) async fn execute_delete_bucket_policy(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::DeleteBucketPolicy>> {
    ExpressUsecase::delete_bucket_policy(context, &target.bucket_name)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::DeleteBucketPolicyOutput::default(), 204))
}

pub(super) async fn execute_put_bucket_encryption(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    cfg: dto::ServerSideEncryptionConfiguration,
) -> S3Result<Resp<dto::PutBucketEncryption>> {
    if cfg.rules.len() != 1 {
        return Err(s3_error!(MalformedXML, "Directory bucket encryption requires exactly one Rule"));
    }
    let rule = &cfg.rules[0];
    let default = rule
        .apply_server_side_encryption_by_default
        .as_ref()
        .ok_or_else(|| s3_error!(MalformedXML, "Missing ApplyServerSideEncryptionByDefault"))?;
    let alg = DirectorySseAlgorithm::parse_header(default.sse_algorithm.as_str()).map_err(express_err_to_s3_error)?;
    let kms_key = match alg {
        DirectorySseAlgorithm::Aes256 => {
            if default.kms_master_key_id.is_some() {
                return Err(s3_error!(InvalidArgument, "KMSMasterKeyID must not be set when SSEAlgorithm is AES256"));
            }
            None
        }
        DirectorySseAlgorithm::AwsKms => {
            let key_id = default.kms_master_key_id.as_deref().ok_or_else(|| {
                s3_error!(InvalidArgument, "Directory bucket SSE-KMS requires a customer-managed KMSMasterKeyID")
            })?;
            Some(rustfs_s3express::encryption::validate_directory_kms_key_id(key_id).map_err(express_err_to_s3_error)?)
        }
    };
    let bucket_key_enabled = match alg {
        DirectorySseAlgorithm::Aes256 => false,
        DirectorySseAlgorithm::AwsKms => {
            if rule.bucket_key_enabled == Some(false) {
                return Err(s3_error!(
                    InvalidArgument,
                    "BucketKeyEnabled must be true for SSE-KMS on directory buckets"
                ));
            }
            true
        }
    };
    let enc_cfg = DirectoryBucketEncryptionConfig {
        algorithm: alg,
        kms_master_key_id: kms_key,
        bucket_key_enabled,
        version: 0,
    };
    ExpressUsecase::put_bucket_encryption(context, &target.bucket_name, enc_cfg)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::new(dto::PutBucketEncryptionOutput::default()))
}

pub(super) async fn execute_get_bucket_encryption(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::GetBucketEncryption>> {
    let enc = ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| b.encryption.clone())
        .await
        .map_err(express_err_to_s3_error)?;
    let rule = dto::ServerSideEncryptionRule {
        apply_server_side_encryption_by_default: Some(dto::ServerSideEncryptionByDefault {
            sse_algorithm: dto::SseAlgorithm::custom(enc.algorithm.as_str().to_owned()),
            kms_master_key_id: enc.kms_master_key_id,
        }),
        bucket_key_enabled: Some(enc.bucket_key_enabled),
        blocked_encryption_types: None,
    };
    Ok(Resp::new(dto::GetBucketEncryptionOutput {
        server_side_encryption_configuration: Some(dto::ServerSideEncryptionConfiguration { rules: vec![rule] }),
    }))
}

pub(super) async fn execute_delete_bucket_encryption(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::DeleteBucketEncryption>> {
    ExpressUsecase::delete_bucket_encryption(context, &target.bucket_name)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::DeleteBucketEncryptionOutput::default(), 204))
}

pub(super) async fn execute_put_bucket_lifecycle(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    cfg: dto::BucketLifecycleConfiguration,
) -> S3Result<Resp<dto::PutBucketLifecycleConfiguration>> {
    let mut rules = Vec::with_capacity(cfg.rules.len());
    for (idx, rule) in cfg.rules.into_iter().enumerate() {
        // Directory buckets strictly forbid transitions, noncurrent versions, expired delete markers, and tag filters
        if !rule.transitions.is_empty()
            || !rule.noncurrent_version_transitions.is_empty()
            || rule.noncurrent_version_expiration.is_some()
            || rule.del_marker_expiration.is_some()
        {
            return Err(s3_error!(
                InvalidRequest,
                "Transitions and versioned lifecycle actions are not supported for directory buckets"
            ));
        }
        let mut prefix = rule.prefix.unwrap_or_default();
        let mut size_gt = None;
        let mut size_lt = None;
        if let Some(filter) = rule.filter {
            if filter.tag.is_some() {
                return Err(s3_error!(
                    InvalidRequest,
                    "Tag filters in lifecycle rules are not supported for directory buckets"
                ));
            }
            if let Some(p) = filter.prefix {
                prefix = p;
            }
            size_gt = filter.object_size_greater_than.and_then(|v| u64::try_from(v).ok());
            size_lt = filter.object_size_less_than.and_then(|v| u64::try_from(v).ok());
            if let Some(and) = filter.and {
                if !and.tags.is_empty() {
                    return Err(s3_error!(
                        InvalidRequest,
                        "Tag filters in lifecycle rules are not supported for directory buckets"
                    ));
                }
                if let Some(p) = and.prefix {
                    prefix = p;
                }
                if let Some(v) = and.object_size_greater_than {
                    size_gt = u64::try_from(v).ok();
                }
                if let Some(v) = and.object_size_less_than {
                    size_lt = u64::try_from(v).ok();
                }
            }
        }
        let exp_days = match rule.expiration {
            Some(exp) => {
                if exp.date.is_some() || exp.expired_object_delete_marker.is_some() {
                    return Err(s3_error!(InvalidRequest, "Directory bucket lifecycle expiration only supports Days"));
                }
                match exp.days {
                    Some(d) if d > 0 => Some(d as u32),
                    _ => {
                        return Err(s3_error!(InvalidArgument, "Lifecycle Expiration.Days must be a positive integer"));
                    }
                }
            }
            None => None,
        };
        let abort_days = match rule.abort_incomplete_multipart_upload {
            Some(a) => match a.days_after_initiation {
                Some(d) if d > 0 => Some(d as u32),
                _ => {
                    return Err(s3_error!(
                        InvalidArgument,
                        "AbortIncompleteMultipartUpload.DaysAfterInitiation must be positive"
                    ));
                }
            },
            None => None,
        };
        if exp_days.is_none() && abort_days.is_none() {
            return Err(s3_error!(
                InvalidRequest,
                "Directory bucket lifecycle rule must specify Expiration.Days or AbortIncompleteMultipartUpload"
            ));
        }
        rules.push(DirectoryLifecycleRule {
            id: rule.id.unwrap_or_else(|| format!("rule-{idx}")),
            prefix,
            enabled: rule.status.as_str().eq_ignore_ascii_case("Enabled"),
            expiration_days: exp_days,
            abort_incomplete_multipart_days: abort_days,
            object_size_greater_than: size_gt,
            object_size_less_than: size_lt,
        });
    }

    ExpressUsecase::put_bucket_lifecycle(context, &target.bucket_name, DirectoryLifecycleConfig { version: 0, rules })
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::new(dto::PutBucketLifecycleConfigurationOutput::default()))
}

pub(super) async fn execute_get_bucket_lifecycle(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::GetBucketLifecycleConfiguration>> {
    let lc = ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| b.lifecycle.clone())
        .await
        .map_err(express_err_to_s3_error)?
        .ok_or_else(|| s3_error!(NoSuchLifecycleConfiguration, "The lifecycle configuration does not exist"))?;
    let rules = lc
        .rules
        .into_iter()
        .map(|r| dto::LifecycleRule {
            id: Some(r.id),
            prefix: None,
            filter: Some(dto::LifecycleRuleFilter {
                prefix: Some(r.prefix),
                tag: None,
                object_size_greater_than: r.object_size_greater_than.map(|v| v as i64),
                object_size_less_than: r.object_size_less_than.map(|v| v as i64),
                and: None,
            }),
            status: dto::Status::custom(if r.enabled { "Enabled" } else { "Disabled" }.to_owned()),
            expiration: r.expiration_days.map(|d| dto::LifecycleExpiration {
                days: Some(d as i32),
                date: None,
                expired_object_delete_marker: None,
                expired_object_all_versions: None,
            }),
            abort_incomplete_multipart_upload: r
                .abort_incomplete_multipart_days
                .map(|d| dto::AbortIncompleteMultipartUpload {
                    days_after_initiation: Some(d as i32),
                }),
            ..Default::default()
        })
        .collect();
    Ok(Resp::new(dto::GetBucketLifecycleConfigurationOutput {
        rules,
        transition_default_minimum_object_size: None,
    }))
}

pub(super) async fn execute_delete_bucket_lifecycle(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
) -> S3Result<Resp<dto::DeleteBucketLifecycle>> {
    ExpressUsecase::delete_bucket_lifecycle(context, &target.bucket_name)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::DeleteBucketLifecycleOutput::default(), 204))
}

#[cfg(feature = "e2e-test-hooks")]
use crate::app::express_usecase::is_append_reset_key;

async fn read_express_body(
    body: Option<ByteStream>,
    declared_len: Option<i64>,
    #[cfg(feature = "e2e-test-hooks")] mut observe_incomplete: impl FnMut(u64, u64),
) -> S3Result<(Vec<u8>, HeaderMap, ExpressMemoryLease)> {
    let mut trailers = HeaderMap::new();
    let Some(stream) = body else {
        return Ok((Vec::new(), trailers, ExpressMemoryLease::empty()));
    };
    if let Some(len) = declared_len {
        if len < 0 {
            return Err(s3_error!(InvalidArgument, "Content-Length cannot be negative"));
        }
        if len as u64 > MAX_SINGLE_PUT_BYTES {
            return Err(s3_error!(EntityTooLarge, "Object exceeds 5 GiB single-request limit"));
        }
    }
    let initial_lease_bytes = declared_len.and_then(|l| u64::try_from(l).ok()).unwrap_or(0);
    let mut mem_lease = acquire_express_memory_lease(initial_lease_bytes)
        .await
        .map_err(express_err_to_s3_error)?;
    let mut out = Vec::new();
    let initial_cap = declared_len.unwrap_or(0).clamp(0, 16 * 1024 * 1024) as usize;
    if initial_cap > 0 {
        out.try_reserve(initial_cap).map_err(|_| {
            express_err_to_s3_error(ExpressError::ServiceUnavailable("Insufficient memory for Express body".into()))
        })?;
    }
    let mut http_body = stream.into_body();
    while let Some(frame_res) = http_body.frame().await {
        let frame = frame_res.map_err(|e| {
            // A failed frame after a real prefix distinguishes an interrupted
            // append from a request that never reached the body reader.
            #[cfg(feature = "e2e-test-hooks")]
            if !out.is_empty() && (out.len() as u64) < initial_lease_bytes {
                observe_incomplete(initial_lease_bytes, out.len() as u64);
            }
            s3_error!(IncompleteBody, "Failed reading request body: {e}")
        })?;
        match frame.into_data() {
            Ok(chunk) => {
                let next_len = (out.len() as u64).saturating_add(chunk.len() as u64);
                if next_len > MAX_SINGLE_PUT_BYTES {
                    return Err(s3_error!(EntityTooLarge, "Object exceeds 5 GiB single-request limit"));
                }
                let lease_target = next_len
                    .div_ceil(1024 * 1024)
                    .saturating_mul(1024 * 1024)
                    .min(MAX_SINGLE_PUT_BYTES);
                mem_lease.grow_to(lease_target).await.map_err(express_err_to_s3_error)?;
                if out.capacity().saturating_sub(out.len()) < chunk.len() {
                    out.try_reserve(chunk.len()).map_err(|_| {
                        express_err_to_s3_error(ExpressError::ServiceUnavailable("Insufficient memory for Express body".into()))
                    })?;
                }
                out.extend_from_slice(&chunk);
            }
            Err(frame) => {
                if let Ok(tr) = frame.into_trailers() {
                    for (k, v) in tr {
                        if let Some(name) = k {
                            trailers.append(name, v);
                        }
                    }
                }
            }
        }
    }
    Ok((out, trailers, mem_lease))
}

fn extract_checksum_request(
    headers: &HeaderMap,
    trailers: &HeaderMap,
    checksum_alg_header: Option<&str>,
    checksum_type_header: Option<&str>,
) -> S3Result<(Option<ExpressChecksumAlgorithm>, Option<ExpressChecksumType>, Option<String>)> {
    let find_hdr = |name: &str| -> Option<String> {
        headers
            .get(name)
            .or_else(|| trailers.get(name))
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    };
    let explicit_values = [
        (ExpressChecksumAlgorithm::Crc64Nvme, find_hdr("x-amz-checksum-crc64nvme")),
        (ExpressChecksumAlgorithm::Crc32c, find_hdr("x-amz-checksum-crc32c")),
        (ExpressChecksumAlgorithm::Crc32, find_hdr("x-amz-checksum-crc32")),
        (ExpressChecksumAlgorithm::Sha256, find_hdr("x-amz-checksum-sha256")),
        (ExpressChecksumAlgorithm::Sha1, find_hdr("x-amz-checksum-sha1")),
    ];
    let mut chosen_alg = checksum_alg_header
        .or_else(|| headers.get("x-amz-checksum-algorithm").and_then(|value| value.to_str().ok()))
        .map(ExpressChecksumAlgorithm::parse_header)
        .transpose()
        .map_err(express_err_to_s3_error)?;
    let mut expected_val = None;
    for (alg, maybe_val) in explicit_values {
        if let Some(val) = maybe_val {
            if let Some(prev) = chosen_alg
                && prev != alg
            {
                return Err(s3_error!(InvalidRequest, "Multiple conflicting checksum headers supplied"));
            }
            chosen_alg = Some(alg);
            expected_val = Some(val);
        }
    }
    let checksum_type = checksum_type_header
        .or_else(|| headers.get("x-amz-checksum-type").and_then(|v| v.to_str().ok()))
        .map(parse_checksum_type)
        .transpose()?;

    if let Some(ty) = checksum_type {
        let Some(alg) = chosen_alg else {
            return Err(s3_error!(
                InvalidRequest,
                "x-amz-checksum-type requires an explicit checksum algorithm or checksum header"
            ));
        };
        alg.validate_type(ty).map_err(express_err_to_s3_error)?;
    }
    Ok((chosen_alg, checksum_type, expected_val))
}

fn populate_checksum_headers(headers: &mut HeaderMap, cs: Option<&ObjectChecksumState>) {
    if let Some(cs) = cs {
        let val = cs.header_value();
        if let Ok(hv) = HeaderValue::from_str(&val) {
            headers.insert(HeaderName::from_static(cs.algorithm.header_name()), hv);
        }
        if let Ok(hv) = HeaderValue::from_str(checksum_type_str(cs.checksum_type)) {
            headers.insert(HeaderName::from_static("x-amz-checksum-type"), hv);
        }
    }
}

fn populate_object_checksum_headers(
    headers: &mut HeaderMap,
    entry: &DirectoryObjectEntry,
    mode: Option<&dto::ChecksumMode>,
    selection: &ReadSelection,
) -> S3Result<()> {
    if let Some(mode) = mode {
        if mode.as_str() != "ENABLED" {
            return Err(s3_error!(InvalidArgument, "Unsupported checksum mode"));
        }
        if selection.range.is_none() && selection.parts_count.is_none() {
            populate_checksum_headers(headers, entry.checksum.as_ref());
        }
    }
    Ok(())
}

type PartChecksumValues = (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>);

fn split_part_checksum_b64(alg: Option<ExpressChecksumAlgorithm>, raw: Option<&[u8]>) -> PartChecksumValues {
    let (Some(alg), Some(raw)) = (alg, raw) else {
        return (None, None, None, None, None);
    };
    let b64 = BASE64.encode_to_string(raw);
    match alg {
        ExpressChecksumAlgorithm::Crc32 => (Some(b64), None, None, None, None),
        ExpressChecksumAlgorithm::Crc32c => (None, Some(b64), None, None, None),
        ExpressChecksumAlgorithm::Crc64Nvme => (None, None, Some(b64), None, None),
        ExpressChecksumAlgorithm::Sha1 => (None, None, None, Some(b64), None),
        ExpressChecksumAlgorithm::Sha256 => (None, None, None, None, Some(b64)),
    }
}

fn write_session<'a>(envelope: &RequestEnvelope, bucket_or_ap: &'a str) -> S3Result<Option<WriteSession<'a>>> {
    let token = crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
        .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?;
    Ok(token.map(|token| WriteSession { bucket_or_ap, token }))
}

async fn resolve_request_session_encryption(
    context: Option<&AppContext>,
    envelope: &RequestEnvelope,
    bucket_or_ap: &str,
) -> S3Result<Option<SessionEncryptionSpec>> {
    let Some(tok) = crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
        .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?
    else {
        return Ok(None);
    };
    let sess = ExpressUsecase::verify_session_token(context, &tok, None, bucket_or_ap)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Some(sess.encryption.clone()))
}

/// Explicitly authorize `CopyObject` / `UploadPartCopy` source access when destination is a directory bucket/AP.
/// Enforces:
/// 1. Single-bucket session token cannot authorize cross-bucket copy.
/// 2. Directory source checks AP scope (`GetObject`, `source_key`) and caller IAM `CreateSession(ReadOnly)` unless same-target session.
/// 3. General-purpose source authorizes `s3:GetObject` via standard S3 object authorization!
async fn authorize_copy_source_for_directory_dest(
    context: Option<&AppContext>,
    envelope: &mut RequestEnvelope,
    dest_target: &DirectoryTarget,
    dest_request_bucket_or_ap: &str,
    source: CopySourceObject<'_>,
) -> S3Result<()> {
    let source_bucket = source.bucket;
    let source_key = source.key;
    let has_session = crate::auth::extract_s3_express_session_token(envelope.uri(), envelope.headers())
        .map_err(|msg| s3_error!(InvalidRequest, "{msg}"))?
        .is_some();
    if has_session && source_bucket != dest_request_bucket_or_ap {
        return Err(s3_error!(
            AccessDenied,
            "Cross-bucket copy cannot use a single-bucket S3 Express session token"
        ));
    }

    if let Some(src_target) = super::resolve_directory_target(context, source_bucket).await? {
        // Enforce source AP scope (if addressed via source AP)
        if let Some(ref ap) = src_target.ap_record
            && let Some(ref scope) = ap.scope
        {
            scope
                .check_access("GetObject", Some(source_key))
                .map_err(express_err_to_s3_error)?;
        }
        // If copying within the same backing bucket via a destination AP, also enforce destination AP source prefix/GetObject!
        if let Some(ref dest_ap) = dest_target.ap_record
            && src_target.bucket_name == dest_target.bucket_name
            && let Some(ref scope) = dest_ap.scope
        {
            scope
                .check_access("GetObject", Some(source_key))
                .map_err(express_err_to_s3_error)?;
        }
        // If NOT covered by a verified same-target session token, authorize caller IAM ReadOnly on source!
        if !(has_session && source_bucket == dest_request_bucket_or_ap) {
            let src_rec = ExpressUsecase::get_bucket_settings(context, &src_target.bucket_name)
                .await
                .map_err(express_err_to_s3_error)?;
            authorize_express_iam(
                context,
                envelope,
                Action::S3ExpressAction(S3ExpressAction::CreateSessionAction),
                &src_target.bucket_name,
                Some(&src_rec.arn),
                source_key,
                Some(&src_rec.zone_id),
                src_target.ap_record.as_ref(),
                Some("ReadOnly"),
            )
            .await?;
        }
        return Ok(());
    }

    // Use the same version for authorization and the actual ECStore read.
    if has_session {
        return Err(s3_error!(
            AccessDenied,
            "Cannot copy from a general-purpose bucket using an S3 Express session token"
        ));
    }
    crate::storage_api::server::http::access::authorize_object_request(
        envelope,
        source_bucket,
        source_key,
        source.version_id,
        crate::app::storage_api::access::versioned_read_action(source.version_id),
    )
    .await
}

fn evaluate_copy_source_preconditions(
    src_etag: &str,
    src_mtime: i64,
    if_match: Option<&str>,
    if_none_match: Option<&str>,
    if_modified_since: Option<i64>,
    if_unmodified_since: Option<i64>,
) -> S3Result<()> {
    if let Some(im) = if_match
        && im.trim() != "*"
        && norm_etag(im) != norm_etag(src_etag)
    {
        return Err(s3_error!(PreconditionFailed, "x-amz-copy-source-if-match failed"));
    }
    if let Some(inm) = if_none_match
        && (inm.trim() == "*" || norm_etag(inm) == norm_etag(src_etag))
    {
        return Err(s3_error!(PreconditionFailed, "x-amz-copy-source-if-none-match failed"));
    }
    if if_none_match.is_none()
        && let Some(ims) = if_modified_since
        && src_mtime <= ims
    {
        return Err(s3_error!(PreconditionFailed, "x-amz-copy-source-if-modified-since failed"));
    }
    if if_match.is_none()
        && let Some(ium) = if_unmodified_since
        && src_mtime > ium
    {
        return Err(s3_error!(PreconditionFailed, "x-amz-copy-source-if-unmodified-since failed"));
    }
    Ok(())
}

pub(super) async fn execute_put_object(
    context: Option<&AppContext>,
    envelope: RequestEnvelope,
    target: &DirectoryTarget,
    input: dto::PutObjectInput,
) -> S3Result<Resp<dto::PutObject>> {
    let started = std::time::Instant::now();
    // Reject unsupported general-purpose features on directory buckets
    if input.acl.is_some()
        || input.grant_full_control.is_some()
        || input.grant_read.is_some()
        || input.grant_read_acp.is_some()
        || input.grant_write_acp.is_some()
        || input.object_lock_mode.is_some()
        || input.object_lock_retain_until_date.is_some()
        || input.object_lock_legal_hold_status.is_some()
        || input.sse_customer_algorithm.is_some()
        || input.sse_customer_key.is_some()
        || input.sse_customer_key_md5.is_some()
        || input.website_redirect_location.is_some()
        || envelope.headers().contains_key("x-amz-grant-write")
        || input.tagging.as_deref().is_some_and(|t| !t.trim().is_empty())
    {
        return Err(s3_error!(
            NotImplemented,
            "ACLs, object tagging, object lock, website redirects, and SSE-C are not supported for directory buckets"
        ));
    }
    if let Some(ref sc) = input.storage_class
        && sc.as_str() != STORAGE_CLASS_EXPRESS_ONEZONE
    {
        return Err(s3_error!(
            InvalidStorageClass,
            "Directory buckets only support EXPRESS_ONEZONE storage class"
        ));
    }

    let write_offset_bytes = match input.write_offset_bytes {
        Some(v) if v < 0 => {
            return Err(s3_error!(InvalidArgument, "x-amz-write-offset-bytes must be non-negative"));
        }
        Some(v) => Some(v as u64),
        None => None,
    };

    let requested_sse = input
        .server_side_encryption
        .as_ref()
        .map(|s| DirectorySseAlgorithm::parse_header(s.as_str()))
        .transpose()
        .map_err(express_err_to_s3_error)?;
    let session_enc = resolve_request_session_encryption(context, &envelope, input.bucket.as_str()).await?;
    authorize_express_write_kms(
        context,
        &envelope,
        &target.bucket_name,
        requested_sse,
        input.ssekms_key_id.as_deref(),
        input.bucket_key_enabled,
        session_enc.as_ref(),
    )
    .await?;

    let (body, trailers, _body_lease) = read_express_body(
        input.body,
        Some(input.content_length),
        #[cfg(feature = "e2e-test-hooks")]
        |declared, received| {
            if let Some(offset) = write_offset_bytes
                && offset > 0
                && is_append_reset_key(input.key.as_str())
            {
                crate::app::express_usecase::observe_incomplete_append(
                    &target.bucket_name,
                    input.key.as_str(),
                    offset,
                    declared,
                    received,
                );
            }
        },
    )
    .await?;
    let body_len = body.len() as u64;
    let (checksum_alg, checksum_type, expected_checksum_b64) =
        extract_checksum_request(envelope.headers(), &trailers, input.checksum_algorithm.as_ref().map(|a| a.as_str()), None)?;

    let session = write_session(&envelope, input.bucket.as_str())?;

    let conditions = ObjectConditions {
        if_match: input.if_match,
        if_none_match: input.if_none_match,
        ..Default::default()
    };
    let content_type = input.content_type.unwrap_or_else(|| "application/octet-stream".to_owned());
    let user_metadata: BTreeMap<String, String> = input.metadata.into_iter().collect();

    let res = ExpressUsecase::put_or_append_object(
        context,
        &envelope,
        &target.bucket_name,
        input.key.as_str(),
        write_offset_bytes,
        conditions,
        body,
        content_type,
        user_metadata,
        requested_sse,
        input.ssekms_key_id,
        input.bucket_key_enabled,
        session,
        checksum_alg,
        checksum_type,
        expected_checksum_b64.as_deref(),
    )
    .await
    .map_err(|e| {
        ExpressUsecase::record_bucket_metric(
            &target.bucket_name,
            Some(input.key.as_str()),
            target.ap_record.as_ref().map(|ap| ap.arn.as_str()),
            e.http_status(),
            0,
            0,
            started.elapsed().as_micros() as u64,
        );
        express_err_to_s3_error(e)
    })?;

    match res {
        (
            CommandResult::ObjectCommitted {
                etag,
                logical_size,
                checksum,
                ..
            },
            eff_sse,
            eff_kms,
            eff_bkey,
        ) => {
            ExpressUsecase::record_bucket_metric(
                &target.bucket_name,
                Some(input.key.as_str()),
                target.ap_record.as_ref().map(|ap| ap.arn.as_str()),
                200,
                body_len,
                0,
                started.elapsed().as_micros() as u64,
            );
            let mut extra = HeaderMap::new();
            populate_checksum_headers(&mut extra, checksum.as_ref());
            let output = dto::PutObjectOutput {
                e_tag: dto_values::stored_etag(&etag),
                size: Some(logical_size as i64),
                server_side_encryption: Some(dto::ServerSideEncryption::custom(eff_sse.as_str().to_owned())),
                ssekms_key_id: (eff_sse == DirectorySseAlgorithm::AwsKms).then_some(eff_kms).flatten(),
                bucket_key_enabled: (eff_sse == DirectorySseAlgorithm::AwsKms).then_some(eff_bkey),
                ..Default::default()
            };
            Ok(Resp::new(output).with_extra_headers(extra))
        }
        _ => Err(s3_error!(InternalError, "Unexpected PutObject result")),
    }
}

fn parse_http_byte_range(raw: &str, total_size: u64) -> S3Result<(u64, u64)> {
    let spec = raw
        .trim()
        .strip_prefix("bytes=")
        .ok_or_else(|| s3_error!(InvalidRange, "Only single bytes= ranges are supported"))?;
    let (start_s, end_s) = spec
        .split_once('-')
        .ok_or_else(|| s3_error!(InvalidRange, "Malformed Range header"))?;
    if !start_s.bytes().chain(end_s.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(s3_error!(InvalidRange, "Expected decimal byte offsets"));
    }
    if total_size == 0 {
        return Err(s3_error!(InvalidRange, "Requested range not satisfiable for empty object"));
    }
    if start_s.is_empty() {
        let suffix: u64 = end_s
            .parse()
            .map_err(|_| s3_error!(InvalidRange, "Invalid suffix byte range"))?;
        if suffix == 0 {
            return Err(s3_error!(InvalidRange, "Zero-length suffix range"));
        }
        let start = total_size.saturating_sub(suffix);
        Ok((start, total_size - 1))
    } else {
        let start: u64 = start_s.parse().map_err(|_| s3_error!(InvalidRange, "Invalid range start"))?;
        let end: u64 = if end_s.is_empty() {
            total_size - 1
        } else {
            end_s
                .parse::<u64>()
                .map_err(|_| s3_error!(InvalidRange, "Invalid range end"))?
                .min(total_size - 1)
        };
        if start >= total_size || start > end {
            return Err(s3_error!(InvalidRange, "Requested range not satisfiable"));
        }
        Ok((start, end))
    }
}

fn evaluate_read_preconditions(
    entry: &DirectoryObjectEntry,
    if_match: Option<&str>,
    if_none_match: Option<&str>,
    if_modified_since: Option<i64>,
    if_unmodified_since: Option<i64>,
) -> S3Result<Option<u16>> {
    if let Some(im) = if_match {
        if im.trim() != "*" && norm_etag(im) != norm_etag(&entry.etag) {
            return Err(s3_error!(PreconditionFailed, "If-Match precondition failed"));
        }
    } else if let Some(ium) = if_unmodified_since
        && entry.last_modified_unix > ium
    {
        return Err(s3_error!(PreconditionFailed, "If-Unmodified-Since precondition failed"));
    }
    if let Some(inm) = if_none_match {
        if inm.trim() == "*" || norm_etag(inm) == norm_etag(&entry.etag) {
            return Ok(Some(304));
        }
    } else if let Some(ims) = if_modified_since
        && entry.last_modified_unix <= ims
    {
        return Ok(Some(304));
    }
    Ok(None)
}

/// Select a range and its wire metadata against one immutable generation.
struct ReadSelection {
    range: Option<(u64, u64)>,
    content_length: i64,
    content_range: Option<String>,
    parts_count: Option<i32>,
}

fn select_read(entry: &DirectoryObjectEntry, range: Option<&str>, part_number: Option<i32>) -> S3Result<ReadSelection> {
    select_read_window(entry, range, part_number, 0)
}

fn select_read_window(
    entry: &DirectoryObjectEntry,
    range: Option<&str>,
    part_number: Option<i32>,
    first_part: usize,
) -> S3Result<ReadSelection> {
    let (range, parts_count, length) = match (range, part_number) {
        (Some(_), Some(_)) => return Err(s3_error!(InvalidArgument, "Range and partNumber cannot be combined")),
        (Some(raw), None) => {
            let (start, end) = parse_http_byte_range(raw, entry.logical_size)?;
            (Some((start, end)), None, end - start + 1)
        }
        (None, Some(number)) => {
            let part = usize::try_from(number)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| i.checked_sub(first_part))
                .and_then(|i| entry.segments.get(i))
                .ok_or_else(|| {
                    let mut err = S3Error::with_message(
                        S3ErrorCode::Custom("InvalidPartNumber".into()),
                        "The requested part does not exist".to_owned(),
                    );
                    err.set_status_code(http::StatusCode::RANGE_NOT_SATISFIABLE);
                    err
                })?;
            let start = part.offset_in_object;
            let end = start
                .checked_add(part.plain_len)
                .filter(|end| *end <= entry.logical_size)
                .ok_or_else(|| s3_error!(InternalError, "Invalid part extent"))?;
            let count = i32::try_from(entry.part_count).map_err(|_| s3_error!(InternalError, "Invalid part count"))?;
            ((end > start).then(|| (start, end - 1)), Some(count), part.plain_len)
        }
        (None, None) => (None, None, entry.logical_size),
    };
    Ok(ReadSelection {
        range,
        content_length: i64::try_from(length).map_err(|_| s3_error!(InternalError, "Invalid object size"))?,
        content_range: range.map(|(start, end)| format!("bytes {start}-{end}/{}", entry.logical_size)),
        parts_count,
    })
}

pub(super) async fn execute_get_object(
    context: Option<&AppContext>,
    envelope: RequestEnvelope,
    target: &DirectoryTarget,
    input: dto::GetObjectInput,
) -> S3Result<Resp<dto::GetObject>> {
    let started = std::time::Instant::now();
    if input.version_id.as_deref().is_some_and(|v| v != "null") || input.sse_customer_algorithm.is_some() {
        return Err(s3_error!(NotImplemented, "VersionId and SSE-C are not supported for directory buckets"));
    }
    let (principal, _, _, _) = caller_principal(&envelope);
    let raw_range = input.range.as_ref().map(|r| r.as_str());
    let snapshot =
        ExpressUsecase::read_snapshot_for_get(context, &target.bucket_name, input.key.as_str(), input.part_number, |size| {
            raw_range.and_then(|raw| parse_http_byte_range(raw, size).ok())
        })
        .await
        .map_err(express_err_to_s3_error)?;
    let entry = &snapshot.entry;
    authorize_directory_entry_kms_decrypt(&envelope, entry).await?;

    if let Some(304) = evaluate_read_preconditions(
        entry,
        input.if_match.as_deref(),
        input.if_none_match.as_deref(),
        input.if_modified_since.as_ref().map(|t| t.secs()),
        input.if_unmodified_since.as_ref().map(|t| t.secs()),
    )? {
        let mut hdrs = HeaderMap::new();
        if let Ok(hv) = HeaderValue::from_str(&entry.etag) {
            hdrs.insert(http::header::ETAG, hv);
        }
        return Ok(Resp::with_status(dto::GetObjectOutput::default(), 304).with_extra_headers(hdrs));
    }

    let selection = select_read_window(entry, raw_range, input.part_number, snapshot.first_part)?;
    let body = if selection.content_length == 0 {
        ByteStream::from_bytes(Bytes::new())
    } else {
        snapshot
            .stream(selection.range, &principal)
            .map_err(express_err_to_s3_error)?
    };

    let mut extra = HeaderMap::new();
    if let Ok(hv) = HeaderValue::from_str(&entry.etag) {
        extra.insert(http::header::ETAG, hv);
    }
    populate_object_checksum_headers(&mut extra, entry, input.checksum_mode.as_ref(), &selection)?;
    for (k, v) in &entry.user_metadata {
        if let Ok(hn) = HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes())
            && let Ok(hv) = HeaderValue::from_str(v)
        {
            extra.insert(hn, hv);
        }
    }

    let status = if selection.range.is_some() { 206 } else { 200 };
    ExpressUsecase::record_bucket_metric(
        &target.bucket_name,
        Some(input.key.as_str()),
        target.ap_record.as_ref().map(|ap| ap.arn.as_str()),
        status,
        0,
        selection.content_length.unsigned_abs(),
        started.elapsed().as_micros() as u64,
    );
    let output = dto::GetObjectOutput {
        body: Some(body),
        accept_ranges: Some("bytes".to_owned()),
        last_modified: Some(unix_ts(entry.last_modified_unix)),
        content_length: Some(selection.content_length),
        content_range: selection.content_range,
        parts_count: selection.parts_count,
        content_type: Some(entry.content_type.clone()),
        storage_class: Some(dto::StorageClass::custom(STORAGE_CLASS_EXPRESS_ONEZONE.to_owned())),
        server_side_encryption: Some(dto::ServerSideEncryption::custom(entry.encryption_algorithm.as_str().to_owned())),
        ssekms_key_id: entry.kms_key_id.clone(),
        bucket_key_enabled: (entry.encryption_algorithm == DirectorySseAlgorithm::AwsKms).then_some(entry.bucket_key_enabled),
        ..Default::default()
    };
    Ok(Resp::with_status(output, status).with_extra_headers(extra))
}

pub(super) async fn execute_head_object(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::HeadObjectInput,
) -> S3Result<Resp<dto::HeadObject>> {
    if input.version_id.as_deref().is_some_and(|v| v != "null") || input.sse_customer_algorithm.is_some() {
        return Err(s3_error!(NotImplemented, "VersionId and SSE-C are not supported for directory buckets"));
    }
    let entry = ExpressUsecase::head_object(context, &target.bucket_name, input.key.as_str(), input.part_number.is_some())
        .await
        .map_err(express_err_to_s3_error)?;

    if let Some(304) = evaluate_read_preconditions(
        &entry,
        input.if_match.as_deref(),
        input.if_none_match.as_deref(),
        input.if_modified_since.as_ref().map(|t| t.secs()),
        input.if_unmodified_since.as_ref().map(|t| t.secs()),
    )? {
        let mut hdrs = HeaderMap::new();
        if let Ok(hv) = HeaderValue::from_str(&entry.etag) {
            hdrs.insert(http::header::ETAG, hv);
        }
        return Ok(Resp::with_status(dto::HeadObjectOutput::default(), 304).with_extra_headers(hdrs));
    }

    let mut extra = HeaderMap::new();
    if let Ok(hv) = HeaderValue::from_str(&entry.etag) {
        extra.insert(http::header::ETAG, hv);
    }
    let selection = select_read(&entry, input.range.as_ref().map(|r| r.as_str()), input.part_number)?;
    populate_object_checksum_headers(&mut extra, &entry, input.checksum_mode.as_ref(), &selection)?;
    for (k, v) in &entry.user_metadata {
        if let Ok(hn) = HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes())
            && let Ok(hv) = HeaderValue::from_str(v)
        {
            extra.insert(hn, hv);
        }
    }

    let output = dto::HeadObjectOutput {
        accept_ranges: Some("bytes".to_owned()),
        last_modified: Some(unix_ts(entry.last_modified_unix)),
        content_length: Some(selection.content_length),
        content_range: selection.content_range,
        parts_count: selection.parts_count,
        content_type: Some(entry.content_type),
        storage_class: Some(dto::StorageClass::custom(STORAGE_CLASS_EXPRESS_ONEZONE.to_owned())),
        server_side_encryption: Some(dto::ServerSideEncryption::custom(entry.encryption_algorithm.as_str().to_owned())),
        ssekms_key_id: entry.kms_key_id,
        bucket_key_enabled: (entry.encryption_algorithm == DirectorySseAlgorithm::AwsKms).then_some(entry.bucket_key_enabled),
        ..Default::default()
    };
    let status = if selection.range.is_some() { 206 } else { 200 };
    Ok(Resp::with_status(output, status).with_extra_headers(extra))
}

pub(super) async fn execute_get_object_attributes(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::GetObjectAttributesInput,
) -> S3Result<Resp<dto::GetObjectAttributes>> {
    if input.version_id.as_deref().is_some_and(|v| v != "null") || input.sse_customer_algorithm.is_some() {
        return Err(s3_error!(NotImplemented, "VersionId and SSE-C are not supported for directory buckets"));
    }
    let entry = ExpressUsecase::head_object(
        context,
        &target.bucket_name,
        input.key.as_str(),
        input.object_attributes.iter().any(|attr| attr.as_str() == "ObjectParts"),
    )
    .await
    .map_err(express_err_to_s3_error)?;
    let wants = |attr: &str| input.object_attributes.iter().any(|a| a.as_str() == attr);

    let checksum = if wants("Checksum") {
        entry.checksum.as_ref().map(|cs_state| {
            let mut cs = dto::Checksum::default();
            let val = cs_state.header_value();
            match cs_state.algorithm {
                ExpressChecksumAlgorithm::Crc32 => cs.checksum_crc32 = Some(val),
                ExpressChecksumAlgorithm::Crc32c => cs.checksum_crc32c = Some(val),
                ExpressChecksumAlgorithm::Crc64Nvme => cs.checksum_crc64nvme = Some(val),
                ExpressChecksumAlgorithm::Sha1 => cs.checksum_sha1 = Some(val),
                ExpressChecksumAlgorithm::Sha256 => cs.checksum_sha256 = Some(val),
            }
            cs.checksum_type = Some(dto::ChecksumType::custom(checksum_type_str(cs_state.checksum_type).to_owned()));
            cs
        })
    } else {
        None
    };

    let object_parts = if wants("ObjectParts") {
        let max_parts = input.max_parts.unwrap_or(1000).clamp(1, 1000) as usize;
        let marker = input
            .part_number_marker
            .as_deref()
            .and_then(|m| m.parse::<usize>().ok())
            .unwrap_or(0);
        let parts: Vec<dto::ObjectPart> = entry
            .segments
            .iter()
            .enumerate()
            .filter(|(idx, _)| idx + 1 > marker)
            .take(max_parts)
            .map(|(idx, seg)| {
                let part_raw = entry
                    .checksum
                    .as_ref()
                    .and_then(|cs| cs.part_digests.get(idx).map(|d| (cs.algorithm, d.as_slice())));
                let (c32, c32c, c64, s1, s256) = match part_raw {
                    Some((alg, raw)) => split_part_checksum_b64(Some(alg), Some(raw)),
                    None => (None, None, None, None, None),
                };
                dto::ObjectPart {
                    part_number: (idx + 1) as i32,
                    size: seg.plain_len as i64,
                    checksum_crc32: c32,
                    checksum_crc32c: c32c,
                    checksum_crc64nvme: c64,
                    checksum_sha1: s1,
                    checksum_sha256: s256,
                    ..Default::default()
                }
            })
            .collect();
        let is_truncated = marker + parts.len() < entry.segments.len();
        Some(dto::GetObjectAttributesParts {
            is_truncated,
            max_parts: max_parts as i32,
            part_number_marker: Some(marker.to_string()),
            next_part_number_marker: is_truncated.then(|| (marker + parts.len()).to_string()),
            total_parts_count: entry.segments.len() as i32,
            parts,
        })
    } else {
        None
    };

    Ok(Resp::new(dto::GetObjectAttributesOutput {
        e_tag: wants("ETag").then(|| ETag::from_stored(entry.etag.trim_matches('"').to_owned())),
        last_modified: Some(unix_ts(entry.last_modified_unix)),
        storage_class: wants("StorageClass").then(|| dto::StorageClass::custom(STORAGE_CLASS_EXPRESS_ONEZONE.to_owned())),
        object_size: wants("ObjectSize").then_some(entry.logical_size as i64),
        checksum,
        object_parts,
        ..Default::default()
    }))
}

pub(super) async fn execute_delete_object(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::DeleteObjectInput,
) -> S3Result<Resp<dto::DeleteObject>> {
    if input.version_id.as_deref().is_some_and(|v| v != "null") {
        return Err(s3_error!(NotImplemented, "VersionId is not supported for directory buckets"));
    }
    let if_match_size = match input.if_match_size {
        Some(v) if v < 0 => {
            return Err(s3_error!(InvalidArgument, "x-amz-if-match-size must be non-negative"));
        }
        Some(v) => Some(v as u64),
        None => None,
    };
    let conditions = ObjectConditions {
        if_match: input.if_match,
        if_match_size,
        if_match_last_modified_time_unix: input.if_match_last_modified_time.map(|t| t.secs()),
        ..Default::default()
    };
    ExpressUsecase::delete_object(context, &target.bucket_name, input.key.as_str(), conditions)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::DeleteObjectOutput::default(), 204))
}

pub(super) async fn execute_delete_objects(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    request: Req<dto::DeleteObjects>,
) -> S3Result<Resp<dto::DeleteObjects>> {
    let quiet = request.input().delete.quiet.unwrap_or(false);
    let entries: Vec<dto::ObjectIdentifier> = request
        .resources()
        .resolve_objects(request.read_proof())
        .ok_or_else(|| s3_error!(InternalError, "DeleteObjects resources could not be resolved"))?
        .cloned()
        .collect();

    if entries.is_empty() || entries.len() > 1000 {
        return Err(s3_error!(MalformedXML, "DeleteObjects requires between 1 and 1000 Object elements"));
    }
    for obj in &entries {
        if obj.key.as_str().trim().is_empty() || matches!(obj.key.rejection(), Some(dto::DeleteObjectKeyRejection::Empty)) {
            return Err(s3_error!(
                MalformedXML,
                "DeleteObjects Object Key must contain a non-whitespace character"
            ));
        }
        if obj.version_id.is_some() {
            return Err(s3_error!(NotImplemented, "VersionId is not supported on directory bucket DeleteObjects"));
        }
        if let Some(sz) = obj.size
            && sz < 0
        {
            return Err(s3_error!(MalformedXML, "DeleteObjects Size condition must be non-negative"));
        }
    }

    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    for obj in entries {
        let key_str = obj.key.as_str().to_owned();
        if let Some(rejection) = obj.key.rejection() {
            let (code, msg) = match rejection {
                dto::DeleteObjectKeyRejection::TooLong => ("KeyTooLongError", "Your key is too long"),
                dto::DeleteObjectKeyRejection::Empty => ("UserKeyMustBeSpecified", "Object key must not be empty"),
            };
            errors.push(dto::Error {
                code: Some(code.to_owned()),
                key: dto::DeleteKeyEcho::new(key_str).ok(),
                message: Some(msg.to_owned()),
                version_id: None,
            });
            continue;
        }
        // Enforce AP prefix scope per key
        if let Some(ref ap) = target.ap_record
            && let Some(ref scope) = ap.scope
            && let Err(err) = scope.check_access("DeleteObject", Some(&key_str))
        {
            errors.push(dto::Error {
                code: Some("AccessDenied".to_owned()),
                key: dto::DeleteKeyEcho::new(key_str).ok(),
                message: Some(err.to_string()),
                version_id: None,
            });
            continue;
        }
        // Preserve `<ETag>""</ETag>` (`is_strong_empty()`) as `Some("")` so precondition FAILS
        // rather than collapsing to `None` and unconditionally deleting live objects!
        let if_match = obj.e_tag.as_ref().map(|c| {
            if c.is_strong_empty() {
                String::new()
            } else {
                c.etag().map(|t| t.opaque_tag().to_owned()).unwrap_or_default()
            }
        });
        let conditions = ObjectConditions {
            if_match,
            if_match_size: obj.size.map(|s| s as u64),
            if_match_last_modified_time_unix: obj.last_modified_time.as_ref().map(|t| t.secs()),
            ..Default::default()
        };
        match ExpressUsecase::delete_object(context, &target.bucket_name, &key_str, conditions).await {
            Ok(_) => {
                if !quiet {
                    deleted.push(dto::DeletedObject {
                        delete_marker: None,
                        delete_marker_version_id: None,
                        key: dto_values::stored_object_key(&key_str).ok(),
                        version_id: None,
                    });
                }
            }
            Err(err) => {
                errors.push(dto::Error {
                    code: Some(err.aws_code().to_owned()),
                    key: dto::DeleteKeyEcho::new(key_str).ok(),
                    message: Some(err.to_string()),
                    version_id: None,
                });
            }
        }
    }
    Ok(Resp::new(dto::DeleteObjectsOutput {
        deleted,
        errors,
        request_charged: None,
    }))
}

pub(super) async fn execute_list_objects_v2(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::ListObjectsV2Input,
) -> S3Result<Resp<dto::ListObjectsV2>> {
    let max_keys = input.max_keys.unwrap_or(1000).clamp(0, 1000) as usize;
    let ap_scope = target.ap_record.as_ref().and_then(|ap| ap.scope.as_ref());
    let page = ExpressUsecase::list_objects_v2(
        context,
        &target.bucket_name,
        input.delimiter.as_deref(),
        input.prefix.as_deref(),
        input.start_after.as_deref(),
        input.continuation_token.as_ref().map(|t| t.as_str()),
        max_keys,
        ap_scope,
    )
    .await
    .map_err(express_err_to_s3_error)?;

    let mut contents = Vec::with_capacity(page.contents.len());
    for (key, entry) in page.contents {
        let checksum_algs = entry
            .checksum
            .as_ref()
            .map(|cs| vec![dto::ChecksumAlgorithm::custom(cs.algorithm.as_str().to_owned())])
            .unwrap_or_default();
        contents.push(dto::Object {
            key: dto_values::stored_object_key(&key)?,
            last_modified: unix_ts(entry.last_modified_unix),
            e_tag: Some(dto_values::stored_etag(&entry.etag)),
            checksum_algorithm: checksum_algs,
            checksum_type: entry
                .checksum
                .as_ref()
                .map(|cs| dto::ChecksumType::custom(checksum_type_str(cs.checksum_type).to_owned())),
            size: entry.logical_size as i64,
            storage_class: dto::StorageClass::custom(STORAGE_CLASS_EXPRESS_ONEZONE.to_owned()),
            owner: None,
            restore_status: None,
        });
    }
    let common_prefixes: Vec<dto::CommonPrefix> = page
        .common_prefixes
        .into_iter()
        .map(|p| dto::CommonPrefix { prefix: p })
        .collect();
    let key_count = (contents.len() + common_prefixes.len()) as i32;
    Ok(Resp::new(dto::ListObjectsV2Output {
        is_truncated: page.is_truncated,
        contents,
        name: input.bucket,
        prefix: input.prefix.unwrap_or_default(),
        delimiter: input.delimiter,
        max_keys: max_keys as i32,
        common_prefixes,
        encoding_type: input.encoding_type,
        key_count,
        continuation_token: input.continuation_token,
        next_continuation_token: page.next_continuation_token.map(OpaqueString::from),
        start_after: None,
        request_charged: None,
        rustfs_on_demand_migration_list: None,
    }))
}

pub(super) async fn execute_create_multipart_upload(
    context: Option<&AppContext>,
    envelope: RequestEnvelope,
    target: &DirectoryTarget,
    input: dto::CreateMultipartUploadInput,
) -> S3Result<Resp<dto::CreateMultipartUpload>> {
    if input.acl.is_some()
        || input.grant_full_control.is_some()
        || input.grant_read.is_some()
        || input.grant_read_acp.is_some()
        || input.grant_write_acp.is_some()
        || input.object_lock_mode.is_some()
        || input.object_lock_retain_until_date.is_some()
        || input.object_lock_legal_hold_status.is_some()
        || input.sse_customer_algorithm.is_some()
        || input.sse_customer_key.is_some()
        || input.sse_customer_key_md5.is_some()
        || input.website_redirect_location.is_some()
        || envelope.headers().contains_key("x-amz-grant-write")
        || input.tagging.as_deref().is_some_and(|t| !t.trim().is_empty())
    {
        return Err(s3_error!(
            NotImplemented,
            "ACLs, tagging, object lock, website redirects, and SSE-C are not supported for directory bucket multipart uploads"
        ));
    }
    if let Some(ref sc) = input.storage_class
        && sc.as_str() != STORAGE_CLASS_EXPRESS_ONEZONE
    {
        return Err(s3_error!(
            InvalidStorageClass,
            "Directory buckets only support EXPRESS_ONEZONE storage class"
        ));
    }
    let requested_sse = input
        .server_side_encryption
        .as_ref()
        .map(|s| DirectorySseAlgorithm::parse_header(s.as_str()))
        .transpose()
        .map_err(express_err_to_s3_error)?;
    let session_enc = resolve_request_session_encryption(context, &envelope, input.bucket.as_str()).await?;
    authorize_express_write_kms(
        context,
        &envelope,
        &target.bucket_name,
        requested_sse,
        input.ssekms_key_id.as_deref(),
        input.bucket_key_enabled,
        session_enc.as_ref(),
    )
    .await?;
    let (checksum_alg, checksum_type, _) = extract_checksum_request(
        envelope.headers(),
        &HeaderMap::new(),
        input.checksum_algorithm.as_ref().map(|a| a.as_str()),
        input.checksum_type.as_ref().map(|t| t.as_str()),
    )?;
    if let Some(alg) = checksum_alg
        && !alg.supports_full_object_combine()
        && checksum_type == Some(ExpressChecksumType::FullObject)
    {
        return Err(s3_error!(
            InvalidRequest,
            "SHA1 and SHA256 checksums only support COMPOSITE checksum type for multipart uploads"
        ));
    }
    let content_type = input.content_type.unwrap_or_else(|| "application/octet-stream".to_owned());
    let user_metadata: BTreeMap<String, String> = input.metadata.into_iter().collect();
    let (upload_id, eff_sse, eff_kms, eff_bkey) = ExpressUsecase::create_multipart_upload(
        context,
        &envelope,
        &target.bucket_name,
        input.key.as_str(),
        content_type,
        user_metadata,
        requested_sse,
        input.ssekms_key_id.clone(),
        input.bucket_key_enabled,
        session_enc.as_ref(),
        checksum_alg,
        checksum_type,
    )
    .await
    .map_err(express_err_to_s3_error)?;

    Ok(Resp::new(dto::CreateMultipartUploadOutput {
        bucket: input.bucket,
        key: input.key,
        upload_id,
        server_side_encryption: Some(dto::ServerSideEncryption::custom(eff_sse.as_str().to_owned())),
        ssekms_key_id: (eff_sse == DirectorySseAlgorithm::AwsKms).then_some(eff_kms).flatten(),
        bucket_key_enabled: (eff_sse == DirectorySseAlgorithm::AwsKms).then_some(eff_bkey),
        checksum_algorithm: checksum_alg.map(|a| dto::ChecksumAlgorithm::custom(a.as_str().to_owned())),
        checksum_type: checksum_type.map(|t| dto::ChecksumType::custom(checksum_type_str(t).to_owned())),
        ..Default::default()
    }))
}

struct ExpressRecordedUpload {
    bucket: String,
    key: String,
}

impl RecordedUpload for ExpressRecordedUpload {
    fn bucket(&self) -> &str {
        &self.bucket
    }

    fn key(&self) -> &str {
        &self.key
    }
}

struct ResolvedUploadMeta {
    upload_id: String,
    checksum_algorithm: Option<ExpressChecksumAlgorithm>,
    checksum_type: Option<ExpressChecksumType>,
    encryption_algorithm: DirectorySseAlgorithm,
    kms_key_id: Option<String>,
}

async fn resolve_express_upload_meta(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    request_bucket: &BucketName,
    key: &ObjectKey,
    claim: &UploadIdClaim,
) -> S3Result<ResolvedUploadMeta> {
    ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| {
        let upload_id = resolve_upload_id_in_snapshot(&b.uploads, request_bucket, key, claim)?;
        let (checksum_algorithm, checksum_type, encryption_algorithm, kms_key_id) = b
            .uploads
            .get(&upload_id)
            .map(|u| (u.checksum_algorithm, u.checksum_type, u.encryption_algorithm, u.kms_key_id.clone()))
            .unwrap_or((None, None, DirectorySseAlgorithm::Aes256, None));
        Ok(ResolvedUploadMeta {
            upload_id,
            checksum_algorithm,
            checksum_type,
            encryption_algorithm,
            kms_key_id,
        })
    })
    .await
    .map_err(express_err_to_s3_error)?
}

async fn resolve_express_upload_id(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    request_bucket: &BucketName,
    key: &ObjectKey,
    claim: &UploadIdClaim,
) -> S3Result<String> {
    Ok(resolve_express_upload_meta(context, target, request_bucket, key, claim)
        .await?
        .upload_id)
}

fn resolve_upload_id_in_snapshot(
    uploads: &BTreeMap<String, MultipartUploadRecord>,
    request_bucket: &BucketName,
    key: &ObjectKey,
    claim: &UploadIdClaim,
) -> S3Result<String> {
    let (resolved, _) = resolve_upload(claim, request_bucket, key, |id| {
        uploads.get(id).map(|u| ExpressRecordedUpload {
            bucket: request_bucket.as_str().to_owned(),
            key: u.key.clone(),
        })
    })
    .map_err(|_| s3_error!(NoSuchUpload, "The specified multipart upload does not exist"))?;
    Ok(resolved.id().to_owned())
}

pub(super) async fn execute_upload_part(
    context: Option<&AppContext>,
    envelope: RequestEnvelope,
    target: &DirectoryTarget,
    input: dto::UploadPartInput,
) -> S3Result<Resp<dto::UploadPart>> {
    if input.sse_customer_algorithm.is_some() {
        return Err(s3_error!(NotImplemented, "SSE-C is not supported for directory buckets"));
    }
    let part_num = u32::try_from(input.part_number)
        .ok()
        .filter(|&n| (1..=10_000).contains(&n))
        .ok_or_else(|| s3_error!(InvalidArgument, "Part number must be between 1 and 10000"))?;
    // Resolve upload existence and enforce KMS GenerateDataKey BEFORE buffering up to 5 GiB of part payload.
    let upload_meta = resolve_express_upload_meta(context, target, &input.bucket, &input.key, &input.upload_id).await?;
    authorize_express_upload_kms(&envelope, upload_meta.encryption_algorithm, upload_meta.kms_key_id.as_deref()).await?;
    let upload_id = upload_meta.upload_id;
    let (body, trailers, _body_lease) = read_express_body(
        input.body,
        Some(input.content_length),
        #[cfg(feature = "e2e-test-hooks")]
        |_, _| {},
    )
    .await?;
    let (algorithm, _, expected_cs) =
        extract_checksum_request(envelope.headers(), &trailers, input.checksum_algorithm.as_ref().map(|a| a.as_str()), None)?;
    let expected = match (algorithm, expected_cs.as_deref()) {
        (Some(algorithm), Some(value)) => Some(ExpressPartChecksum { algorithm, value }),
        (None, None) if input.checksum_spec.is_none() => None,
        _ => return Err(s3_error!(InvalidRequest, "UploadPart requires a supported checksum header or trailer")),
    };
    let (etag, cs_alg, cs_raw) =
        ExpressUsecase::upload_part(context, &envelope, &target.bucket_name, &upload_id, part_num, body, expected)
            .await
            .map_err(express_err_to_s3_error)?;
    let (c32, c32c, c64, s1, s256) = split_part_checksum_b64(cs_alg, cs_raw.as_deref());
    let checksum_spec = c32
        .as_deref()
        .and_then(|v| rustfs_gateway_types::ChecksumSpec::parse_header("x-amz-checksum-crc32", v).ok())
        .or_else(|| {
            c32c.as_deref()
                .and_then(|v| rustfs_gateway_types::ChecksumSpec::parse_header("x-amz-checksum-crc32c", v).ok())
        })
        .or_else(|| {
            c64.as_deref()
                .and_then(|v| rustfs_gateway_types::ChecksumSpec::parse_header("x-amz-checksum-crc64nvme", v).ok())
        })
        .or_else(|| {
            s1.as_deref()
                .and_then(|v| rustfs_gateway_types::ChecksumSpec::parse_header("x-amz-checksum-sha1", v).ok())
        })
        .or_else(|| {
            s256.as_deref()
                .and_then(|v| rustfs_gateway_types::ChecksumSpec::parse_header("x-amz-checksum-sha256", v).ok())
        });

    Ok(Resp::new(dto::UploadPartOutput {
        e_tag: dto_values::stored_etag(&etag),
        checksum_spec,
        ..Default::default()
    }))
}

pub(super) async fn execute_complete_multipart_upload(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::CompleteMultipartUploadInput,
) -> S3Result<Resp<dto::CompleteMultipartUpload>> {
    let mp = input.multipart_upload;
    let mut requested_parts: Vec<(u32, String)> = Vec::with_capacity(mp.parts.len());
    let mut requested_part_checksums: BTreeMap<u32, (ExpressChecksumAlgorithm, String)> = BTreeMap::new();
    for p in mp.parts {
        let num = u32::try_from(p.part_number).map_err(|_| s3_error!(InvalidPart, "Invalid part number"))?;
        let etag = p.e_tag.map(|e| e.opaque_tag().to_owned()).unwrap_or_default();
        let supplied = [
            p.checksum_crc32.map(|v| (ExpressChecksumAlgorithm::Crc32, v)),
            p.checksum_crc32c.map(|v| (ExpressChecksumAlgorithm::Crc32c, v)),
            p.checksum_crc64nvme.map(|v| (ExpressChecksumAlgorithm::Crc64Nvme, v)),
            p.checksum_sha1.map(|v| (ExpressChecksumAlgorithm::Sha1, v)),
            p.checksum_sha256.map(|v| (ExpressChecksumAlgorithm::Sha256, v)),
        ];
        let mut chosen = None;
        for item in supplied.into_iter().flatten() {
            if chosen.is_some() {
                return Err(s3_error!(
                    InvalidRequest,
                    "Multiple checksums cannot be specified for part {num} in CompleteMultipartUpload"
                ));
            }
            chosen = Some(item);
        }
        if let Some((alg, val)) = chosen {
            requested_part_checksums.insert(num, (alg, val));
        }
        requested_parts.push((num, etag));
    }

    let expected_checksum = input
        .checksum_spec
        .as_ref()
        .map(|spec| {
            ExpressChecksumAlgorithm::parse_header(spec.algorithm().wire_name())
                .map(|algorithm| (algorithm, spec.render_base64().to_owned()))
                .map_err(express_err_to_s3_error)
        })
        .transpose()?;
    let expected_checksum_type = input
        .checksum_type
        .as_ref()
        .map(|ty| parse_checksum_type(ty.as_str()))
        .transpose()?;
    let expected_size = match input.mpu_object_size {
        Some(v) if v < 0 => return Err(s3_error!(InvalidArgument, "x-amz-mp-object-size must be non-negative")),
        Some(v) => Some(v as u64),
        None => None,
    };
    let conditions = ObjectConditions {
        if_match: input.if_match,
        if_none_match: input.if_none_match,
        ..Default::default()
    };

    let ResolvedUploadMeta {
        upload_id,
        checksum_algorithm: upload_alg,
        checksum_type: upload_ty,
        ..
    } = resolve_express_upload_meta(context, target, &input.bucket, &input.key, &input.upload_id).await?;
    if let Some(alg) = upload_alg {
        let default_ty = if alg.supports_full_object_combine() {
            ExpressChecksumType::FullObject
        } else {
            ExpressChecksumType::Composite
        };
        if upload_ty.unwrap_or(default_ty) == ExpressChecksumType::Composite {
            for &(num, _) in &requested_parts {
                let carries = requested_part_checksums
                    .get(&num)
                    .is_some_and(|(req_alg, val)| *req_alg == alg && !val.trim().is_empty());
                if !carries {
                    return Err(s3_error!(
                        InvalidRequest,
                        "The upload was created using a {} checksum. The complete request must include the checksum for each part. It was missing for part {} in the request.",
                        alg.as_str().to_ascii_lowercase(),
                        num
                    ));
                }
            }
        }
    }
    let res = ExpressUsecase::complete_multipart_upload(
        context,
        &target.bucket_name,
        &upload_id,
        requested_parts,
        requested_part_checksums,
        expected_checksum,
        expected_checksum_type,
        expected_size,
        conditions,
    )
    .await
    .map_err(express_err_to_s3_error)?;

    match res {
        CommandResult::ObjectCommitted { etag, checksum, .. } => {
            let mut out = dto::CompleteMultipartUploadOutput {
                location: Some(format!("/{}/{}", input.bucket.as_str(), input.key.as_str())),
                bucket: Some(input.bucket),
                key: Some(input.key),
                e_tag: Some(dto_values::stored_etag(&etag)),
                checksum_type: checksum
                    .as_ref()
                    .map(|cs| dto::ChecksumType::custom(checksum_type_str(cs.checksum_type).to_owned())),
                ..Default::default()
            };
            if let Some(cs) = checksum {
                let val = cs.header_value();
                match cs.algorithm {
                    ExpressChecksumAlgorithm::Crc32 => out.checksum_crc32 = Some(val),
                    ExpressChecksumAlgorithm::Crc32c => out.checksum_crc32c = Some(val),
                    ExpressChecksumAlgorithm::Crc64Nvme => out.checksum_crc64nvme = Some(val),
                    ExpressChecksumAlgorithm::Sha1 => out.checksum_sha1 = Some(val),
                    ExpressChecksumAlgorithm::Sha256 => out.checksum_sha256 = Some(val),
                }
            }
            Ok(Resp::new(out))
        }
        _ => Err(s3_error!(InternalError, "Unexpected CompleteMultipartUpload result")),
    }
}

pub(super) async fn execute_abort_multipart_upload(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::AbortMultipartUploadInput,
) -> S3Result<Resp<dto::AbortMultipartUpload>> {
    let initiated = input.if_match_initiated_time.map(|t| t.secs());
    let upload_id = match resolve_express_upload_id(context, target, &input.bucket, &input.key, &input.upload_id).await {
        Ok(id) => id,
        Err(err) if initiated.is_some() && err.code() == &S3ErrorCode::NoSuchUpload => {
            return Ok(Resp::with_status(dto::AbortMultipartUploadOutput::default(), 204));
        }
        Err(err) => return Err(err),
    };
    ExpressUsecase::abort_multipart_upload(context, &target.bucket_name, &upload_id, initiated)
        .await
        .map_err(express_err_to_s3_error)?;
    Ok(Resp::with_status(dto::AbortMultipartUploadOutput::default(), 204))
}

pub(super) async fn execute_list_multipart_uploads(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::ListMultipartUploadsInput,
) -> S3Result<Resp<dto::ListMultipartUploads>> {
    let prefix = input.prefix.as_deref().unwrap_or("");
    let ap_scope = target.ap_record.as_ref().and_then(|ap| ap.scope.as_ref());
    if let Some(scope) = ap_scope
        && !scope.allows_list_prefix(prefix)
    {
        return Err(s3_error!(
            AccessDenied,
            "ListMultipartUploads prefix '{}' is outside access point scope prefixes",
            prefix
        ));
    }
    let delim = input.delimiter.as_deref().filter(|d| !d.is_empty());
    if delim.is_some_and(|d| d != "/") || (!prefix.is_empty() && !prefix.ends_with('/')) {
        return Err(s3_error!(
            InvalidArgument,
            "Directory upload listings require '/' as delimiter and prefixes ending in '/'"
        ));
    }
    if input.upload_id_marker.is_some() {
        return Err(s3_error!(InvalidArgument, "Directory upload listings use only key-marker"));
    }
    let max_uploads = crate::app::multipart_usecase::directory_upload_page_size(input.max_uploads)?;
    let (bucket_instance_id, uploads) = ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| {
        (b.bucket_instance_id, b.uploads.values().cloned().collect::<Vec<_>>())
    })
    .await
    .map_err(express_err_to_s3_error)?;

    // The public marker is opaque. The signed position includes the upload ID so
    // two uploads of the same key remain independently pageable.
    let engine = get_or_init_express_engine(context).await.map_err(express_err_to_s3_error)?;
    let scope = format!("mpu/v1:{bucket_instance_id}:{}:{}:{prefix}", input.bucket.as_str(), delim.unwrap_or(""));
    let cursor = input
        .key_marker
        .as_deref()
        .map(|token| engine.decode_directory_buckets_cursor(&scope, token))
        .transpose()
        .map_err(express_err_to_s3_error)?;
    let after = cursor
        .as_deref()
        .map(|value| {
            value
                .split_once('\0')
                .ok_or_else(|| s3_error!(InvalidArgument, "Invalid directory upload marker"))
        })
        .transpose()?;
    let mut page = BTreeMap::new();
    let mut is_truncated = false;
    for u in &uploads {
        // A zero limit returns a complete empty page after cursor validation.
        if max_uploads == 0 {
            break;
        }
        if !u.key.starts_with(prefix) {
            continue;
        }
        if let Some(scope) = ap_scope
            && !scope.matches_key(&u.key)
        {
            continue;
        }
        let (position, item) = if let Some(d) = delim
            && let Some(pos) = u.key[prefix.len()..].find(d)
        {
            ((&u.key[..prefix.len() + pos + d.len()], ""), None)
        } else {
            ((u.key.as_str(), u.upload_id.as_str()), Some(u))
        };
        if after.is_some_and(|marker| position <= marker) {
            continue;
        }
        page.insert(position, item);
        if page.len() > max_uploads {
            page.pop_last();
            is_truncated = true;
        }
    }
    let next_key_marker = page
        .last_key_value()
        .filter(|_| is_truncated)
        .map(|((key, id), _)| engine.encode_directory_buckets_cursor(&scope, &format!("{key}\0{id}")));
    let mut out_uploads = Vec::with_capacity(page.len());
    let mut common_prefixes = Vec::new();
    for ((key, _), item) in page {
        let Some(u) = item else {
            common_prefixes.push(dto::CommonPrefix { prefix: key.to_owned() });
            continue;
        };
        out_uploads.push(dto::MultipartUpload {
            upload_id: Some(u.upload_id.clone()),
            key: Some(dto_values::stored_object_key(&u.key)?),
            initiated: Some(unix_ts(u.initiated_at_unix)),
            storage_class: Some(dto::StorageClass::custom(STORAGE_CLASS_EXPRESS_ONEZONE.to_owned())),
            owner: None,
            initiator: None,
            checksum_algorithm: u
                .checksum_algorithm
                .map(|a| dto::ChecksumAlgorithm::custom(a.as_str().to_owned())),
            checksum_type: u
                .checksum_type
                .map(|t| dto::ChecksumType::custom(checksum_type_str(t).to_owned())),
            version_id: None,
        });
    }
    Ok(Resp::new(dto::ListMultipartUploadsOutput {
        bucket: input.bucket,
        key_marker: input.key_marker,
        upload_id_marker: None,
        next_key_marker,
        prefix: Some(prefix.to_owned()),
        delimiter: input.delimiter,
        next_upload_id_marker: None,
        max_uploads: max_uploads as i32,
        is_truncated,
        uploads: out_uploads,
        common_prefixes,
        encoding_type: input.encoding_type,
        request_charged: None,
    }))
}

pub(super) async fn execute_list_parts(
    context: Option<&AppContext>,
    target: &DirectoryTarget,
    input: dto::ListPartsInput,
) -> S3Result<Resp<dto::ListParts>> {
    let output =
        ExpressUsecase::select_active_bucket(context, &target.bucket_name, |b| list_parts_from_snapshot(&b.uploads, input))
            .await
            .map_err(express_err_to_s3_error)??;
    Ok(Resp::new(output))
}

fn list_parts_from_snapshot(
    uploads: &BTreeMap<String, MultipartUploadRecord>,
    input: dto::ListPartsInput,
) -> S3Result<dto::ListPartsOutput> {
    let upload_id = resolve_upload_id_in_snapshot(uploads, &input.bucket, &input.key, &input.upload_id)?;
    let upload = uploads
        .get(&upload_id)
        .ok_or_else(|| s3_error!(NoSuchUpload, "Multipart upload '{}' not found", upload_id))?;
    let marker = input
        .part_number_marker
        .as_deref()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);
    let max_parts = input.max_parts.unwrap_or(1000).clamp(1, 1000) as usize;

    let mut filtered: Vec<_> = upload.parts.values().filter(|p| p.part_number > marker).collect();
    let is_truncated = filtered.len() > max_parts;
    filtered.truncate(max_parts);
    let next_marker = is_truncated
        .then(|| filtered.last().map(|p| p.part_number.to_string()))
        .flatten();

    let parts: Vec<dto::Part> = filtered
        .into_iter()
        .map(|p| {
            let (c32, c32c, c64, s1, s256) = split_part_checksum_b64(upload.checksum_algorithm, p.checksum_raw.as_deref());
            dto::Part {
                e_tag: dto_values::stored_etag(&p.etag),
                last_modified: Some(unix_ts(p.last_modified_unix)),
                part_number: p.part_number as i32,
                size: p.size as i64,
                checksum_crc32: c32,
                checksum_crc32c: c32c,
                checksum_crc64nvme: c64,
                checksum_sha1: s1,
                checksum_sha256: s256,
                checksum_sha512: None,
                checksum_md5: None,
                checksum_xxhash3: None,
                checksum_xxhash64: None,
                checksum_xxhash128: None,
            }
        })
        .collect();

    Ok(dto::ListPartsOutput {
        bucket: input.bucket,
        key: input.key,
        upload_id,
        part_number_marker: Some(marker.to_string()),
        next_part_number_marker: next_marker,
        max_parts: max_parts as i32,
        is_truncated,
        parts,
        initiator: None,
        owner: None,
        storage_class: Some(dto::StorageClass::custom(STORAGE_CLASS_EXPRESS_ONEZONE.to_owned())),
        checksum_algorithm: upload
            .checksum_algorithm
            .map(|a| dto::ChecksumAlgorithm::custom(a.as_str().to_owned())),
        checksum_type: upload
            .checksum_type
            .map(|t| dto::ChecksumType::custom(checksum_type_str(t).to_owned())),
        ..Default::default()
    })
}

pub(super) async fn execute_copy_object(
    context: Option<&AppContext>,
    mut envelope: RequestEnvelope,
    dest_target: &DirectoryTarget,
    source: CopySourceObject<'_>,
    input: dto::CopyObjectInput,
) -> S3Result<Resp<dto::CopyObject>> {
    if input.acl.is_some()
        || input.grant_full_control.is_some()
        || input.grant_read.is_some()
        || input.grant_read_acp.is_some()
        || input.grant_write_acp.is_some()
        || input.object_lock_mode.is_some()
        || input.object_lock_retain_until_date.is_some()
        || input.object_lock_legal_hold_status.is_some()
        || input.sse_customer_algorithm.is_some()
        || input.sse_customer_key.is_some()
        || input.sse_customer_key_md5.is_some()
        || input.website_redirect_location.is_some()
        || input.tagging.as_deref().is_some_and(|t| !t.trim().is_empty())
    {
        return Err(s3_error!(
            NotImplemented,
            "ACLs, object tagging, object lock, website redirects, and SSE-C are not supported for directory bucket CopyObject"
        ));
    }
    if let Some(ref sc) = input.storage_class
        && sc.as_str() != STORAGE_CLASS_EXPRESS_ONEZONE
    {
        return Err(s3_error!(
            InvalidStorageClass,
            "Directory buckets only support EXPRESS_ONEZONE storage class"
        ));
    }

    // Explicitly authorize copy source (blocks cross-tenant read exfiltration, AP prefix escape, & cross-bucket session escape!)
    authorize_copy_source_for_directory_dest(context, &mut envelope, dest_target, input.bucket.as_str(), source).await?;

    let (principal, _, _, _) = caller_principal(&envelope);
    let payload = read_authorized_copy_source_bytes(context, &envelope, source, None, &principal).await?;
    let copy_source_version_id = payload.source_version_id.or_else(|| source.version_id.map(str::to_owned));

    evaluate_copy_source_preconditions(
        &payload.etag,
        payload.last_modified_unix,
        input.copy_source_if_match.as_deref(),
        input.copy_source_if_none_match.as_deref(),
        input.copy_source_if_modified_since.as_ref().map(|t| t.secs()),
        input.copy_source_if_unmodified_since.as_ref().map(|t| t.secs()),
    )?;

    let replace_meta = input
        .metadata_directive
        .as_ref()
        .is_some_and(|d| d.as_str().eq_ignore_ascii_case("REPLACE"));
    let user_metadata = if replace_meta {
        input.metadata.into_iter().collect()
    } else {
        payload.user_metadata
    };
    let content_type = if replace_meta {
        input.content_type.unwrap_or_else(|| "application/octet-stream".to_owned())
    } else {
        payload.content_type
    };
    let requested_sse = input
        .server_side_encryption
        .as_ref()
        .map(|s| DirectorySseAlgorithm::parse_header(s.as_str()))
        .transpose()
        .map_err(express_err_to_s3_error)?;
    let session_enc = resolve_request_session_encryption(context, &envelope, input.bucket.as_str()).await?;
    authorize_express_write_kms(
        context,
        &envelope,
        &dest_target.bucket_name,
        requested_sse,
        input.ssekms_key_id.as_deref(),
        input.bucket_key_enabled,
        session_enc.as_ref(),
    )
    .await?;
    let checksum_alg = input
        .checksum_algorithm
        .as_ref()
        .map(|a| ExpressChecksumAlgorithm::parse_header(a.as_str()))
        .transpose()
        .map_err(express_err_to_s3_error)?
        .or(payload.checksum_algorithm);
    let session = write_session(&envelope, input.bucket.as_str())?;

    let conditions = ObjectConditions {
        if_match: input.if_match,
        if_none_match: input.if_none_match,
        ..Default::default()
    };

    let res = ExpressUsecase::put_or_append_object(
        context,
        &envelope,
        &dest_target.bucket_name,
        input.key.as_str(),
        None,
        conditions,
        payload.bytes,
        content_type,
        user_metadata,
        requested_sse,
        input.ssekms_key_id,
        input.bucket_key_enabled,
        session,
        checksum_alg,
        None,
        None,
    )
    .await
    .map_err(express_err_to_s3_error)?;

    match res {
        (CommandResult::ObjectCommitted { etag, checksum, .. }, eff_sse, eff_kms, eff_bkey) => {
            let mut result = dto::CopyObjectOutput {
                e_tag: Some(dto_values::stored_etag(&etag)),
                copy_source_version_id,
                last_modified: Some(unix_ts(now_unix_secs())),
                server_side_encryption: Some(dto::ServerSideEncryption::custom(eff_sse.as_str().to_owned())),
                ssekms_key_id: (eff_sse == DirectorySseAlgorithm::AwsKms).then_some(eff_kms).flatten(),
                bucket_key_enabled: (eff_sse == DirectorySseAlgorithm::AwsKms).then_some(eff_bkey),
                ..Default::default()
            };
            if let Some(checksum) = checksum {
                result.checksum_type = Some(checksum_type_str(checksum.checksum_type).to_owned());
                let value = checksum.header_value();
                match checksum.algorithm {
                    ExpressChecksumAlgorithm::Crc32 => result.checksum_crc32 = Some(value),
                    ExpressChecksumAlgorithm::Crc32c => result.checksum_crc32c = Some(value),
                    ExpressChecksumAlgorithm::Crc64Nvme => result.checksum_crc64nvme = Some(value),
                    ExpressChecksumAlgorithm::Sha1 => result.checksum_sha1 = Some(value),
                    ExpressChecksumAlgorithm::Sha256 => result.checksum_sha256 = Some(value),
                }
            }
            Ok(Resp::new(result))
        }
        _ => Err(s3_error!(InternalError, "Unexpected CopyObject result")),
    }
}

struct ComputedDirectoryToGeneralChecksum {
    header_name: &'static str,
    algorithm_name: String,
    encoded: String,
    checksum_type_header: Option<&'static str>,
    checksum_crc32: Option<String>,
    checksum_crc32c: Option<String>,
    checksum_sha1: Option<String>,
    checksum_sha256: Option<String>,
    checksum_crc64nvme: Option<String>,
}

fn compute_directory_to_general_checksum(
    checksum_type: rustfs_rio::ChecksumType,
    bytes: &[u8],
) -> S3Result<ComputedDirectoryToGeneralChecksum> {
    let header_name = checksum_type
        .key()
        .ok_or_else(|| s3_error!(InvalidArgument, "Unsupported checksum algorithm"))?;
    let computed = rustfs_rio::Checksum::new_from_data(checksum_type, bytes)
        .ok_or_else(|| s3_error!(InternalError, "Failed to compute checksum for copied object"))?;
    let encoded = computed.encoded;
    let mut out = ComputedDirectoryToGeneralChecksum {
        header_name,
        algorithm_name: checksum_type.to_string(),
        encoded: encoded.clone(),
        checksum_type_header: checksum_type
            .is(rustfs_rio::ChecksumType::FULL_OBJECT)
            .then_some("FULL_OBJECT"),
        checksum_crc32: None,
        checksum_crc32c: None,
        checksum_sha1: None,
        checksum_sha256: None,
        checksum_crc64nvme: None,
    };
    match checksum_type.base() {
        rustfs_rio::ChecksumType::CRC32 => out.checksum_crc32 = Some(encoded),
        rustfs_rio::ChecksumType::CRC32C => out.checksum_crc32c = Some(encoded),
        rustfs_rio::ChecksumType::SHA1 => out.checksum_sha1 = Some(encoded),
        rustfs_rio::ChecksumType::SHA256 => out.checksum_sha256 = Some(encoded),
        rustfs_rio::ChecksumType::CRC64_NVME => out.checksum_crc64nvme = Some(encoded),
        _ => {}
    }
    Ok(out)
}

fn insert_computed_checksum_headers(headers: &mut HeaderMap, computed: &ComputedDirectoryToGeneralChecksum) -> S3Result<()> {
    headers.insert(
        HeaderName::from_static(computed.header_name),
        HeaderValue::from_str(&computed.encoded).map_err(|_| s3_error!(InternalError, "Invalid computed checksum value"))?,
    );
    headers.insert(
        HeaderName::from_static("x-amz-checksum-algorithm"),
        HeaderValue::from_str(&computed.algorithm_name)
            .map_err(|_| s3_error!(InternalError, "Invalid computed checksum algorithm"))?,
    );
    if let Some(checksum_type_header) = computed.checksum_type_header {
        headers.insert(
            HeaderName::from_static("x-amz-checksum-type"),
            HeaderValue::from_static(checksum_type_header),
        );
    }
    Ok(())
}

fn take_header_string(headers: &mut HeaderMap, name: &str) -> Option<String> {
    headers.remove(name).and_then(|v| v.to_str().ok().map(str::to_owned))
}

fn normalize_directory_to_general_body_headers(headers: &mut HeaderMap, byte_len: usize) -> S3Result<()> {
    for name in [
        "x-amz-decoded-content-length",
        "content-md5",
        "x-amz-content-sha256",
        "x-amz-trailer",
        "x-amz-copy-source",
        "x-amz-copy-source-range",
        "x-amz-copy-source-if-match",
        "x-amz-copy-source-if-none-match",
        "x-amz-copy-source-if-modified-since",
        "x-amz-copy-source-if-unmodified-since",
        "x-amz-sdk-checksum-algorithm",
        "x-amz-rdma-token",
    ] {
        headers.remove(name);
    }
    let strip_keys: Vec<HeaderName> = headers
        .keys()
        .filter(|name| {
            let key = name.as_str();
            key.starts_with("x-amz-checksum-") || rustfs_utils::http::is_snowball_transport_key(key)
        })
        .cloned()
        .collect();
    for key in strip_keys {
        headers.remove(key);
    }
    headers.insert(
        http::header::CONTENT_LENGTH,
        HeaderValue::from_str(&byte_len.to_string()).map_err(|_| s3_error!(InvalidArgument, "Invalid copied content length"))?,
    );
    Ok(())
}

pub(super) async fn execute_copy_from_directory_to_general(
    context: Option<Arc<AppContext>>,
    mut envelope: RequestEnvelope,
    source_target: &DirectoryTarget,
    source_key: &str,
    input: dto::CopyObjectInput,
    retain_until_offset: Option<i32>,
) -> S3Result<Resp<dto::CopyObject>> {
    use crate::app::object::{DefaultObjectUsecase, PutObjectWriteInput};

    let requested_checksum_type = input
        .checksum_algorithm
        .as_ref()
        .map(|alg| rustfs_rio::ChecksumType::from_string(alg.as_str()));
    if requested_checksum_type.is_some_and(|ct| !ct.is_set()) {
        return Err(s3_error!(InvalidArgument, "Unsupported checksum algorithm"));
    }

    let (principal, _, _, _) = caller_principal(&envelope);
    let snapshot = ExpressUsecase::read_snapshot(context.as_deref(), &source_target.bucket_name, source_key)
        .await
        .map_err(express_err_to_s3_error)?;
    authorize_directory_entry_kms_decrypt(&envelope, &snapshot.entry).await?;
    evaluate_copy_source_preconditions(
        &snapshot.entry.etag,
        snapshot.entry.last_modified_unix,
        input.copy_source_if_match.as_deref(),
        input.copy_source_if_none_match.as_deref(),
        input.copy_source_if_modified_since.as_ref().map(|t| t.secs()),
        input.copy_source_if_unmodified_since.as_ref().map(|t| t.secs()),
    )?;
    let bytes = snapshot.collect(None, &principal).await.map_err(express_err_to_s3_error)?;
    let entry = snapshot.entry;
    let byte_len = bytes.len();
    let content_length = i64::try_from(byte_len).map_err(|_| s3_error!(EntityTooLarge))?;
    let computed_checksum = requested_checksum_type
        .map(|ct| compute_directory_to_general_checksum(ct, &bytes))
        .transpose()?;
    let mut checksum_headers = HeaderMap::new();
    if let Some(ref computed) = computed_checksum {
        insert_computed_checksum_headers(&mut checksum_headers, computed)?;
    }

    let replace_metadata = input
        .metadata_directive
        .as_ref()
        .is_some_and(|d| d.as_str().eq_ignore_ascii_case("REPLACE"));
    let replace_tagging = input
        .tagging_directive
        .as_ref()
        .is_some_and(|d| d.as_str().eq_ignore_ascii_case("REPLACE"));
    let retain_until =
        super::object_write::retain_until_with_offset(input.object_lock_retain_until_date.as_ref(), retain_until_offset)?;

    envelope.mutate_headers(|headers| {
        normalize_directory_to_general_body_headers(headers, byte_len)?;
        if !replace_tagging {
            headers.remove("x-amz-tagging");
        }
        Ok::<(), S3Error>(())
    })?;

    let (
        content_type,
        metadata,
        metadata_headers,
        cache_control,
        content_disposition,
        content_encoding,
        content_language,
        expires,
    ) = if replace_metadata {
        (
            input.content_type,
            Some(input.metadata.into_iter().collect()),
            None,
            input.cache_control,
            input.content_disposition,
            input.content_encoding,
            input.content_language,
            input.expires.map(|v| v.as_str().to_owned()),
        )
    } else {
        let mut copied_headers = HeaderMap::new();
        if let Ok(ct) = HeaderValue::from_str(&entry.content_type) {
            copied_headers.insert(http::header::CONTENT_TYPE, ct);
        }
        for (k, v) in &entry.user_metadata {
            if let (Ok(name), Ok(val)) = (HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes()), HeaderValue::from_str(v))
            {
                copied_headers.insert(name, val);
            }
        }
        (
            Some(entry.content_type),
            Some(entry.user_metadata.into_iter().collect()),
            Some(copied_headers),
            None,
            None,
            None,
            None,
            None,
        )
    };

    // Route through the full general-purpose PutObject usecase so destination SSE (SSE-S3/KMS/C,
    // bucket defaults, Bucket Key), Object Lock (WORM/retention/legal hold), quota, tags,
    // replication, conditional writes, audit, and notifications are enforced uniformly.
    let put_input = PutObjectWriteInput {
        bucket: input.bucket.as_str().to_owned(),
        key: input.key.as_str().to_owned(),
        body: Some(rustfs_gateway_stream::Body::from(bytes)),
        content_length: Some(content_length),
        metadata,
        metadata_headers,
        checksum_headers: Some(checksum_headers),
        specific_if_none_match: input.if_none_match.as_deref().is_some_and(|v| v.trim() != "*"),
        object_lock_retain_until_date: retain_until,
        cache_control,
        content_disposition,
        content_encoding,
        content_language,
        content_type,
        expires,
        tagging: replace_tagging.then_some(input.tagging).flatten(),
        version_id: super::object_write::request_version_id(&envelope),
        server_side_encryption: input.server_side_encryption.map(|v| v.as_str().to_owned()),
        sse_customer_algorithm: input.sse_customer_algorithm,
        sse_customer_key: input.sse_customer_key.map(|v| v.expose_secret().to_owned()),
        sse_customer_key_md5: input.sse_customer_key_md5,
        ssekms_key_id: input.ssekms_key_id,
        bucket_key_enabled: input.bucket_key_enabled,
        object_lock_legal_hold_status: input.object_lock_legal_hold_status.map(|v| v.as_str().to_owned()),
        object_lock_mode: input.object_lock_mode.map(|v| v.as_str().to_owned()),
        storage_class: input.storage_class.map(|v| v.as_str().to_owned()),
        website_redirect_location: input.website_redirect_location,
        checksum_algorithm: computed_checksum.as_ref().map(|c| c.algorithm_name.clone()),
        checksum_crc32: computed_checksum.as_ref().and_then(|c| c.checksum_crc32.clone()),
        checksum_crc32c: computed_checksum.as_ref().and_then(|c| c.checksum_crc32c.clone()),
        checksum_sha1: computed_checksum.as_ref().and_then(|c| c.checksum_sha1.clone()),
        checksum_sha256: computed_checksum.as_ref().and_then(|c| c.checksum_sha256.clone()),
        checksum_crc64nvme: computed_checksum.as_ref().and_then(|c| c.checksum_crc64nvme.clone()),
        ..Default::default()
    };

    let output = Box::pin(DefaultObjectUsecase::with_context(context).execute_put_object(envelope, put_input)).await?;
    Ok(project_dir_to_gp_copy_output(output))
}

fn project_dir_to_gp_copy_output(output: crate::app::object_usecase::PutObjectWriteOutput) -> Resp<dto::CopyObject> {
    let mut extra_headers = output.headers;
    let bucket_key_enabled = extra_headers
        .remove(rustfs_sse::BUCKET_KEY_HEADER)
        .and_then(|v| v.to_str().ok().and_then(|s| s.parse::<bool>().ok()));
    let checksum_md5 = take_header_string(&mut extra_headers, "x-amz-checksum-md5");
    let checksum_sha512 = take_header_string(&mut extra_headers, "x-amz-checksum-sha512");
    let checksum_xxhash3 = take_header_string(&mut extra_headers, "x-amz-checksum-xxhash3");
    let checksum_xxhash64 = take_header_string(&mut extra_headers, "x-amz-checksum-xxhash64");
    let checksum_xxhash128 = take_header_string(&mut extra_headers, "x-amz-checksum-xxhash128");
    let has_any_checksum = output.checksum_crc32.is_some()
        || output.checksum_crc32c.is_some()
        || output.checksum_sha1.is_some()
        || output.checksum_sha256.is_some()
        || output.checksum_crc64nvme.is_some()
        || checksum_md5.is_some()
        || checksum_sha512.is_some()
        || checksum_xxhash3.is_some()
        || checksum_xxhash64.is_some()
        || checksum_xxhash128.is_some();
    Resp::new(dto::CopyObjectOutput {
        e_tag: output.e_tag.as_deref().map(dto_values::stored_etag),
        version_id: output.version_id,
        expiration: output.expiration.map(OpaqueString::from),
        last_modified: Some(unix_ts(now_unix_secs())),
        server_side_encryption: output.server_side_encryption.map(dto::ServerSideEncryption::custom),
        ssekms_key_id: output.ssekms_key_id,
        bucket_key_enabled,
        sse_customer_algorithm: output.sse_customer_algorithm,
        sse_customer_key_md5: output.sse_customer_key_md5,
        checksum_crc32: output.checksum_crc32,
        checksum_crc32c: output.checksum_crc32c,
        checksum_sha1: output.checksum_sha1,
        checksum_sha256: output.checksum_sha256,
        checksum_crc64nvme: output.checksum_crc64nvme,
        checksum_md5,
        checksum_sha512,
        checksum_xxhash3,
        checksum_xxhash64,
        checksum_xxhash128,
        checksum_type: has_any_checksum.then(|| dto::ChecksumType::FULL_OBJECT.as_str().to_owned()),
        ..Default::default()
    })
    .with_extra_headers(extra_headers)
}

pub(super) async fn execute_upload_part_copy_from_directory_to_general(
    context: Option<Arc<AppContext>>,
    mut envelope: RequestEnvelope,
    source_target: &DirectoryTarget,
    source_key: &str,
    input: dto::UploadPartCopyInput,
) -> S3Result<Resp<dto::UploadPartCopy>> {
    use crate::app::multipart_usecase::{DefaultMultipartUsecase, UploadPartTarget, UploadPartWriteInput};
    use crate::storage_api::server::directory_copy::{MultipartOperations, StorageError, StorageObjectOptions};

    struct GeneralRecordedUpload {
        bucket: String,
        key: String,
        user_defined: HashMap<String, String>,
    }
    impl rustfs_gateway_types::RecordedUpload for GeneralRecordedUpload {
        fn bucket(&self) -> &str {
            &self.bucket
        }
        fn key(&self) -> &str {
            &self.key
        }
    }

    let _part_num = usize::try_from(input.part_number)
        .ok()
        .filter(|&n| (1..=10_000).contains(&n))
        .ok_or_else(|| s3_error!(InvalidArgument, "Part number must be between 1 and 10000"))?;
    let range = parse_copy_source_range(input.copy_source_range.as_deref())?;
    let store = current_object_store_handle_for_context(context.as_deref())
        .ok_or_else(|| s3_error!(ServiceUnavailable, "Object store not initialized"))?;
    let dst_opts = StorageObjectOptions::default();
    // Resolve destination upload existence and checksum settings BEFORE buffering up to 5 GiB of directory source bytes.
    let (_, recorded_upload) = rustfs_gateway_types::resolve_upload_async(&input.upload_id, &input.bucket, &input.key, |id| {
        let store = &store;
        let dst_opts = &dst_opts;
        let bucket = input.bucket.as_str();
        let key = input.key.as_str();
        async move {
            match store.get_multipart_info(bucket, key, id, dst_opts).await {
                Ok(mp_info) => Ok(Some(GeneralRecordedUpload {
                    bucket: bucket.to_owned(),
                    key: key.to_owned(),
                    user_defined: mp_info.user_defined,
                })),
                Err(StorageError::InvalidUploadID(..)) => Ok(None),
                Err(err) => Err(crate::error::ApiError::from(err).into()),
            }
        }
    })
    .await
    .map_err(|e: S3Error| e)?
    .map_err(|rejection| S3Error::with_message(S3ErrorCode::NoSuchUpload, rejection.reason()))?;

    let multipart_checksum_type = if let Some(alg) = recorded_upload
        .user_defined
        .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM)
        .filter(|alg| !alg.is_empty())
    {
        let ct = rustfs_rio::ChecksumType::from_string_with_obj_type(
            alg,
            recorded_upload
                .user_defined
                .get(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE)
                .map(String::as_str)
                .unwrap_or_default(),
        );
        if !ct.is_set() {
            return Err(s3_error!(InternalError, "Invalid stored multipart checksum algorithm"));
        }
        Some(ct)
    } else {
        None
    };

    let (principal, _, _, _) = caller_principal(&envelope);
    let snapshot = ExpressUsecase::read_snapshot(context.as_deref(), &source_target.bucket_name, source_key)
        .await
        .map_err(express_err_to_s3_error)?;
    authorize_directory_entry_kms_decrypt(&envelope, &snapshot.entry).await?;
    evaluate_copy_source_preconditions(
        &snapshot.entry.etag,
        snapshot.entry.last_modified_unix,
        input.copy_source_if_match.as_deref(),
        input.copy_source_if_none_match.as_deref(),
        input.copy_source_if_modified_since.as_ref().map(|t| t.secs()),
        input.copy_source_if_unmodified_since.as_ref().map(|t| t.secs()),
    )?;
    let bytes = snapshot.collect(range, &principal).await.map_err(express_err_to_s3_error)?;
    let byte_len = bytes.len();
    let content_length = i64::try_from(byte_len).map_err(|_| s3_error!(EntityTooLarge))?;
    let computed_checksum = multipart_checksum_type
        .map(|ct| compute_directory_to_general_checksum(ct, &bytes))
        .transpose()?;
    envelope.mutate_headers(|headers| {
        normalize_directory_to_general_body_headers(headers, byte_len)?;
        if let Some(ref computed) = computed_checksum {
            insert_computed_checksum_headers(headers, computed)?;
        }
        Ok::<(), S3Error>(())
    })?;

    // Route through the full general-purpose UploadPart usecase so destination MPU encryption
    // (SSE-S3, SSE-KMS + Bucket Key, SSE-C), checksums, quota, bucket generation guard, and audit apply.
    let part_input = UploadPartWriteInput {
        target: UploadPartTarget::Gateway {
            bucket: input.bucket,
            key: input.key,
            upload_id: input.upload_id,
        },
        part_number: input.part_number,
        content_length: Some(content_length),
        body: Some(rustfs_gateway_stream::Body::from(bytes)),
        trailing_headers: None,
        frame_trailers: None,
        content_md5: None,
        checksum_algorithm: computed_checksum.as_ref().map(|c| c.algorithm_name.clone()),
        checksum_crc32: computed_checksum.as_ref().and_then(|c| c.checksum_crc32.clone()),
        checksum_crc32c: computed_checksum.as_ref().and_then(|c| c.checksum_crc32c.clone()),
        checksum_crc64nvme: computed_checksum.as_ref().and_then(|c| c.checksum_crc64nvme.clone()),
        checksum_sha1: computed_checksum.as_ref().and_then(|c| c.checksum_sha1.clone()),
        checksum_sha256: computed_checksum.as_ref().and_then(|c| c.checksum_sha256.clone()),
        sse_customer_algorithm: input.sse_customer_algorithm,
        sse_customer_key: input.sse_customer_key.map(|v| v.expose_secret().to_owned()),
        sse_customer_key_md5: input.sse_customer_key_md5,
    };
    let output =
        Box::pin(DefaultMultipartUsecase::with_context(context).execute_upload_part_with_audit(envelope, part_input)).await?;
    project_dir_to_gp_upload_part_copy_output(output)
}

fn project_dir_to_gp_upload_part_copy_output(
    output: crate::app::multipart_usecase::UploadPartWriteOutput,
) -> S3Result<Resp<dto::UploadPartCopy>> {
    let etag = output
        .e_tag
        .as_deref()
        .ok_or_else(|| s3_error!(InternalError, "UploadPartCopy from directory to general bucket missing ETag"))?;
    let mut extra_headers = output.headers;
    let bucket_key_enabled = extra_headers
        .remove(rustfs_sse::BUCKET_KEY_HEADER)
        .and_then(|v| v.to_str().ok().and_then(|s| s.parse::<bool>().ok()));
    let checksum_md5 = take_header_string(&mut extra_headers, "x-amz-checksum-md5");
    let checksum_sha512 = take_header_string(&mut extra_headers, "x-amz-checksum-sha512");
    let checksum_xxhash3 = take_header_string(&mut extra_headers, "x-amz-checksum-xxhash3");
    let checksum_xxhash64 = take_header_string(&mut extra_headers, "x-amz-checksum-xxhash64");
    let checksum_xxhash128 = take_header_string(&mut extra_headers, "x-amz-checksum-xxhash128");
    Ok(Resp::new(dto::UploadPartCopyOutput {
        e_tag: dto_values::stored_etag(etag),
        last_modified: Some(unix_ts(now_unix_secs())),
        server_side_encryption: output.server_side_encryption.map(dto::ServerSideEncryption::custom),
        ssekms_key_id: output.ssekms_key_id,
        bucket_key_enabled,
        sse_customer_algorithm: output.sse_customer_algorithm,
        sse_customer_key_md5: output.sse_customer_key_md5,
        checksum_crc32: output.checksum_crc32,
        checksum_crc32c: output.checksum_crc32c,
        checksum_sha1: output.checksum_sha1,
        checksum_sha256: output.checksum_sha256,
        checksum_crc64nvme: output.checksum_crc64nvme,
        checksum_md5,
        checksum_sha512,
        checksum_xxhash3,
        checksum_xxhash64,
        checksum_xxhash128,
        ..Default::default()
    })
    .with_extra_headers(extra_headers))
}

fn parse_copy_source_range(raw: Option<&str>) -> S3Result<Option<(u64, u64)>> {
    let Some(raw_range) = raw else {
        return Ok(None);
    };
    let spec = raw_range
        .trim()
        .strip_prefix("bytes=")
        .ok_or_else(|| s3_error!(InvalidArgument, "Invalid x-amz-copy-source-range"))?;
    let (s, e) = spec
        .split_once('-')
        .ok_or_else(|| s3_error!(InvalidArgument, "Invalid x-amz-copy-source-range"))?;
    if !s.bytes().chain(e.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(s3_error!(InvalidArgument, "Expected decimal copy offsets"));
    }
    let start: u64 = s.parse().map_err(|_| s3_error!(InvalidArgument, "Invalid range start"))?;
    let end: u64 = e.parse().map_err(|_| s3_error!(InvalidArgument, "Invalid range end"))?;
    if start > end || end > i64::MAX as u64 {
        return Err(s3_error!(InvalidArgument, "Invalid copy source range bounds"));
    }
    Ok(Some((start, end)))
}

pub(super) async fn execute_upload_part_copy(
    context: Option<&AppContext>,
    mut envelope: RequestEnvelope,
    dest_target: &DirectoryTarget,
    source: CopySourceObject<'_>,
    input: dto::UploadPartCopyInput,
) -> S3Result<Resp<dto::UploadPartCopy>> {
    let part_num = u32::try_from(input.part_number)
        .ok()
        .filter(|&n| (1..=10_000).contains(&n))
        .ok_or_else(|| s3_error!(InvalidArgument, "Part number must be between 1 and 10000"))?;

    // Resolve destination upload ID & enforce destination KMS GenerateDataKey BEFORE authorizing/buffering up to 5 GiB of copy source bytes.
    let upload_meta = resolve_express_upload_meta(context, dest_target, &input.bucket, &input.key, &input.upload_id).await?;
    authorize_express_upload_kms(&envelope, upload_meta.encryption_algorithm, upload_meta.kms_key_id.as_deref()).await?;
    let upload_id = upload_meta.upload_id;
    authorize_copy_source_for_directory_dest(context, &mut envelope, dest_target, input.bucket.as_str(), source).await?;

    let (principal, _, _, _) = caller_principal(&envelope);
    let range = parse_copy_source_range(input.copy_source_range.as_deref())?;

    let payload = read_authorized_copy_source_bytes(context, &envelope, source, range, &principal).await?;
    let copy_source_version_id = payload.source_version_id.or_else(|| source.version_id.map(str::to_owned));
    evaluate_copy_source_preconditions(
        &payload.etag,
        payload.last_modified_unix,
        input.copy_source_if_match.as_deref(),
        input.copy_source_if_none_match.as_deref(),
        input.copy_source_if_modified_since.as_ref().map(|t| t.secs()),
        input.copy_source_if_unmodified_since.as_ref().map(|t| t.secs()),
    )?;

    let (etag, cs_alg, cs_raw) =
        ExpressUsecase::upload_part(context, &envelope, &dest_target.bucket_name, &upload_id, part_num, payload.bytes, None)
            .await
            .map_err(express_err_to_s3_error)?;
    let (c32, c32c, c64, s1, s256) = split_part_checksum_b64(cs_alg, cs_raw.as_deref());

    Ok(Resp::new(dto::UploadPartCopyOutput {
        e_tag: dto_values::stored_etag(&etag),
        last_modified: Some(unix_ts(now_unix_secs())),
        copy_source_version_id,
        checksum_crc32: c32,
        checksum_crc32c: c32c,
        checksum_crc64nvme: c64,
        checksum_sha1: s1,
        checksum_sha256: s256,
        ..Default::default()
    }))
}

#[cfg(all(test, feature = "e2e-test-hooks"))]
mod append_reset_tests {
    use super::*;
    use rustfs_gateway_stream::{PayloadCaps, PayloadRead, PayloadStream, StreamError};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct InterruptedBody(Option<Bytes>);

    impl PayloadStream for InterruptedBody {
        fn poll_read(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
            Poll::Ready(match self.0.take() {
                Some(chunk) => Ok(PayloadRead::Chunk(chunk)),
                None => Err(StreamError::upstream(Box::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset)))),
            })
        }

        fn caps(&self) -> PayloadCaps {
            PayloadCaps::PUSH
        }

        fn len_hint(&self) -> Option<u64> {
            None
        }
    }

    #[test]
    fn append_reset_observer_only_matches_scenario_keys() {
        let run = "run-74ca3f39-a5fc-4d1e-a9d0-071298123422";
        assert!(is_append_reset_key(&format!("chaos01/{run}-0.bin")));
        assert!(is_append_reset_key(&format!("chaos01/{run}-1.bin")));
        assert!(!is_append_reset_key(&format!("other/{run}-0.bin")));
        assert!(!is_append_reset_key(&format!("chaos01/{run}-2.bin")));
        assert!(!is_append_reset_key("chaos01/run-invalid-0.bin"));
    }

    #[tokio::test]
    async fn append_reset_observes_only_a_partial_frame_failure_and_preserves_the_error() {
        let mut observed = Vec::new();
        for size in [0, 512, 2048] {
            let prefix = (size > 0).then(|| Bytes::from(vec![0x22; size]));
            let body = ByteStream::new(Box::pin(InterruptedBody(prefix))).unwrap();
            let result = read_express_body(Some(body), Some(2048), |declared, received| {
                observed.push((declared, received));
            })
            .await;
            let Err(error) = result else {
                panic!("interrupted body was accepted");
            };
            assert_eq!(error.code(), &S3ErrorCode::IncompleteBody);
        }
        // A complete retry must not replace or duplicate the failed attempt.
        let retry = ByteStream::from_bytes(Bytes::from(vec![0x33; 4096]));
        read_express_body(Some(retry), Some(4096), |declared, received| {
            observed.push((declared, received));
        })
        .await
        .expect("complete retry");
        assert_eq!(observed, [(2048, 512)]);
    }
}

#[cfg(test)]
mod upload_tests {
    use super::*;

    #[test]
    fn directory_uploads_preserve_zero_and_share_the_s3_page_bound() {
        use crate::app::multipart_usecase::directory_upload_page_size;
        for (requested, expected) in [
            (None, 1000),
            (Some(0), 0),
            (Some(1), 1),
            (Some(1000), 1000),
            (Some(1001), 1000),
            (Some(i32::MAX), 1000),
        ] {
            assert_eq!(directory_upload_page_size(requested).expect("valid page size"), expected);
        }
        for invalid in [i32::MIN, -1] {
            let err = directory_upload_page_size(Some(invalid)).expect_err("negative page size");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(err.message(), Some("Argument max-uploads must be an integer between 0 and 2147483647"));
        }
    }

    #[test]
    fn list_parts_resolves_the_requested_key_and_alias_against_one_snapshot() {
        let alias = "files--use1-az1--xa-s3";
        let id = "exp-snapshot";
        let request = |key: &str| dto::ListPartsInput {
            bucket: dto_values::stored_bucket_name(alias).expect("access point alias"),
            key: dto_values::stored_object_key(key).expect("object key"),
            upload_id: UploadIdClaim::from_wire(id),
            part_number_marker: Some("3".to_owned()),
            ..Default::default()
        };
        let upload = MultipartUploadRecord {
            upload_id: id.to_owned(),
            bucket_instance_id: uuid::Uuid::nil(),
            key: "docs/item".to_owned(),
            object_id: uuid::Uuid::nil(),
            initiated_at_unix: 0,
            content_type: "application/octet-stream".to_owned(),
            user_metadata: BTreeMap::new(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: false,
            checksum_algorithm: None,
            checksum_type: None,
            parts: BTreeMap::new(),
        };
        let uploads = BTreeMap::from([(id.to_owned(), upload)]);
        let page = list_parts_from_snapshot(&uploads, request("docs/item")).expect("matching upload");
        assert_eq!(page.bucket.as_str(), alias);
        assert_eq!(page.upload_id, id);
        assert_eq!(page.part_number_marker.as_deref(), Some("3"));
        assert!(page.parts.is_empty() && !page.is_truncated && page.next_part_number_marker.is_none());

        let wrong_key = list_parts_from_snapshot(&uploads, request("docs/other")).expect_err("different key");
        assert_eq!(wrong_key.code(), &S3ErrorCode::NoSuchUpload);
        let missing = list_parts_from_snapshot(&BTreeMap::new(), request("docs/item")).expect_err("upload removed");
        assert_eq!(missing.code(), &S3ErrorCode::NoSuchUpload);
    }
}

#[cfg(test)]
mod range_tests {
    use super::{parse_copy_source_range, parse_http_byte_range};
    use proptest::prelude::*;

    #[test]
    fn invalid_or_overflowing_offsets_cannot_become_a_different_range() {
        for raw in [
            "bytes=+1-2",
            "bytes=0-+2",
            "bytes=0-1,3-4",
            "bytes=1-0",
            "bytes=0-18446744073709551616",
        ] {
            assert!(parse_http_byte_range(raw, 42).is_err());
            assert!(parse_copy_source_range(Some(raw)).is_err());
        }
        assert!(parse_copy_source_range(Some("bytes=0-9223372036854775808")).is_err());
        assert_eq!(parse_http_byte_range("bytes=-100", 2).expect("clamp suffix"), (0, 1));
        assert!(parse_http_byte_range("bytes=0-", 0).is_err());
    }

    proptest! {
        #[test]
        fn accepted_offsets_stay_inside_the_snapshot(
            size in any::<u64>(), spec in "[0-9+, -]{0,45}"
        ){
            let raw=format!("bytes={spec}");
            if let Ok((first,last))=parse_http_byte_range(&raw,size){
                prop_assert!(first<=last && last<size);
            }
            if let Ok(Some((first,last)))=parse_copy_source_range(Some(&raw)){
                prop_assert!(first<=last && i64::try_from(last).is_ok());
            }
        }
    }
}

#[cfg(test)]
mod projected_read_tests {
    use super::*;
    use rustfs_s3express::state::PhysicalSegmentRef;

    #[test]
    fn projected_get_preserves_original_part_number_total_size_and_conditions() {
        let mut entry = DirectoryObjectEntry {
            object_id: uuid::Uuid::new_v4(),
            content_gen: 70,
            name_rev: 2,
            logical_size: 390,
            etag: "latest".to_owned(),
            created_at_unix: 1,
            last_modified_unix: 2,
            content_type: String::new(),
            user_metadata: BTreeMap::new(),
            storage_class: STORAGE_CLASS_EXPRESS_ONEZONE.to_owned(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: false,
            checksum: None,
            internal_crcs: None,
            part_count: 65,
            is_inline: false,
            segments: vec![PhysicalSegmentRef {
                segment_id: 64,
                attempt_id: uuid::Uuid::new_v4(),
                pool_uuid: uuid::Uuid::new_v4(),
                set_idx: 0,
                physical_key: String::new(),
                layout_gen: 2,
                offset_in_object: 384,
                plain_len: 6,
                sha256_hex: String::new(),
                encryption: None,
                inline_bytes: None,
            }],
        };
        let part = select_read_window(&entry, None, Some(65), 64).expect("tail part");
        assert_eq!(part.parts_count, Some(65));
        assert_eq!(part.content_length, 6);
        assert_eq!(part.content_range.as_deref(), Some("bytes 384-389/390"));
        let suffix = select_read_window(&entry, Some("bytes=-2"), None, 64).expect("suffix");
        assert_eq!(suffix.range, Some((388, 389)));
        assert_eq!(suffix.content_range.as_deref(), Some("bytes 388-389/390"));
        assert!(select_read_window(&entry, None, Some(64), 64).is_err());
        assert!(select_read_window(&entry, None, Some(66), 64).is_err());
        assert!(select_read_window(&entry, Some("bytes=0-"), Some(65), 64).is_err());
        assert!(evaluate_read_preconditions(&entry, Some("old"), None, None, None).is_err());
        assert_eq!(
            evaluate_read_preconditions(&entry, None, Some("latest"), None, None).expect("etag"),
            Some(304)
        );
        entry.segments[0].plain_len = 0;
        entry.logical_size = 384;
        let empty = select_read_window(&entry, None, Some(65), 64).expect("empty part");
        assert_eq!((empty.content_length, empty.range, empty.parts_count), (0, None, Some(65)));
    }

    #[tokio::test]
    async fn express_condition_keys_resolve_session_mode_location_and_ap_arn() {
        let arn = "arn:aws:s3express:us-east-1:123456789012:bucket/demo--use1-az1--x-s3";
        let ap_arn = "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap--use1-az1--xa-s3";
        let policy_json = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": ["alice"]},
                "Action": ["s3express:CreateSession"],
                "Resource": [arn],
                "Condition": {
                    "StringEquals": {
                        "s3express:SessionMode": "ReadOnly",
                        "s3express:LocationName": "use1-az1",
                        "s3express:AccessPointArn": ap_arn
                    }
                }
            }]
        })
        .to_string();
        let policy = validate_directory_policy_document(&policy_json).expect("valid express policy");
        let ro_conds = build_express_condition_map(
            true,
            "us-east-1".into(),
            "123456789012".into(),
            Some("use1-az1"),
            Some(ap_arn),
            Some("ReadOnly"),
        );
        let rw_conds = build_express_condition_map(
            true,
            "us-east-1".into(),
            "123456789012".into(),
            Some("use1-az1"),
            Some(ap_arn),
            Some("ReadWrite"),
        );
        let wrong_az_conds = build_express_condition_map(
            true,
            "us-east-1".into(),
            "123456789012".into(),
            Some("use1-az2"),
            Some(ap_arn),
            Some("ReadOnly"),
        );
        let no_groups: Option<Vec<String>> = None;
        fn bp_args<'a>(
            arn: &'a str,
            groups: &'a Option<Vec<String>>,
            conditions: &'a HashMap<String, Vec<String>>,
        ) -> rustfs_policy::policy::BucketPolicyArgs<'a> {
            rustfs_policy::policy::BucketPolicyArgs {
                account: "alice",
                groups,
                action: Action::S3ExpressAction(S3ExpressAction::CreateSessionAction),
                bucket: arn,
                conditions,
                is_owner: false,
                object: "",
            }
        }
        assert!(policy.is_allowed(&bp_args(arn, &no_groups, &ro_conds)).await);
        assert!(!policy.is_allowed(&bp_args(arn, &no_groups, &rw_conds)).await);
        assert!(!policy.is_allowed(&bp_args(arn, &no_groups, &wrong_az_conds)).await);
    }

    #[test]
    fn zonal_session_mode_classification_and_policy_validation_fail_closed() {
        assert!(is_read_only_zonal_op("GetObject"));
        assert!(is_read_only_zonal_op("ListObjectsV2"));
        assert!(!is_read_only_zonal_op("PutObject"));
        assert!(!is_read_only_zonal_op("DeleteObject"));
        assert!(!is_read_only_zonal_op("RenameObject"));
        assert!(!is_read_only_zonal_op("CompleteMultipartUpload"));

        assert!(validate_directory_policy_document(r#"{"not":"a policy"}"#).is_err());
        assert!(
            validate_directory_policy_document(
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["*"]},"Action":[],"Resource":["*"]}]}"#
            )
            .is_err()
        );
    }

    #[test]
    fn dir_to_gp_header_normalization_strips_unsafe_headers_and_computes_verified_checksums() {
        let mut headers = HeaderMap::new();
        for (k, v) in [
            ("x-amz-checksum-crc32", "AAAAAA=="),
            ("x-amz-checksum-sha256", "forged"),
            ("x-amz-checksum-algorithm", "SHA256"),
            ("x-amz-checksum-type", "FULL_OBJECT"),
            ("x-amz-sdk-checksum-algorithm", "CRC32"),
            ("x-amz-meta-snowball-auto-extract", "true"),
            ("x-amz-snowball-auto-extract", "true"),
            ("x-amz-meta-snowball-prefix", "untar/"),
            ("x-amz-rdma-token", "rdma-123"),
            ("x-amz-copy-source", "dir--use1-az1--x-s3/obj"),
            ("x-amz-meta-keep", "ok"),
        ] {
            headers.insert(
                HeaderName::from_bytes(k.as_bytes()).expect("name"),
                HeaderValue::from_str(v).expect("val"),
            );
        }
        normalize_directory_to_general_body_headers(&mut headers, 11).expect("normalize");
        assert_eq!(headers.get(http::header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()), Some("11"));
        assert_eq!(headers.get("x-amz-meta-keep").and_then(|v| v.to_str().ok()), Some("ok"));
        for stripped in [
            "x-amz-checksum-crc32",
            "x-amz-checksum-sha256",
            "x-amz-checksum-algorithm",
            "x-amz-checksum-type",
            "x-amz-sdk-checksum-algorithm",
            "x-amz-meta-snowball-auto-extract",
            "x-amz-snowball-auto-extract",
            "x-amz-meta-snowball-prefix",
            "x-amz-rdma-token",
            "x-amz-copy-source",
        ] {
            assert!(!headers.contains_key(stripped), "{stripped} must be stripped");
        }

        let payload = b"hello world";
        let crc32_full = compute_directory_to_general_checksum(
            rustfs_rio::ChecksumType::from_string_with_obj_type("CRC32", "FULL_OBJECT"),
            payload,
        )
        .expect("crc32 full");
        assert_eq!(crc32_full.header_name, "x-amz-checksum-crc32");
        assert_eq!(crc32_full.checksum_type_header, Some("FULL_OBJECT"));
        assert_eq!(crc32_full.checksum_crc32.as_deref(), Some(crc32_full.encoded.as_str()));
        insert_computed_checksum_headers(&mut headers, &crc32_full).expect("insert headers");
        assert_eq!(
            headers.get("x-amz-checksum-crc32").and_then(|v| v.to_str().ok()),
            Some(crc32_full.encoded.as_str())
        );
        assert_eq!(headers.get("x-amz-checksum-type").and_then(|v| v.to_str().ok()), Some("FULL_OBJECT"));

        let sha512 = compute_directory_to_general_checksum(rustfs_rio::ChecksumType::SHA512, payload).expect("sha512");
        assert_eq!(sha512.header_name, "x-amz-checksum-sha512");
        assert_eq!(sha512.checksum_type_header, None);
        assert!(sha512.checksum_crc32.is_none());
    }

    #[test]
    fn dir_to_gp_output_projection_encodes_bucket_key_and_extended_checksums_without_duplicate_header_error() {
        use rustfs_gateway_core::codec::OperationCodec;
        use rustfs_gateway_core::{MetaView, TargetKind};
        use rustfs_gateway_http::{Limits, WireRequest};
        use rustfs_gateway_types::NamePolicy;

        let req = http::Request::builder()
            .method(http::Method::PUT)
            .uri("/gp-bucket/dst.txt")
            .header(http::header::HOST, "s3.example.com")
            .body(())
            .expect("valid request");
        let wire = WireRequest::accept(req, &Limits::default()).expect("wire request");
        let meta = MetaView::addressed_with(&wire, TargetKind::Object, None, &NamePolicy::default()).expect("meta");

        // 1. CopyObject projection with Bucket Key + extended SHA-512 + non-typed EC block size header.
        let mut put_headers = HeaderMap::new();
        put_headers.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("true"));
        put_headers.insert(HeaderName::from_static("x-amz-checksum-sha512"), HeaderValue::from_static("c2hhNTEy"));
        put_headers.insert(HeaderName::from_static("x-amz-ec-block-size"), HeaderValue::from_static("1048576"));
        let copy_resp = project_dir_to_gp_copy_output(crate::app::object_usecase::PutObjectWriteOutput {
            e_tag: Some("deadbeef".to_owned()),
            server_side_encryption: Some("aws:kms".to_owned()),
            ssekms_key_id: Some("kms-key-1".to_owned()),
            expiration: Some(r#"expiry-date="Fri, 21 Dec 2029 00:00:00 GMT", rule-id="r1""#.to_owned()),
            checksum_crc32: Some("AAAAAA==".to_owned()),
            headers: put_headers,
            ..Default::default()
        });
        let (answer, status, extra_headers, positions) = copy_resp.into_encoding_parts();
        let output = match answer {
            rustfs_gateway_core::Answer::Settled(output) => output,
            _ => panic!("expected settled CopyObjectOutput"),
        };
        assert_eq!(output.bucket_key_enabled, Some(true));
        assert_eq!(output.checksum_sha512.as_deref(), Some("c2hhNTEy"));
        assert_eq!(output.checksum_type.as_deref(), Some("FULL_OBJECT"));
        let mut encoded = <dto::CopyObject as OperationCodec>::encode_with_order(output, &meta, status, positions.as_deref())
            .expect("CopyObject encode");
        encoded
            .append_extra_headers(extra_headers)
            .expect("Bucket Key and extended checksum headers must not collide with CopyObject encoder");
        let bk_values: Vec<&str> = encoded
            .headers
            .get_all(rustfs_sse::BUCKET_KEY_HEADER)
            .iter()
            .map(|v| v.to_str().expect("ascii"))
            .collect();
        assert_eq!(bk_values, vec!["true"]);
        assert_eq!(encoded.headers.get("x-amz-ec-block-size").and_then(|v| v.to_str().ok()), Some("1048576"));
        assert!(encoded.headers.get("x-amz-checksum-sha512").is_none());

        // 2. UploadPartCopy projection with Bucket Key + extended SHA-512 header.
        let mut part_headers = HeaderMap::new();
        part_headers.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("true"));
        part_headers.insert(HeaderName::from_static("x-amz-checksum-sha512"), HeaderValue::from_static("c2hhNTEy"));
        let upc_resp = project_dir_to_gp_upload_part_copy_output(crate::app::multipart_usecase::UploadPartWriteOutput {
            e_tag: Some("partetag1".to_owned()),
            size: 11,
            version_id: None,
            upload_id: "upload-1".to_owned(),
            part_number: 1,
            checksum_crc32: Some("AAAAAA==".to_owned()),
            checksum_crc32c: None,
            checksum_crc64nvme: None,
            checksum_sha1: None,
            checksum_sha256: None,
            server_side_encryption: Some("aws:kms".to_owned()),
            ssekms_key_id: Some("kms-key-1".to_owned()),
            sse_customer_algorithm: None,
            sse_customer_key_md5: None,
            headers: part_headers,
        })
        .expect("UploadPartCopy projection");
        let (answer, status, extra_headers, positions) = upc_resp.into_encoding_parts();
        let output = match answer {
            rustfs_gateway_core::Answer::Settled(output) => output,
            _ => panic!("expected settled UploadPartCopyOutput"),
        };
        assert_eq!(output.bucket_key_enabled, Some(true));
        assert_eq!(output.checksum_sha512.as_deref(), Some("c2hhNTEy"));
        let mut encoded = <dto::UploadPartCopy as OperationCodec>::encode_with_order(output, &meta, status, positions.as_deref())
            .expect("UploadPartCopy encode");
        encoded
            .append_extra_headers(extra_headers)
            .expect("Bucket Key and extended checksum headers must not collide with UploadPartCopy encoder");
        let bk_values: Vec<&str> = encoded
            .headers
            .get_all(rustfs_sse::BUCKET_KEY_HEADER)
            .iter()
            .map(|v| v.to_str().expect("ascii"))
            .collect();
        assert_eq!(bk_values, vec!["true"]);
        assert!(encoded.headers.get("x-amz-checksum-sha512").is_none());
    }

    #[test]
    fn directory_bucket_policy_lookup_fails_closed_on_storage_and_parse_errors() {
        // 1. Missing bucket (`NoSuchBucket`) legitimately means no bucket policy exists yet.
        assert!(
            extract_directory_bucket_policy(Err(ExpressError::NoSuchBucket("dir--use1-az4--x-s3".into())))
                .expect("NoSuchBucket must map to Ok(None)")
                .is_none()
        );

        // 2. Transient quorum/sync/storage errors MUST fail closed rather than dropping explicit Deny.
        let unavailable = extract_directory_bucket_policy(Err(ExpressError::ServiceUnavailable("quorum lost".into())))
            .expect_err("ServiceUnavailable must fail closed");
        assert_eq!(unavailable.code(), &S3ErrorCode::ServiceUnavailable);

        let internal = extract_directory_bucket_policy(Err(ExpressError::InternalError("metadata read error".into())))
            .expect_err("InternalError must fail closed");
        assert_eq!(internal.code(), &S3ErrorCode::InternalError);

        // 3. Corrupt stored policy JSON MUST fail closed with AccessDenied.
        let bucket_arn = "arn:aws:s3express:us-east-1:123456789012:bucket/dir--use1-az4--x-s3".to_owned();
        let corrupt = extract_directory_bucket_policy(Ok((bucket_arn.clone(), Some("{not-valid-json".to_owned()))))
            .expect_err("corrupt policy JSON must fail closed");
        assert_eq!(corrupt.code(), &S3ErrorCode::AccessDenied);

        // 4. Valid stored policy JSON parses cleanly.
        let valid_json = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny",
                "Principal": { "AWS": ["*"] },
                "Action": ["s3express:*"],
                "Resource": [&bucket_arn]
            }]
        })
        .to_string();
        let (arn, parsed) = extract_directory_bucket_policy(Ok((bucket_arn.clone(), Some(valid_json))))
            .expect("valid policy must parse")
            .expect("policy present");
        assert_eq!(arn, bucket_arn);
        assert_eq!(parsed.statements.len(), 1);
    }
}
