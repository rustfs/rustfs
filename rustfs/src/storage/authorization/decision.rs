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

//! The policy decision shared by every request edge.
//!
//! Responsible for: [`authorize_request_core`] — the bucket-policy explicit-deny gate, the
//! prepared IAM evaluation, the bucket-policy fallback, the public-access block, and the
//! permission-probe refusals — and the thin entry points every access hook calls
//! ([`authorize_request`], [`authorize_bucket_request`], [`authorize_object_request`], the
//! bucket-config mutation and staged multipart part forms), with the structured denial log and
//! audit of each refusal.
//! Not responsible for: building the condition values (`conditions`), the table-resource
//! check that follows an Allow (`table_data_plane`), the generation fences (`guards`), or
//! which action an operation asks (each access hook decides).
//! Upstream: the legacy access hooks, `storage::access_owned`, the admin and app callers.
//! Downstream: IAM, the bucket policy system, and the denial auditor.

use super::conditions::{
    LoadedBucketPolicy, authorization_conditions_with_internal, bucket_policy_needs_existing_object_tag_from_hint,
    load_bucket_policy_and_tag_hint, loaded_bucket_policy_needs_multipart_sse, maybe_merge_multipart_sse_conditions,
    maybe_merge_object_tag_conditions, request_authz_facts, request_principal, with_request_root_credentials,
};
use super::guards::load_bucket_config_mutation_snapshot;
use super::table_data_plane::{
    TablePermissionConditions, authorize_table_data_plane_if_needed, deny_anonymous_table_data_plane_if_needed,
};
use super::{AuthorizationRequest, missing_req_info_error, req_info_mut, req_info_ref, request_iam_store, request_object_store};
use crate::auth::facts::{AuthzFacts, AuthzTarget, base_conditions, build_args};
use crate::error::ApiError;
use crate::storage::authorization_actions::versioned_read_action;
use crate::storage::denial_audit::DenialAuditor;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::BucketSettingsSnapshot;
use crate::storage::storage_api::ecstore_bucket::utils::is_meta_bucketname;
use crate::storage::storage_api::runtime_sources_consumer::ServerContextSlot;
use crate::storage::{ECStore, PolicySys, StorageError, is_err_bucket_not_found};
use http::HeaderMap;
use rustfs_iam::error::Error as IamError;
use rustfs_policy::policy::BucketPolicyArgs;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_utils::http::{
    AMZ_BUCKET_REPLICATION_STATUS, SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE, SUFFIX_REPLICATION_COMPRESSION,
    SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE, SUFFIX_REPLICATION_PART_ACTUAL_SIZE, SUFFIX_REPLICATION_SSEC_CRC,
    SUFFIX_SOURCE_ETAG, SUFFIX_SOURCE_MTIME, SUFFIX_SOURCE_REPLICATION_CHECK, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP,
    SUFFIX_SOURCE_REPLICATION_REQUEST, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
    SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP, SUFFIX_SOURCE_VERSION_ID, get_header,
};

pub(crate) fn iam_authorization_error(err: IamError) -> ApiError {
    match err {
        IamError::IAMActionNotAllowed => ApiError::access_denied(),
        other => ApiError::from(other),
    }
}

const EVENT_OBJECT_TAG_AUTHORIZATION: &str = "object_tag_authorization";
const LOG_COMPONENT_ACCESS: &str = "storage_access";
const LOG_SUBSYSTEM_AUTHORIZATION: &str = "authorization";

pub(super) fn has_replication_only_put_headers(headers: &HeaderMap) -> bool {
    headers.contains_key(AMZ_BUCKET_REPLICATION_STATUS)
        || get_header(headers, SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE).is_some()
        || get_header(headers, SUFFIX_REPLICATION_COMPRESSION).is_some()
        || get_header(headers, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE).is_some()
        || get_header(headers, SUFFIX_REPLICATION_PART_ACTUAL_SIZE).is_some()
        || get_header(headers, SUFFIX_REPLICATION_SSEC_CRC).is_some()
        || get_header(headers, SUFFIX_SOURCE_ETAG).is_some()
        || get_header(headers, SUFFIX_SOURCE_MTIME).is_some()
        || get_header(headers, SUFFIX_SOURCE_REPLICATION_CHECK).is_some()
        || get_header(headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP).is_some()
        || get_header(headers, SUFFIX_SOURCE_REPLICATION_REQUEST).is_some()
        || get_header(headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP).is_some()
        || get_header(headers, SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP).is_some()
        || get_header(headers, SUFFIX_SOURCE_VERSION_ID).is_some()
        || rustfs_utils::http::has_ssec_transport_headers(headers)
}

/// Asks `s3:ReplicateObject` when the request headers carry a replication-only header, and on
/// Allow marks the request as an authorized replication request for the use case. A POST form
/// cannot carry these headers, so the request headers are read, not the policy headers.
/// Presigned requests may never exercise replication-only write headers.
pub(crate) async fn authorize_replication_only_put_headers<R: AuthorizationRequest + ?Sized>(req: &mut R) -> S3Result<()> {
    if !has_replication_only_put_headers(req.headers()) {
        return Ok(());
    }
    authorize_replication_only_put_headers_slow(req.as_dyn_mut()).await
}

fn authorize_replication_only_put_headers_slow<'a>(
    req: &'a mut dyn AuthorizationRequest,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if crate::auth::is_presigned_request_head(req.headers(), req.uri().query()) {
            let action = Action::S3Action(S3Action::ReplicateObjectAction);
            if let Some(req_info) = req.req_info() {
                let denial = DenialContext {
                    quiet: req_info.suppress_denial_log,
                    suppress_audit: req_info.suppress_denial_audit,
                    auditor: DenialAuditor::global(),
                    bucket: req_info.bucket.as_deref().unwrap_or_default(),
                    object: req_info.object.as_deref().unwrap_or_default(),
                    version_id: req_info.version_id.as_deref(),
                    account: req_info.cred.as_ref().map(|c| c.access_key.as_str()),
                    is_owner: req_info.is_owner,
                };
                return Err(denial.deny(req, "presigned_replication_headers", action));
            }
            return Err(s3_error!(AccessDenied, "Access Denied"));
        }

        authorize_request(req, Action::S3Action(S3Action::ReplicateObjectAction)).await?;
        if get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP).is_some() {
            authorize_request(req, Action::S3Action(S3Action::PutObjectRetentionAction)).await?;
        }
        if get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP).is_some() {
            authorize_request(req, Action::S3Action(S3Action::PutObjectLegalHoldAction)).await?;
        }
        req_info_mut(req)?.replication_request_authorized = true;
        Ok(())
    })
}

/// Authorizes a bucket-configuration mutation for either edge: `action` on `bucket`, with the
/// bucket incarnation snapshotted under the lifecycle namespace read lock BEFORE the decision, so
/// a bucket recreated during authorization is refused by the use case's conditional write. A
/// snapshot failure surfaces only after an Allow, which keeps AccessDenied first. On Allow the
/// snapshot is installed for [`bucket_config_mutation_incarnation`].
///
/// The legacy hooks pass `FS::server_ctx`; the gateway edge passes the envelope's server context.
///
/// # Errors
///
/// `InternalError` when the access phase installed no `ReqInfo`; what [`authorize_request`]
/// refuses; then the snapshot's lock or store error.
pub(crate) fn authorize_bucket_config_mutation<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    action: Action,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    authorize_bucket_config_mutation_erased(server_ctx, req.as_dyn_mut(), bucket, action)
}

fn authorize_bucket_config_mutation_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    action: Action,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        req_info_mut(req)?.bucket = Some(bucket.to_owned());
        let snapshot = load_bucket_config_mutation_snapshot(server_ctx, req, bucket).await;
        authorize_request(req, action).await?;
        req.install_bucket_config_mutation(snapshot?);
        Ok(())
    })
}

/// Authorizes tag deletion under the IAM repair scope for unreadable stored tags.
pub(crate) fn authorize_bucket_tag_deletion<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    authorize_bucket_tag_deletion_erased(server_ctx, req.as_dyn_mut(), bucket)
}

fn authorize_bucket_tag_deletion_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    Box::pin(rustfs_iam::sys::with_bucket_tag_deletion(authorize_bucket_config_mutation_erased(
        server_ctx,
        req,
        bucket,
        Action::S3Action(S3Action::PutBucketTaggingAction),
    )))
}

/// Returns true when the owner (root or parent=root credentials) may bypass bucket policy
/// explicit Deny for this action. Per AWS S3, only GetBucketPolicy, PutBucketPolicy, and
/// DeleteBucketPolicy have this bypass so the admin can recover from a misconfigured policy.
pub(crate) fn owner_can_bypass_policy_deny(is_owner: bool, action: &Action) -> bool {
    is_owner
        && matches!(
            action,
            Action::S3Action(S3Action::GetBucketPolicyAction)
                | Action::S3Action(S3Action::PutBucketPolicyAction)
                | Action::S3Action(S3Action::DeleteBucketPolicyAction)
        )
}

/// Accounts a bucket-policy `Principal` is matched against for explicit-Deny checks.
///
/// An STS session or service account signs with its own derived access key while IAM authorizes
/// it with the policies of its parent user. Matching both the signing key and a distinct
/// non-empty `parent_user` ensures a `Deny` naming the user binds derived credentials as well,
/// while statements naming a derived key directly continue to match.
pub(crate) fn bucket_policy_deny_accounts(cred: &rustfs_credentials::Credentials) -> Vec<&str> {
    let mut accounts = vec![cred.access_key.as_str()];
    if !cred.parent_user.is_empty() && cred.parent_user != cred.access_key {
        accounts.push(cred.parent_user.as_str());
    }
    accounts
}

/// Context shared by every denial exit of [`authorize_request`] (issue #5740).
///
/// The wire response intentionally stays the bare "Access Denied" so no policy
/// detail leaks to clients; the structured server-side event emitted here is
/// the only place the denial reason is recorded. Probe-style callers that use
/// denial as an expected filter outcome (per-bucket ListBuckets fallback,
/// per-object metadata permission collection) set
/// [`crate::storage::req_info::ReqInfo::suppress_denial_log`] so their routine denials log at `debug`
/// instead of `warn`.
pub(crate) struct DenialContext<'a> {
    pub(crate) quiet: bool,
    pub(crate) suppress_audit: bool,
    pub(crate) auditor: &'a DenialAuditor,
    pub(crate) bucket: &'a str,
    pub(crate) object: &'a str,
    pub(crate) version_id: Option<&'a str>,
    pub(crate) account: Option<&'a str>,
    pub(crate) is_owner: bool,
}

impl DenialContext<'_> {
    pub(crate) fn log(&self, reason: &'static str, action: Action) {
        if self.quiet {
            tracing::debug!(
                event = "s3_authorization_denied",
                reason,
                action = ?action,
                bucket = %self.bucket,
                object = %self.object,
                version_id = ?self.version_id,
                account = self.account.unwrap_or("<anonymous>"),
                is_owner = self.is_owner,
                "authorization probe denied"
            );
            return;
        }
        tracing::warn!(
            event = "s3_authorization_denied",
            reason,
            action = ?action,
            bucket = %self.bucket,
            object = %self.object,
            version_id = ?self.version_id,
            account = self.account.unwrap_or("<anonymous>"),
            is_owner = self.is_owner,
            "request denied by authorization layer"
        );
    }

    /// Log the denial and, unless it is a quiet probe denial or audited in aggregate by the
    /// caller, audit it.
    pub(crate) fn record<R: AuthorizationRequest + ?Sized>(&self, req: &R, reason: &'static str, action: Action) {
        self.log(reason, action);
        if !self.quiet && !self.suppress_audit {
            req.audit_denial(self.auditor, &action, reason);
        }
    }

    /// Build the generic AccessDenied response after recording the structured
    /// denial event and, unless this is a quiet probe denial, an audit entry.
    pub(crate) fn deny<R: AuthorizationRequest + ?Sized>(&self, req: &R, reason: &'static str, action: Action) -> S3Error {
        self.record(req, reason, action);
        s3_error!(AccessDenied, "Access Denied")
    }
}

/// Audits a denial at an exit that has no [`DenialContext`] of its own. It only audits: those exits
/// keep their existing logging. The request's own probe flags are honored.
pub(crate) fn audit_request_denial<R: AuthorizationRequest + ?Sized>(
    req: &R,
    auditor: &DenialAuditor,
    reason: &'static str,
    action: Action,
) {
    let info = req.req_info();
    if info.is_some_and(|info| info.suppress_denial_log || info.suppress_denial_audit) {
        return;
    }
    req.audit_denial(auditor, &action, reason);
}

/// Authorizes the request based on the action and credentials.
pub(crate) async fn authorize_request<R: AuthorizationRequest + ?Sized>(req: &mut R, action: Action) -> S3Result<()> {
    // Restore allowlisted `x-amz-*` request properties that SigV4 presigners
    // hoist into the query string. POST uploads authenticate multipart form
    // fields only, never URL query parameters, so they must never hoist from
    // the query string (rustfs/rustfs#9142, rustfs/backlog#3143).
    if !req.is_post_object()
        && let Some(query) = req
            .uri()
            .query()
            .filter(|q| crate::auth::query_may_carry_hoistable_amz_param(q))
            .map(str::to_owned)
    {
        crate::auth::hoist_signed_query_params(req.headers_mut(), Some(query.as_str()))?;
    }
    let internal_object_authorization = req.internal_object_authorization();
    authorize_request_core(req, action, None, internal_object_authorization).await
}

/// Authorizes `action` on `bucket` for either edge: the whole access hook of an operation that
/// names one bucket and asks one action, such as HeadBucket.
///
/// # Errors
///
/// `InternalError` when the access phase installed no `ReqInfo`; otherwise what
/// [`authorize_request`] refuses.
pub(crate) async fn authorize_bucket_request<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    bucket: &str,
    action: Action,
) -> S3Result<()> {
    req.req_info_mut().ok_or_else(missing_req_info_error)?.bucket = Some(bucket.to_owned());
    authorize_request(req, action).await
}

/// A signed, query-validated admin settings read uses the policy from the
/// same authoritative metadata revision as its response. No caller-supplied
/// policy or object, mutation, anonymous or probe action is accepted.
pub(crate) async fn authorize_bucket_setting_read(
    req: &mut dyn AuthorizationRequest,
    bucket: &str,
    action: S3Action,
    snapshot: &BucketSettingsSnapshot,
) -> S3Result<()> {
    if !matches!(
        action,
        S3Action::GetBucketPolicyAction
            | S3Action::GetBucketEncryptionAction
            | S3Action::GetBucketCorsAction
            | S3Action::GetBucketTaggingAction
            | S3Action::GetBucketObjectLockConfigurationAction
            | S3Action::GetBucketNotificationAction
            | S3Action::GetBucketLifecycleAction
            | S3Action::GetBucketVersioningAction
            | S3Action::GetReplicationConfigurationAction
    ) {
        return Err(s3_error!(AccessDenied));
    }
    authorize_bucket_setting_snapshot(req, bucket, action, snapshot).await
}

/// Navigation hints only. A possible upload never grants access to an object.
pub(crate) async fn bucket_navigation_hint(
    req: &mut dyn AuthorizationRequest,
    action: S3Action,
    snapshot: &BucketSettingsSnapshot,
) -> bool {
    if !req.permission_probe() || req.internal_object_authorization() || req.server_context().is_none() {
        return false;
    }
    let Some(info) = req.req_info() else { return false };
    if info.cred.is_none()
        || info.bucket.as_deref().is_none_or(str::is_empty)
        || info.object.is_some()
        || info.version_id.is_some()
    {
        return false;
    }
    match action {
        S3Action::PutObjectAction => {
            super::discovery::s3_action_potential_with_settings(req, Action::S3Action(action), Some(snapshot))
                .await
                .unwrap_or(false)
        }
        S3Action::ListBucketAction
        | S3Action::GetBucketNotificationAction
        | S3Action::GetBucketLifecycleAction
        | S3Action::GetReplicationConfigurationAction => {
            let Ok(facts) = policy_request_facts(req, Action::S3Action(action), None) else { return false };
            authorize_request_with_facts(req, &facts, false, Some(snapshot)).await.is_ok()
        }
        _ => false,
    }
}

/// Authorizes one settings mutation against the snapshot the write will compare.
pub(crate) async fn authorize_bucket_setting_write(
    req: &mut dyn AuthorizationRequest,
    bucket: &str,
    action: S3Action,
    snapshot: &BucketSettingsSnapshot,
) -> S3Result<()> {
    if !matches!(
        action,
        S3Action::PutBucketTaggingAction
            | S3Action::PutBucketCorsAction
            | S3Action::DeleteBucketCorsAction
            | S3Action::PutBucketEncryptionAction
            | S3Action::PutBucketPolicyAction
            | S3Action::DeleteBucketPolicyAction
            | S3Action::PutBucketObjectLockConfigurationAction
            | S3Action::PutBucketVersioningAction
            | S3Action::PutBucketLifecycleAction
            | S3Action::PutBucketNotificationAction
            | S3Action::PutReplicationConfigurationAction
    ) {
        return Err(s3_error!(AccessDenied));
    }
    authorize_bucket_setting_snapshot(req, bucket, action, snapshot).await
}

async fn authorize_bucket_setting_snapshot(
    req: &mut dyn AuthorizationRequest,
    bucket: &str,
    action: S3Action,
    snapshot: &BucketSettingsSnapshot,
) -> S3Result<()> {
    if req.server_context().is_none() || req.internal_object_authorization() || req.permission_probe() {
        return Err(s3_error!(AccessDenied));
    }
    let info = req_info_mut(req)?;
    if info.cred.is_none() || info.object.is_some() || info.version_id.is_some() {
        return Err(s3_error!(AccessDenied));
    }
    info.bucket = Some(bucket.to_owned());
    let facts = policy_request_facts(req, Action::S3Action(action), None)?;
    authorize_request_with_facts(req, &facts, false, Some(snapshot)).await
}

/// Authorizes `action` on one object version for either edge: the whole access hook of an
/// operation that names a bucket, a key and an optional version and asks one action, such as
/// GetObjectAcl. A caller whose action depends on the version picks it first
/// ([`versioned_read_action`], [`versioned_tagging_action`]).
///
/// # Errors
///
/// `InternalError` when the access phase installed no `ReqInfo`; otherwise what
/// [`authorize_request`] refuses.
pub(crate) async fn authorize_object_request<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    action: Action,
) -> S3Result<()> {
    let req_info = req_info_mut(req)?;
    req_info.bucket = Some(bucket.to_owned());
    req_info.object = Some(key.to_owned());
    req_info.version_id = version_id.map(str::to_owned);
    authorize_request(req, action).await
}

/// A specific destination ETag reveals stored content and requires read access.
/// Wildcard existence conditions retain the existing write-only contract.
pub(crate) async fn authorize_write_etag_condition<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    specific_dto_etag: bool,
) -> S3Result<()> {
    let specific_header_etag = req
        .policy_headers()
        .get_all(http::header::IF_MATCH)
        .iter()
        .any(|value| value.to_str().map_or(true, |value| value.trim() != "*"));
    if specific_dto_etag || specific_header_etag {
        let action = versioned_read_action(req_info_ref(req)?.version_id.as_deref());
        authorize_request(req, action).await?;
    }
    Ok(())
}

pub(crate) fn authorize_request_with_location_constraint<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    action: Action,
    location_constraint: Option<String>,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    authorize_request_with_location_constraint_erased(req.as_dyn_mut(), action, location_constraint)
}

fn authorize_request_with_location_constraint_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    action: Action,
    location_constraint: Option<String>,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let internal_object_authorization = req.internal_object_authorization();
        authorize_request_core(req, action, location_constraint, internal_object_authorization).await
    })
}

/// The policy decision shared by every request edge. `internal_object_authorization`
/// marks an exact-object check inside an already authorized table-catalog operation.
/// Non-probe callers must have already hoisted allowlisted signed `x-amz-*` query
/// parameters (via [`authorize_request`] or `prepare_owned_authorization`) before
/// calling this function so [`can_take_owner_read_fast_path`] inspects the complete
/// post-hoist header map.
pub(crate) async fn authorize_request_core<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    action: Action,
    location_constraint: Option<String>,
    internal_object_authorization: bool,
) -> S3Result<()> {
    if can_take_owner_read_fast_path(req, action, location_constraint.as_deref(), internal_object_authorization)
        && try_owner_read_fast_path(req).await?
    {
        return Ok(());
    }
    let facts = policy_request_facts(req, action, location_constraint.as_deref())?;
    authorize_request_with_facts(req.as_dyn_mut(), &facts, internal_object_authorization, None).await
}

/// Checks whether a root/owner object read, multipart, or staged-part action can be decided
/// from a single bucket metadata snapshot without building full policy facts/conditions (only
/// when no bucket policy, no table bucket, and no table publication fence requirement exist;
/// any policy, table bucket, STS credential, probe, or error falls back to full evaluation).
fn can_take_owner_read_fast_path<R: AuthorizationRequest + ?Sized>(
    req: &R,
    action: Action,
    location_constraint: Option<&str>,
    internal_object_authorization: bool,
) -> bool {
    if internal_object_authorization
        || location_constraint.is_some()
        || req.permission_probe()
        || req.requested_retention().is_some()
    {
        return false;
    }
    let action_eligible = match action {
        Action::S3Action(
            S3Action::GetObjectAction
            | S3Action::GetIncompleteUploadAction
            | S3Action::GetObjectVersionAction
            | S3Action::GetObjectTaggingAction
            | S3Action::GetObjectVersionTaggingAction
            | S3Action::GetObjectAclAction
            | S3Action::GetObjectAttributesAction
            | S3Action::GetObjectVersionAttributesAction
            | S3Action::GetObjectRetentionAction
            | S3Action::GetObjectLegalHoldAction
            | S3Action::AbortMultipartUploadAction
            | S3Action::ListMultipartUploadPartsAction,
        ) => !super::table_data_plane::table_data_plane_content_mutation(action),
        Action::S3Action(S3Action::PutObjectAction) => {
            req.staged_multipart_part()
                && req.requested_object_tags().is_none()
                && !req.policy_headers().contains_key("x-amz-tagging")
        }
        _ => false,
    };
    if !action_eligible {
        return false;
    }
    let Some(req_info) = req.req_info() else {
        return false;
    };
    if !req_info.is_owner {
        return false;
    }
    let Some(cred) = req_info.cred.as_ref() else {
        return false;
    };
    if !cred.session_token.is_empty()
        || cred.is_temp()
        || cred.is_service_account()
        || cred
            .claims
            .as_ref()
            .is_some_and(|claims| claims.contains_key(rustfs_iam::sys::PLUGIN_ATTEMPT_CREDENTIAL_CLAIM))
    {
        return false;
    }
    let bucket = req_info.bucket.as_deref().unwrap_or_default();
    !bucket.is_empty()
        && !is_reserved_meta_bucket(bucket)
        && !crate::storage::storage_api::managed::BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
}

async fn try_owner_read_fast_path<R: AuthorizationRequest + ?Sized>(req: &R) -> S3Result<bool> {
    let req_info = req.req_info().ok_or_else(missing_req_info_error)?;
    let Some(cred) = req_info.cred.as_ref() else {
        return Ok(false);
    };
    let bucket = req_info.bucket.as_deref().unwrap_or_default();
    let store = request_object_store(req)?;
    let iam_store = request_iam_store(req)?;
    if iam_store.has_sts_account(&cred.access_key) {
        return Ok(false);
    }
    match store.get_bucket_authz_snapshot(bucket).await {
        Ok(snapshot) if !snapshot.has_policy && !snapshot.table_bucket_enabled => Ok(true),
        _ => Ok(false),
    }
}

/// Checks whether a caller may learn that the current object is absent. Only called
/// on a terminal read error, after the original object authorization succeeded.
pub(crate) fn authorize_missing_object_disclosure<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    authorize_missing_object_disclosure_erased(req.as_dyn_mut())
}

fn authorize_missing_object_disclosure_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let info = req_info_mut(req)?;
        info.object = None;
        info.version_id = None;
        info.suppress_denial_log = true;
        info.suppress_denial_audit = true;
        let mut facts = policy_request_facts(req, Action::S3Action(S3Action::ListBucketAction), None)?;
        // The caller made an object read. Only actual listings supply prefix, delimiter and max-keys.
        facts.clear_list_query();
        authorize_request_with_facts(req, &facts, false, None).await
    })
}

fn policy_request_facts<R: AuthorizationRequest + ?Sized>(
    req: &R,
    action: Action,
    location_constraint: Option<&str>,
) -> S3Result<AuthzFacts> {
    let info = req_info_ref(req)?;
    Ok(request_authz_facts(
        req,
        AuthzTarget {
            action,
            bucket: info.bucket.as_deref().unwrap_or_default(),
            object: info.object.as_deref().unwrap_or_default(),
            version_id: info.version_id.as_deref(),
            location_constraint,
        },
    ))
}

/// Returns true when `bucket` targets a reserved internal metadata bucket (`.rustfs.sys` or
/// `.minio.sys`, including sub-paths or case variants). These namespaces hold IAM records,
/// server configuration, and bucket metadata and are never an S3 resource.
pub(super) fn is_reserved_meta_bucket(bucket: &str) -> bool {
    let trimmed = bucket.trim();
    if is_meta_bucketname(trimmed) {
        return true;
    }
    let bytes = trimmed.as_bytes();
    (bytes.len() >= 11 && bytes[..11].eq_ignore_ascii_case(b".rustfs.sys"))
        || (bytes.len() >= 10 && bytes[..10].eq_ignore_ascii_case(b".minio.sys"))
}

async fn is_allowed_by_bucket_policy(
    store: &ECStore,
    cached: &mut Option<LoadedBucketPolicy>,
    args: &BucketPolicyArgs<'_>,
) -> Result<bool, StorageError> {
    if cached.is_none() {
        if !args.bucket.is_empty() {
            *cached = Some(LoadedBucketPolicy::load(store, args.bucket).await);
        } else {
            return PolicySys::try_is_allowed_for_store(store, args).await;
        }
    }
    cached.as_mut().expect("loaded above").is_allowed(store, args).await
}

fn authorize_request_with_facts<'a>(
    req: &'a mut dyn AuthorizationRequest,
    facts: &'a AuthzFacts,
    internal_object_authorization: bool,
    settings: Option<&'a BucketSettingsSnapshot>,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    Box::pin(with_request_root_credentials(req.server_context().cloned(), async move {
        let action = facts.action();
        let req_info = req.req_info().ok_or_else(missing_req_info_error)?;
        let cred = req_info.cred.clone();
        let is_owner = req_info.is_owner;
        let bucket = req_info.bucket.clone().unwrap_or_default();
        let object = req_info.object.clone().unwrap_or_default();
        let version_id = req_info.version_id.clone();
        let quiet_denial = req_info.suppress_denial_log;
        let suppress_denial_audit = req_info.suppress_denial_audit;
        let denial = DenialContext {
            quiet: quiet_denial,
            suppress_audit: suppress_denial_audit,
            auditor: DenialAuditor::global(),
            bucket: bucket.as_str(),
            object: object.as_str(),
            version_id: version_id.as_deref(),
            account: cred.as_ref().map(|c| c.access_key.as_str()),
            is_owner,
        };

        // Reserved system buckets hold IAM, configuration, and bucket metadata and are never an S3
        // resource, even for the owner. Callers that derive the bucket outside the gateway path parser
        // (admin routes, alternate protocols) reach this gate directly, where wildcard resource
        // policies (`arn:aws:s3:::*`) would otherwise match them.
        if is_reserved_meta_bucket(bucket.as_str()) {
            return Err(denial.deny(req, "reserved_bucket", action));
        }

        if crate::storage::storage_api::managed::BucketMetadata::is_canonical_vector_storage_bucket_id(bucket.as_str()) {
            return Err(denial.deny(req, "managed_bucket_requires_managed_access", action));
        }

        let store = request_object_store(req)?;

        if let Some(cred) = &cred {
            let iam_store = request_iam_store(req)?;

            let principal = request_principal(req, cred).with_owner(is_owner);
            let mut conditions = authorization_conditions_with_internal(req, &principal, facts, internal_object_authorization)?;

            let action_args = build_args(&principal, facts, &conditions);
            let prepared = iam_store.prepare_auth(&action_args).await;
            let needs_tag_from_iam = prepared.needs_existing_object_tag;

            let deny_accounts = bucket_policy_deny_accounts(cred);
            let mut cached_bucket_policy = match settings {
                Some(snapshot) => Some(
                    snapshot
                        .policy_for_authorization(&store, &bucket)
                        .map_err(|_| s3_error!(ServiceUnavailable, "bucket policy unavailable"))?
                        .cloned()
                        .map_or(LoadedBucketPolicy::Missing, LoadedBucketPolicy::Present),
                ),
                None => None,
            };
            let bucket_tag_hint = if !bucket.is_empty() && !object.is_empty() {
                let (hint, loaded) = load_bucket_policy_and_tag_hint(store.as_ref(), bucket.as_str(), action).await;
                cached_bucket_policy = Some(loaded);
                Some(hint)
            } else {
                None
            };
            let mut needs_tag_from_bucket = false;
            if let Some(hint) = bucket_tag_hint.as_ref() {
                // Check the same accounts as the explicit-Deny gate below so a tag-conditioned Deny
                // naming the parent user loads object tags before evaluation.
                for &account in &deny_accounts {
                    let bucket_args = BucketPolicyArgs {
                        bucket: bucket.as_str(),
                        action,
                        is_owner,
                        account,
                        groups: &cred.groups,
                        conditions: &conditions,
                        object: object.as_str(),
                    };
                    if bucket_policy_needs_existing_object_tag_from_hint(hint, &bucket_args).await {
                        needs_tag_from_bucket = true;
                        break;
                    }
                }
            }

            let needs_tag = needs_tag_from_iam || needs_tag_from_bucket;
            if needs_tag {
                tracing::debug!(
                    event = EVENT_OBJECT_TAG_AUTHORIZATION,
                    component = LOG_COMPONENT_ACCESS,
                    subsystem = LOG_SUBSYSTEM_AUTHORIZATION,
                    anonymous = false,
                    bucket = %bucket,
                    ?action,
                    needs_tag_from_iam,
                    needs_tag_from_bucket,
                    "Object tag authorization conditions required"
                );
            }
            maybe_merge_object_tag_conditions(
                req,
                action,
                bucket.as_str(),
                object.as_str(),
                version_id.as_deref(),
                &mut conditions,
                needs_tag,
            )
            .await?;
            let needs_sse_from_iam = {
                let sse_args = build_args(&principal, facts, &conditions);
                prepared.needs_multipart_sse_conditions_for_args(&sse_args).await
            };
            let mut needs_sse_from_bucket = false;
            if cached_bucket_policy.is_some() {
                for &account in &deny_accounts {
                    let bucket_args = BucketPolicyArgs {
                        bucket: bucket.as_str(),
                        action,
                        is_owner,
                        account,
                        groups: &cred.groups,
                        conditions: &conditions,
                        object: object.as_str(),
                    };
                    if loaded_bucket_policy_needs_multipart_sse(&cached_bucket_policy, &bucket_args).await {
                        needs_sse_from_bucket = true;
                        break;
                    }
                }
            }
            maybe_merge_multipart_sse_conditions(
                req,
                action,
                bucket.as_str(),
                object.as_str(),
                &mut conditions,
                needs_sse_from_iam || needs_sse_from_bucket,
            )
            .await?;
            let bucket_name = bucket.as_str();

            let check_explicit_iam_deny = prepared.combined_policy_for_view().is_some();

            let probe_bucket_policy = if req.permission_probe() && !bucket.is_empty() {
                if cached_bucket_policy.is_none() {
                    cached_bucket_policy = Some(LoadedBucketPolicy::load(store.as_ref(), &bucket).await);
                }
                match cached_bucket_policy.as_ref().expect("loaded above") {
                    LoadedBucketPolicy::Present(policy) => Some(policy.clone()),
                    LoadedBucketPolicy::Missing => None,
                    LoadedBucketPolicy::Error(Some(error)) if is_err_bucket_not_found(error) => None,
                    LoadedBucketPolicy::Error(_) => {
                        return Err(rustfs_s3_types::s3_error!(NotImplemented, "permission query is unavailable"));
                    }
                }
            } else {
                None
            };
            if req.permission_probe() {
                use rustfs_policy::policy::probe::{PROBE_EXISTING_TAGS_RESOLVED, bucket_policy_probe_decision};
                if needs_tag {
                    conditions.insert(PROBE_EXISTING_TAGS_RESOLVED.to_owned(), vec!["true".to_owned()]);
                }
                let args = build_args(&principal, facts, &conditions);
                let bucket_args = BucketPolicyArgs {
                    bucket: bucket.as_str(),
                    action,
                    is_owner,
                    account: &cred.access_key,
                    groups: &cred.groups,
                    conditions: &conditions,
                    object: object.as_str(),
                };
                let guard = if owner_can_bypass_policy_deny(is_owner, &action) {
                    Some(true)
                } else if let Some(policy) = &probe_bucket_policy {
                    let mut combined = Some(true);
                    for &account in &deny_accounts {
                        match bucket_policy_probe_decision(
                            policy,
                            &BucketPolicyArgs {
                                is_owner: true,
                                account,
                                ..bucket_args.clone()
                            },
                        )
                        .await
                        {
                            Some(false) => {
                                combined = Some(false);
                                break;
                            }
                            None => combined = None,
                            Some(true) => {}
                        }
                    }
                    combined
                } else {
                    Some(true)
                };
                if guard.is_none() {
                    return Err(rustfs_s3_types::s3_error!(NotImplemented, "permission query lacks operation facts"));
                }
                if guard != Some(false) && prepared.has_unknown_probe_conditions(&args).await {
                    let fallback = if let Some(policy) = &probe_bucket_policy {
                        bucket_policy_probe_decision(policy, &bucket_args).await
                    } else {
                        Some(is_owner)
                    };
                    let iam_deny_known_absent = if check_explicit_iam_deny {
                        let mut deny_args = args.clone();
                        deny_args.deny_only = true;
                        prepared.probe_decision(&deny_args).await == Some(true)
                    } else {
                        true
                    };
                    if !prepared.permits_bucket_policy_probe_fallback() || fallback != Some(true) || !iam_deny_known_absent {
                        return Err(rustfs_s3_types::s3_error!(NotImplemented, "permission query lacks operation facts"));
                    }
                }
            }

            // Per AWS S3: root can always perform GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy
            // even if bucket policy explicitly denies. Other actions (ListBucket, GetObject, etc.) are
            // subject to bucket policy Deny for root as well. See: repost.aws/knowledge-center/s3-accidentally-denied-access
            // Here "owner" means root or credentials whose parent_user is root (e.g. Console admin via STS).
            let owner_can_bypass_deny = owner_can_bypass_policy_deny(is_owner, &action);
            if !bucket_name.is_empty() && !owner_can_bypass_deny {
                // A bucket-policy Deny naming a user also binds their STS sessions and service accounts.
                for &account in &deny_accounts {
                    if !is_allowed_by_bucket_policy(
                        store.as_ref(),
                        &mut cached_bucket_policy,
                        &BucketPolicyArgs {
                            bucket: bucket_name,
                            action,
                            // Early explicit-deny gate for bucket policy: use owner short-circuit path so
                            // deny statements are enforced before IAM/bucket allow fallback evaluation.
                            is_owner: true,
                            account,
                            groups: &cred.groups,
                            conditions: &conditions,
                            object: object.as_str(),
                        },
                    )
                    .await
                    .map_err(ApiError::from)?
                    {
                        return Err(denial.deny(req, "bucket_policy_explicit_deny", action));
                    }
                }
            }

            let probe_evaluation_conditions = if req.permission_probe() {
                use rustfs_policy::policy::probe::{
                    PROBE_COPY_SOURCE_KNOWN, PROBE_EXISTING_TAGS_RESOLVED, PROBE_IF_MATCH_KNOWN, PROBE_IF_NONE_MATCH_KNOWN,
                    PROBE_RETENTION_FACTS_KNOWN,
                };
                let mut values = conditions.clone();
                let original_values = base_conditions(&principal, facts);
                for marker in [
                    PROBE_EXISTING_TAGS_RESOLVED,
                    PROBE_RETENTION_FACTS_KNOWN,
                    PROBE_COPY_SOURCE_KNOWN,
                    PROBE_IF_MATCH_KNOWN,
                    PROBE_IF_NONE_MATCH_KNOWN,
                ] {
                    values.remove(marker);
                    if let Some(value) = original_values.get(marker) {
                        values.insert(marker.to_owned(), value.clone());
                    }
                }
                Some(values)
            } else {
                None
            };
            let evaluation_conditions = probe_evaluation_conditions.as_ref().unwrap_or(&conditions);
            let iam_allowed = {
                let mut final_args = build_args(&principal, facts, evaluation_conditions);
                let bucket_tags = settings
                    .filter(|_| prepared.uses_opa())
                    .map(BucketSettingsSnapshot::tags_for_authorization)
                    .transpose()
                    .map_err(|_| s3_error!(ServiceUnavailable, "bucket tags unavailable"))?;
                let allowed = iam_store
                    .try_eval_prepared_with_bucket_tags(&prepared, &final_args, bucket_tags.as_ref())
                    .await
                    .map_err(iam_authorization_error)?;
                if !allowed && check_explicit_iam_deny {
                    // Only an implicit IAM denial may fall back to a bucket policy Allow.
                    final_args.deny_only = true;
                    if !iam_store
                        .try_eval_prepared_with_bucket_tags(&prepared, &final_args, bucket_tags.as_ref())
                        .await
                        .map_err(iam_authorization_error)?
                    {
                        return Err(denial.deny(req, "iam_explicit_deny", action));
                    }
                }
                allowed
            };

            if iam_allowed {
                if !internal_object_authorization && req.evaluates_table_data_plane() {
                    authorize_table_data_plane_if_needed(
                        req,
                        action,
                        bucket.as_str(),
                        object.as_str(),
                        cred,
                        is_owner,
                        TablePermissionConditions {
                            evaluation: evaluation_conditions,
                            probe: Some(&conditions),
                        },
                    )
                    .await?;
                }
                return Ok(());
            }

            if action == Action::S3Action(S3Action::ListAllMyBucketsAction) {
                denial.log("iam_implicit_deny", action);
                return Err(ApiError::access_denied().into());
            }

            if req.permission_probe()
                && let Some(policy) = &probe_bucket_policy
            {
                use rustfs_policy::policy::probe::bucket_policy_probe_decision;
                if bucket_policy_probe_decision(
                    policy,
                    &BucketPolicyArgs {
                        bucket: bucket.as_str(),
                        action,
                        is_owner,
                        account: &cred.access_key,
                        groups: &cred.groups,
                        conditions: &conditions,
                        object: object.as_str(),
                    },
                )
                .await
                .is_none()
                {
                    return Err(rustfs_s3_types::s3_error!(NotImplemented, "permission query lacks operation facts"));
                }
            }

            let policy_allowed_fallback = is_allowed_by_bucket_policy(
                store.as_ref(),
                &mut cached_bucket_policy,
                &BucketPolicyArgs {
                    bucket: bucket.as_str(),
                    action,
                    is_owner,
                    account: &cred.access_key,
                    groups: &cred.groups,
                    conditions: evaluation_conditions,
                    object: object.as_str(),
                },
            )
            .await
            .map_err(ApiError::from)?;

            if policy_allowed_fallback {
                if !internal_object_authorization && req.evaluates_table_data_plane() {
                    authorize_table_data_plane_if_needed(
                        req,
                        action,
                        bucket.as_str(),
                        object.as_str(),
                        cred,
                        is_owner,
                        TablePermissionConditions {
                            evaluation: evaluation_conditions,
                            probe: Some(&conditions),
                        },
                    )
                    .await?;
                }
                return Ok(());
            }
        } else {
            let default_cred = rustfs_credentials::Credentials::default();
            let principal = request_principal(req, &default_cred);
            let mut conditions = authorization_conditions_with_internal(req, &principal, facts, internal_object_authorization)?;

            let no_groups: Option<Vec<String>> = None;
            let mut cached_bucket_policy: Option<LoadedBucketPolicy> = None;
            let bucket_tag_hint = if !bucket.is_empty() && !object.is_empty() {
                let (hint, loaded) = load_bucket_policy_and_tag_hint(store.as_ref(), bucket.as_str(), action).await;
                cached_bucket_policy = Some(loaded);
                Some(hint)
            } else {
                None
            };
            let needs_tag_from_bucket = if let Some(hint) = bucket_tag_hint.as_ref() {
                let bucket_args = BucketPolicyArgs {
                    bucket: bucket.as_str(),
                    action,
                    is_owner: false,
                    account: "",
                    groups: &no_groups,
                    conditions: &conditions,
                    object: object.as_str(),
                };
                bucket_policy_needs_existing_object_tag_from_hint(hint, &bucket_args).await
            } else {
                false
            };
            if needs_tag_from_bucket {
                tracing::debug!(
                    event = EVENT_OBJECT_TAG_AUTHORIZATION,
                    component = LOG_COMPONENT_ACCESS,
                    subsystem = LOG_SUBSYSTEM_AUTHORIZATION,
                    anonymous = true,
                    bucket = %bucket,
                    ?action,
                    "Object tag authorization conditions required"
                );
            }
            maybe_merge_object_tag_conditions(
                req,
                action,
                bucket.as_str(),
                object.as_str(),
                version_id.as_deref(),
                &mut conditions,
                needs_tag_from_bucket,
            )
            .await?;
            let needs_sse_from_bucket = if cached_bucket_policy.is_some() {
                let bucket_args = BucketPolicyArgs {
                    bucket: bucket.as_str(),
                    action,
                    is_owner: false,
                    account: "",
                    groups: &no_groups,
                    conditions: &conditions,
                    object: object.as_str(),
                };
                loaded_bucket_policy_needs_multipart_sse(&cached_bucket_policy, &bucket_args).await
            } else {
                false
            };
            maybe_merge_multipart_sse_conditions(
                req,
                action,
                bucket.as_str(),
                object.as_str(),
                &mut conditions,
                needs_sse_from_bucket,
            )
            .await?;
            let bucket_name = bucket.as_str();

            if !bucket_name.is_empty()
                && !is_allowed_by_bucket_policy(
                    store.as_ref(),
                    &mut cached_bucket_policy,
                    &BucketPolicyArgs {
                        bucket: bucket_name,
                        action,
                        // Early explicit-deny gate for bucket policy in anonymous path.
                        is_owner: true,
                        account: "",
                        groups: &None,
                        conditions: &conditions,
                        object: object.as_str(),
                    },
                )
                .await
                .map_err(ApiError::from)?
            {
                return Err(denial.deny(req, "bucket_policy_explicit_deny", action));
            }

            if action != Action::S3Action(S3Action::ListAllMyBucketsAction) {
                let policy_allowed = is_allowed_by_bucket_policy(
                    store.as_ref(),
                    &mut cached_bucket_policy,
                    &BucketPolicyArgs {
                        bucket: bucket.as_str(),
                        action,
                        is_owner: false,
                        account: "",
                        groups: &None,
                        conditions: &conditions,
                        object: object.as_str(),
                    },
                )
                .await
                .map_err(ApiError::from)?;

                // A bucket policy granting s3:ListBucket also covers listing versions.
                // Keep this compatibility fallback inside the same public-access gate.
                let policy_allowed = policy_allowed
                    || (action == Action::S3Action(S3Action::ListBucketVersionsAction)
                        && is_allowed_by_bucket_policy(
                            store.as_ref(),
                            &mut cached_bucket_policy,
                            &BucketPolicyArgs {
                                bucket: bucket.as_str(),
                                action: Action::S3Action(S3Action::ListBucketAction),
                                is_owner: false,
                                account: "",
                                groups: &None,
                                conditions: &conditions,
                                object: "",
                            },
                        )
                        .await
                        .map_err(ApiError::from)?);

                if policy_allowed {
                    if req.evaluates_table_data_plane() {
                        deny_anonymous_table_data_plane_if_needed(req, action, bucket.as_str(), object.as_str()).await?;
                    }
                    // RestrictPublicBuckets: when true, deny public access even if bucket policy allows it.
                    match store.restricts_public_bucket_access(bucket_name).await {
                        Ok(true) => return Err(denial.deny(req, "restrict_public_buckets", action)),
                        Ok(false) => {}
                        Err(StorageError::ConfigNotFound) => {}
                        Err(_) => {
                            return Err(denial.deny(req, "public_access_block_unavailable", action));
                        }
                    }
                    return Ok(());
                }
            }
        }

        Err(denial.deny(req, "no_policy_allows_action", action))
    }))
}

// Multipart parts are staged and become visible only after CompleteMultipartUpload,
// which uses the normal publication-fenced authorization path.
/// Authorizes `s3:PutObject` for one staged multipart part: the part creates no object, and the
/// staged-part marker is set only for this decision.
pub(crate) async fn authorize_staged_multipart_part<R: AuthorizationRequest + ?Sized>(req: &mut R) -> S3Result<()> {
    req.set_staged_multipart_part(true);
    let result = authorize_request(req, Action::S3Action(S3Action::PutObjectAction)).await;
    req.set_staged_multipart_part(false);
    result
}

#[cfg(test)]
mod owner_fast_path_tests {
    use super::{Action, AuthorizationRequest, S3Action, can_take_owner_read_fast_path};
    use crate::storage::authorization::tests::fixture::request;
    use crate::storage::req_info::ReqInfo;
    use crate::storage::request_markers::{RequestedObjectLockRetention, RequestedObjectTags};
    use http::{HeaderValue, Method};
    use rustfs_credentials::Credentials;

    fn owner_req(bucket: &str, query: Option<&str>) -> crate::app::RequestEnvelope {
        let uri = match query {
            Some(q) => format!("/{bucket}/key?{q}"),
            None => format!("/{bucket}/key"),
        };
        request(Method::GET)
            .uri(&uri)
            .extension(ReqInfo {
                cred: Some(Credentials {
                    access_key: "owner-key".to_owned(),
                    ..Default::default()
                }),
                is_owner: true,
                bucket: Some(bucket.to_owned()),
                object: Some("key".to_owned()),
                ..Default::default()
            })
            .build()
    }

    #[test]
    fn owner_fast_path_admits_query_reads_multipart_and_staged_parts_only_when_safe() {
        let req_with_query = owner_req("ordinary-bucket", Some("partNumber=1&uploadId=u1"));
        for action in [
            S3Action::GetObjectAction,
            S3Action::GetObjectVersionAction,
            S3Action::GetObjectTaggingAction,
            S3Action::GetObjectVersionTaggingAction,
            S3Action::GetObjectAclAction,
            S3Action::GetObjectAttributesAction,
            S3Action::GetObjectVersionAttributesAction,
            S3Action::GetObjectRetentionAction,
            S3Action::GetObjectLegalHoldAction,
            S3Action::AbortMultipartUploadAction,
            S3Action::ListMultipartUploadPartsAction,
        ] {
            assert!(
                can_take_owner_read_fast_path(&req_with_query, Action::S3Action(action), None, false),
                "expected fast path for {action:?}"
            );
        }

        // Unstaged PutObject requires table-bucket publication fencing on non-lockless buckets.
        assert!(!can_take_owner_read_fast_path(
            &req_with_query,
            Action::S3Action(S3Action::PutObjectAction),
            None,
            false
        ));

        // Staged multipart part PutObject is eligible only when no x-amz-tagging header is present.
        let mut staged_req = owner_req("ordinary-bucket", Some("partNumber=1&uploadId=u1"));
        staged_req.set_staged_multipart_part(true);
        assert!(can_take_owner_read_fast_path(
            &staged_req,
            Action::S3Action(S3Action::PutObjectAction),
            None,
            false
        ));
        staged_req
            .headers_mut()
            .insert("x-amz-tagging", HeaderValue::from_static("k=v"));
        assert!(!can_take_owner_read_fast_path(
            &staged_req,
            Action::S3Action(S3Action::PutObjectAction),
            None,
            false
        ));

        let mut tagged_staged_req = owner_req("ordinary-bucket", Some("partNumber=1&uploadId=u1"));
        tagged_staged_req.set_staged_multipart_part(true);
        tagged_staged_req.install_requested_object_tags(RequestedObjectTags(vec![("k".to_owned(), "v".to_owned())]));
        assert!(!can_take_owner_read_fast_path(
            &tagged_staged_req,
            Action::S3Action(S3Action::PutObjectAction),
            None,
            false
        ));

        let mut retention_req = owner_req("ordinary-bucket", None);
        retention_req.install_requested_retention(RequestedObjectLockRetention {
            mode: Some("GOVERNANCE".to_owned()),
            retain_until: None,
        });
        assert!(!can_take_owner_read_fast_path(
            &retention_req,
            Action::S3Action(S3Action::GetObjectAction),
            None,
            false
        ));

        // Reserved and canonical S3 Vectors storage buckets must never take the owner fast path,
        // while pre-existing non-canonical `rustfs-v-*` general S3 buckets retain it.
        let legacy_general = owner_req("rustfs-v-legacy-general", None);
        assert!(can_take_owner_read_fast_path(
            &legacy_general,
            Action::S3Action(S3Action::GetObjectAction),
            None,
            false
        ));
        let vector_bucket = "rustfs-v-0123456789abcdef0123456789abcdef";
        for forbidden_bucket in [".rustfs.sys", ".minio.sys", vector_bucket] {
            let mut forbidden = owner_req(forbidden_bucket, Some("partNumber=1&uploadId=u1"));
            for action in [
                S3Action::GetObjectAction,
                S3Action::GetObjectVersionAction,
                S3Action::GetObjectTaggingAction,
                S3Action::GetObjectVersionTaggingAction,
                S3Action::GetObjectAclAction,
                S3Action::GetObjectAttributesAction,
                S3Action::GetObjectVersionAttributesAction,
                S3Action::GetObjectRetentionAction,
                S3Action::GetObjectLegalHoldAction,
                S3Action::AbortMultipartUploadAction,
                S3Action::ListMultipartUploadPartsAction,
            ] {
                assert!(!can_take_owner_read_fast_path(&forbidden, Action::S3Action(action), None, false));
            }
            forbidden.set_staged_multipart_part(true);
            assert!(!can_take_owner_read_fast_path(
                &forbidden,
                Action::S3Action(S3Action::PutObjectAction),
                None,
                false
            ));
        }
    }
}
