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

//! The condition values a policy decision evaluates, built from one request.
//!
//! Responsible for: the request facts and principal of a decision, the condition map built
//! from them (request object tags, object lock retention, copy source, permission-probe fact
//! markers), the existing-object-tag conditions fetched when a policy needs them
//! ([`ObjectTagConditions`]), and the resource-free condition values of a decision that names
//! no bucket.
//! Not responsible for: evaluating a policy (`decision`), or the request facts themselves
//! (`crate::auth::facts`).
//! Upstream: `decision` and `discovery`. Downstream: `crate::auth::facts`, the bucket policy
//! system, and the object store's tag metadata.

use super::{AuthorizationRequest, request_object_store};
use crate::auth::facts::{AuthzFacts, AuthzPrincipal, AuthzTarget, base_conditions, build_conditions, forward_secret_headers};
use crate::auth::{OBJECT_CREATION_OPERATION_CONDITION, OBJECT_LOCK_REMAINING_RETENTION_DAYS_CONDITION};
use crate::storage::request_markers::{
    MultipartSseOperation, PermissionProbeRequestFact, RequestedCopySource, RequestedObjectLegalHold,
    RequestedObjectLockRetainUntil, RequestedObjectTags,
};
use crate::storage::storage_api::ecfs_consumer::StorageObjectOptions;
use crate::storage::storage_api::ecfs_consumer::contract::multipart::MultipartOperations as _;
use crate::storage::storage_api::ecfs_consumer::contract::object::ObjectOperations as _;
use crate::storage::storage_api::runtime_sources_consumer::{ServerContextSlot, runtime_sources};
use crate::storage::{
    ECStore, StorageError, decode_tags_to_map, is_err_bucket_not_found, is_err_object_not_found, is_err_version_not_found,
};
use http::HeaderMap;
use metrics::counter;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_policy::policy::{
    BucketPolicy, BucketPolicyArgs, bucket_policy_needs_existing_object_tag_for_args,
    bucket_policy_needs_multipart_sse_conditions_for_args, bucket_policy_uses_existing_object_tag_conditions,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use std::collections::HashMap;
use std::sync::Arc;
use time::OffsetDateTime;

#[derive(Clone, Debug)]
pub(crate) struct ObjectTagConditions {
    pub(crate) bucket: String,
    pub(crate) object: String,
    pub(crate) version_id: Option<String>,
    pub(crate) values: HashMap<String, Vec<String>>,
}

impl ObjectTagConditions {
    pub(crate) fn new(bucket: &str, object: &str, version_id: Option<&str>, values: HashMap<String, Vec<String>>) -> Self {
        Self {
            bucket: bucket.to_string(),
            object: object.to_string(),
            version_id: version_id.map(str::to_string),
            values,
        }
    }

    pub(crate) fn matches(&self, bucket: &str, object: &str, version_id: Option<&str>) -> bool {
        self.bucket == bucket && self.object == object && self.version_id.as_deref() == version_id
    }
}

/// The managed SSE condition values stored on one multipart upload, used by
/// `UploadPart`, `UploadPartCopy` and `CompleteMultipartUpload` decisions.
#[derive(Clone, Debug)]
pub(crate) struct MultipartSseConditions {
    bucket: String,
    object: String,
    upload_id: String,
    values: HashMap<String, Vec<String>>,
}

impl MultipartSseConditions {
    pub(crate) fn new(bucket: &str, object: &str, upload_id: &str, values: HashMap<String, Vec<String>>) -> Self {
        Self {
            bucket: bucket.to_string(),
            object: object.to_string(),
            upload_id: upload_id.to_string(),
            values,
        }
    }

    pub(crate) fn matches(&self, bucket: &str, object: &str, upload_id: &str) -> bool {
        self.bucket == bucket && self.object == object && self.upload_id == upload_id
    }
}

/// True when the bucket policy may evaluate `s3:ExistingObjectTag` for this request (statement
/// matches principal/action/resource and conditions reference ExistingObjectTag keys).
pub(crate) enum BucketPolicyExistingObjectTagHint {
    NoTagRequirement,
    ConservativeTagRequired,
    Parsed(BucketPolicy),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BucketPolicyRawLoadErrorKind {
    PolicyMissing,
    BucketMissing,
    Other,
}

pub(crate) fn classify_bucket_policy_raw_load_error(err: &StorageError) -> BucketPolicyRawLoadErrorKind {
    if err == &StorageError::ConfigNotFound {
        BucketPolicyRawLoadErrorKind::PolicyMissing
    } else if is_err_bucket_not_found(err) {
        BucketPolicyRawLoadErrorKind::BucketMissing
    } else {
        BucketPolicyRawLoadErrorKind::Other
    }
}

/// Cached outcome of a single `store.get_bucket_policy(bucket)` lookup within one authorization decision.
pub(crate) enum LoadedBucketPolicy {
    Present(BucketPolicy),
    Missing,
    Error(Option<StorageError>),
}

impl LoadedBucketPolicy {
    pub(crate) async fn load(store: &ECStore, bucket: &str) -> Self {
        match store.get_bucket_policy(bucket).await {
            Ok((policy, _)) => Self::Present(policy),
            Err(StorageError::ConfigNotFound) => Self::Missing,
            Err(err) => Self::Error(Some(err)),
        }
    }

    pub(crate) async fn is_allowed(&mut self, store: &ECStore, args: &BucketPolicyArgs<'_>) -> Result<bool, StorageError> {
        match self {
            Self::Present(policy) => Ok(policy.is_allowed(args).await),
            Self::Missing => Ok(args.is_owner),
            Self::Error(err_slot) => {
                if let Some(err) = err_slot.take() {
                    Err(err)
                } else {
                    match store.get_bucket_policy(args.bucket).await {
                        Ok((policy, _)) => Ok(policy.is_allowed(args).await),
                        Err(StorageError::ConfigNotFound) => Ok(args.is_owner),
                        Err(err) => Err(err),
                    }
                }
            }
        }
    }
}

/// Reuse the parsed bucket metadata policy for ExistingObjectTag hint checks.
#[cfg(test)]
pub(crate) async fn load_bucket_policy_existing_object_tag_hint(
    store: &ECStore,
    bucket: &str,
    action: Action,
) -> BucketPolicyExistingObjectTagHint {
    load_bucket_policy_and_tag_hint(store, bucket, action).await.0
}

pub(crate) async fn load_bucket_policy_and_tag_hint(
    store: &ECStore,
    bucket: &str,
    action: Action,
) -> (BucketPolicyExistingObjectTagHint, LoadedBucketPolicy) {
    let (policy, _) = match store.get_bucket_policy(bucket).await {
        Ok(v) => v,
        Err(err) => {
            return match classify_bucket_policy_raw_load_error(&err) {
                BucketPolicyRawLoadErrorKind::PolicyMissing => {
                    tracing::debug!(
                        bucket = %bucket,
                        ?action,
                        "bucket policy not configured while checking ExistingObjectTag hint; treating as no tag requirement"
                    );
                    (BucketPolicyExistingObjectTagHint::NoTagRequirement, LoadedBucketPolicy::Missing)
                }
                BucketPolicyRawLoadErrorKind::BucketMissing => {
                    tracing::debug!(
                        bucket = %bucket,
                        ?action,
                        error = %err,
                        "bucket missing while checking ExistingObjectTag hint; treating as no tag requirement"
                    );
                    (BucketPolicyExistingObjectTagHint::NoTagRequirement, LoadedBucketPolicy::Error(Some(err)))
                }
                BucketPolicyRawLoadErrorKind::Other => {
                    tracing::warn!(
                        bucket = %bucket,
                        ?action,
                        error = %err,
                        "failed to load bucket policy while checking ExistingObjectTag hint; conservatively enabling tag fetch"
                    );
                    (
                        BucketPolicyExistingObjectTagHint::ConservativeTagRequired,
                        LoadedBucketPolicy::Error(Some(err)),
                    )
                }
            };
        }
    };
    let hint = if bucket_policy_uses_existing_object_tag_conditions(&policy) {
        BucketPolicyExistingObjectTagHint::Parsed(policy.clone())
    } else {
        BucketPolicyExistingObjectTagHint::NoTagRequirement
    };
    (hint, LoadedBucketPolicy::Present(policy))
}

pub(crate) async fn bucket_policy_needs_existing_object_tag_from_hint(
    hint: &BucketPolicyExistingObjectTagHint,
    args: &BucketPolicyArgs<'_>,
) -> bool {
    match hint {
        BucketPolicyExistingObjectTagHint::NoTagRequirement => false,
        BucketPolicyExistingObjectTagHint::ConservativeTagRequired => true,
        BucketPolicyExistingObjectTagHint::Parsed(policy) => bucket_policy_needs_existing_object_tag_for_args(policy, args).await,
    }
}

fn merge_object_tag_conditions(conditions: &mut HashMap<String, Vec<String>>, tags: &HashMap<String, Vec<String>>) {
    for (k, v) in tags {
        conditions
            .entry(k.clone())
            .and_modify(|existing| existing.extend(v.iter().cloned()))
            .or_insert_with(|| v.clone());
    }
}

fn action_tag_metric_label(action: &Action) -> &'static str {
    match action {
        Action::S3Action(S3Action::GetObjectAction) => "get_object",
        Action::S3Action(S3Action::GetIncompleteUploadAction) => "get_incomplete_upload",
        Action::S3Action(S3Action::GetObjectAttributesAction) => "get_object_attributes",
        Action::S3Action(S3Action::GetObjectVersionAction) => "get_object_version",
        Action::S3Action(S3Action::GetObjectVersionAclAction) => "get_object_version_acl",
        Action::S3Action(S3Action::GetObjectAclAction) => "get_object_acl",
        Action::S3Action(S3Action::GetObjectVersionAttributesAction) => "get_object_version_attributes",
        Action::S3Action(S3Action::GetObjectTaggingAction) => "get_object_tagging",
        Action::S3Action(S3Action::DeleteObjectAction) => "delete_object",
        Action::S3Action(S3Action::DeleteObjectVersionAction) => "delete_object_version",
        Action::S3Action(S3Action::DeleteObjectTaggingAction) => "delete_object_tagging",
        Action::S3Action(S3Action::PutObjectTaggingAction) => "put_object_tagging",
        _ => "authorize",
    }
}

pub(crate) fn merge_request_object_tag_conditions(
    action: Action,
    headers: &HeaderMap,
    conditions: &mut HashMap<String, Vec<String>>,
) -> S3Result<()> {
    if !matches!(
        action,
        Action::S3Action(S3Action::PutObjectAction | S3Action::PutObjectTaggingAction | S3Action::ReplicateTagsAction)
    ) {
        return Ok(());
    }

    let mut values = headers.get_all("x-amz-tagging").iter();
    let Some(first) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidTag,
            "Multiple x-amz-tagging headers are not allowed".to_string(),
        ));
    }
    let tagging = first
        .to_str()
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidTag, "The Tagging header contains invalid UTF-8".to_string()))?;

    let mut tag_keys = Vec::new();
    for tag in crate::storage::s3_api::tagging::parse_object_tag_header(tagging)? {
        let Some(key) = tag.key else {
            continue;
        };
        let Some(value) = tag.value else {
            continue;
        };
        tag_keys.push(key.clone());
        conditions.entry(format!("RequestObjectTag/{key}")).or_default().push(value);
    }
    conditions.insert("RequestObjectTagKeys".to_string(), tag_keys);
    Ok(())
}

/// Builds [`AuthzFacts`] for `req` while honoring `PostObject`'s form-only authentication
/// boundary: `PostObject` requests unconditionally force `raw_query = None`, `s3:authType = "POST"`,
/// and `s3:signatureversion = None` over `req.policy_headers()`, while non-`PostObject` requests
/// never classify `multipart/form-data` or bare `Action` wire headers as `POST` or `STS`.
fn post_aware_authz_facts<R: AuthorizationRequest + ?Sized>(
    req: &R,
    mut target: AuthzTarget<'_>,
    raw_query: Option<&str>,
) -> AuthzFacts {
    if target.action != Action::S3Action(S3Action::CreateBucketAction) {
        target.location_constraint = None;
    }
    let is_post = req.is_post_object();
    let (method, raw_query) = if is_post {
        (http::Method::POST, None)
    } else {
        (http::Method::GET, raw_query)
    };
    let facts = AuthzFacts::from_request_parts_with_method(
        Some(&method),
        req.policy_headers(),
        raw_query,
        req.remote_addr(),
        req.client_info(),
        target,
        OffsetDateTime::now_utc(),
    )
    .without_s3_header_sts();
    let facts = if is_post {
        facts.with_post_object_authentication()
    } else {
        facts
    };
    facts
        .with_caller_authentication(if req.permission_probe() {
            req.permission_probe_caller_authentication()
        } else {
            None
        })
        .with_planned_auth_type(if req.permission_probe() {
            req.permission_probe_auth_type()
        } else {
            None
        })
}

/// Forwards legacy secret headers into `conditions` only for requests whose wire HTTP headers
/// participate in authentication; browser `PostObject` uploads authenticate multipart form
/// fields only, so unsigned wire `Authorization`, `x-amz-security-token`, and customer-key
/// headers must never enter policy or OPA condition inputs.
fn forward_authenticated_secret_headers<R: AuthorizationRequest + ?Sized>(
    req: &R,
    conditions: &mut HashMap<String, Vec<String>>,
) {
    if !req.is_post_object() {
        forward_secret_headers(req.headers(), conditions);
    }
}

/// The request facts of `req` for an authorization decision about `target`, read now.
pub(crate) fn request_authz_facts<R: AuthorizationRequest + ?Sized>(req: &R, target: AuthzTarget<'_>) -> AuthzFacts {
    post_aware_authz_facts(req, target, req.uri().query())
}

pub(crate) fn request_principal<'a, R: AuthorizationRequest + ?Sized>(
    req: &R,
    cred: &'a rustfs_credentials::Credentials,
) -> AuthzPrincipal<'a> {
    let slot = req.server_context();
    let root = request_root_access_key(slot);
    let principal =
        AuthzPrincipal::with_session_presence(cred, &root, req.req_info().and_then(|info| info.keystone_session_present));
    let Some(slot) = slot else {
        return principal;
    };
    // An empty group set on this server must not fall back to the ambient IAM.
    principal.with_live_groups(|user| {
        if user.is_empty() {
            return Vec::new();
        }
        slot.installed_app_context()
            .map(|context| context.iam())
            .filter(|iam| iam.is_ready())
            .map(|iam| iam.handle().user_group_memberships(user))
            .unwrap_or_default()
    })
}

fn request_root_credentials(slot: Option<&Arc<ServerContextSlot>>) -> Option<rustfs_credentials::Credentials> {
    match slot {
        Some(slot) => slot
            .installed_app_context()
            .and_then(|context| context.action_credentials().get()),
        None => runtime_sources::current_action_credentials(),
    }
}

/// The root access key a principal is compared against to be the `Account`.
pub(crate) fn request_root_access_key(slot: Option<&Arc<ServerContextSlot>>) -> String {
    request_root_credentials(slot).map(|root| root.access_key).unwrap_or_default()
}

/// IAM checks the parent of an STS or service credential independently of the
/// request's owner flag. Only a bound server may override an enclosing scope.
pub(crate) async fn with_request_root_credentials<F: std::future::Future>(
    slot: Option<Arc<ServerContextSlot>>,
    operation: F,
) -> F::Output {
    if slot.is_some() {
        rustfs_iam::sys::with_scoped_root_credentials(request_root_credentials(slot.as_ref()), operation).await
    } else {
        operation.await
    }
}

pub(crate) fn authorization_conditions<R: AuthorizationRequest + ?Sized>(
    req: &R,
    principal: &AuthzPrincipal<'_>,
    facts: &AuthzFacts,
) -> S3Result<HashMap<String, Vec<String>>> {
    authorization_conditions_with_internal(req, principal, facts, req.internal_object_authorization())
}

pub(crate) fn authorization_conditions_with_internal<R: AuthorizationRequest + ?Sized>(
    req: &R,
    principal: &AuthzPrincipal<'_>,
    facts: &AuthzFacts,
    internal_object_authorization: bool,
) -> S3Result<HashMap<String, Vec<String>>> {
    if let Some(key) = facts.duplicate_list_query_key() {
        return Err(s3_error!(InvalidRequest, "duplicate query: {key}"));
    }
    let mut conditions = if internal_object_authorization {
        base_conditions(principal, facts)
    } else {
        build_conditions(principal, facts)
    };
    if req.is_post_object()
        || req.req_info().is_some_and(|info| info.keystone_session_present.is_some())
        || req.permission_probe()
    {
        // POST Object forms, header-token (Keystone) requests, and synthetic
        // permission probes are not authenticated by URL query parameters, so
        // any query signing timestamp is unverified.
        conditions.remove("signatureAge");
    }
    forward_authenticated_secret_headers(req, &mut conditions);
    if internal_object_authorization {
        retain_internal_object_authorization_conditions(&mut conditions, principal.claims());
    }
    if facts.action() == Action::S3Action(S3Action::PutObjectAction) {
        let creates_object = internal_object_authorization || !req.multipart_staging();
        conditions.insert(OBJECT_CREATION_OPERATION_CONDITION.to_owned(), vec![creates_object.to_string()]);
    }
    if internal_object_authorization {
        return Ok(conditions);
    }
    if req.requested_object_tags().is_none() {
        merge_request_object_tag_conditions(facts.action(), req.policy_headers(), &mut conditions)?;
    }
    if let Some(RequestedCopySource(source)) = req.requested_copy_source() {
        conditions.insert("x-amz-copy-source".to_string(), vec![source.clone()]);
    }
    if let Some(RequestedObjectLegalHold(status)) = req.requested_legal_hold() {
        // Standalone legal hold writes apply the XML body, so headers must not
        // supply a different value to the policy decision.
        conditions.remove("object-lock-legal-hold");
        if let Some(status) = status {
            conditions.insert("object-lock-legal-hold".to_string(), vec![status.clone()]);
        }
    }
    if let Some(RequestedObjectTags(tags)) = req.requested_object_tags() {
        // Standalone tag writes apply the XML body; the x-amz-tagging header is
        // not stored and must not describe the request to the policy engine.
        conditions.retain(|key, _| {
            if req.permission_probe() {
                let key = key.to_ascii_lowercase();
                key != "requestobjecttagkeys" && !key.starts_with("requestobjecttag/")
            } else {
                key != "RequestObjectTagKeys" && !key.starts_with("RequestObjectTag/")
            }
        });
        let mut keys = Vec::new();
        for (key, value) in tags {
            keys.push(key.clone());
            conditions
                .entry(format!("RequestObjectTag/{key}"))
                .or_default()
                .push(value.clone());
        }
        conditions.insert("RequestObjectTagKeys".to_string(), keys);
    }
    if let Some(retention) = req.requested_retention() {
        // Standalone retention writes apply the XML body, so headers must not
        // supply a different value to the policy decision.
        conditions.remove("object-lock-mode");
        conditions.remove("object-lock-retain-until-date");
        if let Some(mode) = &retention.mode {
            conditions.insert("object-lock-mode".to_string(), vec![mode.clone()]);
        }
        if let Some(date) = retention.retain_until {
            let date = date
                .format(&time::format_description::well_known::Rfc3339)
                .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid retain-until date"))?;
            conditions.insert("object-lock-retain-until-date".to_string(), vec![date]);
        }
    }
    merge_object_lock_remaining_retention_days_condition(
        req.requested_retain_until(),
        OffsetDateTime::now_utc(),
        &mut conditions,
    );
    if req.permission_probe() {
        use rustfs_policy::policy::probe::{
            PROBE_COPY_SOURCE_KNOWN, PROBE_EXISTING_TAGS_RESOLVED, PROBE_IF_MATCH_KNOWN, PROBE_IF_NONE_MATCH_KNOWN,
            PROBE_RETENTION_FACTS_KNOWN,
        };
        conditions.remove(PROBE_EXISTING_TAGS_RESOLVED);
        conditions.remove(PROBE_RETENTION_FACTS_KNOWN);
        for (marker, fact) in [
            (PROBE_COPY_SOURCE_KNOWN, PermissionProbeRequestFact::CopySource),
            (PROBE_IF_MATCH_KNOWN, PermissionProbeRequestFact::IfMatch),
            (PROBE_IF_NONE_MATCH_KNOWN, PermissionProbeRequestFact::IfNoneMatch),
        ] {
            conditions.remove(marker);
            if req.permission_probe_request_fact_known(fact) {
                conditions.insert(marker.to_owned(), vec!["true".to_owned()]);
            }
        }
        if req.requested_copy_source().is_none() {
            conditions.remove("x-amz-copy-source");
        }
        for name in [http::header::IF_MATCH, http::header::IF_NONE_MATCH] {
            if !req.headers().contains_key(&name) {
                conditions.remove(name.as_str());
            }
        }
        if req.requested_object_tags().is_none() {
            conditions.retain(|key, _| {
                let key = key.to_ascii_lowercase();
                key != "requestobjecttagkeys" && !key.starts_with("requestobjecttag/")
            });
        }
        if req.requested_retention().is_some() {
            conditions.insert(PROBE_RETENTION_FACTS_KNOWN.to_owned(), vec!["true".to_owned()]);
        }
    }
    Ok(conditions)
}

fn merge_object_lock_remaining_retention_days_condition(
    requested: Option<&RequestedObjectLockRetainUntil>,
    now: OffsetDateTime,
    conditions: &mut HashMap<String, Vec<String>>,
) {
    if let Some(RequestedObjectLockRetainUntil(retain_until)) = requested {
        conditions.insert(
            OBJECT_LOCK_REMAINING_RETENTION_DAYS_CONDITION.to_string(),
            vec![remaining_retention_days(*retain_until, now).to_string()],
        );
    }
}

/// Whole days from `now` to `retain_until`, rounded up as MinIO does, so a policy
/// limit of N days rejects a date even one second past day N. A date that is not
/// in the future yields 0.
pub(crate) fn remaining_retention_days(retain_until: OffsetDateTime, now: OffsetDateTime) -> i64 {
    let remaining = retain_until - now;
    if remaining <= time::Duration::ZERO {
        return 0;
    }
    let days = remaining.whole_days();
    if remaining > time::Duration::days(days) {
        days + 1
    } else {
        days
    }
}

fn retain_internal_object_authorization_conditions(
    conditions: &mut HashMap<String, Vec<String>>,
    claims: Option<&HashMap<String, serde_json::Value>>,
) {
    conditions.retain(|key, _| {
        matches!(
            key.as_str(),
            "CurrentTime"
                | "EpochTime"
                | "SecureTransport"
                | "MultiFactorAuthPresent"
                | "SourceIp"
                | "UserAgent"
                | "Referer"
                | "userid"
                | "username"
                | "principaltype"
                | "signatureversion"
                | "signatureAge"
                | "authType"
                | "LocationConstraint"
                | "groups"
                | "roles"
        ) || claims.is_some_and(|claims| {
            claims
                .keys()
                .any(|claim| claim.trim_start_matches("ldap").to_lowercase() == *key)
        })
    });
}

/// Condition values for an authorization decision that is not scoped to a bucket or object.
///
/// Lives here rather than at the call site because this module already owns the request
/// plumbing every such decision needs: the verified client address and `ReqInfo`. The KMS
/// grammar has no bucket/object/tag conditions, so none of the S3 merges apply.
pub(crate) fn resource_free_condition_values<R: AuthorizationRequest + ?Sized>(
    req: &R,
    cred: &rustfs_credentials::Credentials,
) -> HashMap<String, Vec<String>> {
    let principal = request_principal(req, cred);
    let target = AuthzTarget {
        action: Action::None,
        bucket: "",
        object: "",
        version_id: None,
        location_constraint: None,
    };
    let facts = post_aware_authz_facts(req, target, None);
    let mut conditions = build_conditions(&principal, &facts);
    forward_authenticated_secret_headers(req, &mut conditions);
    conditions
}

pub(crate) async fn get_or_fetch_object_tag_conditions<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    store: &ECStore,
    bucket: &str,
    object: &str,
    version_id: Option<&str>,
    action: Action,
) -> S3Result<HashMap<String, Vec<String>>> {
    if let Some(cached) = req.object_tag_conditions()
        && cached.matches(bucket, object, version_id)
    {
        return Ok(cached.values.clone());
    }

    counter!("rustfs_object_tag_conditions_fetched_total", "op" => action_tag_metric_label(&action)).increment(1);
    let fetched = existing_object_tag_conditions(store, bucket, object, version_id).await?;
    req.install_object_tag_conditions(ObjectTagConditions::new(bucket, object, version_id, fetched.clone()));
    Ok(fetched)
}

/// The `ExistingObjectTag/*` condition values of one stored object version. A missing object,
/// version or bucket has no tags; any other read failure denies the request.
pub(crate) async fn existing_object_tag_conditions(
    store: &ECStore,
    bucket: &str,
    object: &str,
    version_id: Option<&str>,
) -> S3Result<HashMap<String, Vec<String>>> {
    let opts = StorageObjectOptions {
        version_id: version_id.map(|version| {
            let trimmed = version.trim();
            if trimmed.eq_ignore_ascii_case("null") {
                uuid::Uuid::nil().to_string()
            } else {
                version.to_owned()
            }
        }),
        ..Default::default()
    };
    let tags = match store.get_object_tags(bucket, object, &opts).await {
        Ok(t) => t,
        Err(e) => {
            if is_err_object_not_found(&e) || is_err_version_not_found(&e) || is_err_bucket_not_found(&e) {
                tracing::debug!(
                    target: "rustfs::storage::authorization",
                    bucket = %bucket,
                    object = %object,
                    version_id = ?version_id,
                    error = %e,
                    "object, version, or bucket not found when fetching tags for policy; treating as no tags"
                );
                return Ok(HashMap::new());
            }
            tracing::warn!(
                target: "rustfs::storage::authorization",
                bucket = %bucket,
                object = %object,
                version_id = ?version_id,
                error = %e,
                "get_object_tags failed for policy conditions; denying request"
            );
            return Err(s3_error!(AccessDenied, "Access Denied"));
        }
    };
    let map = decode_tags_to_map(&tags);
    let mut out = HashMap::new();
    for (k, v) in map {
        out.insert(format!("ExistingObjectTag/{}", k), vec![v]);
    }
    Ok(out)
}

pub(crate) async fn maybe_merge_object_tag_conditions<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    action: Action,
    bucket: &str,
    object: &str,
    version_id: Option<&str>,
    conditions: &mut HashMap<String, Vec<String>>,
    needs_tag: bool,
) -> S3Result<()> {
    if !needs_tag || bucket.is_empty() || object.is_empty() {
        counter!("rustfs_object_tag_conditions_skipped_total", "op" => action_tag_metric_label(&action)).increment(1);
        return Ok(());
    }

    let store = request_object_store(req)?;
    let tags = get_or_fetch_object_tag_conditions(req, store.as_ref(), bucket, object, version_id, action).await?;
    merge_object_tag_conditions(conditions, &tags);
    Ok(())
}

/// Managed SSE headers whose values a later multipart operation evaluates from
/// the upload created by `CreateMultipartUpload` (rustfs/rustfs#10519). An SSE-KMS
/// bucket-key upload records `x-amz-server-side-encryption-bucket-key-enabled: true`
/// in its metadata, so later requests evaluate that key from the upload too, unless
/// the Bucket Key was inherited from the bucket default (`SUFFIX_BUCKET_KEY_INHERITED`):
/// initiation sent no bucket-key condition key, so later requests omit it as well.
const MULTIPART_SSE_BUCKET_KEY_HEADER: &str = "x-amz-server-side-encryption-bucket-key-enabled";
const MULTIPART_SSE_CONDITION_HEADERS: [&str; 3] = [
    "x-amz-server-side-encryption",
    "x-amz-server-side-encryption-aws-kms-key-id",
    MULTIPART_SSE_BUCKET_KEY_HEADER,
];

/// True when the bucket policy may evaluate a managed SSE condition key for this request.
pub(crate) async fn loaded_bucket_policy_needs_multipart_sse(
    cached: &Option<LoadedBucketPolicy>,
    args: &BucketPolicyArgs<'_>,
) -> bool {
    match cached {
        Some(LoadedBucketPolicy::Present(policy)) => bucket_policy_needs_multipart_sse_conditions_for_args(policy, args).await,
        _ => false,
    }
}

/// The single non-empty `uploadId` a routed multipart operation names.
fn multipart_sse_upload_id(operation: MultipartSseOperation, query: Option<&str>) -> Option<String> {
    let query = query?;
    let mut upload_id = None;
    let mut has_part_number = false;
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if name == "uploadId" {
            if upload_id.is_some() || value.is_empty() {
                return None;
            }
            upload_id = Some(value.into_owned());
        } else if name == "partNumber" {
            if value.is_empty() {
                return None;
            }
            has_part_number = true;
        }
    }
    let upload_id = upload_id?;
    match operation {
        MultipartSseOperation::UploadPart | MultipartSseOperation::UploadPartCopy if has_part_number => Some(upload_id),
        MultipartSseOperation::CompleteMultipartUpload => Some(upload_id),
        _ => None,
    }
}

/// The managed SSE condition values stored on a multipart upload. SSE-C metadata
/// also records `x-amz-server-side-encryption: AES256`, but that header names a
/// managed algorithm; an SSE-C upload carries its own customer-key headers.
fn multipart_sse_condition_values(metadata: &HashMap<String, String>) -> HashMap<String, Vec<String>> {
    let mut values = HashMap::new();
    if metadata.contains_key("x-amz-server-side-encryption-customer-algorithm") {
        return values;
    }
    let inherited_bucket_key =
        rustfs_utils::http::get_consistent_str(metadata, rustfs_utils::http::SUFFIX_BUCKET_KEY_INHERITED) == Some("true");
    for header in MULTIPART_SSE_CONDITION_HEADERS {
        if header == MULTIPART_SSE_BUCKET_KEY_HEADER && inherited_bucket_key {
            continue;
        }
        if let Some(value) = metadata.get(header).filter(|value| !value.is_empty()) {
            values.insert(header.to_owned(), vec![value.clone()]);
        }
    }
    values
}

/// Managed SSE condition values recorded on the completed object version published by
/// `upload_id`, so an idempotent CompleteMultipartUpload retry stays authorized after
/// the active upload metadata is gone.
async fn completed_multipart_sse_condition_values(
    store: &ECStore,
    bucket: &str,
    object: &str,
    upload_id: &str,
) -> S3Result<HashMap<String, Vec<String>>> {
    let opts = StorageObjectOptions::default();
    let info = match store.get_object_info(bucket, object, &opts).await {
        Ok(info) => info,
        Err(error) if is_err_bucket_not_found(&error) || is_err_object_not_found(&error) || is_err_version_not_found(&error) => {
            return Ok(HashMap::new());
        }
        Err(error) => {
            tracing::warn!(
                target: "rustfs::storage::authorization",
                bucket = %bucket,
                object = %object,
                error = %error,
                "get_object_info failed for completed multipart policy conditions; denying request"
            );
            return Err(s3_error!(AccessDenied, "Access Denied"));
        }
    };
    if rustfs_utils::http::get_consistent_str(&info.user_defined, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
        != Some(upload_id)
    {
        return Ok(HashMap::new());
    }
    Ok(multipart_sse_condition_values(info.user_defined.as_ref()))
}

/// The managed SSE condition values of the upload `req` names, cached on the request so
/// the early authorizer and the handler share one lookup.
async fn get_or_fetch_multipart_sse_conditions<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    store: &ECStore,
    bucket: &str,
    object: &str,
    upload_id: &str,
    operation: MultipartSseOperation,
) -> S3Result<HashMap<String, Vec<String>>> {
    let opts = StorageObjectOptions::default();
    let values = match store.get_multipart_info(bucket, object, upload_id, &opts).await {
        Ok(info) => multipart_sse_condition_values(&info.user_defined),
        Err(StorageError::InvalidUploadID(..)) => {
            if operation.uses_completed_object_metadata() {
                completed_multipart_sse_condition_values(store, bucket, object, upload_id).await?
            } else {
                HashMap::new()
            }
        }
        Err(error)
            if matches!(
                error,
                StorageError::InvalidUploadIDKeyCombination(..) | StorageError::MalformedUploadID(_)
            ) || is_err_bucket_not_found(&error)
                || is_err_object_not_found(&error)
                || is_err_version_not_found(&error) =>
        {
            HashMap::new()
        }
        Err(error) => {
            tracing::warn!(
                target: "rustfs::storage::authorization",
                bucket = %bucket,
                object = %object,
                error = %error,
                "get_multipart_info failed for policy conditions; denying request"
            );
            return Err(s3_error!(AccessDenied, "Access Denied"));
        }
    };
    req.install_multipart_sse_conditions(MultipartSseConditions::new(bucket, object, upload_id, values.clone()));
    Ok(values)
}

pub(crate) async fn maybe_merge_multipart_sse_conditions<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    action: Action,
    bucket: &str,
    object: &str,
    conditions: &mut HashMap<String, Vec<String>>,
    needed: bool,
) -> S3Result<()> {
    if !needed
        || action != Action::S3Action(S3Action::PutObjectAction)
        || bucket.is_empty()
        || object.is_empty()
        || req.is_post_object()
    {
        return Ok(());
    }
    let Some(operation) = req.multipart_sse_operation() else {
        return Ok(());
    };
    let Some(upload_id) = multipart_sse_upload_id(operation, req.uri().query()) else {
        return Ok(());
    };
    let cached_values = req
        .multipart_sse_conditions()
        .filter(|cached| cached.matches(bucket, object, &upload_id))
        .map(|cached| cached.values.clone());
    let values = match cached_values {
        Some(values) => values,
        None => {
            let store = request_object_store(req)?;
            get_or_fetch_multipart_sse_conditions(req, store.as_ref(), bucket, object, &upload_id, operation).await?
        }
    };
    for header in MULTIPART_SSE_CONDITION_HEADERS {
        conditions.remove(header);
    }
    for (header, values) in values {
        conditions.insert(header, values);
    }
    Ok(())
}

#[cfg(test)]
mod signature_age_post_tests {
    use super::{AuthorizationRequest as _, AuthzPrincipal, AuthzTarget, authorization_conditions, request_authz_facts};
    use crate::storage::authorization::tests::fixture::request;
    use crate::storage::request_markers::PostObjectPolicyHeaders;
    use http::{HeaderValue, Method};
    use rustfs_policy::policy::action::{Action, S3Action};

    #[test]
    fn post_object_form_query_does_not_populate_signature_age() {
        let cred = rustfs_credentials::Credentials {
            access_key: "writer".to_owned(),
            ..Default::default()
        };
        let principal = AuthzPrincipal::new(&cred, "");
        let target = || AuthzTarget {
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "vault",
            object: "report.txt",
            version_id: None,
            location_constraint: None,
        };
        let presigned_uri = "/vault/report.txt?X-Amz-Date=20260801T000000Z&X-Amz-Signature=00";

        // A presigned PUT carries the server-derived signature age and ignores a spoofed header.
        let put = request(Method::PUT)
            .uri(presigned_uri)
            .header("x-amz-signature-age", "0")
            .build();
        let put_facts = request_authz_facts(&put, target());
        let put_conditions = authorization_conditions(&put, &principal, &put_facts).expect("PUT conditions");
        let age: i64 = put_conditions
            .get("signatureAge")
            .expect("presigned PUT must populate signatureAge")[0]
            .parse()
            .expect("numeric signatureAge");
        assert!(age > 0, "presigned PUT age must reflect X-Amz-Date, got {age}");
        assert!(!put_conditions.contains_key("x-amz-signature-age"));

        // A POST form is authenticated by its fields, never its URL query string.
        let mut post = request(Method::POST)
            .uri(presigned_uri)
            .header("x-amz-signature-age", "0")
            .build();
        let mut form_headers = post.headers().clone();
        form_headers.insert("content-type", HeaderValue::from_static("multipart/form-data; boundary=test"));
        post.install_post_object_policy_headers(PostObjectPolicyHeaders(form_headers));
        let post_facts = request_authz_facts(&post, target());
        let post_conditions = authorization_conditions(&post, &principal, &post_facts).expect("POST conditions");
        assert!(
            !post_conditions.contains_key("signatureAge"),
            "POST Object form must not derive signatureAge from unverified query parameters"
        );

        // Header-token (Keystone) requests authenticate before query signature dispatch.
        let keystone = request(Method::GET)
            .uri(presigned_uri)
            .extension(crate::storage::req_info::ReqInfo {
                keystone_session_present: Some(false),
                ..Default::default()
            })
            .build();
        let keystone_facts = request_authz_facts(&keystone, target());
        let keystone_conditions = authorization_conditions(&keystone, &principal, &keystone_facts).expect("Keystone conditions");
        assert!(
            !keystone_conditions.contains_key("signatureAge"),
            "Keystone header-token request must not derive signatureAge from unverified query parameters"
        );
    }

    #[test]
    fn post_object_conditions_isolate_form_auth_and_drop_unsigned_wire_secrets() {
        let cred = rustfs_credentials::Credentials {
            access_key: "ASIASTSTEST0001".to_owned(),
            parent_user: "writer".to_owned(),
            session_token: "verified-form-token".to_owned(),
            expiration: Some(time::OffsetDateTime::now_utc() + time::Duration::hours(1)),
            ..Default::default()
        };
        let principal = AuthzPrincipal::new(&cred, "");
        let target = || AuthzTarget {
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "vault",
            object: "report.txt",
            version_id: None,
            location_constraint: None,
        };
        let spoofed_auth =
            "AWS4-HMAC-SHA256 Credential=ASIASTSTEST0001/20260801/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00";
        let presigned_uri = "/vault?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ASIASTSTEST0001%2F20260801%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20260801T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=00&prefix=spoofed";

        // Cover valid, missing, and duplicate Content-Type headers alongside cloned wire headers
        // (`Authorization`, `Action: AssumeRole`, secret headers) and presigned query parameters.
        for (shape, content_types) in [
            ("single-multipart", &["multipart/form-data; boundary=test"][..]),
            ("missing-content-type", &[][..]),
            (
                "duplicate-content-type",
                &["multipart/form-data; boundary=one", "multipart/form-data; boundary=two"][..],
            ),
        ] {
            let mut builder = request(Method::POST)
                .uri(presigned_uri)
                .header("action", "AssumeRole")
                .header("authorization", spoofed_auth)
                .header("x-amz-security-token", "forged-wire-token")
                .header("x-amz-server-side-encryption-customer-key", "forged-customer-key")
                .header("x-amz-copy-source-server-side-encryption-customer-key", "forged-source-key");
            for ct in content_types {
                builder = builder.header("content-type", ct);
            }
            let mut post = builder.build();
            post.install_post_object_marker();
            // Simulate PostObjectFormPolicy::install cloning wire headers into policy_headers.
            let cloned_wire = post.headers().clone();
            post.install_post_object_policy_headers(PostObjectPolicyHeaders(cloned_wire));

            let marker_facts = request_authz_facts(&post, target());
            let marker_conditions = authorization_conditions(&post, &principal, &marker_facts).expect("POST marker conditions");
            let list_facts = request_authz_facts(
                &post,
                AuthzTarget {
                    action: Action::S3Action(S3Action::ListBucketAction),
                    bucket: "vault",
                    object: "",
                    version_id: None,
                    location_constraint: None,
                },
            );
            let list_conditions = authorization_conditions(&post, &principal, &list_facts).expect("POST list conditions");
            assert!(
                !list_conditions.contains_key("prefix"),
                "{shape}: POST must ignore URL query listing keys"
            );
            let kms_conditions = super::resource_free_condition_values(&post, &cred);
            for (label, map) in [("s3", &marker_conditions), ("kms", &kms_conditions)] {
                assert_eq!(map.get("authType"), Some(&vec!["POST".to_owned()]), "{shape}/{label}");
                assert!(!map.contains_key("signatureversion"), "{shape}/{label}");
                assert!(!map.contains_key("signatureAge"), "{shape}/{label}");
                for secret_header in [
                    "authorization",
                    "x-amz-security-token",
                    "x-amz-server-side-encryption-customer-key",
                    "x-amz-copy-source-server-side-encryption-customer-key",
                ] {
                    assert!(
                        !map.contains_key(secret_header),
                        "{shape}/{label} conditions leaked unsigned wire header {secret_header}"
                    );
                }
            }
        }

        // Anonymous and presigned non-PostObject requests carrying an unsigned `Action: AssumeRole`
        // wire header must never classify `s3:authType` as `"STS"` in KMS resource-free conditions.
        let anon = rustfs_credentials::Credentials::default();
        for (case_label, req_uri, caller_cred) in [
            ("anonymous-with-action-header", "/vault/report.txt", &anon),
            ("presigned-with-action-header", presigned_uri, &cred),
        ] {
            let non_post = request(Method::GET).uri(req_uri).header("action", "AssumeRole").build();
            let non_post_kms = super::resource_free_condition_values(&non_post, caller_cred);
            assert_eq!(
                non_post_kms.get("authType"),
                Some(&vec!["Anonymous".to_owned()]),
                "{case_label}: unsigned Action header must not classify KMS conditions as STS"
            );
        }

        // Control: a header-signed PutObject whose payload happens to have Content-Type
        // multipart/form-data stays REST-HEADER SigV4 and retains its signed secret headers.
        let put = request(Method::PUT)
            .uri("/vault/report.txt")
            .header("content-type", "multipart/form-data; boundary=test")
            .header("authorization", spoofed_auth)
            .header("x-amz-security-token", "signed-header-token")
            .build();
        let put_facts = request_authz_facts(&put, target());
        let put_conditions = authorization_conditions(&put, &principal, &put_facts).expect("PUT conditions");
        let put_kms_conditions = super::resource_free_condition_values(&put, &cred);
        for (label, map) in [("s3", &put_conditions), ("kms", &put_kms_conditions)] {
            assert_eq!(map.get("authType"), Some(&vec!["REST-HEADER".to_owned()]), "{label}");
            assert_eq!(map.get("signatureversion"), Some(&vec!["AWS4-HMAC-SHA256".to_owned()]), "{label}");
            assert_eq!(map.get("x-amz-security-token"), Some(&vec!["signed-header-token".to_owned()]), "{label}");
        }
    }
}

#[cfg(test)]
mod tagging_condition_tests {
    use super::{
        AuthorizationRequest as _, AuthzPrincipal, AuthzTarget, RequestedObjectTags, authorization_conditions,
        merge_request_object_tag_conditions, request_authz_facts,
    };
    use crate::storage::authorization::tests::fixture::request;
    use http::{HeaderMap, HeaderValue, Method};
    use rustfs_policy::policy::action::{Action, S3Action};
    use rustfs_s3_types::S3ErrorCode;
    use std::collections::HashMap;

    #[test]
    fn merge_request_object_tag_conditions_applies_to_tagging_and_replication_write_actions() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-tagging", HeaderValue::from_static("env=dev&owner=team%20a"));

        for action in [
            Action::S3Action(S3Action::PutObjectAction),
            Action::S3Action(S3Action::PutObjectTaggingAction),
            Action::S3Action(S3Action::ReplicateTagsAction),
        ] {
            let mut conditions = HashMap::new();
            merge_request_object_tag_conditions(action, &headers, &mut conditions)
                .expect("request tag conditions should populate");
            assert_eq!(conditions.get("RequestObjectTag/env"), Some(&vec!["dev".to_string()]));
            assert_eq!(conditions.get("RequestObjectTag/owner"), Some(&vec!["team a".to_string()]));
            assert_eq!(
                conditions.get("RequestObjectTagKeys"),
                Some(&vec!["env".to_string(), "owner".to_string()])
            );
        }

        let mut get_conditions = HashMap::new();
        merge_request_object_tag_conditions(Action::S3Action(S3Action::GetObjectAction), &headers, &mut get_conditions)
            .expect("GetObject ignores x-amz-tagging");
        assert!(get_conditions.is_empty());

        let mut duplicate = HeaderMap::new();
        duplicate.append("x-amz-tagging", HeaderValue::from_static("env=dev"));
        duplicate.append("x-amz-tagging", HeaderValue::from_static("env=prod"));
        let err = merge_request_object_tag_conditions(
            Action::S3Action(S3Action::PutObjectTaggingAction),
            &duplicate,
            &mut HashMap::new(),
        )
        .expect_err("duplicate x-amz-tagging headers must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidTag);

        let mut non_utf8 = HeaderMap::new();
        non_utf8.insert("x-amz-tagging", HeaderValue::from_bytes(&[0xff, b'=', b'a']).expect("header bytes"));
        let err = merge_request_object_tag_conditions(
            Action::S3Action(S3Action::PutObjectTaggingAction),
            &non_utf8,
            &mut HashMap::new(),
        )
        .expect_err("non-UTF-8 x-amz-tagging header must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidTag);
    }

    #[test]
    fn authorization_conditions_skips_wire_tagging_header_when_requested_object_tags_installed() {
        let mut req = request(Method::PUT).header("x-amz-tagging", "classification=%ZZ").build();
        req.install_requested_object_tags(RequestedObjectTags(vec![("env".to_owned(), "dev".to_owned())]));

        let credentials = rustfs_credentials::Credentials::default();
        let principal = AuthzPrincipal::new(&credentials, "");
        let facts = request_authz_facts(
            &req,
            AuthzTarget {
                action: Action::S3Action(S3Action::PutObjectTaggingAction),
                bucket: "bucket",
                object: "key",
                version_id: None,
                location_constraint: None,
            },
        );
        let conditions = authorization_conditions(&req, &principal, &facts)
            .expect("installed RequestedObjectTags must take precedence over wire x-amz-tagging");
        assert_eq!(conditions.get("RequestObjectTag/env"), Some(&vec!["dev".to_string()]));
        assert_eq!(conditions.get("RequestObjectTagKeys"), Some(&vec!["env".to_string()]));
        assert!(!conditions.contains_key("RequestObjectTag/classification"));
    }
}

#[cfg(test)]
mod multipart_sse_tests {
    use super::{multipart_sse_condition_values, multipart_sse_upload_id};
    use crate::storage::request_markers::MultipartSseOperation;
    use std::collections::HashMap;

    #[test]
    fn multipart_sse_upload_id_requires_routed_multipart_operation_shape() {
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::UploadPart, Some("partNumber=1&uploadId=abc")).as_deref(),
            Some("abc")
        );
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::UploadPartCopy, Some("uploadId=a%20b&partNumber=2")),
            Some("a b".to_owned())
        );
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::CompleteMultipartUpload, Some("uploadId=abc")).as_deref(),
            Some("abc")
        );
        assert_eq!(multipart_sse_upload_id(MultipartSseOperation::UploadPart, Some("uploadId=abc")), None);
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::UploadPartCopy, Some("partNumber=&uploadId=abc")),
            None
        );
        assert_eq!(multipart_sse_upload_id(MultipartSseOperation::UploadPart, Some("partNumber=1")), None);
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::CompleteMultipartUpload, Some("uploadId=")),
            None
        );
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::CompleteMultipartUpload, Some("uploadId=a&uploadId=b")),
            None
        );
        assert_eq!(
            multipart_sse_upload_id(MultipartSseOperation::CompleteMultipartUpload, Some("uploads")),
            None
        );
        assert_eq!(multipart_sse_upload_id(MultipartSseOperation::CompleteMultipartUpload, None), None);
    }

    #[test]
    fn multipart_sse_operation_only_matches_routed_multipart_operations() {
        assert_eq!(
            MultipartSseOperation::for_operation("UploadPart"),
            Some(MultipartSseOperation::UploadPart)
        );
        assert_eq!(
            MultipartSseOperation::for_operation("UploadPartCopy"),
            Some(MultipartSseOperation::UploadPartCopy)
        );
        assert_eq!(
            MultipartSseOperation::for_operation("CompleteMultipartUpload"),
            Some(MultipartSseOperation::CompleteMultipartUpload)
        );
        for operation in [
            "PutObject",
            "CopyObject",
            "CreateMultipartUpload",
            "AbortMultipartUpload",
            "ListParts",
            "GetObject",
        ] {
            assert_eq!(MultipartSseOperation::for_operation(operation), None, "{operation}");
        }
    }

    #[test]
    fn multipart_sse_condition_values_use_managed_encryption_metadata() {
        let managed = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned()),
            ("x-amz-server-side-encryption-aws-kms-key-id".to_owned(), "key-1".to_owned()),
            ("x-amz-server-side-encryption-bucket-key-enabled".to_owned(), "true".to_owned()),
            ("x-amz-meta-user".to_owned(), "ignored".to_owned()),
        ]);
        let values = multipart_sse_condition_values(&managed);
        assert_eq!(values.len(), 3);
        assert_eq!(values.get("x-amz-server-side-encryption"), Some(&vec!["aws:kms".to_owned()]));
        assert_eq!(values.get("x-amz-server-side-encryption-aws-kms-key-id"), Some(&vec!["key-1".to_owned()]));
        assert_eq!(
            values.get("x-amz-server-side-encryption-bucket-key-enabled"),
            Some(&vec!["true".to_owned()])
        );
        assert!(!values.contains_key("x-amz-meta-user"));

        let kms_without_bucket_key = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned()),
            ("x-amz-server-side-encryption-aws-kms-key-id".to_owned(), "key-1".to_owned()),
        ]);
        assert!(
            !multipart_sse_condition_values(&kms_without_bucket_key)
                .contains_key("x-amz-server-side-encryption-bucket-key-enabled"),
            "an SSE-KMS upload started without a bucket-key header keeps the condition absent"
        );
        let kms_with_disabled_bucket_key = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned()),
            ("x-amz-server-side-encryption-aws-kms-key-id".to_owned(), "key-1".to_owned()),
            ("x-amz-server-side-encryption-bucket-key-enabled".to_owned(), "false".to_owned()),
        ]);
        assert_eq!(
            multipart_sse_condition_values(&kms_with_disabled_bucket_key).get("x-amz-server-side-encryption-bucket-key-enabled"),
            Some(&vec!["false".to_owned()]),
            "an explicit bucket-key opt-out is recorded on the upload and evaluated as false"
        );
        let mut inherited_bucket_key = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned()),
            ("x-amz-server-side-encryption-aws-kms-key-id".to_owned(), "key-1".to_owned()),
            ("x-amz-server-side-encryption-bucket-key-enabled".to_owned(), "true".to_owned()),
        ]);
        rustfs_utils::http::insert_str(
            &mut inherited_bucket_key,
            rustfs_utils::http::SUFFIX_BUCKET_KEY_INHERITED,
            "true".to_owned(),
        );
        let inherited_values = multipart_sse_condition_values(&inherited_bucket_key);
        assert_eq!(inherited_values.get("x-amz-server-side-encryption"), Some(&vec!["aws:kms".to_owned()]));
        assert!(
            !inherited_values.contains_key("x-amz-server-side-encryption-bucket-key-enabled"),
            "a Bucket Key inherited from the bucket default must not add a condition key that initiation did not send"
        );
        let mut conflicting_inherited = inherited_bucket_key.clone();
        conflicting_inherited.insert("x-minio-internal-bucket-key-inherited".to_owned(), "false".to_owned());
        let conflicting_values = multipart_sse_condition_values(&conflicting_inherited);
        assert_eq!(
            conflicting_values.get("x-amz-server-side-encryption-bucket-key-enabled"),
            Some(&vec!["true".to_owned()]),
            "conflicting inheritance aliases must not suppress the bucket-key condition"
        );
        let sse_s3 = HashMap::from([("x-amz-server-side-encryption".to_owned(), "AES256".to_owned())]);
        assert!(
            !multipart_sse_condition_values(&sse_s3).contains_key("x-amz-server-side-encryption-bucket-key-enabled"),
            "SSE-S3 uploads have no bucket-key setting"
        );

        let ssec = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "AES256".to_owned()),
            ("x-amz-server-side-encryption-customer-algorithm".to_owned(), "AES256".to_owned()),
        ]);
        assert!(
            multipart_sse_condition_values(&ssec).is_empty(),
            "SSE-C metadata must not satisfy a managed SSE condition"
        );

        assert!(multipart_sse_condition_values(&HashMap::new()).is_empty());
    }
}
