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

use super::account::{EVENT_ADMIN_ACCOUNT_STATE, LOG_COMPONENT_ADMIN, LOG_SUBSYSTEM_ACCOUNT};
use crate::admin::auth::{
    action_credentials_from_envelope, authenticate_envelope_credentials_with_context, ready_iam_handle_from_envelope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::service::caller_identity::{OidcProfileFields, oidc_profile_fields};
use crate::admin::storage_api::bucket::versioning_sys::BucketVersioningSys;
use crate::admin::storage_api::contract::admin::StorageAdminApi;
use crate::admin::storage_api::contract::bucket::{BucketOperations, BucketOptions};
use crate::admin::storage_api::data_usage::{
    AdminUsageSnapshot, ObservedBucketUsage, load_admin_data_usage_with_memory_overlay, load_admin_usage_snapshot,
    load_bucket_scan_progress_for_admin, verified_account_bucket_usage,
};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::metadata_sys;
use crate::auth::get_condition_values_with_client_info;
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue};
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_credentials::Credentials;
use rustfs_data_usage::{BucketScanStage, BucketUsageInfo, BucketUsageValueState};
use rustfs_gateway_types::dto::Status;
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as ObjectLockConfiguration;
use rustfs_gateway_types::persistence::PersistedReplicationConfiguration;
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::sys::{IamSys, PreparedResourcePolicyAuth};
use rustfs_policy::policy::BucketPolicy;
use rustfs_policy::policy::default::DEFAULT_POLICIES;
use rustfs_policy::policy::{Args, action::Action, action::S3Action};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;

const DATA_USAGE_LOAD_ERROR_MESSAGE: &str = "failed to load data usage";

pub(super) fn data_usage_load_error(error: StorageError, message: &'static str) -> S3Error {
    let code = if error.is_transient_read_failure() {
        S3ErrorCode::ServiceUnavailable
    } else {
        S3ErrorCode::InternalError
    };
    S3Error::with_message(code, message)
}

pub(super) fn requests_usage_snapshot(uri: &http::Uri) -> bool {
    uri.query().is_some_and(|query| {
        url::form_urlencoded::parse(query.as_bytes()).any(|(key, value)| key == "view" && value == "snapshot")
    })
}

#[derive(Debug, Serialize, Default)]
#[serde(rename_all = "PascalCase", default)]
pub struct AccountInfo {
    pub account_name: String,
    pub server: rustfs_madmin::BackendInfo,
    pub policy: BucketPolicy,
}

pub struct AccountInfoHandler {}

#[derive(Debug, Serialize)]
struct AccountInfoResponse {
    #[serde(flatten)]
    account: rustfs_madmin::AccountInfo,
    #[serde(flatten)]
    profile: OidcProfileFields,
}

pub fn register_account_info_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/accountinfo").as_str(),
        AdminOperation(&AccountInfoHandler {}),
    )?;

    Ok(())
}

fn resolve_bucket_access(can_list_bucket: bool, can_get_bucket_location: bool, can_put_object: bool) -> (bool, bool) {
    (can_list_bucket || can_get_bucket_location, can_put_object)
}

#[cfg(test)]
async fn bucket_action_allowed(
    iam: &IamSys<ObjectStore>,
    cred: &Credentials,
    conditions: &HashMap<String, Vec<String>>,
    owner: bool,
    bucket: &str,
    resource_policy: Option<&BucketPolicy>,
    action: S3Action,
) -> bool {
    let default_claims = HashMap::new();
    let claims = cred.claims.as_ref().unwrap_or(&default_claims);
    iam.is_allowed_with_resource_policy(
        &Args {
            account: &cred.access_key,
            groups: &cred.groups,
            action: Action::S3Action(action),
            bucket,
            conditions,
            is_owner: owner,
            object: "",
            claims,
            deny_only: false,
        },
        resource_policy,
    )
    .await
    .unwrap_or(false)
}

/// AccountInfo has one boolean write summary per bucket, so it reports whether
/// the principal may write at least one object in the bucket, including a
/// prefix-scoped `s3:PutObject` grant; exact object authorization still runs on
/// every write.
#[cfg(test)]
async fn bucket_write_potential(
    iam: &IamSys<ObjectStore>,
    cred: &Credentials,
    conditions: &HashMap<String, Vec<String>>,
    owner: bool,
    bucket: &str,
    resource_policy: Option<&BucketPolicy>,
) -> bool {
    let default_claims = HashMap::new();
    let claims = cred.claims.as_ref().unwrap_or(&default_claims);
    iam.is_allowed_potential_with_resource_policy(
        &Args {
            account: &cred.access_key,
            groups: &cred.groups,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket,
            conditions,
            is_owner: owner,
            object: "",
            claims,
            deny_only: false,
        },
        resource_policy,
    )
    .await
    .unwrap_or(false)
}

pub(super) struct PreparedBucketPolicyCheck<'a> {
    pub(super) iam: &'a IamSys<ObjectStore>,
    pub(super) prepared: &'a PreparedResourcePolicyAuth,
    pub(super) cred: &'a Credentials,
    pub(super) conditions: &'a HashMap<String, Vec<String>>,
    pub(super) owner: bool,
}

impl PreparedBucketPolicyCheck<'_> {
    pub(super) async fn access(&self, store: &crate::admin::storage_api::runtime::ECStore, name: &str) -> Option<(bool, bool)> {
        let resource_policy = match store.get_bucket_policy(name).await {
            Ok((policy, _)) => Some(policy),
            Err(StorageError::ConfigNotFound) => None,
            Err(_) => return None,
        };
        let policy = resource_policy.as_ref();
        let can_list = self.action_allowed(name, policy, S3Action::ListBucketAction).await;
        let can_locate = self.action_allowed(name, policy, S3Action::GetBucketLocationAction).await;
        let can_write = self.write_potential(name, policy).await;
        Some(resolve_bucket_access(can_list, can_locate, can_write))
    }

    async fn action_allowed(&self, bucket: &str, resource_policy: Option<&BucketPolicy>, action: S3Action) -> bool {
        let default_claims = HashMap::new();
        let claims = self.cred.claims.as_ref().unwrap_or(&default_claims);
        self.iam
            .is_allowed_with_prepared_resource_policy(
                self.prepared,
                &Args {
                    account: &self.cred.access_key,
                    groups: &self.cred.groups,
                    action: Action::S3Action(action),
                    bucket,
                    conditions: self.conditions,
                    is_owner: self.owner,
                    object: "",
                    claims,
                    deny_only: false,
                },
                resource_policy,
            )
            .await
            .unwrap_or(false)
    }

    async fn write_potential(&self, bucket: &str, resource_policy: Option<&BucketPolicy>) -> bool {
        let default_claims = HashMap::new();
        let claims = self.cred.claims.as_ref().unwrap_or(&default_claims);
        self.iam
            .is_allowed_potential_with_prepared_resource_policy(
                self.prepared,
                &Args {
                    account: &self.cred.access_key,
                    groups: &self.cred.groups,
                    action: Action::S3Action(S3Action::PutObjectAction),
                    bucket,
                    conditions: self.conditions,
                    is_owner: self.owner,
                    object: "",
                    claims,
                    deny_only: false,
                },
                resource_policy,
            )
            .await
            .unwrap_or(false)
    }
}

fn apply_usage_to_bucket_access_info(bucket_info: &mut rustfs_madmin::BucketAccessInfo, usage: Option<&BucketUsageInfo>) {
    // No snapshot coverage for this bucket: leave the stats absent so clients
    // render "unknown" instead of confirmed zeros (rustfs/backlog#1306).
    let Some(usage) = usage else {
        return;
    };

    bucket_info.size = Some(usage.size);
    bucket_info.objects = Some(usage.objects_count);
    bucket_info.usage_value_state = usage.usage_value_state.map(|state| {
        match state {
            BucketUsageValueState::Certified => "certified",
            BucketUsageValueState::Carried => "carried",
            BucketUsageValueState::Observed => "observed",
            BucketUsageValueState::Unknown => "unknown",
        }
        .to_owned()
    });
    bucket_info.usage_updated_at = usage.usage_certification.and_then(|certificate| {
        u64::try_from(
            certificate
                .certified_at
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .ok()?
                .as_millis(),
        )
        .ok()
    });
    bucket_info.object_sizes_histogram = Some(usage.object_size_histogram.clone());
    bucket_info.object_versions_histogram = Some(usage.object_versions_histogram.clone());
}

fn bucket_observed_usage_response(observed: &ObservedBucketUsage) -> Option<rustfs_madmin::BucketObservedUsage> {
    Some(rustfs_madmin::BucketObservedUsage {
        objects: observed.objects,
        size: observed.size,
        completed_at: observed.completed_at_millis()?,
    })
}

fn snapshot_bucket_scan_progress(
    initial: Option<rustfs_data_usage::BucketScanProgress>,
    measured: bool,
    observed: Option<&ObservedBucketUsage>,
) -> (Option<rustfs_data_usage::BucketScanProgress>, bool) {
    let initial_scan = initial.is_some();
    let progress = initial.or_else(|| {
        if measured {
            observed.and_then(ObservedBucketUsage::scan_progress)
        } else {
            None
        }
    });
    (progress, initial_scan)
}

fn is_keystone_claims(claims: &HashMap<String, serde_json::Value>) -> bool {
    claims.get("auth_source").and_then(|value| value.as_str()) == Some("keystone")
        || claims.contains_key("keystone_user_id")
        || claims.contains_key("keystone_username")
}

/// A derived credential acts as the root account in AccountInfo only when its
/// parent matches the action's admin access key through both `parent_user` and
/// the signed `parent` claim. OIDC and Keystone identities never promote.
pub(super) fn effective_account_info_owner(owner: bool, cred: &Credentials, admin_access_key: &str) -> bool {
    if owner {
        return true;
    }
    let Some(claims) = cred.claims.as_ref() else {
        return false;
    };
    if rustfs_iam::sys::is_rustfs_oidc_claims(claims) || is_keystone_claims(claims) {
        return false;
    }
    let signed_parent = claims.get("parent").and_then(|value| value.as_str());
    crate::auth::constant_time_eq(&cred.parent_user, admin_access_key)
        && signed_parent.is_some_and(|parent| crate::auth::constant_time_eq(parent, admin_access_key))
}

fn apply_snapshot_view_to_account_info(account_info: &mut rustfs_madmin::AccountInfo, view: AdminUsageSnapshot) {
    account_info.usage_snapshot_converged = view.usage.usage_snapshot_converged;
    let mut view = view;
    for bucket in &mut account_info.buckets {
        apply_bucket_snapshot(bucket, &mut view);
    }
}

pub(super) fn apply_bucket_snapshot(bucket: &mut rustfs_madmin::BucketAccessInfo, view: &mut AdminUsageSnapshot) {
    let measured = view.usage.buckets_usage.get(&bucket.name);
    apply_usage_to_bucket_access_info(bucket, measured);
    let observed = view.observed_buckets.get(&bucket.name);
    bucket.observed_usage = observed.and_then(bucket_observed_usage_response);
    let (scan_progress, initial_scan) =
        snapshot_bucket_scan_progress(view.initial_scan_progress.remove(&bucket.name), measured.is_some(), observed);
    bucket.scan_progress = scan_progress.map(bucket_scan_progress_response);
    bucket.initial_scan = Some(initial_scan);
}

fn bucket_scan_progress_response(progress: rustfs_data_usage::BucketScanProgress) -> rustfs_madmin::BucketScanProgress {
    let stage = match progress.stage {
        BucketScanStage::Enumerating => "enumerating",
        BucketScanStage::Scanning => "scanning",
        BucketScanStage::AwaitingSources => "awaiting_sources",
        BucketScanStage::Completed => "completed",
    };
    rustfs_madmin::BucketScanProgress {
        stage: stage.to_owned(),
        updated_at: progress.updated_at,
        objects: progress.objects,
        size: progress.size,
        sources_observed: progress.sources_observed,
        sources_total: progress.sources_total,
        partial: Some(progress.partial),
        converged: Some(progress.converged),
        blocker: progress.blocker,
    }
}

fn object_lock_config_enabled(config: &ObjectLockConfiguration) -> bool {
    config
        .object_lock_enabled
        .as_ref()
        .is_some_and(|enabled| enabled == "Enabled")
}

fn replication_config_enabled(config: &PersistedReplicationConfiguration) -> bool {
    config
        .rules
        .iter()
        .any(|rule| rule.status.as_str() == Status::ENABLED.as_str())
}

fn bucket_locking_enabled(bucket: &str) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        metadata_sys::get_object_lock_config(bucket)
            .await
            .ok()
            .is_some_and(|(config, _)| object_lock_config_enabled(&config))
    })
}

fn bucket_replication_enabled(bucket: &str) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        metadata_sys::get_replication_config(bucket)
            .await
            .ok()
            .is_some_and(|(config, _)| replication_config_enabled(&config))
    })
}

fn bucket_quota_limit(bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        metadata_sys::get_quota_config(bucket)
            .await
            .ok()
            .and_then(|(config, _)| config.get_quota_limit())
    })
}

/// Resolve the self-service display policy. This is a presentation snapshot,
/// never a substitute for a permission check on the actual request.
pub(super) async fn account_display_policy(
    iam: &rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>,
    cred: &rustfs_credentials::Credentials,
    owner: bool,
    is_root: bool,
) -> Option<rustfs_policy::policy::Policy> {
    if is_root {
        return DEFAULT_POLICIES
            .iter()
            .find_map(|(name, policy)| (*name == "consoleAdmin").then(|| policy.clone()));
    }
    let conditions = HashMap::new();
    let args = Args {
        account: &cred.access_key,
        groups: &cred.groups,
        action: Action::None,
        bucket: "",
        conditions: &conditions,
        is_owner: owner,
        object: "",
        claims: cred.claims_or_empty(),
        deny_only: false,
    };
    iam.prepare_auth(&args).await.combined_policy_for_view().cloned()
}

#[async_trait::async_trait]
impl Operation for AccountInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        };

        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;

        let iam_store = ready_iam_handle_from_envelope(Some(req.envelope())).map_err(|err| {
            if err.code() == &S3ErrorCode::ServiceUnavailable {
                err
            } else {
                s3_error!(InvalidRequest, "iam not init")
            }
        })?;

        let default_claims = HashMap::new();
        let claims = cred.claims.as_ref().unwrap_or(&default_claims);
        let Some(admin_cred) = action_credentials_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "action credentials are not initialized".to_string(),
            ));
        };
        let effective_owner = effective_account_info_owner(owner, &cred, &admin_cred.access_key);

        let cred_clone = cred.clone();
        let remote_addr = req.policy_source_addr();
        let conditions =
            get_condition_values_with_client_info(req.headers(), &cred_clone, None, None, remote_addr, req.client_info());
        let cred_clone = Arc::new(cred_clone);
        let conditions = Arc::new(conditions);

        let prepared_resource_policy_auth = iam_store
            .prepare_resource_policy_auth_for_args(&Args {
                account: &cred.access_key,
                groups: &cred.groups,
                action: Action::S3Action(S3Action::ListBucketAction),
                bucket: "",
                conditions: conditions.as_ref(),
                is_owner: effective_owner,
                object: "",
                claims,
                deny_only: false,
            })
            .await
            .ok()
            .map(Arc::new);

        let is_allow = Box::new({
            let iam_clone = Arc::clone(&iam_store);
            let cred_clone = Arc::clone(&cred_clone);
            let conditions = Arc::clone(&conditions);
            let store_clone = Arc::clone(&store);
            let prepared_auth = prepared_resource_policy_auth.clone();
            move |name: String| {
                let iam_clone = Arc::clone(&iam_clone);
                let cred_clone = Arc::clone(&cred_clone);
                let conditions = Arc::clone(&conditions);
                let store_clone = Arc::clone(&store_clone);
                let prepared_auth = prepared_auth.clone();
                async move {
                    let Some(prepared_auth) = prepared_auth else {
                        return Some((false, false));
                    };
                    let check = PreparedBucketPolicyCheck {
                        iam: &iam_clone,
                        prepared: prepared_auth.as_ref(),
                        cred: &cred_clone,
                        conditions: &conditions,
                        owner: effective_owner,
                    };
                    check.access(&store_clone, &name).await
                }
            }
        });

        let account_name = if cred.is_temp() || cred.is_service_account() {
            cred.parent_user.clone()
        } else {
            cred.access_key.clone()
        };

        let effective_policy = account_display_policy(&iam_store, &cred, owner, account_name == admin_cred.access_key)
            .await
            .unwrap_or_default();
        let policy_str = serde_json::to_string(&effective_policy)
            .map_err(|_e| S3Error::with_message(S3ErrorCode::InternalError, "parse policy failed"))?;

        let profile = oidc_profile_fields(&cred);
        let mut account_info = rustfs_madmin::AccountInfo {
            account_name,
            server: StorageAdminApi::backend_info(store.as_ref()).await,
            policy: serde_json::Value::String(policy_str),
            ..Default::default()
        };

        let buckets = store
            .list_bucket(&BucketOptions {
                cached: true,
                ..Default::default()
            })
            .await
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

        let mut policy_load_failures = 0usize;
        for bucket in buckets.iter() {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            let Some((rd, wr)) = is_allow(bucket.name.clone()).await else {
                policy_load_failures += 1;
                continue;
            };
            if rd || wr {
                let bucket_info = rustfs_madmin::BucketAccessInfo {
                    name: bucket.name.clone(),
                    details: Some(rustfs_madmin::BucketDetails {
                        versioning: BucketVersioningSys::enabled(bucket.name.as_str()).await,
                        versioning_suspended: BucketVersioningSys::suspended(bucket.name.as_str()).await,
                        locking: bucket_locking_enabled(bucket.name.as_str()).await,
                        replication: bucket_replication_enabled(bucket.name.as_str()).await,
                        quota: bucket_quota_limit(bucket.name.as_str()).await,
                    }),
                    created: bucket.created,
                    access: rustfs_madmin::AccountAccess { read: rd, write: wr },
                    ..Default::default()
                };
                account_info.buckets.push(bucket_info);
            }
        }

        if policy_load_failures > 0 {
            tracing::warn!(
                event = EVENT_ADMIN_ACCOUNT_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ACCOUNT,
                state = "bucket_policy_load_failed",
                policy_load_failures,
                "Account info omitted buckets with unreadable policies"
            );
        }

        let visible_buckets = account_info
            .buckets
            .iter()
            .map(|bucket| bucket.name.clone())
            .collect::<Vec<_>>();
        if requests_usage_snapshot(req.uri()) {
            let view = load_admin_usage_snapshot(store, &visible_buckets)
                .await
                .map_err(|err| data_usage_load_error(err, DATA_USAGE_LOAD_ERROR_MESSAGE))?;
            apply_snapshot_view_to_account_info(&mut account_info, view);
        } else {
            let usage = load_admin_data_usage_with_memory_overlay(store.clone())
                .await
                .map_err(|err| data_usage_load_error(err, DATA_USAGE_LOAD_ERROR_MESSAGE))?;
            let mut progress = load_bucket_scan_progress_for_admin(store.clone(), &visible_buckets, &usage).await;
            let measured = verified_account_bucket_usage(store, usage.buckets_usage, visible_buckets).await;
            account_info.usage_snapshot_converged = usage.usage_snapshot_converged;
            for bucket in &mut account_info.buckets {
                apply_usage_to_bucket_access_info(bucket, measured.get(&bucket.name));
                bucket.scan_progress = progress.remove(&bucket.name).map(bucket_scan_progress_response);
                bucket.initial_scan = None;
            }
        }

        let data = serde_json::to_vec(&AccountInfoResponse {
            account: account_info,
            profile,
        })
        .map_err(|_e| S3Error::with_message(S3ErrorCode::InternalError, "parse accountInfo failed"))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::storage_api::contract::bucket::MakeBucketOptions;
    use rustfs_gateway_types::persistence::{PersistedReplicationDestination, PersistedReplicationRule};
    use rustfs_iam::store::{Store as _, UserType};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq, BackendInfo};
    use rustfs_policy::policy::BucketPolicy;

    #[test]
    fn accountinfo_response_adds_optional_oidc_display_fields() {
        let mut response = AccountInfoResponse {
            account: rustfs_madmin::AccountInfo::default(),
            profile: OidcProfileFields {
                username: Some("oidc-user".to_string()),
                email: Some("oidc-user@example.test".to_string()),
                display_name: Some("OIDC User".to_string()),
                picture: Some("https://idp.example.test/oidc-user.png".to_string()),
            },
        };

        let value = serde_json::to_value(&response).expect("serialize accountinfo response");
        assert_eq!(value["username"], "oidc-user");
        assert_eq!(value["email"], "oidc-user@example.test");
        assert_eq!(value["display_name"], "OIDC User");
        assert_eq!(value["picture"], "https://idp.example.test/oidc-user.png");

        response.profile = OidcProfileFields::default();
        let legacy_shape = serde_json::to_value(&response).expect("serialize accountinfo response without OIDC fields");
        for key in ["username", "email", "display_name", "picture"] {
            assert!(!legacy_shape.as_object().unwrap().contains_key(key), "{key} must be omitted");
        }
    }

    #[test]
    fn account_info_owner_requires_signed_root_parent_and_excludes_keystone() {
        use serde_json::Value;

        let admin_key = "root-access-key";
        let claims = |pairs: &[(&str, Value)]| {
            Some(
                pairs
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), value.clone()))
                    .collect::<HashMap<String, Value>>(),
            )
        };
        let parent = Value::String(admin_key.to_string());
        let sts = Credentials {
            access_key: "sts-session".to_string(),
            parent_user: admin_key.to_string(),
            claims: claims(&[("parent", parent.clone())]),
            ..Default::default()
        };
        assert!(effective_account_info_owner(false, &sts, admin_key));

        let no_parent_claim = Credentials {
            parent_user: admin_key.to_string(),
            claims: claims(&[]),
            ..Default::default()
        };
        assert!(!effective_account_info_owner(false, &no_parent_claim, admin_key));

        let mismatched_parent_claim = Credentials {
            parent_user: admin_key.to_string(),
            claims: claims(&[("parent", Value::String("other-parent".to_string()))]),
            ..Default::default()
        };
        assert!(!effective_account_info_owner(false, &mismatched_parent_claim, admin_key));

        let keystone_colliding_username = Credentials {
            access_key: "keystone:uid".to_string(),
            parent_user: admin_key.to_string(),
            claims: claims(&[
                ("parent", parent.clone()),
                ("auth_source", Value::String("keystone".to_string())),
            ]),
            ..Default::default()
        };
        assert!(
            !effective_account_info_owner(false, &keystone_colliding_username, admin_key),
            "Keystone credentials must never be promoted to the root account"
        );
        let keystone_claim_only = Credentials {
            parent_user: admin_key.to_string(),
            claims: claims(&[
                ("parent", parent.clone()),
                ("keystone_username", Value::String(admin_key.to_string())),
            ]),
            ..Default::default()
        };
        assert!(!effective_account_info_owner(false, &keystone_claim_only, admin_key));

        let oidc = Credentials {
            parent_user: admin_key.to_string(),
            claims: claims(&[
                ("parent", parent),
                ("iss", Value::String("rustfs-oidc".to_string())),
                ("oidc_provider", Value::String("provider".to_string())),
                ("sub", Value::String("subject".to_string())),
            ]),
            ..Default::default()
        };
        assert!(!effective_account_info_owner(false, &oidc, admin_key));
        assert!(effective_account_info_owner(true, &Credentials::default(), admin_key));
    }

    #[test]
    fn test_account_info_structure() {
        // Test AccountInfo struct creation and serialization
        let account_info = AccountInfo {
            account_name: "test-account".to_string(),
            server: BackendInfo::default(),
            policy: BucketPolicy::default(),
        };

        assert_eq!(account_info.account_name, "test-account");

        // Test JSON serialization (PascalCase rename)
        let json_str = serde_json::to_string(&account_info).unwrap();
        assert!(json_str.contains("AccountName"));
    }

    #[test]
    fn test_account_info_default() {
        // Test that AccountInfo can be created with default values
        let default_info = AccountInfo::default();

        assert!(default_info.account_name.is_empty());
    }

    #[test]
    fn test_resolve_bucket_access() {
        assert_eq!(resolve_bucket_access(false, false, false), (false, false));
        assert_eq!(resolve_bucket_access(true, false, false), (true, false));
        assert_eq!(resolve_bucket_access(false, true, false), (true, false));
        assert_eq!(resolve_bucket_access(false, false, true), (false, true));
    }

    #[test]
    fn accountinfo_bucket_access_info_uses_data_usage_stats() {
        let mut bucket_info = rustfs_madmin::BucketAccessInfo {
            name: "agent".to_string(),
            ..Default::default()
        };
        let usage = BucketUsageInfo {
            size: 222 * 1024 * 1024,
            objects_count: 109,
            object_size_histogram: HashMap::from([("1MiB-10MiB".to_string(), 109)]),
            object_versions_histogram: HashMap::from([("SINGLE_VERSION".to_string(), 109)]),
            ..Default::default()
        };

        apply_usage_to_bucket_access_info(&mut bucket_info, Some(&usage));

        assert_eq!(bucket_info.size, Some(usage.size));
        assert_eq!(bucket_info.objects, Some(usage.objects_count));
        assert_eq!(bucket_info.object_sizes_histogram.as_ref(), Some(&usage.object_size_histogram));
        assert_eq!(bucket_info.object_versions_histogram.as_ref(), Some(&usage.object_versions_histogram));
    }

    /// Buckets without snapshot coverage keep their stats absent so the wire
    /// omits the fields instead of reporting confirmed zeros
    /// (rustfs/backlog#1306 contract decision, option A).
    #[test]
    fn accountinfo_bucket_access_info_leaves_stats_absent_without_usage() {
        let mut bucket_info = rustfs_madmin::BucketAccessInfo {
            name: "agent".to_string(),
            ..Default::default()
        };

        apply_usage_to_bucket_access_info(&mut bucket_info, None);

        assert_eq!(bucket_info.size, None);
        assert_eq!(bucket_info.objects, None);
        assert_eq!(bucket_info.object_sizes_histogram, None);
        assert_eq!(bucket_info.object_versions_histogram, None);
    }

    #[test]
    fn accountinfo_partial_progress_never_fills_total_usage_fields() {
        let mut bucket_info = rustfs_madmin::BucketAccessInfo {
            name: "scanning".into(),
            scan_progress: Some(bucket_scan_progress_response(rustfs_data_usage::BucketScanProgress {
                stage: rustfs_data_usage::BucketScanStage::Scanning,
                updated_at: 1000,
                objects: Some(7),
                size: Some(71),
                sources_observed: 1,
                sources_total: 2,
                partial: true,
                converged: false,
                scanner_epoch: 0,
                scanner_cycle: 0,
                active_scanner_cycle_max: Some(0),
                blocker: Some("runtime_budget".to_owned()),
            })),
            ..Default::default()
        };
        apply_usage_to_bucket_access_info(&mut bucket_info, None);
        let value = serde_json::to_value(&bucket_info).expect("serialize partial-only bucket");
        assert!(value.get("objects").is_none());
        assert!(value.get("size").is_none());
        assert_eq!(value["scan_progress"]["objects"], 7);
        assert_eq!(value["scan_progress"]["size"], 71);
        let mut usage = BucketUsageInfo {
            size: 900,
            objects_count: 90,
            ..Default::default()
        };
        usage.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 1,
            cycle: 2,
            certified_at: std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(500),
        });
        apply_usage_to_bucket_access_info(&mut bucket_info, Some(&usage));
        assert_eq!((bucket_info.objects, bucket_info.size), (Some(90), Some(900)));
        assert_eq!(bucket_info.usage_updated_at, Some(500));
        assert_eq!(bucket_info.scan_progress.expect("separate partial view").objects, Some(7));
    }

    #[test]
    fn accountinfo_snapshot_exposes_newer_observation_as_completed_progress() {
        let observed = ObservedBucketUsage {
            objects: 25,
            size: 250,
            completed_at: std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(40),
            sources: 2,
            newest_source: (2, 9),
        };
        let progress = observed.scan_progress().expect("completed observation progress");
        assert_eq!(progress.stage, BucketScanStage::Completed);
        assert_eq!(progress.updated_at, 40_000);
        assert_eq!((progress.objects, progress.size), (Some(25), Some(250)));
        assert_eq!((progress.sources_observed, progress.sources_total), (2, 2));
        assert!(!progress.partial);
        assert!(progress.converged);
        assert_eq!(progress.blocker, None);

        let (progress, initial_scan) = snapshot_bucket_scan_progress(None, true, Some(&observed));
        let progress = progress.expect("measured bucket keeps its observation separate from totals");
        assert_eq!(progress.stage, BucketScanStage::Completed);
        assert!(!initial_scan, "steady-state observations are not an initial scan");
        assert!(snapshot_bucket_scan_progress(None, false, Some(&observed)).0.is_none());
        assert!(snapshot_bucket_scan_progress(None, true, None).0.is_none());

        let initial = rustfs_data_usage::BucketScanProgress {
            stage: BucketScanStage::Scanning,
            updated_at: 1000,
            objects: Some(7),
            size: Some(71),
            sources_observed: 1,
            sources_total: 2,
            partial: true,
            converged: false,
            scanner_epoch: 0,
            scanner_cycle: 0,
            active_scanner_cycle_max: Some(0),
            blocker: Some("runtime_budget".to_owned()),
        };
        let (progress, initial_scan) = snapshot_bucket_scan_progress(Some(initial.clone()), false, Some(&observed));
        assert_eq!(progress, Some(initial));
        assert!(initial_scan);

        let epoch_observation = ObservedBucketUsage {
            objects: observed.objects,
            size: observed.size,
            completed_at: std::time::SystemTime::UNIX_EPOCH,
            sources: observed.sources,
            newest_source: observed.newest_source,
        };
        assert!(epoch_observation.scan_progress().is_none());

        let mut bucket = rustfs_madmin::BucketAccessInfo {
            name: "hot".to_owned(),
            ..Default::default()
        };
        let mut usage = BucketUsageInfo {
            size: 100,
            objects_count: 10,
            usage_value_state: Some(BucketUsageValueState::Carried),
            ..Default::default()
        };
        usage.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 2,
            cycle: 3,
            certified_at: std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(30),
        });
        usage.mark_carried();
        apply_usage_to_bucket_access_info(&mut bucket, Some(&usage));
        let (progress, initial_scan) = snapshot_bucket_scan_progress(None, true, Some(&observed));
        bucket.scan_progress = progress.map(bucket_scan_progress_response);
        bucket.initial_scan = Some(initial_scan);
        let value = serde_json::to_value(&bucket).expect("serialize carried bucket with observed progress");
        assert_eq!((value["objects"].as_u64(), value["size"].as_u64()), (Some(10), Some(100)));
        assert_eq!(value["usage_value_state"], "carried");
        assert_eq!(value["usage_updated_at"], 30_000);
        assert_eq!(value["initial_scan"], false);
        assert_eq!(value["scan_progress"]["stage"], "completed");
        assert_eq!(value["scan_progress"]["updated_at"], 40_000);
        assert_eq!(
            (value["scan_progress"]["objects"].as_u64(), value["scan_progress"]["size"].as_u64()),
            (Some(25), Some(250))
        );
        assert_eq!(value["scan_progress"]["partial"], false);
        assert_eq!(value["scan_progress"]["converged"], true);
    }

    #[test]
    fn accountinfo_snapshot_applies_observation_without_replacing_carried_totals() {
        let observed = ObservedBucketUsage {
            objects: 25,
            size: 250,
            completed_at: std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(40),
            sources: 2,
            newest_source: (2, 9),
        };
        let mut carried = BucketUsageInfo {
            size: 100,
            objects_count: 10,
            ..Default::default()
        };
        carried.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 2,
            cycle: 3,
            certified_at: std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(30),
        });
        carried.mark_carried();
        let initial = rustfs_data_usage::BucketScanProgress {
            stage: BucketScanStage::Scanning,
            updated_at: 1000,
            objects: Some(7),
            size: Some(71),
            sources_observed: 1,
            sources_total: 2,
            partial: true,
            converged: false,
            scanner_epoch: 0,
            scanner_cycle: 0,
            active_scanner_cycle_max: Some(0),
            blocker: None,
        };
        let view = AdminUsageSnapshot {
            usage: rustfs_data_usage::DataUsageInfo {
                usage_snapshot_converged: Some(false),
                buckets_usage: HashMap::from([("hot".to_owned(), carried)]),
                ..Default::default()
            },
            snapshot_view: true,
            observed_buckets: HashMap::from([("hot".to_owned(), observed)]),
            initial_scan_progress: HashMap::from([("new".to_owned(), initial)]),
            unmeasured_buckets: vec!["new".to_owned()],
        };
        let mut account = rustfs_madmin::AccountInfo {
            buckets: vec![
                rustfs_madmin::BucketAccessInfo {
                    name: "hot".to_owned(),
                    ..Default::default()
                },
                rustfs_madmin::BucketAccessInfo {
                    name: "new".to_owned(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        apply_snapshot_view_to_account_info(&mut account, view);
        assert_eq!(account.usage_snapshot_converged, Some(false));
        let hot = serde_json::to_value(&account.buckets[0]).expect("hot bucket wire");
        assert_eq!((hot["objects"].as_u64(), hot["size"].as_u64()), (Some(10), Some(100)));
        assert_eq!(hot["usage_value_state"], "carried");
        assert_eq!(hot["usage_updated_at"], 30_000);
        assert_eq!(hot["initial_scan"], false);
        assert_eq!(
            hot["observed_usage"],
            serde_json::json!({
                "objects": 25,
                "size": 250,
                "completed_at": 40_000,
            })
        );
        assert_eq!(hot["scan_progress"]["stage"], "completed");
        assert_eq!(hot["scan_progress"]["updated_at"], 40_000);
        assert_eq!(
            (hot["scan_progress"]["objects"].as_u64(), hot["scan_progress"]["size"].as_u64()),
            (Some(25), Some(250))
        );
        let new = serde_json::to_value(&account.buckets[1]).expect("new bucket wire");
        assert!(new.get("objects").is_none());
        assert!(new.get("size").is_none());
        assert!(new.get("observed_usage").is_none());
        assert_eq!(new["initial_scan"], true);
        assert_eq!(new["scan_progress"]["stage"], "scanning");
        assert_eq!(new["scan_progress"]["objects"], 7);
    }

    #[test]
    fn accountinfo_snapshot_projects_observed_usage_for_unmeasured_buckets_across_progress_states() {
        let completed_at = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(1_800_000_000_123);
        let mk_observed = |objects: u64, size: u64| ObservedBucketUsage {
            objects,
            size,
            completed_at,
            sources: 2,
            newest_source: (2, 9),
        };
        let mk_progress = |objects: u64, updated_at: u64| rustfs_data_usage::BucketScanProgress {
            stage: BucketScanStage::Scanning,
            updated_at,
            objects: Some(objects),
            size: Some(objects * 10),
            sources_observed: 1,
            sources_total: 2,
            partial: true,
            converged: false,
            scanner_epoch: 0,
            scanner_cycle: 0,
            active_scanner_cycle_max: Some(0),
            blocker: None,
        };
        let invalid_epoch = ObservedBucketUsage {
            objects: 100,
            size: 1000,
            completed_at: std::time::SystemTime::UNIX_EPOCH,
            sources: 1,
            newest_source: (2, 9),
        };
        let invalid_sources = ObservedBucketUsage {
            objects: 100,
            size: 1000,
            completed_at,
            sources: 0,
            newest_source: (2, 9),
        };
        let mut certified = BucketUsageInfo {
            size: 410,
            objects_count: 41,
            ..Default::default()
        };
        certified.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 2,
            cycle: 8,
            certified_at: std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(30),
        });
        let view = AdminUsageSnapshot {
            usage: rustfs_data_usage::DataUsageInfo {
                usage_snapshot_converged: Some(false),
                buckets_usage: HashMap::from([("cold".to_owned(), certified)]),
                objects_total_count: 41,
                objects_total_size: 410,
                ..Default::default()
            },
            snapshot_view: true,
            observed_buckets: HashMap::from([
                ("obs-no-progress".to_owned(), mk_observed(1000, 10_000)),
                ("obs-smaller-progress".to_owned(), mk_observed(1000, 10_000)),
                ("obs-larger-progress".to_owned(), mk_observed(1000, 10_000)),
                ("obs-zero".to_owned(), mk_observed(0, 0)),
                ("obs-epoch-zero".to_owned(), invalid_epoch),
                ("obs-no-sources".to_owned(), invalid_sources),
                ("unauthorized".to_owned(), mk_observed(9999, 99_990)),
            ]),
            initial_scan_progress: HashMap::from([
                ("obs-smaller-progress".to_owned(), mk_progress(7, 1_800_000_002_000)),
                ("obs-larger-progress".to_owned(), mk_progress(1100, 1_800_000_001_000)),
            ]),
            unmeasured_buckets: vec![
                "obs-no-progress".to_owned(),
                "obs-smaller-progress".to_owned(),
                "obs-larger-progress".to_owned(),
                "obs-zero".to_owned(),
                "obs-epoch-zero".to_owned(),
                "obs-no-sources".to_owned(),
            ],
        };
        let mut account = rustfs_madmin::AccountInfo {
            buckets: [
                "cold",
                "obs-no-progress",
                "obs-smaller-progress",
                "obs-larger-progress",
                "obs-zero",
                "obs-epoch-zero",
                "obs-no-sources",
            ]
            .into_iter()
            .map(|name| rustfs_madmin::BucketAccessInfo {
                name: name.to_owned(),
                ..Default::default()
            })
            .collect(),
            ..Default::default()
        };

        apply_snapshot_view_to_account_info(&mut account, view);
        let serialized = serde_json::to_value(&account).expect("serialize snapshot accountinfo");
        let rows = serialized["buckets"].as_array().expect("buckets array");
        let row = |name: &str| rows.iter().find(|entry| entry["name"] == name).expect("expected bucket row");

        // Unauthorized buckets present in the snapshot never appear in AccountInfo.
        assert!(rows.iter().all(|entry| entry["name"] != "unauthorized"));

        // Certified cold bucket retains its measured row and original certificate time.
        let cold = row("cold");
        assert_eq!((cold["objects"].as_u64(), cold["size"].as_u64()), (Some(41), Some(410)));
        assert_eq!(cold["usage_value_state"], "certified");
        assert_eq!(cold["usage_updated_at"], 30_000);
        assert_eq!(cold["initial_scan"], false);
        assert!(cold.get("observed_usage").is_none());

        // Unmeasured bucket with observation and no running progress omits measured fields & scan_progress.
        let no_progress = row("obs-no-progress");
        for absent in ["objects", "size", "usage_value_state", "usage_updated_at", "scan_progress"] {
            assert!(no_progress.get(absent).is_none(), "{absent} must stay absent: {no_progress}");
        }
        assert_eq!(no_progress["initial_scan"], false);
        assert_eq!(
            no_progress["observed_usage"],
            serde_json::json!({
                "objects": 1000,
                "size": 10_000,
                "completed_at": 1_800_000_000_123u64,
            })
        );

        // Both smaller (reset) and larger partial progress preserve observed_usage alongside scan_progress.
        for (name, progress_objects) in [("obs-smaller-progress", 7u64), ("obs-larger-progress", 1100u64)] {
            let entry = row(name);
            for absent in ["objects", "size", "usage_value_state", "usage_updated_at"] {
                assert!(entry.get(absent).is_none(), "{name}: {absent} must stay absent: {entry}");
            }
            assert_eq!(entry["initial_scan"], true);
            assert_eq!(entry["scan_progress"]["objects"], progress_objects);
            assert_eq!(entry["scan_progress"]["partial"], true);
            assert_eq!(
                entry["observed_usage"],
                serde_json::json!({
                    "objects": 1000,
                    "size": 10_000,
                    "completed_at": 1_800_000_000_123u64,
                })
            );
        }

        // Confirmed zero observation preserves explicit zeros when timestamp and sources are valid.
        let zero = row("obs-zero");
        assert!(zero.get("objects").is_none());
        assert_eq!(
            zero["observed_usage"],
            serde_json::json!({
                "objects": 0,
                "size": 0,
                "completed_at": 1_800_000_000_123u64,
            })
        );

        // Invalid timestamp (0 ms) or zero sources omit observed_usage cleanly.
        for invalid in ["obs-epoch-zero", "obs-no-sources"] {
            assert!(row(invalid).get("observed_usage").is_none(), "{invalid} must omit observed_usage");
        }

        // Legacy clients ignoring unknown fields continue to parse the response cleanly.
        #[derive(serde::Deserialize)]
        struct LegacyBucketRow {
            name: String,
            #[serde(default)]
            objects: Option<u64>,
            #[serde(default)]
            size: Option<u64>,
        }
        let legacy: LegacyBucketRow =
            serde_json::from_value(row("obs-smaller-progress").clone()).expect("legacy client ignores additive observed_usage");
        assert_eq!((legacy.name.as_str(), legacy.objects, legacy.size), ("obs-smaller-progress", None, None));
    }

    #[test]
    fn accountinfo_selects_only_the_explicit_snapshot_view() {
        for (query, expected) in [
            ("", false),
            ("?view=other", false),
            ("?snapshot=true", false),
            ("?other=view%3Dsnapshot", false),
            ("?view=snapshot", true),
            ("?client=console&view=%73napshot", true),
        ] {
            let uri = format!("/rustfs/admin/v3/accountinfo{query}").parse().expect("test URI");
            assert_eq!(requests_usage_snapshot(&uri), expected, "{query}");
        }
    }

    #[test]
    fn accountinfo_scan_progress_projection_preserves_wire_contract() {
        for (stage, objects, size, sources_observed) in [
            (BucketScanStage::Enumerating, None, None, 2),
            (BucketScanStage::Scanning, Some(7), Some(71), 2),
            (BucketScanStage::AwaitingSources, Some(0), Some(0), 1),
            (BucketScanStage::Completed, Some(7), Some(71), 2),
        ] {
            let progress = rustfs_data_usage::BucketScanProgress {
                stage,
                updated_at: 1000,
                objects,
                size,
                sources_observed,
                sources_total: 2,
                partial: stage != BucketScanStage::Completed,
                converged: stage == BucketScanStage::Completed,
                scanner_epoch: 0,
                scanner_cycle: 0,
                active_scanner_cycle_max: matches!(stage, BucketScanStage::Scanning | BucketScanStage::Enumerating).then_some(0),
                blocker: (stage != BucketScanStage::Completed).then(|| "runtime_budget".to_owned()),
            };
            let expected = serde_json::to_value(&progress).expect("domain progress wire contract");
            let response = bucket_scan_progress_response(progress);
            assert_eq!(serde_json::to_value(response).expect("SDK progress response"), expected);
        }
    }

    #[test]
    fn accountinfo_usage_provenance_projection_preserves_wire_contract() {
        for state in [
            BucketUsageValueState::Certified,
            BucketUsageValueState::Carried,
            BucketUsageValueState::Observed,
            BucketUsageValueState::Unknown,
        ] {
            let usage = BucketUsageInfo {
                usage_value_state: Some(state),
                ..Default::default()
            };
            let mut bucket = rustfs_madmin::BucketAccessInfo::default();
            apply_usage_to_bucket_access_info(&mut bucket, Some(&usage));
            assert_eq!(
                serde_json::to_value(bucket).expect("SDK usage provenance")["usage_value_state"],
                serde_json::to_value(state).expect("domain provenance wire contract")
            );
        }
    }

    #[test]
    fn accountinfo_data_usage_errors_preserve_transient_status_without_disk_details() {
        let cases = [
            (StorageError::other("sensitive disk path"), S3ErrorCode::InternalError),
            (StorageError::Timeout, S3ErrorCode::ServiceUnavailable),
            (
                StorageError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "sensitive disk path")),
                S3ErrorCode::ServiceUnavailable,
            ),
        ];
        for (error, expected) in cases {
            let err = data_usage_load_error(error, DATA_USAGE_LOAD_ERROR_MESSAGE);
            assert_eq!(err.code(), &expected);
            assert_eq!(err.message(), Some("failed to load data usage"));
        }
    }

    #[test]
    fn accountinfo_bucket_details_marks_object_lock_enabled() {
        let enabled = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            ..Default::default()
        };
        let disabled = ObjectLockConfiguration::default();

        assert!(object_lock_config_enabled(&enabled));
        assert!(!object_lock_config_enabled(&disabled));
    }

    #[test]
    fn accountinfo_bucket_details_marks_replication_enabled_rules() {
        let enabled = replication_config_with_status(Status::ENABLED.as_str());
        let disabled = replication_config_with_status(Status::DISABLED.as_str());

        assert!(replication_config_enabled(&enabled));
        assert!(!replication_config_enabled(&disabled));
    }

    fn replication_config_with_status(status: &str) -> PersistedReplicationConfiguration {
        PersistedReplicationConfiguration {
            role: "arn:aws:iam::123456789012:role/replication".to_string(),
            rules: vec![PersistedReplicationRule {
                delete_marker_replication: None,
                delete_replication: None,
                destination: PersistedReplicationDestination {
                    bucket: "arn:aws:s3:::target".to_string(),
                    ..Default::default()
                },
                existing_object_replication: None,
                filter: None,
                id: None,
                prefix: None,
                priority: None,
                source_selection_criteria: None,
                status: status.to_owned(),
            }],
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn accountinfo_bucket_access_combines_identity_and_bucket_policies() {
        use crate::admin::storage_api::contract::bucket::BucketOperations as _;
        use rustfs_policy::policy::Policy;

        crate::app::gating_test_env::run_large_stack_test("account-info-bucket-policy", || async {
            let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed isolated IAM format");
            let iam = rustfs_iam::build_iam_sys(store.clone())
                .await
                .expect("initialize isolated IAM");
            iam.create_user(
                "account-info-policy-user",
                &AddOrUpdateUserReq {
                    secret_key: "account-info-policy-secret".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create account info user");
            let cred = iam
                .get_user("account-info-policy-user")
                .await
                .expect("load account info user")
                .credentials;
            let bucket = format!("account-info-policy-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let conditions = HashMap::new();
            let bucket_arn = format!("arn:aws:s3:::{bucket}");
            let objects_arn = format!("{bucket_arn}/*");

            let allow_bucket_policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": "account-info-policy-user"},
                    "Action": ["s3:ListBucket", "s3:PutObject"],
                    "Resource": [bucket_arn.clone(), objects_arn.clone()]
                }]
            });
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&allow_bucket_policy).expect("serialize allow bucket policy"),
                )
                .await
                .expect("store allow bucket policy");
            let (policy, _) = store.get_bucket_policy(&bucket).await.expect("load allow bucket policy");
            assert!(
                bucket_action_allowed(&iam, &cred, &conditions, false, &bucket, Some(&policy), S3Action::ListBucketAction).await,
                "a bucket-policy Allow alone must grant read access"
            );
            assert!(
                bucket_action_allowed(&iam, &cred, &conditions, false, &bucket, Some(&policy), S3Action::PutObjectAction).await,
                "a bucket-policy Allow alone must grant write access"
            );

            let identity_policy = Policy::parse_config(
                serde_json::to_vec(&serde_json::json!({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Allow",
                        "Action": ["s3:ListBucket", "s3:PutObject"],
                        "Resource": [bucket_arn.clone(), objects_arn.clone()]
                    }]
                }))
                .expect("serialize identity policy")
                .as_slice(),
            )
            .expect("parse identity policy");
            iam.set_policy("account-info-identity", identity_policy)
                .await
                .expect("store identity policy");
            iam.policy_db_set("account-info-policy-user", UserType::Reg, false, "account-info-identity")
                .await
                .expect("attach identity policy");

            let deny_bucket_policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Deny",
                    "Principal": {"AWS": "account-info-policy-user"},
                    "Action": "s3:ListBucket",
                    "Resource": bucket_arn
                }]
            });
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&deny_bucket_policy).expect("serialize deny bucket policy"),
                )
                .await
                .expect("store deny bucket policy");
            let (policy, _) = store.get_bucket_policy(&bucket).await.expect("load deny bucket policy");
            assert!(
                !bucket_action_allowed(&iam, &cred, &conditions, false, &bucket, Some(&policy), S3Action::ListBucketAction).await,
                "a bucket-policy Deny must clear an identity-policy read grant"
            );
            assert!(
                bucket_action_allowed(&iam, &cred, &conditions, false, &bucket, Some(&policy), S3Action::PutObjectAction).await,
                "the unrelated identity grant must remain visible"
            );

            let wildcard_identity = Policy::parse_config(
                serde_json::to_vec(&serde_json::json!({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Allow",
                        "Action": "s3:PutObject",
                        "Resource": "arn:aws:s3:::*"
                    }]
                }))
                .expect("serialize wildcard identity policy")
                .as_slice(),
            )
            .expect("parse wildcard identity policy");
            iam.set_policy("account-info-identity", wildcard_identity)
                .await
                .expect("store wildcard identity policy");
            let deny_put_bucket_policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Deny",
                    "Principal": {"AWS": "account-info-policy-user"},
                    "Action": "s3:PutObject",
                    "Resource": objects_arn
                }]
            });
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&deny_put_bucket_policy).expect("serialize deny write bucket policy"),
                )
                .await
                .expect("store deny write bucket policy");
            let (policy, _) = store.get_bucket_policy(&bucket).await.expect("load deny write bucket policy");
            assert!(
                !bucket_write_potential(&iam, &cred, &conditions, false, &bucket, Some(&policy)).await,
                "bucket-policy object deny must clear a wildcard identity write grant"
            );

            let deny_put_identity = Policy::parse_config(
                serde_json::to_vec(&serde_json::json!({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Deny",
                        "Action": "s3:PutObject",
                        "Resource": objects_arn
                    }]
                }))
                .expect("serialize deny write identity policy")
                .as_slice(),
            )
            .expect("parse deny write identity policy");
            iam.set_policy("account-info-identity", deny_put_identity)
                .await
                .expect("store deny write identity policy");
            let allow_put_bucket_policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": "account-info-policy-user"},
                    "Action": "s3:PutObject",
                    "Resource": objects_arn
                }]
            });
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&allow_put_bucket_policy).expect("serialize allow write bucket policy"),
                )
                .await
                .expect("store allow write bucket policy");
            let (policy, _) = store
                .get_bucket_policy(&bucket)
                .await
                .expect("load allow write bucket policy");
            assert!(
                !bucket_write_potential(&iam, &cred, &conditions, false, &bucket, Some(&policy)).await,
                "identity object deny must block bucket-policy write potential"
            );
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn accountinfo_reports_prefix_scoped_write_grant() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, IamInterface};
        use crate::admin::storage_api::contract::bucket::BucketOperations as _;
        use crate::runtime_sources::ServerContextSlot;

        struct ReadyIam(Arc<IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }

        crate::app::gating_test_env::run_large_stack_test("account-info-prefix-write", || async {
            let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed isolated IAM format");
            let iam = rustfs_iam::build_iam_sys(store.clone())
                .await
                .expect("initialize isolated IAM");
            iam.create_user(
                "account-info-prefix-writer",
                &AddOrUpdateUserReq {
                    secret_key: "account-info-prefix-secret".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create prefix writer");
            let bucket = format!("account-info-prefix-{}", uuid::Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            let prefix_policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": "account-info-prefix-writer"},
                    "Action": "s3:PutObject",
                    "Resource": format!("arn:aws:s3:::{bucket}/logs/*")
                }]
            });
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&prefix_policy).expect("serialize prefix bucket policy"),
                )
                .await
                .expect("store prefix bucket policy");
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let context = Arc::new(AppContext::new(store.clone(), Arc::new(ReadyIam(Arc::clone(&iam))), ambient.kms()));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "account-info-prefix-root".to_owned(),
                secret_key: "account-info-prefix-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            let slot = ServerContextSlot::new();
            assert!(slot.install(context));
            let response = AccountInfoHandler {}
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/accountinfo")
                        .extension(Arc::clone(&slot))
                        .credentials("account-info-prefix-writer", "account-info-prefix-secret", None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect("account info response");
            let (status, _headers, mut body) = response.into_parts();
            assert_eq!(status, StatusCode::OK);
            let payload = body.store_all_limited(1 << 20).await.expect("account info body");
            let info: rustfs_madmin::AccountInfo = serde_json::from_slice(&payload).expect("decode account info");
            let access = info
                .buckets
                .iter()
                .find(|entry| entry.name == bucket)
                .unwrap_or_else(|| panic!("prefix-scoped write bucket must be listed"));
            assert!(access.access.write, "prefix-scoped PutObject must set the write summary");
            assert!(!access.access.read, "no bucket read grant is present");
        });
    }
}
