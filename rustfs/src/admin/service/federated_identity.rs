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

use super::session_policy::populate_session_policy;
use crate::admin::{
    handlers::site_replication::site_replication_iam_change_hook,
    runtime_sources::{current_action_credentials, current_ready_iam_handle, current_token_signing_key},
};
use rustfs_iam::{
    federation::{
        FederatedSessionBinding, FederatedSessionBindingError, FederatedSessionTransaction, OIDC_PROFILE_CLAIM,
        OIDC_VIRTUAL_PARENT_CLAIM,
    },
    store::{MappedPolicy, object::ObjectStore},
    sys::{IamSys, OIDC_EXPLICIT_POLICIES_CLAIM, OIDC_ISSUER_CLAIM, is_safe_claim_policy_name},
};
use rustfs_madmin::{SITE_REPL_API_VERSION, SR_IAM_ITEM_CONSOLE_LOGOUT, SR_IAM_ITEM_STS_ACC, SRIAMItem, SRSTSCredential};
use rustfs_policy::auth::get_new_credentials_with_metadata;
use rustfs_s3_types::{S3Error, S3ErrorCode};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use time::{Duration, OffsetDateTime};
use tracing::{debug, warn};

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_OIDC: &str = "oidc";
const EVENT_ADMIN_OIDC_POLICY: &str = "admin_oidc_policy";

pub(crate) struct DefaultFederatedSessionBinding;

// Legacy receivers reject an empty parsed mapping; current receivers ignore it when the virtual-parent marker is present.
const OIDC_STS_REQUIRES_VIRTUAL_PARENT_RECEIVER_POLICY: &str = " ";

const OIDC_POLICY_UNRESOLVED_MESSAGE: &str = "OIDC policy mapping did not resolve to current policies";
const OIDC_POLICY_UNSUPPORTED_MESSAGE: &str =
    "OIDC policy mapping includes policies whose names are not allowed in session claims";

/// Mapped OIDC policy names that can be issued, plus the unmapped group names that were skipped.
#[derive(Debug, PartialEq, Eq)]
struct OidcPolicySelection {
    usable: Vec<String>,
    ignored: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum OidcPolicyRejection {
    /// Existing policies that session claims cannot carry. Dropping them could remove an explicit
    /// Deny and broaden access, so the login fails closed.
    Unsupported(Vec<String>),
    /// Names that must resolve but do not: absent names from an IAM mapping, role policy, or
    /// dedicated policy claim, and existing policies that failed to resolve.
    Unresolved(Vec<String>),
    /// No mapped name resolves to a usable policy.
    Empty,
}

/// Only names from `ignorable_policy_names` (groups-claim values) may be skipped, and only when
/// storage confirmed that no such policy exists (`missing_policy_names`); directory providers emit
/// groups such as `DOMAIN\Domain Users` that never map. Every other name must resolve to an
/// existing policy with a claim-safe name, so the signed `policy` claim keeps listing only
/// resolvable names for request-time evaluation and site replication receivers.
fn select_oidc_policies(
    selected_policy_names: &[String],
    ignorable_policy_names: &[String],
    resolved_policy_names: &[String],
    missing_policy_names: &[String],
) -> Result<OidcPolicySelection, OidcPolicyRejection> {
    let mut usable = Vec::new();
    let mut ignored = Vec::new();
    let mut unsupported = Vec::new();
    let mut unresolved = Vec::new();
    for policy_name in selected_policy_names {
        let is_safe = is_safe_claim_policy_name(policy_name);
        let bucket = if is_safe && resolved_policy_names.contains(policy_name) {
            &mut usable
        } else if missing_policy_names.contains(policy_name) {
            if ignorable_policy_names.contains(policy_name) {
                &mut ignored
            } else {
                &mut unresolved
            }
        } else if !is_safe {
            &mut unsupported
        } else {
            &mut unresolved
        };
        bucket.push(policy_name.clone());
    }

    if !unsupported.is_empty() {
        Err(OidcPolicyRejection::Unsupported(unsupported))
    } else if !unresolved.is_empty() {
        Err(OidcPolicyRejection::Unresolved(unresolved))
    } else if usable.is_empty() {
        Err(OidcPolicyRejection::Empty)
    } else {
        Ok(OidcPolicySelection { usable, ignored })
    }
}

pub(crate) async fn backchannel_logout(provider_id: &str, token: &str) -> Result<(), rustfs_iam::federation::FederationError> {
    use rustfs_iam::federation::FederationError;
    let unavailable = || FederationError::Logout("logout unavailable".into());
    let federation = crate::admin::runtime_sources::current_federated_identity_service().ok_or_else(unavailable)?;
    let logout = federation
        .verify_logout_token(provider_id, token)
        .await?
        .into_replication_event()
        .map_err(|_| unavailable())?;
    let iam = current_ready_iam_handle().map_err(|_| unavailable())?;
    // A local peer failure must not prevent other sites from recording the cutoff.
    let local = iam.revoke_console_sessions(&logout).await;
    let remote = site_replication_iam_change_hook(SRIAMItem {
        r#type: SR_IAM_ITEM_CONSOLE_LOGOUT.to_owned(),
        console_logout: Some(logout),
        updated_at: Some(OffsetDateTime::now_utc()),
        api_version: Some(SITE_REPL_API_VERSION.to_owned()),
        ..Default::default()
    })
    .await;
    local.map_err(|_| unavailable())?;
    remote.map_err(|_| unavailable())
}

fn build_oidc_token_claims(transaction: &FederatedSessionTransaction) -> HashMap<String, Value> {
    let authorization = &transaction.authorization;
    let mut token_claims = HashMap::new();
    token_claims.insert("sub".to_string(), Value::String(authorization.subject().to_string()));
    token_claims.insert("iss".to_string(), Value::String("rustfs-oidc".to_string()));
    if let Some(issuer) = authorization.issuer() {
        token_claims.insert(OIDC_ISSUER_CLAIM.to_string(), Value::String(issuer.to_string()));
    }
    token_claims.insert("oidc_provider".to_string(), Value::String(authorization.provider_id().to_string()));

    if !authorization.email().is_empty() {
        token_claims.insert("email".to_string(), Value::String(authorization.email().to_string()));
    }
    if !authorization.username().is_empty() {
        token_claims.insert("preferred_username".to_string(), Value::String(authorization.username().to_string()));
    }
    // A nested object, so policy condition expansion (string claims only)
    // never sees display metadata such as a user-editable name.
    if let Some(profile) = authorization.profile().to_claim_value() {
        token_claims.insert(OIDC_PROFILE_CLAIM.to_string(), profile);
    }
    if !authorization.mapped_iam_groups().is_empty() {
        token_claims.insert(
            "groups".to_string(),
            Value::Array(
                authorization
                    .mapped_iam_groups()
                    .iter()
                    .map(|group| Value::String(group.clone()))
                    .collect(),
            ),
        );
    }
    if !authorization.roles().is_empty() {
        token_claims.insert(
            "roles".to_string(),
            Value::Array(authorization.roles().iter().cloned().map(Value::String).collect()),
        );
    }

    token_claims
}

async fn log_oidc_policy_diagnostics(
    iam_store: &IamSys<ObjectStore>,
    provider_id: &str,
    parent_user: &str,
    policies: &[String],
    groups: &[String],
) {
    if policies.is_empty() {
        let policy_documents = BTreeMap::<String, Value>::new();
        let missing_policies = Vec::<String>::new();
        let combined_policy = Value::Null;
        debug!(
            provider_id = %provider_id,
            parent_user = %parent_user,
            policy_count = 0,
            group_count = groups.len(),
            policies = ?policies,
            groups = ?groups,
            policy_documents = ?policy_documents,
            missing_policies = ?missing_policies,
            combined_policy = ?combined_policy,
            "OIDC STS policy diagnostics"
        );
        return;
    }

    match iam_store.list_policy_docs("").await {
        Ok(policy_docs) => {
            let mut policy_documents = BTreeMap::new();
            let mut missing_policies = Vec::new();
            for policy_name in policies {
                match policy_docs.get(policy_name) {
                    Some(policy_doc) => {
                        let policy_doc_json = serde_json::to_value(policy_doc).unwrap_or_else(|err| {
                            serde_json::json!({
                                "serialization_error": err.to_string(),
                            })
                        });
                        policy_documents.insert(policy_name.clone(), policy_doc_json);
                    }
                    None => missing_policies.push(policy_name.clone()),
                }
            }

            let combined_policy = iam_store.get_combined_policy(policies).await;
            let combined_policy_json = serde_json::to_value(&combined_policy).unwrap_or_else(|err| {
                serde_json::json!({
                    "serialization_error": err.to_string(),
                })
            });

            debug!(
                provider_id = %provider_id,
                parent_user = %parent_user,
                policy_count = policies.len(),
                group_count = groups.len(),
                policies = ?policies,
                groups = ?groups,
                policy_documents = ?policy_documents,
                missing_policies = ?missing_policies,
                combined_policy = ?combined_policy_json,
                "OIDC STS policy diagnostics"
            );
        }
        Err(err) => {
            warn!(
                provider_id = %provider_id,
                parent_user = %parent_user,
                policy_count = policies.len(),
                group_count = groups.len(),
                policies = ?policies,
                groups = ?groups,
                error = %err,
                "OIDC STS policy diagnostics failed"
            );
        }
    }
}

fn binding_error_from_s3(error: S3Error) -> FederatedSessionBindingError {
    let message = error.message().unwrap_or("federated session binding failed").to_string();
    if error.code() == &S3ErrorCode::InvalidRequest {
        FederatedSessionBindingError::InvalidRequest(message)
    } else {
        FederatedSessionBindingError::Internal(message)
    }
}

/// Returns true when a derived federated `parent_user` collides with the root access key.
///
/// The comparison mirrors the owner check performed at request time (a temporary credential
/// whose `parent_user` equals the root access key is treated as owner), so a federated login
/// whose `username`/`email`/`sub` happens to equal the root access key must be rejected at
/// issuance rather than silently granted owner.
fn parent_user_is_reserved(parent_user: &str, root_access_key: Option<&str>) -> bool {
    matches!(root_access_key, Some(root) if root == parent_user)
}

fn issue_credentials(
    transaction: &FederatedSessionTransaction,
    selected_policy_names: &[String],
    has_identity_mapping: bool,
    secret: Option<&str>,
) -> Result<rustfs_credentials::Credentials, FederatedSessionBindingError> {
    let authorization = &transaction.authorization;
    let parent_user = authorization.oidc_virtual_parent().ok_or_else(|| {
        FederatedSessionBindingError::InvalidRequest("verified OIDC identity is missing issuer or subject".to_string())
    })?;
    let mut token_claims = build_oidc_token_claims(transaction);
    if let Some(console) = &transaction.console {
        console
            .add_replication_claim(authorization, &mut token_claims)
            .map_err(|_| FederatedSessionBindingError::Internal("failed to bind Console session".to_owned()))?;
    }
    let duration = i64::try_from(transaction.duration_seconds)
        .map_err(|_| FederatedSessionBindingError::InvalidRequest("invalid duration".to_string()))?;
    let exp = OffsetDateTime::now_utc().saturating_add(Duration::seconds(duration));
    token_claims.insert("exp".to_string(), Value::Number(serde_json::Number::from(exp.unix_timestamp())));

    // Fail closed if the derived federated parent collides with the root access key. At IAM
    // request time `parent_user == root access key` is treated as owner, so issuing such a
    // credential would silently grant a federated identity full owner access.
    let root_access_key = current_action_credentials().map(|cred| cred.access_key);
    if parent_user_is_reserved(&parent_user, root_access_key.as_deref()) {
        return Err(FederatedSessionBindingError::InvalidRequest(
            "federated identity resolves to a reserved root principal".to_string(),
        ));
    }
    debug!(
        event = EVENT_ADMIN_OIDC_POLICY,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_OIDC,
        provider_id = %authorization.provider_id(),
        parent_user = %parent_user,
        email = %authorization.email(),
        username = %authorization.username(),
        sub = %authorization.subject(),
        policy_count = authorization.policies().len(),
        group_count = authorization.mapped_iam_groups().len(),
        policies = ?authorization.policies(),
        groups = ?authorization.mapped_iam_groups(),
        roles_claim_key = ?authorization.roles_claim_key(),
        has_session_policy = transaction.session_policy.is_some(),
        "OIDC STS credential claims prepared"
    );
    token_claims.insert("parent".to_string(), Value::String(parent_user.clone()));
    token_claims.insert(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.clone()));

    if !selected_policy_names.is_empty() {
        token_claims.insert("policy".to_string(), Value::String(selected_policy_names.join(",")));
        let explicit = selected_policy_names
            .iter()
            .filter(|name| !has_identity_mapping && authorization.policies().contains(name));
        token_claims.insert(
            OIDC_EXPLICIT_POLICIES_CLAIM.to_string(),
            Value::Array(explicit.cloned().map(Value::String).collect()),
        );
    } else {
        token_claims.remove("policy");
    }
    if let Some(policy) = transaction.session_policy.as_deref() {
        populate_session_policy(&mut token_claims, policy).map_err(binding_error_from_s3)?;
    }

    let secret = secret.ok_or_else(|| FederatedSessionBindingError::Internal("token signing key not initialized".to_string()))?;
    let mut credentials = get_new_credentials_with_metadata(&token_claims, secret)
        .map_err(|error| FederatedSessionBindingError::Internal(format!("credential generation failed: {error}")))?;
    credentials.parent_user = parent_user;
    credentials.groups = Some(authorization.mapped_iam_groups().to_vec());
    Ok(credentials)
}

fn site_replication_item(credentials: &rustfs_credentials::Credentials, updated_at: OffsetDateTime) -> SRIAMItem {
    SRIAMItem {
        r#type: SR_IAM_ITEM_STS_ACC.to_string(),
        sts_credential: Some(SRSTSCredential {
            access_key: credentials.access_key.clone(),
            secret_key: credentials.secret_key.clone(),
            session_token: credentials.session_token.clone(),
            parent_user: credentials.parent_user.clone(),
            parent_policy_mapping: OIDC_STS_REQUIRES_VIRTUAL_PARENT_RECEIVER_POLICY.to_string(),
            parent_updated_at: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        updated_at: Some(updated_at),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

#[async_trait::async_trait]
impl FederatedSessionBinding for DefaultFederatedSessionBinding {
    async fn bind(
        &self,
        transaction: &FederatedSessionTransaction,
    ) -> Result<rustfs_credentials::Credentials, FederatedSessionBindingError> {
        let authorization = &transaction.authorization;
        let iam_store =
            current_ready_iam_handle().map_err(|_| FederatedSessionBindingError::Internal("IAM not initialized".to_string()))?;
        let parent_user = authorization.oidc_virtual_parent().ok_or_else(|| {
            FederatedSessionBindingError::InvalidRequest("verified OIDC identity is missing issuer or subject".to_string())
        })?;
        let (mapped_policy_names, has_identity_mapping) = iam_store
            .sts_policy_db_get_with_identity_mapping(&parent_user, &Some(authorization.mapped_iam_groups().to_vec()))
            .await
            .map_err(|_| FederatedSessionBindingError::Internal("failed to resolve OIDC policy mapping".to_string()))?;
        // An explicit identity mapping overrides token policies. Group mappings
        // are additive and must not discard claim-derived Deny policies.
        let ignorable_policy_names: Vec<String> = if has_identity_mapping {
            Vec::new()
        } else {
            authorization
                .group_claim_policies()
                .iter()
                .filter(|name| !mapped_policy_names.contains(name))
                .cloned()
                .collect()
        };
        let mut selected_policy_names = mapped_policy_names;
        if !has_identity_mapping {
            for name in authorization.policies() {
                if !selected_policy_names.contains(name) {
                    selected_policy_names.push(name.clone());
                }
            }
        }

        // A name may be skipped only after storage confirms the policy is absent. A failed lookup
        // must not be mistaken for absence, or an unreadable Deny policy would be dropped from the
        // signed session and could not be restored at request time.
        let mut missing_policy_names = Vec::new();
        for policy_name in &selected_policy_names {
            let exists = iam_store.policy_exists(policy_name).await.map_err(|err| {
                warn!(
                    event = EVENT_ADMIN_OIDC_POLICY,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_OIDC,
                    provider_id = %authorization.provider_id(),
                    parent_user = %parent_user,
                    policy = %policy_name,
                    error = %err,
                    "OIDC STS policy lookup failed"
                );
                FederatedSessionBindingError::Internal("failed to resolve OIDC policy mapping".to_string())
            })?;
            if !exists {
                missing_policy_names.push(policy_name.clone());
            }
        }
        let existing_safe_policy_names: Vec<&str> = selected_policy_names
            .iter()
            .filter(|policy_name| is_safe_claim_policy_name(policy_name) && !missing_policy_names.contains(policy_name))
            .map(String::as_str)
            .collect();
        let resolved_policy_mapping = iam_store.current_policies(&existing_safe_policy_names.join(",")).await;
        let resolved_policy_names = MappedPolicy::new(&resolved_policy_mapping).to_slice();
        let selection = select_oidc_policies(
            &selected_policy_names,
            &ignorable_policy_names,
            &resolved_policy_names,
            &missing_policy_names,
        )
        .map_err(|rejection| match rejection {
            OidcPolicyRejection::Unsupported(policy_names) => {
                warn!(
                    event = EVENT_ADMIN_OIDC_POLICY,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_OIDC,
                    provider_id = %authorization.provider_id(),
                    parent_user = %parent_user,
                    unsupported_policies = ?policy_names,
                    "OIDC STS rejected existing policies whose names are not allowed in session claims"
                );
                FederatedSessionBindingError::InvalidRequest(OIDC_POLICY_UNSUPPORTED_MESSAGE.to_string())
            }
            OidcPolicyRejection::Unresolved(policy_names) => {
                debug!(
                    event = EVENT_ADMIN_OIDC_POLICY,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_OIDC,
                    provider_id = %authorization.provider_id(),
                    parent_user = %parent_user,
                    unresolved_policies = ?policy_names,
                    "OIDC STS rejected required policies without a current policy"
                );
                FederatedSessionBindingError::InvalidRequest(OIDC_POLICY_UNRESOLVED_MESSAGE.to_string())
            }
            OidcPolicyRejection::Empty => {
                FederatedSessionBindingError::InvalidRequest(OIDC_POLICY_UNRESOLVED_MESSAGE.to_string())
            }
        })?;
        if !selection.ignored.is_empty() {
            debug!(
                event = EVENT_ADMIN_OIDC_POLICY,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_OIDC,
                provider_id = %authorization.provider_id(),
                parent_user = %parent_user,
                ignored_group_policies = ?selection.ignored,
                "OIDC STS ignoring group claim values without a matching policy"
            );
        }
        let selected_policy_names = selection.usable;

        let secret = current_token_signing_key();
        let credentials = issue_credentials(transaction, &selected_policy_names, has_identity_mapping, secret.as_deref())?;
        if tracing::enabled!(tracing::Level::DEBUG) {
            log_oidc_policy_diagnostics(
                &iam_store,
                authorization.provider_id(),
                &credentials.parent_user,
                &selected_policy_names,
                authorization.mapped_iam_groups(),
            )
            .await;
        }

        let updated_at = match &transaction.console {
            Some(console) => iam_store.set_console_session(&credentials, authorization, console).await,
            None => iam_store.set_temp_user(&credentials.access_key, &credentials, None).await,
        }
        .map_err(|_| FederatedSessionBindingError::Internal("failed to store temp user".to_string()))?;

        if let Err(err) = site_replication_iam_change_hook(site_replication_item(&credentials, updated_at)).await {
            warn!("site replication OIDC STS hook failed, err: {err}");
        }

        Ok(credentials)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::runtime_sources::{AppContext, current_object_store_handle, publish_test_app_context};
    use hmac::{Hmac, KeyInit, Mac};
    use rustfs_iam::federation::{FederatedAuthorizationFixture, FederatedProfile};
    use rustfs_iam::store::{
        Store, UserType,
        object::{IAM_CONFIG_POLICIES_PREFIX, IAM_CONFIG_PREFIX},
    };
    use rustfs_kms::KmsServiceManager;
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::{
        Args, Policy,
        action::{Action, S3Action},
    };
    use serial_test::serial;
    use sha2::Sha512;
    use std::sync::Arc;

    fn authorization_fixture() -> FederatedAuthorizationFixture {
        FederatedAuthorizationFixture {
            provider_id: "default".to_string(),
            sub: "subject".to_string(),
            email: "user@example.com".to_string(),
            username: "user".to_string(),
            source_groups: vec!["source-group".to_string()],
            attributes: HashMap::from([
                ("iss".to_string(), serde_json::json!("https://idp.example.test")),
                ("raw_poison".to_string(), serde_json::json!("must-not-leak")),
            ]),
            profile: FederatedProfile::default(),
            policies: vec!["readwrite".to_string()],
            group_claim_policies: Vec::new(),
            mapped_iam_groups: vec!["devs".to_string()],
            roles_claim_key: Some("roles".to_string()),
            roles: vec!["admin".to_string(), "reader".to_string()],
        }
    }

    fn transaction_from_fixture(authorization: FederatedAuthorizationFixture) -> FederatedSessionTransaction {
        FederatedSessionTransaction {
            console: None,
            authorization: authorization.into_authorization(),
            duration_seconds: 3600,
            session_policy: None,
        }
    }

    fn transaction() -> FederatedSessionTransaction {
        transaction_from_fixture(authorization_fixture())
    }

    async fn ready_test_iam() -> Arc<IamSys<ObjectStore>> {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        if current_ready_iam_handle().is_err() {
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .prefix("federated_identity")
                .disk_count(1)
                .init_bucket_metadata(false)
                .build()
                .await;
            ObjectStore::new(Arc::clone(&env.ecstore))
                .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
                .await
                .expect("build test IAM");
            publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
                env.ecstore,
                iam,
                Arc::new(KmsServiceManager::new()),
            )));
        }
        current_ready_iam_handle().expect("test IAM should be ready")
    }

    // Keep this fixture independent of the production JWT encoder so writer and reader changes cannot drift together.
    fn markerless_legacy_session_token(signing_key: &str) -> String {
        const HEADER: &str = r#"{"alg":"HS512","typ":"JWT"}"#;
        const PAYLOAD: &str = r#"{"iss":"rustfs-oidc","oidc_provider":"default","sub":"legacy-subject","parent":"legacy-markerless-oidc-parent","policy":"readonly","exp":4102444800}"#;
        let header = base64_simd::URL_SAFE_NO_PAD.encode_to_string(HEADER.as_bytes());
        let payload = base64_simd::URL_SAFE_NO_PAD.encode_to_string(PAYLOAD.as_bytes());
        let signing_input = format!("{header}.{payload}");
        let mut mac =
            <Hmac<Sha512> as KeyInit>::new_from_slice(signing_key.as_bytes()).expect("HMAC-SHA512 accepts the test signing key");
        mac.update(signing_input.as_bytes());
        let signature = base64_simd::URL_SAFE_NO_PAD.encode_to_string(mac.finalize().into_bytes().as_slice());
        format!("{signing_input}.{signature}")
    }

    #[test]
    fn token_claims_preserve_existing_oidc_shape() {
        let transaction = transaction();

        let claims = build_oidc_token_claims(&transaction);
        assert_eq!(
            claims,
            HashMap::from([
                ("sub".to_string(), serde_json::json!("subject")),
                ("iss".to_string(), serde_json::json!("rustfs-oidc")),
                (OIDC_ISSUER_CLAIM.to_string(), serde_json::json!("https://idp.example.test")),
                ("oidc_provider".to_string(), serde_json::json!("default")),
                ("email".to_string(), serde_json::json!("user@example.com")),
                ("preferred_username".to_string(), serde_json::json!("user")),
                ("groups".to_string(), serde_json::json!(["devs"])),
                ("roles".to_string(), serde_json::json!(["admin", "reader"])),
            ])
        );
    }

    #[test]
    fn token_claims_store_display_profile_as_nested_object() {
        let mut authorization = authorization_fixture();
        authorization.profile = FederatedProfile::from_claim_value(&serde_json::json!({
            "username": "jane",
            "name": "Jane Doe",
            "picture": "https://idp.example.test/jane.png",
        }));
        let transaction = transaction_from_fixture(authorization);

        let claims = build_oidc_token_claims(&transaction);

        assert_eq!(
            claims.get(OIDC_PROFILE_CLAIM),
            Some(&serde_json::json!({
                "username": "jane",
                "name": "Jane Doe",
                "picture": "https://idp.example.test/jane.png",
            }))
        );
        // The ID token claims that policies read stay exactly as before.
        assert_eq!(claims.get("preferred_username"), Some(&serde_json::json!("user")));
        assert_eq!(claims.get("email"), Some(&serde_json::json!("user@example.com")));
        assert!(!claims.contains_key("name"));
        assert!(!claims.contains_key("picture"));
    }

    #[test]
    fn token_claims_omit_empty_optional_oidc_fields() {
        let mut authorization = authorization_fixture();
        authorization.email.clear();
        authorization.username.clear();
        authorization.mapped_iam_groups.clear();
        authorization.roles.clear();
        let transaction = transaction_from_fixture(authorization);

        assert_eq!(
            build_oidc_token_claims(&transaction),
            HashMap::from([
                ("sub".to_string(), serde_json::json!("subject")),
                ("iss".to_string(), serde_json::json!("rustfs-oidc")),
                (OIDC_ISSUER_CLAIM.to_string(), serde_json::json!("https://idp.example.test")),
                ("oidc_provider".to_string(), serde_json::json!("default")),
            ])
        );
    }

    #[test]
    #[serial]
    fn console_session_duration_bounds_signed_credential_expiration() {
        let secret = "console-session-expiration-test-secret";
        for (configured, expected_seconds) in [(None, 3600), (Some("7200"), 7200), (Some("604801"), 604_800)] {
            temp_env::with_var(rustfs_config::ENV_CONSOLE_OIDC_SESSION_DURATION, configured, || {
                let mut transaction = transaction();
                transaction.duration_seconds = rustfs_iam::oidc::console_session_duration_secs();
                let before = OffsetDateTime::now_utc().unix_timestamp();
                let credentials = issue_credentials(&transaction, &["readonly".to_string()], false, Some(secret))
                    .expect("configured Console session should issue credentials");
                let after = OffsetDateTime::now_utc().unix_timestamp();
                let claims = rustfs_iam::sys::get_claims_from_token_with_secret(&credentials.session_token, secret)
                    .expect("Console credential signature should verify");
                let expiration = claims["exp"].as_i64().expect("signed expiration should be an integer");
                assert!(
                    (before + expected_seconds..=after + expected_seconds).contains(&expiration),
                    "signed expiration must reflect the bounded Console session for {configured:?}"
                );
                assert_eq!(
                    credentials
                        .expiration
                        .expect("Console credential must expire")
                        .unix_timestamp(),
                    expiration
                );
            });
        }
    }

    #[test]
    fn issued_credentials_and_replication_item_use_minio_parent_shape() {
        let transaction = transaction();
        let expected_parent = transaction
            .authorization
            .oidc_virtual_parent()
            .expect("test authorization should have a virtual parent");
        let secret = "federated-session-test-signing-secret";
        let selected_policy_names = vec!["readonly".to_string()];

        let credentials = issue_credentials(&transaction, &selected_policy_names, false, Some(secret))
            .expect("credential issuance should succeed");
        assert_eq!(credentials.parent_user, expected_parent);
        assert_eq!(credentials.groups, Some(vec!["devs".to_string()]));
        assert_eq!(credentials.status, "on");
        assert!(!credentials.access_key.is_empty());
        assert!(!credentials.secret_key.is_empty());
        assert!(!credentials.session_token.is_empty());
        assert!(credentials.claims.is_none());
        assert!(credentials.name.is_none());
        assert!(credentials.description.is_none());

        let mut claims = rustfs_iam::sys::get_claims_from_token_with_secret(&credentials.session_token, secret)
            .expect("issued session token should verify");
        let expires_at = claims
            .remove("exp")
            .and_then(|value| value.as_i64())
            .expect("issued token should contain an integer expiration");
        assert_eq!(
            credentials
                .expiration
                .expect("issued credentials should contain an expiration")
                .unix_timestamp(),
            expires_at
        );
        assert_eq!(
            claims,
            HashMap::from([
                ("sub".to_string(), serde_json::json!("subject")),
                ("iss".to_string(), serde_json::json!("rustfs-oidc")),
                (OIDC_ISSUER_CLAIM.to_string(), serde_json::json!("https://idp.example.test")),
                ("oidc_provider".to_string(), serde_json::json!("default")),
                ("email".to_string(), serde_json::json!("user@example.com")),
                ("preferred_username".to_string(), serde_json::json!("user")),
                ("groups".to_string(), serde_json::json!(["devs"])),
                ("roles".to_string(), serde_json::json!(["admin", "reader"])),
                ("parent".to_string(), serde_json::json!(expected_parent)),
                (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), serde_json::json!(expected_parent)),
                (OIDC_EXPLICIT_POLICIES_CLAIM.to_string(), serde_json::json!([])),
                ("policy".to_string(), serde_json::json!("readonly")),
            ])
        );

        let updated_at = OffsetDateTime::UNIX_EPOCH;
        let mut item = site_replication_item(&credentials, updated_at);
        let replicated = item
            .sts_credential
            .as_mut()
            .expect("replication item should contain STS credentials");
        assert_eq!(replicated.access_key, credentials.access_key);
        assert!(crate::auth::constant_time_eq(&replicated.secret_key, &credentials.secret_key));
        assert!(crate::auth::constant_time_eq(&replicated.session_token, &credentials.session_token));
        assert!(MappedPolicy::new(&replicated.parent_policy_mapping).to_slice().is_empty());
        replicated.access_key = "<access-key>".to_string();
        replicated.secret_key = "<secret-key>".to_string();
        replicated.session_token = "<session-token>".to_string();
        assert_eq!(
            serde_json::to_value(item).expect("replication item should serialize"),
            serde_json::json!({
                "type": "sts-account",
                "name": "",
                "stsCredential": {
                    "accessKey": "<access-key>",
                    "secretKey": "<secret-key>",
                    "sessionToken": "<session-token>",
                    "parentUser": expected_parent,
                    "parentPolicyMapping": OIDC_STS_REQUIRES_VIRTUAL_PARENT_RECEIVER_POLICY,
                    "apiVersion": SITE_REPL_API_VERSION,
                },
                "updatedAt": "1970-01-01T00:00:00Z",
                "apiVersion": SITE_REPL_API_VERSION,
            })
        );
    }

    #[tokio::test]
    #[serial]
    async fn binding_group_policies_preserve_claim_denies() {
        let iam = ready_test_iam().await;
        let deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::payroll/*"
        }]}"#,
        )
        .expect("parse payroll Deny");
        iam.set_policy("claim-deny-payroll", deny).await.expect("store claim Deny");
        iam.add_users_to_group("claim-policy-group", Vec::new())
            .await
            .expect("create mapped group");
        iam.policy_db_set("claim-policy-group", UserType::Reg, true, "readwrite,writeonly")
            .await
            .expect("attach group Allow");
        let authorization = || {
            let mut fixture = authorization_fixture();
            fixture.sub = "claim-deny-subject".to_string();
            fixture.policies = vec!["readwrite".to_string(), "claim-deny-payroll".to_string()];
            fixture.mapped_iam_groups = vec!["claim-policy-group".to_string()];
            fixture
        };
        let credentials = DefaultFederatedSessionBinding
            .bind(&transaction_from_fixture(authorization()))
            .await
            .expect("bind group plus claim policies");
        let claims = get_claims_for_test(&credentials);
        let selected = MappedPolicy::new(claims.get("policy").and_then(Value::as_str).expect("policy claim")).to_slice();
        assert!(selected.contains(&"claim-deny-payroll".to_string()));
        assert!(selected.contains(&"writeonly".to_string()));
        let explicit = claims[OIDC_EXPLICIT_POLICIES_CLAIM]
            .as_array()
            .expect("signed explicit policy names");
        assert!(
            explicit.contains(&Value::from("readwrite")),
            "overlapping grants retain explicit provenance"
        );
        assert!(explicit.contains(&Value::from("claim-deny-payroll")));
        assert!(!explicit.contains(&Value::from("writeonly")), "group-only names remain revocable");
        let conditions = HashMap::new();
        let args = Args {
            account: &credentials.access_key,
            groups: &credentials.groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "payroll",
            object: "salary.csv",
            conditions: &conditions,
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        assert!(!iam.is_allowed(&args).await, "group Allow must not discard claim Deny");
        let mut authorization = authorization();
        authorization.policies.push("missing-required-policy".to_string());
        assert!(
            DefaultFederatedSessionBinding
                .bind(&transaction_from_fixture(authorization))
                .await
                .is_err(),
            "group mappings must not hide unresolved required claim policies"
        );
    }

    fn get_claims_for_test(credentials: &rustfs_credentials::Credentials) -> HashMap<String, Value> {
        let signing_key = current_token_signing_key().expect("test signing key");
        rustfs_iam::sys::get_claims_from_token_with_secret(&credentials.session_token, &signing_key)
            .expect("verify issued session token")
    }

    #[tokio::test]
    #[serial]
    async fn group_conditions_follow_live_parent_membership_for_all_credentials() {
        let iam = ready_test_iam().await;
        let user = "live-group-condition-user";
        let group = "live-restricted-group";
        iam.create_user(
            user,
            &AddOrUpdateUserReq {
                secret_key: "live-group-user-secret".to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create group condition user");
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"},
            {"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*",
             "Condition":{"StringEquals":{"aws:groups":"live-restricted-group"}}}
        ]}"#,
        )
        .expect("parse group condition policy");
        for member in [true, false, true] {
            if member {
                iam.add_users_to_group(group, vec![user.to_string()])
                    .await
                    .expect("add membership");
            } else {
                iam.remove_users_from_group(group, vec![user.to_string()])
                    .await
                    .expect("remove membership");
            }
            for kind in ["regular", "sts", "service"] {
                let mut credentials = rustfs_credentials::Credentials {
                    access_key: if kind == "regular" {
                        user
                    } else {
                        "derived-group-condition-key"
                    }
                    .to_string(),
                    secret_key: "valid-derived-secret".to_string(),
                    status: "on".to_string(),
                    groups: Some(vec!["credential-group".to_string()]),
                    ..Default::default()
                };
                if kind != "regular" {
                    credentials.parent_user = user.to_string();
                    credentials.session_token = "signed-token".to_string();
                }
                credentials.claims = Some(HashMap::from([("groups".to_string(), serde_json::json!(["token-group"]))]));
                if kind == "service" {
                    credentials
                        .claims
                        .as_mut()
                        .expect("claims")
                        .insert("sa-policy".to_string(), serde_json::json!("inherited-policy"));
                }
                let conditions = crate::auth::get_condition_values(&http::HeaderMap::new(), &credentials, None, None, None);
                let groups = conditions.get("groups").expect("credential and token groups");
                assert!(groups.contains(&"token-group".to_string()));
                assert!(groups.contains(&"credential-group".to_string()));
                assert_eq!(groups.contains(&group.to_string()), member, "{kind}");
                let claims = HashMap::new();
                assert_eq!(
                    policy
                        .is_allowed(&Args {
                            account: &credentials.access_key,
                            groups: &credentials.groups,
                            action: Action::S3Action(S3Action::GetObjectAction),
                            bucket: "bucket",
                            object: "object",
                            conditions: &conditions,
                            claims: &claims,
                            is_owner: false,
                            deny_only: false,
                        })
                        .await,
                    !member,
                    "{kind}"
                );
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn binding_uses_sts_policy_when_regular_mapping_collides() {
        let iam = ready_test_iam().await;
        let mut authorization = authorization_fixture();
        authorization.sub = "binding-sts-policy-subject".to_string();
        authorization.policies = vec!["readwrite".to_string()];
        let transaction = transaction_from_fixture(authorization);
        let parent = transaction
            .authorization
            .oidc_virtual_parent()
            .expect("test authorization should have a virtual parent");

        // Virtual parent IDs cannot be registered as users, but a legacy mapping can still exist.
        iam.policy_db_set(&parent, UserType::Reg, false, "readonly")
            .await
            .expect("store colliding regular policy mapping");
        iam.policy_db_set(&parent, UserType::Sts, false, "writeonly")
            .await
            .expect("store STS policy mapping");

        let credentials = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect("production binding should issue credentials");
        let signing_key = current_token_signing_key().expect("test signing key should be initialized");
        let claims = rustfs_iam::sys::get_claims_from_token_with_secret(&credentials.session_token, &signing_key)
            .expect("issued session token should verify");

        assert_eq!(claims.get("policy"), Some(&serde_json::json!("writeonly")));

        let groups = credentials.groups.clone();
        let conditions = HashMap::new();
        for (action, allowed) in [(S3Action::PutObjectAction, true), (S3Action::GetObjectAction, false)] {
            let args = Args {
                account: &credentials.access_key,
                groups: &groups,
                action: Action::S3Action(action),
                bucket: "federated-binding-bucket",
                conditions: &conditions,
                is_owner: false,
                object: "object.txt",
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(
                iam.is_allowed(&args).await,
                allowed,
                "the credential persisted by the production binding must use the selected STS policy"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn markerless_legacy_oidc_session_crosses_auth_and_iam_deletion_boundaries() {
        let iam = ready_test_iam().await;
        let signing_key = current_token_signing_key().expect("test signing key should be initialized");
        let legacy_parent = "legacy-markerless-oidc-parent";
        let legacy_claims = HashMap::from([
            ("iss".to_string(), serde_json::json!("rustfs-oidc")),
            ("oidc_provider".to_string(), serde_json::json!("default")),
            ("sub".to_string(), serde_json::json!("legacy-subject")),
            ("parent".to_string(), serde_json::json!(legacy_parent)),
            ("policy".to_string(), serde_json::json!("readonly")),
            ("exp".to_string(), serde_json::json!(4_102_444_800_i64)),
        ]);
        let legacy = rustfs_credentials::Credentials {
            access_key: "LEGACYMARKERLESS0001".to_string(),
            secret_key: "legacy-markerless-secret-0001".to_string(),
            session_token: markerless_legacy_session_token(&signing_key),
            parent_user: legacy_parent.to_string(),
            status: "on".to_string(),
            expiration: Some(OffsetDateTime::from_unix_timestamp(4_102_444_800).expect("legacy expiration should be valid")),
            ..Default::default()
        };
        iam.set_temp_user(&legacy.access_key, &legacy, None)
            .await
            .expect("markerless legacy session should be stored");

        let (authenticated, owner) = crate::auth::check_key_valid(&legacy.session_token, &legacy.access_key)
            .await
            .expect("markerless legacy session should pass the request authentication boundary");
        assert_eq!(authenticated.claims, Some(legacy_claims));
        assert!(!owner);
        let listed = iam
            .list_sts_accounts(legacy_parent)
            .await
            .expect("markerless legacy session should be listable");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].access_key, legacy.access_key);

        iam.delete_temp_account(&legacy.access_key, false)
            .await
            .expect("markerless legacy session should be deleted through IAM");
        assert!(
            iam.list_sts_accounts(legacy_parent)
                .await
                .expect("legacy session list after deletion")
                .is_empty()
        );
        assert!(
            crate::auth::check_key_valid(&legacy.session_token, &legacy.access_key)
                .await
                .is_err()
        );
    }

    #[test]
    fn invalid_session_policy_precedes_missing_signing_key() {
        let mut transaction = transaction();
        transaction.session_policy = Some("not-json".to_string());

        let error = issue_credentials(&transaction, transaction.authorization.policies(), false, None)
            .expect_err("invalid policy should fail first");
        assert!(matches!(error, FederatedSessionBindingError::InvalidRequest(_)));
    }

    #[test]
    fn parent_user_reserved_only_on_root_collision() {
        // Collides with the configured root access key -> reserved.
        assert!(parent_user_is_reserved("rustfsadmin", Some("rustfsadmin")));
        // A distinct federated identity is never reserved.
        assert!(!parent_user_is_reserved("user", Some("rustfsadmin")));
        // Access keys are case-sensitive; a case-different value does not collide.
        assert!(!parent_user_is_reserved("RustFsAdmin", Some("rustfsadmin")));
        // Without a resolved root access key there is nothing to collide with.
        assert!(!parent_user_is_reserved("rustfsadmin", None));
    }

    #[test]
    fn issue_credentials_rejects_root_collision_before_generation() {
        // Reuse the collision decision the issuance path applies: a federated identity whose
        // derived parent_user equals the root access key must be denied at issuance.
        let transaction = transaction();
        let parent_user = transaction
            .authorization
            .oidc_virtual_parent()
            .expect("fixture must contain issuer and subject");
        assert!(parent_user_is_reserved(&parent_user, Some(&parent_user)));
        assert!(!parent_user_is_reserved(&parent_user, Some("root")));
    }

    #[test]
    fn missing_oidc_issuer_fails_closed_before_credential_issuance() {
        let mut authorization = authorization_fixture();
        authorization.attributes.clear();
        let transaction = transaction_from_fixture(authorization);

        let error = issue_credentials(&transaction, transaction.authorization.policies(), false, Some("signing-secret"))
            .expect_err("credential issuance should reject a missing issuer");
        assert!(matches!(error, FederatedSessionBindingError::InvalidRequest(_)));
    }

    fn names(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    fn selection(usable: &[&str], ignored: &[&str]) -> Result<OidcPolicySelection, OidcPolicyRejection> {
        Ok(OidcPolicySelection {
            usable: names(usable),
            ignored: names(ignored),
        })
    }

    #[test]
    fn oidc_policy_selection_requires_non_group_names_to_resolve() {
        assert_eq!(
            select_oidc_policies(&names(&["readonly"]), &[], &names(&["readonly"]), &[]),
            selection(&["readonly"], &[])
        );
        // Role policies, IAM mappings, and dedicated policy claims are not ignorable.
        assert_eq!(
            select_oidc_policies(&names(&["readonly", "missing"]), &[], &names(&["readonly"]), &names(&["missing"])),
            Err(OidcPolicyRejection::Unresolved(names(&["missing"])))
        );
        assert_eq!(select_oidc_policies(&[], &[], &[], &[]), Err(OidcPolicyRejection::Empty));
    }

    #[test]
    fn oidc_policy_selection_ignores_confirmed_missing_group_claim_values() {
        let groups = names(&["EXAMPLE\\Domain Users", "readonly", "unmapped-group"]);
        let missing = names(&["EXAMPLE\\Domain Users", "unmapped-group"]);
        assert_eq!(
            select_oidc_policies(&groups, &groups, &names(&["readonly"]), &missing),
            selection(&["readonly"], &["EXAMPLE\\Domain Users", "unmapped-group"])
        );
        assert_eq!(
            select_oidc_policies(&names(&["unmapped-group"]), &names(&["unmapped-group"]), &[], &names(&["unmapped-group"])),
            Err(OidcPolicyRejection::Empty)
        );
    }

    #[test]
    fn oidc_policy_selection_keeps_existing_group_policies_that_failed_to_resolve() {
        // A group policy that exists but did not resolve (e.g. its load failed) must not be
        // skipped: it could be an explicit Deny.
        let groups = names(&["readwrite", "team-deny"]);
        assert_eq!(
            select_oidc_policies(&groups, &groups, &names(&["readwrite"]), &[]),
            Err(OidcPolicyRejection::Unresolved(names(&["team-deny"])))
        );
    }

    #[test]
    fn oidc_policy_selection_rejects_existing_policies_with_unsupported_names() {
        // Dropping an existing Deny policy would broaden access, even when it came from a group.
        let groups = names(&["readwrite", "team+deny"]);
        assert_eq!(
            select_oidc_policies(&groups, &groups, &names(&["readwrite"]), &[]),
            Err(OidcPolicyRejection::Unsupported(names(&["team+deny"])))
        );
    }

    #[test]
    fn oidc_policy_selection_never_splits_names_containing_commas() {
        // A crafted group must not smuggle in another policy through the comma-joined mapping.
        let groups = names(&["team,consoleAdmin"]);
        assert_eq!(
            select_oidc_policies(&groups, &groups, &names(&["consoleAdmin"]), &groups),
            Err(OidcPolicyRejection::Empty)
        );
        assert_eq!(
            select_oidc_policies(&groups, &[], &names(&["consoleAdmin"]), &groups),
            Err(OidcPolicyRejection::Unresolved(groups))
        );
    }

    fn group_claim_transaction(subject: &str, groups: &[&str]) -> FederatedSessionTransaction {
        let mut authorization = authorization_fixture();
        authorization.sub = subject.to_string();
        authorization.mapped_iam_groups = names(groups);
        authorization.policies = names(groups);
        authorization.group_claim_policies = names(groups);
        transaction_from_fixture(authorization)
    }

    fn assert_binding_rejected(error: FederatedSessionBindingError, expected_message: &str) {
        match error {
            FederatedSessionBindingError::InvalidRequest(message) => assert_eq!(message, expected_message),
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
    }

    #[tokio::test]
    #[serial]
    async fn binding_ignores_unmapped_directory_groups() {
        let iam = ready_test_iam().await;
        let transaction = group_claim_transaction(
            "binding-unmapped-groups-subject",
            &["EXAMPLE\\Domain Users", "readonly", "unmapped-group"],
        );

        let credentials = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect("login should succeed when at least one group maps to a policy");
        let signing_key = current_token_signing_key().expect("test signing key should be initialized");
        let claims = rustfs_iam::sys::get_claims_from_token_with_secret(&credentials.session_token, &signing_key)
            .expect("issued session token should verify");

        assert_eq!(claims.get("policy"), Some(&serde_json::json!("readonly")));
        assert_eq!(credentials.groups.as_deref(), Some(transaction.authorization.mapped_iam_groups()));

        let groups = credentials.groups.clone();
        let conditions = HashMap::new();
        for (action, allowed) in [(S3Action::GetObjectAction, true), (S3Action::PutObjectAction, false)] {
            let args = Args {
                account: &credentials.access_key,
                groups: &groups,
                action: Action::S3Action(action),
                bucket: "federated-binding-bucket",
                conditions: &conditions,
                is_owner: false,
                object: "object.txt",
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(
                iam.is_allowed(&args).await,
                allowed,
                "the issued credential must carry only the resolved group policy"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn binding_rejects_login_when_no_group_maps_to_a_policy() {
        ready_test_iam().await;
        let transaction =
            group_claim_transaction("binding-no-mapped-groups-subject", &["EXAMPLE\\Domain Users", "unmapped-group"]);

        let error = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect_err("login must fail when no group maps to a policy");
        assert_binding_rejected(error, OIDC_POLICY_UNRESOLVED_MESSAGE);
    }

    #[tokio::test]
    #[serial]
    async fn binding_rejects_group_mapped_to_existing_policy_with_unsupported_name() {
        let iam = ready_test_iam().await;
        let deny_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("deny policy should parse");
        iam.set_policy("team+deny", deny_policy)
            .await
            .expect("store policy with a claim-unsafe name");
        let transaction = group_claim_transaction("binding-unsupported-policy-subject", &["readwrite", "team+deny"]);

        let error = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect_err("an existing policy must not be dropped because its name is unsupported");
        assert_binding_rejected(error, OIDC_POLICY_UNSUPPORTED_MESSAGE);
    }

    #[tokio::test]
    #[serial]
    async fn binding_fails_closed_when_an_uncached_group_policy_cannot_be_loaded() {
        ready_test_iam().await;
        // An existing (possibly Deny) policy that is not in this node's cache and whose stored
        // document cannot be loaded must not be mistaken for an unmapped group and dropped.
        let unreadable_policy = "group-deny-unreadable";
        let object_store = current_object_store_handle().expect("test object store should be published");
        ObjectStore::new(object_store)
            .save_iam_config(
                "not-a-policy-document",
                format!("{}{unreadable_policy}/policy.json", *IAM_CONFIG_POLICIES_PREFIX),
            )
            .await
            .expect("store an unreadable policy document");
        let transaction = group_claim_transaction("binding-unreadable-policy-subject", &["readonly", unreadable_policy]);

        let error = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect_err("a group policy whose lookup fails must reject the login");
        assert!(
            matches!(error, FederatedSessionBindingError::Internal(_)),
            "expected an internal lookup failure, got {error:?}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn binding_keeps_role_policy_strict() {
        ready_test_iam().await;
        let mut authorization = authorization_fixture();
        authorization.sub = "binding-strict-role-policy-subject".to_string();
        authorization.policies = names(&["readonly", "missing-role-policy"]);
        authorization.group_claim_policies = Vec::new();
        let transaction = transaction_from_fixture(authorization);

        let error = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect_err("a configured role policy that does not exist must still reject the login");
        assert_binding_rejected(error, OIDC_POLICY_UNRESOLVED_MESSAGE);
    }

    #[tokio::test]
    #[serial]
    async fn binding_keeps_explicit_iam_mapping_strict() {
        let iam = ready_test_iam().await;
        // Every groups-claim value is ignorable, so only the IAM mapping can cause the rejection.
        let transaction = group_claim_transaction("binding-strict-iam-mapping-subject", &["readonly", "unmapped-group"]);
        let parent = transaction
            .authorization
            .oidc_virtual_parent()
            .expect("test authorization should have a virtual parent");
        let temporary_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("temporary policy should parse");
        iam.set_policy("mapped-then-deleted", temporary_policy)
            .await
            .expect("store temporary policy");
        iam.policy_db_set(&parent, UserType::Sts, false, "readonly,mapped-then-deleted")
            .await
            .expect("store STS policy mapping");
        iam.delete_policy("mapped-then-deleted", true)
            .await
            .expect("delete mapped policy");

        let error = DefaultFederatedSessionBinding
            .bind(&transaction)
            .await
            .expect_err("an explicit IAM mapping to a missing policy must still reject the login");
        assert_binding_rejected(error, OIDC_POLICY_UNRESOLVED_MESSAGE);
    }
}
