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

//! Resolves the long-term identity behind an authenticated admin request.
//!
//! Self-service endpoints (`/v3/account/*`, `/v3/mfa/*`) act on "whoever is
//! calling" rather than on a target named in the request, so they all need the
//! same answer to two questions: which durable identity owns this credential,
//! and may that credential mutate the identity's own authentication material?
//!
//! Both answers are subtle. The Console operates entirely with STS session
//! credentials, so "the caller" is almost never the access key that signed the
//! request. Service accounts and OIDC sessions also present as derived
//! credentials but must *not* be allowed to rewrite the parent's secret. This
//! module is the single place those distinctions are made.

use crate::admin::auth::{
    action_credentials_from_envelope, authenticate_envelope_credentials, authenticate_envelope_credentials_with_context,
};
use crate::admin::runtime_sources::current_action_credentials;
use crate::admin::storage_api::s3::{self, S3ErrorCode, S3Result};
use crate::app::RequestEnvelope;
use crate::auth::constant_time_eq;
use rustfs_credentials::Credentials;
use rustfs_iam::federation::{FederatedProfile, OIDC_PROFILE_CLAIM, OIDC_VIRTUAL_PARENT_CLAIM};
use rustfs_iam::sys::{claims_have_policy_boundary, is_rustfs_oidc_claims};
use rustfs_madmin::account::{AccountMutability, CredentialsSource, IdentityType};
use serde_json::Value;

/// Claim written by the Keystone middleware onto its synthesized credentials.
const KEYSTONE_ROLES_CLAIM: &str = "keystone_roles";

/// The durable identity that owns a session credential.
///
/// Prefers the `parent_user` field and falls back to the JWT `parent` claim:
/// some stores persist the parent only inside the session token, so checking
/// just one of the two silently misidentifies the caller. This mirrors the
/// resolution order used by the user-management handlers.
pub(crate) fn session_parent_identity(credentials: &Credentials) -> Option<&str> {
    if !credentials.parent_user.is_empty() {
        return Some(credentials.parent_user.as_str());
    }
    credentials
        .claims
        .as_ref()
        .and_then(|claims| claims.get("parent"))
        .and_then(|value| value.as_str())
}

/// Human-readable OIDC identity metadata for self-service responses.
#[derive(Debug, Default, PartialEq, Eq, serde::Serialize)]
pub(crate) struct OidcProfileFields {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) picture: Option<String>,
}

/// Human-readable OIDC identity metadata for self-service responses. These
/// values never replace the issuer-scoped virtual parent used for authorization.
///
/// The top-level `preferred_username` and `email` claims come from the verified
/// ID token and take precedence. The nested display profile fills what the ID
/// token lacked (typically from the provider's UserInfo endpoint) and carries
/// the full name and avatar URL.
pub(crate) fn oidc_profile_fields(credentials: &Credentials) -> OidcProfileFields {
    let Some(claims) = credentials.claims.as_ref().filter(|claims| is_rustfs_oidc_claims(claims)) else {
        return OidcProfileFields::default();
    };
    let string_claim = |name| {
        claims
            .get(name)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
    };
    let profile = claims
        .get(OIDC_PROFILE_CLAIM)
        .map(FederatedProfile::from_claim_value)
        .unwrap_or_default();

    OidcProfileFields {
        username: string_claim("preferred_username").or_else(|| profile.username().map(ToOwned::to_owned)),
        email: string_claim("email").or_else(|| profile.email().map(ToOwned::to_owned)),
        display_name: profile.name().map(ToOwned::to_owned),
        picture: profile.picture().map(ToOwned::to_owned),
    }
}

/// Why a credential may not change its own authentication material.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CredentialMutationDenial {
    /// Root credentials are pinned by a process-wide `OnceLock` and also feed
    /// the derived internode RPC secret, so they cannot be rotated at runtime.
    RootIsEnvironmentProvisioned,
    /// The identity lives in an external IdP; RustFS holds no secret to change
    /// and no TOTP enrollment of its own would be authoritative.
    FederatedIdentity,
    /// Machine credentials must not be able to take over the human identity
    /// they were minted from.
    ServiceAccount,
    /// A session narrowed by a session policy (`AssumeRole` with a `Policy`
    /// parameter) is a delegated credential just like a service account: it was
    /// minted to hand a third party a subset of the parent's rights, so it must
    /// not be able to change its parent's credentials or second factor.
    RestrictedSession,
    /// A derived credential whose parent could not be determined.
    UnresolvedParent,
    /// A storage delegation has no account-management authority.
    TableStorageSession,
}

impl CredentialMutationDenial {
    pub(crate) const fn message(self) -> &'static str {
        match self {
            Self::RootIsEnvironmentProvisioned => {
                "the root identity is provisioned from the server environment and cannot be changed at runtime"
            }
            Self::FederatedIdentity => "federated identities are managed by their identity provider",
            Self::ServiceAccount => "service account credentials cannot change the credentials of their parent identity",
            Self::RestrictedSession => {
                "sessions restricted by a session policy cannot change the credentials of their parent identity"
            }
            Self::TableStorageSession => "table-scoped storage credentials cannot manage account credentials",
            Self::UnresolvedParent => "the parent identity of this session could not be resolved",
        }
    }
}

/// An authenticated caller, resolved to the identity it acts as.
#[derive(Debug, Clone)]
pub(crate) struct CallerIdentity {
    /// The durable identity. For STS and service-account credentials this is
    /// the parent, not the ephemeral access key that signed the request.
    pub(crate) access_key: String,
    pub(crate) identity_type: IdentityType,
    /// The access key actually presented, when it differs from `access_key`.
    pub(crate) session_access_key: Option<String>,
    pub(crate) credentials_source: CredentialsSource,
    /// The verified credentials of the presented key.
    pub(crate) credentials: Credentials,
    pub(crate) is_owner: bool,
    /// A service account may also have an externally managed parent.
    pub(crate) federated: bool,
    /// Set when this credential kind may not rotate its own secret.
    pub(crate) mutation_denial: Option<CredentialMutationDenial>,
    /// Set when this credential kind may not manage its own second factor.
    ///
    /// Distinct from [`Self::mutation_denial`], because the two questions have
    /// different answers for the root identity: its secret key is pinned by a
    /// process-wide `OnceLock`, but its *second factor* is an ordinary record
    /// keyed on its access key. Conflating them would leave the default
    /// deployment — a root administrator signing into the console — unable to
    /// protect the one login that matters most.
    pub(crate) mfa_denial: Option<CredentialMutationDenial>,
}

impl CallerIdentity {
    /// Authenticate the request against the process-ambient IAM domain and
    /// resolve who it acts as.
    ///
    /// Use this for ambient-store handlers (such as `account.rs`) so auth,
    /// authz, and IAM mutation share the same server domain. Handlers that
    /// execute against the request's `ServerContextSlot` must call
    /// [`Self::resolve_envelope_with_context`] instead.
    pub(crate) async fn resolve_envelope(envelope: &RequestEnvelope) -> S3Result<Self> {
        let Some(input_cred) = envelope.credentials() else {
            return Err(s3::error(S3ErrorCode::InvalidRequest, "authentication required"));
        };

        let (credentials, is_owner) = authenticate_envelope_credentials(input_cred).await?;
        let root_cred = current_action_credentials();
        Ok(Self::from_credentials_with_root(credentials, is_owner, root_cred.as_ref()))
    }

    /// Authenticate the request against its `ServerContextSlot` (when present)
    /// and resolve who it acts as against that server context's root identity.
    pub(crate) async fn resolve_envelope_with_context(envelope: &RequestEnvelope) -> S3Result<Self> {
        let Some(input_cred) = envelope.credentials() else {
            return Err(s3::error(S3ErrorCode::InvalidRequest, "authentication required"));
        };

        let (credentials, is_owner) = authenticate_envelope_credentials_with_context(input_cred, envelope).await?;
        let root_cred = action_credentials_from_envelope(envelope);
        Ok(Self::from_credentials_with_root(credentials, is_owner, root_cred.as_ref()))
    }

    #[cfg(test)]
    fn from_credentials(credentials: Credentials, is_owner: bool) -> Self {
        let root_cred = current_action_credentials();
        Self::from_credentials_with_root(credentials, is_owner, root_cred.as_ref())
    }

    fn from_credentials_with_root(credentials: Credentials, is_owner: bool, root_cred: Option<&Credentials>) -> Self {
        let presented_access_key = credentials.access_key.clone();
        let is_service_account = credentials.is_service_account();
        let is_temp = credentials.is_temp();
        let federated = is_federated_session(&credentials);
        let restricted_session =
            !credentials.session_token.is_empty() && claims_have_policy_boundary(credentials.claims_or_empty());

        let parent = session_parent_identity(&credentials).map(str::to_owned);

        // A derived credential acts as its parent; a long-term one acts as
        // itself. `is_service_account` is checked first because service-account
        // credentials also carry a session token and would otherwise look
        // temporary.
        let (identity_type, access_key, unresolved_parent) = if is_service_account {
            match parent {
                Some(parent) => (IdentityType::ServiceAccount, parent, false),
                None => (IdentityType::ServiceAccount, presented_access_key.clone(), true),
            }
        } else if is_temp {
            match parent {
                Some(parent) => (IdentityType::Sts, parent, false),
                None => (IdentityType::Sts, presented_access_key.clone(), true),
            }
        } else {
            (IdentityType::Iam, presented_access_key.clone(), false)
        };

        let is_root = root_cred.is_some_and(|root| constant_time_eq(&root.access_key, &access_key));

        let identity_type = if is_root && matches!(identity_type, IdentityType::Iam) {
            IdentityType::Root
        } else {
            identity_type
        };

        let credentials_source = if is_root {
            CredentialsSource::Env
        } else {
            CredentialsSource::Iam
        };

        // Order matters: report the most specific reason a caller will act on.
        // "You are a service account" is more actionable than "your parent is
        // root", and an unresolved parent must never fall through to a
        // permissive answer.
        //
        // These denials apply to both capabilities: a machine credential must
        // not take over its parent, a federated identity is owned by its IdP,
        // table storage sessions and policy-restricted STS sessions hold
        // delegated subsets of their parent's rights, and an unresolvable
        // parent fails closed. A plain unrestricted STS session (such as a
        // Console login) passes.
        let shared_denial = if unresolved_parent {
            Some(CredentialMutationDenial::UnresolvedParent)
        } else if is_service_account {
            Some(CredentialMutationDenial::ServiceAccount)
        } else if federated {
            Some(CredentialMutationDenial::FederatedIdentity)
        } else if ["rustfs:table-bucket", "rustfs:table-id", "rustfs:credential-scope-prefix"]
            .iter()
            .any(|claim| credentials.claims_or_empty().contains_key(*claim))
        {
            Some(CredentialMutationDenial::TableStorageSession)
        } else if restricted_session {
            Some(CredentialMutationDenial::RestrictedSession)
        } else {
            None
        };

        // Root additionally cannot rotate its secret — but it can still enroll a
        // second factor, which is the whole point of the feature for a default
        // deployment.
        let mutation_denial = shared_denial.or(if is_root {
            Some(CredentialMutationDenial::RootIsEnvironmentProvisioned)
        } else {
            None
        });
        let mfa_denial = shared_denial;

        let session_access_key = (presented_access_key != access_key).then_some(presented_access_key);

        Self {
            access_key,
            identity_type,
            session_access_key,
            credentials_source,
            credentials,
            is_owner,
            federated,
            mutation_denial,
            mfa_denial,
        }
    }

    /// Which self-service mutations the server will accept for this caller.
    ///
    /// Reported to clients so they can disable a control instead of offering a
    /// request that is guaranteed to fail.
    pub(crate) const fn mutability(&self) -> AccountMutability {
        match self.mutation_denial {
            Some(_) => AccountMutability {
                password: false,
                username: false,
            },
            // Renaming an identity is not a supported mutation for anyone yet:
            // the access key is the primary key for policy mappings, group
            // membership, service-account parents and bucket-policy principals,
            // so a rename is a migration rather than an edit.
            None => AccountMutability {
                password: true,
                username: false,
            },
        }
    }

    /// `Ok(())` when this caller may rotate its own secret.
    pub(crate) fn ensure_credential_mutation_allowed(&self) -> S3Result<()> {
        match self.mutation_denial {
            None => Ok(()),
            Some(denial) => Err(s3::error(S3ErrorCode::InvalidRequest, denial.message())),
        }
    }

    /// `Ok(())` when this caller may manage its own second factor.
    ///
    /// Deliberately more permissive than [`Self::ensure_credential_mutation_allowed`]:
    /// a root identity may enroll even though it cannot change its password.
    pub(crate) fn ensure_mfa_management_allowed(&self) -> S3Result<()> {
        match self.mfa_denial {
            None => Ok(()),
            Some(denial) => Err(s3::error(S3ErrorCode::InvalidRequest, denial.message())),
        }
    }

    pub(crate) fn ensure_active_mfa_parent(&self, parent: Option<&Credentials>) -> S3Result<()> {
        if parent.is_some_and(|p| p.access_key == self.access_key && p.is_valid() && !p.is_temp() && !p.is_service_account()) {
            Ok(())
        } else {
            Err(s3::error(S3ErrorCode::AccessDenied, "an active IAM parent is required"))
        }
    }
}

/// Whether the session was minted by an external identity provider.
///
/// Such sessions have no RustFS-held long-term secret, so a password change has
/// nothing to change and a TOTP enrollment would not be consulted at login —
/// the IdP owns both.
fn is_federated_session(credentials: &Credentials) -> bool {
    let Some(claims) = credentials.claims.as_ref() else {
        return false;
    };

    is_rustfs_oidc_claims(claims) || claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM) || claims.contains_key(KEYSTONE_ROLES_CLAIM)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA;
    use serde_json::Value;
    use std::collections::HashMap;

    #[tokio::test]
    async fn resolve_envelope_rejects_a_missing_identity() {
        let req =
            crate::admin::operation::test_support::TestRequest::new(http::Method::GET, "/rustfs/admin/v3/accountinfo").build();

        let owned = CallerIdentity::resolve_envelope(req.envelope())
            .await
            .expect_err("no credentials");

        assert_eq!(owned.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(owned.message(), Some("authentication required"));
    }

    fn long_term(access_key: &str) -> Credentials {
        Credentials {
            access_key: access_key.to_string(),
            secret_key: "secret-key-value".to_string(),
            ..Default::default()
        }
    }

    fn sts_session(access_key: &str, parent: &str) -> Credentials {
        Credentials {
            access_key: access_key.to_string(),
            secret_key: "session-secret".to_string(),
            session_token: "token".to_string(),
            parent_user: parent.to_string(),
            ..Default::default()
        }
    }

    fn service_account(access_key: &str, parent: &str) -> Credentials {
        let mut claims = HashMap::new();
        claims.insert(IAM_POLICY_CLAIM_NAME_SA.to_string(), Value::String("inherited".to_string()));
        Credentials {
            access_key: access_key.to_string(),
            secret_key: "svc-secret".to_string(),
            session_token: "token".to_string(),
            parent_user: parent.to_string(),
            claims: Some(claims),
            ..Default::default()
        }
    }

    #[test]
    fn sts_mfa_requires_active_regular_parent() {
        let caller = CallerIdentity::from_credentials(sts_session("temporary", "parent"), false);
        let mut parent = long_term("parent");
        assert!(caller.ensure_active_mfa_parent(Some(&parent)).is_ok());
        parent.status = "off".to_owned();
        assert!(caller.ensure_active_mfa_parent(Some(&parent)).is_err());
        assert!(caller.ensure_active_mfa_parent(None).is_err());
    }

    #[test]
    fn long_term_iam_user_acts_as_itself_and_may_change_its_password() {
        let caller = CallerIdentity::from_credentials(long_term("sinan"), false);

        assert_eq!(caller.access_key, "sinan");
        assert_eq!(caller.identity_type, IdentityType::Iam);
        assert!(caller.session_access_key.is_none());
        assert_eq!(caller.credentials_source, CredentialsSource::Iam);
        assert!(caller.mutation_denial.is_none());
        assert!(caller.mutability().password);
        // Rename stays unsupported even for the cases password change allows.
        assert!(!caller.mutability().username);
        assert!(caller.ensure_credential_mutation_allowed().is_ok());
    }

    #[test]
    fn sts_session_acts_as_its_parent() {
        // The Console only ever holds STS credentials, so this is the path that
        // every real "change my password" request takes.
        let caller = CallerIdentity::from_credentials(sts_session("TEMPKEY", "sinan"), false);

        assert_eq!(caller.access_key, "sinan");
        assert_eq!(caller.identity_type, IdentityType::Sts);
        assert_eq!(caller.session_access_key.as_deref(), Some("TEMPKEY"));
        assert!(caller.mutation_denial.is_none());
        assert!(caller.mutability().password);
    }

    #[test]
    fn sts_session_falls_back_to_the_jwt_parent_claim() {
        let mut credentials = sts_session("TEMPKEY", "");
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String("sinan".to_string()));
        credentials.claims = Some(claims);

        let caller = CallerIdentity::from_credentials(credentials, false);

        assert_eq!(caller.access_key, "sinan");
        assert_eq!(caller.identity_type, IdentityType::Sts);
        assert!(caller.mutation_denial.is_none());
    }

    #[test]
    fn a_root_identity_may_enroll_a_second_factor_even_though_its_password_is_fixed() {
        // The case that matters most: the default deployment signs into the
        // console as root, so refusing enrollment here would leave the one login
        // the feature exists to protect unprotected.
        let mut caller = CallerIdentity::from_credentials(long_term("rustfsadmin"), true);
        caller.identity_type = IdentityType::Root;
        caller.credentials_source = CredentialsSource::Env;
        caller.mutation_denial = Some(CredentialMutationDenial::RootIsEnvironmentProvisioned);
        caller.mfa_denial = None;

        assert!(caller.ensure_credential_mutation_allowed().is_err());
        assert!(caller.ensure_mfa_management_allowed().is_ok());
        assert!(!caller.mutability().password);
    }

    #[test]
    fn a_service_account_may_manage_neither() {
        let caller = CallerIdentity::from_credentials(service_account("SVCKEY", "sinan"), false);

        assert!(caller.ensure_credential_mutation_allowed().is_err());
        assert!(caller.ensure_mfa_management_allowed().is_err());
    }

    #[test]
    fn an_ordinary_iam_user_may_manage_both() {
        let caller = CallerIdentity::from_credentials(long_term("sinan"), false);

        assert!(caller.ensure_credential_mutation_allowed().is_ok());
        assert!(caller.ensure_mfa_management_allowed().is_ok());
    }

    #[test]
    fn service_account_may_not_mutate_its_parent() {
        let caller = CallerIdentity::from_credentials(service_account("SVCKEY", "sinan"), false);

        assert_eq!(caller.access_key, "sinan");
        assert_eq!(caller.identity_type, IdentityType::ServiceAccount);
        assert_eq!(caller.mutation_denial, Some(CredentialMutationDenial::ServiceAccount));
        assert!(!caller.mutability().password);
        assert!(caller.ensure_credential_mutation_allowed().is_err());
    }

    #[test]
    fn oidc_session_is_reported_as_federated() {
        let mut credentials = sts_session("TEMPKEY", "oidc-parent");
        let mut claims = HashMap::new();
        claims.insert("iss".to_string(), Value::String("rustfs-oidc".to_string()));
        claims.insert("oidc_provider".to_string(), Value::String("keycloak".to_string()));
        claims.insert("sub".to_string(), Value::String("user-123".to_string()));
        credentials.claims = Some(claims);

        let caller = CallerIdentity::from_credentials(credentials, false);

        assert_eq!(caller.mutation_denial, Some(CredentialMutationDenial::FederatedIdentity));
        assert!(!caller.mutability().password);
    }

    #[test]
    fn oidc_profile_fields_return_normalized_display_claims() {
        let mut credentials = sts_session("TEMPKEY", "oidc-parent");
        credentials.claims = Some(HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("entraid".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("preferred_username".to_string(), Value::String("j.bruijns@pay.nl".to_string())),
            ("email".to_string(), Value::String("fallback@pay.nl".to_string())),
        ]));

        assert_eq!(
            oidc_profile_fields(&credentials),
            OidcProfileFields {
                username: Some("j.bruijns@pay.nl".to_string()),
                email: Some("fallback@pay.nl".to_string()),
                ..Default::default()
            }
        );
    }

    #[test]
    fn oidc_profile_fields_omit_missing_blank_and_non_string_values() {
        let mut credentials = sts_session("TEMPKEY", "oidc-parent");
        credentials.claims = Some(HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("keycloak".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("preferred_username".to_string(), Value::String("   ".to_string())),
            ("email".to_string(), Value::Array(vec![Value::String("user@example.test".to_string())])),
        ]));

        assert_eq!(oidc_profile_fields(&credentials), OidcProfileFields::default());
    }

    #[test]
    fn oidc_profile_fields_ignore_non_oidc_claim_shapes() {
        let mut credentials = sts_session("TEMPKEY", "ordinary-parent");
        credentials.claims = Some(HashMap::from([
            ("preferred_username".to_string(), Value::String("attacker".to_string())),
            ("email".to_string(), Value::String("attacker@example.test".to_string())),
            (
                OIDC_PROFILE_CLAIM.to_string(),
                serde_json::json!({ "username": "attacker", "picture": "https://attacker.example.test/a.png" }),
            ),
        ]));

        assert_eq!(oidc_profile_fields(&credentials), OidcProfileFields::default());
    }

    #[test]
    fn oidc_profile_fields_fill_gaps_from_display_profile_claim() {
        let mut credentials = sts_session("TEMPKEY", "oidc-parent");
        credentials.claims = Some(HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("authelia".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("email".to_string(), Value::String("token@example.test".to_string())),
            (
                OIDC_PROFILE_CLAIM.to_string(),
                serde_json::json!({
                    "username": "jane",
                    "email": "userinfo@example.test",
                    "name": "Jane Doe",
                    "picture": "https://idp.example.test/jane.png",
                }),
            ),
        ]));

        assert_eq!(
            oidc_profile_fields(&credentials),
            OidcProfileFields {
                username: Some("jane".to_string()),
                email: Some("token@example.test".to_string()),
                display_name: Some("Jane Doe".to_string()),
                picture: Some("https://idp.example.test/jane.png".to_string()),
            }
        );
    }

    #[test]
    fn oidc_profile_fields_drop_unsafe_display_profile_values() {
        let mut credentials = sts_session("TEMPKEY", "oidc-parent");
        credentials.claims = Some(HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("authelia".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            (
                OIDC_PROFILE_CLAIM.to_string(),
                serde_json::json!({ "name": "Jane\u{0}Doe", "picture": "javascript:alert(1)" }),
            ),
        ]));

        assert_eq!(oidc_profile_fields(&credentials), OidcProfileFields::default());
    }

    #[test]
    fn keystone_session_is_reported_as_federated() {
        let mut credentials = sts_session("TEMPKEY", "keystone-parent");
        let mut claims = HashMap::new();
        claims.insert(KEYSTONE_ROLES_CLAIM.to_string(), Value::Array(vec![]));
        credentials.claims = Some(claims);

        let caller = CallerIdentity::from_credentials(credentials, false);

        assert_eq!(caller.mutation_denial, Some(CredentialMutationDenial::FederatedIdentity));
    }

    #[test]
    fn table_storage_sessions_cannot_manage_parent_credentials() {
        for claim in ["rustfs:table-bucket", "rustfs:table-id", "rustfs:credential-scope-prefix"] {
            let mut credentials = sts_session("TABLEKEY", "table-owner");
            credentials.claims = Some(HashMap::from([
                (claim.to_string(), Value::String("scope".to_string())),
                (
                    rustfs_iam::sys::SESSION_POLICY_NAME.to_string(),
                    Value::String("eyJWZXJzaW9uIjoiMjAxMi0xMC0xNyJ9".to_string()),
                ),
            ]));
            let caller = CallerIdentity::from_credentials(credentials, false);

            assert_eq!(caller.mutation_denial, Some(CredentialMutationDenial::TableStorageSession));
            assert_eq!(caller.mfa_denial, Some(CredentialMutationDenial::TableStorageSession));
            assert!(!caller.mutability().password);
            assert!(caller.ensure_credential_mutation_allowed().is_err());
            assert!(caller.ensure_mfa_management_allowed().is_err());
        }
    }

    #[test]
    fn session_confined_by_session_policy_may_manage_neither() {
        for (claim_key, claim_val) in [
            (
                rustfs_iam::sys::SESSION_POLICY_NAME,
                "eyJWZXJzaW9uIjoiMjAxMi0xMC0xNyIsIlN0YXRlbWVudCI6W3siRWZmZWN0IjoiQWxsb3ciLCJBY3Rpb24iOlsiczM6R2V0T2JqZWN0Il0sIlJlc291cmNlIjpbImFybjphd3M6czM6OjpwdWJsaWMtZGF0YS8qIl19XX0",
            ),
            (
                rustfs_iam::sys::SESSION_POLICY_NAME_EXTRACTED,
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::public-data/*"]}]}"#,
            ),
        ] {
            let mut credentials = sts_session("TEMPKEY", "sinan");
            credentials.claims = Some(HashMap::from([(claim_key.to_string(), Value::String(claim_val.to_string()))]));

            let caller = CallerIdentity::from_credentials(credentials, false);

            assert_eq!(caller.access_key, "sinan");
            assert_eq!(caller.identity_type, IdentityType::Sts);
            assert_eq!(caller.mfa_denial, Some(CredentialMutationDenial::RestrictedSession));
            assert_eq!(caller.mutation_denial, Some(CredentialMutationDenial::RestrictedSession));
            assert!(!caller.mutability().password);
            assert!(caller.ensure_mfa_management_allowed().is_err());
            assert!(caller.ensure_credential_mutation_allowed().is_err());
        }
    }

    #[test]
    fn plain_sts_session_may_still_manage_both() {
        let caller = CallerIdentity::from_credentials(sts_session("TEMPKEY", "sinan"), false);

        assert!(caller.mfa_denial.is_none());
        assert!(caller.mutation_denial.is_none());
        assert!(caller.ensure_mfa_management_allowed().is_ok());
        assert!(caller.ensure_credential_mutation_allowed().is_ok());
    }

    #[test]
    fn derived_credential_without_a_parent_is_denied_rather_than_allowed() {
        // Fail closed: an unresolvable parent must not be treated as a
        // long-term identity acting on itself.
        let caller = CallerIdentity::from_credentials(sts_session("TEMPKEY", ""), false);

        assert_eq!(caller.mutation_denial, Some(CredentialMutationDenial::UnresolvedParent));
        assert!(!caller.mutability().password);
    }

    #[test]
    fn session_parent_identity_prefers_the_parent_user_field() {
        let mut credentials = sts_session("TEMPKEY", "field-parent");
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String("claim-parent".to_string()));
        credentials.claims = Some(claims);

        assert_eq!(session_parent_identity(&credentials), Some("field-parent"));
    }
}
