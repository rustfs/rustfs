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

//! The gateway's [`CredentialProvider`], answered by RustFS IAM.
//!
//! Responsible for: resolving one access key id to the secret the gateway verifies a signature
//! with, and classifying every other outcome as either a business result
//! ([`CredentialLookup::NotFound`]) or an operational fault ([`ProviderError`], counted and never
//! cached). Repeated lookups of an unknown key are absorbed by IAM itself: see [`credential_guard`].
//! NOT responsible for: authorization of any kind, session-token claim validation, or deciding
//! what the client is answered with. The gateway answers every unusable credential identically.
//!
//! # Secret handling
//!
//! Secrets travel only inside the gateway's [`Credentials`], whose `Debug` redacts them. No type
//! in this module derives or implements `Debug`, and no error produced here carries text: the
//! IAM error is classified and dropped. A secret that fails the crate's effective-length rule
//! (`crate::MIN_SECRET_KEY_LEN` bytes once trailing NULs are removed) is never handed to the
//! gateway, whatever the lookup says about its validity.

use std::sync::Arc;

use rustfs_gateway::{
    BoxFuture, CredentialGuardConfig, CredentialLookup, CredentialLookupContext, CredentialProvider, Credentials, ProviderError,
    SessionBinding, SessionSurface,
};
use rustfs_iam::error::Error as IamError;
use rustfs_iam::store::Store;
use rustfs_iam::sys::IamSys;
use rustfs_policy::auth::{ACCOUNT_OFF, UserIdentity};
use rustfs_s3express::ExpressError;

use crate::keystone::KEYSTONE_PRINCIPAL_PREFIX;
use crate::root::{RootSource, is_usable_secret};

/// The opaque issuer recorded in the [`rustfs_gateway::SessionBinding`] of every RustFS STS
/// credential.
pub const STS_SESSION_ISSUER: &str = "rustfs-sts";
/// The opaque issuer recorded in the [`rustfs_gateway::SessionBinding`] of every RustFS S3 Express
/// One Zone sealed session credential.
pub const S3_EXPRESS_SESSION_ISSUER: &str = "rustfs-s3express";

/// The lookup guard of an authenticator over [`IamCredentials`]: the gateway's deadline without
/// its negative cache.
///
/// That cache sits in front of IAM and keeps answering "unknown" for 30 to 60 seconds after the
/// account has been created. A client that tried its key too early waits that long, and a site
/// that joins site replication refuses its peers, whose health probes use the shared account
/// before the join installs it. [`IamSys::check_request_key`] remembers missing keys behind its
/// loaded accounts instead, where creating the account takes effect at once.
#[must_use]
pub fn credential_guard() -> CredentialGuardConfig {
    CredentialGuardConfig {
        negative_entries: 0,
        ..CredentialGuardConfig::default()
    }
}

/// The narrow slice of IAM that a credential lookup needs.
///
/// Exists so the adapter can be tested against a fake: IAM exports no in-memory backend.
/// Implemented for [`IamSys`] by its `check_request_key`, which loads a user from storage on a cache
/// miss and remembers for a short time that there is none.
pub trait IamKeyLookup: Send + Sync + 'static {
    /// Whether the IAM store has finished loading.
    fn is_ready(&self) -> bool;

    /// Resolves an access key, with [`IamSys::check_request_key`]'s contract: `Ok((None, _))` for an
    /// unknown key, `Ok((Some(identity), valid))` otherwise, where `valid` is false for a
    /// disabled, expired, or malformed credential.
    fn check_key<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<(Option<UserIdentity>, bool), IamError>>;
}

impl<T: Store> IamKeyLookup for IamSys<T> {
    fn is_ready(&self) -> bool {
        IamSys::is_ready(self)
    }

    fn check_key<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<(Option<UserIdentity>, bool), IamError>> {
        Box::pin(IamSys::check_request_key(self, access_key))
    }
}

/// A [`CredentialProvider`] over RustFS IAM and the live root credentials.
///
/// A deployment that also installs the policy source builds both through
/// [`crate::IamAdapters::new`], so the two read the same [`RootSource`]; one that installs no
/// policy source builds this half alone with [`IamCredentials::new`].
pub struct IamCredentials {
    iam: Arc<dyn IamKeyLookup>,
    root: Arc<dyn RootSource>,
}

impl IamCredentials {
    /// The provider over `iam`, with `root` read on every lookup.
    #[must_use]
    pub fn new(iam: Arc<dyn IamKeyLookup>, root: Arc<dyn RootSource>) -> Self {
        Self { iam, root }
    }

    async fn resolve(&self, access_key: &str) -> Result<CredentialLookup, ProviderError> {
        // Deliberate change from the legacy s3s path (`rustfs/src/auth.rs` `get_secret_key`),
        // which answered a `keystone:` key with an empty secret. Keystone authenticates by token,
        // so there is no AWS secret to verify a signature against: the key is unknown here, and
        // that is decided before the root key and before IAM.
        if access_key.starts_with(KEYSTONE_PRINCIPAL_PREFIX) {
            return Ok(CredentialLookup::NotFound);
        }

        // Legacy answers every key with an internal error while the root credentials are not
        // initialized; without them no key can be classified as root or not.
        let Some(root) = self.root.current() else {
            return Err(ProviderError::Unavailable);
        };
        // Byte-exact, as the trait requires: the access key id is signed material.
        if root.access_key() == access_key {
            return Ok(CredentialLookup::Found(root.credentials().clone_credentials()));
        }

        if !self.iam.is_ready() {
            return Err(ProviderError::Unavailable);
        }

        match self.iam.check_key(access_key).await {
            // IAM refuses such a secret through `valid`, but this provider does not rely on every
            // lookup doing so: a short secret is never usable, so it is not a credential at all.
            Ok((Some(identity), _)) if !is_usable_secret(identity.credentials.secret_key.as_bytes()) => {
                Ok(CredentialLookup::NotFound)
            }
            Ok((Some(identity), valid)) => to_gateway_credentials(access_key, &identity, valid).map(CredentialLookup::Found),
            Ok((None, _)) => Ok(CredentialLookup::NotFound),
            Err(error) => classify_iam_error(&error),
        }
    }
}

/// Classifies an IAM failure without keeping any of its text.
fn classify_iam_error(error: &IamError) -> Result<CredentialLookup, ProviderError> {
    match error {
        IamError::NoSuchUser(_)
        | IamError::NoSuchServiceAccount(_)
        | IamError::NoSuchTempAccount(_)
        | IamError::NoSuchAccount(_) => Ok(CredentialLookup::NotFound),
        IamError::IamSysNotInitialized => Err(ProviderError::Unavailable),
        _ => Err(ProviderError::Backend),
    }
}

/// Builds the gateway credential for one IAM identity. No authorization happens here: a
/// disabled or otherwise invalid principal still resolves, marked disabled, and the gateway
/// refuses it identically to an unknown key. An expired STS session is the one exception: its
/// expiry is carried in [`SessionBinding`] without calling `.disable()` so the gateway checks the
/// signature and session token first and answers `400 ExpiredToken` to its holder.
fn to_gateway_credentials(access_key: &str, identity: &UserIdentity, valid: bool) -> Result<Credentials, ProviderError> {
    let cred = &identity.credentials;
    let mut credentials = Credentials::new(access_key, cred.secret_key.as_bytes()).map_err(|_| ProviderError::Backend)?;

    // A service account carries a claims token internally, but its clients never present it, so
    // it authenticates as a long-term credential (as `check_session_token` treats it in legacy).
    let is_sts_session = !cred.session_token.is_empty() && !cred.is_service_account();
    if is_sts_session {
        // A temporary credential without an expiry cannot become a gateway session, which always
        // ends. Refusing it as a fault is the fail-closed answer; a never-ending session is not.
        let expiration = cred.expiration.ok_or(ProviderError::Backend)?;
        let binding = SessionBinding::new(STS_SESSION_ISSUER, expiration.unix_timestamp()).map_err(|_| ProviderError::Backend)?;
        credentials = credentials
            .with_session(&cred.session_token, binding)
            .map_err(|_| ProviderError::Backend)?;
    }

    // Leave STS sessions enabled when expiration is the sole reason `valid` is false so the
    // gateway evaluates `SessionBinding` against `RequestNow` and returns `400 ExpiredToken`.
    // Disabled, structurally invalid, or non-expired invalid STS credentials, as well as expired
    // service accounts and long-term users, remain disabled (`403`).
    let expired_sts_only = is_sts_session
        && cred.status != ACCOUNT_OFF
        && cred.access_key.len() >= 3
        && cred.secret_key.len() >= 8
        && cred.is_expired();
    if (!valid && !expired_sts_only) || cred.status == ACCOUNT_OFF {
        credentials = credentials.disable();
    }
    Ok(credentials)
}

/// A cold node, newly created bucket, recreated bucket (new `bucket_instance_id` causing an AAD
/// `InvalidToken` mismatch on stale state), or expired local lease may need one authoritative
/// refresh. Pre-authentication amplification is bounded by `has_valid_wire_envelope` and by the sync
/// hook, which refreshes a bucket again only after a cooldown and limits the rate over all buckets.
/// Nothing remembers a refused token: [`credential_guard`] turns the gateway's negative cache off, so
/// every request with a forged one is verified again and may ask the hook for a refresh.
async fn verify_with_express_refresh<T>(
    verify: impl Fn() -> Result<T, ExpressError>,
    refresh: impl Future<Output = Result<(), ExpressError>>,
) -> Result<T, ExpressError> {
    match verify() {
        Err(ExpressError::NoSuchBucket(_) | ExpressError::ServiceUnavailable(_) | ExpressError::InvalidToken(_)) => {
            refresh
                .await
                .map_err(|_| ExpressError::ServiceUnavailable("Express state refresh failed".into()))?;
            verify()
        }
        result => result,
    }
}

impl CredentialProvider for IamCredentials {
    fn lookup<'a>(&'a self, access_key_id: &'a str) -> BoxFuture<'a, Result<CredentialLookup, ProviderError>> {
        Box::pin(self.resolve(access_key_id))
    }

    fn lookup_with_context<'a>(
        &'a self,
        ctx: &'a CredentialLookupContext<'a>,
    ) -> BoxFuture<'a, Result<CredentialLookup, ProviderError>> {
        Box::pin(async move {
            if ctx.session_surface == Some(SessionSurface::S3Express) {
                // Never fall back to IAM user lookup for an S3 Express session token!
                let Some(token) = ctx.session_token else {
                    return Ok(CredentialLookup::NotFound);
                };
                let Some(bucket) = ctx.bucket else {
                    return Ok(CredentialLookup::NotFound);
                };
                if !rustfs_s3express::session::SessionManager::has_valid_wire_envelope(token) {
                    return Ok(CredentialLookup::NotFound);
                }
                let verified = verify_with_express_refresh(
                    || {
                        let engine = rustfs_s3express::global_express_engine()
                            .ok_or_else(|| ExpressError::ServiceUnavailable("Express engine not initialized".into()))?;
                        engine.verify_session_for_gateway(token, Some(ctx.access_key_id), bucket, None)
                    },
                    rustfs_s3express::sync_global_express_state(Some(bucket)),
                )
                .await;
                match verified {
                    Ok(payload) => {
                        if !is_usable_secret(payload.temp_secret_access_key.as_bytes()) {
                            return Ok(CredentialLookup::NotFound);
                        }
                        let binding = SessionBinding::new(S3_EXPRESS_SESSION_ISSUER, payload.expires_at_unix)
                            .map_err(|_| ProviderError::Backend)?;
                        let creds = Credentials::new(ctx.access_key_id, payload.temp_secret_access_key.as_bytes())
                            .map_err(|_| ProviderError::Backend)?
                            .with_s3_express_session(token, binding)
                            .map_err(|_| ProviderError::Backend)?;
                        return Ok(CredentialLookup::Found(creds));
                    }
                    Err(ExpressError::ServiceUnavailable(_)) => {
                        return Err(ProviderError::Unavailable);
                    }
                    Err(_) => {
                        return Ok(CredentialLookup::NotFound);
                    }
                }
            }
            self.resolve(ctx.access_key_id).await
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::root::{RootCell, RootCredentials};
    use rustfs_credentials::Credentials as IamCredential;
    use rustfs_gateway::RequestNow;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use time::OffsetDateTime;

    #[tokio::test]
    async fn express_refresh_runs_once_on_expiry_and_never_on_a_hit() {
        let calls = AtomicUsize::new(0);
        let refreshes = AtomicUsize::new(0);
        for _ in 0..2 {
            let result = verify_with_express_refresh(
                || match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => Err(ExpressError::ServiceUnavailable("lease expired".into())),
                    _ => Ok(()),
                },
                async {
                    refreshes.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                },
            )
            .await;
            assert!(result.is_ok());
        }
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(refreshes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn express_refresh_failure_cannot_turn_into_a_cacheable_lookup() {
        let calls = AtomicUsize::new(0);
        let result = verify_with_express_refresh(
            || {
                calls.fetch_add(1, Ordering::Relaxed);
                Err::<(), _>(ExpressError::NoSuchBucket("new bucket".into()))
            },
            async { Err(ExpressError::InternalError("metadata read interrupted".into())) },
        )
        .await;
        assert!(matches!(result, Err(ExpressError::ServiceUnavailable(_))));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    const ACCESS_KEY: &str = "AKIDUSER0001";
    const SECRET: &str = "user-secret-key-0001";

    type Answer = Box<dyn Fn() -> Result<(Option<UserIdentity>, bool), IamError> + Send + Sync>;

    struct FakeIam {
        ready: bool,
        answer: Answer,
        calls: AtomicUsize,
    }

    impl IamKeyLookup for FakeIam {
        fn is_ready(&self) -> bool {
            self.ready
        }

        fn check_key<'a>(&'a self, _access_key: &'a str) -> BoxFuture<'a, Result<(Option<UserIdentity>, bool), IamError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let answer = (self.answer)();
            Box::pin(async move { answer })
        }
    }

    fn fake(
        ready: bool,
        answer: impl Fn() -> Result<(Option<UserIdentity>, bool), IamError> + Send + Sync + 'static,
    ) -> Arc<FakeIam> {
        Arc::new(FakeIam {
            ready,
            answer: Box::new(answer),
            calls: AtomicUsize::new(0),
        })
    }

    fn user(status: &str) -> IamCredential {
        IamCredential {
            access_key: ACCESS_KEY.to_owned(),
            secret_key: SECRET.to_owned(),
            status: status.to_owned(),
            ..Default::default()
        }
    }

    fn found(cred: IamCredential, valid: bool) -> Result<(Option<UserIdentity>, bool), IamError> {
        Ok((Some(UserIdentity::new(cred)), valid))
    }

    fn root_cell() -> Arc<RootCell> {
        let root = RootCredentials::new("rootadmin", "root-secret-key", "sts-signing-key").expect("valid root credentials");
        Arc::new(RootCell::new(Some(root)))
    }

    async fn lookup(iam: Arc<FakeIam>, access_key: &str) -> Result<CredentialLookup, ProviderError> {
        IamCredentials::new(iam, root_cell()).lookup(access_key).await
    }

    fn expect_found(result: Result<CredentialLookup, ProviderError>) -> Credentials {
        match result {
            Ok(CredentialLookup::Found(credentials)) => credentials,
            Ok(CredentialLookup::NotFound) => panic!("expected Found, got NotFound"),
            Err(error) => panic!("expected Found, got {error:?}"),
        }
    }

    fn is_not_found(result: &Result<CredentialLookup, ProviderError>) -> bool {
        matches!(result, Ok(CredentialLookup::NotFound))
    }

    /// Positive — behind the guard RustFS installs, an account created after its key was refused is
    /// found by the next lookup.
    #[tokio::test]
    async fn credentials_guard_does_not_remember_a_missing_key() {
        let created = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let iam = fake(true, {
            let created = Arc::clone(&created);
            move || match created.load(Ordering::SeqCst) {
                true => found(user("on"), true),
                false => Ok((None, false)),
            }
        });
        let provider = rustfs_gateway::GuardedCredentialProvider::with_config(
            Arc::new(IamCredentials::new(iam, root_cell())),
            credential_guard(),
        );
        assert!(is_not_found(&provider.lookup(ACCESS_KEY).await));
        created.store(true, Ordering::SeqCst);
        assert_eq!(expect_found(provider.lookup(ACCESS_KEY).await).identity().access_key_id(), ACCESS_KEY);
    }

    /// Positive — an enabled user resolves to exactly its secret, as a long-term credential.
    #[tokio::test]
    async fn credentials_found_user_resolves_to_its_secret() {
        let iam = fake(true, || found(user("on"), true));
        let credentials = expect_found(lookup(iam, ACCESS_KEY).await);
        assert_eq!(credentials.secret().expose(), SECRET.as_bytes());
        assert_eq!(credentials.identity().access_key_id(), ACCESS_KEY);
        assert!(!credentials.is_disabled());
        assert!(credentials.session_binding().is_none());
    }

    /// Negative — a key IAM does not know is a business result, not a fault.
    #[tokio::test]
    async fn credentials_unknown_key_is_not_found() {
        let iam = fake(true, || Ok((None, false)));
        assert!(is_not_found(&lookup(iam, "AKIDUNKNOWN").await));
    }

    /// Negative — every "no such principal" error IAM can surface is `NotFound`. Answering these
    /// as `Backend` would keep them out of the negative cache and count every guessed key as a
    /// backend fault.
    #[tokio::test]
    async fn credentials_no_such_principal_errors_are_not_found() {
        let errors: [fn() -> IamError; 4] = [
            || IamError::NoSuchUser(ACCESS_KEY.to_owned()),
            || IamError::NoSuchServiceAccount(ACCESS_KEY.to_owned()),
            || IamError::NoSuchTempAccount(ACCESS_KEY.to_owned()),
            || IamError::NoSuchAccount(ACCESS_KEY.to_owned()),
        ];
        for error in errors {
            let iam = fake(true, move || Err(error()));
            let result = lookup(iam, ACCESS_KEY).await;
            assert!(is_not_found(&result), "{:?} must be NotFound", error());
        }
    }

    /// Negative — any other IAM failure is a backend fault, never `NotFound` and never `Found`.
    #[tokio::test]
    async fn credentials_backend_error_is_backend() {
        let iam = fake(true, || Err(IamError::StringError("storage read failed".to_owned())));
        assert!(matches!(lookup(iam, ACCESS_KEY).await, Err(ProviderError::Backend)));
    }

    /// Negative — a `keystone:` key never reaches IAM and never resolves to a secret.
    ///
    /// Deliberate change from the legacy s3s path, which answered such a key with an empty
    /// secret: Keystone authenticates by token, so there is no AWS secret to verify against.
    #[tokio::test]
    async fn credentials_keystone_prefix_is_not_found_without_iam() {
        let iam = fake(true, || found(user("on"), true));
        let result = lookup(iam.clone(), "keystone:project-user").await;
        assert!(is_not_found(&result));
        assert_eq!(iam.calls.load(Ordering::SeqCst), 0);
    }

    /// Negative — a `keystone:` key resolves to no secret even when it spells the root access
    /// key, and even while the root credentials are not initialized: the prefix is decided before
    /// the root key and before IAM, so the answer is a plain `NotFound`.
    #[tokio::test]
    async fn credentials_keystone_prefix_is_not_found_even_when_it_spells_the_root_key() {
        let root =
            RootCredentials::new("keystone:rootlike", "root-secret-key", "sts-signing-key").expect("valid root credentials");
        let iam = fake(true, || found(user("on"), true));
        let with_that_root = IamCredentials::new(iam.clone(), Arc::new(RootCell::new(Some(root))));
        assert!(is_not_found(&with_that_root.lookup("keystone:rootlike").await));

        let without_root = IamCredentials::new(iam, Arc::new(RootCell::new(None)));
        assert!(is_not_found(&without_root.lookup("keystone:rootlike").await));
    }

    /// Negative — a switched-off or otherwise invalid user resolves, but disabled, and the same
    /// user enabled does not.
    #[tokio::test]
    async fn credentials_disabled_user_is_disabled() {
        let off = expect_found(lookup(fake(true, || found(user("off"), false)), ACCESS_KEY).await);
        assert!(off.is_disabled());
        assert!(off.admit(None, RequestNow::from_unix_seconds(0)).is_err());

        let invalid = expect_found(lookup(fake(true, || found(user("on"), false)), ACCESS_KEY).await);
        assert!(invalid.is_disabled());

        let on = expect_found(lookup(fake(true, || found(user("on"), true)), ACCESS_KEY).await);
        assert!(!on.is_disabled());
    }

    /// Positive — an STS credential carries its token and its lifetime as one session binding.
    #[tokio::test]
    async fn credentials_sts_carries_session_binding() {
        let expires_at = 4_000_000_000_i64;
        let iam = fake(true, move || {
            let mut cred = user("on");
            cred.session_token = "sts-session-token".to_owned();
            cred.parent_user = "parent".to_owned();
            cred.expiration = Some(OffsetDateTime::from_unix_timestamp(expires_at).expect("valid timestamp"));
            found(cred, true)
        });
        let credentials = expect_found(lookup(iam, ACCESS_KEY).await);
        let binding = credentials.session_binding().expect("an STS credential has a session");
        assert_eq!(binding.expires_at_unix_seconds(), expires_at);
        assert_eq!(binding.issuer(), STS_SESSION_ISSUER);
        let now = RequestNow::from_unix_seconds(expires_at - 1);
        assert!(credentials.admit(Some(b"sts-session-token"), now).is_ok());
        assert!(credentials.admit(None, now).is_err());
    }

    /// Negative — an STS credential with no expiry cannot be expressed as a session the gateway
    /// would ever expire, so it is a backend fault rather than a session that never ends.
    #[tokio::test]
    async fn credentials_sts_without_expiry_is_backend() {
        let iam = fake(true, || {
            let mut cred = user("on");
            cred.session_token = "sts-session-token".to_owned();
            found(cred, true)
        });
        assert!(matches!(lookup(iam, ACCESS_KEY).await, Err(ProviderError::Backend)));
    }

    /// Positive — a service account carries a token internally but authenticates as a long-term
    /// credential: clients never present that token.
    #[tokio::test]
    async fn credentials_service_account_is_long_term() {
        let iam = fake(true, || {
            let mut cred = user("on");
            cred.session_token = "service-account-claims-token".to_owned();
            cred.parent_user = "parent".to_owned();
            cred.claims = Some([(rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA.to_owned(), "inherited-policy".into())].into());
            found(cred, true)
        });
        let credentials = expect_found(lookup(iam, ACCESS_KEY).await);
        assert!(credentials.session_binding().is_none());
        assert!(credentials.admit(None, RequestNow::from_unix_seconds(0)).is_ok());
    }

    /// Negative — before IAM is ready a lookup is `Unavailable`, not `NotFound`: a key must not
    /// be negatively cached because the store had not loaded yet.
    #[tokio::test]
    async fn credentials_iam_not_ready_is_unavailable() {
        let iam = fake(false, || found(user("on"), true));
        assert!(matches!(lookup(iam.clone(), ACCESS_KEY).await, Err(ProviderError::Unavailable)));
        assert_eq!(iam.calls.load(Ordering::SeqCst), 0);

        let uninitialized = fake(true, || Err(IamError::IamSysNotInitialized));
        assert!(matches!(lookup(uninitialized, ACCESS_KEY).await, Err(ProviderError::Unavailable)));
    }

    /// Positive — the injected root credentials resolve without IAM, even before it is ready, and
    /// nothing else is answered with the root secret.
    #[tokio::test]
    async fn credentials_root_resolves_without_iam() {
        let iam = fake(false, || found(user("on"), true));
        let provider = IamCredentials::new(iam.clone(), root_cell());
        let root = expect_found(provider.lookup("rootadmin").await);
        assert_eq!(root.secret().expose(), b"root-secret-key");
        assert!(matches!(provider.lookup("ROOTADMIN").await, Err(ProviderError::Unavailable)));
        assert_eq!(iam.calls.load(Ordering::SeqCst), 0);
    }

    /// Negative — a lookup that calls an identity valid but holds an empty or short secret is not
    /// trusted: such a secret is not a credential, so the key is `NotFound`, never `Found`.
    #[tokio::test]
    async fn credentials_short_secret_is_never_found() {
        for weak in ["", "1234567", "\0\0\0\0\0\0\0\0", "abc\0\0\0\0\0"] {
            let iam = fake(true, move || {
                let mut cred = user("on");
                cred.secret_key = weak.to_owned();
                found(cred, true)
            });
            let result = lookup(iam, ACCESS_KEY).await;
            assert!(is_not_found(&result), "{weak:?} must be NotFound");
        }
        for usable in ["12345678", "abc\0defg"] {
            let iam = fake(true, move || {
                let mut cred = user("on");
                cred.secret_key = usable.to_owned();
                found(cred, true)
            });
            let credentials = expect_found(lookup(iam, ACCESS_KEY).await);
            assert_eq!(credentials.secret().expose(), usable.as_bytes());
        }
    }

    /// Negative — a switched-off account is disabled even when the lookup calls it valid.
    #[tokio::test]
    async fn credentials_off_status_alone_disables() {
        let off = expect_found(lookup(fake(true, || found(user("off"), true)), ACCESS_KEY).await);
        assert!(off.is_disabled());
        assert!(off.admit(None, RequestNow::from_unix_seconds(0)).is_err());
    }

    /// Negative — an STS credential admits only its own session's token: the token of another
    /// session, or none, is refused.
    #[tokio::test]
    async fn credentials_sts_refuses_another_sessions_token() {
        let expires_at = 4_000_000_000_i64;
        let iam = fake(true, move || {
            let mut cred = user("on");
            cred.session_token = "session-token-a".to_owned();
            cred.parent_user = "parent".to_owned();
            cred.expiration = Some(OffsetDateTime::from_unix_timestamp(expires_at).expect("valid timestamp"));
            found(cred, true)
        });
        let credentials = expect_found(lookup(iam, ACCESS_KEY).await);
        let now = RequestNow::from_unix_seconds(expires_at - 1);
        assert!(credentials.admit(Some(b"session-token-b"), now).is_err());
        assert!(credentials.admit(Some(b"session-token-a"), now).is_ok());
    }

    /// Negative — without root credentials no key can be classified, so every lookup is
    /// `Unavailable` and IAM is not asked.
    #[tokio::test]
    async fn credentials_without_root_are_unavailable() {
        let iam = fake(true, || found(user("on"), true));
        let provider = IamCredentials::new(iam.clone(), Arc::new(RootCell::new(None)));
        assert!(matches!(provider.lookup(ACCESS_KEY).await, Err(ProviderError::Unavailable)));
        assert!(matches!(provider.lookup("rootadmin").await, Err(ProviderError::Unavailable)));
        assert_eq!(iam.calls.load(Ordering::SeqCst), 0);
    }

    /// Positive — an expired STS credential keeps its session binding enabled so the gateway can
    /// verify possession first and answer `400 ExpiredToken` via `SessionBinding`.
    #[tokio::test]
    async fn credentials_expired_sts_stays_enabled_for_gateway_expiry_refusal() {
        let expires_at = (OffsetDateTime::now_utc() - time::Duration::hours(1)).unix_timestamp();
        let iam = fake(true, move || {
            let mut cred = user("on");
            cred.session_token = "expired-sts-token".to_owned();
            cred.parent_user = "parent".to_owned();
            cred.expiration = Some(OffsetDateTime::from_unix_timestamp(expires_at).expect("valid timestamp"));
            found(cred, false)
        });
        let credentials = expect_found(lookup(iam, ACCESS_KEY).await);
        assert!(!credentials.is_disabled());
        let binding = credentials
            .session_binding()
            .expect("expired STS retains its session binding");
        assert_eq!(binding.expires_at_unix_seconds(), expires_at);
        let now = RequestNow::from_unix_seconds(expires_at + 1);
        assert_eq!(
            credentials.admit(Some(b"expired-sts-token"), now),
            Err(rustfs_gateway::CredentialRefusal::SessionExpired)
        );
        assert_eq!(
            credentials.admit(Some(b"wrong-token"), now),
            Err(rustfs_gateway::CredentialRefusal::SessionTokenMismatch)
        );
        assert_eq!(
            credentials.admit(None, now),
            Err(rustfs_gateway::CredentialRefusal::SessionCredentialWithoutToken)
        );
    }

    /// Negative — disabled, structurally invalid, or non-expired invalid STS credentials, and
    /// expired service accounts, must still be disabled so the gateway answers `403`.
    #[tokio::test]
    async fn credentials_non_expiry_invalid_sts_and_expired_service_account_stay_disabled() {
        let past = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let future = OffsetDateTime::now_utc() + time::Duration::hours(1);

        let disabled_expired_sts = expect_found(
            lookup(
                fake(true, move || {
                    let mut cred = user("off");
                    cred.session_token = "sts-token".to_owned();
                    cred.parent_user = "parent".to_owned();
                    cred.expiration = Some(past);
                    found(cred, false)
                }),
                ACCESS_KEY,
            )
            .await,
        );
        assert!(disabled_expired_sts.is_disabled());
        assert_eq!(
            disabled_expired_sts.admit(Some(b"sts-token"), RequestNow::from_unix_seconds(past.unix_timestamp() + 1)),
            Err(rustfs_gateway::CredentialRefusal::Disabled)
        );

        let invalid_unexpired_sts = expect_found(
            lookup(
                fake(true, move || {
                    let mut cred = user("on");
                    cred.session_token = "sts-token".to_owned();
                    cred.parent_user = "parent".to_owned();
                    cred.expiration = Some(future);
                    found(cred, false)
                }),
                ACCESS_KEY,
            )
            .await,
        );
        assert!(invalid_unexpired_sts.is_disabled());

        let short_key_expired_sts = expect_found(
            lookup(
                fake(true, move || {
                    let mut cred = user("on");
                    cred.access_key = "ab".to_owned();
                    cred.session_token = "sts-token".to_owned();
                    cred.parent_user = "parent".to_owned();
                    cred.expiration = Some(past);
                    found(cred, false)
                }),
                "ab",
            )
            .await,
        );
        assert!(short_key_expired_sts.is_disabled());

        let expired_service_account = expect_found(
            lookup(
                fake(true, move || {
                    let mut cred = user("on");
                    cred.session_token = "service-account-claims-token".to_owned();
                    cred.parent_user = "parent".to_owned();
                    cred.expiration = Some(past);
                    cred.claims =
                        Some([(rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA.to_owned(), "inherited-policy".into())].into());
                    found(cred, false)
                }),
                ACCESS_KEY,
            )
            .await,
        );
        assert!(expired_service_account.is_disabled());
        assert!(expired_service_account.session_binding().is_none());
    }

    /// Positive & negative — `InvalidToken` (e.g., cross-node recreated bucket with a new
    /// `bucket_instance_id` causing AAD mismatch on stale cache) and `NoSuchBucket` each trigger at
    /// most one refresh and recover cleanly, while non-refreshable errors (`ExpiredToken`) never refresh.
    #[tokio::test]
    async fn express_refresh_recovers_recreated_bucket_invalid_token_once_and_skips_expired() {
        let refreshes = Arc::new(AtomicUsize::new(0));
        let attempts = Arc::new(AtomicUsize::new(0));
        let a = Arc::clone(&attempts);
        let r = Arc::clone(&refreshes);
        let recreated = verify_with_express_refresh(
            move || {
                if a.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(ExpressError::InvalidToken("stale bucket_instance_id AAD".into()))
                } else {
                    Ok("recovered-recreated-bucket")
                }
            },
            async move {
                r.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
        assert_eq!(recreated, Ok("recovered-recreated-bucket"));
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);

        let r_exp = Arc::clone(&refreshes);
        let expired = verify_with_express_refresh(|| Err::<(), _>(ExpressError::ExpiredToken("expired".into())), async move {
            r_exp.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await;
        assert!(matches!(expired, Err(ExpressError::ExpiredToken(_))));
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);

        let attempts2 = Arc::new(AtomicUsize::new(0));
        let a2 = Arc::clone(&attempts2);
        let r2 = Arc::clone(&refreshes);
        let recovered = verify_with_express_refresh(
            move || {
                if a2.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(ExpressError::NoSuchBucket("b--use1-az1--x-s3".into()))
                } else {
                    Ok("recovered")
                }
            },
            async move {
                r2.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
        assert_eq!(recovered, Ok("recovered"));
        assert_eq!(refreshes.load(Ordering::SeqCst), 2);
    }
}
