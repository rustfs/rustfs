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

//! Paid server licenses use the Permitry JWT profile. Connect service licenses,
//! agent credentials, and the legacy RSA verifier are separate trust domains.

use super::{SERVER_ENTITLEMENT, default_license_provider, license_provider, now_epoch_secs};
use crate::runtime_sources::ServerContextSlot;
use crate::storage_api::license::{
    ECStore, StorageError, read_config_limited_no_lock, save_config_no_lock, with_config_object_read_lock,
    with_config_object_write_lock,
};
use base64_simd::URL_SAFE_NO_PAD;
use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const OBJECT: &str = "config/server-license.jwt";
const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const REFRESH_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const MAX_BYTES: usize = 64 * 1024;
const ISSUER: &str = "https://connect.rustfs.com";
const TOKEN_TYPE: &str = "rustfs-server-license+jwt";

#[derive(Debug, thiserror::Error, PartialEq)]
pub(crate) enum Error {
    #[error("server license verification is not configured on this node")]
    Unconfigured,
    #[error("invalid server license or deployment mismatch")]
    Invalid,
    #[error("server license is expired or not yet valid")]
    Inactive,
    #[error("server license would replace a newer or conflicting grant")]
    Conflict,
    #[error("stored server license could not be verified")]
    Corrupt,
    #[error("server license state is unavailable")]
    Unavailable,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Claims {
    iss: String,
    aud: String,
    sub: Uuid,
    jti: Uuid,
    iat: u64,
    nbf: u64,
    exp: u64,
    binding: Binding,
    ops: [Feature; 1],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    fingerprint: Uuid,
    confidence: u8,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Feature {
    kind: String,
    feature: String,
}

#[derive(Clone, Debug, PartialEq)]
struct VerifiedLicense {
    key_id: String,
    deployment: Uuid,
    organization: Uuid,
    id: Uuid,
    issued: u64,
    expires: u64,
}

impl VerifiedLicense {
    fn active(&self, now: u64) -> bool {
        self.issued <= now && now < self.expires
    }

    // A peer may install a renewal during the last normal polling interval.
    // Check more often around the boundary, without extending the signed term.
    fn refresh_delay(&self, now: u64) -> Duration {
        if self.expires.abs_diff(now) <= 60 {
            Duration::from_secs(1)
        } else {
            REFRESH_INTERVAL
        }
    }

    fn check_replacement(&self, current: &Self, now: u64) -> Result<(), Error> {
        if self.expires <= current.expires
            || self.issued < current.issued
            || self.id == current.id
            || (current.expires > now && current.organization != self.organization)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

struct Trust {
    key: DecodingKey,
    id: String,
}

impl Trust {
    fn configured() -> Result<Self, Error> {
        if !Arc::ptr_eq(license_provider(), &default_license_provider()) {
            return Err(Error::Unconfigured);
        }
        let public_key = option_env!("RUSTFS_SERVER_LICENSE_PUBLIC_KEY")
            .map(str::to_owned)
            .or_else(|| std::env::var(rustfs_config::ENV_RUSTFS_SERVER_LICENSE_PUBLIC_KEY).ok())
            .ok_or(Error::Unconfigured)?;
        Self::new(public_key.trim())
    }

    fn new(encoded: &str) -> Result<Self, Error> {
        if encoded.len() != 43 {
            return Err(Error::Unconfigured);
        }
        let raw = URL_SAFE_NO_PAD.decode_to_vec(encoded).map_err(|_| Error::Unconfigured)?;
        if raw.len() != 32 || URL_SAFE_NO_PAD.encode_to_string(&raw) != encoded {
            return Err(Error::Unconfigured);
        }
        Ok(Self {
            key: DecodingKey::from_ed_der(&raw),
            id: hex_simd::encode_to_string(Sha256::digest(raw), hex_simd::AsciiCase::Lower),
        })
    }

    fn verify(&self, bytes: &[u8], deployment: Uuid) -> Result<VerifiedLicense, Error> {
        if bytes.is_empty() || bytes.len() > MAX_BYTES || deployment.is_nil() {
            return Err(Error::Invalid);
        }
        let mut policy = Validation::new(Algorithm::EdDSA);
        policy.set_audience(&[SERVER_ENTITLEMENT]);
        policy.set_issuer(&[ISSUER]);
        // Stored, expired grants still establish the high-water mark. Both
        // installation and runtime authorization check the exact signed interval.
        policy.validate_exp = false;
        let token = decode::<Claims>(bytes, &self.key, &policy).map_err(|_| Error::Invalid)?;
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = Some(self.id.clone());
        header.typ = Some(TOKEN_TYPE.into());
        let c = token.claims;
        if token.header != header
            || c.iss != ISSUER
            || c.aud != SERVER_ENTITLEMENT
            || c.jti.get_version_num() != 7
            || c.sub.get_version_num() != 7
            || c.binding.fingerprint != deployment
            || c.binding.confidence != 100
            || c.ops[0].kind != "feature"
            || c.ops[0].feature != SERVER_ENTITLEMENT
            || c.iat != c.nbf
            || c.exp <= c.nbf
            || c.exp > 253_402_300_799
        {
            return Err(Error::Invalid);
        }
        Ok(VerifiedLicense {
            key_id: self.id.clone(),
            deployment,
            organization: c.sub,
            id: c.jti,
            issued: c.iat,
            expires: c.exp,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Report {
    name: &'static str,
    deployment_id: Uuid,
    status: &'static str,
    key_id: Option<String>,
    license_id: Option<Uuid>,
    expires_at: Option<String>,
}

struct CachedLicense {
    latest: VerifiedLicense,
    previous: Vec<VerifiedLicense>,
}

impl CachedLicense {
    fn at(&self, now: u64) -> &VerifiedLicense {
        if now < self.latest.issued
            && let Some(current) = self
                .previous
                .get(self.previous.partition_point(|grant| grant.issued > now))
                .filter(|grant| grant.active(now))
        {
            return current;
        }
        &self.latest
    }
}

/// The cache follows one server's installed context across pool reloads.
/// Reads never touch storage or the network.
#[derive(Default)]
pub(crate) struct ServerLicense(arc_swap::ArcSwapOption<CachedLicense>);

impl ServerLicense {
    fn stage(&self, latest: VerifiedLicense, now: u64) -> CachedLicense {
        // A peer may already have observed several renewals before our clock
        // reaches their start times. Keep distinct pending terms newest first,
        // stopping at the current one. Normal refreshes retain no history.
        let mut previous = Vec::new();
        if now < latest.issued
            && let Some(cached) = self.0.load().as_ref()
        {
            for old in std::iter::once(&cached.latest).chain(&cached.previous) {
                if old.issued >= latest.issued
                    || old.expires <= now
                    || old.deployment != latest.deployment
                    || old.key_id != latest.key_id
                    || latest.check_replacement(old, now).is_err()
                {
                    continue;
                }
                previous.push(old.clone());
                if old.active(now) {
                    break;
                }
            }
        }
        CachedLicense { latest, previous }
    }

    pub(crate) fn active(&self, deployment: Uuid) -> bool {
        self.0.load().as_ref().is_some_and(|cached| {
            cached.latest.deployment == deployment && now_epoch_secs().is_ok_and(|now| cached.at(now).active(now))
        })
    }
}

fn publish(
    cache: &ServerLicense,
    deployment: Uuid,
    trust: Option<Trust>,
    license: Option<VerifiedLicense>,
) -> Result<Report, Error> {
    let now = now_epoch_secs().map_err(|_| Error::Unavailable)?;
    let staged = license.map(|latest| cache.stage(latest, now));
    let license = staged.as_ref().map(|cached| cached.at(now));
    let status = match license {
        None if trust.is_none() => "UNCONFIGURED",
        None => "MISSING",
        Some(l) if now < l.issued => "NOT_YET_VALID",
        Some(l) if !l.active(now) => "EXPIRED",
        Some(_) => "ACTIVE",
    };
    let report = Report {
        name: "serverLicense",
        deployment_id: deployment,
        status,
        key_id: trust.map(|k| k.id),
        license_id: license.map(|l| l.id),
        expires_at: license.and_then(|l| {
            OffsetDateTime::from_unix_timestamp(i64::try_from(l.expires).ok()?)
                .ok()?
                .format(&Rfc3339)
                .ok()
        }),
    };
    cache.0.store(staged.map(Arc::new));
    Ok(report)
}

async fn read(store: Arc<ECStore>) -> Result<Option<Vec<u8>>, Error> {
    match read_config_limited_no_lock(store, OBJECT, MAX_BYTES).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(StorageError::ConfigNotFound) => Ok(None),
        Err(_) => Err(Error::Unavailable),
    }
}

pub(crate) async fn inspect(cache: Arc<ServerLicense>, store: Arc<ECStore>) -> Result<Report, Error> {
    let deployment = store.id;
    let Ok(trust) = Trust::configured() else {
        return publish(&cache, deployment, None, None);
    };
    inspect_with_reader(cache, store.clone(), trust, read(store)).await
}

async fn inspect_with_reader(
    cache: Arc<ServerLicense>,
    store: Arc<ECStore>,
    trust: Trust,
    reader: impl Future<Output = Result<Option<Vec<u8>>, Error>> + Send + 'static,
) -> Result<Report, Error> {
    let deployment = store.id;
    // The lock helper detaches the transaction if its caller goes away.
    // Bound the read inside that transaction so a stalled peer releases the lock.
    let deadline = tokio::time::Instant::now() + REFRESH_TIMEOUT;
    with_config_object_read_lock(store, OBJECT.into(), move || async move {
        let bytes = tokio::time::timeout_at(deadline, reader)
            .await
            .map_err(|_| Error::Unavailable)??;
        let license = bytes.map(|bytes| trust.verify(&bytes, deployment)).transpose();
        match license {
            Ok(license) => publish(&cache, deployment, Some(trust), license),
            Err(_) => {
                publish(&cache, deployment, Some(trust), None)?;
                Err(Error::Corrupt)
            }
        }
    })
    .await
    .map_err(|_| Error::Unavailable)?
}

pub(crate) async fn install(cache: Arc<ServerLicense>, store: Arc<ECStore>, bytes: Vec<u8>) -> Result<Report, Error> {
    let trust = Trust::configured()?;
    let deployment = store.id;
    let license = trust.verify(&bytes, deployment)?;
    with_config_object_write_lock(store.clone(), OBJECT.into(), move |guard| async move {
        let current = tokio::time::timeout(REFRESH_TIMEOUT, read(store.clone()))
            .await
            .map_err(|_| Error::Unavailable)??;
        let now = now_epoch_secs().map_err(|_| Error::Unavailable)?;
        if !license.active(now) {
            return Err(Error::Inactive);
        }
        if current.as_ref() != Some(&bytes) {
            if let Some(previous) = current {
                let previous = trust.verify(&previous, deployment).map_err(|_| Error::Corrupt)?;
                license.check_replacement(&previous, now)?;
            }
            save_config_no_lock(store, OBJECT, bytes, &guard)
                .await
                .map_err(|_| Error::Unavailable)?;
        }
        // Publish under the object lock, only after the guarded write succeeded.
        publish(&cache, deployment, Some(trust), Some(license))
    })
    .await
    .map_err(|_| Error::Unavailable)?
}

pub(crate) async fn start(store: Arc<ECStore>, slot: Arc<ServerContextSlot>, shutdown: CancellationToken) {
    if Trust::configured().is_err() {
        return;
    }
    // Startup and peer refresh are independent of Connect availability. An
    // unreadable store never extends a previously verified expiration time.
    let _ = tokio::time::timeout(REFRESH_TIMEOUT, inspect(slot.server_license.clone(), store)).await;
    tokio::spawn(async move {
        loop {
            let delay = slot
                .server_license
                .0
                .load()
                .as_ref()
                .and_then(|cached| now_epoch_secs().ok().map(|now| cached.at(now).refresh_delay(now)))
                .unwrap_or(REFRESH_INTERVAL);
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            if let Some(store) = slot.installed_object_store() {
                let refresh = inspect(slot.server_license.clone(), store);
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = refresh => {}
                }
            }
        }
    });
}

#[cfg(test)]
pub(crate) use tests::{publish_test_grant, with_test_grant};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::license::license_state;
    use ed25519_dalek::{Signer, SigningKey};
    use proptest::prelude::*;
    use serde_json::{Value, json};

    fn fixture() -> (SigningKey, Trust, Uuid, Value) {
        let signer = SigningKey::from_bytes(&rand::random());
        let trust = Trust::new(&URL_SAFE_NO_PAD.encode_to_string(signer.verifying_key().as_bytes())).expect("trusted key");
        let deployment = Uuid::new_v4();
        let claims = json!({
            "iss": ISSUER, "aud": SERVER_ENTITLEMENT, "sub": Uuid::now_v7(),
            "jti": Uuid::now_v7(), "iat": 100, "nbf": 100, "exp": 200,
            "binding": {"fingerprint": deployment, "confidence": 100},
            "ops": [{"kind": "feature", "feature": SERVER_ENTITLEMENT}]
        });
        (signer, trust, deployment, claims)
    }

    fn sign(signer: &SigningKey, key: &Trust, claims: &Value) -> Vec<u8> {
        let header = json!({"alg":"EdDSA","kid":key.id,"typ":TOKEN_TYPE});
        let encode = |v: &Value| URL_SAFE_NO_PAD.encode_to_string(v.to_string().as_bytes());
        let body = format!("{}.{}", encode(&header), encode(claims));
        let signature = signer.sign(body.as_bytes());
        format!("{body}.{}", URL_SAFE_NO_PAD.encode_to_string(signature.to_bytes())).into_bytes()
    }

    fn active_fixture(deployment: Uuid) -> (SigningKey, Trust, String, Value) {
        let (signer, trust, _, mut claims) = fixture();
        let key = URL_SAFE_NO_PAD.encode_to_string(signer.verifying_key().as_bytes());
        let now = now_epoch_secs().expect("clock");
        claims["binding"]["fingerprint"] = json!(deployment);
        claims["iat"] = json!(now);
        claims["nbf"] = json!(now);
        claims["exp"] = json!(now + 3600);
        (signer, trust, key, claims)
    }

    pub(crate) fn publish_test_grant(app: &crate::runtime_sources::AppContext) {
        let deployment = app.object_store().id;
        let (signer, trust, _, claims) = active_fixture(deployment);
        let grant = trust
            .verify(&sign(&signer, &trust, &claims), deployment)
            .expect("signed grant");
        publish(&app.server_license, deployment, Some(trust), Some(grant)).expect("publish grant");
        assert!(app.has_server_license());
    }

    pub(crate) async fn with_test_grant(deployment: Uuid, exercise: impl AsyncFnOnce(Vec<u8>)) {
        let (signer, trust, key, claims) = active_fixture(deployment);
        let saved = std::mem::take(&mut *license_state().write().expect("license state"));
        if option_env!("RUSTFS_SERVER_LICENSE_PUBLIC_KEY").is_some() {
            // With a distributor pin the fixture must be rejected. Use the independent
            // AppAuth verifier for S3 requests without requiring a release signing key.
            crate::license::tests::initialize_test_appauth_license();
        }
        temp_env::async_with_vars(
            [(rustfs_config::ENV_RUSTFS_SERVER_LICENSE_PUBLIC_KEY, Some(key))],
            exercise(sign(&signer, &trust, &claims)),
        )
        .await;
        *license_state().write().expect("license state") = saved;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn server_license_store_respects_build_trust_and_preserves_newest_period() {
        let dir = tempfile::tempdir().expect("temporary store");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await;
        let store = env.ecstore;
        let (signer, trust, key, mut claims) = active_fixture(store.id);
        let first = sign(&signer, &trust, &claims);
        let cache = Arc::new(ServerLicense::default());
        temp_env::async_with_vars([(rustfs_config::ENV_RUSTFS_SERVER_LICENSE_PUBLIC_KEY, Some(key))], async {
            if option_env!("RUSTFS_SERVER_LICENSE_PUBLIC_KEY").is_some() {
                // A runtime key must never override a distributor's build pin.
                assert!(matches!(
                    install(cache.clone(), store, first).await,
                    Err(Error::Invalid | Error::Unconfigured)
                ));
            } else {
                assert_eq!(inspect(cache.clone(), store.clone()).await.expect("empty store").status, "MISSING");
                let installed = install(cache.clone(), store.clone(), first.clone()).await.expect("install");
                assert_eq!(installed.status, "ACTIVE");
                assert_eq!(
                    install(cache.clone(), store.clone(), first.clone())
                        .await
                        .expect("retry")
                        .license_id,
                    installed.license_id
                );
                let renewal = Uuid::now_v7();
                claims["jti"] = json!(renewal);
                claims["exp"] = json!(claims["exp"].as_u64().expect("expiration") + 3600);
                let renewed = sign(&signer, &trust, &claims);
                install(cache.clone(), store.clone(), renewed).await.expect("renew");
                assert!(matches!(install(cache.clone(), store.clone(), first).await, Err(Error::Conflict)));

                assert!(cache.active(store.id));
                assert!(!cache.active(Uuid::now_v7()));
                let cache = Arc::new(ServerLicense::default());
                assert!(!cache.active(store.id));
                let reloaded = inspect(cache.clone(), store).await.expect("reload from storage");
                assert_eq!(reloaded.status, "ACTIVE");
                assert_eq!(reloaded.license_id, Some(renewal));
            }
        })
        .await;
    }

    #[test]
    fn peer_keeps_current_term_until_the_renewal_starts() {
        let deployment = Uuid::new_v4();
        let (signer, trust, key, mut claims) = active_fixture(deployment);
        let first = trust.verify(&sign(&signer, &trust, &claims), deployment).expect("first term");
        let cache = ServerLicense::default();
        publish(&cache, deployment, Some(trust), Some(first.clone())).expect("current");
        assert!(cache.active(deployment));

        // Another node has already installed a renewal, but our clock is behind.
        claims["iat"] = json!(first.issued + 60);
        claims["nbf"] = claims["iat"].clone();
        claims["exp"] = json!(first.expires + 3600);
        claims["jti"] = json!(Uuid::now_v7());
        for _ in 0..2 {
            let trust = Trust::new(&key).expect("key");
            let next = trust.verify(&sign(&signer, &trust, &claims), deployment).expect("renewal");
            let report = publish(&cache, deployment, Some(trust), Some(next)).expect("refresh");
            assert_eq!(report.status, "ACTIVE");
            assert_eq!(report.license_id, Some(first.id));
            assert!(cache.active(deployment));
        }
    }

    #[test]
    fn pending_renewal_neither_extends_a_term_nor_crosses_trust_boundaries() {
        let (signer, trust, deployment, claims) = fixture();
        let first = trust.verify(&sign(&signer, &trust, &claims), deployment).expect("first term");
        let cache = ServerLicense::default();
        let mut next = VerifiedLicense {
            id: Uuid::now_v7(),
            issued: 180,
            expires: 300,
            ..first.clone()
        };
        assert!(!cache.stage(next.clone(), 150).at(150).active(150));
        cache.0.store(Some(Arc::new(cache.stage(first.clone(), 100))));
        let staged = cache.stage(next.clone(), 150);
        assert_eq!(staged.at(179), &first);
        assert_eq!(staged.at(180), &next);
        assert!(!staged.at(300).active(300));
        assert!(cache.stage(next.clone(), 180).previous.is_empty());

        next.issued = 210;
        let gap = cache.stage(next.clone(), 150);
        assert!(gap.at(199).active(199));
        assert!(!gap.at(200).active(200));
        assert!(!gap.at(209).active(209));
        assert!(gap.at(210).active(210));
        for unrelated in [
            VerifiedLicense {
                key_id: "other".into(),
                ..next.clone()
            },
            VerifiedLicense {
                deployment: Uuid::new_v4(),
                ..next.clone()
            },
            VerifiedLicense {
                organization: Uuid::now_v7(),
                ..next
            },
        ] {
            assert!(cache.stage(unrelated, 150).previous.is_empty());
        }
    }

    #[test]
    fn consecutive_pending_renewals_keep_the_bridge_between_signed_periods() {
        let (signer, trust, deployment, mut claims) = fixture();
        let mut term = |issued: u64, expires: u64| {
            claims["iat"] = json!(issued);
            claims["nbf"] = json!(issued);
            claims["exp"] = json!(expires);
            claims["jti"] = json!(Uuid::now_v7());
            trust
                .verify(&sign(&signer, &trust, &claims), deployment)
                .expect("signed grant")
        };
        let first = term(90, 105);
        let second = term(104, 200);
        let third = term(107, 300);
        let cache = ServerLicense::default();
        for (grant, now) in [(&first, 90), (&second, 100), (&third, 103), (&third, 103)] {
            cache.0.store(Some(Arc::new(cache.stage(grant.clone(), now))));
        }
        let staged = cache.0.load_full().expect("cached");
        assert_eq!(staged.previous.len(), 2);
        assert_eq!(staged.at(103), &first);
        assert_eq!(staged.at(104), &second);
        assert_eq!(staged.at(105), &second);
        assert_eq!(staged.at(107), &third);
        assert_eq!(cache.stage(third.clone(), 105).previous, [second]);
        assert!(cache.stage(third, 107).previous.is_empty());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelled_refresh_releases_the_config_lock_and_preserves_the_cached_term() {
        let dir = tempfile::tempdir().expect("temporary store");
        let store = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await
            .ecstore;
        let (signer, trust, key, claims) = active_fixture(store.id);
        let first = trust.verify(&sign(&signer, &trust, &claims), store.id).expect("current");
        let cache = Arc::new(ServerLicense::default());
        publish(&cache, store.id, Some(trust), Some(first)).expect("install");
        let (entered, started) = tokio::sync::oneshot::channel();
        let (held, released) = tokio::sync::oneshot::channel::<()>();
        let refresh = tokio::spawn(inspect_with_reader(
            cache.clone(),
            store.clone(),
            Trust::new(&key).expect("key"),
            async move {
                let _held = held;
                entered.send(()).expect("signal lock acquired");
                std::future::pending().await
            },
        ));
        tokio::time::timeout(REFRESH_TIMEOUT, started)
            .await
            .expect("read deadline")
            .expect("lock acquired");
        refresh.abort();
        assert!(matches!(refresh.await, Err(e) if e.is_cancelled()));
        tokio::time::timeout(REFRESH_TIMEOUT + Duration::from_secs(2), released)
            .await
            .expect("detached read must time out")
            .expect_err("reader dropped");
        assert!(cache.active(store.id));
        tokio::time::timeout(REFRESH_TIMEOUT, with_config_object_write_lock(store, OBJECT.into(), |_| async {}))
            .await
            .expect("renewal can acquire lock")
            .expect("lock");
    }

    #[test]
    fn paid_license_binds_server_and_enforces_exact_period() {
        let (signer, trust, deployment, claims) = fixture();
        let mut token = sign(&signer, &trust, &claims);
        let license = trust.verify(&token, deployment).expect("valid Connect JWT");
        assert!(!license.active(99));
        assert!(license.active(100));
        assert!(license.active(199));
        assert!(!license.active(200));
        assert_eq!(license.refresh_delay(100), REFRESH_INTERVAL);
        assert_eq!(license.refresh_delay(170), Duration::from_secs(1));
        assert_eq!(license.refresh_delay(200), Duration::from_secs(1));
        assert_eq!(license.refresh_delay(261), REFRESH_INTERVAL);
        assert_eq!(trust.verify(&token, Uuid::new_v4()), Err(Error::Invalid));
        assert_eq!(fixture().1.verify(&token, deployment), Err(Error::Invalid));
        token[4] ^= 1;
        assert_eq!(trust.verify(&token, deployment), Err(Error::Invalid));
        assert_eq!(trust.verify(&vec![0; MAX_BYTES + 1], deployment), Err(Error::Invalid));
    }

    #[test]
    fn paid_license_never_accepts_other_grants_or_ambiguous_intervals() {
        let (signer, trust, deployment, claims) = fixture();
        for (key, value) in [
            ("iss", json!("other")),
            ("aud", json!("rustfs.connect")),
            ("iat", json!(101)),
            ("exp", json!(100)),
            ("exp", Value::Null),
            ("ops", json!([{"kind":"feature","feature":"SUPPORT"}])),
            ("ops", json!([{"kind":"feature","feature":"rustfs.server","limit":1}])),
            ("ops", json!([])),
            ("binding", json!({"fingerprint":deployment, "confidence":1})),
            ("other", json!(true)),
        ] {
            let mut wrong = claims.clone();
            wrong[key] = value;
            assert_eq!(trust.verify(&sign(&signer, &trust, &wrong), deployment), Err(Error::Invalid), "{key}");
        }
    }

    #[test]
    fn paid_license_replacement_preserves_expiry_and_ownership() {
        let (signer, trust, deployment, claims) = fixture();
        let current = trust
            .verify(&sign(&signer, &trust, &claims), deployment)
            .expect("current grant");
        let mut next = current.clone();
        next.expires += 100;
        assert_eq!(next.check_replacement(&current, 110), Err(Error::Conflict));
        next.id = Uuid::now_v7();
        assert_eq!(next.check_replacement(&current, 110), Ok(()));
        assert_eq!(current.check_replacement(&next, 110), Err(Error::Conflict));
        next.organization = Uuid::now_v7();
        assert_eq!(next.check_replacement(&current, 110), Err(Error::Conflict));
        assert_eq!(next.check_replacement(&current, 200), Ok(()));
    }

    proptest! {
        #[test]
        fn paid_license_rejects_arbitrary_unsigned_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..2048)) {
            let (_, trust, deployment, _) = fixture();
            prop_assert_eq!(trust.verify(&bytes, deployment), Err(Error::Invalid));
        }
    }
}
