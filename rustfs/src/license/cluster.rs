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

//! Offline proof of purchased support. Only the two V5 admin methods read this object.
//! It is never installed into a license provider or consulted by data-plane requests.

use super::now_epoch_secs;
use crate::storage_api::license::{
    ECStore, StorageError, read_config_limited_no_lock, save_config_no_lock, supports_revisioned_writes,
    with_config_object_read_lock, with_config_object_write_lock,
};
use base64_simd::URL_SAFE_NO_PAD;
use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

const OBJECT: &str = "config/service-credential.jwt";
const READ_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const MAX_BYTES: usize = 64 * 1024;
const ISSUER: &str = "https://connect.rustfs.com";
const AUDIENCE: &str = "rustfs.support";
const TOKEN_TYPE: &str = "rustfs-service-credential+jwt";

#[derive(Debug, thiserror::Error, PartialEq)]
pub(crate) enum Error {
    #[error("service credential verification is not configured on this node")]
    Unconfigured,
    #[error("invalid service credential or deployment mismatch")]
    Invalid,
    #[error("service credential is expired or not yet valid")]
    Inactive,
    #[error("service credential would replace a newer or conflicting credential")]
    Conflict,
    #[error("stored service credential could not be verified")]
    Corrupt,
    #[error("service credential state is unavailable")]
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
    #[serde(rename = "deploymentId")]
    deployment: Uuid,
    #[serde(rename = "planCode")]
    plan: String,
}

#[derive(Clone, Debug, PartialEq)]
struct ServiceTerm {
    organization: Uuid,
    id: Uuid,
    plan: String,
    issued: u64,
    starts: u64,
    expires: u64,
}

impl ServiceTerm {
    fn active(&self, now: u64) -> bool {
        self.issued <= now && now < self.expires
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

    fn verify(&self, bytes: &[u8], deployment: Uuid) -> Result<ServiceTerm, Error> {
        if bytes.is_empty() || bytes.len() > MAX_BYTES || deployment.is_nil() {
            return Err(Error::Invalid);
        }
        let mut policy = Validation::new(Algorithm::EdDSA);
        policy.set_audience(&[AUDIENCE]);
        policy.set_issuer(&[ISSUER]);
        // Expired files still describe the last paid period. An import must be current.
        policy.validate_exp = false;
        let token = decode::<Claims>(bytes, &self.key, &policy).map_err(|_| Error::Invalid)?;
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = Some(self.id.clone());
        header.typ = Some(TOKEN_TYPE.into());
        let c = token.claims;
        if token.header != header
            || c.iss != ISSUER
            || c.aud != AUDIENCE
            || c.jti.get_version_num() != 7
            || c.sub.get_version_num() != 7
            || c.deployment != deployment
            || c.plan.len() > 64
            || !c.plan.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            || !c.plan.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || c.nbf > c.iat
            || c.exp <= c.iat
            || c.exp > 253_402_300_799
        {
            return Err(Error::Invalid);
        }
        Ok(ServiceTerm {
            organization: c.sub,
            id: c.jti,
            plan: c.plan,
            issued: c.iat,
            starts: c.nbf,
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
    plan_code: Option<String>,
    starts_at: Option<String>,
    expires_at: Option<String>,
}

fn timestamp(epoch: u64) -> Result<String, Error> {
    OffsetDateTime::from_unix_timestamp(i64::try_from(epoch).map_err(|_| Error::Invalid)?)
        .map_err(|_| Error::Invalid)?
        .format(&Rfc3339)
        .map_err(|_| Error::Invalid)
}

fn report(deployment: Uuid, key_id: Option<String>, term: Option<ServiceTerm>, now: u64) -> Result<Report, Error> {
    let status = match &term {
        None if key_id.is_none() => "UNCONFIGURED",
        None => "MISSING",
        Some(t) if now < t.issued => "NOT_YET_VALID",
        Some(t) if !t.active(now) => "EXPIRED",
        Some(_) => "ACTIVE",
    };
    Ok(Report {
        name: "serverLicense",
        deployment_id: deployment,
        status,
        key_id,
        license_id: term.as_ref().map(|t| t.id),
        starts_at: term.as_ref().map(|t| timestamp(t.starts)).transpose()?,
        expires_at: term.as_ref().map(|t| timestamp(t.expires)).transpose()?,
        plan_code: term.map(|t| t.plan),
    })
}

async fn read(store: Arc<ECStore>) -> Result<Option<Vec<u8>>, Error> {
    // The config transaction can outlive the HTTP request. Bound the storage read under the lock.
    let read = read_config_limited_no_lock(store, OBJECT, MAX_BYTES);
    match tokio::time::timeout(READ_TIMEOUT, read).await {
        Ok(Ok(bytes)) => Ok(Some(bytes)),
        Ok(Err(StorageError::ConfigNotFound)) => Ok(None),
        _ => Err(Error::Unavailable),
    }
}

pub(crate) async fn inspect(store: Arc<ECStore>) -> Result<Report, Error> {
    let deployment = store.id;
    let Ok(trust) = Trust::configured() else {
        return report(deployment, None, None, 0);
    };
    let bytes = with_config_object_read_lock(store.clone(), OBJECT.into(), move || read(store))
        .await
        .map_err(|_| Error::Unavailable)??;
    let term = bytes
        .map(|bytes| trust.verify(&bytes, deployment))
        .transpose()
        .map_err(|_| Error::Corrupt)?;
    report(deployment, Some(trust.id), term, now_epoch_secs().map_err(|_| Error::Unavailable)?)
}

pub(crate) async fn install(store: Arc<ECStore>, bytes: Vec<u8>) -> Result<Report, Error> {
    if !supports_revisioned_writes(&store) {
        return Err(Error::Unavailable);
    }
    let trust = Trust::configured()?;
    let deployment = store.id;
    let term = trust.verify(&bytes, deployment)?;
    with_config_object_write_lock(store.clone(), OBJECT.into(), move |guard| async move {
        let current = read(store.clone()).await?;
        let now = now_epoch_secs().map_err(|_| Error::Unavailable)?;
        if !term.active(now) {
            return Err(Error::Inactive);
        }
        if current.as_ref() != Some(&bytes) {
            if let Some(previous) = current {
                let previous = trust.verify(&previous, deployment).map_err(|_| Error::Corrupt)?;
                term.check_replacement(&previous, now)?;
            }
            save_config_no_lock(store, OBJECT, bytes, &guard)
                .await
                .map_err(|_| Error::Unavailable)?;
        }
        report(deployment, Some(trust.id), Some(term), now_epoch_secs().map_err(|_| Error::Unavailable)?)
    })
    .await
    .map_err(|_| Error::Unavailable)?
}

#[cfg(test)]
pub(crate) use tests::with_test_grant;

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use proptest::prelude::*;
    use serde_json::{Value, json};

    fn fixture() -> (SigningKey, Trust, Uuid, Value) {
        let signer = SigningKey::from_bytes(&rand::random());
        let trust = Trust::new(&URL_SAFE_NO_PAD.encode_to_string(signer.verifying_key().as_bytes())).expect("trusted key");
        let deployment = Uuid::new_v4();
        let claims = json!({
            "iss": ISSUER, "aud": AUDIENCE, "sub": Uuid::now_v7(),
            "jti": Uuid::now_v7(), "iat": 100, "nbf": 100, "exp": 200,
            "deploymentId": deployment, "planCode": "support-plus"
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
        claims["deploymentId"] = json!(deployment);
        claims["iat"] = json!(now);
        claims["nbf"] = json!(now);
        claims["exp"] = json!(now + 3600);
        (signer, trust, key, claims)
    }

    pub(crate) async fn with_test_grant(deployment: Uuid, exercise: impl AsyncFnOnce(Vec<u8>)) {
        let (signer, trust, key, claims) = active_fixture(deployment);
        temp_env::async_with_vars(
            [(rustfs_config::ENV_RUSTFS_SERVER_LICENSE_PUBLIC_KEY, Some(key))],
            exercise(sign(&signer, &trust, &claims)),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn support_credential_store_respects_build_trust_and_preserves_newest_period() {
        let dir = tempfile::tempdir().expect("temporary store");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .disk_count(1)
            .distributed_locks()
            .init_bucket_metadata(false)
            .build()
            .await;
        let store = env.ecstore;
        let (signer, trust, key, mut claims) = active_fixture(store.id);
        let first = sign(&signer, &trust, &claims);
        assert!(matches!(install(store.clone(), first.clone()).await, Err(Error::Unavailable)));
        store
            .weak_instance_ctx()
            .upgrade()
            .expect("test instance")
            .set_endpoints(env.endpoint_pools);
        temp_env::async_with_vars([(rustfs_config::ENV_RUSTFS_SERVER_LICENSE_PUBLIC_KEY, Some(key))], async {
            if option_env!("RUSTFS_SERVER_LICENSE_PUBLIC_KEY").is_some() {
                // A runtime key must never override a distributor's build pin.
                assert!(matches!(install(store, first).await, Err(Error::Invalid | Error::Unconfigured)));
            } else {
                assert_eq!(inspect(store.clone()).await.expect("empty store").status, "MISSING");
                let installed = install(store.clone(), first.clone()).await.expect("install");
                assert_eq!(installed.status, "ACTIVE");
                assert_eq!(
                    install(store.clone(), first.clone()).await.expect("retry").license_id,
                    installed.license_id
                );
                let renewal = Uuid::now_v7();
                claims["jti"] = json!(renewal);
                claims["exp"] = json!(claims["exp"].as_u64().expect("expiration") + 3600);
                let renewed = sign(&signer, &trust, &claims);
                install(store.clone(), renewed).await.expect("renew");
                assert!(matches!(install(store.clone(), first).await, Err(Error::Conflict)));

                let reloaded = inspect(store).await.expect("read shared configuration");
                assert_eq!(reloaded.status, "ACTIVE");
                assert_eq!(reloaded.plan_code.as_deref(), Some("support-plus"));
                assert_eq!(reloaded.license_id, Some(renewal));
            }
        })
        .await;
    }

    #[test]
    fn service_status_preserves_the_billed_period_without_exposing_the_customer() {
        let (signer, trust, deployment, mut claims) = fixture();
        claims["nbf"] = json!(94);
        let term = trust.verify(&sign(&signer, &trust, &claims), deployment).expect("paid term");
        for (now, status) in [(99, "NOT_YET_VALID"), (100, "ACTIVE"), (199, "ACTIVE"), (200, "EXPIRED")] {
            let view = report(deployment, Some(trust.id.clone()), Some(term.clone()), now).unwrap();
            assert_eq!(view.status, status);
            assert_eq!(view.starts_at.as_deref(), Some("1970-01-01T00:01:34Z"));
            assert_eq!(view.expires_at.as_deref(), Some("1970-01-01T00:03:20Z"));
            assert!(!serde_json::to_string(&view).unwrap().contains(&term.organization.to_string()));
        }
    }

    #[test]
    fn service_credential_binds_server_and_enforces_exact_period() {
        let (signer, trust, deployment, claims) = fixture();
        let mut token = sign(&signer, &trust, &claims);
        let license = trust.verify(&token, deployment).expect("valid Connect JWT");
        assert!(!license.active(99));
        assert!(license.active(100));
        assert!(license.active(199));
        assert!(!license.active(200));
        assert_eq!(trust.verify(&token, Uuid::new_v4()), Err(Error::Invalid));
        assert_eq!(fixture().1.verify(&token, deployment), Err(Error::Invalid));
        token[4] ^= 1;
        assert_eq!(trust.verify(&token, deployment), Err(Error::Invalid));
        assert_eq!(trust.verify(&vec![0; MAX_BYTES + 1], deployment), Err(Error::Invalid));
    }

    #[test]
    fn service_credential_never_accepts_other_grants_or_ambiguous_intervals() {
        let (signer, trust, deployment, claims) = fixture();
        for (key, value) in [
            ("iss", json!("other")),
            ("aud", json!("rustfs.connect")),
            ("iat", json!(99)),
            ("aud", json!("rustfs.server")),
            ("planCode", json!("")),
            ("planCode", json!("Line\nbreak")),
            ("planCode", json!("a".repeat(65))),
            ("exp", json!(100)),
            ("exp", Value::Null),
            ("ops", json!([{"kind":"feature","feature":"rustfs.server"}])),
            ("ops", json!([{"kind":"feature","feature":"rustfs.server","limit":1}])),
            ("ops", json!([{"kind":"capacity","limit":1000}])),
            ("binding", json!({"fingerprint":deployment, "confidence":1})),
            ("other", json!(true)),
        ] {
            let mut wrong = claims.clone();
            wrong[key] = value;
            assert_eq!(trust.verify(&sign(&signer, &trust, &wrong), deployment), Err(Error::Invalid), "{key}");
        }
    }

    #[test]
    fn service_credential_replacement_preserves_expiry_and_ownership() {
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
        fn service_credential_rejects_arbitrary_unsigned_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..2048)) {
            let (_, trust, deployment, _) = fixture();
            prop_assert_eq!(trust.verify(&bytes, deployment), Err(Error::Invalid));
        }
    }
}
