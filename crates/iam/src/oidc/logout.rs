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

//! OIDC Back-Channel Logout 1.0 §2.4–2.6. Logout tokens have a distinct
//! claims profile, but use the Console provider's existing discovery and JWKS.
use super::{
    provider::{ProviderState, is_provider_signature},
    runtime::{OidcSys, trusted_aud},
};
use crate::federation::{FederationError, Result, VerifiedLogout};
use base64_simd::URL_SAFE_NO_PAD;
use openidconnect::{JsonWebKey, core::CoreJwsSigningAlgorithm};
use serde::Deserialize;
use serde_json::{Map, Value};
use time::OffsetDateTime;

const EVENT: &str = "http://schemas.openid.net/event/backchannel-logout";
const CLOCK_SKEW: i64 = 60;

#[derive(Deserialize)]
struct Header {
    alg: CoreJwsSigningAlgorithm,
    #[serde(default, deserialize_with = "present_string")]
    kid: Option<String>,
    #[serde(default, deserialize_with = "present_string")]
    typ: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: Value,
    #[serde(deserialize_with = "numeric_date")]
    iat: OffsetDateTime,
    #[serde(deserialize_with = "numeric_date")]
    exp: OffsetDateTime,
    jti: String,
    events: Map<String, Value>,
    #[serde(default, deserialize_with = "present_string")]
    sid: Option<String>,
    #[serde(default, deserialize_with = "present_string")]
    sub: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

// RFC 7519 NumericDate permits fractional seconds. Preserve them through expiry checks.
fn numeric_date<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<OffsetDateTime, D::Error> {
    serde_json::Number::deserialize(d)?
        .as_f64()
        .and_then(time::Duration::checked_seconds_f64)
        .and_then(|duration| OffsetDateTime::UNIX_EPOCH.checked_add(duration))
        .ok_or_else(|| serde::de::Error::custom("invalid NumericDate"))
}

// A malformed sid must never turn a session logout into a subject logout.
fn present_string<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    let value = String::deserialize(d)?;
    if value.trim().is_empty() {
        return Err(serde::de::Error::custom("empty identifier"));
    }
    Ok(Some(value))
}

struct SignedLogout<'a> {
    message: &'a str,
    signature: Vec<u8>,
    header: Header,
    claims: Claims,
}

impl<'a> SignedLogout<'a> {
    fn parse(token: &'a str, client_id: &str, other_audiences: &[String], now: OffsetDateTime) -> Option<Self> {
        let (message, encoded_signature) = token.rsplit_once('.')?;
        let (header, payload) = message.split_once('.')?;
        let signature = URL_SAFE_NO_PAD.decode_to_vec(encoded_signature).ok()?;
        let header: Header = serde_json::from_slice(&URL_SAFE_NO_PAD.decode_to_vec(header).ok()?).ok()?;
        if signature.is_empty()
            || !is_provider_signature(&header.alg)
            || header.extra.contains_key("crit")
            || header.extra.contains_key("b64")
            || header.typ.as_ref().is_some_and(|typ| {
                // RFC 7515 §4.1.9 permits omitting the application/ prefix.
                !["logout+jwt", "application/logout+jwt", "jwt", "application/jwt"]
                    .iter()
                    .any(|allowed| typ.eq_ignore_ascii_case(allowed))
            })
        {
            return None;
        }
        let claims: Claims = serde_json::from_slice(&URL_SAFE_NO_PAD.decode_to_vec(payload).ok()?).ok()?;
        let addressed = match &claims.aud {
            Value::String(aud) => aud == client_id,
            Value::Array(aud) => {
                aud.iter().any(|item| item == client_id)
                    && aud.iter().all(|item| {
                        item.as_str()
                            .is_some_and(|a| a == client_id || trusted_aud(other_audiences, a))
                    })
            }
            _ => false,
        };
        if !addressed
            || claims.iat <= OffsetDateTime::UNIX_EPOCH
            || claims.iat > now + time::Duration::seconds(CLOCK_SKEW)
            || claims.exp <= now
            || claims.exp <= claims.iat
            || claims.jti.trim().is_empty()
            || claims.extra.contains_key("nonce")
            || !claims.events.get(EVENT).is_some_and(Value::is_object)
            || (claims.sid.is_none() && claims.sub.is_none())
        {
            return None;
        }
        Some(Self {
            message,
            signature,
            header,
            claims,
        })
    }

    // Only signature failures should trigger a refresh. The provider runtime
    // serializes discovery and bounds retries across callers.
    fn verify(&self, state: &ProviderState) -> Result<bool> {
        let metadata = state.metadata.console().map_err(|_| invalid())?;
        if self.claims.iss != metadata.issuer().as_str()
            || !metadata.id_token_signing_alg_values_supported().contains(&self.header.alg)
        {
            return Err(invalid());
        }
        Ok(metadata.jwks().keys().iter().any(|key| {
            self.header
                .kid
                .as_ref()
                .is_none_or(|kid| key.key_id().is_some_and(|id| id.as_str() == kid))
                && key
                    .verify_signature(&self.header.alg, self.message.as_bytes(), &self.signature)
                    .is_ok()
        }))
    }
}

fn invalid() -> FederationError {
    FederationError::Logout("invalid logout token".into())
}

impl OidcSys {
    pub(super) async fn verify_logout_token(&self, provider_id: &str, token: &str) -> Result<VerifiedLogout> {
        let config = self
            .get_provider_config(provider_id)
            .filter(|config| config.enabled)
            .ok_or_else(invalid)?;
        let signed = SignedLogout::parse(token, &config.client_id, &config.other_audiences, OffsetDateTime::now_utc())
            .ok_or_else(invalid)?;
        let state = self
            .provider_runtime
            .ensure_provider_state(provider_id, config)
            .await
            .map_err(|_| invalid())?;
        if !signed.verify(&state)? {
            let refreshed = self
                .provider_runtime
                .refresh_provider_state(provider_id, config)
                .await
                .map_err(|_| invalid())?;
            if !signed.verify(&refreshed)? {
                return Err(invalid());
            }
        }
        let claims = signed.claims;
        Ok(VerifiedLogout {
            provider_id: provider_id.to_owned(),
            issuer: claims.iss,
            client_id: config.client_id.clone(),
            subject: claims.sub,
            sid: claims.sid,
            issued_at: claims.iat.unix_timestamp(),
            expires_at: claims.exp,
            jti: claims.jti,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oidc::{
        provider::{ProviderRuntime, discover_provider},
        state::OidcStateStore,
        test_support::*,
        transport::ReqwestHttpClient,
    };
    use jsonwebtoken::{Algorithm, encode};
    use rustfs_utils::egress::OutboundPolicy;
    use serde_json::json;
    use std::collections::HashMap;

    fn claims(issuer: &str, now: i64) -> Value {
        json!({"iss":issuer, "aud":"rustfs-oidc-test", "iat":now, "exp":now + 120, "jti":"event",
            "events":{(EVENT):{}}, "sid":"browser"})
    }

    fn compact(header: Value, claims: Value) -> String {
        format!(
            "{}.{}.AQ",
            URL_SAFE_NO_PAD.encode_to_string(header.to_string()),
            URL_SAFE_NO_PAD.encode_to_string(claims.to_string())
        )
    }

    #[test]
    fn logout_profile_rejects_malformed_tokens_before_discovery() {
        let valid = claims("issuer", 100);
        let header = json!({"alg":"ES256","typ":"logout+jwt"});
        let accepts = |header, payload| {
            SignedLogout::parse(
                &compact(header, payload),
                "rustfs-oidc-test",
                &[],
                OffsetDateTime::from_unix_timestamp(100).unwrap(),
            )
            .is_some()
        };
        for typ in ["logout+jwt", "application/logout+jwt", "JWT", "Application/JWT"] {
            assert!(accepts(json!({"alg":"ES256", "typ":typ}), valid.clone()), "{typ}");
        }
        for key in ["iss", "aud", "iat", "exp", "events", "jti", "sid"] {
            let mut payload = valid.clone();
            payload.as_object_mut().unwrap().remove(key);
            assert!(!accepts(header.clone(), payload), "missing {key}");
        }
        for (key, bad) in [
            ("nonce", Value::Null),
            ("nonce", json!("login")),
            ("exp", json!(100)),
            ("iat", json!(161)),
            ("jti", json!(" ")),
            ("events", json!({})),
            ("events", json!({(EVENT):null})),
            ("aud", json!("other")),
            ("aud", json!(["rustfs-oidc-test", 1])),
            ("sid", json!("")),
            ("sid", Value::Null),
            ("sub", json!(false)),
        ] {
            let mut payload = valid.clone();
            payload["sub"] = json!("subject");
            payload[key] = bad;
            assert!(!accepts(header.clone(), payload), "invalid {key}");
        }
        for bad in [
            json!({"alg":"none"}),
            json!({"alg":"HS256"}),
            json!({"alg":"ES256","typ":"at+jwt"}),
            json!({"alg":"ES256","typ":"application/at+jwt"}),
            json!({"alg":"ES256","typ":"text/logout+jwt"}),
            json!({"alg":"ES256","crit":["custom"]}),
            json!({"alg":"ES256","kid":null}),
        ] {
            assert!(!accepts(bad, valid.clone()));
        }
    }

    #[test]
    fn logout_accepts_fractional_numeric_dates_and_checks_exact_expiration() {
        let now = OffsetDateTime::from_unix_timestamp(100).unwrap() + time::Duration::milliseconds(500);
        let mut payload = claims("issuer", 100);
        payload["iat"] = json!(100.25);
        payload["exp"] = json!(100.75);
        let accepts =
            |payload| SignedLogout::parse(&compact(json!({"alg":"ES256"}), payload), "rustfs-oidc-test", &[], now).is_some();
        assert!(accepts(payload.clone()));
        for invalid in [json!(100.5), json!("101"), json!(1e100), json!(false)] {
            payload["exp"] = invalid;
            assert!(!accepts(payload.clone()));
        }
    }

    proptest::proptest! {
        #[test]
        fn logout_numeric_dates_reject_non_numbers_or_out_of_range_seconds(
            seconds in proptest::prelude::any::<i64>()
        ) {
            let mut payload = claims("issuer", 100);
            payload["exp"] = json!(seconds);
            let parsed = serde_json::from_value::<Claims>(payload.clone());
            proptest::prop_assert_eq!(parsed.is_ok(), OffsetDateTime::from_unix_timestamp(seconds).is_ok());
            payload["exp"] = json!(seconds.to_string());
            proptest::prop_assert!(serde_json::from_value::<Claims>(payload).is_err());
        }

        #[test]
        fn malformed_logout_never_acquires_a_subject_fallback(sid in "\\s{0,20}") {
            let mut payload = claims("issuer", 100);
            payload["sub"] = json!("subject");
            payload["sid"] = json!(sid);
            let token = compact(json!({"alg":"RS256"}), payload);
            proptest::prop_assert!(SignedLogout::parse(&token, "rustfs-oidc-test", &[], OffsetDateTime::from_unix_timestamp(100).unwrap()).is_none());
        }
    }

    #[tokio::test]
    async fn logout_verifies_rotated_keys_and_binds_provider_issuer_and_client() {
        let (old_key, initial) = oidc_es256_key_and_jwk("old");
        let (key, rotated) = oidc_es256_key_and_jwk("new");
        let (base, server) = start_mock_oidc_discovery_server_with_jwks(
            |base| (base.into(), format!("{base}/jwks"), "/jwks".into()),
            4,
            "ES256",
            false,
            move |n| json!({"keys":[if n == 0 { &initial } else { &rotated }]}).to_string(),
        )
        .unwrap();
        let mut config = build_mocked_oidc_provider_config("default", &base);
        config.other_audiences = vec!["other".into()];
        let http = ReqwestHttpClient::with_policy(OutboundPolicy::from_allowed_origins(&base).unwrap());
        let state = discover_provider(&config, &http).await.unwrap();
        let sys = OidcSys {
            configs: HashMap::from([(config.id.clone(), test_sourced_config(config.clone()))]),
            provider_runtime: ProviderRuntime::new(http, HashMap::from([(config.id.clone(), state)])),
            state_store: OidcStateStore::new(),
            pending_discovery: Default::default(),
        };
        let mut header = jsonwebtoken::Header::new(Algorithm::ES256);
        header.kid = Some("new".into());
        header.typ = Some("logout+jwt".into());
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let mut payload = claims(&base, now);
        let token = encode(&header, &payload, &key).unwrap();
        assert!(sys.verify_logout_token("unknown", &token).await.is_err());
        let verified = sys.verify_logout_token("default", &token).await.unwrap();
        assert_eq!(verified.sid.as_deref(), Some("browser"));
        assert!(verified.subject.is_none());
        server.join().unwrap();
        let forged = encode(&header, &payload, &old_key).unwrap();
        assert!(sys.verify_logout_token("default", &forged).await.is_err());
        payload.as_object_mut().unwrap().remove("sid");
        payload["sub"] = json!("subject");
        payload["aud"] = json!(["other", config.client_id]);
        let signed = |claims: &Value| encode(&header, claims, &key).unwrap();
        let subject = sys.verify_logout_token("default", &signed(&payload)).await.unwrap();
        assert_eq!(subject.subject.as_deref(), Some("subject"));
        assert!(subject.sid.is_none());
        payload["aud"] = json!([config.client_id, "unlisted"]);
        assert!(sys.verify_logout_token("default", &signed(&payload)).await.is_err());
        payload["aud"] = json!("other");
        assert!(sys.verify_logout_token("default", &signed(&payload)).await.is_err());
        payload["aud"] = json!(config.client_id);
        payload["iss"] = json!(format!("{base}/other"));
        assert!(sys.verify_logout_token("default", &signed(&payload)).await.is_err());
    }
}
