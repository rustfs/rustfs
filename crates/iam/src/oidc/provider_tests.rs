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

use super::*;
use crate::oidc::{runtime::*, state::*, test_support::*, transport::*};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use openidconnect::core::CoreIdToken;
use openidconnect::{IssuerUrl, JsonWebKeySetUrl, Nonce};
use rustfs_utils::egress::{ENV_OUTBOUND_ALLOW_ORIGINS, OutboundPolicy};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use url::Url;

#[test]
fn test_normalize_issuer_matches() {
    let lhs = normalize_issuer("https://idp.example.com/.well-known/openid-configuration/").unwrap();
    let rhs = normalize_issuer("https://idp.example.com/.well-known/openid-configuration").unwrap();
    assert_eq!(lhs, rhs);
    assert_eq!(
        lhs,
        (
            "https".to_string(),
            "idp.example.com".to_string(),
            443,
            "/.well-known/openid-configuration".to_string()
        )
    );
}
#[test]
fn test_normalize_config_url() {
    // --- Well-known suffix stripping ---
    // Bare well-known URL → stripped to just the host
    assert_eq!(
        normalize_config_url("https://idp.example.com/.well-known/openid-configuration").unwrap(),
        "https://idp.example.com"
    );
    // Trailing slash after well-known suffix is also stripped
    assert_eq!(
        normalize_config_url("https://idp.example.com/.well-known/openid-configuration/").unwrap(),
        "https://idp.example.com"
    );
    // Well-known under a sub-path (Keycloak realms)
    assert_eq!(
        normalize_config_url("https://keycloak.example.com/realms/myrealm/.well-known/openid-configuration").unwrap(),
        "https://keycloak.example.com/realms/myrealm"
    );

    // --- Providers WITHOUT trailing slash (Keycloak, Auth0, Okta, Google) ---
    assert_eq!(
        normalize_config_url("https://keycloak.example.com/realms/myrealm").unwrap(),
        "https://keycloak.example.com/realms/myrealm"
    );
    assert_eq!(
        normalize_config_url("https://idp.example.com/custom/realm").unwrap(),
        "https://idp.example.com/custom/realm"
    );

    // --- Providers WITH trailing slash (Authentik) ---
    assert_eq!(
        normalize_config_url("https://auth.example.com/application/o/myapp/").unwrap(),
        "https://auth.example.com/application/o/myapp/"
    );

    // --- Root-level issuer (bare host) ---
    assert_eq!(normalize_config_url("https://idp.example.com").unwrap(), "https://idp.example.com");
    assert_eq!(normalize_config_url("https://idp.example.com/").unwrap(), "https://idp.example.com");

    // --- Custom port ---
    assert_eq!(
        normalize_config_url("https://idp.example.com:8443/auth/realms/test").unwrap(),
        "https://idp.example.com:8443/auth/realms/test"
    );
    assert_eq!(
        normalize_config_url("http://localhost:8080/application/o/app/").unwrap(),
        "http://localhost:8080/application/o/app/"
    );

    // --- Error cases ---
    assert!(normalize_config_url("https://idp.example.com/.well-known/invalid").is_err());
    assert!(normalize_config_url("gopher://idp.example.com").is_err());
    assert!(normalize_config_url("not-a-url").is_err());
}
#[test]
fn test_discovery_url_from_config_url() {
    assert_eq!(
        discovery_url_from_config_url("https://idp.example.com/.well-known/openid-configuration")
            .expect("config URL should parse")
            .as_str(),
        "https://idp.example.com/.well-known/openid-configuration"
    );
    assert_eq!(
        discovery_url_from_config_url("https://idp.example.com/realms/app")
            .expect("issuer URL should derive discovery URL")
            .as_str(),
        "https://idp.example.com/realms/app/.well-known/openid-configuration"
    );
    assert!(discovery_url_from_config_url("https://idp.example.com/.well-known/not-openid").is_err());
}
#[test]
fn test_issuer_candidates() {
    assert_eq!(
        issuer_candidates("https://idp.example.com/realm"),
        vec![
            "https://idp.example.com/realm".to_string(),
            "https://idp.example.com/realm/".to_string()
        ]
    );
    assert_eq!(
        issuer_candidates("https://idp.example.com/realm/"),
        vec![
            "https://idp.example.com/realm/".to_string(),
            "https://idp.example.com/realm".to_string()
        ]
    );
    assert_eq!(
        issuer_candidates("https://idp.example.com"),
        vec!["https://idp.example.com".to_string(), "https://idp.example.com/".to_string()]
    );
}
#[test]
fn workload_metadata_requires_hidden_provider_and_valid_verification_fields() {
    let document = serde_json::json!({
        "issuer": "https://issuer.example.com",
        "jwks_uri": "https://issuer.example.com/jwks",
        "response_types_supported": ["id_token"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["ES256"],
    });
    let parse =
        |value: &serde_json::Value, hidden| DiscoveredProviderMetadata::parse(&serde_json::to_vec(value).unwrap(), hidden);
    let metadata = parse(&document, true).expect("hidden workload metadata should parse");
    assert!(metadata.authorization_endpoint().is_none());
    assert!(metadata.console().err().unwrap().contains("only web identity"));
    assert!(parse(&document, false).err().unwrap().contains("authorization_endpoint"));
    for field in ["issuer", "jwks_uri", "id_token_signing_alg_values_supported"] {
        let mut invalid = document.clone();
        invalid.as_object_mut().unwrap().remove(field);
        assert!(parse(&invalid, true).err().unwrap().contains(field), "missing {field}");
    }
    for endpoint in [serde_json::Value::Null, serde_json::json!(""), serde_json::json!("not a URL")] {
        let mut invalid = document.clone();
        invalid["authorization_endpoint"] = endpoint;
        assert!(parse(&invalid, true).is_err(), "invalid endpoint must not select workload metadata");
    }
    let mut complete = document;
    complete["authorization_endpoint"] = serde_json::json!("https://issuer.example.com/authorize");
    for hidden in [true, false] {
        let metadata = parse(&complete, hidden).expect("full providers keep the existing parser");
        assert!(metadata.console().is_ok());
        assert!(metadata.token_endpoint().is_none(), "token endpoint remains optional");
    }
}
#[test]
fn workload_metadata_rejects_duplicate_fields() {
    for hidden in [false, true] {
        let document = format!(
            r#"{{"issuer":"https://wrong.example.com","issuer":"https://issuer.example.com",{}"jwks_uri":"https://issuer.example.com/jwks","response_types_supported":["id_token"],"subject_types_supported":["public"],"id_token_signing_alg_values_supported":["ES256"]}}"#,
            if hidden {
                ""
            } else {
                r#""authorization_endpoint":"https://issuer.example.com/authorize","#
            },
        );
        let error = DiscoveredProviderMetadata::parse(document.as_bytes(), hidden)
            .err()
            .expect("duplicate issuer must fail");
        assert!(error.contains("duplicate field"), "{error}");
    }
}
#[test]
fn caller_supplied_tokens_cannot_be_signed_with_the_client_secret() {
    let secret = Nonce::new_random().secret().to_string();
    let mut config = build_mocked_oidc_provider_config("workload", "https://issuer.example.com");
    config.client_secret = Some(secret.clone());
    config.other_audiences = vec!["additional-audience".into()];
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let payload = serde_json::json!({
        "iss": config.config_url, "sub": "repo:example/project:ref:refs/heads/main",
        "aud": [config.client_id, "additional-audience"], "iat": now, "exp": now + 300,
    });
    let signed = jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        &payload,
        &EncodingKey::from_secret(secret.as_bytes()).expect("construct test JWT key"),
    )
    .unwrap();
    let token: CoreIdToken = signed.parse().unwrap();
    for workload in [false, true] {
        for (algorithms, accepted) in [
            (serde_json::json!(["RS256", "HS256"]), false),
            (serde_json::json!(["HS256", "unsupported-future-algorithm"]), false),
            (serde_json::json!(["ES256"]), false),
            (serde_json::json!(["unsupported-future-algorithm"]), false),
        ] {
            let mut document = serde_json::json!({
                "issuer": config.config_url, "jwks_uri": "https://issuer.example.com/jwks",
                "response_types_supported": ["id_token"], "subject_types_supported": ["public"],
                "id_token_signing_alg_values_supported": algorithms,
            });
            if !workload {
                document["authorization_endpoint"] = serde_json::json!("https://issuer.example.com/authorize");
            }
            let metadata = DiscoveredProviderMetadata::parse(&serde_json::to_vec(&document).unwrap(), true).unwrap();
            let verifier = metadata
                .verifier(&config)
                .set_other_audience_verifier_fn(|aud| trusted_aud(&config.other_audiences, aud));
            assert_eq!(
                token.claims(&verifier, |_: Option<&Nonce>| Ok(())).is_ok(),
                accepted,
                "workload={workload}, algorithms={algorithms}"
            );
        }
    }
}
#[test]
fn configured_verifier_rejects_malformed_hmac_signature_lengths() {
    let secret = "synthetic-oidc-hmac-regression-secret-0123456789-abcdefghijklmnopqrstuvwxyz";
    let mut config = build_mocked_oidc_provider_config("hmac", "https://issuer.example.com");
    config.client_secret = Some(secret.to_owned());
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let payload = serde_json::json!({
        "iss": config.config_url, "sub": "synthetic-subject", "aud": config.client_id,
        "iat": now, "exp": now + 300, "nonce": "synthetic-nonce",
    });

    for (algorithm, name, signature_length) in [
        (Algorithm::HS256, "HS256", 32),
        (Algorithm::HS384, "HS384", 48),
        (Algorithm::HS512, "HS512", 64),
    ] {
        let signed = jsonwebtoken::encode(
            &Header::new(algorithm),
            &payload,
            &EncodingKey::from_secret(secret.as_bytes()).expect("construct test JWT key"),
        )
        .expect("sign a valid HMAC control token");
        let valid: CoreIdToken = signed.parse().expect("parse valid HMAC token");
        let (signing_input, signature) = signed.rsplit_once('.').expect("JWT signature segment");
        assert_eq!(
            base64_simd::URL_SAFE_NO_PAD
                .decode_to_vec(signature)
                .expect("decode valid signature")
                .len(),
            signature_length
        );

        for workload in [false, true] {
            let mut document = serde_json::json!({
                "issuer": config.config_url, "jwks_uri": "https://issuer.example.com/jwks",
                "response_types_supported": ["id_token"], "subject_types_supported": ["public"],
                "id_token_signing_alg_values_supported": [name],
            });
            if !workload {
                document["authorization_endpoint"] = serde_json::json!("https://issuer.example.com/authorize");
            }
            let metadata = DiscoveredProviderMetadata::parse(&serde_json::to_vec(&document).expect("encode metadata"), true)
                .expect("parse configured provider metadata");
            let verifier = metadata.verifier(&config);
            assert!(
                verify_id_token_claims(&valid, &verifier, |_: Option<&Nonce>| Ok(())).is_err(),
                "caller-supplied HMAC tokens must be rejected"
            );
            // The authorization-code flow obtains tokens directly from the
            // provider and still supports confidential-client verification.
            let verifier = openidconnect::core::CoreIdTokenVerifier::new_confidential_client(
                openidconnect::ClientId::new(config.client_id.clone()),
                openidconnect::ClientSecret::new(secret.to_owned()),
                metadata.issuer().clone(),
                openidconnect::core::CoreJsonWebKeySet::new(vec![]),
            )
            .set_allowed_algs(vec![serde_json::from_value(serde_json::json!(name)).expect("parse signing algorithm")]);
            assert!(
                verify_id_token_claims(&valid, &verifier, |_: Option<&Nonce>| Ok(())).is_ok(),
                "valid {name} token must pass for workload={workload}"
            );
            assert!(verify_id_token_claims(&valid, &verifier, &Nonce::new("synthetic-nonce".into())).is_ok());
            assert!(verify_id_token_claims(&valid, &verifier, &Nonce::new("wrong-nonce".into())).is_err());

            for length in [1, 0, signature_length - 1, signature_length, signature_length + 1, 128] {
                let signature = base64_simd::URL_SAFE_NO_PAD.encode_to_string(vec![0_u8; length]);
                let malformed: CoreIdToken = format!("{signing_input}.{signature}")
                    .parse()
                    .expect("invalid signature length must remain parseable before verification");
                assert!(
                    verify_id_token_claims(&malformed, &verifier, |_: Option<&Nonce>| Ok(())).is_err(),
                    "{name} signature length {length} must return an error for workload={workload}"
                );
                assert!(
                    verify_id_token_claims(&malformed, &verifier, &Nonce::new("synthetic-nonce".into())).is_err(),
                    "{name} signature length {length} must return an error with a nonce for workload={workload}"
                );
            }
            assert!(
                verify_id_token_claims(&valid, &verifier, |_: Option<&Nonce>| Ok(())).is_ok(),
                "invalid inputs must not prevent later valid {name} verification"
            );
        }
    }
}

#[tokio::test]
async fn workload_discovery_stops_after_forbidden_jwks() {
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&requests);
    let (base, handle) = start_mock_oidc_discovery_server_with_jwks(
        |base| (base.to_string(), "http://192.168.65.254:8080/jwks".into(), "/jwks".into()),
        2,
        "ES256",
        true,
        move |_| {
            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            serde_json::json!({"keys": []}).to_string()
        },
    )
    .expect("workload discovery mock must bind");
    let mut config = build_mocked_oidc_provider_config("workload", &base);
    config.hide_from_ui = true;
    let client = ReqwestHttpClient::with_policy(OutboundPolicy::from_allowed_origins(&base).unwrap());
    let error = discover_provider(&config, &client)
        .await
        .err()
        .expect("private JWKS must be blocked");
    assert!(error.starts_with(OIDC_JWKS_BLOCKED_BY_OUTBOUND_POLICY), "{error}");
    handle.join().unwrap();
    assert_eq!(
        requests.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a policy denial must not retry discovery"
    );
}
#[tokio::test]
async fn workload_discovery_verification_and_rotation() {
    for explicit_issuer in [false, true] {
        let (_, initial_jwk) = oidc_es256_key_and_jwk("initial");
        let (key, rotated_jwk) = oidc_es256_key_and_jwk("rotated");
        let initial_jwks = serde_json::json!({"keys": [initial_jwk]}).to_string();
        let rotated_jwks = serde_json::json!({"keys": [rotated_jwk]}).to_string();
        let (base, handle) = start_mock_oidc_discovery_server_with_jwks(
            |base| (base.to_string(), format!("{base}/jwks"), "/jwks".into()),
            4,
            "ES256",
            true,
            move |fetch| {
                if fetch == 0 {
                    initial_jwks.clone()
                } else {
                    rotated_jwks.clone()
                }
            },
        )
        .expect("workload discovery mock must bind");
        let mut config = build_mocked_oidc_provider_config("workload", &base);
        config.hide_from_ui = true;
        if explicit_issuer {
            config.issuer = Some(base.clone());
        }
        let http_client = ReqwestHttpClient::with_policy(OutboundPolicy::from_allowed_origins(&base).unwrap());
        let state = discover_provider(&config, &http_client)
            .await
            .expect("workload discovery must succeed");
        assert!(state.metadata.authorization_endpoint().is_none());
        let sys = OidcSys {
            configs: HashMap::from([(config.id.clone(), test_sourced_config(config.clone()))]),
            provider_runtime: ProviderRuntime::new(http_client, HashMap::from([(config.id.clone(), state)])),
            state_store: OidcStateStore::new(),
            pending_discovery: Default::default(),
        };
        assert!(sys.has_providers());
        assert!(sys.provider_configs().all(|provider| provider.hide_from_ui));
        let error = sys
            .authorize_url(&config.id, "https://console.example.com/callback", None)
            .await
            .unwrap_err();
        assert!(error.contains("only web identity"));
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let payload = serde_json::json!({
            "iss": base, "sub": "system:serviceaccount:default:reader", "aud": [config.client_id],
            "iat": now, "exp": now + 300, "groups": ["readonly"],
            "kubernetes.io": {"namespace": "default", "serviceaccount": {"name": "reader"}},
        });
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some("rotated".into());
        let token = jsonwebtoken::encode(&header, &payload, &key).unwrap();
        let (claims, provider) = sys
            .verify_web_identity_token(&token)
            .await
            .expect("rotation must retain workload discovery support");
        assert_eq!(provider, config.id);
        assert_eq!(claims.sub, "system:serviceaccount:default:reader");
        assert_eq!(claims.groups, ["readonly"]);
        // Repeat after the mock exits: the verified snapshot must be cached.
        handle.join().unwrap();
        assert!(sys.verify_web_identity_token(&token).await.is_ok());
        for (field, value, expected) in [
            ("iss", serde_json::json!("https://wrong.example.com"), "issuer"),
            ("aud", serde_json::json!("wrong-audience"), "audience"),
            ("exp", serde_json::json!(now - 60), "expired"),
        ] {
            let mut invalid = payload.clone();
            invalid[field] = value;
            let token = jsonwebtoken::encode(&header, &invalid, &key).unwrap();
            let error = sys
                .verify_web_identity_token(&token)
                .await
                .expect_err("invalid workload token must fail");
            assert!(error.to_lowercase().contains(expected), "{field}: {error}");
        }
        let (wrong_key, _) = oidc_es256_key_and_jwk("wrong");
        let invalid = jsonwebtoken::encode(&header, &payload, &wrong_key).unwrap();
        let error = sys
            .verify_web_identity_token(&invalid)
            .await
            .expect_err("wrong signature must fail");
        assert!(error.to_lowercase().contains("signature"), "{error}");
        assert!(
            sys.verify_web_identity_token(&token).await.is_ok(),
            "failed refresh must preserve the cached keys"
        );
    }
}
#[tokio::test]
async fn oidc_discovery_accepts_extra_root_ca_for_https_provider() {
    let Some((base, ca_pem, handle)) = start_mock_oidc_tls_discovery_server(
        |base| (format!("{base}/application/o/rustfs"), format!("{base}/jwks"), "/jwks".to_string()),
        4,
    ) else {
        return;
    };
    let config_url = format!("{base}/application/o/rustfs");
    let config = build_mocked_oidc_provider_config("default", &config_url);
    let origin = Url::parse(&config.config_url)
        .expect("mock config_url should parse")
        .origin()
        .ascii_serialization();
    let policy = OutboundPolicy::from_allowed_origins(&origin).expect("loopback TLS origin should be allowed");
    let extra_root_certs =
        parse_oidc_extra_root_certs("test OIDC TLS CA", ca_pem.as_bytes()).expect("test CA bundle should parse");
    let http_client = ReqwestHttpClient::with_policy_and_extra_root_certs(policy, extra_root_certs);

    let state = discover_provider(&config, &http_client)
        .await
        .expect("OIDC discovery should trust the extra root CA");

    assert_eq!(state.metadata.issuer().to_string(), format!("{base}/application/o/rustfs"));
    assert!(handle.join().is_ok());
}
#[tokio::test]
async fn oidc_discovery_refreshes_extra_root_ca_when_generation_changes() {
    let Some((base_a, ca_pem_a, handle_a)) = start_mock_oidc_tls_discovery_server(
        |base| (format!("{base}/application/o/rustfs-a"), format!("{base}/jwks"), "/jwks".to_string()),
        4,
    ) else {
        return;
    };
    let Some((base_b, ca_pem_b, handle_b)) = start_mock_oidc_tls_discovery_server(
        |base| (format!("{base}/application/o/rustfs-b"), format!("{base}/jwks"), "/jwks".to_string()),
        4,
    ) else {
        assert!(handle_a.join().is_ok());
        return;
    };

    let origin_a = Url::parse(&base_a)
        .expect("mock base A should parse")
        .origin()
        .ascii_serialization();
    let origin_b = Url::parse(&base_b)
        .expect("mock base B should parse")
        .origin()
        .ascii_serialization();
    let allowed_origins = format!("{origin_a},{origin_b}");
    let policy = OutboundPolicy::from_allowed_origins(&allowed_origins).expect("loopback TLS origins should be allowed");
    let material = Arc::new(Mutex::new(OidcExtraRootCaMaterial {
        generation: 1,
        root_ca_pem: Some(ca_pem_a.into_bytes()),
    }));
    let provider = OidcExtraRootCaProvider::new({
        let material = material.clone();
        move || {
            let material = material.clone();
            async move {
                material
                    .lock()
                    .map(|material| material.clone())
                    .map_err(|e| format!("test OIDC extra CA material lock poisoned: {e}"))
            }
        }
    });
    let http_client = ReqwestHttpClient::with_policy_and_extra_root_ca_provider(policy, provider);

    let config_a = build_mocked_oidc_provider_config("a", &format!("{base_a}/application/o/rustfs-a"));
    let state_a = discover_provider(&config_a, &http_client)
        .await
        .expect("OIDC discovery should trust initial extra root CA");
    assert_eq!(state_a.metadata.issuer().to_string(), format!("{base_a}/application/o/rustfs-a"));

    {
        let mut material = material
            .lock()
            .expect("test OIDC extra CA material lock should not be poisoned");
        material.generation = 2;
        material.root_ca_pem = Some(ca_pem_b.into_bytes());
    }
    let config_b = build_mocked_oidc_provider_config("b", &format!("{base_b}/application/o/rustfs-b"));
    let state_b = discover_provider(&config_b, &http_client)
        .await
        .expect("OIDC discovery should refresh extra root CA after generation change");

    assert_eq!(state_b.metadata.issuer().to_string(), format!("{base_b}/application/o/rustfs-b"));
    assert!(handle_a.join().is_ok());
    assert!(handle_b.join().is_ok());
}
#[test]
fn test_jwks_url_from_config_url_preserves_unrelated_urls() {
    let issuer = IssuerUrl::new("https://public.example.com/realms/app".to_string()).expect("issuer URL should parse");
    for raw_jwks_url in [
        "https://keys.example.com/jwks",
        "http://public.example.com/realms/app/jwks",
        "https://public.example.com:8443/realms/app/jwks",
        "https://public.example.com/keys/jwks",
        "https://public.example.com/realms/application/jwks",
    ] {
        let jwks_url = JsonWebKeySetUrl::new(raw_jwks_url.to_string()).expect("JWKS URL should parse");

        let resolved =
            jwks_url_from_config_url("http://keycloak.internal/realms/app/.well-known/openid-configuration", &issuer, &jwks_url)
                .expect("JWKS URL should resolve");

        assert_eq!(resolved.as_str(), raw_jwks_url);
    }

    let issuer_root_jwks = JsonWebKeySetUrl::new(issuer.as_str().to_string()).expect("JWKS URL should parse");
    let resolved = jwks_url_from_config_url(
        "http://keycloak.internal/realms/app/.well-known/openid-configuration",
        &issuer,
        &issuer_root_jwks,
    )
    .expect("issuer-root JWKS URL should resolve");
    assert_eq!(resolved.as_str(), "http://keycloak.internal/realms/app");

    let issuer_with_slash =
        IssuerUrl::new("https://public.example.com/realms/app/".to_string()).expect("issuer URL should parse");
    let jwks_url =
        JsonWebKeySetUrl::new("https://public.example.com/realms/app/jwks".to_string()).expect("JWKS URL should parse");
    let resolved = jwks_url_from_config_url(
        "http://keycloak.internal/realms/app/.well-known/openid-configuration",
        &issuer_with_slash,
        &jwks_url,
    )
    .expect("issuer-relative JWKS URL should resolve");
    assert_eq!(resolved.as_str(), "http://keycloak.internal/realms/app/jwks");
}
#[tokio::test]
async fn oidc_discovery_reports_forbidden_outbound_without_retrying() {
    let config_url = "http://192.168.65.254:8080/realms/rustfs/.well-known/openid-configuration";
    let config = build_mocked_oidc_provider_config("default", config_url);
    let http_client = ReqwestHttpClient::with_policy(OutboundPolicy::default());

    let error = match discover_provider(&config, &http_client).await {
        Ok(_) => panic!("private OIDC provider should require an explicit allowlist origin"),
        Err(error) => error,
    };

    assert!(error.contains("OIDC provider discovery blocked by outbound policy"));
    assert!(error.contains(&format!("add http://192.168.65.254:8080 to {ENV_OUTBOUND_ALLOW_ORIGINS}")));
    assert!(!error.contains("discovery failed for all issuer variants"));
}
#[tokio::test]
async fn oidc_explicit_issuer_reports_forbidden_discovery_endpoint() {
    let config_url = "http://192.168.65.254:8080/realms/rustfs/.well-known/openid-configuration";
    let mut config = build_mocked_oidc_provider_config("default", config_url);
    config.issuer = Some("https://idp.example.com/realms/rustfs".to_string());
    let http_client = ReqwestHttpClient::with_policy(OutboundPolicy::default());

    let error = match discover_provider(&config, &http_client).await {
        Ok(_) => panic!("private OIDC provider should require an explicit allowlist origin"),
        Err(error) => error,
    };

    assert!(error.contains("OIDC provider discovery blocked by outbound policy"));
    assert!(error.contains(&format!("add http://192.168.65.254:8080 to {ENV_OUTBOUND_ALLOW_ORIGINS}")));
}
#[tokio::test]
async fn oidc_explicit_issuer_reports_forbidden_jwks_endpoint() {
    let Some((base, handle)) = start_mock_oidc_discovery_server(
        |base| {
            (
                format!("{base}/realms/rustfs"),
                "http://192.168.65.254:8080/realms/rustfs/protocol/openid-connect/certs".to_string(),
                "/unused".to_string(),
            )
        },
        1,
    ) else {
        return;
    };
    let mut config =
        build_mocked_oidc_provider_config("default", &format!("{base}/realms/rustfs/.well-known/openid-configuration"));
    config.issuer = Some(format!("{base}/realms/rustfs"));
    let policy = OutboundPolicy::from_allowed_origins(&base).expect("loopback discovery origin should be allowed");
    let http_client = ReqwestHttpClient::with_policy(policy);

    let error = match discover_provider(&config, &http_client).await {
        Ok(_) => panic!("private JWKS endpoint should require an explicit allowlist origin"),
        Err(error) => error,
    };

    assert!(error.contains("JWKS request blocked by outbound policy"));
    assert!(error.contains(&format!("add http://192.168.65.254:8080 to {ENV_OUTBOUND_ALLOW_ORIGINS}")));
    assert!(handle.join().is_ok());
}
#[tokio::test]
async fn oidc_reqwest_dns_policy_rejection_stays_typed() {
    let calls = Arc::new(AtomicUsize::new(0));
    let config = build_mocked_oidc_provider_config(
        "default",
        "https://keycloak.internal:8443/realms/rustfs/.well-known/openid-configuration",
    );
    let http_client = ReqwestHttpClient::with_policy_and_dns_resolver(
        OutboundPolicy::default(),
        Arc::new(RejectingDnsResolver {
            allow_origin_can_recover: true,
            calls: Some(calls.clone()),
        }),
    );

    let error = match discover_provider(&config, &http_client).await {
        Ok(_) => panic!("private DNS answer should fail discovery"),
        Err(error) => error,
    };

    assert!(error.contains("OIDC provider discovery blocked by outbound policy"));
    assert!(error.contains(&format!("add https://keycloak.internal:8443 to {ENV_OUTBOUND_ALLOW_ORIGINS}")));
    assert_eq!(calls.load(Ordering::Relaxed), 1, "policy rejection must not be retried");
}
#[tokio::test]
async fn oidc_explicit_issuer_preserves_dns_policy_rejection() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut config = build_mocked_oidc_provider_config(
        "default",
        "https://keycloak.internal:8443/realms/rustfs/.well-known/openid-configuration",
    );
    config.issuer = Some("https://idp.example.com/realms/rustfs".to_string());
    let http_client = ReqwestHttpClient::with_policy_and_dns_resolver(
        OutboundPolicy::default(),
        Arc::new(RejectingDnsResolver {
            allow_origin_can_recover: true,
            calls: Some(calls.clone()),
        }),
    );

    let error = match discover_provider(&config, &http_client).await {
        Ok(_) => panic!("private DNS answer should fail discovery"),
        Err(error) => error,
    };

    assert!(error.contains("OIDC provider discovery blocked by outbound policy"));
    assert!(error.contains(&format!("add https://keycloak.internal:8443 to {ENV_OUTBOUND_ALLOW_ORIGINS}")));
    assert_eq!(calls.load(Ordering::Relaxed), 1, "policy rejection must not be retried");
}

#[tokio::test]
#[serial_test::serial]
async fn oidc_discovery_rejects_plaintext_http_for_non_loopback_hosts() {
    let config = build_mocked_oidc_provider_config("default", "http://idp.example.com/.well-known/openid-configuration");
    let http_client = ReqwestHttpClient::with_policy(OutboundPolicy::default());

    let error = match discover_provider(&config, &http_client).await {
        Ok(_) => panic!("plaintext http:// non-loopback OIDC provider must fail closed"),
        Err(error) => error,
    };

    assert!(error.contains("OIDC provider discovery blocked by outbound policy"));
    assert!(error.contains("plaintext http://"));
}

#[tokio::test]
async fn workload_config_validation_reports_absent_console_endpoints() {
    let (base, handle) = start_mock_oidc_discovery_server_with_jwks(
        |base| (base.to_string(), format!("{base}/jwks"), "/jwks".into()),
        2,
        "ES256",
        true,
        |_| serde_json::json!({"keys": []}).to_string(),
    )
    .expect("workload discovery mock must bind");
    let mut config = build_mocked_oidc_provider_config("workload", &base);
    config.hide_from_ui = true;
    // Inferred issuers keep the library's discovery URL construction.
    config.config_url = format!("{base}/.well-known/openid-configuration?ignored=1#ignored");
    let result = validate_mocked_oidc_provider_config(&config)
        .await
        .expect("hidden workload configuration should validate");
    assert_eq!(result.issuer, base);
    assert!(result.authorization_endpoint.is_none());
    assert!(result.token_endpoint.is_none());
    handle.join().unwrap();
}

#[tokio::test]
async fn test_validate_oidc_provider_config_retries_with_issuer_candidates() {
    // Discovery document must advertise the canonical issuer path. The first candidate has no
    // trailing slash; openidconnect rejects issuer mismatch, then the second variant succeeds.
    let Some((base, handle)) = start_mock_oidc_discovery_server(
        |base| (format!("{base}/application/o/rustfs/"), format!("{base}/jwks"), "/jwks".to_string()),
        8,
    ) else {
        return;
    };
    let config_url = format!("{base}/application/o/rustfs");
    let config = build_mocked_oidc_provider_config("default", &config_url);

    let result = validate_mocked_oidc_provider_config(&config).await;

    let validation_result = result.expect("OIDC provider validation should succeed");
    assert_eq!(validation_result.issuer, format!("{base}/application/o/rustfs/"));
    assert!(handle.join().is_ok());
}

#[tokio::test]
async fn test_validate_oidc_provider_config_fetches_issuer_relative_jwks_from_config_url() {
    let Some((base, handle)) = start_mock_oidc_discovery_server(
        |_| {
            (
                "http://127.0.0.1:1/public/realms/app".to_string(),
                "http://127.0.0.1:1/public/realms/app/jwks?version=1".to_string(),
                "/internal/realms/app/jwks?version=1".to_string(),
            )
        },
        2,
    ) else {
        return;
    };
    let mut config =
        build_mocked_oidc_provider_config("default", &format!("{base}/internal/realms/app/.well-known/openid-configuration"));
    config.issuer = Some("http://127.0.0.1:1/public/realms/app".to_string());

    let validation_result = validate_mocked_oidc_provider_config(&config)
        .await
        .expect("OIDC provider validation should succeed");

    assert_eq!(validation_result.issuer, "http://127.0.0.1:1/public/realms/app");
    assert!(handle.join().is_ok());
}

#[tokio::test]
async fn test_validate_oidc_provider_config_rejects_separate_issuer_mismatch() {
    let Some((base, handle)) = start_mock_oidc_discovery_server(
        |base| {
            (
                "https://public.example.com/realms/other".to_string(),
                format!("{base}/jwks"),
                "/jwks".to_string(),
            )
        },
        1,
    ) else {
        return;
    };
    let mut config =
        build_mocked_oidc_provider_config("default", &format!("{base}/internal/realms/app/.well-known/openid-configuration"));
    config.issuer = Some("https://public.example.com/realms/app".to_string());

    let err = validate_mocked_oidc_provider_config(&config)
        .await
        .expect_err("OIDC provider validation should fail");

    assert!(err.contains("unexpected issuer URI"));
    assert!(err.contains("https://public.example.com/realms/app"));
    assert!(handle.join().is_ok());
}

#[tokio::test]
async fn test_validate_oidc_provider_config_returns_detailed_errors() {
    let Some((base, handle)) = start_mock_oidc_discovery_server(
        |base| (format!("{base}/application/o/other"), format!("{base}/jwks"), "/jwks".to_string()),
        8,
    ) else {
        return;
    };
    let config_url = format!("{base}/application/o/rustfs");
    let config = build_mocked_oidc_provider_config("default", &config_url);

    let err = validate_mocked_oidc_provider_config(&config)
        .await
        .expect_err("OIDC provider validation should fail");
    assert!(discovery_error_contains_all_variants(&err, &base));
    assert!(err.contains("issuer '"));
    assert!(err.contains(&format!("issuer '{base}/application/o/rustfs'")));
    assert!(err.contains(&format!("issuer '{base}/application/o/rustfs/'")));
    assert!(handle.join().is_ok());
}

#[tokio::test]
async fn jwks_refresh_is_single_flight_and_survives_request_cancellation() {
    let (initial_key, initial_jwk) = oidc_es256_key_and_jwk("initial");
    let (rotated_key, rotated_jwk) = oidc_es256_key_and_jwk("rotated");
    let (wrong_key, _) = oidc_es256_key_and_jwk("wrong");
    let requests = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let server_requests = Arc::clone(&requests);
    let server_started = Arc::clone(&started);
    let Some((base, server)) = start_mock_oidc_discovery_server_with_jwks(
        |base| (base.to_string(), format!("{base}/jwks"), "/jwks".to_string()),
        6,
        "ES256",
        false,
        move |fetch| {
            let request = server_requests.fetch_add(1, Ordering::SeqCst);
            if request == 2 {
                server_started.notify_one();
                release_rx
                    .recv_timeout(StdDuration::from_secs(5))
                    .expect("release refresh response");
            }
            serde_json::json!({"keys": [if fetch == 0 { &initial_jwk } else { &rotated_jwk }]}).to_string()
        },
    ) else {
        return;
    };
    let mut config = build_mocked_oidc_provider_config("bounded-refresh", &base);
    config.issuer = Some(base.clone());
    let http = ReqwestHttpClient::with_policy(OutboundPolicy::from_allowed_origins(&base).expect("allow test origin"));
    let state = discover_provider(&config, &http).await.expect("initial discovery");
    let sys = Arc::new(OidcSys {
        configs: HashMap::from([(config.id.clone(), test_sourced_config(config.clone()))]),
        provider_runtime: ProviderRuntime::new(http, HashMap::from([(config.id.clone(), state)])),
        state_store: OidcStateStore::new(),
        pending_discovery: Default::default(),
    });
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let payload = serde_json::json!({"iss": base, "sub": "user", "aud": config.client_id, "iat": now, "exp": now + 300});
    let sign = |kid: &str, claims: &serde_json::Value, key: &EncodingKey| {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(kid.to_string());
        jsonwebtoken::encode(&header, claims, key).expect("sign test token")
    };
    for (claim, value) in [
        ("aud", serde_json::json!("wrong-audience")),
        ("exp", serde_json::json!(now - 300)),
    ] {
        let mut invalid = payload.clone();
        invalid[claim] = value;
        assert!(
            sys.verify_web_identity_token(&sign("initial", &invalid, &initial_key))
                .await
                .is_err()
        );
    }
    assert_eq!(requests.load(Ordering::SeqCst), 2, "claim failures cannot refresh signing keys");
    let invalid = sign("rotated", &payload, &wrong_key);
    let attack = {
        let sys = Arc::clone(&sys);
        let invalid = invalid.clone();
        tokio::spawn(async move { sys.verify_web_identity_token(&invalid).await })
    };
    tokio::time::timeout(StdDuration::from_secs(5), started.notified())
        .await
        .expect("refresh started");
    attack.abort();
    assert!(attack.await.expect_err("request canceled").is_cancelled());
    let mut retries = Vec::new();
    for _ in 0..16 {
        let sys = Arc::clone(&sys);
        let invalid = invalid.clone();
        retries.push(tokio::spawn(async move { sys.verify_web_identity_token(&invalid).await }));
    }
    release_tx.send(()).expect("release provider");
    for retry in retries {
        assert!(
            tokio::time::timeout(StdDuration::from_secs(5), retry)
                .await
                .expect("retry timeout")
                .expect("retry join")
                .is_err()
        );
    }
    let rotated = sign("rotated", &payload, &rotated_key);
    sys.verify_web_identity_token(&rotated)
        .await
        .expect("completed refresh must accept rotated keys after the original caller left");
    assert_eq!(requests.load(Ordering::SeqCst), 4, "one discovery/JWKS pair for all rejected tokens");
    sys.provider_runtime
        .refresh_provider_state("independent-provider", &config)
        .await
        .expect("provider cooldowns must be independent");
    assert_eq!(requests.load(Ordering::SeqCst), 6);
    server.join().expect("mock server");
}

#[tokio::test]
async fn jwks_refresh_cools_down_failures_and_recovers_after_the_interval() {
    let (_, initial_jwk) = oidc_es256_key_and_jwk("initial");
    let (_, recovered_jwk) = oidc_es256_key_and_jwk("recovered");
    let requests = Arc::new(AtomicUsize::new(0));
    let server_requests = Arc::clone(&requests);
    let Some((base, server)) = start_mock_oidc_discovery_server_with_jwks(
        |base| (base.to_string(), format!("{base}/jwks"), "/jwks".to_string()),
        6,
        "ES256",
        false,
        move |fetch| {
            server_requests.fetch_add(1, Ordering::SeqCst);
            match fetch {
                0 => serde_json::json!({"keys": [initial_jwk]}).to_string(),
                1 => "invalid JWKS".to_string(),
                _ => serde_json::json!({"keys": [recovered_jwk]}).to_string(),
            }
        },
    ) else {
        return;
    };
    let mut config = build_mocked_oidc_provider_config("recovering-refresh", &base);
    config.issuer = Some(base.clone());
    let http = ReqwestHttpClient::with_policy(OutboundPolicy::from_allowed_origins(&base).expect("allow test origin"));
    let initial = discover_provider(&config, &http).await.expect("initial discovery");
    let runtime = ProviderRuntime::new(http, HashMap::from([(config.id.clone(), initial.clone())]));
    assert!(runtime.refresh_provider_state(&config.id, &config).await.is_err());
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    for _ in 0..8 {
        assert!(runtime.refresh_provider_state(&config.id, &config).await.is_err());
    }
    assert_eq!(requests.load(Ordering::SeqCst), 4, "completed failures also consume a bounded cooldown");
    assert_eq!(
        runtime.get_provider_state(&config.id).expect("cached keys").discovered_at,
        initial.discovered_at
    );
    let refresh = runtime.refreshes.lock().expect("registry")[&config.id].clone();
    refresh.lock().await.as_mut().expect("completed attempt").0 = Instant::now() - OIDC_JWKS_REFRESH_COOLDOWN;
    runtime
        .refresh_provider_state(&config.id, &config)
        .await
        .expect("retry after cooldown");
    assert_eq!(requests.load(Ordering::SeqCst), 6);
    assert!(runtime.get_provider_state(&config.id).expect("recovered keys").discovered_at > initial.discovered_at);
    server.join().expect("mock server");
}

#[test]
fn provider_lookup_by_issuer_is_deterministic_for_duplicate_issuers() {
    fn metadata(issuer: &str) -> DiscoveredProviderMetadata {
        let parsed = serde_json::from_value::<ProviderMetadataWithLogout>(serde_json::json!({
            "issuer": issuer,
            "authorization_endpoint": format!("{issuer}/authorize"),
            "token_endpoint": format!("{issuer}/token"),
            "jwks_uri": format!("{issuer}/jwks"),
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"]
        }))
        .expect("provider metadata parses");
        DiscoveredProviderMetadata::Console(Box::new(parsed))
    }

    let issuer = "https://idp.example.com";
    let mut configs = HashMap::from([
        ("team-b".to_string(), test_sourced_config(test_config("team-b"))),
        ("team-a".to_string(), test_sourced_config(test_config("team-a"))),
    ]);
    let states = HashMap::from([
        (
            "team-b".to_string(),
            ProviderState {
                metadata: metadata(issuer),
                discovered_at: Instant::now(),
            },
        ),
        (
            "team-a".to_string(),
            ProviderState {
                metadata: metadata(issuer),
                discovered_at: Instant::now(),
            },
        ),
    ]);
    let runtime = ProviderRuntime::new(ReqwestHttpClient::with_policy(OutboundPolicy::default()), states);
    for _ in 0..16 {
        let (provider_id, _, _) = runtime
            .find_provider_by_issuer(&format!("{issuer}/"), &configs)
            .expect("matching issuer resolves");
        assert_eq!(provider_id, "team-a", "duplicate-issuer lookup must be deterministic by provider id");
    }

    configs.insert("default".to_string(), test_sourced_config(test_config("default")));
    let states = HashMap::from([
        (
            "team-a".to_string(),
            ProviderState {
                metadata: metadata(issuer),
                discovered_at: Instant::now(),
            },
        ),
        (
            "default".to_string(),
            ProviderState {
                metadata: metadata(issuer),
                discovered_at: Instant::now(),
            },
        ),
    ]);
    let runtime = ProviderRuntime::new(ReqwestHttpClient::with_policy(OutboundPolicy::default()), states);
    let (provider_id, _, _) = runtime
        .find_provider_by_issuer(issuer, &configs)
        .expect("matching issuer resolves");
    assert_eq!(provider_id, "default", "default provider sorts first deterministically");
}
