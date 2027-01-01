// Copyright 2026 RustFS Team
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

//! End-to-end OIDC browser login (authorization code flow) against a real `rustfs` binary.
//!
//! `oidc_web_identity_e2e_test` covers `AssumeRoleWithWebIdentity`. This module covers the other
//! entry point, the Console login: authorize -> state cookie -> IdP -> callback -> Console session
//! -> logout. The in-process mock IdP enforces client authentication, PKCE, and `redirect_uri`, so
//! a login only succeeds when RustFS sends a correct token request.
//!
//! Every request goes over TCP, so response headers added by a handler but dropped by the server
//! stack fail here (`rustfs/rustfs#10666`: the state cookie was lost and no login could complete).

use crate::common::{RustFSTestEnvironment, admin_ok, build_test_s3_config, init_logging};
use crate::console_smoke_test::wait_for_console_ready;
use crate::oidc_web_identity_e2e_test::Es256Signer;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use base64_simd::URL_SAFE_NO_PAD;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use reqwest::{StatusCode, header};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::convert::Infallible;
use std::error::Error;
use std::sync::{Arc, Mutex};
use time::OffsetDateTime;
use tokio::net::TcpListener;
use url::Url;

type BoxError = Box<dyn Error + Send + Sync>;
type TestResult<T = ()> = Result<T, BoxError>;
type Params = HashMap<String, String>;

const CLIENT_ID: &str = "rustfs-e2e-console";
const CLIENT_SECRET: &str = "rustfs-e2e-console-secret";
const KEY_ID: &str = "e2e-browser-key";
const OIDC_PATH: &str = "/rustfs/admin/v3/oidc";
const STATE_COOKIE: &str = "rustfs_oidc_state";
const TEAM_BUCKET: &str = "oidc-login-team";
const OTHER_BUCKET: &str = "oidc-login-other";
const TEAM_POLICY: &str = "team-readonly";
const OBJECT_KEY: &str = "report.txt";

/// A sign-in the mock IdP approved, waiting for its one-time code to be redeemed.
struct ApprovedLogin {
    request: Params,
    claims: Value,
    signer: Arc<Es256Signer>,
}

struct IdpState {
    issuer: String,
    signer: Arc<Es256Signer>,
    logins: Mutex<HashMap<String, ApprovedLogin>>,
    token_requests: Mutex<Vec<Params>>,
}

impl IdpState {
    fn redeem(&self, form: Params) -> (StatusCode, Value) {
        self.token_requests.lock().expect("token request log").push(form.clone());
        let field = |name: &str| form.get(name).map(String::as_str).unwrap_or_default();
        if field("client_id") != CLIENT_ID || field("client_secret") != CLIENT_SECRET {
            return (StatusCode::UNAUTHORIZED, json!({"error": "invalid_client"}));
        }
        let Some(login) = self.logins.lock().expect("approved logins").remove(field("code")) else {
            return (StatusCode::BAD_REQUEST, json!({"error": "invalid_grant"}));
        };
        let challenge = URL_SAFE_NO_PAD.encode_to_string(Sha256::digest(field("code_verifier").as_bytes()));
        if field("grant_type") != "authorization_code"
            || login.request.get("code_challenge") != Some(&challenge)
            || login.request.get("redirect_uri").map(String::as_str) != Some(field("redirect_uri"))
        {
            return (StatusCode::BAD_REQUEST, json!({"error": "invalid_grant"}));
        }
        match login.signer.sign_jwt(&login.claims) {
            Ok(id_token) => (
                StatusCode::OK,
                json!({"access_token": "e2e-access-token", "token_type": "Bearer", "expires_in": 600, "id_token": id_token}),
            ),
            Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": err.to_string()})),
        }
    }

    async fn respond(&self, request: http::Request<Incoming>) -> (StatusCode, Value) {
        let issuer = &self.issuer;
        match request.uri().path() {
            "/.well-known/openid-configuration" => (
                StatusCode::OK,
                json!({
                    "issuer": issuer,
                    "authorization_endpoint": format!("{issuer}/authorize"),
                    "token_endpoint": format!("{issuer}/token"),
                    "jwks_uri": format!("{issuer}/jwks"),
                    "end_session_endpoint": format!("{issuer}/logout"),
                    "response_types_supported": ["code"],
                    "subject_types_supported": ["public"],
                    "id_token_signing_alg_values_supported": ["ES256"],
                    "token_endpoint_auth_methods_supported": ["client_secret_post"],
                    "code_challenge_methods_supported": ["S256"],
                }),
            ),
            "/jwks" => (StatusCode::OK, json!({"keys": [self.signer.jwk]})),
            "/token" => {
                let Ok(body) = request.into_body().collect().await else {
                    return (StatusCode::BAD_REQUEST, json!({"error": "invalid_request"}));
                };
                match serde_urlencoded::from_bytes(&body.to_bytes()) {
                    Ok(form) => self.redeem(form),
                    Err(_) => (StatusCode::BAD_REQUEST, json!({"error": "invalid_request"})),
                }
            }
            _ => (StatusCode::NOT_FOUND, json!({"error": "not_found"})),
        }
    }
}

struct MockIdp {
    state: Arc<IdpState>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MockIdp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockIdp {
    async fn start() -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let state = Arc::new(IdpState {
            issuer: format!("http://{}", listener.local_addr()?),
            signer: Arc::new(Es256Signer::generate(KEY_ID)?),
            logins: Mutex::default(),
            token_requests: Mutex::default(),
        });
        let server_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = Arc::clone(&server_state);
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        let state = Arc::clone(&state);
                        async move {
                            let (status, body) = state.respond(request).await;
                            let mut response = http::Response::new(Full::new(Bytes::from(body.to_string())));
                            *response.status_mut() = status;
                            response
                                .headers_mut()
                                .insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Ok(Self { state, task })
    }

    /// Approve a sign-in and return its one-time code. `overrides` replaces ID token claims; a
    /// `null` value removes the claim.
    fn approve(&self, login: &PendingLogin, overrides: Value) -> String {
        self.approve_signed_by(login, overrides, Arc::clone(&self.state.signer))
    }

    fn approve_signed_by(&self, login: &PendingLogin, overrides: Value, signer: Arc<Es256Signer>) -> String {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let mut claims = json!({
            "iss": self.state.issuer,
            "sub": "alice",
            "aud": CLIENT_ID,
            "iat": now,
            "exp": now + 600,
            "nonce": login.params.get("nonce"),
            "groups": [TEAM_POLICY],
        });
        for (name, value) in overrides.as_object().into_iter().flatten() {
            claims[name] = value.clone();
        }
        if let Some(claims) = claims.as_object_mut() {
            claims.retain(|_, value| !value.is_null());
        }
        let code = uuid::Uuid::new_v4().to_string();
        self.state.logins.lock().expect("approved logins").insert(
            code.clone(),
            ApprovedLogin {
                request: login.params.clone(),
                claims,
                signer,
            },
        );
        code
    }

    fn token_requests(&self) -> Vec<Params> {
        self.state.token_requests.lock().expect("token request log").clone()
    }
}

/// What a browser holds after following "Login with SSO": the IdP request and the state cookie.
struct PendingLogin {
    params: Params,
    set_cookie: String,
}

impl PendingLogin {
    fn state(&self) -> &str {
        &self.params["state"]
    }

    /// The `name=value` pair a browser would send back, taken from the real `Set-Cookie` header.
    fn cookie(&self) -> &str {
        self.set_cookie.split(';').next().unwrap_or_default()
    }
}

struct LoginHarness {
    env: RustFSTestEnvironment,
    idp: MockIdp,
    browser: reqwest::Client,
    console: String,
}

impl LoginHarness {
    async fn start() -> TestResult<Self> {
        init_logging();
        let idp = MockIdp::start().await?;
        let issuer = idp.state.issuer.clone();
        let mut env = RustFSTestEnvironment::new().await?;
        let console_address = format!("127.0.0.1:{}", RustFSTestEnvironment::find_available_port().await?);
        let console = format!("http://{console_address}");
        let redirect_uri = format!("{console}{OIDC_PATH}/callback/default");
        env.start_rustfs_server_without_cleanup_with_env(&[
            ("RUSTFS_CONSOLE_ENABLE", "true"),
            ("RUSTFS_CONSOLE_ADDRESS", &console_address),
            ("RUSTFS_BROWSER_REDIRECT_URL", &console),
            ("RUSTFS_IDENTITY_OPENID_ENABLE", "on"),
            ("RUSTFS_IDENTITY_OPENID_CONFIG_URL", &issuer),
            ("RUSTFS_IDENTITY_OPENID_CLIENT_ID", CLIENT_ID),
            ("RUSTFS_IDENTITY_OPENID_CLIENT_SECRET", CLIENT_SECRET),
            ("RUSTFS_IDENTITY_OPENID_SCOPES", "openid,profile,email"),
            ("RUSTFS_IDENTITY_OPENID_GROUPS_CLAIM", "groups"),
            ("RUSTFS_IDENTITY_OPENID_REDIRECT_URI", &redirect_uri),
            ("RUSTFS_OUTBOUND_ALLOW_ORIGINS", &issuer),
            ("NO_PROXY", "127.0.0.1,localhost"),
            ("no_proxy", "127.0.0.1,localhost"),
        ])
        .await?;
        wait_for_console_ready(&console).await?;

        let harness = Self {
            env,
            idp,
            browser: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            console,
        };
        harness.put_read_only_policy(TEAM_BUCKET).await?;
        Ok(harness)
    }

    /// Point [`TEAM_POLICY`] at `bucket`, replacing any previous definition.
    async fn put_read_only_policy(&self, bucket: &str) -> TestResult {
        let document = json!({
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [format!("arn:aws:s3:::{bucket}")]},
                {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": [format!("arn:aws:s3:::{bucket}/*")]}
            ]
        });
        // This suite exercises the historical browser flow on both listeners.
        admin_ok(
            &self.env,
            http::Method::PUT,
            &format!("/rustfs/admin/v3/add-canned-policy?name={TEAM_POLICY}"),
            Some(document.to_string()),
        )
        .await?;
        Ok(())
    }

    async fn seed_buckets(&self) -> TestResult {
        let root = self.env.create_s3_client();
        for bucket in [TEAM_BUCKET, OTHER_BUCKET] {
            root.create_bucket().bucket(bucket).send().await?;
            root.put_object()
                .bucket(bucket)
                .key(OBJECT_KEY)
                .body(ByteStream::from_static(b"data"))
                .send()
                .await?;
        }
        Ok(())
    }

    async fn begin_login(&self) -> TestResult<PendingLogin> {
        self.begin_login_at(&self.console).await
    }

    async fn begin_login_at(&self, listener: &str) -> TestResult<PendingLogin> {
        let response = self
            .browser
            .get(format!("{listener}{OIDC_PATH}/authorize/default"))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::FOUND, "authorize must redirect to the IdP");
        let set_cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .ok_or("authorize response lost the state cookie; no browser could complete this login")?
            .to_str()?
            .to_string();
        let location = location(&response)?;
        assert!(
            location
                .as_str()
                .starts_with(&format!("{}/authorize?", self.idp.state.issuer)),
            "authorize must redirect to the discovered endpoint"
        );
        Ok(PendingLogin {
            params: location.query_pairs().into_owned().collect(),
            set_cookie,
        })
    }

    async fn callback(&self, code: &str, state: &str, cookie: Option<&str>) -> TestResult<reqwest::Response> {
        let mut url = Url::parse(&format!("{}{OIDC_PATH}/callback/default", self.console))?;
        url.query_pairs_mut().append_pair("code", code).append_pair("state", state);
        let mut request = self.browser.get(url);
        if let Some(cookie) = cookie {
            request = request.header(header::COOKIE, cookie);
        }
        Ok(request.send().await?)
    }

    /// Run a whole login whose ID token carries `overrides`.
    async fn login(&self, overrides: Value) -> TestResult<reqwest::Response> {
        let login = self.begin_login().await?;
        let code = self.idp.approve(&login, overrides);
        self.callback(&code, login.state(), Some(login.cookie())).await
    }

    fn s3_client(&self, session: &Params) -> S3Client {
        S3Client::from_conf(build_test_s3_config(
            &self.env.url,
            &session["accessKey"],
            &session["secretKey"],
            Some(&session["sessionToken"]),
            "e2e-oidc-browser-login",
        ))
    }
}

fn location(response: &reqwest::Response) -> TestResult<Url> {
    let value = response
        .headers()
        .get(header::LOCATION)
        .ok_or("redirect without a Location header")?;
    Ok(Url::parse(value.to_str()?)?)
}

/// Assert a successful callback and return the session handed to the Console in the fragment.
fn console_session(response: &reqwest::Response, context: &str) -> TestResult<Params> {
    assert_eq!(response.status(), StatusCode::FOUND, "{context}: callback must redirect to the Console");
    let url = location(response)?;
    assert_eq!(url.query(), None, "{context}: credentials must stay out of the query string");
    let session: Params = serde_urlencoded::from_str(url.fragment().unwrap_or_default())?;
    for field in ["accessKey", "secretKey", "sessionToken", "expiration", "logoutToken"] {
        assert!(session.get(field).is_some_and(|value| !value.is_empty()), "{context}: missing {field}");
    }
    Ok(session)
}

/// Assert that a callback was refused with `status` and handed out no session. Returns the error body.
async fn assert_login_refused(response: reqwest::Response, status: StatusCode, context: &str) -> TestResult<String> {
    assert_eq!(response.status(), status, "{context}: unexpected status");
    assert!(
        !response.headers().contains_key(header::LOCATION),
        "{context}: a refused login must not redirect"
    );
    let body = response.text().await?;
    for leak in ["accessKey", "sessionToken", CLIENT_SECRET] {
        assert!(!body.contains(leak), "{context}: response exposes {leak}");
    }
    Ok(body)
}

fn assert_access_denied<T: std::fmt::Debug, E: ProvideErrorMetadata + std::fmt::Debug>(
    result: Result<T, SdkError<E>>,
    context: &str,
) {
    let err = result.expect_err(context);
    assert_eq!(err.code(), Some("AccessDenied"), "{context}: got {err:?}");
}

/// The whole journey: login, least-privilege access, live policy change, logout.
#[tokio::test]
async fn browser_login_issues_a_policy_scoped_session_and_logs_out() -> TestResult {
    let harness = LoginHarness::start().await?;
    harness.seed_buckets().await?;

    let login = harness.begin_login().await?;
    let callback_path = format!("{OIDC_PATH}/callback/default");
    let callback_url = format!("{}{callback_path}", harness.console);
    assert_eq!(login.cookie(), format!("{STATE_COOKIE}={}", login.state()));
    for attribute in ["HttpOnly", "SameSite=Lax", &format!("Path={callback_path}")] {
        assert!(
            login.set_cookie.split("; ").any(|part| part == attribute),
            "state cookie must carry {attribute}"
        );
    }
    assert_eq!(login.params["response_type"], "code");
    assert_eq!(login.params["client_id"], CLIENT_ID);
    assert_eq!(login.params["redirect_uri"], callback_url);
    assert_eq!(login.params["code_challenge_method"], "S256");
    assert!(login.params["scope"].split(' ').any(|scope| scope == "openid"));

    let code = harness.idp.approve(&login, json!({}));
    let response = harness.callback(&code, login.state(), Some(login.cookie())).await?;
    let cleared = response
        .headers()
        .get(header::SET_COOKIE)
        .ok_or("a completed login must clear the state cookie")?
        .to_str()?;
    assert!(cleared.starts_with(&format!("{STATE_COOKIE}=;")) && cleared.contains("Max-Age=0"));
    assert!(
        location(&response)?
            .as_str()
            .starts_with(&format!("{}/rustfs/console/auth/oidc-callback/#", harness.console)),
        "credentials must only be handed to the Console callback page"
    );
    let session = console_session(&response, "valid login")?;

    let user = harness.s3_client(&session);
    user.get_object().bucket(TEAM_BUCKET).key(OBJECT_KEY).send().await?;
    let visible = user.list_buckets().send().await?;
    assert_eq!(
        visible
            .buckets()
            .iter()
            .filter_map(|bucket| bucket.name())
            .collect::<Vec<_>>(),
        [TEAM_BUCKET],
        "the session must only see buckets its policy names"
    );
    assert_access_denied(
        user.put_object().bucket(TEAM_BUCKET).key("new.txt").send().await,
        "write with a read-only policy",
    );
    assert_access_denied(
        user.get_object().bucket(OTHER_BUCKET).key(OBJECT_KEY).send().await,
        "read outside the policy",
    );

    // Permissions follow the current policy document, not a copy taken at login.
    harness.put_read_only_policy(OTHER_BUCKET).await?;
    assert_access_denied(
        user.get_object().bucket(TEAM_BUCKET).key(OBJECT_KEY).send().await,
        "read after the policy stopped granting the bucket",
    );
    user.get_object().bucket(OTHER_BUCKET).key(OBJECT_KEY).send().await?;

    let mut logout = Url::parse(&format!("{}{OIDC_PATH}/logout", harness.console))?;
    logout.query_pairs_mut().append_pair("logout_token", &session["logoutToken"]);
    let console_login = format!("{}/rustfs/console/auth/login", harness.console);
    let first = location(&harness.browser.get(logout.clone()).send().await?)?;
    assert!(first.as_str().starts_with(&format!("{}/logout?", harness.idp.state.issuer)));
    let params: Params = first.query_pairs().into_owned().collect();
    assert_eq!(params["client_id"], CLIENT_ID);
    assert_eq!(params["post_logout_redirect_uri"], console_login);
    assert!(!params["id_token_hint"].is_empty());
    let replay = location(&harness.browser.get(logout).send().await?)?;
    assert_eq!(replay.as_str(), console_login, "a logout token must be single-use");
    Ok(())
}

/// Login CSRF and replay: a callback is only accepted from the browser that started it, once.
#[tokio::test]
async fn browser_login_callback_is_bound_to_its_browser_and_single_use() -> TestResult {
    let harness = LoginHarness::start().await?;

    // The S3 listener serves the same routes and must bind the browser as well.
    harness.begin_login_at(&harness.env.url).await?;

    let victim = harness.begin_login().await?;
    let attacker = harness.begin_login().await?;
    let code = harness.idp.approve(&victim, json!({}));
    for (context, cookie) in [("no state cookie", None), ("another login's cookie", Some(attacker.cookie()))] {
        let response = harness.callback(&code, victim.state(), cookie).await?;
        assert_login_refused(response, StatusCode::FORBIDDEN, context).await?;
    }
    assert!(
        harness.idp.token_requests().is_empty(),
        "a refused browser must not cause a token request"
    );

    // The refused attempts must not have consumed the victim's pending login.
    let response = harness.callback(&code, victim.state(), Some(victim.cookie())).await?;
    console_session(&response, "victim login after refused attempts")?;

    let response = harness.callback(&code, victim.state(), Some(victim.cookie())).await?;
    assert_login_refused(response, StatusCode::FORBIDDEN, "replayed callback").await?;
    assert_eq!(harness.idp.token_requests().len(), 1, "a consumed state must not be exchanged again");

    // A code issued for one login must not complete another: PKCE binds it to its own request.
    let (first, second) = (harness.begin_login().await?, harness.begin_login().await?);
    let stolen = harness.idp.approve(&first, json!({}));
    let response = harness.callback(&stolen, second.state(), Some(second.cookie())).await?;
    assert_login_refused(response, StatusCode::FORBIDDEN, "code injected into another login").await?;
    Ok(())
}

/// Each case changes one property of an otherwise valid ID token.
#[tokio::test]
async fn browser_login_rejects_invalid_id_tokens() -> TestResult {
    let harness = LoginHarness::start().await?;
    console_session(&harness.login(json!({})).await?, "unmodified token")?;

    let past = OffsetDateTime::now_utc().unix_timestamp() - 7200;
    for (context, overrides) in [
        ("nonce of another login", json!({"nonce": "not-this-login"})),
        ("missing nonce", json!({"nonce": null})),
        ("other audience", json!({"aud": "another-client"})),
        ("untrusted extra audience", json!({"aud": [CLIENT_ID, "another-client"]})),
        ("other issuer", json!({"iss": "http://127.0.0.1:1"})),
        ("expired", json!({"iat": past, "exp": past + 600})),
        ("missing expiry", json!({"exp": null})),
        ("missing subject", json!({"sub": null})),
    ] {
        assert_login_refused(harness.login(overrides).await?, StatusCode::FORBIDDEN, context).await?;
    }

    // Same key id, different key: only the signature is wrong.
    let login = harness.begin_login().await?;
    let forged = harness
        .idp
        .approve_signed_by(&login, json!({}), Arc::new(Es256Signer::generate(KEY_ID)?));
    let response = harness.callback(&forged, login.state(), Some(login.cookie())).await?;
    assert_login_refused(response, StatusCode::FORBIDDEN, "signature from another key").await?;
    Ok(())
}

/// An authenticated user without a usable policy gets no session.
#[tokio::test]
async fn browser_login_requires_a_mapped_policy() -> TestResult {
    let harness = LoginHarness::start().await?;
    for (context, groups) in [
        ("missing groups", Value::Null),
        ("empty groups", json!([])),
        ("unknown policy", json!(["no-such-policy"])),
        ("group path", json!([format!("/{TEAM_POLICY}")])),
    ] {
        let response = harness.login(json!({"groups": groups})).await?;
        let body = assert_login_refused(response, StatusCode::BAD_REQUEST, context).await?;
        assert!(
            body.contains("OIDC policy mapping did not resolve to current policies"),
            "{context}: unexpected error: {body}"
        );
    }

    let response = harness.login(json!({"groups": ["no-such-policy", TEAM_POLICY]})).await?;
    console_session(&response, "one known policy among unknown groups")?;
    Ok(())
}

/// `redirect_after` must not leave the Console origin.
#[tokio::test]
async fn browser_login_rejects_external_redirect_after() -> TestResult {
    let harness = LoginHarness::start().await?;
    for target in ["https://attacker.example/", "//attacker.example/", "attacker.example"] {
        let mut url = Url::parse(&format!("{}{OIDC_PATH}/authorize/default", harness.console))?;
        url.query_pairs_mut().append_pair("redirect_after", target);
        let response = harness.browser.get(url).send().await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "redirect_after={target}");
        assert!(!response.headers().contains_key(header::LOCATION), "redirect_after={target}");
    }
    Ok(())
}
