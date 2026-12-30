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

//! The control-plane host over a router of probes: which claimed requests reach a handler, with
//! which caller and body, and which are refused before it. Real IAM and the legacy comparison are
//! in `server/http/tests/native_admin_tests/control_plane_tests.rs`.

use super::*;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation as OwnedOperation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::server::gateway_handlers::test_support::{CountedBody, signed_body_request, signed_request_with_headers};
use std::sync::atomic::Ordering;

/// Every request a probe answered: its method, target, caller key, region, service and body.
static SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Probe;

#[async_trait::async_trait]
impl OwnedOperation for Probe {
    async fn call(&self, mut req: AdminRequest, _params: matchit::Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
        let body = req.take_body().store_all_limited(1024).await.unwrap_or_default();
        let seen = format!(
            "{} {} key={:?} region={:?} service={:?} body={:?}",
            req.method(),
            req.uri(),
            req.credentials().map(|credentials| credentials.access_key()),
            req.region(),
            req.service(),
            String::from_utf8_lossy(&body),
        );
        SEEN.lock().expect("probe lock").push(seen);
        Ok(AdminResponse::new(StatusCode::OK, rustfs_s3_types::Body::from("probe")))
    }
}

static PROBE: Probe = Probe;

/// Answers without reading its body, as several admin handlers do.
struct Ignoring;

#[async_trait::async_trait]
impl OwnedOperation for Ignoring {
    async fn call(&self, _req: AdminRequest, _params: matchit::Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
        Ok(AdminResponse::new(StatusCode::NO_CONTENT, rustfs_s3_types::Body::empty()))
    }
}

static IGNORING: Ignoring = Ignoring;

fn host() -> GatewayStack {
    host_with_router(S3Router::new(false))
}

fn host_with_router(mut router: S3Router<AdminOperation>) -> GatewayStack {
    for (method, path) in [
        (Method::GET, "/rustfs/admin/v3/probe"),
        (Method::PUT, "/rustfs/admin/v3/probe"),
        (Method::GET, "?replication-metrics/{bucket}"),
        (Method::PUT, "?replication-reset/{bucket}"),
        (Method::POST, "/"),
        (Method::GET, "/rustfs/admin/v3/object-zip-downloads/{file}"),
        (Method::GET, "/rustfs/admin/v3/oidc/providers"),
        (Method::PUT, "/rustfs/admin/v3/site-replication/peer/bucket-ops"),
    ] {
        router.insert(method, path, AdminOperation(&PROBE)).expect("a probe route");
    }
    router
        .insert(Method::PUT, "/rustfs/admin/v3/ignore", AdminOperation(&IGNORING))
        .expect("an ignoring route");
    let assembly = assembly();
    let iam = Arc::new(ScriptedIam { ready: true });
    super::super::control_plane::assemble(assembly, iam, root().source(), Arc::new(router)).expect("the host assembles")
}

#[tokio::test]
#[serial_test::serial]
async fn oidc_backchannel_logout_reaches_the_form_handler_without_sigv4() {
    let mut router = S3Router::new(false);
    crate::admin::handlers::oidc::register_oidc_route(&mut router).unwrap();
    let stack = super::super::control_plane::assemble(
        assembly(),
        Arc::new(ScriptedIam { ready: true }),
        root().source(),
        Arc::new(router),
    )
    .unwrap();
    for prefix in ["/rustfs/admin/v3", "/minio/admin/v3", "/rustfs/admin/auth/v5"] {
        let path = format!("{prefix}/oidc/backchannel-logout/default");
        for (mime, payload) in [
            ("application/json", "logout_token=invalid".to_string()),
            (
                "application/x-www-form-urlencoded; charset=utf-8",
                "logout_token=one&logout_token=two".to_string(),
            ),
            ("application/x-www-form-urlencoded", "logout_token=invalid".to_string()),
            ("application/x-www-form-urlencoded", "x".repeat(32769)),
        ] {
            let request = super::request(Method::POST, &path)
                .header("content-type", mime)
                .header("content-length", payload.len())
                .body(http_body_util::Full::new(Bytes::from(payload)))
                .unwrap();
            let (status, headers, body) = answer_request_full(&stack, request).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
            assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
            assert!(body.is_empty());
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn set_group_status_raw_and_encoded_queries_dispatch_via_control_plane() {
    let mut router = S3Router::new(false);
    router
        .insert(Method::PUT, "/rustfs/admin/v3/set-group-status", AdminOperation(&PROBE))
        .expect("set-group-status probe route");
    let stack = host_with_router(router);

    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let path = format!("{prefix}/v3/set-group-status");
        for query in [
            "group=ops&status=enabled",
            "group=ops&status=%65nabled",
            "group=ops&status=disabled",
            "group=ops&status=%64isabled",
        ] {
            SEEN.lock().expect("probe lock").clear();
            let (status, _, body) = answer_request(&stack, signed(Method::PUT, &path, query)).await;
            assert_eq!((status, body.as_str()), (StatusCode::OK, "probe"), "{path}?{query}");
            let seen = std::mem::take(&mut *SEEN.lock().expect("probe lock"));
            assert_eq!(seen.len(), 1, "{path}?{query}");
            assert!(seen[0].contains(&format!("{path}?{query}")), "{:?}", seen);
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn only_oidc_redirects_set_and_clear_the_browser_state_cookie() {
    const AUTHORIZE: &str = "/rustfs/admin/v3/oidc/authorize/default";
    const CALLBACK: &str = "/rustfs/admin/v3/oidc/callback/default";
    const SET: &str =
        "rustfs_oidc_state=abc; Path=/rustfs/admin/v3/oidc/callback/default; Max-Age=300; HttpOnly; SameSite=Lax; Secure";
    const CLEAR: &str =
        "rustfs_oidc_state=; Path=/rustfs/admin/v3/oidc/callback/default; Max-Age=0; HttpOnly; SameSite=Lax; Secure";

    struct Redirect;

    #[async_trait::async_trait]
    impl OwnedOperation for Redirect {
        async fn call(&self, req: AdminRequest, _: matchit::Params<'_, '_>) -> rustfs_s3_types::S3Result<AdminResponse> {
            let location = http::HeaderValue::from_static("/login");
            let cookie = http::HeaderValue::from_static(if req.uri().path() == CALLBACK { CLEAR } else { SET });
            if req.uri().path() == "/rustfs/admin/v3/probe" {
                let mut headers = HeaderMap::new();
                headers.insert(http::header::LOCATION, location);
                headers.insert(http::header::SET_COOKIE, cookie);
                return Ok(AdminResponse::with_headers(StatusCode::FOUND, rustfs_s3_types::Body::empty(), headers));
            }
            Ok(AdminResponse::oidc_redirect(location, cookie))
        }
    }

    let mut router = S3Router::new(false);
    for path in [AUTHORIZE, CALLBACK, "/rustfs/admin/v3/probe"] {
        router
            .insert(Method::GET, path, AdminOperation(&Redirect))
            .expect("redirect route");
    }
    let stack = super::super::control_plane::assemble(
        assembly(),
        Arc::new(ScriptedIam { ready: true }),
        root().source(),
        Arc::new(router),
    )
    .expect("redirect host");
    for (request, expected) in [
        (anonymous(Method::GET, AUTHORIZE), Some(SET)),
        (anonymous(Method::GET, CALLBACK), Some(CLEAR)),
        (signed(Method::GET, "/rustfs/admin/v3/probe", ""), None),
    ] {
        let (status, headers, _) = answer_request(&stack, request).await;
        assert_eq!(status, StatusCode::FOUND);
        assert_eq!(headers[http::header::LOCATION], "/login");
        let cookies: Vec<_> = headers.get_all(http::header::SET_COOKIE).iter().collect();
        assert_eq!(cookies, expected.into_iter().collect::<Vec<_>>());
    }
}

fn signed(method: Method, path: &str, query: &str) -> Request<Empty<Bytes>> {
    signed_request(Signed::Header, method, path, query, ROOT_ACCESS_KEY, ROOT_SECRET_KEY)
}

async fn served(request: Request<Empty<Bytes>>) -> ((StatusCode, String), Vec<String>) {
    SEEN.lock().expect("probe lock").clear();
    let (status, _, body) = answer_request(&host(), request).await;
    ((status, body), std::mem::take(&mut *SEEN.lock().expect("probe lock")))
}

fn not_ready_host() -> GatewayStack {
    let mut router = S3Router::new(false);
    router.set_server_ctx(ServerContextSlot::new());
    host_with_router(router)
}

async fn admission_response(stack: GatewayStack, finish: bool) -> (StatusCode, Option<String>) {
    use crate::server::layer::{ExternalRequestContextLayer, RequestLoggingLayer};
    use rustfs_utils::http::headers::REQUEST_ID_HEADER;
    use tower::{Layer, ServiceExt};

    let mut request = signed(Method::GET, "/rustfs/admin/v3/probe", "");
    request
        .headers_mut()
        .insert(REQUEST_ID_HEADER, "audit.contract.503".parse().expect("test id"));
    let peer = "127.0.0.7:7000".parse::<SocketAddr>().expect("test peer");
    request.extensions_mut().insert(Some(RemoteAddr(peer)));
    request.extensions_mut().insert(peer);
    let service = RequestLoggingLayer.layer(tower::service_fn(move |request| {
        let stack = stack.clone();
        async move { Ok::<_, std::convert::Infallible>(stack.call(request).await) }
    }));
    if finish {
        let response = ExternalRequestContextLayer::new(false)
            .layer(service)
            .oneshot(request)
            .await
            .expect("response");
        let id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|header| header.to_str().ok())
            .map(str::to_owned);
        (response.status(), id)
    } else {
        // Drop a real matched decision before the final response boundary can send it.
        (service.oneshot(request).await.expect("inner response").status(), None)
    }
}

#[tokio::test]
#[serial_test::serial]
async fn indeterminate_admission_is_audited_with_the_returned_status_and_id() {
    use crate::server::gateway_stack::indeterminate_audit::TEST_AUDITOR;
    use crate::storage_api::server::http::access::DenialAuditor;

    SEEN.lock().expect("probe lock").clear();
    let entries = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&entries);
    let auditor = DenialAuditor::collecting(10, std::time::Instant::now, move |_, entry| {
        captured.lock().expect("audit entries").push(entry)
    });
    TEST_AUDITOR
        .scope(Arc::new(auditor), async {
            for (stack, expected) in [(not_ready_host(), StatusCode::SERVICE_UNAVAILABLE), (host(), StatusCode::OK)] {
                let (status, id) = admission_response(stack, true).await;
                assert_eq!(status, expected);
                assert_eq!(id.as_deref(), Some("audit.contract.503"));
            }
        })
        .await;
    assert_eq!(
        std::mem::take(&mut *SEEN.lock().expect("probe lock")).len(),
        1,
        "only the ready route dispatched"
    );
    let entries = entries.lock().expect("audit entries");
    let [entry] = entries.as_slice() else {
        panic!("expected one decision audit, got {}", entries.len())
    };
    let entry = serde_json::to_value(entry).expect("audit JSON");
    assert_eq!(entry["tags"]["decision"], "indeterminate");
    assert_eq!(entry["tags"]["denialReason"], "authorization_indeterminate");
    assert_eq!(entry["api"]["status_code"], 503);
    assert_eq!(entry["error"], "ServiceUnavailable");
    assert_eq!(entry["requestID"], "audit.contract.503");
    assert_eq!(entry["requestPath"], "/rustfs/admin/v3/probe");
    assert_eq!(entry["remotehost"], "127.0.0.7");
    assert_eq!(entry["accessKey"], ROOT_ACCESS_KEY);
}

#[tokio::test]
async fn discarded_indeterminate_admission_preserves_suppressed_denials() {
    use crate::server::gateway_stack::indeterminate_audit::TEST_AUDITOR;
    use crate::storage_api::server::http::access::DenialAuditor;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    let seconds = Arc::new(AtomicU64::new(0));
    let clock = Arc::clone(&seconds);
    let start = Instant::now();
    let entries = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&entries);
    let auditor = DenialAuditor::collecting(
        1,
        move || start + Duration::from_secs(clock.load(Ordering::Relaxed)),
        move |_, entry| {
            captured.lock().expect("audit entries").push(entry);
        },
    );
    TEST_AUDITOR
        .scope(Arc::new(auditor), async {
            let host = not_ready_host();
            for (elapsed, finish) in [(0, true), (0, true), (1, false), (1, true)] {
                seconds.store(elapsed, Ordering::Relaxed);
                assert_eq!(admission_response(host.clone(), finish).await.0, StatusCode::SERVICE_UNAVAILABLE);
            }
        })
        .await;
    let entries = entries.lock().expect("audit entries");
    assert_eq!(
        entries.len(),
        2,
        "a discarded decision must leave the refilled token for a completed response"
    );
    let last = serde_json::to_value(&entries[1]).expect("audit JSON");
    assert_eq!(last["tags"]["suppressedDenials"], 1);
}

#[tokio::test]
#[serial_test::serial]
async fn a_signed_claimed_request_reaches_its_route_as_the_signer() {
    for (method, path, query) in [
        (Method::GET, "/rustfs/admin/v3/probe", ""),
        (Method::GET, "/missing-bucket", "replication-metrics="),
        (Method::PUT, "/missing-bucket", "replication-reset="),
    ] {
        let ((status, body), seen) = served(signed(method.clone(), path, query)).await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "probe"), "{method} {path}?{query}");
        assert_eq!(seen.len(), 1, "{method} {path}?{query}");
        assert!(
            seen[0].ends_with(&format!(
                "key=Some({ROOT_ACCESS_KEY:?}) region=Some(\"us-east-1\") service=Some(\"s3\") body=\"\""
            )),
            "{seen:?}"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_signed_body_reaches_the_handler_whole() {
    let request = signed_body_request(
        Method::PUT,
        "/rustfs/admin/v3/probe",
        "",
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        Bytes::from_static(b"{\"a\":1}"),
    );
    SEEN.lock().expect("probe lock").clear();
    let (status, _, _) = answer_request_full(&host(), request).await;
    assert_eq!(status, StatusCode::OK);
    let seen = std::mem::take(&mut *SEEN.lock().expect("probe lock"));
    assert_eq!(seen.len(), 1);
    assert!(seen[0].ends_with("body=\"{\\\"a\\\":1}\""), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_handler_that_never_reads_its_body_is_answered_as_it_answered() {
    let request = signed_body_request(
        Method::PUT,
        "/rustfs/admin/v3/ignore",
        "",
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        Bytes::from_static(b"unread"),
    );
    let (status, _, body) = answer_request_full(&host(), request).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_body_the_signature_does_not_cover_is_refused_before_the_handler_keeps_it() {
    let mut request = signed_body_request(
        Method::PUT,
        "/rustfs/admin/v3/probe",
        "",
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        Bytes::from_static(b"{\"a\":1}"),
    );
    *request.body_mut() = http_body_util::Full::new(Bytes::from_static(b"{\"a\":2}"));
    SEEN.lock().expect("probe lock").clear();
    let (status, _, _) = answer_request_full(&host(), request).await;
    let seen = std::mem::take(&mut *SEEN.lock().expect("probe lock"));
    assert!(!status.is_success(), "a tampered body was answered {status}");
    assert!(seen.iter().all(|seen| !seen.contains("{\\\"a\\\":2}")), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn an_anonymous_admin_or_extension_request_is_refused_before_any_handler() {
    for (method, target) in [
        (Method::GET, "/rustfs/admin/v3/probe"),
        (Method::PUT, "/rustfs/admin/v3/probe"),
        (Method::GET, "/missing-bucket?replication-metrics="),
        (Method::PUT, "/missing-bucket?replication-reset="),
    ] {
        let request = super::request(method.clone(), target)
            .body(Empty::new())
            .expect("static request");
        let ((status, body), seen) = served(request).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {target}");
        assert!(body.contains("<Code>AccessDenied</Code>"), "{method} {target}: {body}");
        assert!(seen.is_empty(), "{method} {target} reached a handler: {seen:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_wrong_signature_is_refused_before_any_handler() {
    for target in ["/rustfs/admin/v3/probe", "/missing-bucket?replication-metrics="] {
        let request = signed_with_a_wrong_signature(super::request(Method::GET, target), ROOT_ACCESS_KEY)
            .body(Empty::new())
            .expect("static request");
        let ((status, body), seen) = served(request).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{target}");
        assert!(body.contains("<Code>SignatureDoesNotMatch</Code>"), "{target}: {body}");
        assert!(seen.is_empty(), "{target}: {seen:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_valid_sigv2_header_is_refused_by_the_admin_rule() {
    let date = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let request = super::request(Method::GET, "/rustfs/admin/v3/probe")
        .header("date", date)
        .body(Empty::new())
        .expect("static request");
    let request = rustfs_signer::try_sign_v2(request, 0, ROOT_ACCESS_KEY, ROOT_SECRET_KEY, false).expect("a SigV2 signature");
    let ((status, body), seen) = served(request).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        refusal(&body),
        (
            "AccessDenied".to_owned(),
            "Header or query Signature Version 4 is required for this operation".to_owned()
        )
    );
    assert!(seen.is_empty(), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn the_anonymous_sts_form_reaches_its_handler_and_another_post_does_not() {
    let form = super::request(Method::POST, "/")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Empty::new())
        .expect("static request");
    let ((status, _), seen) = served(form).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].contains("key=None region=None service=None"), "{seen:?}");

    let plain = super::request(Method::POST, "/").body(Empty::new()).expect("static request");
    let ((status, _), seen) = served(plain).await;
    assert_ne!(status, StatusCode::OK);
    assert!(seen.is_empty(), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_claimed_request_with_no_route_is_answered_without_a_handler() {
    for (signed_request, expected) in [(true, StatusCode::NOT_IMPLEMENTED), (false, StatusCode::FORBIDDEN)] {
        let request = if signed_request {
            signed(Method::GET, "/rustfs/admin/v3/no-such-route", "")
        } else {
            super::request(Method::GET, "/rustfs/admin/v3/no-such-route")
                .body(Empty::new())
                .expect("static request")
        };
        let ((status, _), seen) = served(request).await;
        assert_eq!(status, expected, "signed={signed_request}");
        assert!(seen.is_empty(), "{seen:?}");
    }
}

async fn answer_request_full(
    stack: &GatewayStack,
    request: Request<http_body_util::Full<Bytes>>,
) -> (StatusCode, HeaderMap, String) {
    let response = stack.call(request).await;
    let (parts, body) = response.into_parts();
    let body = body.collect().await.expect("the answer is read").to_bytes();
    (parts.status, parts.headers, String::from_utf8_lossy(&body).into_owned())
}

/// The error code and message of an `<Error>` document.
fn refusal(body: &str) -> (String, String) {
    let field = |name: &str| {
        body.split_once(&format!("<{name}>"))
            .and_then(|(_, rest)| rest.split_once(&format!("</{name}>")))
            .map(|(value, _)| value.to_owned())
            .unwrap_or_default()
    };
    (field("Code"), field("Message"))
}

/// What the host answered `request`, and what the probes saw.
async fn served_body<B>(request: Request<B>) -> ((StatusCode, String), Vec<String>)
where
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    SEEN.lock().expect("probe lock").clear();
    let response = host().call(request).await;
    let (parts, body) = response.into_parts();
    let body = body.collect().await.expect("the answer is read").to_bytes();
    let seen = std::mem::take(&mut *SEEN.lock().expect("probe lock"));
    ((parts.status, String::from_utf8_lossy(&body).into_owned()), seen)
}

/// `request` carrying `size` bytes in a body that declares no length, and the count of the bytes
/// read from it.
fn unsized_body<B>(request: Request<B>, size: usize) -> (Request<CountedBody>, Arc<std::sync::atomic::AtomicUsize>) {
    let (body, taken) = CountedBody::new(size);
    let (mut parts, _) = request.into_parts();
    parts
        .headers
        .insert(http::header::TRANSFER_ENCODING, http::HeaderValue::from_static("chunked"));
    (Request::from_parts(parts, body), taken)
}

const MIB: usize = 1024 * 1024;

/// The admin rule's refusal of an anonymous caller, as legacy RustFS words it.
const ADMIN_RULE_ANONYMOUS: &str = "Signature is required";

/// The gateway floor's refusal of an anonymous caller on an extension row.
const EXTENSION_FLOOR_ANONYMOUS: &str = "the request is not allowed";

fn anonymous(method: Method, target: &str) -> Request<Empty<Bytes>> {
    super::request(method, target).body(Empty::new()).expect("static request")
}

fn sts_form() -> Request<Empty<Bytes>> {
    super::request(Method::POST, "/")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Empty::new())
        .expect("static request")
}

#[tokio::test]
#[serial_test::serial]
async fn an_anonymous_unsized_admin_body_is_refused_before_any_of_it_is_read() {
    // An extension row's floor admits no anonymous caller, so the gateway refuses it before the
    // rule, in its own words.
    for (method, target, message) in [
        (Method::PUT, "/rustfs/admin/v3/probe", ADMIN_RULE_ANONYMOUS),
        (Method::PUT, "/minio/admin/v3/probe", ADMIN_RULE_ANONYMOUS),
        (Method::PUT, "/missing-bucket?replication-reset=", EXTENSION_FLOOR_ANONYMOUS),
    ] {
        let (request, taken) = unsized_body(anonymous(method.clone(), target), 2 * MIB);
        let ((status, body), seen) = served_body(request).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {target}: {body}");
        assert_eq!(refusal(&body), ("AccessDenied".to_owned(), message.to_owned()), "{method} {target}");
        assert_eq!(taken.load(Ordering::SeqCst), 0, "{method} {target}: the body was read");
        assert!(seen.is_empty(), "{method} {target}: {seen:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn an_anonymous_unsized_sts_form_is_read_no_further_than_the_claimed_ceiling() {
    let (request, taken) = unsized_body(sts_form(), 4 * MIB);
    let ((status, body), seen) = served_body(request).await;
    assert!(status.is_client_error(), "{status}: {body}");
    // At most the frame that crossed the ceiling is read past it.
    assert!(
        taken.load(Ordering::SeqCst) <= MIB + 64 * 1024,
        "{} bytes read",
        taken.load(Ordering::SeqCst)
    );
    assert!(seen.is_empty(), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_signed_unsized_admin_body_is_refused_unread_as_legacy_refuses_it() {
    for size in [MIB, 2 * MIB] {
        let (request, taken) = unsized_body(signed(Method::PUT, "/rustfs/admin/v3/probe", ""), size);
        let ((status, body), seen) = served_body(request).await;
        assert_eq!(status, StatusCode::LENGTH_REQUIRED, "{size}: {body}");
        assert_eq!(
            refusal(&body),
            ("MissingContentLength".to_owned(), "missing header: content-length".to_owned()),
            "{size}"
        );
        assert_eq!(taken.load(Ordering::SeqCst), 0, "{size}: the body was read");
        assert!(seen.is_empty(), "{size}: {seen:?}");
    }
}

/// A site-replication peer bucket operation as MinIO's admin client sends it, and every other
/// body-less admin `PUT` or `POST` of that client: header-signed over the SHA-256 of the empty
/// payload, in a chunked transfer of `size` bytes that states no `Content-Length`.
fn minio_peer_bucket_op(size: usize) -> (Request<CountedBody>, Arc<std::sync::atomic::AtomicUsize>) {
    let mut signed = signed_body_request(
        Method::PUT,
        "/minio/admin/v3/site-replication/peer/bucket-ops",
        "api-version=1&bucket=peer-bucket&operation=make-with-versioning",
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        Bytes::new(),
    );
    signed.headers_mut().remove(http::header::CONTENT_LENGTH);
    unsized_body(signed, size)
}

#[tokio::test]
#[serial_test::serial]
async fn a_signed_unsized_admin_request_over_the_empty_payload_digest_reaches_the_handler() {
    let (request, _) = minio_peer_bucket_op(0);
    let ((status, body), seen) = served_body(request).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].starts_with("PUT /minio/admin/v3/site-replication/peer/bucket-ops?"), "{seen:?}");
    assert!(seen[0].contains(&format!("key={:?}", Some(ROOT_ACCESS_KEY))), "{seen:?}");
    assert!(seen[0].ends_with("body=\"\""), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_signed_unsized_admin_body_holding_bytes_under_the_empty_payload_digest_is_refused_at_its_first_frame() {
    let (request, taken) = minio_peer_bucket_op(2 * MIB);
    let ((status, body), seen) = served_body(request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(refusal(&body).0, "IncompleteBody", "{body}");
    assert_eq!(taken.load(Ordering::SeqCst), 64 * 1024, "more than the first frame was read");
    assert!(seen.is_empty(), "{seen:?}");
}

#[tokio::test]
#[serial_test::serial]
async fn a_declared_body_at_the_claimed_ceiling_reaches_the_handler_and_one_byte_more_does_not() {
    for (size, expected) in [(MIB, StatusCode::OK), (MIB + 1, StatusCode::BAD_REQUEST)] {
        let request = signed_body_request(
            Method::PUT,
            "/rustfs/admin/v3/probe",
            "",
            ROOT_ACCESS_KEY,
            ROOT_SECRET_KEY,
            Bytes::from(vec![b'a'; size]),
        );
        let ((status, body), seen) = served_body(request).await;
        assert_eq!(status, expected, "{size}: {body}");
        if expected == StatusCode::OK {
            assert_eq!(seen.len(), 1, "{size}: {seen:?}");
        } else {
            assert_eq!(
                refusal(&body),
                (
                    "EntityTooLarge".to_owned(),
                    "Custom route request body exceeds the configured maximum size.".to_owned()
                )
            );
            assert!(seen.is_empty(), "{size}: {seen:?}");
        }
    }
}

/// `request` with its `Authorization` line sent twice.
fn twice_authorized<B>(mut request: Request<B>) -> Request<B> {
    let authorization = request.headers()[http::header::AUTHORIZATION].clone();
    request.headers_mut().append(http::header::AUTHORIZATION, authorization);
    request
}

#[tokio::test]
#[serial_test::serial]
async fn a_repeated_authorization_is_answered_as_legacy_answers_an_anonymous_caller() {
    for (method, path, query, message) in [
        (Method::GET, "/rustfs/admin/v3/probe", "", ADMIN_RULE_ANONYMOUS),
        (Method::PUT, "/rustfs/admin/v3/probe", "", ADMIN_RULE_ANONYMOUS),
        (Method::GET, "/missing-bucket", "replication-metrics=", EXTENSION_FLOOR_ANONYMOUS),
    ] {
        let ((status, body), seen) = served(twice_authorized(signed(method.clone(), path, query))).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}?{query}: {body}");
        assert_eq!(refusal(&body), ("AccessDenied".to_owned(), message.to_owned()), "{method} {path}?{query}");
        assert!(seen.is_empty(), "{method} {path}?{query}: {seen:?}");
    }
}

/// Builds one anonymous request.
type Anonymous = fn() -> Request<Empty<Bytes>>;

/// A route class the rule admits anonymous callers to, and its anonymous request.
fn anonymous_classes() -> [(&'static str, Anonymous); 3] {
    [
        ("sts form", sts_form),
        ("zip token", || {
            anonymous(Method::GET, "/rustfs/admin/v3/object-zip-downloads/id.zip?token=t")
        }),
        ("oidc providers", || anonymous(Method::GET, "/rustfs/admin/v3/oidc/providers")),
    ]
}

#[tokio::test]
#[serial_test::serial]
async fn each_anonymous_class_reaches_its_handler_as_anonymous() {
    for (class, request) in anonymous_classes() {
        let ((status, body), seen) = served(request()).await;
        assert_eq!(status, StatusCode::OK, "{class}: {body}");
        assert_eq!(seen.len(), 1, "{class}: {seen:?}");
        assert!(seen[0].contains("key=None"), "{class}: {seen:?}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_presented_credential_on_an_anonymous_class_is_never_served_as_anonymous() {
    for (class, request) in anonymous_classes() {
        let (parts, body) = request().into_parts();
        let wrong = signed_with_a_wrong_signature(super::request(parts.method.clone(), &parts.uri.to_string()), ROOT_ACCESS_KEY);
        let mut wrong = wrong.body(Empty::<Bytes>::new()).expect("static request");
        wrong.headers_mut().extend(parts.headers.clone());
        let mut garbage = Request::from_parts(parts.clone(), Empty::<Bytes>::new());
        garbage
            .headers_mut()
            .insert(http::header::AUTHORIZATION, http::HeaderValue::from_static("AWS4-HMAC-SHA256 garbage"));
        let mut token = Request::from_parts(parts, body);
        token
            .headers_mut()
            .insert("x-amz-security-token", http::HeaderValue::from_static("stray-session-token"));
        let mut twice = signed_request_with_headers(
            Signed::Header,
            token.method().clone(),
            token.uri().path(),
            token.uri().query().unwrap_or_default(),
            ROOT_ACCESS_KEY,
            ROOT_SECRET_KEY,
            HeaderMap::new(),
        );
        if let Some(content_type) = token.headers().get(http::header::CONTENT_TYPE) {
            twice.headers_mut().insert(http::header::CONTENT_TYPE, content_type.clone());
        }
        for (variant, request) in [
            ("wrong signature", wrong),
            ("malformed authorization", garbage),
            ("stray session token", token),
            ("repeated authorization", twice_authorized(twice)),
        ] {
            let ((status, body), seen) = served(request).await;
            assert!(status.is_client_error(), "{class} {variant}: {status} {body}");
            assert!(seen.is_empty(), "{class} {variant} was served: {seen:?}");
        }
    }
}

/// GHSA-xm99-m3gq-83g8 on the control-plane host: a signed request replayed with an `x-amz-*`
/// header its signature does not name is refused before any handler, and the same request without
/// the header is served (the control, which proves the refusal is the header's).
#[tokio::test]
#[serial_test::serial]
async fn an_unsigned_amz_header_is_refused_before_any_control_plane_handler() {
    for (path, query) in [("/rustfs/admin/v3/probe", ""), ("/missing-bucket", "replication-metrics=")] {
        let ((status, body), seen) = served(signed(Method::GET, path, query)).await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "probe"), "control {path}?{query}");
        assert_eq!(seen.len(), 1, "the control reached the handler: {path}?{query}");

        for (name, value) in [
            ("x-amz-copy-source", "/private-bucket/source"),
            ("x-amz-meta-user", "mallory"),
        ] {
            let mut request = signed(Method::GET, path, query);
            request.headers_mut().insert(name, http::HeaderValue::from_static(value));
            let ((status, body), seen) = served(request).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{name} {path}?{query}: {body}");
            assert!(body.contains("<Code>AccessDenied</Code>"), "{name} {path}?{query}: {body}");
            assert!(body.contains("not signed"), "{name} {path}?{query}: {body}");
            assert!(seen.is_empty(), "{name} {path}?{query} reached a handler: {seen:?}");
        }
    }
}

const TYPED_ADMIN_USER: &str = "typed-admin-caller";
const TYPED_ADMIN_SECRET: &str = "typed-admin-caller-test-secret";
const TYPED_ADMIN_DENIED_USER: &str = "typed-admin-denied";
const TYPED_ADMIN_DENIED_SECRET: &str = "typed-admin-denied-test-secret";
const TYPED_ADMIN_REPLICATOR_SECRET: &str = "siteReplicatorSecretKeyForTest1234567890";
const TYPED_ADMIN_ALLOWED_BUCKET: &str = "typed-etag-allowed";
const TYPED_ADMIN_DENIED_BUCKET: &str = "typed-etag-denied";

async fn build_typed_admin_fixture() -> (rustfs_test_utils::TestECStoreEnv, GatewayStack) {
    let (env, stack, _) = Box::pin(build_typed_admin_fixture_with_context()).await;
    (env, stack)
}

async fn build_typed_admin_fixture_with_context()
-> (rustfs_test_utils::TestECStoreEnv, GatewayStack, Arc<crate::runtime_sources::AppContext>) {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use crate::runtime_sources::{AppContext, publish_test_app_context};
    use rustfs_iam::store::object::{IAM_CONFIG_PREFIX, ObjectStore};
    use rustfs_iam::store::{Store as _, UserType};
    use rustfs_iam::sys::{NewServiceAccountOpts, SITE_REPLICATOR_SERVICE_ACCOUNT};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use serde_json::json;

    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("typed_admin_routes")
        .disk_count(1)
        .distributed_locks()
        .init_bucket_metadata(true)
        .build()
        .await;
    env.ecstore
        .weak_instance_ctx()
        .upgrade()
        .expect("test instance")
        .set_endpoints(env.endpoint_pools.clone());
    for bucket in [TYPED_ADMIN_ALLOWED_BUCKET, TYPED_ADMIN_DENIED_BUCKET] {
        env.ecstore
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
    }
    ObjectStore::new(env.ecstore.clone())
        .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
        .await
        .expect("IAM format");
    let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.expect("ready IAM");
    for (name, secret) in [
        (TYPED_ADMIN_USER, TYPED_ADMIN_SECRET),
        (TYPED_ADMIN_DENIED_USER, TYPED_ADMIN_DENIED_SECRET),
    ] {
        iam.create_user(
            name,
            &AddOrUpdateUserReq {
                secret_key: secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create caller");
    }
    let policy = Policy::parse_config(
        format!(
            r#"{{"Version":"2012-10-17","Statement":[
                {{"Effect":"Allow","Action":["admin:SiteReplicationRemove","admin:ConfigUpdate"]}},
                {{"Effect":"Deny","Action":"*","Resource":["arn:aws:s3:::{TYPED_ADMIN_DENIED_BUCKET}","arn:aws:s3:::{TYPED_ADMIN_DENIED_BUCKET}/*"]}},
                {{"Effect":"Allow","Action":"s3:GetObject","Resource":["arn:aws:s3:::rustfs/*","arn:aws:s3:::minio/*"]}}
            ]}}"#
        )
        .as_bytes(),
    )
    .expect("caller policy");
    iam.set_policy(TYPED_ADMIN_USER, policy).await.expect("save caller policy");
    iam.policy_db_set(TYPED_ADMIN_USER, UserType::Reg, false, TYPED_ADMIN_USER)
        .await
        .expect("attach caller policy");

    let context = Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam.clone(),
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    ));
    assert!(context.iam().is_ready());
    assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
        access_key: ROOT_ACCESS_KEY.to_owned(),
        secret_key: ROOT_SECRET_KEY.to_owned(),
        status: "on".to_owned(),
        ..Default::default()
    }));
    publish_test_app_context(context.clone());

    let replicator_policy = Policy::parse_config(
        br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:SiteReplicationRemove"}]}"#,
    )
    .expect("replicator policy");
    iam.new_service_account(
        ROOT_ACCESS_KEY,
        None,
        NewServiceAccountOpts {
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_owned(),
            secret_key: TYPED_ADMIN_REPLICATOR_SECRET.to_owned(),
            session_policy: Some(replicator_policy),
            allow_site_replicator_account: true,
            ..Default::default()
        },
    )
    .await
    .expect("create site replicator service account");

    let assembly = assembly();
    assert!(assembly.server_ctx.install(Arc::clone(&context)));
    let router = crate::admin::make_admin_router(false, assembly.server_ctx.clone()).expect("production router");
    let stack = GatewayStack::assemble_control_plane(assembly, Arc::new(router)).expect("control-plane stack");
    (env, stack, context)
}

const SERVER_LICENSE: &str = "/rustfs/admin/v5/serverLicense";
const IMPORT_SERVER_LICENSE: &str = "/rustfs/admin/v5/serverLicense:import";

fn license_import_request(body: Bytes) -> Request<http_body_util::Full<Bytes>> {
    let mut req = signed_body_request(Method::POST, IMPORT_SERVER_LICENSE, "", TYPED_ADMIN_USER, TYPED_ADMIN_SECRET, body);
    req.headers_mut()
        .insert(http::header::CONTENT_TYPE, "application/json".parse().unwrap());
    req
}

async fn assert_server_license_admin_routes(stack: &GatewayStack, deployment: uuid::Uuid) {
    let (status, headers, body) = Box::pin(answer_request(stack, signed(Method::GET, SERVER_LICENSE, ""))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(headers[http::header::CONTENT_TYPE], "application/json");
    assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
    let report = serde_json::from_str::<serde_json::Value>(&body).expect("license report");
    assert_eq!(report["name"], "serverLicense");
    assert_eq!(report["deploymentId"], deployment.to_string());
    assert!(report["licenseId"].is_null());
    assert!(report["planCode"].is_null());
    assert!(report["startsAt"].is_null());
    assert!(report["expiresAt"].is_null());

    let query = signed(Method::GET, SERVER_LICENSE, "unexpected=true");
    assert_eq!(Box::pin(answer_request(stack, query)).await.0, StatusCode::BAD_REQUEST);
    // A caller permitted to import still needs ServerInfo for inspection.
    let read = signed_request(Signed::Header, Method::GET, SERVER_LICENSE, "", TYPED_ADMIN_USER, TYPED_ADMIN_SECRET);
    let (status, _, body) = Box::pin(answer_request(stack, read)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["error"]["status"],
        "PERMISSION_DENIED"
    );

    let unsigned = anonymous(Method::GET, SERVER_LICENSE);
    let (status, _, body) = Box::pin(answer_request(stack, unsigned)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["error"]["status"],
        "UNAUTHENTICATED"
    );

    let denied = signed_body_request(
        Method::POST,
        IMPORT_SERVER_LICENSE,
        "",
        TYPED_ADMIN_DENIED_USER,
        TYPED_ADMIN_DENIED_SECRET,
        Bytes::from_static(b"license"),
    );
    let (body, reads) = CountedBody::new(7);
    let response = Box::pin(stack.call(denied.map(|_| body))).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(reads.load(Ordering::SeqCst), 0, "unauthorized import read a body");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["status"],
        "PERMISSION_DENIED"
    );

    for malformed in [
        Bytes::from_static(br#"{"license":"private","url":"private"}"#),
        Bytes::from_static(br#"{"license":"private","license":"private"}"#),
        Bytes::from_static(br#"["private"]"#),
        Bytes::from(vec![b'a'; crate::license::cluster::MAX_BYTES + 1024]),
    ] {
        let (status, headers, body) = Box::pin(answer_request_full(stack, license_import_request(malformed))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(headers[http::header::CONTENT_TYPE], "application/json");
        assert!(!body.contains("private"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap()["error"]["status"],
            "INVALID_ARGUMENT"
        );
    }

    // The gateway enforces the V5 envelope limit before the JSON decoder runs.
    let oversized = license_import_request(Bytes::from(vec![b'a'; crate::license::cluster::MAX_BYTES + 1025]));
    let (status, headers, body) = Box::pin(answer_request_full(stack, oversized)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["error"]["status"],
        "RESOURCE_EXHAUSTED"
    );
}

async fn assert_typed_admin_permissions_and_etag(stack: &GatewayStack) {
    use serde_json::{Value, json};

    // 1. Subject::Caller self-query on PostV4AccountPermissions (canonical and MinIO alias).
    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let request = signed_body_request(
            Method::POST,
            &format!("{prefix}/v4/account/permissions"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            Bytes::from_static(
                br#"{"checks":[{"id":"capabilities","action":"admin:SiteReplicationRemove"},{"id":"heal","action":"admin:Heal"}]}"#,
            ),
        );
        let (status, _, body) = Box::pin(answer_request_full(stack, request)).await;
        assert_eq!(status, StatusCode::OK, "{prefix}: {body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).expect("permission results"),
            json!({"results":[
                {"id":"capabilities","decision":"allowed"},
                {"id":"heal","decision":"denied"}
            ]})
        );
    }

    // 2. Bucket-scoped ConfigUpdateAdminAction + pre-body IAM denial on Put/Get/DeleteV3BucketEtagByBucket.
    let etag_body = Bytes::from_static(br#"{"algorithm":"xxh3"}"#);
    let unused_delete_body = Bytes::from_static(b"aaaa");
    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let denied_put = signed_body_request(
            Method::PUT,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_DENIED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            etag_body.clone(),
        );
        let (counted_put, put_bytes_read) = CountedBody::new(etag_body.len());
        let response = Box::pin(stack.call(denied_put.map(|_| counted_put))).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{prefix} denied PUT");
        assert_eq!(put_bytes_read.load(Ordering::SeqCst), 0, "{prefix} denied PUT read body");

        let denied_delete = signed_body_request(
            Method::DELETE,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_DENIED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            unused_delete_body.clone(),
        );
        let (counted_delete, delete_bytes_read) = CountedBody::new(unused_delete_body.len());
        let response = Box::pin(stack.call(denied_delete.map(|_| counted_delete))).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{prefix} denied DELETE");
        assert_eq!(delete_bytes_read.load(Ordering::SeqCst), 0, "{prefix} denied DELETE read body");

        // Presigned URL on a privileged native admin route is rejected by the floor before reading.
        let presigned_delete = signed_request(
            Signed::Query,
            Method::DELETE,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_ALLOWED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, _) = Box::pin(answer_request(stack, presigned_delete)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{prefix} presigned native DELETE");

        // Allowed bucket succeeds on PUT, GET, and body-draining DELETE for both prefixes;
        // GET enforces bucket-scoped IAM and the header-only floor.
        let allowed_put = signed_body_request(
            Method::PUT,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_ALLOWED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            etag_body.clone(),
        );
        let (status, _, body) = Box::pin(answer_request_full(stack, allowed_put)).await;
        assert_eq!(status, StatusCode::OK, "{prefix} allowed PUT: {body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).expect("set bucket etag"),
            json!({"bucket": TYPED_ADMIN_ALLOWED_BUCKET, "algorithm": "xxh3"})
        );

        let allowed_get = signed_request(
            Signed::Header,
            Method::GET,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_ALLOWED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, allowed_get)).await;
        assert_eq!(status, StatusCode::OK, "{prefix} allowed GET: {body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).expect("get bucket etag"),
            json!({"bucket": TYPED_ADMIN_ALLOWED_BUCKET, "algorithm": "xxh3"})
        );

        let denied_get = signed_request(
            Signed::Header,
            Method::GET,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_DENIED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, denied_get)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{prefix} denied GET: {body}");

        let presigned_get = signed_request(
            Signed::Query,
            Method::GET,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_ALLOWED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, presigned_get)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{prefix} presigned native GET: {body}");

        let allowed_delete = signed_body_request(
            Method::DELETE,
            &format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_ALLOWED_BUCKET}"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            unused_delete_body.clone(),
        );
        let (counted, bytes_read) = CountedBody::new(unused_delete_body.len());
        let response = Box::pin(stack.call(allowed_delete.map(|_| counted))).await;
        assert_eq!(response.status(), StatusCode::OK, "{prefix} allowed DELETE");
        assert_eq!(bytes_read.load(Ordering::SeqCst), unused_delete_body.len());
        let deleted = response.into_body().collect().await.expect("delete etag body").to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&deleted).expect("deleted bucket etag"),
            json!({"bucket": TYPED_ADMIN_ALLOWED_BUCKET, "algorithm": null})
        );
    }
}

async fn assert_typed_admin_target_replication_and_heal_writes(stack: &GatewayStack) {
    use rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT;

    // 3. Notification target parameter validation runs BEFORE IAM on DeleteV3TargetByTargetTypeByTargetName.
    let unused_delete_body = Bytes::from_static(b"aaaa");
    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let invalid_target = signed_body_request(
            Method::DELETE,
            &format!("{prefix}/v3/target/not-a-supported-target/test-name"),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            unused_delete_body.clone(),
        );
        let (counted_invalid, invalid_read) = CountedBody::new(unused_delete_body.len());
        let response = Box::pin(stack.call(invalid_target.map(|_| counted_invalid))).await;
        let status = response.status();
        let body = String::from_utf8_lossy(&response.into_body().collect().await.expect("error body").to_bytes()).into_owned();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{prefix} invalid target: {body}");
        assert!(body.contains("<Code>InvalidArgument</Code>"), "{prefix} invalid target: {body}");
        assert_eq!(invalid_read.load(Ordering::SeqCst), 0);

        let valid_target_unauth = signed_body_request(
            Method::DELETE,
            &format!("{prefix}/v3/target/{}/test-name", rustfs_config::notify::NOTIFY_WEBHOOK_SUB_SYS),
            "",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
            unused_delete_body.clone(),
        );
        let (counted_unauth, unauth_read) = CountedBody::new(unused_delete_body.len());
        let response = Box::pin(stack.call(valid_target_unauth.map(|_| counted_unauth))).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{prefix} valid target unauthorized");
        assert_eq!(unauth_read.load(Ordering::SeqCst), 0);
    }

    // 4. reject_site_replicator_on_public_admin blocks PutV3SiteReplicationRemoveV2 pre-body,
    // while PutV3SiteReplicationPeerRemoveV2 admits the replicator account and reads its body.
    let removal_payload = Bytes::from_static(b"{}");
    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let public_remove = signed_body_request(
            Method::PUT,
            &format!("{prefix}/v3/site-replication/remove-v2"),
            "",
            SITE_REPLICATOR_SERVICE_ACCOUNT,
            TYPED_ADMIN_REPLICATOR_SECRET,
            removal_payload.clone(),
        );
        let (counted_public, public_read) = CountedBody::new(removal_payload.len());
        let response = Box::pin(stack.call(public_remove.map(|_| counted_public))).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{prefix} public remove-v2");
        assert_eq!(public_read.load(Ordering::SeqCst), 0, "{prefix} public remove-v2 read body");

        let peer_remove = signed_body_request(
            Method::PUT,
            &format!("{prefix}/v3/site-replication/peer/remove-v2"),
            "",
            SITE_REPLICATOR_SERVICE_ACCOUNT,
            TYPED_ADMIN_REPLICATOR_SECRET,
            removal_payload.clone(),
        );
        let (counted_peer, peer_read) = CountedBody::new(removal_payload.len());
        let _response = Box::pin(stack.call(peer_remove.map(|_| counted_peer))).await;
        assert_eq!(peer_read.load(Ordering::SeqCst), removal_payload.len(), "{prefix} peer remove-v2");
    }

    // 5. PostV4HealMrfClusterResponsibilitiesActions denies unauthorized caller pre-body and admits root.
    let heal_payload = Bytes::from_static(b"{}");
    let unauth_heal = signed_body_request(
        Method::POST,
        "/rustfs/admin/v4/heal/mrf/cluster/responsibilities/actions",
        "",
        TYPED_ADMIN_USER,
        TYPED_ADMIN_SECRET,
        heal_payload.clone(),
    );
    let (counted_heal, heal_read) = CountedBody::new(heal_payload.len());
    let response = Box::pin(stack.call(unauth_heal.map(|_| counted_heal))).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(heal_read.load(Ordering::SeqCst), 0);

    let root_heal = signed_body_request(
        Method::POST,
        "/minio/admin/v4/heal/mrf/cluster/responsibilities/actions",
        "",
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        heal_payload.clone(),
    );
    let (counted_root_heal, root_heal_read) = CountedBody::new(heal_payload.len());
    let _response = Box::pin(stack.call(root_heal.map(|_| counted_root_heal))).await;
    assert_eq!(root_heal_read.load(Ordering::SeqCst), heal_payload.len());
}

async fn assert_typed_admin_delete_residue(stack: &GatewayStack) {
    use serde_json::{Value, json};

    let bucket = TYPED_ADMIN_ALLOWED_BUCKET;
    let proof = json!({"bucket": bucket, "object": "key", "pool": 0, "set": 0, "expectedFingerprint": "0".repeat(64)});
    let payload = Bytes::from(proof.to_string());
    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let base = format!("{prefix}/v4/heal/delete-residue");
        for (path, query) in [
            (base.clone(), format!("bucket={bucket}")),
            (format!("{base}/inspect"), format!("bucket={bucket}&object=key&pool=0&set=0")),
        ] {
            let denied = signed_request(Signed::Header, Method::GET, &path, &query, TYPED_ADMIN_USER, TYPED_ADMIN_SECRET);
            let (status, _, body) = Box::pin(answer_request(stack, denied)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{path} unauthorized: {body}");

            let presigned = signed_request(Signed::Query, Method::GET, &path, &query, ROOT_ACCESS_KEY, ROOT_SECRET_KEY);
            let (status, _, body) = Box::pin(answer_request(stack, presigned)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{path} presigned: {body}");

            let (status, _, body) = Box::pin(answer_request(stack, signed(Method::GET, &path, &query))).await;
            assert_eq!(status, StatusCode::OK, "{path} root: {body}");
            let result: Value = serde_json::from_str(&body).expect("delete residue response");
            assert_eq!(result["bucket"], bucket);
            assert_eq!(result["complete"], true);
        }

        let path = format!("{base}/discard");
        let denied = signed_body_request(Method::POST, &path, "", TYPED_ADMIN_USER, TYPED_ADMIN_SECRET, payload.clone());
        let (counted, read) = CountedBody::new(payload.len());
        let response = Box::pin(stack.call(denied.map(|_| counted))).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path} unauthorized");
        assert_eq!(read.load(Ordering::SeqCst), 0, "{path} must authorize before reading the body");

        let root = signed_body_request(Method::POST, &path, "", ROOT_ACCESS_KEY, ROOT_SECRET_KEY, payload.clone());
        let (status, _, body) = Box::pin(answer_request_full(stack, root)).await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{path} unmatched fingerprint: {body}");
    }
}

async fn assert_typed_admin_gets_and_object_lambda_fallback(stack: &GatewayStack) {
    use rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT;
    use serde_json::{Value, json};

    // 6. Mounted GET native routes enforce header-only floor and IAM while Object Lambda (#1577)
    // routes through object_lambda_fallback on overlapping GET paths.
    let expected = json!({"contractVersion":2,"durableCleanup":true});
    for prefix in ["/rustfs/admin", "/minio/admin"] {
        let capabilities_path = format!("{prefix}/v3/site-replication/remove-v2/capabilities");

        let user_capabilities = signed_request(
            Signed::Header,
            Method::GET,
            &capabilities_path,
            "local=true",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, user_capabilities)).await;
        assert_eq!(status, StatusCode::OK, "{capabilities_path} USER: {body}");
        assert_eq!(serde_json::from_str::<Value>(&body).expect("removal capabilities"), expected);

        let replicator_capabilities = signed_request(
            Signed::Header,
            Method::GET,
            &capabilities_path,
            "local=true",
            SITE_REPLICATOR_SERVICE_ACCOUNT,
            TYPED_ADMIN_REPLICATOR_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, replicator_capabilities)).await;
        assert_eq!(status, StatusCode::OK, "{capabilities_path} replicator: {body}");
        assert_eq!(serde_json::from_str::<Value>(&body).expect("replicator removal capabilities"), expected);

        let denied_capabilities = signed_request(
            Signed::Header,
            Method::GET,
            &capabilities_path,
            "local=true",
            TYPED_ADMIN_DENIED_USER,
            TYPED_ADMIN_DENIED_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, denied_capabilities)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{capabilities_path} unauthorized: {body}");

        let presigned_capabilities = signed_request(
            Signed::Query,
            Method::GET,
            &capabilities_path,
            "local=true",
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, presigned_capabilities)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{capabilities_path} presigned: {body}");

        for heal_path in [
            format!("{prefix}/v4/heal/mrf/cluster"),
            format!("{prefix}/v4/heal/mrf/cluster/responsibilities"),
            format!("{prefix}/v4/heal/mrf/cluster/responsibilities/node1/id1"),
        ] {
            let unauth_heal_get =
                signed_request(Signed::Header, Method::GET, &heal_path, "", TYPED_ADMIN_USER, TYPED_ADMIN_SECRET);
            let (status, _, body) = Box::pin(answer_request(stack, unauth_heal_get)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{heal_path} unauthorized: {body}");

            let presigned_heal_get = signed_request(Signed::Query, Method::GET, &heal_path, "", ROOT_ACCESS_KEY, ROOT_SECRET_KEY);
            let (status, _, body) = Box::pin(answer_request(stack, presigned_heal_get)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{heal_path} presigned: {body}");

            let root_heal_get = signed_request(Signed::Header, Method::GET, &heal_path, "", ROOT_ACCESS_KEY, ROOT_SECRET_KEY);
            let (status, _, body) = Box::pin(answer_request(stack, root_heal_get)).await;
            assert_ne!(status, StatusCode::FORBIDDEN, "{heal_path} root must be admitted: {body}");
            assert_ne!(status, StatusCode::UNAUTHORIZED, "{heal_path} root must be admitted: {body}");
        }

        let lambda_query = "lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook";
        let overlapping_paths = [
            capabilities_path.clone(),
            format!("{prefix}/v3/bucket-etag/{TYPED_ADMIN_ALLOWED_BUCKET}"),
            format!("{prefix}/v4/heal/delete-residue"),
            format!("{prefix}/v4/heal/delete-residue/inspect"),
            format!("{prefix}/v4/heal/mrf/cluster"),
            format!("{prefix}/v4/heal/mrf/cluster/responsibilities"),
            format!("{prefix}/v4/heal/mrf/cluster/responsibilities/node1/id1"),
        ];
        for lambda_path in &overlapping_paths {
            for form in [Signed::Header, Signed::Query] {
                let lambda_get =
                    signed_request(form, Method::GET, lambda_path, lambda_query, TYPED_ADMIN_USER, TYPED_ADMIN_SECRET);
                let (status, _, body) = Box::pin(answer_request(stack, lambda_get)).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{lambda_path}?{lambda_query}: {body}");
                assert!(body.contains("<Code>NoSuchBucket</Code>"), "{lambda_path}?{lambda_query}: {body}");
            }
        }

        let encoded_query = "lambda%41rn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook";
        let encoded_get = signed_request(
            Signed::Query,
            Method::GET,
            &capabilities_path,
            encoded_query,
            TYPED_ADMIN_USER,
            TYPED_ADMIN_SECRET,
        );
        let (status, _, body) = Box::pin(answer_request(stack, encoded_get)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{capabilities_path}?{encoded_query}: {body}");
        assert!(
            body.contains("<Code>InvalidArgument</Code>"),
            "{capabilities_path}?{encoded_query}: {body}"
        );
    }
}

#[test]
#[serial_test::serial]
fn typed_admin_routes_enforce_pre_body_iam_target_validation_and_presigned_object_lambda() {
    let handle = std::thread::Builder::new()
        .name("typed-admin-routes".to_string())
        .stack_size(8 * rustfs_config::DEFAULT_THREAD_STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("typed admin test runtime");
            runtime.block_on(typed_admin_routes_enforce_pre_body_iam_target_validation_and_presigned_object_lambda_case());
        })
        .expect("typed admin test thread");
    if let Err(payload) = handle.join() {
        std::panic::resume_unwind(payload);
    }
}

async fn typed_admin_routes_enforce_pre_body_iam_target_validation_and_presigned_object_lambda_case() {
    use rustfs_gateway_dialect_rustfs_admin::native::{extensions, ops as native_ops};

    let (env, stack) = Box::pin(build_typed_admin_fixture()).await;

    // All extension rows and the selected native claimed routes are registered on the primary service,
    // while the companion Object Lambda fallback service omits native claimed routes.
    let fallback = stack.object_lambda_fallback.as_ref().expect("object lambda fallback");
    for row in extensions::control_plane::ROWS {
        assert!(stack.service.operations().any(|registered| registered == row.name), "{}", row.name);
        assert!(fallback.operations().any(|registered| registered == row.name), "fallback {}", row.name);
    }
    let all_native_ops = [
        native_ops::get_v5_server_license::NAME,
        native_ops::post_v5_server_license_import::NAME,
        native_ops::delete_v3_bucket_etag_by_bucket::NAME,
        native_ops::delete_v3_target_by_target_type_by_target_name::NAME,
        native_ops::get_v3_bucket_etag_by_bucket::NAME,
        native_ops::get_v3_storage_units::NAME,
        native_ops::get_v3_site_replication_remove_v2_capabilities::NAME,
        native_ops::get_v4_heal_delete_residue::NAME,
        native_ops::get_v4_heal_delete_residue_inspect::NAME,
        native_ops::get_v4_heal_mrf_cluster::NAME,
        native_ops::get_v4_heal_mrf_cluster_responsibilities::NAME,
        native_ops::get_v4_heal_mrf_cluster_responsibilities_by_node_id_by_id::NAME,
        native_ops::post_v4_account_permissions::NAME,
        native_ops::post_v4_heal_delete_residue_discard::NAME,
        native_ops::post_v4_heal_mrf_cluster_responsibilities_actions::NAME,
        native_ops::put_v3_bucket_etag_by_bucket::NAME,
        native_ops::put_v3_site_replication_peer_remove_v2::NAME,
        native_ops::put_v3_site_replication_remove_v2::NAME,
        native_ops::put_v3_storage_units::NAME,
    ];
    assert_eq!(all_native_ops.len(), 19);
    for mounted in all_native_ops {
        assert!(stack.service.operations().any(|registered| registered == mounted), "{mounted}");
        assert!(
            !fallback.operations().any(|registered| registered == mounted),
            "{mounted} must not be registered on object lambda fallback"
        );
    }

    Box::pin(assert_server_license_admin_routes(&stack, env.ecstore.id)).await;
    Box::pin(assert_typed_admin_permissions_and_etag(&stack)).await;
    Box::pin(assert_typed_admin_target_replication_and_heal_writes(&stack)).await;
    Box::pin(assert_typed_admin_delete_residue(&stack)).await;
    let before = (
        crate::license::has_valid_license(),
        crate::license::license_status(),
        crate::license::ensure_license(),
    );
    Box::pin(crate::license::cluster::with_test_grant(env.ecstore.id, async |grant| {
        let path = SERVER_LICENSE;
        let token = std::str::from_utf8(&grant).expect("license JWT");
        let payload = serde_json::json!({"license":token}).to_string();
        let mut without_type = license_import_request(Bytes::copy_from_slice(payload.as_bytes()));
        without_type.headers_mut().remove(http::header::CONTENT_TYPE);
        assert_eq!(Box::pin(answer_request_full(&stack, without_type)).await.0, StatusCode::BAD_REQUEST);
        let import = license_import_request(payload.into());
        let (status, _, body) = Box::pin(answer_request_full(&stack, import)).await;
        if option_env!("RUSTFS_SERVER_LICENSE_PUBLIC_KEY").is_some() {
            assert!(matches!(status, StatusCode::BAD_REQUEST | StatusCode::SERVICE_UNAVAILABLE));
        } else {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(!body.contains(token));
            let report = serde_json::from_str::<serde_json::Value>(&body).expect("installation report");
            assert_eq!(report["name"], "serverLicense");
            assert_eq!(report["status"], "ACTIVE");
            assert_eq!(report["planCode"], "support-plus");
            assert!(report["startsAt"].is_string());
            assert_eq!(report["deploymentId"], env.ecstore.id.to_string());
            let (status, _, body) = Box::pin(answer_request(&stack, signed(Method::GET, path, ""))).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(serde_json::from_str::<serde_json::Value>(&body).expect("reloaded grant"), report);
        }
    }))
    .await;
    assert_eq!(
        before,
        (
            crate::license::has_valid_license(),
            crate::license::license_status(),
            crate::license::ensure_license()
        )
    );
    // Object Lambda still requires a separate AppAuth license in strict builds.
    let _license = cfg!(feature = "license").then(crate::license::appauth_for_test);
    Box::pin(assert_typed_admin_gets_and_object_lambda_fallback(&stack)).await;
}

#[tokio::test]
async fn pre_install_assembled_admin_and_control_plane_answer_503_not_500() {
    let slot = ServerContextSlot::new();
    let mut not_ready_assembly = assembly();
    not_ready_assembly.server_ctx = Arc::clone(&slot);

    let mut router = S3Router::new(false);
    router.set_server_ctx(Arc::clone(&slot));
    router
        .insert(Method::GET, "/rustfs/admin/v3/pools/list", AdminOperation(&PROBE))
        .expect("pools/list probe route");

    let control_plane =
        GatewayStack::assemble_control_plane(not_ready_assembly.clone(), Arc::new(router)).expect("control plane assembles");
    let (status, _, body) = answer_request(&control_plane, signed(Method::GET, "/rustfs/admin/v3/pools/list", "")).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "pre-install control-plane request must return 503 ServiceUnavailable instead of 500: {body}"
    );
    assert!(body.contains("ServiceUnavailable"), "unexpected body: {body}");

    let admin_stack = GatewayStack::assemble_admin(not_ready_assembly).expect("admin stack assembles");
    let (admin_status, _, admin_body) = answer_request(&admin_stack, signed(Method::GET, "/rustfs/admin/v3/info", "")).await;
    assert_eq!(
        admin_status,
        StatusCode::SERVICE_UNAVAILABLE,
        "pre-install admin info request must return 503 ServiceUnavailable instead of 500: {admin_body}"
    );
}

#[test]
#[serial_test::serial]
fn object_lambda_conditional_304_preserves_utf8_stored_headers() {
    let handle = std::thread::Builder::new()
        .name("object-lambda-304-utf8".to_string())
        .stack_size(8 * rustfs_config::DEFAULT_THREAD_STACK_SIZE)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("object lambda 304 test runtime");
            runtime.block_on(object_lambda_conditional_304_preserves_utf8_stored_headers_case());
        })
        .expect("object lambda 304 test thread");
    if let Err(payload) = handle.join() {
        std::panic::resume_unwind(payload);
    }
}

async fn object_lambda_conditional_304_preserves_utf8_stored_headers_case() {
    use crate::app::storage_api::test::contract::object::ObjectIO as _;
    use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
    use std::collections::HashMap;

    let (env, stack_without_console, context) = Box::pin(build_typed_admin_fixture_with_context()).await;
    let cache_control = r#"max-age=60, ext="café""#;
    let content_location = "/été/doc.txt";
    env.ecstore
        .put_object(
            TYPED_ADMIN_ALLOWED_BUCKET,
            "utf8-conditional",
            &mut StoragePutObjReader::from_vec(b"payload".to_vec()),
            &StorageObjectOptions {
                user_defined: HashMap::from([
                    ("cache-control".to_owned(), cache_control.to_owned()),
                    ("content-location".to_owned(), content_location.to_owned()),
                    ("expires".to_owned(), "2030-01-01T00:00:00Z".to_owned()),
                ]),
                ..Default::default()
            },
        )
        .await
        .expect("store object with UTF-8 headers");

    let console_assembly = assembly();
    assert!(console_assembly.server_ctx.install(context));
    let mut console_router = S3Router::new(true);
    console_router.set_server_ctx(Arc::clone(&console_assembly.server_ctx));
    let stack_with_console =
        GatewayStack::assemble_control_plane(console_assembly, Arc::new(console_router)).expect("console control-plane stack");

    let _license = cfg!(feature = "license").then(crate::license::appauth_for_test);
    let path = format!("/{TYPED_ADMIN_ALLOWED_BUCKET}/utf8-conditional");
    let query = "lambdaArn=arn%3Aacme%3As3-object-lambda%3A%3Atransformer%3Awebhook";

    for (console_enabled, stack) in [(false, &stack_without_console), (true, &stack_with_console)] {
        let mut req_headers = HeaderMap::new();
        req_headers.insert(http::header::IF_NONE_MATCH, http::HeaderValue::from_static("*"));
        let req =
            signed_request_with_headers(Signed::Header, Method::GET, &path, query, ROOT_ACCESS_KEY, ROOT_SECRET_KEY, req_headers);
        let (status, headers, body) = Box::pin(answer_request(stack, req)).await;
        assert_eq!(status, StatusCode::NOT_MODIFIED, "console_enabled={console_enabled}: {body}");
        assert!(body.is_empty(), "console_enabled={console_enabled}: {body}");
        assert_eq!(
            headers.get(http::header::CACHE_CONTROL).map(http::HeaderValue::as_bytes),
            Some(cache_control.as_bytes()),
            "console_enabled={console_enabled}"
        );
        assert_eq!(
            headers.get(http::header::EXPIRES).and_then(|v| v.to_str().ok()),
            Some("Tue, 01 Jan 2030 00:00:00 GMT"),
            "console_enabled={console_enabled}"
        );
        if console_enabled {
            assert_eq!(
                headers
                    .get(http::header::X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff")
            );
            assert!(headers.contains_key(http::header::CONTENT_SECURITY_POLICY));
            assert!(!headers.contains_key(http::header::CONTENT_TYPE));
            assert!(!headers.contains_key(http::header::CONTENT_LOCATION));
        } else {
            assert_eq!(
                headers.get(http::header::CONTENT_LOCATION).map(http::HeaderValue::as_bytes),
                Some(content_location.as_bytes()),
                "console_enabled={console_enabled}"
            );
        }
    }
}
