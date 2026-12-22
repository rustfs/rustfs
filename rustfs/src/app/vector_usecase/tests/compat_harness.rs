// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Unified S3 Vectors SDK & SigV4 dual-target compatibility harness (PR 09).
//!
//! Shares one local `VectorDispatch` + `ExternalRequestContextLayer` socket server
//! across `sdk_acceptance`, `http_socket`, and the PR 09 dual-target suites, and
//! pairs `aws-sdk-s3vectors` with a `SigService::S3Vectors` REST-JSON wire client
//! capable of targeting both local RustFS and live AWS S3 Vectors (`2025-07-15`,
//! `botocore` `d35cf0069c50e5234db964ba441221409cfa79f9`).

pub(super) mod authz_pagination;
mod cleanup;
pub(super) mod datasets;
pub(super) mod dual_target;
pub(super) mod list_vectors_samples;
pub(super) mod operations_matrix;

pub(super) use super::{Fixture, run_large_stack_test};
use crate::server::ExternalRequestContextLayer;
use aws_sdk_s3vectors::{
    Client,
    config::{BehaviorVersion, Credentials as SdkCredentials, Region},
};
use aws_smithy_types::{retry::RetryConfig, timeout::TimeoutConfig};
use http_body_util::BodyExt as _;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use rustfs_credentials::Credentials as LocalCredentials;
use rustfs_gateway::sig::{AmzDate, PayloadMode, SigV4Signer, SigningCredentials, SigningRequest, SigningScope};
use rustfs_gateway::{Limits, SessionToken, SigService, WireRequest};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    sync::oneshot,
    task::JoinHandle,
};
use tower::Layer as _;

/// RFC 3986 unreserved characters (`ALPHA / DIGIT / "-" / "." / "_" / "~"`).
const URI_UNRESERVED_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

/// Operations modeled with an empty success output shape in `2025-07-15`.
pub(super) const EMPTY_OUTPUT_OPERATIONS: &[&str] = &[
    "DeleteIndex",
    "DeleteVectorBucket",
    "DeleteVectorBucketPolicy",
    "DeleteVectors",
    "PutVectorBucketDefaultIndexMode",
    "PutVectorBucketPolicy",
    "PutVectors",
    "TagResource",
    "UntagResource",
    "UpdateIndexMode",
];

pub(super) fn is_empty_output_operation(operation: &str) -> bool {
    EMPTY_OUTPUT_OPERATIONS.contains(&operation)
}

pub(super) fn encode_uri_component(raw: &str) -> String {
    utf8_percent_encode(raw, URI_UNRESERVED_ENCODE_SET).to_string()
}

#[derive(Clone, Debug)]
pub(super) struct Observation {
    pub(super) method: http::Method,
    pub(super) uri: http::Uri,
    pub(super) status: http::StatusCode,
    pub(super) body_len: usize,
    pub(super) body_sha256: [u8; 32],
    pub(super) request_marker: Option<String>,
    pub(super) content_length: Option<u64>,
}

#[derive(Clone, Debug)]
pub(super) struct SigV4Credentials {
    pub(super) access_key: String,
    pub(super) secret_key: String,
    pub(super) session_token: Option<String>,
}

impl SigV4Credentials {
    pub(super) fn from_local(credentials: &LocalCredentials) -> Self {
        Self {
            access_key: credentials.access_key.clone(),
            secret_key: credentials.secret_key.clone(),
            session_token: (!credentials.session_token.is_empty()).then(|| credentials.session_token.clone()),
        }
    }

    pub(super) fn to_sdk_credentials(&self, provider_name: &'static str) -> SdkCredentials {
        SdkCredentials::new(
            self.access_key.clone(),
            self.secret_key.clone(),
            self.session_token.clone(),
            None,
            provider_name,
        )
    }

    fn to_signing_credentials(&self) -> SigningCredentials {
        let mut creds = SigningCredentials::new(&self.access_key, self.secret_key.as_bytes()).expect("valid SigV4 access/secret");
        if let Some(token) = &self.session_token {
            creds = creds.with_session_token(SessionToken::new(token).expect("valid STS session token"));
        }
        creds
    }
}

pub(super) fn build_sdk_client(endpoint_url: Option<&str>, region: &str, credentials: &SigV4Credentials) -> Client {
    use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};

    // Bypass ambient proxy environment variables explicitly so local loopback and direct AWS probes are deterministic.
    let use_tls = !endpoint_url.is_some_and(|url| url.starts_with("http://"));
    let http_client = aws_smithy_http_client::Builder::new().build_with_connector_fn(move |settings, components| {
        let mut builder =
            aws_smithy_http_client::Connector::builder().proxy_config(aws_smithy_http_client::proxy::ProxyConfig::disabled());
        builder.set_connector_settings(settings.cloned());
        builder.set_sleep_impl(components.and_then(|runtime| runtime.sleep_impl()));
        if use_tls {
            builder.tls_provider(Provider::rustls(CryptoMode::AwsLc)).build()
        } else {
            builder.build_http()
        }
    });
    let mut config = aws_sdk_s3vectors::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(region.to_owned()))
        .credentials_provider(credentials.to_sdk_credentials("s3vectors-compat-harness"))
        .http_client(http_client)
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(30))
                .connect_timeout(Duration::from_secs(5))
                .read_timeout(Duration::from_secs(30))
                .build(),
        );
    if let Some(url) = endpoint_url {
        config = config.endpoint_url(url);
    }
    Client::from_conf(config.build())
}

#[tokio::test]
async fn sdk_https_endpoint_starts_a_tls_handshake() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    let creds = SigV4Credentials {
        access_key: uuid::Uuid::new_v4().to_string(),
        secret_key: uuid::Uuid::new_v4().to_string(),
        session_token: None,
    };
    let client = build_sdk_client(Some(&endpoint), "us-east-1", &creds);
    let handshake = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut header = [0; 6];
        stream.read_exact(&mut header).await.unwrap();
        // TLS handshake record followed by a ClientHello.
        assert_eq!((header[0], header[1], header[5]), (22, 3, 1));
    };
    let (received, response) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(5), handshake),
        client.list_vector_buckets().send()
    );
    received.expect("SDK never connected to the HTTPS endpoint");
    assert!(response.is_err(), "the probe closes before returning a certificate");
}

pub(super) struct SdkServer {
    pub(super) client: Client,
    pub(super) address: SocketAddr,
    pub(super) endpoint_url: String,
    pub(super) region: String,
    pub(super) observations: Arc<Mutex<Vec<Observation>>>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl SdkServer {
    pub(super) async fn new(fixture: &Fixture) -> Self {
        let (server, server_ctx) = Self::start_uninstalled(fixture).await;
        assert!(server_ctx.install(fixture.app.clone()));
        server
    }

    pub(super) async fn start_uninstalled(fixture: &Fixture) -> (Self, Arc<crate::runtime_sources::ServerContextSlot>) {
        let root = fixture.app.action_credentials().get().unwrap();
        let server_ctx = crate::runtime_sources::ServerContextSlot::new();
        assert!(server_ctx.installed_app_context().is_none());
        let vector = crate::server::vector::assemble(
            crate::server::vector::VectorAssembly {
                server_ctx: server_ctx.clone(),
                root_access_key: root.access_key.clone(),
                root_secret_key: root.secret_key.clone(),
                region: Some(fixture.service.region.clone()),
                body_read_timeout: Duration::from_secs(10),
            },
            fixture.service.limits,
            fixture.service.max_write_attempts,
        )
        .unwrap();
        let fallback = tower::service_fn(
            async |request: http::Request<_>| -> Result<http::Response<crate::server::EdgeBody>, crate::server::EdgeError> {
                panic!("Vector request reached ordinary S3: {} {}", request.method(), request.uri());
            },
        );
        let service = crate::server::vector::VectorDispatch::new(fallback, Ok(vector));
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        assert!(address.ip().is_loopback());
        let observations = Arc::new(Mutex::new(Vec::new()));
        let observed = observations.clone();
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    incoming = listener.accept() => {
                        let (stream, peer) = incoming.unwrap();
                        assert!(peer.ip().is_loopback());
                        let service = service.clone();
                        let observed = observed.clone();
                        connections.spawn(async move {
                            let handler = tower::service_fn(move |request: http::Request<hyper::body::Incoming>| {
                                let mut service = service.clone();
                                let observed = observed.clone();
                                async move {
                                    assert!(
                                        request
                                            .extensions()
                                            .get::<crate::app::storage_api::vector_usecase::RequestContext>()
                                            .is_some()
                                    );
                                    let method = request.method().clone();
                                    let uri = request.uri().clone();
                                    let request_marker = request
                                        .headers()
                                        .get("x-rustfs-sdk-observation")
                                        .map(|value| value.to_str().unwrap().to_owned());
                                    let content_length = request
                                        .headers()
                                        .get(http::header::CONTENT_LENGTH)
                                        .map(|value| value.to_str().unwrap().parse::<u64>().unwrap());
                                    let body_observation = Arc::new(Mutex::new((0_usize, Sha256::new())));
                                    let streamed_observation = body_observation.clone();
                                    let request = request.map(|body| {
                                        body.map_frame(move |frame| {
                                            if let Some(data) = frame.data_ref() {
                                                let mut recorded = streamed_observation.lock().unwrap();
                                                recorded.0 += data.len();
                                                recorded.1.update(data);
                                            }
                                            frame
                                        })
                                    });
                                    let response = tower::Service::call(&mut service, request).await.unwrap();
                                    let (body_len, digest) = body_observation.lock().unwrap().clone();
                                    observed.lock().unwrap().push(Observation {
                                        method,
                                        uri,
                                        status: response.status(),
                                        body_len,
                                        body_sha256: digest.finalize().into(),
                                        request_marker,
                                        content_length,
                                    });
                                    Ok::<_, std::convert::Infallible>(response)
                                }
                            });
                            let handler = ExternalRequestContextLayer::new(false).layer(handler);
                            let _ = hyper::server::conn::http1::Builder::new()
                                .keep_alive(false)
                                .serve_connection(
                                    hyper_util::rt::TokioIo::new(stream),
                                    hyper_util::service::TowerToHyperService::new(handler),
                                )
                                .await;
                        });
                    }
                    completed = connections.join_next(), if !connections.is_empty() => {
                        completed.unwrap().unwrap();
                    }
                }
            }
            while let Some(completed) = connections.join_next().await {
                completed.unwrap();
            }
        });
        let endpoint_url = format!("http://{address}");
        let region = fixture.service.region.clone();
        let credentials = SigV4Credentials::from_local(&fixture.credentials);
        let client = build_sdk_client(Some(&endpoint_url), &region, &credentials);
        (
            Self {
                client,
                address,
                endpoint_url,
                region,
                observations,
                stop: Some(stop),
                task,
            },
            server_ctx,
        )
    }

    pub(super) fn client_as(&self, credentials: &LocalCredentials) -> Client {
        build_sdk_client(Some(&self.endpoint_url), &self.region, &SigV4Credentials::from_local(credentials))
    }

    pub(super) fn wire_client(&self, credentials: &LocalCredentials) -> SigV4WireClient {
        SigV4WireClient::new(
            self.endpoint_url.clone(),
            self.region.clone(),
            SigV4Credentials::from_local(credentials),
            true,
        )
    }

    pub(super) fn assert_success_routes(&self, actions: &[&str]) {
        let observations = self.observations.lock().unwrap();
        for action in actions {
            assert!(
                observations.iter().any(|item| {
                    item.method == http::Method::POST
                        && item.uri.path() == format!("/{action}")
                        && item.status == http::StatusCode::OK
                }),
                "successful SDK request missing for {action}"
            );
        }
        for method in [http::Method::GET, http::Method::POST, http::Method::DELETE] {
            assert!(
                observations.iter().any(|item| {
                    item.method == method && item.uri.path().starts_with("/tags/") && item.status == http::StatusCode::OK
                }),
                "successful SDK tags request missing for {method}"
            );
        }
        assert!(observations.iter().any(|item| {
            item.method == http::Method::DELETE
                && item.uri.path().starts_with("/tags/")
                && item
                    .uri
                    .query()
                    .unwrap_or_default()
                    .split('&')
                    .filter(|value| value.starts_with("tagKeys="))
                    .count()
                    == 2
                && item.status == http::StatusCode::OK
        }));
    }

    pub(super) async fn finish(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(30), &mut self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

impl Drop for SdkServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn restore_permissions(fixture: &Fixture) {
    fixture
        .set_statements(json!([
            {"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},
            {"Effect":"Deny","Action":"s3:*","Resource":"*"}
        ]))
        .await;
}

pub(super) async fn cleanup_iam(fixture: &Fixture) {
    let iam = fixture.app.iam().handle();
    iam.delete_user(&fixture.credentials.access_key, false).await.unwrap();
    iam.delete_policy(&fixture.policy, false).await.unwrap();
}

/// Decoded HTTP response from a SigV4 S3 Vectors wire request.
#[derive(Clone, Debug)]
pub(super) struct WireOutcome {
    pub(super) status: http::StatusCode,
    pub(super) headers: http::HeaderMap,
    pub(super) raw_body: Vec<u8>,
    pub(super) json: Value,
}

impl WireOutcome {
    pub(super) fn error_code(&self) -> Option<&str> {
        self.headers
            .get("x-amzn-errortype")
            .and_then(|val| val.to_str().ok())
            .map(|val| val.split(':').next().unwrap_or(val))
            .or_else(|| self.json.get("__type").and_then(Value::as_str))
            .or_else(|| self.json.get("Code").and_then(Value::as_str))
    }
}

/// Encodes one of the 22 S3 Vectors operations (or an arbitrary POST probe) into HTTP method, path, query, and body.
pub(super) fn encode_wire_operation(operation: &str, input: &Value) -> (http::Method, String, String, Vec<u8>) {
    match operation {
        "TagResource" => {
            let arn = input["resourceArn"].as_str().expect("TagResource requires resourceArn");
            let path = format!("/tags/{}", encode_uri_component(arn));
            let body = serde_json::to_vec(&json!({ "tags": input["tags"] })).unwrap();
            (http::Method::POST, path, String::new(), body)
        }
        "ListTagsForResource" => {
            let arn = input["resourceArn"]
                .as_str()
                .expect("ListTagsForResource requires resourceArn");
            let path = format!("/tags/{}", encode_uri_component(arn));
            (http::Method::GET, path, String::new(), Vec::new())
        }
        "UntagResource" => {
            let arn = input["resourceArn"].as_str().expect("UntagResource requires resourceArn");
            let path = format!("/tags/{}", encode_uri_component(arn));
            let mut encoded_keys: Vec<String> = input["tagKeys"]
                .as_array()
                .expect("UntagResource requires tagKeys array")
                .iter()
                .map(|k| encode_uri_component(k.as_str().expect("tagKeys string")))
                .collect();
            encoded_keys.sort();
            let query = encoded_keys
                .into_iter()
                .map(|k| format!("tagKeys={k}"))
                .collect::<Vec<_>>()
                .join("&");
            (http::Method::DELETE, path, query, Vec::new())
        }
        other => {
            let path = format!("/{other}");
            let body = serde_json::to_vec(input).unwrap();
            (http::Method::POST, path, String::new(), body)
        }
    }
}

fn sign_wire_parts(
    region: &str,
    host_authority: &str,
    credentials: &SigV4Credentials,
    method: &http::Method,
    path: &str,
    query: &str,
    body: &[u8],
) -> (String, Vec<(http::HeaderName, http::HeaderValue)>) {
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::HOST, host_authority.parse().expect("valid Host header"));
    if !body.is_empty() || *method == http::Method::POST {
        headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"));
    }
    let accepted = WireRequest::accept(
        http::Request::builder()
            .uri(path)
            .header(http::header::HOST, host_authority)
            .body(bytes::Bytes::new())
            .unwrap(),
        &Limits::default(),
    )
    .expect("valid request host/URI for SigV4");
    let date = time::OffsetDateTime::now_utc()
        .format(&time::format_description::parse_borrowed::<2>("[year][month][day]T[hour][minute][second]Z").unwrap())
        .unwrap();
    let stamp = AmzDate::parse(&date).unwrap();
    let scope = SigningScope::new(stamp.day(), region, SigService::S3Vectors).unwrap();
    let mut signer = SigV4Signer::new(credentials.to_signing_credentials(), scope);
    let payload_mode = if body.is_empty() && *method != http::Method::POST {
        PayloadMode::Empty
    } else {
        PayloadMode::ExactSha256(Sha256::digest(body).into())
    };
    let signing = SigningRequest::new(method, path, query, &headers, accepted.host().raw_for_signing(), payload_mode, stamp);
    let signed = signer.sign_headers(&signing).expect("SigV4 signature");
    let target = signed.target();
    let signed_headers = signed
        .headers()
        .into_iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    (target, signed_headers)
}

fn parse_wire_body(operation: &str, status: http::StatusCode, raw_body: &[u8], strict_rustfs_empty_body: bool) -> Value {
    if status == http::StatusCode::OK && is_empty_output_operation(operation) {
        if strict_rustfs_empty_body {
            assert!(raw_body.is_empty(), "{operation} has no response payload: {raw_body:?}");
            return Value::Null;
        }
        if raw_body.is_empty() || raw_body == b"{}" {
            return Value::Null;
        }
    }
    if raw_body.is_empty() {
        return Value::Null;
    }
    serde_json::from_slice(raw_body)
        .unwrap_or_else(|error| panic!("{operation} returned status {status} with invalid JSON: {error}; body: {raw_body:?}"))
}

/// SigV4 REST-JSON client for S3 Vectors (`2025-07-15`), supporting both local HTTP socket servers and live AWS HTTPS endpoints.
#[derive(Clone)]
pub(super) struct SigV4WireClient {
    endpoint_url: String,
    host_authority: String,
    region: String,
    credentials: SigV4Credentials,
    strict_rustfs_empty_body: bool,
    http: reqwest::Client,
}

impl SigV4WireClient {
    pub(super) fn new(
        endpoint_url: String,
        region: String,
        credentials: SigV4Credentials,
        strict_rustfs_empty_body: bool,
    ) -> Self {
        let parsed = url::Url::parse(&endpoint_url).expect("valid endpoint URL");
        let host = parsed.host_str().expect("endpoint host");
        let host_authority = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        };
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("reqwest HTTP client");
        Self {
            endpoint_url: endpoint_url.trim_end_matches('/').to_owned(),
            host_authority,
            region,
            credentials,
            strict_rustfs_empty_body,
            http,
        }
    }

    pub(super) async fn call(&self, operation: &str, input: Value) -> WireOutcome {
        let (method, path, query, body) = encode_wire_operation(operation, &input);
        self.send_raw(operation, method, &path, &query, body).await
    }

    pub(super) async fn send_raw(
        &self,
        operation_label: &str,
        method: http::Method,
        path: &str,
        query: &str,
        body: Vec<u8>,
    ) -> WireOutcome {
        let (target, signed_headers) =
            sign_wire_parts(&self.region, &self.host_authority, &self.credentials, &method, path, query, &body);
        let full_url = format!("{}{target}", self.endpoint_url);
        let mut req = self.http.request(method, &full_url);
        for (name, value) in signed_headers {
            req = req.header(name, value);
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let response = req.send().await.expect("SigV4 HTTP request dispatch");
        let status = response.status();
        let headers = response.headers().clone();
        if self.strict_rustfs_empty_body {
            let content_type = headers
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            assert!(
                content_type.eq_ignore_ascii_case("application/json"),
                "expected application/json from {operation_label}, got {content_type:?}"
            );
        }
        let raw_body = response.bytes().await.expect("read HTTP response body").to_vec();
        let json = parse_wire_body(operation_label, status, &raw_body, self.strict_rustfs_empty_body);
        WireOutcome {
            status,
            headers,
            raw_body,
            json,
        }
    }
}

/// Raw HTTP/1.1 TCP socket call against a local `Fixture` using the unified `SdkServer` + SigV4 signer.
/// Preserves byte-level HTTP/1.1 framing checks for `http_socket` tests without duplicating server assembly.
pub(super) async fn signed_tcp_socket_call(fixture: &Fixture, operation: &str, input: Value) -> (http::StatusCode, Value) {
    let server = SdkServer::new(fixture).await;
    let credentials = SigV4Credentials::from_local(&fixture.credentials);
    let (method, path, query, body) = encode_wire_operation(operation, &input);
    let host_authority = server.address.to_string();
    let (target, signed_headers) =
        sign_wire_parts(&fixture.service.region, &host_authority, &credentials, &method, &path, &query, &body);
    let mut wire = format!("{method} {target} HTTP/1.1\r\n");
    for (name, value) in signed_headers {
        wire.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    wire.push_str(&format!("content-length: {}\r\nconnection: close\r\n\r\n", body.len()));
    let mut stream = tokio::net::TcpStream::connect(server.address).await.unwrap();
    stream.write_all(wire.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    server.finish().await;
    let split = response.windows(4).position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    let status = http::StatusCode::from_bytes(headers.split_whitespace().nth(1).unwrap().as_bytes()).unwrap();
    assert!(headers.to_ascii_lowercase().contains("content-type: application/json\r\n"));
    let raw_body = &response[split..];
    let output = parse_wire_body(operation, status, raw_body, true);
    (status, output)
}
