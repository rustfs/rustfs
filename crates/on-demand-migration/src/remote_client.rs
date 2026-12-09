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

//! Neutral remote S3 endpoint DTOs, errors, and standalone outbound-policy
//! builders for on-demand migration.
//!
//! When running inside the `rustfs` binary, [`crate::host::OdmStorageHost`]
//! delegates client construction and endpoint validation to ECStore's shared
//! `remote_s3_client` (which additionally honors cluster-peer endpoints and
//! `RUSTFS_TLS_PATH` bundles). Outside the binary (such as standalone crate
//! unit tests), the fallback functions here enforce the same outbound SSRF
//! rules, credential checks, CA PEM validation, and SDK configuration.

use aws_credential_types::Credentials as SdkCredentials;
use aws_credential_types::provider::{ProvideCredentials, error::CredentialsError, future};
use aws_sdk_s3::Config as S3Config;
use aws_sdk_s3::config::Region as SdkRegion;
use aws_sdk_s3::config::RequestChecksumCalculation;
use aws_sdk_s3::config::SharedCredentialsProvider;
use aws_sdk_s3::config::SharedHttpClient;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_smithy_http_client::{Builder as SmithyHttpClientBuilder, tls as smithy_tls};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::dns::{DnsFuture, ResolveDns, ResolveDnsError};
use aws_smithy_runtime_api::client::http::{
    HttpConnector as SmithyHttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn,
};
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::{
    BeforeDeserializationInterceptorContextMut, BeforeTransmitInterceptorContextMut,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::config_bag::ConfigBag;
use aws_smithy_types::timeout::TimeoutConfig;
use http::Uri;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::connect::dns::Name as HyperDnsName;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use rustfs_utils::egress::{OutboundDnsResolver, OutboundPolicy, OutboundPolicyError, OutboundUrlError, validate_outbound_url};
use rustls_pki_types::pem::PemObject;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};
use tower::Service;
use url::Url;

const REDACTED_CREDENTIAL: &str = "<redacted>";
const EXPIRED_REMOTE_TARGET_CREDENTIALS: &str = "remote target credentials have expired";
const ALLOW_LOOPBACK_REPLICATION_TARGET_ENV: &str = "RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET";
const CONTROL_RESPONSE_BODY_LIMIT_BYTES: usize = 16 * 1024 * 1024;

/// Request addressing style for a remote S3-compatible endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathStyle {
    /// Caller did not choose; the builder defaults to path-style because that
    /// is what custom S3-compatible endpoints accept most reliably.
    Auto,
    /// `https://endpoint/bucket/key`.
    Path,
    /// `https://bucket.endpoint/key`.
    VirtualHost,
}

impl PathStyle {
    /// Resolves the style to the SDK `force_path_style` flag. `Auto` keeps
    /// the historical replication default (path-style).
    pub fn force_path_style(self) -> bool {
        !matches!(self, PathStyle::VirtualHost)
    }
}

/// SDK-level retry policy for a remote client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteS3RetryPolicy {
    /// One logical call is exactly one wire request; the caller owns the
    /// retry budget.
    Disabled,
    /// Smithy's standard strategy, capped at `max_attempts` attempts in total
    /// (the initial request included). Values below 1 are clamped to 1.
    Standard { max_attempts: u32 },
}

impl RemoteS3RetryPolicy {
    fn retry_config(self) -> RetryConfig {
        match self {
            RemoteS3RetryPolicy::Disabled => RetryConfig::disabled(),
            RemoteS3RetryPolicy::Standard { max_attempts } => RetryConfig::standard().with_max_attempts(max_attempts.max(1)),
        }
    }
}

/// Static or temporary credentials for a remote endpoint.
#[derive(Clone)]
pub struct RemoteCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    pub expiration: Option<SystemTime>,
    /// SDK credential `account_id`.
    pub account_id: String,
}

impl fmt::Debug for RemoteCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteCredentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &REDACTED_CREDENTIAL)
            .field("session_token", &self.session_token.as_ref().map(|_| REDACTED_CREDENTIAL))
            .field("expiration", &self.expiration)
            .field("account_id", &self.account_id)
            .finish()
    }
}

/// Neutral description of a remote S3 endpoint from which an
/// `aws_sdk_s3::Client` is built.
#[derive(Clone, Debug)]
pub struct RemoteS3EndpointSpec {
    /// `host[:port]` without a scheme; `secure` selects `https` or `http`.
    pub endpoint: String,
    pub secure: bool,
    pub region: String,
    pub path_style: PathStyle,
    pub credentials: Option<RemoteCredentials>,
    /// Accept any server certificate. Takes priority over `ca_cert_pem`.
    pub skip_tls_verify: bool,
    /// Extra PEM bundle trusted alongside the platform roots and the
    /// `RUSTFS_TLS_PATH` bundle. `None` and whitespace-only mean "not set".
    pub ca_cert_pem: Option<String>,
    pub connect_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
    /// Entire SDK call, including non-streaming response bodies and retries.
    pub operation_timeout: Option<Duration>,
    /// How many wire requests one logical call may cost.
    pub retry: RemoteS3RetryPolicy,
    /// Appended to the SDK `User-Agent` (space separated) so the remote side
    /// can identify the caller; empty means no suffix.
    pub user_agent_suffix: &'static str,
}

impl RemoteS3EndpointSpec {
    /// Full endpoint URL (`scheme://host[:port]`) as handed to the SDK.
    pub fn endpoint_url(&self) -> String {
        let trimmed = self.endpoint.trim();
        if trimmed.get(..8).is_some_and(|p| p.eq_ignore_ascii_case("https://"))
            || trimmed.get(..7).is_some_and(|p| p.eq_ignore_ascii_case("http://"))
        {
            return trimmed.to_string();
        }
        if self.secure {
            format!("https://{trimmed}")
        } else {
            format!("http://{trimmed}")
        }
    }

    fn custom_ca_pem(&self) -> Option<&str> {
        self.ca_cert_pem.as_deref().filter(|pem| !pem.trim().is_empty())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RemoteS3ClientError {
    #[error("the {0} backend is not included in this build")]
    BackendNotCompiled(&'static str),
    #[error("remote endpoint requires credentials")]
    MissingCredentials,
    #[error("{0}")]
    Credentials(&'static str),
    #[error("invalid target endpoint: {0}")]
    InvalidEndpoint(String),
    #[error("target endpoint is not allowed: {0}")]
    EndpointNotAllowed(#[source] OutboundUrlError),
    #[error("invalid target CA PEM: {0}")]
    InvalidCaPem(String),
}

fn loopback_replication_targets_allowed() -> bool {
    std::env::var(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV)
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(false)
}

pub(crate) fn standalone_validate_remote_endpoint(url: &Url) -> Result<(), OutboundUrlError> {
    let allow_loopback = loopback_replication_targets_allowed();
    match validate_outbound_url(url) {
        Ok(()) => Ok(()),
        Err(OutboundUrlError::ForbiddenHost {
            reason: "private address",
            ..
        }) => Ok(()),
        Err(OutboundUrlError::ForbiddenHost {
            reason: "loopback address" | "loopback host",
            ..
        }) if allow_loopback => Ok(()),
        Err(err) => Err(err),
    }
}

pub(crate) fn standalone_build_remote_endpoint_dns_resolver(url: &Url) -> Result<OutboundDnsResolver, RemoteS3ClientError> {
    OutboundPolicy::default()
        .resolver_for_storage_endpoint(url, true, loopback_replication_targets_allowed())
        .map_err(|err| match err {
            OutboundPolicyError::MissingHost => RemoteS3ClientError::EndpointNotAllowed(OutboundUrlError::MissingHost),
            OutboundPolicyError::ForbiddenHost { host, reason } => {
                RemoteS3ClientError::EndpointNotAllowed(OutboundUrlError::ForbiddenHost { host, reason })
            }
            other => RemoteS3ClientError::InvalidEndpoint(other.to_string()),
        })
}

pub(crate) fn standalone_validate_target_ca_pem(ca_cert_pem: &str) -> Result<(), RemoteS3ClientError> {
    let certs = rustls_pki_types::CertificateDer::pem_slice_iter(ca_cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| RemoteS3ClientError::InvalidCaPem(format!("invalid PEM encoding: {err}")))?;
    if certs.is_empty() {
        return Err(RemoteS3ClientError::InvalidCaPem("no certificates found".to_string()));
    }
    let mut validation_store = rustls::RootCertStore::empty();
    for cert in certs {
        validation_store
            .add(cert)
            .map_err(|err| RemoteS3ClientError::InvalidCaPem(format!("invalid X.509 certificate: {err}")))?;
    }
    Ok(())
}

#[derive(Clone)]
struct StandaloneCredentialsProvider {
    credentials: SdkCredentials,
}

impl StandaloneCredentialsProvider {
    fn resolve_at(&self, now: SystemTime) -> aws_credential_types::provider::Result {
        if self.credentials.expiry().is_some_and(|expiration| expiration <= now) {
            return Err(CredentialsError::provider_error(std::io::Error::other(EXPIRED_REMOTE_TARGET_CREDENTIALS)));
        }
        Ok(self.credentials.clone())
    }
}

impl fmt::Debug for StandaloneCredentialsProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StandaloneCredentialsProvider")
            .field("temporary", &self.credentials.session_token().is_some())
            .field("expiration", &self.credentials.expiry())
            .finish()
    }
}

impl ProvideCredentials for StandaloneCredentialsProvider {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::ready(self.resolve_at(SystemTime::now()))
    }

    fn fallback_on_interrupt(&self) -> Option<SdkCredentials> {
        self.resolve_at(SystemTime::now()).ok()
    }
}

fn remote_sdk_credentials(credentials: &RemoteCredentials, now: SystemTime) -> Result<SdkCredentials, &'static str> {
    if credentials.expiration.is_some() && credentials.session_token.is_none() {
        return Err("remote target credential expiration requires a session token");
    }
    if credentials.expiration.is_some_and(|expiration| expiration <= now) {
        return Err(EXPIRED_REMOTE_TARGET_CREDENTIALS);
    }

    let mut builder = SdkCredentials::builder()
        .access_key_id(credentials.access_key.clone())
        .secret_access_key(credentials.secret_key.clone())
        .account_id(credentials.account_id.clone())
        .provider_name("on_demand_migration");
    if let Some(session_token) = &credentials.session_token {
        builder = builder.session_token(session_token.clone());
    }
    if let Some(expiration) = credentials.expiration {
        builder = builder.expiry(expiration);
    }
    Ok(builder.build())
}

/// Bound the bytes Smithy can aggregate for a control document or service error.
/// Successful GetObject responses are streamed directly to the caller.
#[derive(Debug)]
struct ControlResponseLimit(usize);

#[derive(Debug)]
struct OversizedResponseRetryClassifier;

impl aws_smithy_runtime_api::client::retries::classifiers::ClassifyRetry for OversizedResponseRetryClassifier {
    fn classify_retry(
        &self,
        ctx: &aws_smithy_runtime_api::client::interceptors::context::InterceptorContext,
    ) -> aws_smithy_runtime_api::client::retries::classifiers::RetryAction {
        use aws_smithy_runtime_api::client::retries::classifiers::RetryAction;
        if let Some(Err(error)) = ctx.output_or_error() {
            let mut cause = std::error::Error::source(error);
            while let Some(error) = cause {
                if error.is::<http_body_util::LengthLimitError>() {
                    return RetryAction::RetryForbidden;
                }
                cause = error.source();
            }
        }
        RetryAction::NoActionIndicated
    }

    fn name(&self) -> &'static str {
        "RustfsOversizedResponseRetryClassifier"
    }
}

impl Intercept for ControlResponseLimit {
    fn name(&self) -> &'static str {
        "RustfsControlResponseLimit"
    }

    fn modify_before_deserialization(
        &self,
        context: &mut BeforeDeserializationInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let operation = cfg
            .load::<aws_smithy_runtime_api::client::orchestrator::Metadata>()
            .map(|m| m.name());
        bound_control_response(context.response_mut(), operation, self.0);
        Ok(())
    }
}

fn bound_control_response(response: &mut HttpResponse, operation: Option<&str>, limit: usize) {
    if operation == Some("GetObject") && response.status().is_success() {
        return;
    }
    let body = std::mem::replace(response.body_mut(), SdkBody::taken());
    *response.body_mut() = SdkBody::from_body_1_x(http_body_util::Limited::new(body, limit));
}

#[derive(Debug)]
struct AcceptAnyServerCertVerifier;

impl rustls::client::danger::ServerCertVerifier for AcceptAnyServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls_pki_types::CertificateDer<'_>,
        _intermediates: &[rustls_pki_types::CertificateDer<'_>],
        _server_name: &rustls_pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Clone)]
struct TargetHyperHttpConnector<C> {
    client: HyperClient<C, SdkBody>,
}

impl<C> fmt::Debug for TargetHyperHttpConnector<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TargetHyperHttpConnector")
            .field("client", &"** hyper client **")
            .finish()
    }
}

impl<C> SmithyHttpConnector for TargetHyperHttpConnector<C>
where
    C: Clone + Send + Sync + 'static,
    C: Service<Uri>,
    C::Response:
        hyper::rt::Read + hyper::rt::Write + hyper_util::client::legacy::connect::Connection + Send + Sync + Unpin + 'static,
    C::Future: Unpin + Send + 'static,
    C::Error: Into<BoxError>,
{
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let request = match request.try_into_http1x() {
            Ok(request) => request,
            Err(err) => return HttpConnectorFuture::ready(Err(ConnectorError::user(err.into()))),
        };

        let mut client = self.client.clone();
        let fut = client.call(request);
        HttpConnectorFuture::new(async move {
            let response = fut
                .await
                .map_err(|err| ConnectorError::io(err.into()))?
                .map(SdkBody::from_body_1_x);
            HttpResponse::try_from(response).map_err(|err| ConnectorError::other(err.into(), None))
        })
    }
}

fn ensure_rustls_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

#[derive(Clone, Debug)]
struct OutboundSmithyDnsResolver(OutboundDnsResolver);

impl ResolveDns for OutboundSmithyDnsResolver {
    fn resolve_dns<'a>(&'a self, name: &'a str) -> DnsFuture<'a> {
        let resolver = self.0.clone();
        let host = name.to_owned();
        DnsFuture::new(async move {
            let addrs = resolver.resolve_host(&host).await.map_err(ResolveDnsError::new)?;
            Ok(addrs.into_iter().map(|addr| addr.ip()).collect())
        })
    }
}

#[derive(Clone)]
struct OutboundHyperDnsResolver(OutboundDnsResolver);

impl Service<HyperDnsName> for OutboundHyperDnsResolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: HyperDnsName) -> Self::Future {
        let resolver = self.0.clone();
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs = resolver.resolve_host(&host).await?;
            Ok(addrs.into_iter())
        })
    }
}

fn build_insecure_aws_s3_http_client_with_resolver(dns_resolver: OutboundDnsResolver) -> SharedHttpClient {
    ensure_rustls_crypto_provider();

    let tls_config = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCertVerifier))
        .with_no_client_auth();

    let mut http = HttpConnector::new_with_resolver(OutboundHyperDnsResolver(dns_resolver));
    http.enforce_http(false);
    let https = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(tls_config)
        .https_or_http()
        .enable_http1()
        .enable_http2()
        .wrap_connector(http);
    let mut client_builder = HyperClient::builder(TokioExecutor::new());
    client_builder.pool_timer(TokioTimer::new());
    let client = client_builder.build(https);
    let connector = SharedHttpConnector::new(TargetHyperHttpConnector { client });

    http_client_fn(move |_settings, _components| connector.clone())
}

fn build_aws_s3_http_client_with_trust_store_and_resolver(
    trust_store: smithy_tls::TrustStore,
    dns_resolver: OutboundDnsResolver,
) -> Result<SharedHttpClient, RemoteS3ClientError> {
    let tls_context = smithy_tls::TlsContext::builder()
        .with_trust_store(trust_store)
        .build()
        .map_err(|err| RemoteS3ClientError::InvalidCaPem(err.to_string()))?;

    Ok(SmithyHttpClientBuilder::new()
        .tls_provider(smithy_tls::Provider::rustls(smithy_tls::rustls_provider::CryptoMode::AwsLc))
        .tls_context(tls_context)
        .build_with_resolver(OutboundSmithyDnsResolver(dns_resolver)))
}

fn standalone_build_aws_s3_http_client(
    spec: &RemoteS3EndpointSpec,
    dns_resolver: OutboundDnsResolver,
) -> Result<SharedHttpClient, RemoteS3ClientError> {
    if !spec.secure {
        return build_aws_s3_http_client_with_trust_store_and_resolver(smithy_tls::TrustStore::default(), dns_resolver);
    }

    if spec.skip_tls_verify {
        return Ok(build_insecure_aws_s3_http_client_with_resolver(dns_resolver));
    }

    if let Some(ca_cert_pem) = spec.custom_ca_pem() {
        standalone_validate_target_ca_pem(ca_cert_pem)?;
        let mut trust_store = smithy_tls::TrustStore::default();
        trust_store.add_pem_certificate(ca_cert_pem.as_bytes().to_vec());
        return build_aws_s3_http_client_with_trust_store_and_resolver(trust_store, dns_resolver);
    }

    build_aws_s3_http_client_with_trust_store_and_resolver(smithy_tls::TrustStore::default(), dns_resolver)
}

#[derive(Debug)]
struct UserAgentSuffixInterceptor {
    suffix: &'static str,
}

impl Intercept for UserAgentSuffixInterceptor {
    fn name(&self) -> &'static str {
        "RustfsUserAgentSuffix"
    }

    fn modify_before_transmit(
        &self,
        context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let headers = context.request_mut().headers_mut();
        let user_agent = match headers.get(http::header::USER_AGENT.as_str()) {
            Some(existing) => format!("{existing} {}", self.suffix),
            None => self.suffix.to_string(),
        };
        headers.try_insert(http::header::USER_AGENT.as_str(), user_agent)?;
        Ok(())
    }
}

pub(crate) async fn standalone_build_remote_s3_config(
    spec: &RemoteS3EndpointSpec,
) -> Result<aws_sdk_s3::config::Builder, RemoteS3ClientError> {
    let Some(credentials) = &spec.credentials else {
        return Err(RemoteS3ClientError::MissingCredentials);
    };
    let creds = remote_sdk_credentials(credentials, SystemTime::now()).map_err(RemoteS3ClientError::Credentials)?;

    let endpoint = spec.endpoint_url();
    let parsed_endpoint = Url::parse(&endpoint).map_err(|err| RemoteS3ClientError::InvalidEndpoint(err.to_string()))?;
    standalone_validate_remote_endpoint(&parsed_endpoint).map_err(RemoteS3ClientError::EndpointNotAllowed)?;
    let dns_resolver = standalone_build_remote_endpoint_dns_resolver(&parsed_endpoint)?;
    let http_client = standalone_build_aws_s3_http_client(spec, dns_resolver)?;

    let mut config_builder = S3Config::builder()
        .endpoint_url(endpoint)
        .credentials_provider(SharedCredentialsProvider::new(StandaloneCredentialsProvider { credentials: creds }))
        .region(SdkRegion::new(spec.region.clone()))
        .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .interceptor(ControlResponseLimit(CONTROL_RESPONSE_BODY_LIMIT_BYTES))
        .retry_classifier(OversizedResponseRetryClassifier)
        .retry_config(spec.retry.retry_config())
        .http_client(http_client);

    if spec.path_style.force_path_style() {
        config_builder = config_builder.force_path_style(true);
    }

    if spec.connect_timeout.is_some() || spec.read_timeout.is_some() || spec.operation_timeout.is_some() {
        let mut timeouts = TimeoutConfig::builder();
        if let Some(connect_timeout) = spec.connect_timeout {
            timeouts = timeouts.connect_timeout(connect_timeout);
        }
        if let Some(read_timeout) = spec.read_timeout {
            timeouts = timeouts.read_timeout(read_timeout);
        }
        if let Some(operation_timeout) = spec.operation_timeout {
            timeouts = timeouts.operation_timeout(operation_timeout);
        }
        config_builder = config_builder.timeout_config(timeouts.build());
    }

    if !spec.user_agent_suffix.is_empty() {
        config_builder = config_builder.interceptor(UserAgentSuffixInterceptor {
            suffix: spec.user_agent_suffix,
        });
    }

    Ok(config_builder)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_runtime_api::http::StatusCode as SmithyStatusCode;
    use http_body_util::BodyExt;
    use std::error::Error as _;

    fn sample_spec() -> RemoteS3EndpointSpec {
        RemoteS3EndpointSpec {
            endpoint: "source.example.com:9000".to_string(),
            secure: true,
            region: "us-east-1".to_string(),
            path_style: PathStyle::Path,
            credentials: Some(RemoteCredentials {
                access_key: "AKIAEXAMPLE".to_string(),
                secret_key: "SECRETEXAMPLE".to_string(),
                session_token: None,
                expiration: None,
                account_id: String::new(),
            }),
            skip_tls_verify: false,
            ca_cert_pem: None,
            connect_timeout: Some(Duration::from_secs(2)),
            read_timeout: Some(Duration::from_secs(5)),
            operation_timeout: None,
            retry: RemoteS3RetryPolicy::Disabled,
            user_agent_suffix: "rustfs-odm-test/1",
        }
    }

    #[tokio::test]
    async fn standalone_builder_wires_http_client_and_validates_tls_settings() {
        let mut invalid_ca = sample_spec();
        invalid_ca.ca_cert_pem = Some("-----BEGIN CERTIFICATE-----\nnot-valid-base64\n-----END CERTIFICATE-----".to_string());
        let err = standalone_build_remote_s3_config(&invalid_ca)
            .await
            .expect_err("malformed CA PEM must fail when TLS verification is enabled");
        assert!(matches!(err, RemoteS3ClientError::InvalidCaPem(_)), "unexpected error: {err:?}");

        // skip_tls_verify takes priority over ca_cert_pem per RemoteS3EndpointSpec's contract.
        let mut skip_verify = invalid_ca;
        skip_verify.skip_tls_verify = true;
        let built = standalone_build_remote_s3_config(&skip_verify)
            .await
            .expect("skip_tls_verify should build insecure HTTP client without rejecting ca_cert_pem")
            .build();
        assert!(
            built.http_client().is_some(),
            "standalone S3Config must wire an explicit DNS-pinned HTTP client"
        );
    }

    #[tokio::test]
    async fn standalone_builder_blocks_loopback_dns_resolution_at_connect_time() {
        let mut spec = sample_spec();
        // `localhost.` is not caught as the literal `"localhost"` host string if resolved
        // via DNS, or `127.0.0.1` is caught up front; verify connection-time DNS pinning
        // on `OutboundSmithyDnsResolver` rejects loopback addresses.
        let parsed = Url::parse("https://source.example.com:9000").expect("valid URL");
        let resolver = OutboundPolicy::default()
            .resolver_for_storage_endpoint(&parsed, true, false)
            .expect("storage endpoint resolver");
        let smithy_resolver = OutboundSmithyDnsResolver(resolver);
        let err = smithy_resolver
            .resolve_dns("localhost")
            .await
            .expect_err("OutboundSmithyDnsResolver must block loopback DNS answers when opt-in is off");
        assert!(
            err.to_string().contains("loopback") || err.source().is_some(),
            "unexpected DNS error: {err:?}"
        );

        spec.endpoint = "127.0.0.1:9000".to_string();
        if !loopback_replication_targets_allowed() {
            let err = standalone_build_remote_s3_config(&spec)
                .await
                .expect_err("loopback literal endpoint must be rejected by default");
            assert!(matches!(err, RemoteS3ClientError::EndpointNotAllowed(_)));
        }
    }

    #[tokio::test]
    async fn control_response_limit_caps_control_bodies_but_streams_successful_get_object() {
        let oversized = vec![b'x'; 128];
        let mut control_resp = HttpResponse::new(SmithyStatusCode::try_from(200).expect("200"), SdkBody::from(oversized.clone()));
        bound_control_response(&mut control_resp, Some("ListObjectsV2"), 64);
        let err = control_resp
            .into_body()
            .collect()
            .await
            .expect_err("ListObjectsV2 body above limit must fail");
        let mut found_limit_err = err.is::<http_body_util::LengthLimitError>();
        let mut source = err.source();
        while !found_limit_err && let Some(inner) = source {
            found_limit_err = inner.is::<http_body_util::LengthLimitError>();
            source = inner.source();
        }
        assert!(found_limit_err, "expected LengthLimitError in error chain, got: {err:?}");

        let mut get_ok = HttpResponse::new(SmithyStatusCode::try_from(200).expect("200"), SdkBody::from(oversized.clone()));
        bound_control_response(&mut get_ok, Some("GetObject"), 64);
        let collected = get_ok
            .into_body()
            .collect()
            .await
            .expect("200 GetObject body must remain unbounded for streaming")
            .to_bytes();
        assert_eq!(collected.len(), oversized.len());

        let mut get_err = HttpResponse::new(SmithyStatusCode::try_from(500).expect("500"), SdkBody::from(oversized));
        bound_control_response(&mut get_err, Some("GetObject"), 64);
        assert!(
            get_err.into_body().collect().await.is_err(),
            "non-2xx GetObject error XML must still be bounded"
        );
    }
}
