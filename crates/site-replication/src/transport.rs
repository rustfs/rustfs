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
use rustfs_s3_types::s3_error;

pub const SITE_REPLICATION_PEER_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub const SITE_REPLICATION_PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub const SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT: usize = 256;

pub const MAX_PEER_CA_CERT_PEM_SIZE: usize = 256 * 1024;

pub const ALLOW_LOOPBACK_REPLICATION_TARGET_ENV: &str = "RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET";

pub const SITE_REPLICATION_PEER_DERIVED_RULE_CONTRACT_CAPABILITY_PATH: &str =
    "/rustfs/admin/v3/site-replication/peer/edit-capabilities?capability=derived-rule-contract";

pub const RUSTFS_ADMIN_V3_PREFIX: &str = "/rustfs/admin/v3";

pub const MINIO_ADMIN_V3_PREFIX: &str = "/minio/admin/v3";

pub const MINIO_SITE_REPLICATION_PEER_JOIN_PATH: &str = "/minio/admin/v3/site-replication/peer/join";

#[derive(Clone)]
pub enum SiteReplicationPeerClientCacheEntry {
    Ready(reqwest::Client),
    Failed(String),
}

#[derive(Clone)]
pub struct SiteReplicationPeerClientCache {
    pub generation: u64,
    pub entry: SiteReplicationPeerClientCacheEntry,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerConnection {
    pub endpoint: Url,
    pub skip_tls_verify: bool,
    pub ca_cert_pem: String,
    // A legacy peer has revision zero. Initial identity probes have no scope.
    scope: Option<(String, u64)>,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct PeerClientKey {
    deployment_id: String,
    revision: u64,
    origin: Url,
    tls_generation: u64,
    ca_digest: [u8; 32],
    skip_tls_verify: bool,
    allow_loopback: bool,
}

static PEER_CLIENTS: LazyLock<moka::sync::Cache<PeerClientKey, reqwest::Client>> = LazyLock::new(|| {
    moka::sync::Cache::builder()
        .max_capacity(128)
        .time_to_idle(Duration::from_secs(60))
        .build()
});

#[derive(Deserialize, Default)]
pub struct PeerTlsFieldPresence {
    #[serde(rename = "skipTlsVerify")]
    pub skip_tls_verify: Option<IgnoredAny>,
    #[serde(rename = "caCertPem")]
    pub ca_cert_pem: Option<IgnoredAny>,
}

impl PeerTlsFieldPresence {
    pub fn has_skip_tls_verify(&self) -> bool {
        self.skip_tls_verify.is_some()
    }

    pub fn has_ca_cert_pem(&self) -> bool {
        self.ca_cert_pem.is_some()
    }
}

#[derive(Clone)]
pub struct PeerDnsResolver {
    pub allow_loopback: bool,
    #[cfg(any(test, feature = "test-util"))]
    pub overrides: Option<Arc<HashMap<String, Vec<IpAddr>>>>,
}

impl PeerDnsResolver {
    pub fn new(allow_loopback: bool) -> Self {
        Self {
            allow_loopback,
            #[cfg(any(test, feature = "test-util"))]
            overrides: None,
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn with_overrides(allow_loopback: bool, overrides: HashMap<String, Vec<IpAddr>>) -> Self {
        Self {
            allow_loopback,
            overrides: Some(Arc::new(overrides)),
        }
    }
}

impl reqwest::dns::Resolve for PeerDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        let allow_loopback = self.allow_loopback;
        #[cfg(any(test, feature = "test-util"))]
        let overrides = self.overrides.clone();
        Box::pin(async move {
            #[cfg(any(test, feature = "test-util"))]
            let overridden = overrides.as_ref().and_then(|entries| entries.get(&host)).cloned();
            #[cfg(not(any(test, feature = "test-util")))]
            let overridden: Option<Vec<IpAddr>> = None;

            let ips = if let Some(ips) = overridden {
                ips
            } else {
                tokio::net::lookup_host((host.as_str(), 0))
                    .await?
                    .map(|addr| addr.ip())
                    .collect()
            };
            let addrs = ips
                .into_iter()
                .filter(|ip| resolved_peer_ip_allowed(&host, *ip, allow_loopback))
                .map(|ip| SocketAddr::new(ip, 0))
                .collect::<Vec<_>>();
            if addrs.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("site replication DNS resolution for `{host}` returned no allowed addresses"),
                )
                .into());
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

impl PeerConnection {
    pub fn new(endpoint: &str, skip_tls_verify: bool, ca_cert_pem: &str) -> S3Result<Self> {
        validate_peer_connection_inner(endpoint, skip_tls_verify, ca_cert_pem, loopback_replication_targets_allowed())
    }

    pub fn endpoint(&self) -> &str {
        self.endpoint.as_str().trim_end_matches('/')
    }

    pub(crate) fn for_deployment(mut self, deployment_id: String, revision: u64) -> Self {
        if !deployment_id.is_empty() {
            self.scope = Some((deployment_id, revision));
        }
        self
    }

    pub fn uses_default_tls(&self) -> bool {
        !self.skip_tls_verify && self.ca_cert_pem.is_empty()
    }
}

impl TryFrom<&PeerInfo> for PeerConnection {
    type Error = S3Error;

    fn try_from(peer: &PeerInfo) -> Result<Self, Self::Error> {
        Ok(Self::new(&peer.endpoint, peer.skip_tls_verify, &peer.ca_cert_pem)?.for_deployment(peer.deployment_id.clone(), 0))
    }
}

impl TryFrom<&PeerSite> for PeerConnection {
    type Error = S3Error;

    fn try_from(site: &PeerSite) -> Result<Self, Self::Error> {
        Self::new(&site.endpoint, site.skip_tls_verify, &site.ca_cert_pem)
    }
}

static SITE_REPLICATION_PEER_CLIENT: LazyLock<Mutex<Option<SiteReplicationPeerClientCache>>> = LazyLock::new(|| Mutex::new(None));

pub fn site_replication_peer_client_cache_hit(
    cache: &Option<SiteReplicationPeerClientCache>,
    generation: u64,
) -> Option<S3Result<reqwest::Client>> {
    let cached = cache.as_ref()?;
    if cached.generation != generation {
        return None;
    }
    Some(match &cached.entry {
        SiteReplicationPeerClientCacheEntry::Ready(client) => Ok(client.clone()),
        SiteReplicationPeerClientCacheEntry::Failed(err) => Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("initialize site replication peer client failed: {err}"),
        )),
    })
}

pub struct SiteReplicationRuntime {
    pub state: SiteReplicationState,
    pub local_peer: PeerInfo,
    pub service_account_secret_key: String,
}

pub fn build_site_replication_peer_client(outbound_tls: &GlobalPublishedOutboundTlsState) -> S3Result<reqwest::Client> {
    build_site_replication_peer_client_with_resolver(outbound_tls, PeerDnsResolver::new(loopback_replication_targets_allowed()))
}

pub fn build_site_replication_peer_client_with_resolver(
    outbound_tls: &GlobalPublishedOutboundTlsState,
    resolver: PeerDnsResolver,
) -> S3Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .timeout(SITE_REPLICATION_PEER_REQUEST_TIMEOUT)
        .connect_timeout(SITE_REPLICATION_PEER_CONNECT_TIMEOUT)
        .pool_idle_timeout(Some(Duration::from_secs(60)))
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(resolver);

    if let Some(root_ca_pem) = outbound_tls.root_ca_pem.as_ref() {
        let mut reader = std::io::BufReader::new(root_ca_pem.as_slice());
        let certs_der = rustls_pki_types::CertificateDer::pem_reader_iter(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("failed to parse published site-replication CA certs: {e}"),
                )
            })?;

        for cert_der in certs_der {
            let cert = reqwest::Certificate::from_der(cert_der.as_ref()).map_err(|e| {
                S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("failed to load published site-replication CA cert: {e}"),
                )
            })?;
            builder = builder.add_root_certificate(cert);
        }
    }

    builder
        .build()
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("build site replication peer client failed: {e}")))
}

pub fn build_custom_site_replication_peer_client(
    outbound_tls: &GlobalPublishedOutboundTlsState,
    connection: &PeerConnection,
) -> S3Result<reqwest::Client> {
    build_custom_site_replication_peer_client_with_resolver(
        outbound_tls,
        connection,
        PeerDnsResolver::new(loopback_replication_targets_allowed()),
    )
}

pub fn build_custom_site_replication_peer_client_with_resolver(
    outbound_tls: &GlobalPublishedOutboundTlsState,
    connection: &PeerConnection,
    resolver: PeerDnsResolver,
) -> S3Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .timeout(SITE_REPLICATION_PEER_REQUEST_TIMEOUT)
        .connect_timeout(SITE_REPLICATION_PEER_CONNECT_TIMEOUT)
        .pool_idle_timeout(Some(Duration::from_secs(60)))
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(resolver)
        .danger_accept_invalid_certs(connection.skip_tls_verify);

    if let Some(root_ca_pem) = outbound_tls.root_ca_pem.as_ref() {
        let mut reader = std::io::BufReader::new(root_ca_pem.as_slice());
        let certs_der = rustls_pki_types::CertificateDer::pem_reader_iter(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("failed to parse published site-replication CA certs: {e}"),
                )
            })?;
        for cert_der in certs_der {
            let cert = reqwest::Certificate::from_der(cert_der.as_ref()).map_err(|e| {
                S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("failed to load published site-replication CA cert: {e}"),
                )
            })?;
            builder = builder.add_root_certificate(cert);
        }
    }
    if !connection.ca_cert_pem.is_empty() {
        for cert in parse_peer_ca_certificates(&connection.ca_cert_pem)? {
            builder = builder.add_root_certificate(cert);
        }
    }

    builder
        .build()
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("build site replication peer client failed: {e}")))
}

pub fn site_replication_peer_client(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<reqwest::Client>> {
    Box::pin(async move {
        let generation = host.current_outbound_tls_generation().0;
        let cache = SITE_REPLICATION_PEER_CLIENT.lock().await;
        if let Some(hit) = site_replication_peer_client_cache_hit(&cache, generation) {
            return hit;
        }
        drop(cache);

        let outbound_tls = host.current_outbound_tls_state().await;
        let built = build_site_replication_peer_client(&outbound_tls);
        let cache_entry = match &built {
            Ok(client) => SiteReplicationPeerClientCacheEntry::Ready(client.clone()),
            Err(err) => SiteReplicationPeerClientCacheEntry::Failed(err.to_string()),
        };

        let mut cache = SITE_REPLICATION_PEER_CLIENT.lock().await;
        if cache.as_ref().is_none_or(|cached| cached.generation <= generation) {
            *cache = Some(SiteReplicationPeerClientCache {
                generation,
                entry: cache_entry,
            });
        }

        built
    })
}

pub fn site_replication_client_for<'a>(
    host: &'static dyn SiteReplicationHost,
    connection: &'a PeerConnection,
) -> BoxFuture<'a, S3Result<reqwest::Client>> {
    Box::pin(async move {
        // Revalidate at the client boundary so callers cannot bypass endpoint/TLS policy.
        let allow_loopback = loopback_replication_targets_allowed();
        let validated = validate_peer_connection_inner(
            connection.endpoint(),
            connection.skip_tls_verify,
            &connection.ca_cert_pem,
            allow_loopback,
        )?;
        let key = connection.scope.as_ref().map(|(id, revision)| PeerClientKey {
            deployment_id: id.clone(),
            revision: *revision,
            origin: validated.endpoint.clone(),
            tls_generation: host.current_outbound_tls_generation().0,
            ca_digest: Sha256::digest(validated.ca_cert_pem.as_bytes()).into(),
            skip_tls_verify: validated.skip_tls_verify,
            allow_loopback,
        });
        if let Some(client) = key.as_ref().and_then(|key| PEER_CLIENTS.get(key)) {
            return Ok(client);
        }
        let outbound_tls = host.current_outbound_tls_state().await;
        let client = build_custom_site_replication_peer_client_with_resolver(
            &outbound_tls,
            &validated,
            PeerDnsResolver::new(allow_loopback),
        )?;
        // Registration probes must open a fresh connection. A TLS reload during
        // the await above binds this client to the snapshot actually used.
        if let Some(mut key) = key {
            key.tls_generation = outbound_tls.generation.0;
            PEER_CLIENTS.insert(key, client.clone());
        }
        Ok(client)
    })
}

pub fn runtime_peer_connection(peer: &PeerInfo) -> S3Result<PeerConnection> {
    PeerConnection::try_from(peer).map_err(|err| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("invalid persisted site replication peer `{}`: {err}", peer.endpoint),
        )
    })
}

/// Resolves the verified management endpoint for a stored peer. Peers without
/// a registration still use the legacy shared listener.
///
/// # Errors
///
/// Returns an error if a registration cannot be read or no longer matches the
/// peer's identity and data origin.
pub async fn runtime_peer_admin_connection(host: &dyn SiteReplicationHost, peer: &PeerInfo) -> S3Result<PeerConnection> {
    if let Ok(deployment_id) = Uuid::parse_str(&peer.deployment_id)
        && !deployment_id.is_nil()
        && let Some(binding) = admin_endpoint::load_site_admin_endpoint(host, deployment_id).await?
    {
        return binding.admin_connection(peer);
    }

    runtime_peer_connection(peer)
}

#[derive(Clone)]
pub struct PeerTransport {
    pub connection: PeerConnection,
    pub client: reqwest::Client,
}

impl PeerTransport {
    /// A registered origin can outlive its deployment. Confirm the live peer
    /// once per replay batch, before sending any queued changes. The individual
    /// writes still recheck the local registration and topology.
    pub(crate) async fn for_replay(
        host: &'static dyn SiteReplicationHost,
        peer: &PeerInfo,
        access_key: &str,
        secret_key: &str,
    ) -> S3Result<Self> {
        let unconfirmed =
            || S3Error::with_message(S3ErrorCode::PreconditionFailed, "site replication peer identity not confirmed");
        let expected = Uuid::parse_str(&peer.deployment_id)
            .ok()
            .filter(|id| !id.is_nil())
            .ok_or_else(unconfirmed)?;
        let transport = Self::for_runtime_peer(host, peer).await?;
        let (status, body) = PeerAdminRequest::get(
            host,
            &transport.connection,
            "/rustfs/admin/v3/site-replication/metainfo?peer-state=true",
            access_key,
        )
        .with_client(&transport.client)
        .send_raw::<()>(secret_key, None)
        .await?;
        if status != StatusCode::OK
            || !serde_json::from_slice::<SRInfo>(&body)
                .is_ok_and(|info| Uuid::parse_str(&info.deployment_id).ok() == Some(expected))
        {
            return Err(unconfirmed());
        }
        Ok(transport)
    }

    pub fn for_runtime_peer<'a>(host: &'static dyn SiteReplicationHost, peer: &'a PeerInfo) -> BoxFuture<'a, S3Result<Self>> {
        Box::pin(async move {
            let connection = runtime_peer_admin_connection(host, peer).await?;
            let client = site_replication_client_for(host, &connection).await.map_err(|err| {
                S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("initialize persisted site replication peer `{}` transport failed: {err}", peer.endpoint),
                )
            })?;
            Ok(Self { connection, client })
        })
    }
}

pub fn runtime_tls_enabled_with_local_https(local_endpoint_is_https: bool) -> bool {
    if !rustfs_utils::get_env_str(ENV_RUSTFS_TLS_PATH, DEFAULT_RUSTFS_TLS_PATH).is_empty() {
        return true;
    }

    local_endpoint_is_https
}

pub fn runtime_tls_enabled(host: &dyn SiteReplicationHost) -> bool {
    runtime_tls_enabled_with_local_https(host.local_endpoint_is_https())
}

pub fn loopback_replication_targets_allowed() -> bool {
    std::env::var(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV)
        .map(|value| value.eq_ignore_ascii_case("true") || value == "1")
        .unwrap_or(false)
}

pub fn validate_peer_egress(url: &Url, allow_loopback: bool) -> Result<(), OutboundUrlError> {
    match validate_outbound_url(url) {
        Ok(()) => Ok(()),
        Err(OutboundUrlError::ForbiddenHost {
            reason: "private address",
            ..
        }) => Ok(()),
        Err(OutboundUrlError::ForbiddenHost {
            reason: "loopback address" | "loopback host",
            ..
        }) if allow_loopback && peer_url_has_canonical_loopback_host(url) => Ok(()),
        Err(err) => Err(err),
    }
}

pub fn peer_url_has_canonical_loopback_host(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip == std::net::Ipv4Addr::LOCALHOST,
        Some(url::Host::Ipv6(ip)) => ip == std::net::Ipv6Addr::LOCALHOST,
        None => false,
    }
}

pub fn resolved_peer_ip_allowed(host: &str, ip: IpAddr, allow_loopback: bool) -> bool {
    let Ok(ip_url) = (match ip {
        IpAddr::V4(ip) => Url::parse(&format!("http://{ip}")),
        IpAddr::V6(ip) => Url::parse(&format!("http://[{ip}]")),
    }) else {
        return false;
    };
    match validate_outbound_url(&ip_url) {
        Ok(()) => true,
        Err(OutboundUrlError::ForbiddenHost {
            reason: "private address",
            ..
        }) => true,
        Err(OutboundUrlError::ForbiddenHost {
            reason: "loopback address",
            ..
        }) => {
            allow_loopback
                && host.eq_ignore_ascii_case("localhost")
                && matches!(ip, IpAddr::V4(std::net::Ipv4Addr::LOCALHOST) | IpAddr::V6(std::net::Ipv6Addr::LOCALHOST))
        }
        Err(_) => false,
    }
}

pub fn parse_peer_ca_certificates(ca_cert_pem: &str) -> S3Result<Vec<reqwest::Certificate>> {
    if ca_cert_pem.len() > MAX_PEER_CA_CERT_PEM_SIZE {
        return Err(s3_error!(InvalidRequest, "site replication CA certificate exceeds 256 KiB"));
    }
    if ca_cert_pem.contains("PRIVATE KEY-----") {
        return Err(s3_error!(
            InvalidRequest,
            "site replication CA certificate must not contain a private key"
        ));
    }

    let mut reader = std::io::BufReader::new(ca_cert_pem.as_bytes());
    let certs_der = rustls_pki_types::CertificateDer::pem_reader_iter(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid site replication CA certificate: {e}"))
        })?;
    if certs_der.is_empty() {
        return Err(s3_error!(
            InvalidRequest,
            "site replication CA certificate must contain at least one certificate"
        ));
    }

    let mut root_store = rustls::RootCertStore::empty();
    certs_der
        .into_iter()
        .map(|cert| {
            root_store.add(cert.clone()).map_err(|e| {
                S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid site replication CA certificate: {e}"))
            })?;
            reqwest::Certificate::from_der(cert.as_ref()).map_err(|e| {
                S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid site replication CA certificate: {e}"))
            })
        })
        .collect()
}

pub fn validate_peer_connection_inner(
    endpoint: &str,
    skip_tls_verify: bool,
    ca_cert_pem: &str,
    allow_loopback: bool,
) -> S3Result<PeerConnection> {
    let parsed = Url::parse(endpoint)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid site endpoint `{endpoint}`: {e}")))?;
    match parsed.scheme() {
        "http" | "https" => {}
        scheme => {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("invalid site endpoint `{endpoint}`: unsupported scheme `{scheme}`"),
            ));
        }
    }
    if parsed.host_str().is_none() {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!("invalid site endpoint `{endpoint}`: missing host"),
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(s3_error!(InvalidRequest, "invalid site endpoint `{endpoint}`: userinfo is not allowed"));
    }
    if parsed.path() != "/" || parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(s3_error!(
            InvalidRequest,
            "invalid site endpoint `{endpoint}`: endpoint must be an origin"
        ));
    }
    validate_peer_egress(&parsed, allow_loopback)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid site endpoint `{endpoint}`: {e}")))?;

    if ca_cert_pem.len() > MAX_PEER_CA_CERT_PEM_SIZE {
        return Err(s3_error!(InvalidRequest, "site replication CA certificate exceeds 256 KiB"));
    }
    let ca_cert_pem = ca_cert_pem.trim();
    if parsed.scheme() != "https" && (skip_tls_verify || !ca_cert_pem.is_empty()) {
        return Err(s3_error!(InvalidRequest, "site replication TLS settings require an HTTPS endpoint"));
    }
    if skip_tls_verify && !ca_cert_pem.is_empty() {
        return Err(s3_error!(InvalidRequest, "skipTLSVerify and caCertPem are mutually exclusive"));
    }
    if !ca_cert_pem.is_empty() {
        parse_peer_ca_certificates(ca_cert_pem)?;
    }

    Ok(PeerConnection {
        endpoint: parsed,
        skip_tls_verify,
        ca_cert_pem: ca_cert_pem.to_string(),
        scope: None,
    })
}

pub fn site_replication_peer_wire_path(path: &str) -> String {
    let (path_only, query) = path
        .split_once('?')
        .map(|(path, query)| (path, Some(query)))
        .unwrap_or((path, None));
    let wire_path = if let Some(suffix) = path_only.strip_prefix(RUSTFS_ADMIN_V3_PREFIX) {
        format!("{MINIO_ADMIN_V3_PREFIX}{suffix}")
    } else {
        path_only.to_string()
    };

    match query {
        Some(query) => format!("{wire_path}?{query}"),
        None => wire_path,
    }
}

pub fn site_replication_peer_payload_encrypted(wire_path: &str) -> bool {
    // MinIO's SRPeerJoin handler force-decrypts the request body, so the
    // peer/join payload must always travel encrypted.
    wire_path.split_once('?').map(|(path, _)| path).unwrap_or(wire_path) == MINIO_SITE_REPLICATION_PEER_JOIN_PATH
}

pub fn site_replication_peer_payload(path: &str, secret_key: &str, payload: Vec<u8>) -> S3Result<(Vec<u8>, &'static str)> {
    if site_replication_peer_payload_encrypted(path) {
        // The encrypted branch fires only for the `/minio/admin/...` peer-join
        // wire path, where `crate::admin::utils::encode_compatible_admin_payload`
        // unconditionally takes its compat-encryption arm — inlined here so
        // this module does not import the interface layer.
        let encrypted = rustfs_crypto::encrypt_stream_io(secret_key.as_bytes(), &payload)
            .map_err(|e| s3_error!(InternalError, "failed to encrypt MinIO admin payload: {}", e))?;
        Ok((encrypted, "application/octet-stream"))
    } else {
        Ok((payload, "application/json"))
    }
}

pub fn site_replication_peer_url(connection: &PeerConnection, wire_path: &str) -> S3Result<Url> {
    let path = wire_path.split_once('?').map_or(wire_path, |(path, _)| path);
    if !path.starts_with('/') || path.starts_with("//") {
        return Err(s3_error!(InvalidRequest, "invalid site replication peer path"));
    }
    connection
        .endpoint
        .join(wire_path)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid site replication peer path: {e}")))
}

/// One peer admin request, collapsing the formerly-duplicated PUT/GET
/// dispatch bodies (backlog#1840 PR2): wire-path mapping, URL/authority
/// derivation, payload wire-encoding, SigV4 signing, transport-error
/// classification, and the response read live here once. The option axes are
/// the method, an optional pre-resolved client, the service-account secret
/// candidates, and the retry-event bookkeeping.
pub struct PeerAdminRequest<'a> {
    host: &'static dyn SiteReplicationHost,
    connection: &'a PeerConnection,
    path: &'a str,
    access_key: &'a str,
    session_token: &'a str,
    method: Method,
    client: Option<&'a reqwest::Client>,
}

impl<'a> PeerAdminRequest<'a> {
    pub fn put(
        host: &'static dyn SiteReplicationHost,
        connection: &'a PeerConnection,
        path: &'a str,
        access_key: &'a str,
    ) -> Self {
        Self {
            host,
            connection,
            path,
            access_key,
            session_token: "",
            method: Method::PUT,
            client: None,
        }
    }

    pub fn get(
        host: &'static dyn SiteReplicationHost,
        connection: &'a PeerConnection,
        path: &'a str,
        access_key: &'a str,
    ) -> Self {
        Self {
            method: Method::GET,
            ..Self::put(host, connection, path, access_key)
        }
    }

    pub fn with_session_token(mut self, session_token: &'a str) -> Self {
        self.session_token = session_token;
        self
    }

    pub fn post(
        host: &'static dyn SiteReplicationHost,
        connection: &'a PeerConnection,
        path: &'a str,
        access_key: &'a str,
    ) -> Self {
        Self {
            method: Method::POST,
            ..Self::put(host, connection, path, access_key)
        }
    }

    pub fn with_client(mut self, client: &'a reqwest::Client) -> Self {
        self.client = Some(client);
        self
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn method(&self) -> &Method {
        &self.method
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn path(&self) -> &str {
        self.path
    }

    fn resolved_client(&self) -> BoxFuture<'_, S3Result<reqwest::Client>> {
        Box::pin(async move {
            match self.client {
                Some(client) => Ok(client.clone()),
                None => site_replication_client_for(self.host, self.connection).await,
            }
        })
    }

    /// Send and return the raw status/body without a success check. `body` is
    /// the JSON payload of a `PUT` (serialized and wire-encoded here, which
    /// is where the peer-join encryption applies); `None` sends a bodiless
    /// request (the `GET` flavor).
    pub fn send_raw<'b, T: Serialize>(
        &'b self,
        secret_key: &'b str,
        body: Option<&T>,
    ) -> BoxFuture<'b, S3Result<(StatusCode, Vec<u8>)>> {
        let serialized_body = body.map(serialize_peer_body).transpose();
        self.send_raw_serialized(secret_key, serialized_body)
    }

    fn send_raw_serialized<'b>(
        &'b self,
        secret_key: &'b str,
        serialized_body: Result<Option<Vec<u8>>, String>,
    ) -> BoxFuture<'b, S3Result<(StatusCode, Vec<u8>)>> {
        Box::pin(async move {
            let client = self.resolved_client().await?;
            let path = site_replication_peer_wire_path(self.path);
            let url = site_replication_peer_url(self.connection, &path)?;
            let uri = url
                .as_str()
                .parse::<Uri>()
                .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid peer endpoint: {e}")))?;
            let authority = uri
                .authority()
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, "peer endpoint missing authority".to_string()))?
                .to_string();
            let payload = serialized_body
                .map_err(|msg| S3Error::with_message(S3ErrorCode::InternalError, msg))?
                .map(|payload| site_replication_peer_payload(&path, secret_key, payload))
                .transpose()?;

            let mut request = http::Request::builder()
                .method(self.method.clone())
                .uri(uri)
                .header(HOST, authority)
                .header("x-amz-content-sha256", UNSIGNED_PAYLOAD);
            if let Some((_, content_type)) = &payload {
                request = request.header(CONTENT_TYPE, *content_type);
            }
            let signed = sign_v4(
                request
                    .body(rustfs_s3_types::Body::empty())
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("build peer request failed: {e}")))?,
                payload.as_ref().map(|(payload, _)| payload.len() as i64).unwrap_or(0),
                self.access_key,
                secret_key,
                self.session_token,
                self.host.current_region().as_deref().unwrap_or("us-east-1"),
            );

            let mut req = client.request(self.method.clone(), url.clone());
            for (name, value) in signed.headers() {
                req = req.header(name, value);
            }
            if let Some((payload, _)) = payload {
                req = req.body(payload);
            }

            let response = req.send().await.map_err(|e| {
                let classify = classify_peer_transport_error(e.is_connect(), e.is_timeout(), &e.to_string());
                S3Error::with_message(S3ErrorCode::InternalError, format!("peer request to {url} failed ({classify}): {e}"))
            })?;

            let status = response.status();
            let body = response
                .bytes()
                .await
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("read peer response failed: {e}")))?;

            Ok((status, body.to_vec()))
        })
    }

    /// `PUT` with a success check; a non-success status becomes an error
    /// naming the peer endpoint and the caller's path.
    pub fn send<'b, T: Serialize>(&'b self, secret_key: &'b str, body: &T) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.send_serialized(secret_key, serialize_peer_body(body))
    }

    fn send_serialized<'b>(
        &'b self,
        secret_key: &'b str,
        serialized_body: Result<Vec<u8>, String>,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        Box::pin(async move {
            let (status, body) = self.send_raw_serialized(secret_key, serialized_body.map(Some)).await?;
            if status.is_success() {
                return Ok(body);
            }

            let detail = String::from_utf8_lossy(&body).into_owned();
            Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                format!(
                    "peer request to {}{} failed with {status}: {detail}",
                    self.connection.endpoint(),
                    self.path
                ),
            ))
        })
    }

    /// Bodiless `GET` with a success check; a non-success status becomes an
    /// error naming the resolved wire URL.
    pub fn send_get<'b>(&'b self, secret_key: &'b str) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        Box::pin(async move {
            let (status, body) = self.send_raw_serialized(secret_key, Ok(None)).await?;
            if !status.is_success() {
                let url = site_replication_peer_url(self.connection, &site_replication_peer_wire_path(self.path))?;
                let detail = String::from_utf8_lossy(&body).into_owned();
                return Err(S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("peer request to {url} failed with {status}: {detail}"),
                ));
            }

            Ok(body)
        })
    }

    /// Try each distinct non-empty service-account secret until one is
    /// accepted; stop early on an error that cannot be a secret mismatch.
    pub fn send_with_secret_candidates<'b, T: Serialize>(
        &'b self,
        secret_candidates: &'b [String],
        body: &T,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.send_with_secret_candidates_serialized(secret_candidates, serialize_peer_body(body))
    }

    fn send_with_secret_candidates_serialized<'b>(
        &'b self,
        secret_candidates: &'b [String],
        serialized_body: Result<Vec<u8>, String>,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        Box::pin(async move {
            let client = self.resolved_client().await?;
            let request = PeerAdminRequest {
                host: self.host,
                connection: self.connection,
                path: self.path,
                access_key: self.access_key,
                session_token: self.session_token,
                method: self.method.clone(),
                client: Some(&client),
            };
            let mut tried = HashSet::new();
            let mut errors = Vec::new();

            for secret_key in secret_candidates.iter().filter(|secret_key| !secret_key.is_empty()) {
                if !tried.insert(secret_key.as_str()) {
                    continue;
                }

                match request.send_serialized(secret_key, serialized_body.clone()).await {
                    Ok(body) => return Ok(body),
                    Err(err) => {
                        let detail = format!("{err}");
                        let may_retry_with_next_secret = peer_error_may_be_secret_mismatch(&detail);
                        errors.push(summarize_peer_error_detail(&detail));
                        if !may_retry_with_next_secret {
                            break;
                        }
                    }
                }
            }

            Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                format!(
                    "peer request to {}{} failed with all service-account secrets: {}",
                    self.connection.endpoint(),
                    self.path,
                    errors.join("; ")
                ),
            ))
        })
    }

    /// [`Self::send`] plus the retry-queue bookkeeping: a success settles the
    /// peer/path's queued event, a failure enqueues one.
    pub fn send_with_retry_event<'b, T: Serialize>(
        &'b self,
        peer: &'b PeerInfo,
        secret_key: &'b str,
        body: &T,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        self.send_with_retry_event_serialized(peer, secret_key, serialize_peer_body(body))
    }

    fn send_with_retry_event_serialized<'b>(
        &'b self,
        peer: &'b PeerInfo,
        secret_key: &'b str,
        serialized_body: Result<Vec<u8>, String>,
    ) -> BoxFuture<'b, S3Result<Vec<u8>>> {
        Box::pin(async move {
            match self.send_serialized(secret_key, serialized_body).await {
                Ok(body) => {
                    dequeue_site_replication_retry_event(self.host, peer, self.path).await;
                    Ok(body)
                }
                Err(err) => {
                    enqueue_site_replication_retry_event(self.host, peer, self.path, &err).await;
                    Err(err)
                }
            }
        })
    }
}

pub fn classify_peer_transport_error(is_connect: bool, is_timeout: bool, detail: &str) -> &'static str {
    let detail = detail.to_ascii_lowercase();
    if is_connect && detail.contains("dns") {
        "dns resolution"
    } else if is_connect && (detail.contains("certificate") || detail.contains("tls")) {
        "tls handshake"
    } else if is_connect {
        "connect"
    } else if is_timeout {
        "timeout"
    } else {
        "request"
    }
}

pub fn peer_error_may_be_secret_mismatch(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    detail.contains("signaturedoesnotmatch")
        || detail.contains("accessdenied")
        || detail.contains("forbidden")
        || detail.contains("401")
        || detail.contains("403")
}

pub fn runtime_site_replication_targets(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<Option<SiteReplicationRuntime>>> {
    Box::pin(async move {
        let state = load_site_replication_state(host).await?;
        if !state.enabled() || state.service_account_access_key.is_empty() {
            return Ok(None);
        }

        let service_account_secret_key =
            match site_replicator_service_account_secret(host, &state.service_account_access_key).await {
                Ok(secret) => secret,
                Err(err) => {
                    let Some(secret) = legacy_site_replicator_state_secret(&state) else {
                        return Err(err);
                    };
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "legacy_state_service_account_secret_fallback",
                        error = ?err,
                        "admin site replication state"
                    );
                    secret
                }
            };
        let local_peer = current_local_runtime_peer(host, &state);
        Ok(Some(SiteReplicationRuntime {
            state,
            local_peer,
            service_account_secret_key,
        }))
    })
}

fn serialize_peer_body<T: Serialize>(body: &T) -> Result<Vec<u8>, String> {
    serde_json::to_vec(body).map_err(|e| format!("serialize peer request failed: {e}"))
}

pub fn broadcast_site_replication_json<'a, T: Serialize>(
    host: &'static dyn SiteReplicationHost,
    path: &'a str,
    body: &T,
) -> BoxFuture<'a, S3Result<()>> {
    broadcast_site_replication_serialized(host, path, serialize_peer_body(body))
}

fn broadcast_site_replication_serialized<'a>(
    host: &'static dyn SiteReplicationHost,
    path: &'a str,
    serialized_body: Result<Vec<u8>, String>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let Some(runtime) = runtime_site_replication_targets(host).await? else {
            return Ok(());
        };
        broadcast_site_replication_serialized_with_runtime(host, &runtime, path, serialized_body).await
    })
}

/// PUT `body` to `path` on every remote peer of the runtime.
///
/// Every peer is attempted: one peer's failure — transport construction
/// included — must not skip the peers that follow it in deployment-id order,
/// or they silently miss the change with no retry record (backlog#2293). A
/// success settles the peer/path's queued retry event, a failure enqueues one
/// under the request `path` (so the drain classifies it as today), and the
/// first error is returned once all peers were attempted.
pub fn broadcast_site_replication_json_with_runtime<'a, T: Serialize>(
    host: &'static dyn SiteReplicationHost,
    runtime: &'a SiteReplicationRuntime,
    path: &'a str,
    body: &T,
) -> BoxFuture<'a, S3Result<()>> {
    broadcast_site_replication_serialized_with_runtime(host, runtime, path, serialize_peer_body(body))
}

fn broadcast_site_replication_serialized_with_runtime<'a>(
    host: &'static dyn SiteReplicationHost,
    runtime: &'a SiteReplicationRuntime,
    path: &'a str,
    serialized_body: Result<Vec<u8>, String>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let state = &runtime.state;
        let local_peer = &runtime.local_peer;
        let mut first_error: Option<S3Error> = None;

        for peer in state.peers.values() {
            if peer.deployment_id == local_peer.deployment_id || same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
                continue;
            }

            let sent = match PeerTransport::for_runtime_peer(host, peer).await {
                Ok(transport) => PeerAdminRequest::put(host, &transport.connection, path, &state.service_account_access_key)
                    .with_client(&transport.client)
                    .send_with_retry_event_serialized(peer, &runtime.service_account_secret_key, serialized_body.clone())
                    .await
                    .map(|_| ()),
                Err(err) => {
                    enqueue_site_replication_retry_event(host, peer, path, &err).await;
                    Err(err)
                }
            };
            if let Err(err) = sent {
                first_error.get_or_insert(err);
            }
        }

        first_error.map_or(Ok(()), Err)
    })
}

pub fn parse_endpoint_refresh_status(peer: &PeerInfo, body: &[u8]) -> S3Result<()> {
    let status: ReplicateEditStatus = serde_json::from_slice(body).map_err(|_| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("peer {} does not support endpoint target refresh", peer.endpoint),
        )
    })?;
    if status.success {
        Ok(())
    } else {
        Err(S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("peer {} failed endpoint target refresh: {}", peer.endpoint, status.err_detail),
        ))
    }
}

pub fn peer_capability_response_supported(peer: &PeerInfo, status: StatusCode, body: &[u8]) -> S3Result<bool> {
    if status.is_success() {
        return Ok(parse_endpoint_refresh_status(peer, body).is_ok());
    }
    if matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED) {
        return Ok(false);
    }

    Err(S3Error::with_message(
        S3ErrorCode::InternalError,
        format!("probe site replication capability on peer {} failed with {status}", peer.endpoint),
    ))
}

pub fn summarize_peer_error_detail(detail: &str) -> String {
    let detail = detail.trim();
    let detail_chars = detail.chars().count();
    if detail_chars <= SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT {
        return detail.to_string();
    }

    // Keep both ends: nested peer errors append the decisive status/code at
    // the tail, so a prefix-only cut drops exactly the part an operator needs.
    let ellipsis = " ... (truncated) ... ";
    let budget = SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT.saturating_sub(ellipsis.chars().count());
    let head_chars = budget / 2;
    let tail_chars = budget - head_chars;
    let head: String = detail.chars().take(head_chars).collect();
    let tail: String = detail.chars().skip(detail_chars.saturating_sub(tail_chars)).collect();
    format!("{head}{ellipsis}{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::TEST_HOST;
    use serial_test::serial;

    #[test]
    fn test_summarize_peer_error_detail_keeps_head_and_tail() {
        let detail = format!("HEAD{}TAIL", "x".repeat(SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT * 2));
        let summary = summarize_peer_error_detail(&detail);
        assert!(summary.starts_with("HEAD"));
        assert!(summary.ends_with("TAIL"));
        assert!(summary.contains("(truncated)"));
        assert!(summary.chars().count() <= SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT);
    }

    #[test]
    fn test_summarize_peer_error_detail_passes_short_details_through() {
        assert_eq!(summarize_peer_error_detail("  short error  "), "short error");
    }

    #[tokio::test]
    async fn runtime_peer_admin_connection_preserves_legacy_ids_and_refuses_failed_registration_reads() {
        let mut peer = PeerInfo {
            endpoint: "https://site.example.com:9000".to_string(),
            deployment_id: "legacy-deployment".to_string(),
            ..Default::default()
        };
        assert_eq!(
            runtime_peer_admin_connection(&TEST_HOST, &peer)
                .await
                .expect("legacy peer origin")
                .endpoint(),
            peer.endpoint
        );

        peer.deployment_id = Uuid::new_v4().to_string();
        let error = runtime_peer_admin_connection(&TEST_HOST, &peer)
            .await
            .expect_err("an unreadable registration must not send credentials to the data origin");
        assert_eq!(error.code(), &S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn peer_capability_request_signs_the_admin_session_token() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("listen for peer probe");
        let endpoint = format!("http://{}", listener.local_addr().expect("listener address"));
        let connection = PeerConnection {
            endpoint: Url::parse(&endpoint).expect("valid local test URL"),
            skip_tls_verify: false,
            ca_cert_pem: String::new(),
            scope: None,
        };
        let client = reqwest::Client::builder().no_proxy().build().expect("build loopback client");
        let request = PeerAdminRequest::get(&TEST_HOST, &connection, "/capabilities?local=true", "test-access-key")
            .with_session_token("test-session-token")
            .with_client(&client);
        let peer = async {
            let (socket, _) = listener.accept().await.expect("accept peer probe");
            let mut socket = BufReader::new(socket);
            let mut saw_token = false;
            let mut signed_token = false;
            loop {
                let mut line = String::new();
                let read = socket.read_line(&mut line).await.expect("read peer header");
                if read == 0 || line == "\r\n" {
                    break;
                }
                let lower = line.to_ascii_lowercase();
                saw_token |= lower.trim_end() == "x-amz-security-token: test-session-token";
                signed_token |= lower.starts_with("authorization:") && lower.contains("x-amz-security-token");
            }
            socket
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("respond to peer probe");
            assert!(saw_token && signed_token, "the capability request must carry and sign the session token");
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(request.send_get("test-secret-key"), peer) })
                .await
                .expect("peer probe should finish");
        assert!(result.is_ok());
    }

    #[tokio::test]
    #[serial]
    async fn test_site_replication_peer_client_rebuilds_when_generation_changes() {
        let previous_generation = TEST_HOST.current_outbound_tls_generation().0;
        let previous_cache = {
            let mut cache = SITE_REPLICATION_PEER_CLIENT.lock().await;
            let snapshot = cache.clone();
            *cache = None;
            snapshot
        };

        crate::tests::set_test_outbound_tls_generation(101);
        site_replication_peer_client(&TEST_HOST)
            .await
            .expect("initial client build should succeed");
        let cache = SITE_REPLICATION_PEER_CLIENT.lock().await;
        let cached = cache.as_ref().expect("cache should be populated");
        assert_eq!(cached.generation, 101);
        assert!(matches!(cached.entry, SiteReplicationPeerClientCacheEntry::Ready(_)));
        drop(cache);

        crate::tests::set_test_outbound_tls_generation(102);
        site_replication_peer_client(&TEST_HOST)
            .await
            .expect("new generation should rebuild client");
        let cache = SITE_REPLICATION_PEER_CLIENT.lock().await;
        let cached = cache.as_ref().expect("cache should be populated");
        assert_eq!(cached.generation, 102);
        assert!(matches!(cached.entry, SiteReplicationPeerClientCacheEntry::Ready(_)));

        drop(cache);
        crate::tests::set_test_outbound_tls_generation(previous_generation);
        let mut cache = SITE_REPLICATION_PEER_CLIENT.lock().await;
        *cache = previous_cache;
    }
}
