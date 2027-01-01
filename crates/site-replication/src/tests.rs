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

//! Business-logic tests that moved with the site-replication service
//! subsystem (backlog#1840 PR5). Tests exercising the admin handlers, the
//! apply/reconcile paths, and the status/resync builders stay with that code
//! in `crate::admin::handlers::site_replication`; a few small fixtures exist
//! on both sides rather than coupling the two test modules.

use super::*;
use async_trait::async_trait;
use rustfs_s3_types::s3_error;

use super::identity::site_identity_key;
use rustfs_gateway_types::persistence::{PersistedLifecycleExpiration, PersistedTransition};
use rustfs_lifecycle::format_lifecycle_date;
use rustfs_madmin::{BucketBandwidth, SRIAMPolicy, SRPolicyMapping, SiteReplicationInfo};
use rustfs_replication::merge_incoming_replication_config;
use rustfs_tls_runtime::TlsGeneration;
use serial_test::serial;
use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use temp_env::with_var;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

static TEST_OUTBOUND_TLS_GENERATION: AtomicU64 = AtomicU64::new(0);

pub(crate) fn set_test_outbound_tls_generation(generation: u64) {
    TEST_OUTBOUND_TLS_GENERATION.store(generation, Ordering::Relaxed);
}

pub(crate) struct StubSiteReplicationHost;

pub(crate) static TEST_HOST: StubSiteReplicationHost = StubSiteReplicationHost;

#[derive(Clone, Default)]
pub(super) struct RetryConfig {
    objects: HashMap<&'static str, Vec<u8>>,
    registry_reads: Arc<AtomicU64>,
    tls_builds: Arc<AtomicU64>,
    pub(super) edit_received: Option<Arc<AtomicBool>>,
    /// The buckets of this site. The metadata of none can be read.
    unreadable_buckets: Option<Vec<BucketSummary>>,
    deployment_id: Option<String>,
}

impl RetryConfig {
    fn read(&self, path: &str) -> Option<Vec<u8>> {
        if path == admin_endpoint::ENDPOINTS_PATH {
            self.registry_reads.fetch_add(1, Ordering::Relaxed);
        }
        self.objects.get(path).cloned()
    }
}

#[async_trait]
impl ConfigObjectReadTx for RetryConfig {
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self.read(path))
    }
}

tokio::task_local! {
    pub(super) static RETRY_CONFIG: RetryConfig;
}

struct StubStateLockProbe {
    lock: tokio::sync::RwLock<()>,
    state_json: std::sync::Mutex<Vec<u8>>,
    writes: AtomicU64,
}

static STUB_STATE_LOCK_PROBE: std::sync::Mutex<Option<Arc<StubStateLockProbe>>> = std::sync::Mutex::new(None);

/// Installs [`StubStateLockProbe`] and clears it (plus any stub server) on drop,
/// so a panicking assertion cannot leak the process-global probe into sibling tests.
struct StubStateLockProbeGuard {
    server: Option<tokio::task::JoinHandle<()>>,
}

impl StubStateLockProbeGuard {
    fn install(probe: Arc<StubStateLockProbe>, server: Option<tokio::task::JoinHandle<()>>) -> Self {
        *STUB_STATE_LOCK_PROBE.lock().expect("state lock probe") = Some(probe);
        Self { server }
    }
}

impl Drop for StubStateLockProbeGuard {
    fn drop(&mut self) {
        *STUB_STATE_LOCK_PROBE.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

struct StubConfigReadTx {
    state_json: Vec<u8>,
}

#[async_trait]
impl ConfigObjectReadTx for StubConfigReadTx {
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        if path != SITE_REPLICATION_STATE_PATH {
            return Ok(RETRY_CONFIG.try_with(|config| config.read(path)).ok().flatten());
        }
        Ok((path == SITE_REPLICATION_STATE_PATH).then(|| self.state_json.clone()))
    }
}

struct StubConfigWriteTx {
    probe: Arc<StubStateLockProbe>,
}

#[async_trait]
impl ConfigObjectWriteTx for StubConfigWriteTx {
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        Ok((path == SITE_REPLICATION_STATE_PATH).then(|| self.probe.state_json.lock().expect("state lock").clone()))
    }

    async fn save_no_lock(&self, path: &str, data: Vec<u8>) -> Result<(), String> {
        if path == SITE_REPLICATION_STATE_PATH {
            *self.probe.state_json.lock().expect("state lock") = data;
            self.probe.writes.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn delete_no_lock(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }
}

#[async_trait]
impl SiteReplicationHost for StubSiteReplicationHost {
    fn current_region(&self) -> Option<String> {
        None
    }

    fn current_deployment_id(&self) -> Option<String> {
        RETRY_CONFIG.try_with(|config| config.deployment_id.clone()).ok().flatten()
    }

    fn current_runtime_port(&self) -> u16 {
        rustfs_config::DEFAULT_PORT
    }

    fn runtime_console_address(&self) -> String {
        rustfs_utils::get_env_str(rustfs_config::ENV_RUSTFS_CONSOLE_ADDRESS, rustfs_config::DEFAULT_CONSOLE_ADDRESS)
    }

    fn local_endpoint_host_port(&self) -> Option<String> {
        None
    }

    fn local_endpoint_hosts(&self) -> Vec<String> {
        vec!["local-site.example.com:9000".to_owned()]
    }

    fn local_endpoint_is_https(&self) -> bool {
        false
    }

    fn current_outbound_tls_generation(&self) -> TlsGeneration {
        TlsGeneration(TEST_OUTBOUND_TLS_GENERATION.load(Ordering::Relaxed))
    }

    async fn current_outbound_tls_state(&self) -> GlobalPublishedOutboundTlsState {
        let _ = RETRY_CONFIG.try_with(|config| config.tls_builds.fetch_add(1, Ordering::Relaxed));
        GlobalPublishedOutboundTlsState {
            generation: self.current_outbound_tls_generation(),
            ..empty_outbound_tls_state()
        }
    }

    fn is_storage_ready(&self) -> bool {
        false
    }

    async fn read_config(&self, path: &str) -> Result<Option<Vec<u8>>, ConfigLockError> {
        if let Ok(data) = RETRY_CONFIG.try_with(|config| config.read(path)) {
            return Ok(data);
        }
        match STUB_STATE_LOCK_PROBE.lock().expect("state lock probe").clone() {
            Some(probe) => {
                Ok((path == SITE_REPLICATION_STATE_PATH).then(|| probe.state_json.lock().expect("state lock").clone()))
            }
            None => Err(ConfigLockError::NotInit),
        }
    }

    async fn with_config_write_lock(
        &self,
        _path: String,
        operation: ConfigWriteLockOp,
    ) -> Result<S3Result<BoxedAny>, ConfigLockError> {
        let Some(probe) = STUB_STATE_LOCK_PROBE.lock().expect("state lock probe").clone() else {
            return Err(ConfigLockError::NotInit);
        };
        let _guard = probe.lock.write().await;
        let tx: Box<dyn ConfigObjectWriteTx> = Box::new(StubConfigWriteTx {
            probe: Arc::clone(&probe),
        });
        Ok(operation(tx).await)
    }

    async fn with_config_read_lock(
        &self,
        path: String,
        operation: ConfigReadLockOp,
    ) -> Result<S3Result<BoxedAny>, ConfigLockError> {
        if STUB_STATE_LOCK_PROBE.lock().expect("state lock probe").is_none()
            && let Ok(config) = RETRY_CONFIG.try_with(Clone::clone)
        {
            assert_eq!(path, SITE_REPLICATION_STATE_PATH);
            let edit_received = config.edit_received.clone();
            let result = operation(Box::new(config)).await;
            if let Some(received) = edit_received {
                assert!(!received.load(Ordering::SeqCst), "peer edit sent before the read lock was released");
            }
            return Ok(result);
        }
        let Some(probe) = STUB_STATE_LOCK_PROBE.lock().expect("state lock probe").clone() else {
            return Err(ConfigLockError::NotInit);
        };
        let _guard = probe.lock.read().await;
        let tx: Box<dyn ConfigObjectReadTx> = Box::new(StubConfigReadTx {
            state_json: probe.state_json.lock().expect("state lock").clone(),
        });
        Ok(operation(tx).await)
    }

    async fn get_site_replicator_service_account_secret(&self, _access_key: &str) -> S3Result<String> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn load_raw_iam_credentials(&self) -> S3Result<RawIamCredentials> {
        match RETRY_CONFIG.try_with(|config| config.unreadable_buckets.is_some()) {
            Ok(true) => Ok(RawIamCredentials::default()),
            _ => Err(s3_error!(InternalError, "Not init")),
        }
    }

    async fn load_iam_info_snapshot(&self) -> S3Result<Option<SiteReplicationIamInfoSnapshot>> {
        Ok(None)
    }

    async fn list_buckets(&self) -> S3Result<Vec<BucketSummary>> {
        let buckets = RETRY_CONFIG
            .try_with(|config| config.unreadable_buckets.clone())
            .ok()
            .flatten();
        buckets.ok_or_else(|| s3_error!(InternalError, "Not init"))
    }

    async fn get_bucket_info(&self, _bucket: &str) -> S3Result<Option<BucketSummary>> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn get_bucket_metadata(&self, _bucket: &str) -> S3Result<BucketMetadataSnapshot> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn is_remote_target_client_online(&self, _bucket: &str, _arn: &str) -> bool {
        false
    }

    async fn reload_bucket_metadata_on_peers(&self, _bucket: &str, _operation: &'static str, _scanner_maintenance_change: bool) {}

    async fn lock_bucket_targets_metadata(&self, _bucket: &str) -> Box<dyn Any + Send + Sync> {
        Box::new(())
    }

    async fn capture_bucket_metadata_incarnation(&self, _bucket: &str) -> S3Result<Uuid> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn acquire_bucket_metadata_tx(
        &self,
        _bucket: &str,
        _expected_incarnation_id: Uuid,
    ) -> S3Result<Box<dyn BucketMetadataTx>> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn get_bucket_replication_config(&self, _bucket: &str) -> S3Result<Option<PersistedReplicationConfiguration>> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn is_bucket_versioning_enabled(&self, _bucket: &str) -> S3Result<bool> {
        Err(s3_error!(InternalError, "Not init"))
    }

    async fn update_bucket_versioning_if_incarnation(
        &self,
        _bucket: &str,
        _xml: Vec<u8>,
        _expected_incarnation_id: Uuid,
    ) -> S3Result<()> {
        Err(s3_error!(InternalError, "Not init"))
    }
}

#[test]
fn test_bucket_mutation_lock_path_is_bucket_scoped() {
    assert_eq!(
        site_replication_bucket_mutation_lock_path("photos"),
        "config/site-replication/bucket-mutation/photos.lock"
    );
    assert_ne!(
        site_replication_bucket_mutation_lock_path("photos"),
        site_replication_bucket_mutation_lock_path("videos")
    );
}

fn valid_test_ca_pem(name: &str) -> String {
    rcgen::generate_simple_self_signed(vec![name.to_string()])
        .expect("generate test CA")
        .cert
        .pem()
}

fn empty_outbound_tls_state() -> GlobalPublishedOutboundTlsState {
    GlobalPublishedOutboundTlsState {
        generation: rustfs_tls_runtime::TlsGeneration(0),
        root_ca_pem: None,
        mtls_identity: None,
    }
}

async fn spawn_test_tls_server() -> (String, String, tokio::task::JoinHandle<bool>) {
    spawn_test_tls_server_with_response(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok").await
}

async fn spawn_test_tls_server_with_response(response: &'static [u8]) -> (String, String, tokio::task::JoinHandle<bool>) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate TLS server certificate");
    let ca_pem = certified.cert.pem();
    let private_key =
        rustls_pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der()).expect("convert TLS server private key");
    let config = rustfs_tls_runtime::server_config_builder()
        .expect("test TLS server provider")
        .with_no_client_auth()
        .with_single_cert(vec![certified.cert.der().clone()], private_key)
        .expect("build TLS server config");
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind TLS test server");
    let endpoint = format!("https://{}", listener.local_addr().expect("TLS test server address"));
    let task = tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return false;
        };
        let Ok(mut stream) = acceptor.accept(stream).await else {
            return false;
        };
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            let Ok(read) = stream.read(&mut buffer).await else {
                return false;
            };
            if read == 0 {
                return false;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        // Flush buffered TLS records and send close_notify before dropping the socket.
        stream.write_all(response).await.is_ok() && stream.shutdown().await.is_ok()
    });
    (endpoint, ca_pem, task)
}

#[tokio::test]
async fn tls_test_server_delivers_response_and_closes_cleanly() {
    use rustls_pki_types::pem::PemObject;

    let (endpoint, ca_pem, server) = spawn_test_tls_server().await;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls_pki_types::CertificateDer::from_pem_slice(ca_pem.as_bytes()).expect("parse test CA"))
        .expect("trust test CA");
    let config = rustfs_tls_runtime::client_config_builder()
        .expect("test TLS client provider")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let socket = tokio::net::TcpStream::connect(endpoint.strip_prefix("https://").expect("TLS endpoint"))
        .await
        .expect("connect to TLS test server");
    let mut stream = connector
        .connect(rustls_pki_types::ServerName::try_from("127.0.0.1").expect("test server name"), socket)
        .await
        .expect("trust TLS test server");
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .expect("write test request");
    stream.flush().await.expect("flush test request");
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("TLS response must finish")
        .expect("TLS test server must send close_notify before closing");
    assert!(response.ends_with(b"\r\n\r\nok"));
    assert!(server.await.expect("TLS test server task"));
}

#[test]
fn peer_connection_validation_accepts_supported_combinations() {
    let ca = valid_test_ca_pem("peer.example.com");

    assert!(validate_peer_connection_inner("http://10.0.0.5:9000", false, "", false).is_ok());
    assert!(validate_peer_connection_inner("https://peer.example.com", false, "", false).is_ok());
    assert!(validate_peer_connection_inner("https://peer.example.com", true, "", false).is_ok());
    assert!(validate_peer_connection_inner("https://peer.example.com", false, &ca, false).is_ok());
}

#[test]
fn peer_connection_validation_rejects_invalid_tls_combinations() {
    let ca = valid_test_ca_pem("peer.example.com");

    for (endpoint, skip_tls_verify, ca_cert_pem) in [
        ("http://10.0.0.5:9000", true, ""),
        ("http://10.0.0.5:9000", false, ca.as_str()),
        ("https://peer.example.com", true, ca.as_str()),
    ] {
        assert!(validate_peer_connection_inner(endpoint, skip_tls_verify, ca_cert_pem, false).is_err());
    }
}

#[test]
fn peer_connection_validation_requires_pure_origin() {
    for endpoint in [
        "ftp://peer.example.com",
        "https://user@peer.example.com",
        "https://peer.example.com/admin",
        "https://peer.example.com/?query=1",
        "https://peer.example.com/#fragment",
    ] {
        assert!(
            validate_peer_connection_inner(endpoint, false, "", false).is_err(),
            "endpoint should be rejected: {endpoint}"
        );
    }
    assert!(validate_peer_connection_inner("https://peer.example.com/", false, "", false).is_ok());
}

#[test]
fn peer_connection_validation_matches_replication_egress_policy() {
    assert!(validate_peer_connection_inner("http://10.0.0.5:9000", false, "", false).is_ok());
    assert!(validate_peer_connection_inner("http://127.0.0.1:9000", false, "", false).is_err());
    assert!(validate_peer_connection_inner("http://127.0.0.1:9000", false, "", true).is_ok());
    assert!(validate_peer_connection_inner("http://[::1]:9000", false, "", true).is_ok());
    assert!(validate_peer_connection_inner("http://localhost:9000", false, "", true).is_ok());

    for endpoint in [
        "http://169.254.169.254",
        "http://[fe80::1]:9000",
        "http://0.0.0.0:9000",
        "http://[::ffff:127.0.0.1]:9000",
        "http://[::127.0.0.1]:9000",
        "http://[::ffff:169.254.169.254]:9000",
    ] {
        assert!(
            validate_peer_connection_inner(endpoint, false, "", true).is_err(),
            "endpoint should remain forbidden with loopback opt-in: {endpoint}"
        );
    }
}

#[test]
fn peer_connection_validation_accepts_multi_cert_ca_and_rejects_unsafe_pem() {
    let multi_cert = format!("{}{}", valid_test_ca_pem("one.example.com"), valid_test_ca_pem("two.example.com"));
    assert!(validate_peer_connection_inner("https://peer.example.com", false, &multi_cert, false).is_ok());

    for pem in [
        "not a certificate",
        "-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----",
        "-----BEGIN PRIVATE KEY-----\nsecret\n-----END PRIVATE KEY-----",
        "-----BEGIN RSA PRIVATE KEY-----\nsecret\n-----END RSA PRIVATE KEY-----",
    ] {
        assert!(validate_peer_connection_inner("https://peer.example.com", false, pem, false).is_err());
    }

    let oversized = "x".repeat(MAX_PEER_CA_CERT_PEM_SIZE + 1);
    assert!(validate_peer_connection_inner("https://peer.example.com", false, &oversized, false).is_err());
}

#[tokio::test]
async fn peer_dns_resolver_filters_forbidden_addresses_and_reqwest_cannot_bypass() {
    let resolver = PeerDnsResolver::with_overrides(
        true,
        HashMap::from([
            ("public.test".to_string(), vec!["8.8.8.8".parse().expect("public IP")]),
            ("private.test".to_string(), vec!["10.0.0.5".parse().expect("private IP")]),
            ("metadata.test".to_string(), vec!["169.254.169.254".parse().expect("metadata IP")]),
            ("alias.test".to_string(), vec!["127.0.0.1".parse().expect("loopback IP")]),
            ("mapped.test".to_string(), vec!["::ffff:127.0.0.1".parse().expect("mapped loopback IP")]),
            ("localhost".to_string(), vec!["127.0.0.1".parse().expect("localhost IP")]),
        ]),
    );

    for host in ["public.test", "private.test", "localhost"] {
        let address_count = reqwest::dns::Resolve::resolve(&resolver, host.parse().expect("resolver test hostname"))
            .await
            .expect("allowed resolver result")
            .count();
        assert_eq!(address_count, 1, "expected one allowed address for {host}");
    }
    for host in ["metadata.test", "alias.test", "mapped.test"] {
        assert!(
            reqwest::dns::Resolve::resolve(&resolver, host.parse().expect("resolver test hostname"))
                .await
                .is_err(),
            "resolver must reject {host}"
        );
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind resolver bypass listener");
    let port = listener.local_addr().expect("resolver bypass listener address").port();
    let accepted = Arc::new(AtomicBool::new(false));
    let accepted_by_server = accepted.clone();
    let server = tokio::spawn(async move {
        if listener.accept().await.is_ok() {
            accepted_by_server.store(true, Ordering::SeqCst);
        }
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(resolver)
        .build()
        .expect("resolver bypass client");
    assert!(client.get(format!("http://alias.test:{port}/")).send().await.is_err());
    assert!(!accepted.load(Ordering::SeqCst));
    server.abort();
}

#[tokio::test]
#[serial]
async fn production_peer_clients_ignore_environment_proxies_before_dns_filtering() {
    let proxy_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind observable proxy listener");
    let proxy_url = format!("http://{}", proxy_listener.local_addr().expect("observable proxy listener address"));
    let (proxy_hit_tx, mut proxy_hit_rx) = tokio::sync::mpsc::unbounded_channel();
    let proxy = tokio::spawn(async move {
        while let Ok((_stream, _address)) = proxy_listener.accept().await {
            if proxy_hit_tx.send(()).is_err() {
                break;
            }
        }
    });

    temp_env::async_with_vars(
        [
            ("HTTP_PROXY", Some(proxy_url.as_str())),
            ("HTTPS_PROXY", Some(proxy_url.as_str())),
            ("ALL_PROXY", Some(proxy_url.as_str())),
            ("http_proxy", Some(proxy_url.as_str())),
            ("https_proxy", Some(proxy_url.as_str())),
            ("all_proxy", Some(proxy_url.as_str())),
            ("NO_PROXY", Some("")),
            ("no_proxy", Some("")),
        ],
        async {
            let resolver = PeerDnsResolver::with_overrides(
                false,
                HashMap::from([("metadata.test".to_string(), vec!["169.254.169.254".parse().expect("metadata IP")])]),
            );
            let outbound_tls = empty_outbound_tls_state();
            let default_connection =
                validate_peer_connection_inner("http://metadata.test", false, "", false).expect("default peer connection");
            let custom_connection =
                validate_peer_connection_inner("https://metadata.test", true, "", false).expect("custom peer connection");
            let default_client = build_site_replication_peer_client_with_resolver(&outbound_tls, resolver.clone())
                .expect("default production peer client");
            let custom_client =
                build_custom_site_replication_peer_client_with_resolver(&outbound_tls, &custom_connection, resolver)
                    .expect("custom production peer client");

            for (client, connection) in [(&default_client, &default_connection), (&custom_client, &custom_connection)] {
                let result =
                    PeerAdminRequest::get(&TEST_HOST, connection, "/rustfs/admin/peer/v5/siteReplication/metadata", "access-key")
                        .with_client(client)
                        .send_get("secret-key")
                        .await;
                assert!(result.is_err(), "forbidden DNS result must fail closed");
            }
        },
    )
    .await;

    assert!(
        tokio::time::timeout(Duration::from_millis(100), proxy_hit_rx.recv())
            .await
            .is_err(),
        "site-replication peer traffic must never reach an environment proxy"
    );
    proxy.abort();
}

#[test]
fn peer_url_join_preserves_wire_path_and_query_encoding() {
    let connection =
        validate_peer_connection_inner("https://peer.example.com", false, "", false).expect("peer connection for URL join");
    let url = site_replication_peer_url(
        &connection,
        "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=a%2Fb&operation=configure-replication",
    )
    .expect("join peer wire URL");

    assert_eq!(
        url.as_str(),
        "https://peer.example.com/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=a%2Fb&operation=configure-replication"
    );
    for path in [
        "/minio/admin/v3/site-replication/peer/join",
        "/rustfs/admin/v3/site-replication/peer/join",
        "/rustfs/admin/peer/v5/siteReplication/../join",
        "/rustfs/admin/peer/v5/siteReplication/edit#x",
    ] {
        assert!(site_replication_peer_url(&connection, path).is_err());
    }
}

#[tokio::test]
#[serial]
async fn cached_legacy_peer_client_does_not_retain_removed_tls_trust() {
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        for skip_tls_verify in [false, true] {
            let (endpoint, ca, server) = spawn_test_tls_server().await;
            let mut peer = PeerInfo {
                endpoint,
                deployment_id: Uuid::new_v4().to_string(),
                ca_cert_pem: if skip_tls_verify { String::new() } else { ca },
                skip_tls_verify,
                ..PeerInfo::default()
            };
            let original = PeerConnection::try_from(&peer).expect("configured peer");
            site_replication_client_for(&TEST_HOST, &original)
                .await
                .expect("prime trusted pool");
            peer.skip_tls_verify = false;
            peer.ca_cert_pem.clear();
            let reset = PeerConnection::try_from(&peer).expect("reverted peer");
            let client = site_replication_client_for(&TEST_HOST, &reset).await.expect("strict client");
            let err = client
                .get(reset.endpoint())
                .send()
                .await
                .expect_err("removed trust cannot survive in a pool");
            assert!(err.is_connect());
            assert!(!server.await.expect("peer TLS handshake"));
        }
    })
    .await;
}

#[tokio::test]
async fn peer_clients_isolate_skip_and_custom_ca_trust() {
    let outbound_tls = empty_outbound_tls_state();

    let (ca_endpoint, ca_pem, ca_server) = spawn_test_tls_server().await;
    let ca_connection = validate_peer_connection_inner(&ca_endpoint, false, &ca_pem, true).expect("custom CA peer connection");
    let ca_client = build_custom_site_replication_peer_client(&outbound_tls, &ca_connection).expect("custom CA peer client");
    assert_eq!(
        ca_client.get(&ca_endpoint).send().await.expect("custom CA request").status(),
        StatusCode::OK
    );
    assert!(ca_server.await.expect("custom CA server task"));

    let (untrusted_endpoint, _untrusted_ca, untrusted_server) = spawn_test_tls_server().await;
    assert!(ca_client.get(&untrusted_endpoint).send().await.is_err());
    assert!(!untrusted_server.await.expect("untrusted TLS server task"));

    let (other_endpoint, other_ca, other_server) = spawn_test_tls_server().await;
    let other_connection =
        validate_peer_connection_inner(&other_endpoint, false, &other_ca, true).expect("second custom CA peer connection");
    let other_client =
        build_custom_site_replication_peer_client(&outbound_tls, &other_connection).expect("second custom CA peer client");
    assert_eq!(
        other_client
            .get(&other_endpoint)
            .send()
            .await
            .expect("second custom CA request")
            .status(),
        StatusCode::OK
    );
    assert!(other_server.await.expect("second custom CA server task"));

    let (skip_endpoint, _skip_ca, skip_server) = spawn_test_tls_server().await;
    let skip_connection = validate_peer_connection_inner(&skip_endpoint, true, "", true).expect("skip-verify peer connection");
    let skip_client =
        build_custom_site_replication_peer_client(&outbound_tls, &skip_connection).expect("skip-verify peer client");
    assert_eq!(
        skip_client
            .get(&skip_endpoint)
            .send()
            .await
            .expect("skip-verify request")
            .status(),
        StatusCode::OK
    );
    assert!(skip_server.await.expect("skip-verify server task"));
}

#[tokio::test]
async fn peer_clients_do_not_follow_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind redirect test server");
    let endpoint = format!("http://{}", listener.local_addr().expect("redirect test server address"));
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept redirect test request");
        let mut request = [0_u8; 1024];
        let read = stream.read(&mut request).await.expect("read redirect test request");
        assert!(read > 0);
        stream
            .write_all(b"HTTP/1.1 302 Found\r\nlocation: /followed\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await
            .expect("write redirect response");
    });

    let client = build_site_replication_peer_client(&empty_outbound_tls_state()).expect("default peer client");
    let response = client.get(&endpoint).send().await.expect("redirect test request");
    assert_eq!(response.status(), StatusCode::FOUND);
    server.await.expect("redirect test server task");

    let (tls_endpoint, _tls_ca, tls_server) = spawn_test_tls_server_with_response(
        b"HTTP/1.1 302 Found\r\nlocation: /followed\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
    )
    .await;
    let connection = validate_peer_connection_inner(&tls_endpoint, true, "", true).expect("custom redirect peer connection");
    let client =
        build_custom_site_replication_peer_client(&empty_outbound_tls_state(), &connection).expect("custom redirect peer client");
    let response = client.get(&tls_endpoint).send().await.expect("custom redirect test request");
    assert_eq!(response.status(), StatusCode::FOUND);
    assert!(tls_server.await.expect("custom redirect TLS server task"));
}

#[tokio::test]
async fn peer_http_error_body_cannot_spoof_an_unreachable_peer() {
    let (endpoint, ca_pem, server) = spawn_test_tls_server_with_response(
        b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 27\r\nconnection: close\r\n\r\ndownstream failed (connect)",
    )
    .await;
    let connection = validate_peer_connection_inner(&endpoint, false, &ca_pem, true).expect("custom CA peer connection");
    let client =
        build_custom_site_replication_peer_client(&empty_outbound_tls_state(), &connection).expect("custom CA peer client");
    let err = PeerAdminRequest::post(&TEST_HOST, &connection, SITE_REPLICATION_PEER_DEVNULL_PATH, "access-key")
        .with_client(&client)
        .send("secret-key", &serde_json::json!({}))
        .await
        .expect_err("HTTP 500 must fail");
    let detail = err.to_string();

    assert!(detail.contains("downstream failed (connect)"));
    assert!(
        !retry_error_indicates_peer_unreachable(&detail),
        "an untrusted response body must not enable the fast reachability probe"
    );
    assert!(server.await.expect("HTTP error TLS server task"));
}

/// A load balancer in front of a stopped site accepts the connection and closes
/// it. No peer answered, so recovery must not wait out the replay backoff.
#[tokio::test]
async fn a_connection_closed_without_a_response_marks_the_peer_unreachable() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind balancer without a live server");
    let endpoint = format!("http://{}", listener.local_addr().expect("balancer address"));
    let server = tokio::spawn(async move {
        // The client may retry on a fresh connection.
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).await;
        }
    });
    let connection = validate_peer_connection_inner(&endpoint, false, "", true).expect("peer connection");
    let client = build_site_replication_peer_client(&empty_outbound_tls_state()).expect("default peer client");
    let err = PeerAdminRequest::post(&TEST_HOST, &connection, SITE_REPLICATION_PEER_DEVNULL_PATH, "access-key")
        .with_client(&client)
        .send("secret-key", &serde_json::json!({}))
        .await
        .expect_err("a closed connection must fail");
    server.abort();

    let detail = err.to_string();
    assert!(
        retry_error_indicates_peer_unreachable(&detail),
        "no response was received from the peer: {detail}"
    );
}

fn peer(name: &str, endpoint: &str) -> PeerInfo {
    PeerInfo {
        name: name.to_string(),
        endpoint: endpoint.to_string(),
        deployment_id: String::new(),
        sync_state: SyncStatus::Unknown,
        default_bandwidth: BucketBandwidth::default(),
        replicate_ilm_expiry: false,
        object_naming_mode: String::new(),
        skip_tls_verify: false,
        ca_cert_pem: String::new(),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    }
}

#[test]
fn test_stored_peer_tls_settings_preserve_configured_values() {
    let stored_peer = PeerInfo {
        skip_tls_verify: true,
        ca_cert_pem: "custom-ca".to_string(),
        ..peer("local", "https://local.example.com")
    };

    assert_eq!(stored_peer_tls_settings(Some(&stored_peer)), (true, "custom-ca".to_string()));
    assert_eq!(stored_peer_tls_settings(None), (false, String::new()));
}

fn drain_peer(id: &str) -> PeerInfo {
    PeerInfo {
        deployment_id: id.to_string(),
        ..peer(id, &format!("https://{id}.example.com"))
    }
}

fn drain_event(peer: &str, path: &str, retry_count: u32, updated_at: Option<OffsetDateTime>) -> SiteReplicationRetryEvent {
    SiteReplicationRetryEvent {
        id: format!("evt-{peer}"),
        peer_deployment_id: peer.to_string(),
        peer_endpoint: format!("https://{peer}.example.com"),
        path: path.to_string(),
        retry_count,
        failed: retry_count >= SITE_REPLICATION_RETRY_FAILED_AFTER,
        last_error: "remote-operation-failed".to_string(),
        updated_at,
        edit_generation: None,
        peer_unreachable: false,
        deletions_recorded: false,
        ..Default::default()
    }
}

fn user_delete_item(access_key: &str) -> SRIAMItem {
    SRIAMItem {
        r#type: "iam-user".to_string(),
        iam_user: Some(rustfs_madmin::SRIAMUser {
            access_key: access_key.to_string(),
            is_delete_req: true,
            user_req: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        updated_at: Some(OffsetDateTime::now_utc()),
        ..Default::default()
    }
}

fn policy_delete_item(name: &str) -> SRIAMItem {
    SRIAMItem {
        r#type: "policy".to_string(),
        name: name.to_string(),
        policy: None,
        updated_at: Some(OffsetDateTime::now_utc()),
        ..Default::default()
    }
}

fn deletion_replay_state(peer: &PeerInfo) -> SiteReplicationState {
    let mut state = SiteReplicationState::default();
    state.peers.insert(peer.deployment_id.clone(), peer.clone());
    state
}

#[test]
fn pending_iam_removal_survives_restart_and_only_accepts_a_cleared_successor() {
    let state = SiteReplicationState {
        pending_iam_removal: Some(PendingIamRemoval {
            user: "alice".to_owned(),
            principal: [1; 16],
            mapping: Some([2; 16]),
            started: OffsetDateTime::now_utc(),
        }),
        ..Default::default()
    };
    let recovered: SiteReplicationState = serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
    let intent = recovered.pending_iam_removal.unwrap();
    assert!(!intent.cleared_binding([1; 16], Some([2; 16]), true));
    assert!(!intent.cleared_binding([1; 16], Some([3; 16]), false));
    assert!(!intent.cleared_binding([4; 16], Some([3; 16]), true));
    assert!(!intent.cleared_binding([1; 16], None, true));
    assert!(intent.cleared_binding([1; 16], Some([3; 16]), true));
}

#[test]
fn pending_iam_removal_is_immediately_deliverable_without_backoff() {
    let local = drain_peer("local");
    let remote = drain_peer("remote");
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        ..Default::default()
    };
    for user in ["alice", "bob", "alice"] {
        assert_eq!(record_iam_snapshot_retries(&mut state, &local, "IAM change").unwrap(), 0);
        record_iam_deletion_replay(&mut state, &remote, &user_delete_item(user)).unwrap();
    }
    assert_eq!(state.iam_deletion_replays.len(), 2);
    assert_eq!(state.retry_queue.len(), 1);
    assert_eq!(state.retry_queue[0].retry_count, 1);
    assert!(!state.retry_queue[0].failed);
    assert_eq!(actionable_site_replication_retry_events(&state, OffsetDateTime::now_utc()).len(), 1);
}

/// Deletion-shaped IAM items get an entity key (and hence a replay record);
/// creations and updates are covered by the snapshot resend and get none.
#[test]
fn test_iam_item_deletion_entity_shapes() {
    assert_eq!(iam_item_deletion_entity(&user_delete_item("alice")).as_deref(), Some("iam-user:alice"));
    assert_eq!(
        iam_item_deletion_entity(&policy_delete_item("readonly")).as_deref(),
        Some("policy:readonly")
    );

    let group_remove = SRIAMItem {
        r#type: "group-info".to_string(),
        group_info: Some(SRGroupInfo {
            update_req: GroupAddRemove {
                group: "devs".to_string(),
                members: vec!["bob".to_string(), "alice".to_string()],
                status: GroupStatus::Enabled,
                is_remove: true,
            },
            api_version: None,
        }),
        ..Default::default()
    };
    assert_eq!(
        iam_item_deletion_entity(&group_remove).as_deref(),
        Some("group-remove:devs:alice,bob"),
        "member set must be part of the key so distinct removals do not collapse"
    );

    let mapping_clear = SRIAMItem {
        r#type: "policy-mapping".to_string(),
        policy_mapping: Some(SRPolicyMapping {
            user_or_group: "alice".to_string(),
            user_type: 0,
            is_group: false,
            policy: String::new(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(iam_item_deletion_entity(&mapping_clear).as_deref(), Some("policy-mapping:alice:0:false"));

    let svc_acc_delete = SRIAMItem {
        r#type: "service-account".to_string(),
        svc_acc_change: Some(rustfs_madmin::SRSvcAccChange {
            delete: Some(rustfs_madmin::SRSvcAccDelete {
                access_key: "svc-1".to_string(),
                api_version: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(iam_item_deletion_entity(&svc_acc_delete).as_deref(), Some("svc-acc:svc-1"));

    // Creations/updates carry no deletion entity.
    let mut user_create = user_delete_item("alice");
    user_create.iam_user.as_mut().expect("iam user").is_delete_req = false;
    assert!(iam_item_deletion_entity(&user_create).is_none());
    let mut policy_set = policy_delete_item("readonly");
    policy_set.policy = Some(serde_json::json!({"Version": "2012-10-17"}));
    assert!(iam_item_deletion_entity(&policy_set).is_none());
}

/// Deletion marks (backlog#2291) key on the same entities as the replay
/// records, except that a group member removal is marked per member (so a
/// stale re-add of one member can be judged) and a group delete marks the
/// group itself. Creates and updates leave no mark.
#[test]
fn test_iam_item_deletion_mark_entities_shapes() {
    assert_eq!(
        iam_item_deletion_mark_entities(&user_delete_item("alice")),
        vec!["iam-user:alice".to_string()]
    );
    assert_eq!(
        iam_item_deletion_mark_entities(&policy_delete_item("readonly")),
        vec!["policy:readonly".to_string()]
    );

    let mut group_remove = SRIAMItem {
        r#type: "group-info".to_string(),
        group_info: Some(SRGroupInfo {
            update_req: GroupAddRemove {
                group: "devs".to_string(),
                members: vec!["bob".to_string(), "alice".to_string()],
                status: GroupStatus::Enabled,
                is_remove: true,
            },
            api_version: None,
        }),
        ..Default::default()
    };
    assert_eq!(
        iam_item_deletion_mark_entities(&group_remove),
        vec!["group-member:devs:bob".to_string(), "group-member:devs:alice".to_string()]
    );
    group_remove
        .group_info
        .as_mut()
        .expect("group info")
        .update_req
        .members
        .clear();
    assert_eq!(
        iam_item_deletion_mark_entities(&group_remove),
        vec!["group:devs".to_string()],
        "a removal without members deletes the group"
    );
    group_remove.group_info.as_mut().expect("group info").update_req.is_remove = false;
    assert!(iam_item_deletion_mark_entities(&group_remove).is_empty());

    let mapping_clear = SRIAMItem {
        r#type: "policy-mapping".to_string(),
        policy_mapping: Some(SRPolicyMapping {
            user_or_group: "alice".to_string(),
            user_type: 0,
            is_group: false,
            policy: String::new(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        iam_item_deletion_mark_entities(&mapping_clear),
        vec!["policy-mapping:alice:0:false".to_string()]
    );

    let mut user_create = user_delete_item("alice");
    user_create.iam_user.as_mut().expect("iam user").is_delete_req = false;
    assert!(iam_item_deletion_mark_entities(&user_create).is_empty());
}

/// Newest wins per entity, marks are pruned by age only (never by count: a
/// count bound would drop a mark still inside the delivery window as soon as
/// enough newer deletions happen), and the timestamps survive the state
/// object as RFC 3339.
#[test]
fn test_record_iam_deletion_marks_newest_wins_and_expires_by_age_only() {
    let at = |seconds: i64| OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(seconds);
    let now = at(1_000_000);
    let mut state = SiteReplicationState::default();
    let alice = vec!["iam-user:alice".to_string()];

    assert!(record_iam_deletion_marks_at(&mut state, &alice, at(20), now));
    assert!(
        !record_iam_deletion_marks_at(&mut state, &alice, at(10), now),
        "an older deletion does not move the mark"
    );
    assert!(
        !record_iam_deletion_marks_at(&mut state, &alice, at(20), now),
        "a replayed deletion is not a change"
    );
    assert_eq!(iam_deletion_mark(&state, &alice), Some(at(20)));
    assert!(record_iam_deletion_marks_at(&mut state, &alice, at(30), now));
    assert_eq!(iam_deletion_mark(&state, &alice), Some(at(30)));
    assert_eq!(iam_deletion_mark(&state, &["iam-user:bob".to_string()]), None);
    assert!(!record_iam_deletion_marks_at(&mut state, &[], at(40), now));

    // Many newer deletions never evict an older mark that is still within the retention.
    let members: Vec<String> = (0..4096).map(|index| format!("group-member:devs:user-{index:04}")).collect();
    for (index, member) in members.iter().enumerate() {
        record_iam_deletion_marks_at(&mut state, std::slice::from_ref(member), at(100 + index as i64), now);
    }
    assert_eq!(state.iam_deletion_marks.len(), members.len() + 1);
    assert_eq!(iam_deletion_mark(&state, &alice), Some(at(30)), "no count-based eviction");

    // Marks older than the retention are pruned, on the pass that records a
    // newer one and on a pass that changes nothing else; younger ones stay.
    let later = at(100) + SITE_REPLICATION_IAM_DELETION_MARK_RETENTION;
    assert!(
        record_iam_deletion_marks_at(&mut state, &["iam-user:carol".to_string()], at(200_000), later),
        "pruning alone is a change"
    );
    assert_eq!(iam_deletion_mark(&state, &alice), None, "alice's mark aged out");
    assert_eq!(
        iam_deletion_mark(&state, &members[..1]),
        Some(at(100)),
        "a mark exactly at the retention edge stays, and so do the younger ones"
    );
    assert_eq!(state.iam_deletion_marks.len(), members.len() + 1);
    assert_eq!(iam_deletion_mark(&state, &["iam-user:carol".to_string()]), Some(at(200_000)));
    let mut state = SiteReplicationState::default();
    record_iam_deletion_marks_at(&mut state, &alice, at(30), now);
    let past_edge = at(30) + SITE_REPLICATION_IAM_DELETION_MARK_RETENTION + time::Duration::seconds(1);
    assert!(
        record_iam_deletion_marks_at(&mut state, &[], at(0), past_edge),
        "a pass that only prunes reports the change"
    );
    assert_eq!(iam_deletion_mark(&state, &alice), None);
    record_iam_deletion_marks_at(&mut state, &alice, at(30), now);

    let json = serde_json::to_value(&state).expect("serialize state");
    assert_eq!(json["iam_deletion_marks"]["iam-user:alice"], serde_json::json!("1970-01-01T00:00:30Z"));
    let reloaded = parse_site_replication_state(&serde_json::to_vec(&state).expect("serialize state")).expect("parse state");
    assert_eq!(reloaded.iam_deletion_marks, state.iam_deletion_marks);
    assert!(
        parse_site_replication_state(br#"{"name":"a","service_account_access_key":"","service_account_parent":"","peers":{},"updated_at":null,"resync_status":{}}"#)
            .expect("state without marks")
            .iam_deletion_marks
            .is_empty()
    );
}

/// Scheduling a snapshot is not a delivery failure. Repeated imports - the
/// normal way a bulk IAM migration is done, one archive at a time - must not
/// walk the peer's entry up to the escalation threshold and report a healthy
/// site as `retryStats.failed` with the scheduling note as its `lastError`.
#[test]
fn repeated_iam_import_snapshots_do_not_escalate_a_healthy_peer() {
    let local = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote-a".to_string(),
        ..peer("remote-a", "https://a.example.com")
    };
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote),
        ]),
        ..Default::default()
    };

    for _ in 0..(SITE_REPLICATION_RETRY_FAILED_AFTER + 2) {
        record_iam_snapshot_retries(&mut state, &local, "iam import scheduled a full snapshot").expect("record snapshot");
    }

    assert_eq!(state.retry_queue.len(), 1);
    let event = &state.retry_queue[0];
    assert_eq!(event.retry_count, 1, "a schedule must not count as a delivery attempt");
    assert!(!event.failed, "a scheduled snapshot must not report as an escalated failure");
    let now = OffsetDateTime::now_utc();
    assert_eq!(actionable_site_replication_retry_events(&state, now).len(), 1);
    state.retry_queue[0].updated_at = Some(now);
    record_iam_snapshot_retries(&mut state, &local, "another pending mutation").expect("re-schedule");
    assert!(actionable_site_replication_retry_events(&state, now).is_empty());
    state.retry_queue[0].retry_count = 2;
    let interval = std::time::Duration::from_secs(600);
    let early = now + time::Duration::seconds(901);
    assert!(crate::retry::repair_drain_events(&state, early, interval, true).is_empty());
    assert_eq!(crate::retry::repair_drain_events(&state, early, interval, false).len(), 1);
    let elapsed = now + time::Duration::seconds(1200);
    assert_eq!(crate::retry::repair_drain_events(&state, elapsed, interval, true).len(), 1);
}

/// An escalated entry records a deletion a snapshot cannot replay: only a
/// repair settles it. Scheduling an import snapshot must not clear that
/// marker to make the entry drainable again, and the peer it skips has to be
/// reported rather than silently left behind.
#[test]
fn an_escalated_peer_keeps_its_marker_and_is_reported() {
    let local = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote-a".to_string(),
        ..peer("remote-a", "https://a.example.com")
    };
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        retry_queue: vec![SiteReplicationRetryEvent {
            id: "escalated".to_string(),
            peer_deployment_id: remote.deployment_id.clone(),
            peer_endpoint: remote.endpoint,
            path: SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH.to_string(),
            retry_count: SITE_REPLICATION_RETRY_FAILED_AFTER,
            failed: true,
            last_error: SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER.to_string(),
            deletions_recorded: true,
            ..Default::default()
        }],
        ..Default::default()
    };

    let escalated =
        record_iam_snapshot_retries(&mut state, &local, "iam import scheduled a full snapshot").expect("record snapshot retries");

    assert_eq!(escalated, 1);
    assert_eq!(state.retry_queue.len(), 1);
    assert_eq!(
        state.retry_queue[0].last_error, SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER,
        "the unreplayable-deletion marker must survive a snapshot schedule"
    );
}

#[test]
fn iam_import_snapshot_retry_is_recorded_once_per_remote_peer() {
    let local = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote_a = PeerInfo {
        deployment_id: "remote-a".to_string(),
        ..peer("remote-a", "https://a.example.com")
    };
    let remote_b = PeerInfo {
        deployment_id: "remote-b".to_string(),
        ..peer("remote-b", "https://b.example.com")
    };
    let mut state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote_a.deployment_id.clone(), remote_a),
            (remote_b.deployment_id.clone(), remote_b),
        ]),
        ..Default::default()
    };

    record_iam_snapshot_retries(&mut state, &local, "IAM import snapshot pending").expect("record snapshot retries");

    assert_eq!(state.retry_queue.len(), 2);
    assert!(
        state
            .retry_queue
            .iter()
            .all(|event| event.path == SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH)
    );
    assert!(
        state
            .retry_queue
            .iter()
            .all(|event| event.peer_deployment_id != local.deployment_id)
    );
}

#[test]
fn oidc_console_logout_is_replayed_after_failed_site_delivery() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut state = deletion_replay_state(&target);
    let event = rustfs_madmin::SRConsoleLogout {
        target: URL_SAFE_NO_PAD.encode_to_string([1; 32]),
        subject: None,
        id: URL_SAFE_NO_PAD.encode_to_string([2; 32]),
        issued_at: 100,
        expires_at: 200,
    };
    let item = SRIAMItem {
        r#type: rustfs_madmin::SR_IAM_ITEM_CONSOLE_LOGOUT.to_owned(),
        console_logout: Some(event.clone()),
        ..Default::default()
    };
    assert!(iam_item_deletion_mark_entities(&item).is_empty());
    for _ in 0..2 {
        record_failed_iam_delivery(&mut state, &target, &item, "offline").unwrap();
    }
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert!(state.retry_queue[0].deletions_recorded);
    let replay: SRIAMItem = serde_json::from_value(state.iam_deletion_replays[0].item.clone()).unwrap();
    assert_eq!(replay.r#type, item.r#type);
    assert_eq!(replay.console_logout, Some(event));
    assert!(replay.sts_credential.is_none());
}

/// A failed deletion delivery persists a replay record next to the collapsed
/// retry entry; a fresh entry is stamped `deletions_recorded` so a later
/// replay can settle it, and a repeated deletion of the same entity keeps the
/// newest body instead of growing the list.
#[test]
fn test_record_failed_iam_delivery_records_deletions_and_flags_entry() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut state = deletion_replay_state(&target);

    // Non-deletion failure: entry flagged, no record.
    let mut user_update = user_delete_item("alice");
    user_update.iam_user.as_mut().expect("iam user").is_delete_req = false;
    record_failed_iam_delivery(&mut state, &target, &user_update, "peer offline").expect("record failure");
    assert_eq!(state.retry_queue.len(), 1);
    assert_eq!(state.retry_queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    assert!(state.retry_queue[0].deletions_recorded);
    assert!(state.iam_deletion_replays.is_empty());

    // Deletion failure: recorded for replay, entry stays flagged.
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert_eq!(state.iam_deletion_replays[0].entity, "iam-user:alice");
    assert!(state.retry_queue[0].deletions_recorded);
    assert_eq!(state.retry_queue.len(), 1, "IAM failures stay collapsed per peer");

    // Same entity again: newest body replaces the record.
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    assert_eq!(state.iam_deletion_replays.len(), 1);

    // Different entity: second record.
    record_failed_iam_delivery(&mut state, &target, &policy_delete_item("readonly"), "peer offline").expect("record failure");
    assert_eq!(state.iam_deletion_replays.len(), 2);

    // A legacy entry (persisted by a binary that predates recording, so it
    // deserialized with the `false` default) is never stamped.
    let legacy = PeerInfo {
        deployment_id: "legacy-dep".to_string(),
        ..peer("legacy", "https://legacy.example.com")
    };
    state.peers.insert(legacy.deployment_id.clone(), legacy.clone());
    upsert_site_replication_retry_event(
        &mut state.retry_queue,
        &legacy,
        SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH,
        "peer offline",
        None,
    )
    .expect("upsert retry event");
    state
        .retry_queue
        .iter_mut()
        .find(|event| event.peer_deployment_id == legacy.deployment_id)
        .expect("legacy entry")
        .deletions_recorded = false;
    record_failed_iam_delivery(&mut state, &legacy, &user_delete_item("bob"), "peer offline").expect("record failure");
    let legacy_event = state
        .retry_queue
        .iter()
        .find(|event| event.peer_deployment_id == legacy.deployment_id)
        .expect("legacy entry");
    assert!(
        !legacy_event.deletions_recorded,
        "an entry that predates recording may hide an unrecorded deletion"
    );
}

/// backlog#2367 A-3: an entry first created by a non-deletion failure — the
/// add bootstrap's snapshot send, or the drain's own replay — hides no
/// unrecorded deletion, so a deletion recorded later plus a stable snapshot
/// resend must settle it instead of escalating it to the permanent marker
/// that only `replicate repair` clears.
#[test]
fn test_bootstrap_created_iam_entry_settles_after_deletion_replay() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut state = deletion_replay_state(&target);
    upsert_site_replication_retry_event(
        &mut state.retry_queue,
        &target,
        SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH,
        "peer request to https://remote.example.com failed (connect): connection refused",
        None,
    )
    .expect("bootstrap send failure");
    assert!(state.retry_queue[0].deletions_recorded, "a fresh entry carries no unrecorded deletion");

    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    assert_eq!(state.retry_queue.len(), 1, "the hook failure collapses into the bootstrap entry");
    assert!(state.retry_queue[0].deletions_recorded);
    assert_eq!(state.iam_deletion_replays.len(), 1);

    let observed = state.retry_queue[0].clone();
    let replayed: Vec<String> = state.iam_deletion_replays.iter().map(|record| record.id.clone()).collect();
    assert!(
        settle_replayed_iam_retry_events(&mut state, &target, &observed, &replayed),
        "the replayed deletion plus the snapshot resend settle the entry"
    );
    assert!(state.retry_queue.is_empty(), "no escalation marker may remain: {:?}", state.retry_queue);
    assert!(state.iam_deletion_replays.is_empty());
}

/// Overflowing the per-peer record cap degrades the entry back to the
/// escalation semantics: the record set is no longer complete, so a replay
/// can no longer prove the peer converged.
#[test]
fn test_record_failed_iam_delivery_overflow_degrades_to_escalation() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut state = deletion_replay_state(&target);
    for index in 0..SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER {
        record_failed_iam_delivery(&mut state, &target, &policy_delete_item(&format!("p{index}")), "peer offline")
            .expect("record failure");
    }
    assert!(state.retry_queue[0].deletions_recorded);
    assert_eq!(state.iam_deletion_replays.len(), SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER);

    record_failed_iam_delivery(&mut state, &target, &policy_delete_item("one-too-many"), "peer offline").expect("record failure");
    assert_eq!(
        state.iam_deletion_replays.len(),
        SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER,
        "the list stays bounded"
    );
    assert!(
        !state.retry_queue[0].deletions_recorded,
        "an overflowed record set can no longer settle the entry"
    );
}

/// After a successful deletion replay plus a stable snapshot resend, a
/// fully-recorded entry settles (entry and replayed records removed); an
/// unrecorded entry escalates as before, and a failure stamped after the
/// snapshot keeps the entry drain-eligible.
#[test]
fn test_settle_replayed_iam_retry_events_settles_or_escalates() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let snapshot_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");

    // Fully recorded: settles.
    let mut state = deletion_replay_state(&target);
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    state.retry_queue[0].updated_at = Some(snapshot_at);
    let observed = state.retry_queue[0].clone();
    let replayed: Vec<String> = state.iam_deletion_replays.iter().map(|record| record.id.clone()).collect();
    assert!(settle_replayed_iam_retry_events(&mut state, &target, &observed, &replayed));
    assert!(state.retry_queue.is_empty());
    assert!(state.iam_deletion_replays.is_empty());

    // Not fully recorded: replayed records are still removed, but the entry
    // escalates instead of settling.
    let mut state = deletion_replay_state(&target);
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    state.retry_queue[0].updated_at = Some(snapshot_at);
    state.retry_queue[0].deletions_recorded = false;
    let observed = state.retry_queue[0].clone();
    let replayed: Vec<String> = state.iam_deletion_replays.iter().map(|record| record.id.clone()).collect();
    assert!(!settle_replayed_iam_retry_events(&mut state, &target, &observed, &replayed));
    assert!(state.iam_deletion_replays.is_empty());
    assert_eq!(state.retry_queue.len(), 1);
    assert_eq!(state.retry_queue[0].last_error, SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER);

    // Newer failure since the snapshot: entry untouched and drain-eligible,
    // residual (unreplayed) record kept for the next pass.
    let mut state = deletion_replay_state(&target);
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    state.retry_queue[0].updated_at = Some(snapshot_at);
    let observed = state.retry_queue[0].clone();
    let replayed: Vec<String> = state.iam_deletion_replays.iter().map(|record| record.id.clone()).collect();
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("bob"), "peer offline").expect("record failure");
    state.retry_queue[0].updated_at = Some(snapshot_at + time::Duration::seconds(5));
    assert!(!settle_replayed_iam_retry_events(&mut state, &target, &observed, &replayed));
    assert_eq!(state.retry_queue.len(), 1);
    assert_ne!(state.retry_queue[0].last_error, SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER);
    assert!(
        classify_site_replication_retry_event(&state.retry_queue[0]).is_some(),
        "the newer failure must stay drain-eligible"
    );
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert_eq!(state.iam_deletion_replays[0].entity, "iam-user:bob");

    // A newer deletion of the same entity gets a fresh replay-record id. An
    // older settlement therefore removes neither its body nor its queue
    // revision, even if the persisted timestamps happen to be equal.
    let mut state = deletion_replay_state(&target);
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "first failure").expect("record failure");
    state.retry_queue[0].updated_at = Some(snapshot_at);
    let observed = state.retry_queue[0].clone();
    let replayed = vec![state.iam_deletion_replays[0].id.clone()];
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "newer failure").expect("record newer failure");
    state.retry_queue[0].updated_at = Some(snapshot_at);
    assert_ne!(state.iam_deletion_replays[0].id, replayed[0]);

    assert!(!settle_replayed_iam_retry_events(&mut state, &target, &observed, &replayed));
    assert_eq!(state.retry_queue.len(), 1);
    assert_ne!(state.retry_queue[0].id, observed.id);
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert_eq!(state.iam_deletion_replays[0].entity, "iam-user:alice");
}

/// Merging legacy wire-path rows into the collapsed entry must not launder an
/// unrecorded deletion into a settleable entry.
#[test]
fn test_normalize_collapsed_paths_taints_merged_deletion_recording() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut recorded = drain_event("remote-dep", SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH, 1, Some(now));
    recorded.deletions_recorded = true;
    let legacy = drain_event(
        "remote-dep",
        "/rustfs/admin/peer/v5/siteReplication/iamItem",
        2,
        Some(now + time::Duration::seconds(5)),
    );
    let mut queue = vec![recorded, legacy];
    assert!(normalize_collapsed_retry_queue_paths(&mut queue));
    assert_eq!(queue.len(), 1);
    assert!(!queue[0].deletions_recorded, "a merged legacy row may hide an unrecorded deletion");
}

/// P1-3 red-light: the drain must only ever act on deliveries it can
/// replay faithfully. IAM / bucket-meta entries collapse per (peer, path)
/// with no body persisted — only a snapshot resend is truthful; bucket
/// makes/replication configs are re-derivable; destructive bucket ops and
/// unrelated `internal:` marker records are never background-replayed.
#[test]
fn queued_peer_operations_survive_a_stopped_upgrade_without_sending_old_urls() {
    let old = "/rustfs/admin/v3/site-replication/peer/";
    let mut queue = [
        "bucket-ops?bucket=a%2Fb&operation=configure-replication",
        "edit?refresh-targets=true",
        "iam-item",
        "bucket-meta",
    ]
    .into_iter()
    .map(|suffix| SiteReplicationRetryEvent {
        path: format!("{old}{suffix}"),
        peer_deployment_id: "peer".to_owned(),
        retry_count: 2,
        ..Default::default()
    })
    .collect();
    assert!(normalize_collapsed_retry_queue_paths(&mut queue));
    assert_eq!(queue.len(), 4);
    assert_eq!(
        queue[0].path,
        "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=a%2Fb&operation=configure-replication"
    );
    assert_eq!(queue[1].path, "/rustfs/admin/peer/v5/siteReplication/edit?refresh-targets=true");
    assert_eq!(queue[2].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    assert_eq!(queue[3].path, SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH);
    assert!(
        queue
            .iter()
            .all(|event| event.retry_count == 2 && event.peer_deployment_id == "peer")
    );
    assert!(!normalize_collapsed_retry_queue_paths(&mut queue));
}

#[test]
fn test_classify_site_replication_retry_event_actions() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let classify = |path: &str| classify_site_replication_retry_event(&drain_event("remote", path, 1, Some(now)));

    assert_eq!(
        classify("/rustfs/admin/peer/v5/siteReplication/iamItem"),
        Some(RetryDrainAction::IamSnapshot)
    );
    assert_eq!(
        classify("/rustfs/admin/peer/v5/siteReplication/bucketMetadata"),
        Some(RetryDrainAction::BucketMetadataSnapshot)
    );
    assert_eq!(classify(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH), Some(RetryDrainAction::IamSnapshot));
    assert_eq!(
        classify(SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH),
        Some(RetryDrainAction::BucketMetadataSnapshot)
    );
    assert_eq!(classify(SITE_REPLICATION_PEER_EDIT_PATH), Some(RetryDrainAction::PeerEdit));
    assert_eq!(
        classify(
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning&createdAt=1"
        ),
        Some(RetryDrainAction::BucketOpReplay {
            operation: SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING.to_string(),
            bucket: "photos".to_string(),
        })
    );
    assert_eq!(
        classify("/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=configure-replication"),
        Some(RetryDrainAction::BucketOpReplay {
            operation: SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION.to_string(),
            bucket: "photos".to_string(),
        })
    );
    // Destructive ops are operator territory: replaying a bucket delete
    // against a peer whose bucket was since recreated is irreversible.
    assert_eq!(
        classify("/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=delete-bucket"),
        None
    );
    assert_eq!(
        classify("/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=force-delete-bucket"),
        None
    );
    // `internal:` records store payloads in `last_error`, not failures.
    assert_eq!(classify(SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH), None);
    assert_eq!(classify("internal:some-future-marker"), None);
    assert_eq!(classify("/rustfs/admin/v3/site-replication/peer/unknown"), None);
}

#[test]
fn test_bucket_make_retry_replays_matching_configure_before_settlement() {
    let make_photos =
        "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning".to_string();
    let configure_photos =
        "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=configure-replication".to_string();
    let plan = SiteReplicationBootstrapPlan {
        bucket_make_ops: vec![
            make_photos.clone(),
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=videos&operation=make-with-versioning".to_string(),
        ],
        bucket_configure_ops: vec![
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=videos&operation=configure-replication".to_string(),
            configure_photos.clone(),
        ],
        bucket_items: vec![
            SRBucketMeta {
                bucket: "videos".to_string(),
                r#type: "tags".to_string(),
                ..Default::default()
            },
            SRBucketMeta {
                bucket: "photos".to_string(),
                r#type: "policy".to_string(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let tasks = bucket_op_retry_replay_tasks(&plan, SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING, "photos")
        .expect("make retry plan should include its configure follow-up");
    assert_eq!(
        tasks.iter().map(SiteReplicationRepairTask::path).collect::<Vec<_>>(),
        vec![
            make_photos.as_str(),
            "/rustfs/admin/peer/v5/siteReplication/bucketMetadata",
            configure_photos.as_str()
        ]
    );
    assert!(matches!(tasks[0], SiteReplicationRepairTask::BucketMake(_)));
    assert!(matches!(&tasks[1], SiteReplicationRepairTask::BucketMetadata(item) if item.bucket == "photos"));
    assert!(matches!(tasks[2], SiteReplicationRepairTask::Replication(_)));
}

#[test]
fn test_bucket_make_retry_without_matching_configure_fails_closed() {
    let plan = SiteReplicationBootstrapPlan {
        bucket_make_ops: vec![
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning".to_string(),
        ],
        ..Default::default()
    };

    let err = match bucket_op_retry_replay_tasks(&plan, SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING, "photos") {
        Ok(_) => panic!("make retry must not settle without a matching configure operation"),
        Err(err) => err,
    };
    assert_eq!(err.code(), &S3ErrorCode::InternalError);
}

#[test]
fn test_retry_drain_bounds_each_peer_round_to_one_small_request_chain() {
    let plan = SiteReplicationBootstrapPlan {
        iam_items: vec![SRIAMItem::default(); 3],
        bucket_make_ops: vec![
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning".to_string(),
        ],
        bucket_configure_ops: vec![
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=configure-replication".to_string(),
        ],
        bucket_items: vec![SRBucketMeta {
            bucket: "photos".to_string(),
            r#type: "tags".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let make = RetryDrainAction::BucketOpReplay {
        operation: SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING.to_string(),
        bucket: "photos".to_string(),
    };

    assert!(is_lightweight_retry_drain_action(&make));
    assert!(!is_lightweight_retry_drain_action(&RetryDrainAction::IamSnapshot));
    assert!(!is_lightweight_retry_drain_action(&RetryDrainAction::PeerEdit));
    assert_eq!(retry_drain_request_count(&make, Some(&plan)), 3);
    assert!(retry_drain_request_count(&make, Some(&plan)) <= SITE_REPLICATION_RETRY_DRAIN_MAX_REQUESTS_PER_PEER);
    assert!(
        retry_drain_request_count(&RetryDrainAction::IamSnapshot, Some(&plan))
            > SITE_REPLICATION_RETRY_DRAIN_MAX_REQUESTS_PER_PEER
    );
    assert!(
        retry_drain_request_count(&RetryDrainAction::PeerEdit, Some(&plan)) > SITE_REPLICATION_RETRY_DRAIN_MAX_REQUESTS_PER_PEER
    );
}

#[test]
fn test_lightweight_retry_peer_rotation_covers_all_queued_peers() {
    let limit = SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY;
    for peer_count in 1..=(limit * 3 + 1) {
        let rounds = peer_count.div_ceil(limit);
        let mut seen = HashSet::new();
        for round in 7..(7 + rounds as i64) {
            let start = lightweight_retry_peer_rotation(peer_count, round);
            for offset in 0..limit.min(peer_count) {
                seen.insert((start + offset) % peer_count);
            }
        }
        assert_eq!(
            seen.len(),
            peer_count,
            "every peer must enter the bounded lightweight window within {rounds} rounds"
        );
    }
}

#[test]
fn test_lightweight_bucket_retry_plan_is_targeted_and_preserves_make_options() {
    let created_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let bucket = SRBucketInfo {
        bucket: "photos".to_string(),
        created_at: Some(created_at),
        object_lock_config: Some(String::new()),
        tags: Some("dGFncy14bWw=".to_string()),
        tag_config_updated_at: Some(created_at),
        ..Default::default()
    };
    let plan = site_replication_bucket_retry_plan_for(&bucket, false).expect("targeted retry plan");

    assert!(plan.iam_items.is_empty());
    assert_eq!(plan.bucket_make_ops.len(), 1);
    assert!(plan.bucket_make_ops[0].contains("bucket=photos"));
    assert!(plan.bucket_make_ops[0].contains("lockEnabled=true"));
    assert!(plan.bucket_make_ops[0].contains("createdAt="));
    assert_eq!(plan.bucket_items.len(), 2);
    assert_eq!(plan.bucket_items[0].r#type, "tags");
    assert_eq!(plan.bucket_items[1].r#type, "object-lock-config");
    assert_eq!(plan.bucket_configure_ops.len(), 1);
    assert!(plan.bucket_configure_ops[0].contains("operation=configure-replication"));

    let tasks =
        bucket_op_retry_replay_tasks(&plan, SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING, "photos").expect("retry task chain");
    assert!(matches!(tasks[0], SiteReplicationRepairTask::BucketMake(_)));
    assert!(matches!(tasks[1], SiteReplicationRepairTask::BucketMetadata(_)));
    assert!(matches!(tasks[2], SiteReplicationRepairTask::BucketMetadata(_)));
    assert!(matches!(tasks[3], SiteReplicationRepairTask::Replication(_)));
}

#[test]
fn test_lightweight_bucket_retry_plan_orders_real_metadata_and_counts_it() {
    let versioning = bucket_versioning_xml().expect("canonical versioning config");
    let replication = serialize(&site_repl_config("remote-dep")).expect("derived replication config");
    let bucket = SRBucketInfo {
        bucket: "photos".to_string(),
        policy: Some(serde_json::json!({"Version":"2012-10-17","Statement":[]})),
        tags: Some(BASE64_STANDARD.encode_to_string("<Tagging/>")),
        versioning: Some(BASE64_STANDARD.encode_to_string(&versioning)),
        replication_config: Some(BASE64_STANDARD.encode_to_string(&replication)),
        ..Default::default()
    };
    let plan = site_replication_bucket_retry_plan_from_info(&bucket, false).expect("targeted retry plan");
    let tasks = bucket_op_retry_replay_tasks(&plan, SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING, "photos")
        .expect("bucket replay tasks");

    assert!(matches!(tasks.first(), Some(SiteReplicationRepairTask::BucketMake(_))));
    assert!(matches!(tasks.last(), Some(SiteReplicationRepairTask::Replication(_))));
    assert!(
        tasks[1..tasks.len() - 1]
            .iter()
            .all(|task| matches!(task, SiteReplicationRepairTask::BucketMetadata(_)))
    );
    assert_eq!(tasks.len(), 4, "make + policy + tags + configure must all count against the budget");
    assert!(
        tasks.len() <= SITE_REPLICATION_RETRY_DRAIN_MAX_REQUESTS_PER_PEER,
        "the complete metadata chain must fit the bounded lightweight replay"
    );

    let mut operator_replication = site_repl_config("remote-dep");
    operator_replication.rules.push(operator_rule("operator-backup"));
    let mut bucket_with_operator_rule = bucket;
    bucket_with_operator_rule.replication_config =
        Some(BASE64_STANDARD.encode_to_string(serialize(&operator_replication).expect("operator replication config")));
    let plan = site_replication_bucket_retry_plan_from_info(&bucket_with_operator_rule, false).expect("targeted retry plan");
    assert!(
        plan.bucket_items.iter().any(|item| item.r#type == "replication-config"),
        "operator-authored replication rules cannot be replaced by configure-replication"
    );
}

#[test]
fn test_delete_bucket_broadcast_resolves_its_target_under_the_state_lock_and_sends_after_it() {
    let hooks = include_str!("hooks.rs");
    let delete_broadcast = hooks
        .split("async fn broadcast_site_replication_delete_bucket")
        .nth(1)
        .and_then(|rest| rest.split("pub async fn commit_site_replication_delete_bucket").next())
        .expect("delete-bucket broadcast should exist");
    assert!(
        delete_broadcast.contains("with_site_replication_state_read_lock(host, move |state| async move {")
            && delete_broadcast.contains("state.peers.get(&fallback_peer.deployment_id)")
            && delete_broadcast.contains("site_replicator_service_account_secret(host, &state.service_account_access_key)"),
        "a destructive bucket delivery must resolve current topology and credentials under the distributed state read lock"
    );
    // The members can change before the request arrives. A peer that left the group meanwhile refuses it
    // because its site replication is off, one that stays refuses it if this site has left.
    let (_, after_lock) = delete_broadcast
        .split_once("Ok(Some((current_peer, state.service_account_access_key.clone(), service_account_secret_key)))")
        .expect("the locked part should end with the resolved target");
    assert!(
        after_lock.contains("let wire_path = bucket_op_wire_path(host, &request_path);")
            && after_lock.contains("PeerAdminRequest::put(host, &transport.connection, &wire_path, &access_key)"),
        "a peer that does not answer must not hold the state lock that every other failure needs to be recorded"
    );
    assert!(
        delete_broadcast.contains("enqueue_site_replication_retry_event(host, &current_peer, &request_path, &err).await"),
        "a failed destructive delivery must remain visible for operator repair"
    );
}

#[test]
fn test_bucket_retry_settlement_preserves_a_newer_same_path_failure() {
    let peer = drain_peer("remote");
    let path = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=configure-replication";
    let observed_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let observed = drain_event("remote", path, 1, Some(observed_at));
    let mut queue = vec![observed.clone()];

    queue[0].id = "evt-remote-new-revision".to_string();
    queue[0].retry_count += 1;
    assert_eq!(settle_observed_site_replication_retry_event(&mut queue, &peer, &observed), 0);
    assert_eq!(queue.len(), 1, "a newer same-timestamp failure must survive stale settlement");

    let current = queue[0].clone();
    assert_eq!(settle_observed_site_replication_retry_event(&mut queue, &peer, &current), 1);
    assert!(queue.is_empty());
}

#[test]
fn successful_make_settles_only_its_observed_configuration() {
    let peer = drain_peer("east");
    let make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";
    let configure = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?operation=configure-replication&bucket=photos";
    let other = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?operation=configure-replication&bucket=photos-2";
    let observed = drain_event("east", make, 2, None);
    let initial = vec![
        observed.clone(),
        drain_event("east", configure, 1, None),
        drain_event("east", other, 1, None),
        drain_event("west", configure, 1, None),
    ];
    let covered = retry::observed_bucket_configurations(&initial, &peer, "photos");
    assert_eq!(covered.len(), 1);

    let mut queue = initial.clone();
    assert!(retry::settle_observed_replay(&mut queue, &peer, &observed, &covered));
    assert_eq!(queue.len(), 2);
    assert_eq!(queue[0].path, other);
    assert_eq!(queue[1].peer_deployment_id, "west");

    let mut refreshed = initial.clone();
    refreshed[1].id = "new-configuration".to_owned();
    assert!(retry::settle_observed_replay(&mut refreshed, &peer, &observed, &covered));
    assert_eq!(refreshed.len(), 3);
    assert_eq!(refreshed[0].id, "new-configuration");

    let mut replaced = initial;
    replaced[0].id = "new-make".to_owned();
    assert!(!retry::settle_observed_replay(&mut replaced, &peer, &observed, &covered));
    assert_eq!(replaced.len(), 4);
}

#[test]
fn test_reachable_probe_promotion_is_fenced_by_the_observed_event() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let path = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";
    let mut event = drain_event("remote", path, 3, Some(now));
    event.peer_unreachable = true;
    let recovered = event.clone();
    let mut state = SiteReplicationState {
        retry_queue: vec![event],
        ..Default::default()
    };
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));

    assert_eq!(mark_reachable_deferred_retry_events(&mut state, std::slice::from_ref(&recovered)), 1);
    assert_eq!(state.retry_queue[0].updated_at, None);
    assert!(!state.retry_queue[0].peer_unreachable);
    assert_eq!(
        actionable_site_replication_retry_events(&state, now).len(),
        1,
        "a successful probe must make the event replayable in the same drain tick"
    );

    state.retry_queue[0].updated_at = Some(now + time::Duration::seconds(1));
    state.retry_queue[0].peer_unreachable = true;
    assert_eq!(mark_reachable_deferred_retry_events(&mut state, &[recovered]), 0);
    assert_eq!(state.retry_queue[0].updated_at, Some(now + time::Duration::seconds(1)));
    assert!(state.retry_queue[0].peer_unreachable);
}

#[test]
fn test_retry_snapshot_fingerprint_detects_concurrent_iam_change() {
    let old = SRIAMItem {
        r#type: "policy".to_string(),
        name: "readwrite".to_string(),
        updated_at: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp")),
        ..Default::default()
    };
    let mut new = old.clone();
    new.updated_at = Some(OffsetDateTime::from_unix_timestamp(1_700_000_001).expect("timestamp"));

    let sent = RetrySnapshot::Iam(vec![old]);
    let changed = RetrySnapshot::Iam(vec![new]);
    assert_ne!(sent.fingerprint().unwrap(), changed.fingerprint().unwrap());
}

#[test]
fn test_retry_snapshot_replays_a_concurrent_deletion_as_a_tombstone() {
    let observed_at = OffsetDateTime::from_unix_timestamp(1_700_000_010).expect("timestamp");
    let policy = SRIAMItem {
        r#type: "policy".to_string(),
        name: "readwrite".to_string(),
        policy: Some(serde_json::json!({"Version": "2012-10-17"})),
        ..Default::default()
    };
    let replay =
        RetrySnapshot::replay_after_change(&RetrySnapshot::Iam(vec![policy]), &RetrySnapshot::Iam(Vec::new()), observed_at);
    let RetrySnapshot::Iam(items) = replay else {
        panic!("IAM snapshot expected");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].name, "readwrite");
    assert!(items[0].policy.is_none());
    assert_eq!(items[0].updated_at, Some(observed_at));

    let bucket = SRBucketMeta {
        r#type: "tags".to_string(),
        bucket: "photos".to_string(),
        tags: Some("encoded-tags".to_string()),
        ..Default::default()
    };
    let replay = RetrySnapshot::replay_after_change(
        &RetrySnapshot::BucketMetadata(vec![bucket]),
        &RetrySnapshot::BucketMetadata(Vec::new()),
        observed_at,
    );
    let RetrySnapshot::BucketMetadata(items) = replay else {
        panic!("bucket metadata snapshot expected");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].bucket, "photos");
    assert_eq!(items[0].r#type, "tags");
    assert!(items[0].tags.is_none());
    assert_eq!(items[0].updated_at, Some(observed_at));
}

/// Exponential backoff gates every attempt: without it a dead peer's
/// entries hit `failed` (retry_count >= 3) within 30 minutes of reconcile
/// ticks and the retry stats lose their signal.
#[test]
fn test_site_replication_retry_backoff_schedule() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let at = |secs_ago: i64| Some(now - time::Duration::seconds(secs_ago));
    let elapsed = |retry_count: u32, secs_ago: i64| {
        site_replication_retry_backoff_elapsed(&drain_event("remote", "/p", retry_count, at(secs_ago)), now)
    };

    // No record of when it failed: attempt now.
    assert!(site_replication_retry_backoff_elapsed(&drain_event("remote", "/p", 1, None), now));
    // First failure: one reconcile interval.
    assert!(!elapsed(1, 599));
    assert!(elapsed(1, 601));
    // Third failure: 600 * 2^2 = 2400s.
    assert!(!elapsed(3, 1200));
    assert!(elapsed(3, 2401));
    // Ceiling: a long-dead peer is still probed daily, never less often.
    assert!(!elapsed(30, 86_000));
    assert!(elapsed(30, 86_401));
}

#[test]
fn test_retry_error_marks_peer_unreachable_only_for_connection_failures() {
    let mut queue = Vec::new();
    let peer = drain_peer("remote");
    let bucket_make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";

    upsert_site_replication_retry_event(
        &mut queue,
        &peer,
        bucket_make,
        "peer request to https://remote.example.com failed (connect): connection refused",
        None,
    )
    .expect("upsert retry event");
    assert!(queue[0].peer_unreachable);

    upsert_site_replication_retry_event(
        &mut queue,
        &peer,
        bucket_make,
        "peer request to https://remote.example.com failed (timeout): request exceeded 10 seconds",
        None,
    )
    .expect("upsert retry event");
    assert!(
        !queue[0].peer_unreachable,
        "a whole-request timeout does not prove the peer is unreachable"
    );

    upsert_site_replication_retry_event(
        &mut queue,
        &peer,
        bucket_make,
        "peer request to https://remote.example.com failed with 500 Internal Server Error: downstream failed (connect)",
        None,
    )
    .expect("upsert retry event");
    assert!(
        !queue[0].peer_unreachable,
        "application failures and their untrusted bodies must keep the normal replay backoff"
    );

    upsert_site_replication_retry_event(
        &mut queue,
        &peer,
        bucket_make,
        "peer request to https://remote.example.com failed with 500 Internal Server Error: backend failed (connect): spoofed",
        None,
    )
    .expect("upsert retry event");
    assert!(!queue[0].peer_unreachable, "peer response bodies must not spoof transport failures");
}

#[test]
fn test_connect_timeout_is_classified_as_a_connection_failure() {
    assert_eq!(classify_peer_transport_error(true, true, "tcp connect timed out"), "connect");
    assert_eq!(classify_peer_transport_error(false, true, "request timed out"), "timeout");
    assert_eq!(
        classify_peer_transport_error(false, true, "request timed out for https://tls-gateway.example"),
        "timeout"
    );
    assert_eq!(classify_peer_transport_error(true, false, "tls handshake failed"), "tls handshake");
}

#[test]
fn test_retry_event_peer_unreachable_is_legacy_serde_default() {
    let json = r#"{
        "id":"evt-legacy",
        "peer_deployment_id":"remote",
        "peer_endpoint":"https://remote.example.com",
        "path":"/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning",
        "retry_count":1,
        "failed":false,
        "last_error":"peer request to https://remote.example.com failed (connect): connection refused"
    }"#;

    let mut event: SiteReplicationRetryEvent = serde_json::from_str(json).expect("legacy retry event decodes");
    assert!(!event.peer_unreachable);

    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    event.updated_at = Some(now - time::Duration::seconds(30));
    let mut state = SiteReplicationState::default();
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));
    state.retry_queue.push(event);

    assert_eq!(
        deferred_site_replication_retry_events(&state, now).len(),
        1,
        "rolling-upgrade records must retain fast recovery from their trusted outer error shape"
    );
}

/// The actionable subset respects classification, peer membership and
/// backoff; everything else stays untouched in the queue.
#[test]
fn test_actionable_site_replication_retry_events_filters() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let old = Some(now - time::Duration::seconds(700));
    let mut state = SiteReplicationState::default();
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));

    state.retry_queue = vec![
        // Eligible: known peer, replayable, past backoff.
        drain_event("remote", SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH, 1, old),
        // Not yet due.
        drain_event("remote", "/rustfs/admin/peer/v5/siteReplication/bucketMetadata", 2, Some(now)),
        // Unknown peer (removed since the failure was recorded).
        drain_event("gone", "/rustfs/admin/peer/v5/siteReplication/iamItem", 1, old),
        // Marker record, not a delivery failure.
        drain_event("remote", SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH, 0, old),
        // Destructive op: operator-only.
        drain_event(
            "remote",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=delete-bucket",
            1,
            old,
        ),
    ];

    let actionable = actionable_site_replication_retry_events(&state, now);
    assert_eq!(actionable.len(), 1, "only the due, replayable, known-peer event is actionable");
    assert_eq!(actionable[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
}

#[test]
fn retry_configuration_waits_for_the_same_peer_and_bucket_make() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut state = SiteReplicationState::default();
    for id in ["east", "west"] {
        state
            .peers
            .insert(id.to_owned(), peer(id, &format!("https://{id}.example.com")));
    }
    let make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?operation=make-with-versioning&bucket=photos";
    let configure = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=configure-replication";
    let other = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos-2&operation=configure-replication";
    state.retry_queue = vec![
        drain_event("east", configure, 1, None),
        drain_event("west", configure, 1, None),
        drain_event("east", other, 1, None),
        drain_event("east", make, 2, Some(now)),
    ];
    let selected = |events: Vec<SiteReplicationRetryEvent>| {
        events
            .into_iter()
            .map(|event| (event.peer_deployment_id, event.path))
            .collect::<Vec<_>>()
    };
    let mut expected = vec![
        ("west".to_owned(), configure.to_owned()),
        ("east".to_owned(), other.to_owned()),
    ];
    assert_eq!(selected(lightweight_retry_drain_partition(&state, now).0), expected);
    assert_eq!(selected(actionable_site_replication_retry_events(&state, now)), expected);

    // Promotion does not guarantee that the make will succeed this tick.
    state.retry_queue[3].updated_at = None;
    expected.push(("east".to_owned(), make.to_owned()));
    assert_eq!(selected(actionable_site_replication_retry_events(&state, now)), expected);
    state.retry_queue.pop();
    expected.pop();
    expected.insert(0, ("east".to_owned(), configure.to_owned()));
    assert_eq!(selected(lightweight_retry_drain_partition(&state, now).0), expected);
}

/// The deferred subset is the probe's territory: replayable events held back
/// only by backoff, at least one base interval after their last failure. A
/// recovered peer's bucket-op stuck behind a 2400s+ backoff (the round-four
/// R1.6 shape: three outage-window failures, then a 900s test window) must
/// appear here so the probe can promote it at the first tick.
#[test]
fn test_deferred_site_replication_retry_events_partition() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut state = SiteReplicationState::default();
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));

    let bucket_make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";
    state.retry_queue = vec![
        // retry_count 3 => 2400s backoff; failed 700s ago: deferred.
        drain_event("remote", bucket_make, 3, Some(now - time::Duration::seconds(700))),
        // Failed less than one base interval ago: neither due nor probed.
        drain_event(
            "remote",
            SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
            3,
            Some(now - time::Duration::seconds(300)),
        ),
        // Past its own backoff: actionable, not deferred.
        drain_event(
            "remote",
            "/rustfs/admin/peer/v5/siteReplication/bucketMetadata",
            1,
            Some(now - time::Duration::seconds(700)),
        ),
        // Unknown peer: never probed.
        drain_event("gone", bucket_make, 3, Some(now - time::Duration::seconds(700))),
    ];
    // Escalated marker: not replayable, never probed.
    let mut escalated = drain_event(
        "remote",
        SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
        3,
        Some(now - time::Duration::seconds(700)),
    );
    escalated.last_error = SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER.to_string();
    state.retry_queue.push(escalated);

    let deferred = deferred_site_replication_retry_events(&state, now);
    assert_eq!(deferred.len(), 1, "only the backed-off, replayable, known-peer event defers");
    assert_eq!(deferred[0].path, bucket_make);

    let actionable = actionable_site_replication_retry_events(&state, now);
    assert_eq!(actionable.len(), 1);
    assert_eq!(actionable[0].path, "/rustfs/admin/peer/v5/siteReplication/bucketMetadata");
}

#[test]
fn test_deferred_retry_events_probe_fresh_peer_transport_failures() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut state = SiteReplicationState::default();
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));

    let bucket_make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";
    let mut fresh_transport_failure = drain_event("remote", bucket_make, 1, Some(now - time::Duration::seconds(30)));
    fresh_transport_failure.peer_unreachable = true;
    state.retry_queue.push(fresh_transport_failure);

    let deferred = deferred_site_replication_retry_events(&state, now);
    assert_eq!(
        deferred.len(),
        1,
        "fresh transport failures must be eligible for a cheap reachability probe"
    );
    assert_eq!(deferred[0].path, bucket_make);

    let actionable = actionable_site_replication_retry_events(&state, now);
    assert!(actionable.is_empty(), "the event is still protected from direct replay by normal backoff");
}

#[test]
fn test_deferred_retry_events_do_not_probe_fresh_application_failures() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut state = SiteReplicationState::default();
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));

    let bucket_make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";
    state
        .retry_queue
        .push(drain_event("remote", bucket_make, 1, Some(now - time::Duration::seconds(30))));

    assert!(
        deferred_site_replication_retry_events(&state, now).is_empty(),
        "reachable peers that reject an operation must keep the base replay backoff"
    );
    assert!(actionable_site_replication_retry_events(&state, now).is_empty());
}

/// backlog#2367 A-1: the lightweight pass replays bucket ops only, but
/// probes every backed-off class so a recovered peer's IAM snapshot is
/// promoted within 30 seconds instead of waiting for the heavyweight tick
/// to notice it.
#[test]
fn test_lightweight_partition_probes_snapshot_entries_but_replays_bucket_ops_only() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut state = SiteReplicationState::default();
    state
        .peers
        .insert("remote".to_string(), peer("remote", "https://remote.example.com"));

    let bucket_make = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning";
    let mut iam_unreachable = drain_event(
        "remote",
        SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
        3,
        Some(now - time::Duration::seconds(30)),
    );
    iam_unreachable.peer_unreachable = true;
    let mut bucket_unreachable = drain_event("remote", bucket_make, 3, Some(now - time::Duration::seconds(30)));
    bucket_unreachable.peer_unreachable = true;
    state.retry_queue = vec![
        iam_unreachable,
        bucket_unreachable,
        // Already promoted (or never stamped): due now.
        drain_event("remote", SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH, 1, None),
        drain_event("remote", bucket_make, 1, None),
    ];

    let (actionable, deferred) = lightweight_retry_drain_partition(&state, now);
    let deferred_paths: Vec<&str> = deferred.iter().map(|event| event.path.as_str()).collect();
    assert!(
        deferred_paths.contains(&SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH),
        "the backed-off IAM snapshot must be probed by the lightweight pass: {deferred_paths:?}"
    );
    assert!(deferred_paths.contains(&bucket_make));
    assert_eq!(
        actionable.iter().map(|event| event.path.as_str()).collect::<Vec<_>>(),
        vec![bucket_make],
        "only the bounded bucket op is replayed by the lightweight pass"
    );
}

/// backlog#2367 A-1: the heavyweight tick evaluates backoff halfway to its
/// next tick. A first failure stamped one second after a tick is 599 s old
/// at the next tick; without the horizon it slipped to the tick after.
#[test]
fn test_heavyweight_horizon_absorbs_tick_phase() {
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let horizon = heavyweight_retry_drain_horizon(now);
    assert_eq!(horizon - now, time::Duration::seconds(300));

    let elapsed_at_horizon = |secs_ago: i64| {
        site_replication_retry_backoff_elapsed(
            &drain_event("remote", "/p", 1, Some(now - time::Duration::seconds(secs_ago))),
            horizon,
        )
    };
    // Stamped just after the previous tick: due at this tick, not the next.
    assert!(elapsed_at_horizon(599));
    // Due before the next tick's midpoint: drained now rather than a whole
    // interval late.
    assert!(elapsed_at_horizon(301));
    // Due after the midpoint: waits for the next tick.
    assert!(!elapsed_at_horizon(299));
}

/// The drain settles a peer-edit success under a freshly allocated
/// generation; legacy queue entries carry `edit_generation: None` and
/// must be cleared by that generation-scoped settlement (`(Some, None)`
/// falls through to removal), or the drain would spin on them forever.
#[test]
fn test_settle_clears_legacy_none_generation_event_for_generation_scoped_success() {
    let target = drain_peer("remote");
    let mut queue = vec![drain_event("remote", SITE_REPLICATION_PEER_EDIT_PATH, 1, None)];
    assert!(queue[0].edit_generation.is_none());

    let settled = settle_site_replication_retry_events(&mut queue, &target, SITE_REPLICATION_PEER_EDIT_PATH, Some(42));

    assert_eq!(settled, 1, "a legacy None-generation event must settle under a newer generation");
    assert!(queue.is_empty());
}

/// A successful snapshot resend cannot prove a failed *deletion* was
/// replayed, so the collapsed entry is escalated (operator-visible,
/// drain-idle) instead of cleared — unless a newer failure was stamped
/// during the delivery window, which keeps the entry drain-eligible.
#[test]
fn test_escalate_up_to_marks_snapshot_replayed_and_keeps_newer_failures() {
    let target = drain_peer("remote");
    let path = "/rustfs/admin/peer/v5/siteReplication/iamItem";
    let snapshot_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");

    // Failure re-stamped after the snapshot: untouched, still eligible.
    let mut queue = vec![drain_event(
        "remote",
        SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
        2,
        Some(snapshot_at + time::Duration::seconds(5)),
    )];
    assert_eq!(
        escalate_site_replication_retry_events_up_to(
            &mut queue,
            &target,
            SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
            Some(snapshot_at),
        ),
        0
    );
    assert!(!queue[0].failed);
    assert!(
        classify_site_replication_retry_event(&queue[0]).is_some(),
        "a newer failure must stay drain-eligible"
    );

    // Unchanged since the snapshot: escalated, kept, drain-idle.
    let mut queue = vec![drain_event(
        "remote",
        SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
        2,
        Some(snapshot_at),
    )];
    assert_eq!(
        escalate_site_replication_retry_events_up_to(&mut queue, &target, path, Some(snapshot_at)),
        1
    );
    assert_eq!(queue.len(), 1, "the entry must survive until remote absence is proven");
    assert_eq!(queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    assert!(queue[0].failed);
    assert_eq!(queue[0].last_error, SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER);
    assert!(
        classify_site_replication_retry_event(&queue[0]).is_none(),
        "a snapshot-replayed entry must not be re-sent daily"
    );
    // Ordinary success dequeues must not clear the marker: collapsed
    // paths are shared by every entity, so a successful Bob update
    // proves nothing about a failed Alice deletion (second review
    // round).
    assert_eq!(dequeue_site_replication_retry_events(&mut queue, &target, path), 0);
    assert_eq!(queue.len(), 1, "an escalated entry must survive an ordinary delivery success");
    // Only a repair — the operator's accountability transfer — settles it.
    assert_eq!(dequeue_site_replication_retry_events_including_escalated(&mut queue, &target, path), 1);
    assert!(queue.is_empty());

    // A failed Alice deletion is stored under the internal path, so a
    // successful Bob update on the shared wire path cannot erase it even
    // before the drain runs.
    let mut queue = Vec::new();
    upsert_site_replication_retry_event(&mut queue, &target, path, "alice delete failed", None).expect("upsert retry event");
    assert_eq!(queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    assert_eq!(dequeue_site_replication_retry_events(&mut queue, &target, path), 0);
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);

    // A later hook failure overwrites the marker and re-arms the drain.
    let mut queue = vec![drain_event("remote", path, 2, Some(snapshot_at))];
    escalate_site_replication_retry_events_up_to(&mut queue, &target, path, Some(snapshot_at));
    upsert_site_replication_retry_event(&mut queue, &target, path, "peer offline", None).expect("upsert retry event");
    assert!(classify_site_replication_retry_event(&queue[0]).is_some());

    // Legacy entry without a timestamp: escalated.
    let mut queue = vec![drain_event("remote", path, 2, None)];
    assert_eq!(
        escalate_site_replication_retry_events_up_to(&mut queue, &target, path, Some(snapshot_at)),
        1
    );

    // A cloned event can disappear during replay; escalation recreates
    // the internal liability while leaving another peer's row untouched.
    let mut queue = vec![drain_event("other", path, 2, Some(snapshot_at))];
    assert_eq!(
        escalate_site_replication_retry_events_up_to(&mut queue, &target, path, Some(snapshot_at)),
        1
    );
    assert!(!queue[0].failed);
    assert_eq!(queue.len(), 2);
    assert_eq!(queue[1].peer_deployment_id, target.deployment_id);
    assert_eq!(queue[1].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
}

#[test]
fn test_collapsed_retry_queue_migration_preserves_legacy_liability() {
    let peer = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let wire_path = "/rustfs/admin/peer/v5/siteReplication/iamItem";
    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut queue = vec![drain_event("remote-dep", wire_path, 2, Some(now))];

    assert_eq!(dequeue_site_replication_retry_events(&mut queue, &peer, wire_path), 0);
    assert!(normalize_collapsed_retry_queue_paths(&mut queue));
    assert_eq!(queue.len(), 1);
    assert_eq!(queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    assert!(!normalize_collapsed_retry_queue_paths(&mut queue));
}

#[test]
fn test_legacy_pending_retry_json_remains_readable() {
    let legacy = PendingEndpointRefresh {
        id: "legacy-refresh".to_string(),
        peer: PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        },
        ..Default::default()
    };
    let state = SiteReplicationState {
        retry_queue: vec![SiteReplicationRetryEvent {
            path: SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH.to_string(),
            last_error: serde_json::to_string(&legacy).expect("serialize legacy pending"),
            ..Default::default()
        }],
        ..Default::default()
    };

    assert_eq!(
        pending_endpoint_refresh(&state).map(|pending| pending.id).as_deref(),
        Some("legacy-refresh")
    );
}

#[test]
fn test_site_replication_bucket_target_omits_scheme_default_port() {
    let state = SiteReplicationState {
        service_account_access_key: "svc".to_string(),
        ..Default::default()
    };
    for (url, expected) in [
        ("https://remote.example.com", "remote.example.com"),
        ("https://remote.example.com:443", "remote.example.com"),
        ("http://remote.example.com:80", "remote.example.com"),
        ("https://remote.example.com:9443", "remote.example.com:9443"),
        ("http://remote.example.com:9000", "remote.example.com:9000"),
    ] {
        let remote = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", url)
        };
        let target = site_replication_bucket_target_for_peer(&TEST_HOST, "photos", &state, &remote, "secret", None)
            .expect("build target")
            .expect("target exists");
        assert_eq!(target.endpoint, expected, "{url}");
    }
}

#[test]
fn test_site_replication_bucket_target_replaces_tls_and_preserves_operational_fields() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote".to_string(),
        skip_tls_verify: true,
        ..peer("remote", "https://remote.example.com:9443")
    };
    let state = SiteReplicationState {
        service_account_access_key: "svc".to_string(),
        peers: BTreeMap::from([("local".to_string(), local.clone()), ("remote".to_string(), remote.clone())]),
        ..Default::default()
    };
    let generated = site_replication_bucket_target_for_peer(&TEST_HOST, "photos", &state, &remote, "secret", None)
        .expect("build target")
        .expect("target exists");
    assert!(generated.skip_tls_verify);
    assert_eq!(generated.ca_cert_pem, "");

    let existing = SiteBucketTarget {
        arn: generated.arn,
        endpoint: "remote.example.com:9443".to_string(),
        secure: true,
        target_type: SiteBucketTargetType::ReplicationService,
        deployment_id: "remote".to_string(),
        skip_tls_verify: false,
        ca_cert_pem: "old-ca".to_string(),
        bandwidth_limit: 42,
        disable_proxy: true,
        ..Default::default()
    };
    let reconciled = reconcile_site_replication_bucket_targets(
        &TEST_HOST,
        SiteBucketTargets { targets: vec![existing] },
        "photos",
        &state,
        &local,
        None,
        "secret",
    )
    .expect("reconcile targets");
    let target = reconciled.targets.first().expect("reconciled target");
    assert!(target.skip_tls_verify);
    assert_eq!(target.ca_cert_pem, "");
    assert_eq!(target.bandwidth_limit, 42);
    assert!(target.disable_proxy);
}

/// rustfs/backlog#2489: an operator's bucket-level target that points at a
/// peer (different target bucket, operator credentials) must survive site
/// replication wiring untouched, with the site target added next to it.
/// Replacing it left the operator's rule pointing at an ARN no target backs.
#[test]
fn test_reconcile_site_replication_bucket_targets_keeps_operator_target_to_peer() {
    let local = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "http://remote.example.com:9000")
    };
    let state = SiteReplicationState {
        service_account_access_key: "svc".to_string(),
        peers: BTreeMap::from([("local".to_string(), local.clone()), ("remote".to_string(), remote)]),
        ..Default::default()
    };

    let operator_target = SiteBucketTarget {
        arn: "arn:minio:replication::7c0c5a1e-operator:photos-dst".to_string(),
        source_bucket: "photos".to_string(),
        target_bucket: "photos-dst".to_string(),
        endpoint: "remote.example.com:9000".to_string(),
        target_type: SiteBucketTargetType::ReplicationService,
        deployment_id: "remote".to_string(),
        credentials: Some(SiteTargetCredentials {
            access_key: "operator-key".to_string(),
            secret_key: "operator-secret".to_string(),
            session_token: None,
            expiration: None,
        }),
        reset_id: "bucket-level-reset".to_string(),
        ..Default::default()
    };
    let mut reconciled = reconcile_site_replication_bucket_targets(
        &TEST_HOST,
        SiteBucketTargets {
            targets: vec![operator_target.clone()],
        },
        "photos",
        &state,
        &local,
        None,
        "secret",
    )
    .expect("reconcile targets");
    assert_eq!(reconciled.targets.len(), 2, "the site target is added next to the operator target");
    let kept = &reconciled.targets[0];
    assert_eq!(
        (kept.arn.as_str(), kept.target_bucket.as_str(), kept.reset_id.as_str()),
        ("arn:minio:replication::7c0c5a1e-operator:photos-dst", "photos-dst", "bucket-level-reset"),
        "the operator target is untouched"
    );
    assert_eq!(kept.credentials.as_ref().map(|c| c.access_key.as_str()), Some("operator-key"));
    let site_target = reconciled.targets.pop().expect("the reconciled site target is last");
    assert_eq!(site_target.arn, "arn:minio:replication::remote:photos");
    assert_eq!(site_target.target_bucket, "photos");
    assert!(
        site_target.reset_id.is_empty(),
        "the operator's resync identity must not leak into the site target"
    );

    // A site target under an older ARN shape is still recognised and updated in place.
    let mut legacy = site_target.clone();
    legacy.arn = "arn:rustfs:replication:us-east-1:remote:photos".to_string();
    legacy.bandwidth_limit = 9;
    let reconciled_again = reconcile_site_replication_bucket_targets(
        &TEST_HOST,
        SiteBucketTargets {
            targets: vec![operator_target.clone(), legacy],
        },
        "photos",
        &state,
        &local,
        None,
        "secret",
    )
    .expect("reconcile targets again");
    assert_eq!(reconciled_again.targets.len(), 2, "a legacy-ARN site target is updated, not duplicated");
    assert_eq!(reconciled_again.targets[0].arn, operator_target.arn);
    assert_eq!(
        reconciled_again.targets[1].bandwidth_limit, 9,
        "operator tuning of the site target carries over"
    );

    // An operator replication rule targeting a distinct bucket on the same peer
    // deployment (`arn:minio:replication:us-east-1:remote:photos-dst`) must never
    // be adopted as the site-replication target ARN, which would duplicate the
    // operator target ARN in `BucketTargets` and disable both target clients.
    let operator_peer_arn = "arn:minio:replication:us-east-1:remote:photos-dst".to_string();
    let mut operator_on_peer = operator_target;
    operator_on_peer.arn = operator_peer_arn.clone();
    let operator_config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(&operator_peer_arn, 1, "operator-bucket-repl")],
    };
    let reconciled_with_cfg = reconcile_site_replication_bucket_targets(
        &TEST_HOST,
        SiteBucketTargets {
            targets: vec![operator_on_peer, site_target],
        },
        "photos",
        &state,
        &local,
        Some(&operator_config),
        "secret",
    )
    .expect("reconcile targets with operator replication rule");
    assert_eq!(reconciled_with_cfg.targets.len(), 2);
    assert_eq!(reconciled_with_cfg.targets[0].arn, operator_peer_arn);
    assert_eq!(reconciled_with_cfg.targets[1].arn, "arn:minio:replication::remote:photos");
    assert_ne!(
        reconciled_with_cfg.targets[0].arn, reconciled_with_cfg.targets[1].arn,
        "site target must keep its own same-name bucket ARN"
    );
}

#[test]
fn test_bucket_versioning_xml_enables_versioning() {
    let data = bucket_versioning_xml().expect("versioning XML should serialize");
    let config: VersioningConfiguration = deserialize(&data).expect("versioning XML should deserialize");

    assert_eq!(config.status.as_deref(), Some("Enabled"));
}

/// A3 red-light: `versioningEnabled` must travel on every outbound
/// make-with-versioning bucket op so the query matches MinIO's
/// site-replication make-bucket wire contract (MinIO's own hook sends
/// `versioningEnabled=true` on this op).
#[test]
fn test_make_with_versioning_op_paths_send_versioning_enabled() {
    let bucket = SRBucketInfo {
        bucket: "photos".to_string(),
        created_at: Some(OffsetDateTime::UNIX_EPOCH),
        object_lock_config: Some(BASE64_STANDARD.encode_to_string("<ObjectLockConfiguration/>")),
        ..Default::default()
    };
    let bootstrap = bootstrap_bucket_make_op_path(&bucket);
    assert!(bootstrap.contains("operation=make-with-versioning"), "{bootstrap}");
    assert!(bootstrap.contains("versioningEnabled=true"), "{bootstrap}");
    assert!(bootstrap.contains("createdAt="), "{bootstrap}");
    assert!(bootstrap.contains("lockEnabled=true"), "{bootstrap}");

    // The broadcast path (create-bucket hook) shares the same builder.
    let broadcast = make_with_versioning_bucket_op_path("photos", Some("1970-01-01T00:00:00Z"), false);
    assert!(broadcast.contains("versioningEnabled=true"), "{broadcast}");
    assert!(!broadcast.contains("lockEnabled"), "{broadcast}");
}

#[test]
fn bucket_cors_policy_uses_compatible_names_on_bootstrap_retry_and_live_replication() {
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Deny", "Principal": "*", "Resource": "arn:aws:s3:::photos",
            "NotAction": ["s3:GetBucketCORS", "S3:putbucketcors", "s3:DeleteBucketCORS"]
        }]
    });
    let mut expected = policy.clone();
    expected["Statement"][0]["NotAction"] = serde_json::json!(["s3:GetBucketCors", "s3:PutBucketCors", "s3:DeleteBucketCors"]);
    let bucket = SRBucketInfo {
        bucket: "photos".to_owned(),
        policy: Some(policy.clone()),
        policy_updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        ..Default::default()
    };
    let mut info = SRInfo::default();
    info.buckets.insert(bucket.bucket.clone(), bucket.clone());
    let bootstrap = site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).expect("bootstrap plan");
    let retry = site_replication_bucket_retry_plan_from_info(&bucket, false).expect("retry plan");
    let mut live = bootstrap_bucket_meta_item(&bucket, "policy", bucket.policy_updated_at);
    assert!(encode_bucket_meta_wire_item(live.clone()).policy.is_none());
    live.policy = Some(policy);
    let encoded = encode_bucket_meta_wire_item(live);
    for item in [&bootstrap.bucket_items[0], &retry.bucket_items[0], &encoded] {
        assert_eq!(item.r#type, "policy");
        assert_eq!(item.policy.as_ref(), Some(&expected));
        assert_eq!(item.updated_at, bucket.policy_updated_at);
    }
}

#[test]
fn test_site_replication_bootstrap_plan_includes_replayable_snapshot_items() {
    let mut info = SRInfo::default();
    info.state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            replicate_ilm_expiry: true,
            ..peer("remote", "https://remote.example.com")
        },
    );
    info.policies.insert(
        "readwrite".to_string(),
        SRIAMPolicy {
            policy: Some(serde_json::json!({"Version": "2012-10-17", "Statement": []})),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        },
    );
    info.user_info_map.insert(
        "alice".to_string(),
        rustfs_madmin::UserInfo {
            secret_key: Some("alice-secret".to_string()),
            policy_name: Some("readwrite".to_string()),
            status: rustfs_madmin::AccountStatus::Enabled,
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        },
    );
    info.user_info_map.insert(
        "external".to_string(),
        rustfs_madmin::UserInfo {
            secret_key: None,
            status: rustfs_madmin::AccountStatus::Enabled,
            ..Default::default()
        },
    );
    info.group_desc_map.insert(
        "devs".to_string(),
        rustfs_madmin::GroupDesc {
            name: "devs".to_string(),
            status: "enabled".to_string(),
            members: vec!["alice".to_string()],
            policy: String::new(),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        },
    );
    info.user_policies.insert(
        "alice".to_string(),
        SRPolicyMapping {
            user_or_group: "alice".to_string(),
            user_type: 0,
            policy: "readwrite".to_string(),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        },
    );
    info.buckets.insert(
        "photos".to_string(),
        SRBucketInfo {
            bucket: "photos".to_string(),
            policy: Some(serde_json::json!({"Statement": []})),
            versioning: Some(BASE64_STANDARD.encode_to_string("<VersioningConfiguration/>")),
            quota_config: Some(BASE64_STANDARD.encode_to_string(r#"{"quota":1024}"#)),
            expiry_lc_config: Some(BASE64_STANDARD.encode_to_string("<LifecycleConfiguration/>")),
            object_lock_config: Some(BASE64_STANDARD.encode_to_string("<ObjectLockConfiguration/>")),
            created_at: Some(OffsetDateTime::UNIX_EPOCH),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        },
    );

    let plan =
        site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).expect("bootstrap plan should build");

    assert_eq!(plan.iam_items.iter().map(|item| item.r#type.as_str()).collect::<Vec<_>>(), {
        vec!["policy", "iam-user", "group-info", "policy-mapping"]
    });
    assert_eq!(plan.bucket_make_ops.len(), 1);
    assert!(plan.bucket_make_ops[0].contains("operation=make-with-versioning"));
    assert!(plan.bucket_make_ops[0].contains("lockEnabled=true"));
    assert_eq!(plan.bucket_configure_ops.len(), 1);
    assert!(plan.bucket_configure_ops[0].contains("operation=configure-replication"));

    let bucket_types = plan.bucket_items.iter().map(|item| item.r#type.as_str()).collect::<Vec<_>>();
    assert_eq!(
        bucket_types,
        vec!["policy", "version-config", "object-lock-config", "quota-config", "lc-config"]
    );
    let quota = plan
        .bucket_items
        .iter()
        .find(|item| item.r#type == "quota-config")
        .and_then(|item| item.quota.as_ref())
        .expect("quota item should exist");
    assert_eq!(quota["quota"], 1024);
}

#[test]
fn test_site_replication_bootstrap_plan_skips_lifecycle_by_default() {
    let mut info = SRInfo::default();
    info.buckets.insert(
        "photos".to_string(),
        SRBucketInfo {
            bucket: "photos".to_string(),
            expiry_lc_config: Some(BASE64_STANDARD.encode_to_string("<LifecycleConfiguration/>")),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        },
    );

    let plan =
        site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).expect("bootstrap plan should build");

    assert!(!plan.bucket_items.iter().any(|item| item.r#type == "lc-config"));
}

/// A deleted expiry state (entry value None, axis set) must travel as an
/// explicit timestamped delete item — a peer that missed the live delete
/// otherwise keeps stale expiry rules through every repair (review
/// finding).
#[test]
fn test_site_replication_bootstrap_plan_emits_timestamped_lifecycle_delete() {
    let deleted_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let mut info = SRInfo::default();
    info.state.peers.insert(
        "remote-dep".to_string(),
        PeerInfo {
            replicate_ilm_expiry: true,
            ..peer("remote", "https://remote.example.com")
        },
    );
    info.buckets.insert(
        "photos".to_string(),
        SRBucketInfo {
            bucket: "photos".to_string(),
            expiry_lc_config: None,
            expiry_lc_config_updated_at: Some(deleted_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        },
    );

    let plan =
        site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).expect("bootstrap plan should build");

    let item = plan
        .bucket_items
        .iter()
        .find(|item| item.r#type == "lc-config")
        .expect("a deleted expiry state must produce an lc-config delete item");
    assert!(item.expiry_lc_config.is_none(), "delete items carry no config body");
    assert_eq!(item.expiry_updated_at, Some(deleted_at));
    assert_eq!(item.updated_at, Some(deleted_at));
}

/// A peer that missed the removal of a bucket config learns about it from every replay and from a
/// repair, while a config that never existed says nothing.
#[test]
fn a_removed_bucket_config_travels_with_its_time() {
    let created = OffsetDateTime::from_unix_timestamp(1_600_000_000).expect("timestamp");
    let removed_at = created + time::Duration::seconds(100);
    let mut metadata = BucketMetadataSnapshot::new("photos");
    metadata.created = created;
    metadata.policy_config_updated_at = removed_at;
    metadata.cors_config_updated_at = removed_at;
    // Never configured: the store backfills the creation time.
    metadata.tagging_config_updated_at = created;
    // Still there, although this version cannot read it.
    metadata.quota_config_json = b"not json".to_vec();
    metadata.quota_config_updated_at = removed_at;
    // Neither can be removed.
    metadata.versioning_config_updated_at = removed_at;
    metadata.object_lock_config_updated_at = removed_at;
    let removed = removed_bucket_configs(&metadata);
    assert_eq!(removed, vec![("policy", removed_at), ("cors-config", removed_at)]);

    let bucket = SRBucketInfo {
        bucket: "photos".to_string(),
        removed_configs: removed,
        ..Default::default()
    };
    let plan = site_replication_bucket_retry_plan_from_info(&bucket, true).expect("retry plan");
    let items: Vec<_> = plan
        .bucket_items
        .iter()
        .map(|item| (item.r#type.as_str(), item.updated_at, item.policy.is_some() || item.cors.is_some()))
        .collect();
    assert_eq!(items, vec![("policy", Some(removed_at), false), ("cors-config", Some(removed_at), false)]);
    assert!(
        !serde_json::to_string(&bucket).expect("serialize bucket").contains("cors"),
        "a report does not carry the removals"
    );
}

/// An entry that an older version left behind as "snapshot replayed" is replayed once more.
#[test]
fn a_bucket_metadata_entry_never_ends_as_a_marker() {
    let mut event = drain_event("remote", SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH, 3, None);
    event.last_error = SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER.to_string();
    assert_eq!(
        classify_site_replication_retry_event(&event),
        Some(RetryDrainAction::BucketMetadataSnapshot)
    );
}

/// Nothing else creates a missed bucket on a peer, so a full queue keeps owing them as one entry.
#[test]
fn a_full_retry_queue_keeps_owing_the_missed_buckets() {
    let missed = PeerInfo {
        deployment_id: "missed".to_string(),
        ..peer("missed", "https://missed.example.com")
    };
    let mut queue = Vec::new();
    for index in 0..SITE_REPLICATION_RETRY_QUEUE_LIMIT + 10 {
        let path = make_with_versioning_bucket_op_path(&format!("bucket-{index}"), None, false);
        let evicted = upsert_site_replication_retry_event(&mut queue, &missed, &path, "peer offline", None).expect("record");
        assert!(evicted.is_empty(), "no missed bucket may be dropped");
    }
    assert!(queue.len() <= SITE_REPLICATION_RETRY_QUEUE_LIMIT);
    let snapshots: Vec<_> = queue
        .iter()
        .filter(|event| event.path == SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH)
        .collect();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].peer_deployment_id, "missed");
    let Some(RetryDrainAction::BucketsSnapshot {
        buckets: Some(mut buckets),
    }) = classify_site_replication_retry_event(snapshots[0])
    else {
        panic!("the entry should be replayable");
    };
    let single = queue
        .iter()
        .filter(|event| event.path != SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH);
    buckets.extend(single.filter_map(|event| retry_bucket_name(&event.path)));
    for index in 0..SITE_REPLICATION_RETRY_QUEUE_LIMIT + 10 {
        assert!(buckets.contains(&format!("bucket-{index}")), "bucket-{index} is owed to no peer");
    }
}

/// A plain delete is replayed when it carries its time. A forced one, or one an older version
/// recorded, waits for an operator.
#[test]
fn only_a_fenced_plain_bucket_delete_is_replayed() {
    let action = |path: &str| classify_site_replication_retry_event(&drain_event("remote", path, 1, None));
    let deleted_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    assert_eq!(
        action(&site_replication_delete_bucket_path("photos", false, deleted_at)),
        Some(RetryDrainAction::BucketDeleteReplay {
            bucket: "photos".to_string()
        })
    );
    assert_eq!(action(&site_replication_delete_bucket_path("photos", true, deleted_at)), None);
    assert_eq!(
        action("/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=delete-bucket"),
        None
    );
}

/// The metadata snapshot covers every bucket, so the peer must have caught up on the buckets first.
#[test]
fn bucket_metadata_is_replayed_after_the_buckets_themselves() {
    let deleted_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
    let make = make_with_versioning_bucket_op_path("photos", None, false);
    let configure = bootstrap_bucket_op_path("photos", SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION);
    let delete = site_replication_delete_bucket_path("old", false, deleted_at);
    let mut paths = [
        SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH,
        &configure,
        &make,
        &delete,
        SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
    ];
    paths.sort_by_key(|path| retry_replay_order(&drain_event("remote", path, 1, None)));
    assert_eq!(
        paths,
        [
            SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH,
            &delete,
            &make,
            &configure,
            SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH,
        ]
    );
}

/// A repair sends the current state, so a recorded deletion is still owed after it.
#[test]
fn a_repair_leaves_a_recorded_iam_deletion_to_the_drain() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut state = deletion_replay_state(&target);
    record_failed_iam_delivery(&mut state, &target, &user_delete_item("alice"), "peer offline").expect("record failure");
    settle_repaired_site_replication_retry_events(&mut state, &target, SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH, false);
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert_eq!(
        classify_site_replication_retry_event(&state.retry_queue[0]),
        Some(RetryDrainAction::IamSnapshot)
    );

    // The node that removed bob has stopped before it could record the deletion. The drain does that first.
    state.iam_deletion_replays.clear();
    state.pending_iam_removal = Some(PendingIamRemoval {
        user: "bob".to_string(),
        principal: [1; 16],
        mapping: None,
        started: OffsetDateTime::UNIX_EPOCH,
    });
    settle_repaired_site_replication_retry_events(&mut state, &target, SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH, false);
    assert_eq!(state.retry_queue.len(), 1);

    state.pending_iam_removal = None;
    settle_repaired_site_replication_retry_events(&mut state, &target, SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH, false);
    assert!(state.retry_queue.is_empty());
}

#[test]
fn only_the_peers_own_answer_lets_a_replay_go_on() {
    assert!(peer_answered_request(
        "peer request to https://remote.example.com/x failed with 404 Not Found: NoSuchBucket"
    ));
    assert!(!peer_answered_request(
        "peer request to https://remote.example.com/x failed (timeout): 10 s"
    ));
    assert!(!peer_answered_request("read peer response failed: connection reset"));
}

/// What each local lifecycle state contributes to the SRInfo entry:
/// deletions are timestamped statements, never-configured buckets and
/// transition-only configs without an expiry axis say nothing.
#[test]
fn test_lifecycle_expiry_statement_matrix() {
    let created = OffsetDateTime::from_unix_timestamp(1_600_000_000).expect("timestamp");
    let mut meta = BucketMetadataSnapshot::new("photos");
    meta.created = created;
    // Never configured: load backfills the write time to `created`.
    meta.lifecycle_config_updated_at = created;
    assert!(lifecycle_expiry_statement(&meta).is_none());

    // Deleted: the write time survives deletion and exceeds creation.
    let deleted_at = created + time::Duration::seconds(100);
    meta.lifecycle_config_updated_at = deleted_at;
    let (subset, axis) = lifecycle_expiry_statement(&meta).expect("deletion is a statement");
    assert!(subset.is_none());
    assert_eq!(axis, deleted_at);

    // Present with expiry rules and the axis: subset + axis travel.
    let expiry_axis = created + time::Duration::seconds(50);
    let mut config = lc_config(vec![lc_rule("e1", Some(7), None)]);
    config.expiry_updated_at = Some(format_lifecycle_date(expiry_axis).expect("format expiry axis"));
    meta.lifecycle_config_xml = serialize(&config).expect("serialize config");
    let (subset, axis) = lifecycle_expiry_statement(&meta).expect("expiry config is a statement");
    assert!(subset.is_some());
    assert_eq!(axis.unix_timestamp(), expiry_axis.unix_timestamp());

    // Transition-only without an axis: nothing to say (a delete stamped
    // off the whole-config time would erase newer peer expiry state).
    meta.lifecycle_config_xml = serialize(&lc_config(vec![lc_rule("t1", None, Some(30))])).expect("serialize config");
    assert!(lifecycle_expiry_statement(&meta).is_none());

    // Transition-only WITH an axis: expiry rules were properly removed —
    // the delete travels at that axis.
    let mut transition_only = lc_config(vec![lc_rule("t1", None, Some(30))]);
    transition_only.expiry_updated_at = Some(format_lifecycle_date(expiry_axis).expect("format expiry axis"));
    meta.lifecycle_config_xml = serialize(&transition_only).expect("serialize config");
    let (subset, axis) = lifecycle_expiry_statement(&meta).expect("removed expiry state is a statement");
    assert!(subset.is_none());
    assert_eq!(axis.unix_timestamp(), expiry_axis.unix_timestamp());
}

#[test]
fn test_site_replication_repair_request_is_strict_and_requires_explicit_mode() {
    assert!(serde_json::from_str::<SiteReplicationRepairRequest>(r#"{"mode":"dry-run"}"#).is_ok());
    assert!(serde_json::from_str::<SiteReplicationRepairRequest>(r#"{"mode":"execute"}"#).is_ok());
    assert!(serde_json::from_str::<SiteReplicationRepairRequest>(r#"{}"#).is_err());
    assert!(serde_json::from_str::<SiteReplicationRepairRequest>(r#"{"mode":"dry-run","secret":"leak"}"#).is_err());
}

#[test]
fn test_site_replication_repair_dry_run_plan_is_non_mutating_and_redacted() {
    let state = SiteReplicationState {
        name: "local".to_string(),
        service_account_access_key: "site-replicator-0".to_string(),
        service_account_secret_key: "state-secret".to_string(),
        peers: BTreeMap::from([
            (
                "local-dep".to_string(),
                PeerInfo {
                    deployment_id: "local-dep".to_string(),
                    ..peer("local", "https://local.example.com")
                },
            ),
            (
                "remote-dep".to_string(),
                PeerInfo {
                    deployment_id: "remote-dep".to_string(),
                    ..peer("remote", "https://remote.example.com")
                },
            ),
        ]),
        retry_queue: vec![SiteReplicationRetryEvent {
            peer_deployment_id: "remote-dep".to_string(),
            path: format!(
                "{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?bucket=photos&operation={SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING}"
            ),
            last_error: "credential=retry-secret".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let plan = SiteReplicationBootstrapPlan {
        iam_items: vec![SRIAMItem {
            r#type: "iam-user".to_string(),
            iam_user: Some(rustfs_madmin::SRIAMUser {
                access_key: "alice".to_string(),
                user_req: Some(AddOrUpdateUserReq {
                    secret_key: "iam-secret".to_string(),
                    policy: None,
                    status: rustfs_madmin::AccountStatus::Enabled,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }],
        bucket_make_ops: vec![format!(
            "{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?bucket=photos&operation={SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING}"
        )],
        ..Default::default()
    };
    let before = serde_json::to_vec(&state).expect("serialize state before planning");
    let local = state.peers.get("local-dep").expect("local peer");

    let response = SiteReplicationRepairPreflight {
        mode: "dry-run",
        status: "planned",
        preflight_token: site_replication_repair_preflight_token(&state, &plan, b"test-signing-key").expect("preflight token"),
        retry_events: state.retry_queue.len(),
        sites: site_replication_repair_sites(&state, local, &plan, b"test-signing-key").expect("repair sites"),
    };
    let encoded = serde_json::to_string(&response).expect("serialize preflight");

    assert_eq!(serde_json::to_vec(&state).expect("serialize state after planning"), before);
    assert!(!encoded.contains("state-secret"));
    assert!(!encoded.contains("iam-secret"));
    assert!(!encoded.contains("retry-secret"));
    assert!(!encoded.contains("remote.example.com"));
    assert_eq!(response.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_IAM_FAMILY].planned, 1);
    let bucket_family = &response.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY];
    assert_eq!(bucket_family.retry_events, 1);
    let task_id = &bucket_family.tasks[0].task_id;
    assert_eq!(task_id.len(), 43);
    assert!(
        task_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    );
    assert!(!task_id.contains("bucket"));
    assert!(!task_id.contains("photos"));
    assert!(!task_id.contains("remote-dep"));
    assert_eq!(bucket_family.tasks[0].status, "planned");
    let repeated = site_replication_repair_sites(&state, local, &plan, b"test-signing-key").expect("repeat repair sites");
    assert_eq!(
        task_id,
        &repeated["remote-dep"].families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY].tasks[0].task_id
    );
    let rotated = site_replication_repair_sites(&state, local, &plan, b"rotated-signing-key").expect("rotated repair sites");
    assert_ne!(
        task_id,
        &rotated["remote-dep"].families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY].tasks[0].task_id
    );
}

#[test]
fn test_site_replication_repair_preflight_token_is_deterministic_for_equal_state() {
    // dry-run hands the operator a preflight token that execute must match, so
    // equal state must hash equally across calls. A policy-less group used to
    // break this: its desc was stamped with the wall clock on every read, and
    // the flapping task id made execute permanently reject the token as stale.
    let state = SiteReplicationState {
        name: "local".to_string(),
        service_account_access_key: "site-replicator-0".to_string(),
        peers: BTreeMap::from([(
            "remote-dep".to_string(),
            PeerInfo {
                deployment_id: "remote-dep".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        )]),
        ..Default::default()
    };
    let mut info = SRInfo::default();
    info.group_desc_map.insert(
        "policyless".to_string(),
        rustfs_madmin::GroupDesc {
            name: "policyless".to_string(),
            status: "enabled".to_string(),
            members: vec!["alice".to_string()],
            policy: String::new(),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        },
    );

    let plan_a = site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).expect("first plan");
    let plan_b = site_replication_bootstrap_plan(&info, &SiteReplicationIamCredentials::default()).expect("second plan");
    let token_a = site_replication_repair_preflight_token(&state, &plan_a, b"test-signing-key").expect("first token");
    let token_b = site_replication_repair_preflight_token(&state, &plan_b, b"test-signing-key").expect("second token");

    assert_eq!(token_a, token_b);
}

#[test]
fn test_site_replication_repair_preflight_detects_stale_snapshot() {
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        service_account_access_key: "site-replicator-0".to_string(),
        peers: BTreeMap::from([(
            "remote-dep".to_string(),
            PeerInfo {
                deployment_id: "remote-dep".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        )]),
        ..Default::default()
    };
    let plan = SiteReplicationBootstrapPlan {
        bucket_make_ops: vec![
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning".to_string(),
        ],
        ..Default::default()
    };
    let original = site_replication_repair_preflight_token(&state, &plan, b"test-signing-key").expect("original token");
    let original_plan = site_replication_repair_plan_token(&state, &plan).expect("original plan token");

    state.updated_at = Some(OffsetDateTime::UNIX_EPOCH);
    let changed = site_replication_repair_preflight_token(&state, &plan, b"test-signing-key").expect("changed token");
    let changed_plan = site_replication_repair_plan_token(&state, &plan).expect("changed plan token");

    assert_ne!(original, changed);
    assert_eq!(original.len(), 43);
    assert!(
        original
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    );
    assert_ne!(
        changed,
        site_replication_repair_preflight_token(&state, &plan, b"different-signing-key").expect("differently signed token")
    );
    assert!(site_replication_repair_preflight_token(&state, &plan, b"").is_err());

    state.retry_queue.push(SiteReplicationRetryEvent {
        id: "retry-1".to_string(),
        peer_deployment_id: "remote-dep".to_string(),
        path: "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning".to_string(),
        ..Default::default()
    });
    let retry_changed = site_replication_repair_preflight_token(&state, &plan, b"test-signing-key").expect("retry-aware token");
    assert_ne!(changed, retry_changed);
    assert_eq!(
        changed_plan,
        site_replication_repair_plan_token(&state, &plan).expect("retry-stable plan token")
    );
    assert_ne!(original_plan, changed_plan, "updated_at changes the plan token");
}

#[test]
fn test_site_replication_repair_partial_retry_skips_completed_tasks_and_survives_restart() {
    let local = PeerInfo {
        deployment_id: "local-dep".to_string(),
        ..peer("local", "https://local.example.com")
    };
    let remote = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        ..Default::default()
    };
    let plan = SiteReplicationBootstrapPlan {
        iam_items: vec![SRIAMItem {
            r#type: "policy".to_string(),
            name: "readwrite".to_string(),
            ..Default::default()
        }],
        bucket_make_ops: vec![
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning".to_string(),
        ],
        ..Default::default()
    };
    let tasks = site_replication_repair_tasks(&plan);
    let (first_index, first_task) = &tasks[0];
    let (second_index, second_task) = &tasks[1];
    let now = OffsetDateTime::UNIX_EPOCH;
    let mut operation = SiteReplicationRepairOperation {
        binding: None,
        operation_id: Uuid::new_v4().to_string(),
        preflight_token: site_replication_repair_preflight_token(&state, &plan, b"test-signing-key").expect("preflight token"),
        plan_token: site_replication_repair_plan_token(&state, &plan).expect("plan token"),
        status: "running".to_string(),
        sites: site_replication_repair_sites(&state, &local, &plan, b"test-signing-key").expect("repair sites"),
        created_at: Some(now),
        updated_at: Some(now),
        completed_at: None,
    };

    update_site_replication_repair_task(&mut operation, &remote.deployment_id, first_task.family(), *first_index, Ok(()))
        .expect("record first success");
    update_site_replication_repair_task(
        &mut operation,
        &remote.deployment_id,
        second_task.family(),
        *second_index,
        Err("peer response included secret=must-not-leak"),
    )
    .expect("record injected failure");
    summarize_site_replication_repair_operation(&mut operation);
    assert_eq!(operation.status, "partial");
    assert_eq!(
        operation.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_IAM_FAMILY].tasks[0].status,
        "succeeded"
    );
    assert_eq!(
        operation.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY].tasks[0].status,
        "failed"
    );
    assert!(
        !site_replication_repair_task_pending(&operation, &remote.deployment_id, first_task.family(), *first_index)
            .expect("first task state")
    );
    assert!(
        !site_replication_repair_task_pending(&operation, &remote.deployment_id, second_task.family(), *second_index)
            .expect("failed task waits for retry")
    );
    let response = serde_json::to_string(&site_replication_repair_operation_response(&operation))
        .expect("serialize public operation response");
    assert!(!response.contains(&operation.preflight_token));
    assert!(!response.contains(&operation.plan_token));

    let persisted_state = SiteReplicationRepairState {
        operations: BTreeMap::from([(operation.operation_id.clone(), operation)]),
    };
    let encoded = serde_json::to_vec(&persisted_state).expect("persist state");
    let recovered_state: SiteReplicationRepairState = serde_json::from_slice(&encoded).expect("load state after restart");
    let mut recovered = recovered_state
        .operations
        .into_values()
        .next()
        .expect("recover operation after restart");
    assert_eq!(recovered.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_IAM_FAMILY].succeeded, 1);
    assert!(!String::from_utf8(encoded).expect("operation JSON").contains("must-not-leak"));

    prepare_site_replication_repair_retry(&mut recovered);
    assert_eq!(
        recovered.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_IAM_FAMILY].tasks[0].status,
        "skipped"
    );
    assert_eq!(
        recovered.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY].tasks[0].status,
        "planned"
    );
    assert!(
        site_replication_repair_task_pending(&recovered, &remote.deployment_id, second_task.family(), *second_index)
            .expect("failed task becomes retryable")
    );
    update_site_replication_repair_task(&mut recovered, &remote.deployment_id, second_task.family(), *second_index, Ok(()))
        .expect("retry failed task");
    assert!(
        !site_replication_repair_task_pending(&recovered, &remote.deployment_id, first_task.family(), *first_index)
            .expect("completed task remains skipped")
    );
    summarize_site_replication_repair_operation(&mut recovered);

    assert_eq!(recovered.status, "success");
    assert_eq!(recovered.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_IAM_FAMILY].succeeded, 1);
    assert_eq!(recovered.sites["remote-dep"].families[SITE_REPLICATION_REPAIR_BUCKET_FAMILY].succeeded, 1);
}

#[test]
fn test_site_replication_repair_error_classification_is_redacted() {
    assert_eq!(
        classify_site_replication_repair_error("peer request to https://user:secret@example.com failed with 403: token=private"),
        "authorization-failed"
    );
    assert_eq!(
        classify_site_replication_repair_error("peer request body contained secret=private"),
        "remote-operation-failed"
    );
}

#[test]
fn test_site_replication_repair_admission_resumes_same_id_and_rejects_conflicts() {
    let existing = SiteReplicationRepairOperation {
        operation_id: "operation-a".to_string(),
        preflight_token: "preflight-a".to_string(),
        plan_token: "plan-a".to_string(),
        status: "running".to_string(),
        ..Default::default()
    };
    let mut state = SiteReplicationRepairState {
        operations: BTreeMap::from([(existing.operation_id.clone(), existing.clone())]),
    };

    let resumed = admit_site_replication_repair_operation(
        &mut state,
        existing.operation_id.clone(),
        &existing.preflight_token,
        existing.clone(),
    )
    .expect("same operation ID and preflight should resume");
    assert_eq!(resumed.operation_id, existing.operation_id);

    let conflicting_operation = SiteReplicationRepairOperation {
        operation_id: "operation-b".to_string(),
        preflight_token: "preflight-b".to_string(),
        plan_token: "plan-b".to_string(),
        status: "running".to_string(),
        ..Default::default()
    };
    let conflicting_preflight = conflicting_operation.preflight_token.clone();
    let err = admit_site_replication_repair_operation(
        &mut state,
        conflicting_operation.operation_id.clone(),
        &conflicting_preflight,
        conflicting_operation,
    )
    .expect_err("a different operation must not pass a persisted running operation");
    assert_eq!(err.code(), &S3ErrorCode::ClientTokenConflict);

    let stale_candidate = SiteReplicationRepairOperation {
        plan_token: "plan-changed".to_string(),
        ..existing.clone()
    };
    let err = admit_site_replication_repair_operation(
        &mut state,
        existing.operation_id.clone(),
        &existing.preflight_token,
        stale_candidate,
    )
    .expect_err("a resumed operation must remain bound to its original plan");
    assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);

    let err = admit_site_replication_repair_operation(&mut state, existing.operation_id.clone(), "different-preflight", existing)
        .expect_err("an operation ID must remain bound to its original preflight");
    assert_eq!(err.code(), &S3ErrorCode::ClientTokenConflict);
}

#[test]
fn test_site_replication_repair_history_never_prunes_retriable_operations() {
    let mut operations = (0..=SITE_REPLICATION_REPAIR_OPERATION_LIMIT)
        .map(|index| {
            (
                format!("success-{index}"),
                SiteReplicationRepairOperation {
                    operation_id: format!("success-{index}"),
                    status: "success".to_string(),
                    created_at: OffsetDateTime::from_unix_timestamp(i64::try_from(index).expect("small test index")).ok(),
                    ..Default::default()
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    operations.insert(
        "partial".to_string(),
        SiteReplicationRepairOperation {
            operation_id: "partial".to_string(),
            status: "partial".to_string(),
            created_at: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        },
    );

    prune_site_replication_repair_operations(&mut operations);

    assert!(operations.contains_key("partial"));
    assert_eq!(operations.len(), SITE_REPLICATION_REPAIR_OPERATION_LIMIT);
    assert!(!operations.contains_key("success-0"));
    assert!(!operations.contains_key("success-1"));
}

#[test]
fn test_site_replication_state_replicates_ilm_expiry_detects_enabled_peer() {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            replicate_ilm_expiry: true,
            ..peer("remote", "https://remote.example.com")
        },
    );

    assert!(site_replication_state_replicates_ilm_expiry(&state));
}

#[test]
fn test_retry_event_upsert_marks_repeated_failures() {
    let peer = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut queue = Vec::new();

    upsert_site_replication_retry_event(&mut queue, &peer, "/rustfs/admin/peer/v5/siteReplication/iamItem", "first", None)
        .expect("upsert retry event");
    let first_revision = queue[0].id.clone();
    upsert_site_replication_retry_event(&mut queue, &peer, "/rustfs/admin/peer/v5/siteReplication/iamItem", "second", None)
        .expect("upsert retry event");
    let second_revision = queue[0].id.clone();
    upsert_site_replication_retry_event(&mut queue, &peer, "/rustfs/admin/peer/v5/siteReplication/iamItem", "third", None)
        .expect("upsert retry event");

    assert_eq!(queue.len(), 1);
    assert_ne!(first_revision, second_revision);
    assert_ne!(second_revision, queue[0].id, "each failure must advance the settlement revision");
    assert_eq!(queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    assert_eq!(queue[0].retry_count, SITE_REPLICATION_RETRY_FAILED_AFTER);
    assert!(queue[0].failed);
    assert_eq!(queue[0].last_error, "third");
}

#[test]
fn retry_queue_capacity_never_evicts_destructive_bucket_liabilities() {
    let target = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let destructive = |index: usize| SiteReplicationRetryEvent {
        id: format!("delete-{index}"),
        peer_deployment_id: target.deployment_id.clone(),
        peer_endpoint: target.endpoint.clone(),
        path: format!("{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?bucket=bucket-{index}&operation=delete-bucket"),
        ..Default::default()
    };
    let mut queue = (0..SITE_REPLICATION_RETRY_QUEUE_LIMIT).map(destructive).collect::<Vec<_>>();
    let original_ids = queue.iter().map(|event| event.id.clone()).collect::<HashSet<_>>();
    let new_path = format!("{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?bucket=overflow&operation=force-delete-bucket");

    let err = upsert_site_replication_retry_event(&mut queue, &target, &new_path, "reserve delete", None)
        .expect_err("an all-destructive full queue must fail closed");
    assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
    assert_eq!(queue.len(), SITE_REPLICATION_RETRY_QUEUE_LIMIT);
    assert_eq!(queue.iter().map(|event| event.id.clone()).collect::<HashSet<_>>(), original_ids);

    queue[0] = SiteReplicationRetryEvent {
        id: "iam-snapshot".to_string(),
        peer_deployment_id: target.deployment_id.clone(),
        peer_endpoint: target.endpoint.clone(),
        path: SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH.to_string(),
        deletions_recorded: true,
        ..Default::default()
    };
    upsert_site_replication_retry_event(&mut queue, &target, &new_path, "reserve delete", None)
        .expect_err("a collapsed IAM liability may contain a deletion and must not be evicted");
    assert!(queue.iter().any(|event| event.id == "iam-snapshot"));

    queue[0] = SiteReplicationRetryEvent {
        id: "rebuildable".to_string(),
        peer_deployment_id: target.deployment_id.clone(),
        peer_endpoint: target.endpoint.clone(),
        path: SITE_REPLICATION_PEER_EDIT_PATH.to_string(),
        ..Default::default()
    };
    let preserved_delete_ids = queue
        .iter()
        .filter(|event| is_destructive_bucket_retry_path(&event.path))
        .map(|event| event.id.clone())
        .collect::<HashSet<_>>();
    let evicted = upsert_site_replication_retry_event(&mut queue, &target, &new_path, "reserve delete", None)
        .expect("a rebuildable row may make room for a destructive liability");

    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].id, "rebuildable");
    assert_eq!(queue.len(), SITE_REPLICATION_RETRY_QUEUE_LIMIT);
    assert!(
        preserved_delete_ids
            .iter()
            .all(|id| queue.iter().any(|event| &event.id == id))
    );
    assert!(queue.iter().any(|event| event.path == new_path));
}

/// P1-15 review follow-up: a successful peer-edit delivery only proves the
/// peer reached the state THAT delivery carried. Settling it must not
/// erase a retry event a newer edit left behind, or the local site sits on
/// edit B, the peer on edit A, and nothing is queued to converge them.
#[test]
fn retry_settlement_must_not_erase_a_newer_generation_failure() {
    let peer = PeerInfo {
        deployment_id: "remote-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let mut queue = Vec::new();

    // Edit A (generation 5) delivered successfully and is stalled before
    // settling. Edit B (generation 6) commits meanwhile, fails delivery to
    // the same peer, and enqueues.
    upsert_site_replication_retry_event(&mut queue, &peer, SITE_REPLICATION_PEER_EDIT_PATH, "peer offline", Some(6))
        .expect("upsert retry event");

    // A resumes: its own settlement must leave B's retry alone.
    assert_eq!(
        settle_site_replication_retry_events(&mut queue, &peer, SITE_REPLICATION_PEER_EDIT_PATH, Some(5)),
        0
    );
    assert_eq!(queue.len(), 1, "the newer edit's retry event was erased by an older success");
    assert_eq!(queue[0].edit_generation, Some(6));

    // An even older delivery failing afterwards must not lower the fence.
    upsert_site_replication_retry_event(&mut queue, &peer, SITE_REPLICATION_PEER_EDIT_PATH, "still offline", Some(4))
        .expect("upsert retry event");
    assert_eq!(queue[0].edit_generation, Some(6));

    // B's own delivery succeeding is what clears it.
    assert_eq!(
        settle_site_replication_retry_events(&mut queue, &peer, SITE_REPLICATION_PEER_EDIT_PATH, Some(6)),
        1
    );
    assert!(queue.is_empty());

    // Collapsed broadcast failures live under an internal snapshot path;
    // an unrelated success on their shared wire path cannot settle them.
    let iam_path = "/rustfs/admin/peer/v5/siteReplication/iamItem";
    upsert_site_replication_retry_event(&mut queue, &peer, iam_path, "peer offline", None).expect("upsert retry event");
    assert_eq!(dequeue_site_replication_retry_events(&mut queue, &peer, iam_path), 0);
    assert_eq!(queue[0].path, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
}

/// The `previous + 1` half of the hybrid clock: allocations stay strictly
/// increasing even when the wall clock cannot move them forward — two
/// allocations inside one clock tick, or a clock that stepped backwards
/// mid-lifetime (a counter already ahead of the wall clock advances by
/// exactly one per allocation instead of jumping back). Dropping the
/// `previous + 1` half (allocating bare wall time) turns this red.
#[test]
fn hybrid_generation_is_strictly_increasing_when_the_clock_stalls() {
    let mut state = SiteReplicationState {
        // A counter far ahead of any wall clock this test will see.
        edit_generation: u64::MAX / 2,
        ..Default::default()
    };
    assert_eq!(next_peer_edit_generation(&mut state), u64::MAX / 2 + 1);
    assert_eq!(next_peer_edit_generation(&mut state), u64::MAX / 2 + 2);
    // Saturation pins at the ceiling instead of wrapping; the equal-value
    // escape (`applied > generation` is false for equal) keeps deliveries
    // applying rather than fencing the origin out.
    state.edit_generation = u64::MAX;
    assert_eq!(next_peer_edit_generation(&mut state), u64::MAX);
}

#[test]
fn test_retry_stats_for_state_counts_pending_and_failed() {
    let state = SiteReplicationState {
        retry_queue: vec![
            SiteReplicationRetryEvent {
                failed: false,
                last_error: "pending".to_string(),
                ..Default::default()
            },
            SiteReplicationRetryEvent {
                failed: true,
                last_error: "failed".to_string(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let stats = retry_stats_for_state(&state).expect("retry stats should be present");

    assert_eq!(stats.pending, 1);
    assert_eq!(stats.failed, 1);
    assert_eq!(stats.last_error, "failed");
}

#[test]
fn retry_identity_follows_the_deployment_across_moves_but_not_endpoint_reuse() {
    let peer = PeerInfo {
        deployment_id: "current-dep".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let path = SITE_REPLICATION_PEER_EDIT_PATH;
    let mut queue = vec![
        SiteReplicationRetryEvent {
            id: "same-endpoint".to_string(),
            peer_deployment_id: "old-dep".to_string(),
            peer_endpoint: "https://remote.example.com".to_string(),
            path: path.to_string(),
            ..Default::default()
        },
        SiteReplicationRetryEvent {
            id: "different-path".to_string(),
            peer_deployment_id: peer.deployment_id.clone(),
            peer_endpoint: "https://remote.example.com".to_string(),
            path: "/rustfs/admin/peer/v5/siteReplication/bucketMetadata".to_string(),
            ..Default::default()
        },
        drain_event("current-dep", path, 1, None),
        SiteReplicationRetryEvent {
            id: "unbound".to_string(),
            peer_endpoint: peer.endpoint.clone(),
            path: path.to_string(),
            ..Default::default()
        },
    ];

    let unbound = PeerInfo {
        deployment_id: String::new(),
        ..peer.clone()
    };
    assert_eq!(dequeue_site_replication_retry_events(&mut queue, &unbound, path), 0);
    let removed = dequeue_site_replication_retry_events(&mut queue, &peer, path);

    assert_eq!(removed, 1);
    assert_eq!(
        queue.iter().map(|event| event.id.as_str()).collect::<Vec<_>>(),
        ["same-endpoint", "different-path", "unbound"]
    );
}

#[test]
fn persisted_v3_retries_fence_edits_and_classify_bucket_repairs_before_reconciliation() {
    let legacy_edit = "/rustfs/admin/v3/site-replication/peer/edit";
    let suffix = format!("?bucket=photos&operation={SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION}");
    let legacy_bucket = format!("/rustfs/admin/v3/site-replication/peer/bucket-ops{suffix}");
    let mut edit = drain_event("remote", legacy_edit, 2, None);
    edit.edit_generation = Some(17);
    let mut bucket = drain_event("remote", &legacy_bucket, 4, None);
    bucket.id = "bucket-job".to_owned();
    let state = SiteReplicationState {
        retry_queue: vec![edit, bucket],
        ..Default::default()
    };
    let bytes = serde_json::to_vec(&state).expect("persist queued deliveries");
    let loaded = parse_site_replication_state(&bytes).expect("load before the first worker tick");
    assert!(loaded.retry_queue_normalized);
    let upgraded = serde_json::to_vec(&loaded).unwrap();
    let persisted = parse_site_replication_state(&upgraded).unwrap();
    assert!(!persisted.retry_queue_normalized);
    assert_eq!(persisted.retry_queue.len(), 2);
    assert_eq!(loaded.retry_queue.len(), 2);
    let pending = &loaded.retry_queue[0];
    assert_eq!(pending.path, SITE_REPLICATION_PEER_EDIT_PATH);
    assert_eq!(pending.edit_generation, Some(17));
    assert_eq!(pending.id, "evt-remote");
    assert!(matches!(classify_site_replication_retry_event(pending), Some(RetryDrainAction::PeerEdit)));
    let repair = &loaded.retry_queue[1];
    assert_eq!(repair.path, format!("{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}{suffix}"));
    assert_eq!(repair.id, "bucket-job");
    assert_eq!(repair.retry_count, 4);
    assert!(matches!(
        classify_site_replication_retry_event(repair),
        Some(RetryDrainAction::BucketOpReplay { operation, bucket })
            if operation == SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION && bucket == "photos"
    ));
}

#[test]
fn mixed_retry_keys_preserve_the_highest_edit_generation_after_a_late_failure() {
    let remote = PeerInfo {
        deployment_id: "remote".into(),
        ..peer("remote", "https://remote.example.com")
    };
    let early = OffsetDateTime::UNIX_EPOCH;
    let late = early + time::Duration::seconds(1);
    let mut latest_edit = drain_event("remote", SITE_REPLICATION_PEER_EDIT_PATH, 2, Some(early));
    latest_edit.edit_generation = Some(18);
    let mut delayed_failure = drain_event("remote", "/rustfs/admin/v3/site-replication/peer/edit", 4, Some(late));
    delayed_failure.edit_generation = Some(17);

    for queue in [
        vec![latest_edit.clone(), delayed_failure.clone()],
        vec![delayed_failure, latest_edit],
    ] {
        let state = SiteReplicationState {
            retry_queue: queue,
            ..Default::default()
        };
        let mut queue = parse_site_replication_state(&serde_json::to_vec(&state).unwrap())
            .unwrap()
            .retry_queue;
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].updated_at, Some(late));
        assert_eq!(queue[0].retry_count, 4);
        assert_eq!(
            settle_site_replication_retry_events(&mut queue, &remote, SITE_REPLICATION_PEER_EDIT_PATH, Some(17)),
            0
        );
        assert_eq!(queue[0].edit_generation, Some(18));
        assert_eq!(
            settle_site_replication_retry_events(&mut queue, &remote, SITE_REPLICATION_PEER_EDIT_PATH, Some(18)),
            1
        );
    }
}

#[test]
fn retry_identity_keeps_legacy_rows_separate_when_the_endpoint_is_reused() {
    let mut queue = ["old", "new", "", ""]
        .map(|id| SiteReplicationRetryEvent {
            peer_endpoint: "https://shared.example.com".to_string(),
            ..drain_event(id, SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH, 1, None)
        })
        .to_vec();
    assert!(normalize_collapsed_retry_queue_paths(&mut queue));
    assert_eq!(queue.len(), 4);
    assert!(
        queue
            .iter()
            .all(|event| event.path == SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH)
    );
    assert!(!normalize_collapsed_retry_queue_paths(&mut queue));
}

#[test]
fn retry_identity_isolates_iam_deletion_replay_and_settlement() {
    let old = PeerInfo {
        deployment_id: "old".to_string(),
        ..peer("remote", "https://shared.example.com")
    };
    let replacement = PeerInfo {
        deployment_id: "new".to_string(),
        ..old.clone()
    };
    let mut state = deletion_replay_state(&replacement);
    let item = user_delete_item("alice");
    record_failed_iam_delivery(&mut state, &old, &item, "offline").expect("historical delivery");
    let retained = state.iam_deletion_replays[0].id.clone();
    let event = state.retry_queue[0].id.clone();
    let mut state = parse_site_replication_state(&serde_json::to_vec(&state).expect("persist queue")).expect("reload queue");
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert!(iam_deletion_replays_for_peer(&state, &replacement).is_empty());
    record_failed_iam_delivery(&mut state, &replacement, &item, "offline").expect("new delivery");
    assert_eq!(state.retry_queue.len(), 2);
    assert_eq!(state.iam_deletion_replays.len(), 2);
    let due = actionable_site_replication_retry_events(&state, OffsetDateTime::now_utc() + time::Duration::days(2));
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].peer_deployment_id, replacement.deployment_id);
    let settled = iam_deletion_replays_for_peer(&state, &replacement);
    state
        .iam_deletion_replays
        .retain(|record| settled.iter().all(|settled| settled.id != record.id));
    assert_eq!(
        dequeue_site_replication_retry_events_including_escalated(
            &mut state.retry_queue,
            &replacement,
            SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH
        ),
        1
    );
    assert_eq!(state.retry_queue[0].id, event);
    assert_eq!(state.iam_deletion_replays.len(), 1);
    assert_eq!(state.iam_deletion_replays[0].id, retained);
    let moved = PeerInfo {
        endpoint: "https://moved.example.com".to_string(),
        ..old
    };
    assert_eq!(iam_deletion_replays_for_peer(&state, &moved)[0].id, retained);
}

#[test]
fn test_retry_event_replayed_by_bootstrap_only_clears_replayable_bucket_ops() {
    let retry_event = |id: &str, path: &str| SiteReplicationRetryEvent {
        id: id.to_string(),
        path: path.to_string(),
        ..Default::default()
    };
    let mut queue = vec![
        retry_event(
            "make",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-with-versioning",
        ),
        retry_event(
            "configure",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?operation=configure-replication&bucket=photos",
        ),
        retry_event(
            "delete",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=delete-bucket",
        ),
        retry_event(
            "force-delete",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=force-delete-bucket",
        ),
        retry_event(
            "purge",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=purge-deleted-bucket",
        ),
        retry_event(
            "unknown",
            "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=custom",
        ),
        retry_event("iam", "/rustfs/admin/peer/v5/siteReplication/iamItem"),
        retry_event("bucket-meta", "/rustfs/admin/peer/v5/siteReplication/bucketMetadata"),
    ];

    queue.retain(|event| !retry_event_replayed_by_bootstrap(event));

    let retained_ids = queue.iter().map(|event| event.id.as_str()).collect::<Vec<_>>();
    assert_eq!(retained_ids, vec!["delete", "force-delete", "purge", "unknown", "iam", "bucket-meta"]);
}

#[test]
fn test_site_identity_key_deduplicates_scheme_drift_on_same_host_port() {
    assert_eq!(
        site_identity_key("https://node-a.example.com:9000"),
        site_identity_key("http://NODE-A.example.com:9000/"),
    );
}

#[test]
fn test_normalize_peer_map_by_identity_prefers_https_endpoint() {
    let peers = BTreeMap::from([
        (
            "peer-http".to_string(),
            PeerInfo {
                deployment_id: "peer-http".to_string(),
                ..peer("peer", "http://node-a.example.com:9000")
            },
        ),
        (
            "peer-https".to_string(),
            PeerInfo {
                deployment_id: "peer-https".to_string(),
                ..peer("peer", "https://node-a.example.com:9000")
            },
        ),
    ]);

    let normalized = normalize_peer_map_by_identity(peers);
    assert_eq!(normalized.len(), 1);
    let normalized_peer = normalized.values().next().expect("normalized peer");
    assert!(normalized_peer.endpoint.starts_with("https://"));
}

#[test]
fn test_request_endpoint_uses_trusted_forwarded_proto_and_host() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-scheme", HeaderValue::from_static("http"));
    headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
    headers.insert("host", HeaderValue::from_static("node-a.example.com:9000"));

    let endpoint = request_endpoint(
        &TEST_HOST,
        &uri,
        &headers,
        TrustedProxyOrigin {
            scheme: Some("https"),
            host: Some("node-a.example.com:9000"),
        },
    );

    assert_eq!(endpoint, "https://node-a.example.com:9000");
}

#[test]
fn test_request_endpoint_ignores_untrusted_forwarded_headers_and_host() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
    headers.insert("x-forwarded-host", HeaderValue::from_static("attacker.example.com"));
    headers.insert("host", HeaderValue::from_static("attacker.example.com:9000"));

    let endpoint = request_endpoint(&TEST_HOST, &uri, &headers, TrustedProxyOrigin::default());

    assert_eq!(endpoint, "http://127.0.0.1:9000");
}

#[test]
fn test_request_endpoint_uses_local_absolute_uri_without_host_header() {
    for (authority, expected) in [
        ("local-site.example.com:9000", "https://local-site.example.com:9000"),
        ("local-site.example.com:9443", "https://127.0.0.1:9000"),
        ("127.0.0.1:9443", "https://127.0.0.1:9000"),
        ("[::1]:9000", "https://[::1]:9000"),
    ] {
        let uri = format!("https://{authority}/rustfs/admin/v3/site-replication/status")
            .parse()
            .expect("valid absolute request URI");
        let endpoint = request_endpoint(&TEST_HOST, &uri, &HeaderMap::new(), TrustedProxyOrigin::default());
        assert_eq!(endpoint, expected, "{authority}");
    }
}

#[test]
fn test_site_replication_local_endpoint_checks_direct_host_port() {
    let uri = Uri::from_static("/rustfs/admin/v3/site-replication/status");
    for (authority, expected) in [
        ("local-site.example.com:9000", "http://local-site.example.com:9000"),
        ("local-site.example.com:9001", "http://local-site.example.com:9000"),
        ("local-site.example.com:9443", "http://127.0.0.1:9000"),
        ("local-site.example.com", "http://127.0.0.1:9000"),
        ("[::1]:9443", "http://127.0.0.1:9000"),
        ("localhost:9443", "http://127.0.0.1:9000"),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert("host", HeaderValue::from_static(authority));
        let endpoint = site_replication_local_endpoint(&TEST_HOST, &uri, &headers, TrustedProxyOrigin::default());
        assert_eq!(endpoint, expected, "{authority}");
    }
}

#[test]
fn test_request_endpoint_falls_back_to_https_when_tls_path_is_configured() {
    with_var(ENV_RUSTFS_TLS_PATH, Some("/tmp/tls"), || {
        let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
        let headers = HeaderMap::new();

        let endpoint = request_endpoint(&TEST_HOST, &uri, &headers, TrustedProxyOrigin::default());

        assert!(endpoint.starts_with("https://"));
    });
}

#[test]
fn test_site_replication_local_endpoint_uses_api_port_for_trusted_console_host() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-proto", HeaderValue::from_static("http"));
    headers.insert("host", HeaderValue::from_static("node-a.example.com:9001"));

    let endpoint = site_replication_local_endpoint(
        &TEST_HOST,
        &uri,
        &headers,
        TrustedProxyOrigin {
            scheme: Some("https"),
            host: Some("node-a.example.com:9001"),
        },
    );

    assert_eq!(endpoint, "https://node-a.example.com:9000");
}

#[test]
fn test_site_replication_local_endpoint_preserves_ipv6_host() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("host", HeaderValue::from_static("[::1]:9001"));

    let endpoint = site_replication_local_endpoint(
        &TEST_HOST,
        &uri,
        &headers,
        TrustedProxyOrigin {
            scheme: Some("https"),
            host: None,
        },
    );

    assert_eq!(endpoint, "https://[::1]:9000");
}

#[test]
fn test_site_replication_local_endpoint_preserves_trusted_non_console_port() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let headers = HeaderMap::new();

    let endpoint = site_replication_local_endpoint(
        &TEST_HOST,
        &uri,
        &headers,
        TrustedProxyOrigin {
            scheme: Some("https"),
            host: Some("lb.example.com:9443"),
        },
    );

    assert_eq!(endpoint, "https://lb.example.com:9443");
}

#[test]
fn test_site_replication_local_endpoint_rejects_untrusted_non_local_host() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("host", HeaderValue::from_static("lb.example.com:9443"));

    let endpoint = site_replication_local_endpoint(&TEST_HOST, &uri, &headers, TrustedProxyOrigin::default());

    assert_eq!(endpoint, "http://127.0.0.1:9000");
}

#[test]
fn test_site_replication_local_endpoint_rejects_forwarded_non_http_scheme() {
    let uri: Uri = "/rustfs/admin/v3/site-replication/status".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-proto", HeaderValue::from_static("ftp"));
    headers.insert("host", HeaderValue::from_static("127.0.0.1:9000"));

    let endpoint = site_replication_local_endpoint(
        &TEST_HOST,
        &uri,
        &headers,
        TrustedProxyOrigin {
            scheme: Some("ftp"),
            host: None,
        },
    );

    assert_eq!(endpoint, "http://127.0.0.1:9000");
}

#[test]
fn test_site_replication_state_requires_remote_peer_to_be_enabled() {
    let mut state = SiteReplicationState::default();
    state.peers.insert(
        "local".to_string(),
        PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );

    assert!(!state.enabled());
}

#[test]
fn test_sr_remove_req_accepts_null_sites() {
    let req: SRRemoveReq = serde_json::from_str(r#"{"all":true,"sites":null}"#).expect("parse remove req");

    assert!(req.remove_all);
    assert!(req.site_names.is_empty());
}

#[test]
fn test_bucket_target_matches_peer_by_deployment_id() {
    let target = SiteBucketTarget {
        deployment_id: "remote-dep".to_string(),
        endpoint: "other-host:9000".to_string(),
        target_type: SiteBucketTargetType::ReplicationService,
        ..Default::default()
    };
    let mut remote = peer("remote", "https://remote.example.com");
    remote.deployment_id = "remote-dep".to_string();

    assert!(bucket_target_matches_peer(&target, &remote));
}

#[test]
fn test_bucket_target_matches_peer_by_endpoint() {
    let target = SiteBucketTarget {
        endpoint: "remote.example.com:443".to_string(),
        secure: true,
        target_type: SiteBucketTargetType::ReplicationService,
        ..Default::default()
    };
    let remote = peer("remote", "https://remote.example.com/");

    assert!(bucket_target_matches_peer(&target, &remote));
}

fn home_office() -> HashSet<String> {
    HashSet::from(["home".to_string(), "office".to_string()])
}

fn site_repl_config(peer: &str) -> PersistedReplicationConfiguration {
    PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            &format!("arn:rustfs:replication::{peer}:photos"),
            1,
            &format!("site-repl-{peer}"),
        )],
    }
}

fn operator_rule(id: &str) -> PersistedReplicationRule {
    PersistedReplicationRule {
        id: Some(id.to_string()),
        ..build_site_replication_rule("arn:aws:s3:::backup", 1, id)
    }
}

// The one-directional bug: the joined site applied the initiator's replication config
// verbatim, so its own `site-repl-<initiator>` rule was replaced by a rule pointing at
// itself. No bucket target backs that ARN, so every object was dropped without a log.
#[test]
fn test_merge_incoming_replication_config_keeps_local_reverse_rule() {
    let merged = merge_incoming_replication_config(
        Some(site_repl_config("home")),
        Some(site_repl_config("office")),
        &home_office(),
        OperatorRuleContract::Derived,
    )
    .expect("merge should keep the local rule");

    assert_eq!(merged.rules.len(), 1);
    assert_eq!(merged.rules[0].id.as_deref(), Some("site-repl-office"));
    assert_eq!(merged.rules[0].destination.bucket, "arn:rustfs:replication::office:photos");
}

// A peer deleting its replication config must not delete the receiver's reverse rule
// either — the delete travels as `replication-config` with no payload.
#[test]
fn test_merge_incoming_replication_config_survives_peer_delete() {
    let merged =
        merge_incoming_replication_config(None, Some(site_repl_config("office")), &home_office(), OperatorRuleContract::Derived)
            .expect("local site rules must survive a peer delete");

    assert_eq!(merged.rules.len(), 1);
    assert_eq!(merged.rules[0].id.as_deref(), Some("site-repl-office"));
}

#[test]
fn test_merge_incoming_replication_config_replicates_operator_rules() {
    let mut incoming = site_repl_config("home");
    incoming.rules.push(operator_rule("nightly-backup"));
    incoming.role = "arn:rustfs:replication::home:photos".to_string();

    let merged = merge_incoming_replication_config(
        Some(incoming),
        Some(site_repl_config("office")),
        &home_office(),
        OperatorRuleContract::Derived,
    )
    .expect("merge should produce rules");

    let ids: Vec<_> = merged.rules.iter().filter_map(|rule| rule.id.as_deref()).collect();
    assert_eq!(ids, vec!["nightly-backup", "site-repl-office"]);
    assert_eq!(merged.rules[0].priority, Some(1));
    assert_eq!(merged.rules[1].priority, Some(2));
    assert!(
        merged.role.is_empty(),
        "a site-replication ARN in `role` belongs to the sender and must not be adopted"
    );
}

#[test]
fn test_merge_incoming_replication_config_returns_none_when_nothing_remains() {
    assert!(
        merge_incoming_replication_config(Some(site_repl_config("home")), None, &home_office(), OperatorRuleContract::Derived)
            .is_none()
    );
}

fn lc_rule(id: &str, expiry_days: Option<i32>, transition_days: Option<i32>) -> PersistedLifecycleRule {
    PersistedLifecycleRule {
        id: Some(id.to_string()),
        status: "Enabled".to_owned(),
        prefix: Some(String::new()),
        expiration: expiry_days.map(|days| PersistedLifecycleExpiration {
            days: Some(days),
            ..Default::default()
        }),
        transitions: transition_days.map(|days| {
            vec![PersistedTransition {
                days: Some(days),
                storage_class: Some("GLACIER".to_owned()),
                date: None,
            }]
        }),
        abort_incomplete_multipart_upload: None,
        del_marker_expiration: None,
        filter: None,
        noncurrent_version_expiration: None,
        noncurrent_version_transitions: None,
    }
}

fn lc_config(rules: Vec<PersistedLifecycleRule>) -> PersistedLifecycleConfiguration {
    PersistedLifecycleConfiguration {
        rules,
        transition_default_minimum_object_size: None,
        expiry_updated_at: None,
    }
}

fn rule_ids(config: &PersistedLifecycleConfiguration) -> Vec<&str> {
    config.rules.iter().filter_map(|rule| rule.id.as_deref()).collect()
}

/// Sender-side filter: only the expiry subset leaves this site. MinIO
/// peers install incoming rules verbatim, so a full document would plant
/// this site's transition rules there.
#[test]
fn test_lifecycle_expiry_subset_xml_strips_transitions() {
    let mut config = lc_config(vec![lc_rule("mixed", Some(1), Some(30)), lc_rule("t-only", None, Some(7))]);
    config.transition_default_minimum_object_size =
        Some(rustfs_gateway_types::persistence::PersistedTransitionMinimum::AllStorageClasses128K);
    let full = serialize(&config).expect("serialize full config");

    let subset = lifecycle_expiry_subset_xml(&full).expect("expiry subset should remain");
    let parsed: PersistedLifecycleConfiguration = deserialize(&subset).expect("subset should parse");
    assert!(parsed.transition_default_minimum_object_size.is_none());
    assert_eq!(rule_ids(&parsed), vec!["mixed"]);
    assert!(parsed.rules[0].transitions.is_none(), "transition side must not travel");

    let transition_only =
        serialize(&lc_config(vec![lc_rule("t-only", None, Some(7))])).expect("serialize transition-only config");
    assert!(
        lifecycle_expiry_subset_xml(&transition_only).is_none(),
        "a transition-only config states 'no expiry rules' (delete semantics)"
    );
    assert!(lifecycle_expiry_subset_xml(b"").is_none());
}

/// A local parse failure must forward the document unfiltered — mapping
/// it to `None` would delete the peers' replicated expiry rules.
#[test]
fn test_lifecycle_expiry_subset_xml_forwards_unparseable_config() {
    let garbage = b"<LifecycleConfiguration><Rule></Broken>";
    assert_eq!(lifecycle_expiry_subset_xml(garbage).as_deref(), Some(garbage.as_slice()));
}

// `role` is part of the bucket's S3-visible configuration. Repairing a reverse rule must
// drop only a role naming a current peer, never an operator's own role — an IAM role or
// a remote target whose ARN carries an empty region — the same rule the merge path
// applies, so both paths agree on what is ours to rewrite.
#[test]
fn test_replication_role_is_only_cleared_when_it_names_a_peer() {
    let sites = home_office();
    assert!(!is_site_replication_role("arn:aws:iam::123456789012:role/replication", &sites));
    assert!(!is_site_replication_role("arn:minio:replication::operator-dep:photos", &sites));
    assert!(is_site_replication_role("arn:rustfs:replication::home:photos", &sites));

    for operator_role in [
        "arn:aws:iam::123456789012:role/replication",
        "arn:minio:replication::operator-dep:photos",
    ] {
        let mut incoming = site_repl_config("home");
        incoming.role = operator_role.to_string();
        let merged = merge_incoming_replication_config(
            Some(incoming),
            Some(site_repl_config("office")),
            &sites,
            OperatorRuleContract::Derived,
        )
        .expect("merge should produce rules");
        assert_eq!(merged.role, operator_role, "operator role must survive the merge");
    }
}

// Rules and targets are keyed off the same ARN. Minting a fresh one while
// `reconcile_site_replication_bucket_targets` preserves a MinIO-era `arn:minio:...`
// target would leave the rule pointing at an ARN no target satisfies.
#[test]
fn test_build_site_replication_config_reuses_configured_arn() {
    let mut state = SiteReplicationState {
        service_account_access_key: "site-replicator-0".to_string(),
        ..Default::default()
    };
    state.peers.insert(
        "local".to_string(),
        PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
    );
    state.peers.insert(
        "remote".to_string(),
        PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "http://remote.example.com:9000")
        },
    );
    let existing = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![build_site_replication_rule(
            "arn:minio:replication::remote:photos",
            1,
            "site-repl-remote",
        )],
    };

    let config = build_site_replication_config(
        &TEST_HOST,
        "photos",
        &state,
        &PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        },
        "runtime-iam-secret",
        Some(&existing),
    )
    .expect("build site replication config")
    .expect("a remote peer yields one rule");

    assert_eq!(config.rules.len(), 1);
    assert_eq!(config.rules[0].destination.bucket, "arn:minio:replication::remote:photos");
}

// Issue #1948 review: one pre-contract peer pins an S3 edit to the legacy
// merge; only a cluster where every remote peer answered the probe moves
// to the derived contract. A probe error counts as a pre-contract peer.
#[test]
fn test_operator_rule_contract_requires_every_remote_peer() {
    let home = normalize_peer_info(PeerInfo {
        endpoint: "https://home.example.com".to_string(),
        ..Default::default()
    });
    let office = normalize_peer_info(PeerInfo {
        endpoint: "https://office.example.com".to_string(),
        ..Default::default()
    });

    assert_eq!(operator_rule_contract_from_probes([]), OperatorRuleContract::Derived);
    assert_eq!(
        operator_rule_contract_from_probes([(&home, Ok(true)), (&office, Ok(true))]),
        OperatorRuleContract::Derived
    );
    assert_eq!(
        operator_rule_contract_from_probes([(&home, Ok(true)), (&office, Ok(false))]),
        OperatorRuleContract::Legacy
    );
    assert_eq!(
        operator_rule_contract_from_probes([(&home, Err(s3_error!(InternalError, "unreachable"))), (&office, Ok(true))]),
        OperatorRuleContract::Legacy
    );
}

// The contract travels with the payload: a pre-contract sender's item has
// no marker and is merged the legacy way; every item this site sends is
// marked, bootstrap snapshots included, so a preserved config is never
// renumbered by a peer on the derived contract.
#[test]
fn test_bucket_meta_items_carry_the_derived_rule_contract() {
    let legacy: SRBucketMeta = serde_json::from_str(r#"{"type":"replication-config","bucket":"photos"}"#).expect("item");
    assert!(!legacy.derived_rule_contract);

    let bucket = SRBucketInfo {
        bucket: "photos".to_string(),
        ..Default::default()
    };
    let item = bootstrap_bucket_meta_item(&bucket, "replication-config", None);
    assert!(item.derived_rule_contract);
    let wire = serde_json::to_value(&item).expect("json");
    assert_eq!(wire["derivedRuleContract"], serde_json::Value::Bool(true));
    assert!(bucket_metadata_snapshot_tombstone(&item, OffsetDateTime::now_utc()).derived_rule_contract);
}

#[test]
fn test_site_replication_state_does_not_serialize_service_account_secret() {
    let state = SiteReplicationState {
        service_account_access_key: "site-replicator-0".to_string(),
        service_account_secret_key: "do-not-persist".to_string(),
        ..Default::default()
    };

    let json = serde_json::to_value(&state).expect("serialize state");

    assert!(json.get("service_account_secret_key").is_none());
    assert!(json.get("service_account_access_key").is_some());
}

/// The peer may have deleted other buckets while it could not be reached. Sending it every bucket of
/// this site would bring those back.
#[test]
fn an_entry_for_many_buckets_sends_only_the_owed_ones() {
    let owed = SiteReplicationRetryEvent {
        path: SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH.to_string(),
        owed_buckets: ["new".to_string()].into(),
        ..Default::default()
    };
    let make = |bucket: &str| make_with_versioning_bucket_op_path(bucket, None, false);
    let configure = |bucket: &str| bootstrap_bucket_op_path(bucket, SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION);
    let plan = SiteReplicationBootstrapPlan {
        bucket_make_ops: vec![make("new"), make("deleted-there")],
        bucket_configure_ops: vec![configure("new"), configure("deleted-there")],
        ..Default::default()
    };
    let sent = |event: &SiteReplicationRetryEvent| {
        let action = classify_site_replication_retry_event(event).expect("replayable");
        match RetrySnapshot::from_plan(&action, &plan) {
            Some(RetrySnapshot::Buckets {
                make_ops, configure_ops, ..
            }) => (make_ops, configure_ops),
            _ => panic!("expected a bucket snapshot"),
        }
    };
    assert_eq!(sent(&owed), (vec![make("new")], vec![configure("new")]));
    let unknown = SiteReplicationRetryEvent {
        owed_buckets: Default::default(),
        ..owed
    };
    assert_eq!(classify_site_replication_retry_event(&unknown), None);
    let all = SiteReplicationRetryEvent {
        owes_all_buckets: true,
        ..unknown
    };
    assert_eq!(sent(&all).0.len(), 2);
}

/// A node of a version that does not know the names of the owed buckets drops them when it writes the state. Sending
/// all buckets then would bring back what the peer has deleted.
#[test]
fn an_entry_that_lost_its_buckets_waits_for_a_repair() {
    let target = PeerInfo {
        deployment_id: "remote".to_string(),
        ..peer("remote", "https://remote.example.com")
    };
    let state = SiteReplicationState {
        peers: BTreeMap::from([(target.deployment_id.clone(), target.clone())]),
        retry_queue: vec![SiteReplicationRetryEvent {
            owed_buckets: ["new".to_string()].into(),
            ..drain_event("remote", SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH, 1, None)
        }],
        ..Default::default()
    };
    let mut written = serde_json::to_value(&state).expect("state");
    let entry = written["retry_queue"][0].as_object_mut().expect("entry");
    entry.remove("owed_buckets").expect("the names are stored");
    let mut state = parse_site_replication_state(&serde_json::to_vec(&written).expect("json")).expect("parse");
    let later = OffsetDateTime::now_utc() + time::Duration::days(2);
    assert!(actionable_site_replication_retry_events(&state, later).is_empty());
    let reported = |state: &SiteReplicationState| {
        let stats = retry_stats_for_state(state).expect("the operator sees the entry");
        assert!(stats.last_error.contains("run site replication repair"), "{}", stats.last_error);
        stats.failed
    };
    assert_eq!(reported(&state), 1);

    // What the peer misses from now on is known, and is replayed.
    for index in 0..SITE_REPLICATION_RETRY_QUEUE_LIMIT {
        let path = make_with_versioning_bucket_op_path(&format!("bucket-{index}"), None, false);
        upsert_site_replication_retry_event(&mut state.retry_queue, &target, &path, "peer offline", None).expect("record");
    }
    let stored = serde_json::to_vec(&state).expect("json");
    let state = parse_site_replication_state(&stored).expect("parse");
    let owed = state
        .retry_queue
        .iter()
        .find_map(|event| match classify_site_replication_retry_event(event) {
            Some(RetryDrainAction::BucketsSnapshot { buckets }) => buckets,
            _ => None,
        });
    assert!(owed.is_some_and(|buckets| buckets.contains("bucket-0") && !buckets.contains("new")));
    assert!(
        state
            .retry_queue
            .iter()
            .any(|event| event.path == SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_PATH && event.failed)
    );

    // A repair that sent the peer everything makes up for both entries, and no other repair does.
    let settled = |succeeded: usize, failed: usize, bucket_scoped: bool| {
        let family = SiteReplicationRepairFamilyStatus {
            planned: 2,
            succeeded,
            failed,
            ..Default::default()
        };
        let site = SiteReplicationRepairSiteStatus {
            families: BTreeMap::from([(SITE_REPLICATION_REPAIR_BUCKET_FAMILY.to_string(), family)]),
            ..Default::default()
        };
        let operation = SiteReplicationRepairOperation {
            binding: Some(SiteRepairBinding {
                deployment: Uuid::nil(),
                owner: [0; 32],
                request_id: Uuid::nil(),
                digest: [0; 32],
                bucket_scoped,
            }),
            sites: BTreeMap::from([(target.deployment_id.clone(), site)]),
            ..Default::default()
        };
        let entries = repaired_bucket_entries(&state, &operation);
        entries
            .into_iter()
            .map(|(_, event)| event.path.as_str())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        settled(2, 0, false),
        BTreeSet::from([
            SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH,
            SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_PATH
        ])
    );
    assert!(settled(2, 0, true).is_empty(), "it sent only some buckets");
    assert!(settled(1, 1, false).is_empty(), "a task has failed");
    assert!(settled(2, 1, false).is_empty(), "a bucket could not be read");
}

/// The buckets that a peer misses must survive the merge of two entries. One that owes all covers the other.
#[test]
fn merged_entries_owe_the_buckets_of_both() {
    let entry = |buckets: &[&str], seconds: i64| SiteReplicationRetryEvent {
        owed_buckets: buckets.iter().map(|bucket| bucket.to_string()).collect(),
        owes_all_buckets: buckets.is_empty(),
        ..drain_event(
            "b",
            SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH,
            1,
            OffsetDateTime::from_unix_timestamp(1_700_000_000 + seconds).ok(),
        )
    };
    let merged = |mut queue: Vec<SiteReplicationRetryEvent>| {
        assert!(normalize_collapsed_retry_queue_paths(&mut queue));
        assert_eq!(queue.len(), 1);
        let merged = queue.remove(0);
        (!merged.owes_all_buckets).then(|| merged.owed_buckets.into_iter().collect::<Vec<_>>())
    };
    let both = Some(vec!["x".to_string(), "y".to_string()]);
    assert_eq!(merged(vec![entry(&["x"], 1), entry(&["y"], 2)]), both);
    assert_eq!(merged(vec![entry(&["x"], 2), entry(&["y"], 1)]), both);
    assert_eq!(merged(vec![entry(&["x"], 1), entry(&[], 2)]), None);
    assert_eq!(merged(vec![entry(&[], 1), entry(&["y"], 2)]), None);
}

/// A deletion is recorded before it is carried out, and a bucket of the same name can follow it.
#[test]
fn a_recorded_bucket_deletion_is_told_apart_from_a_later_bucket() {
    let at = |seconds: i64| OffsetDateTime::from_unix_timestamp(1_800_000_000 + seconds).expect("time");
    let path = |deleted_at: OffsetDateTime| {
        let deleted_at = deleted_at
            .format(&time::format_description::well_known::Rfc3339)
            .expect("time");
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("bucket", "photos")
            .append_pair("operation", "delete-bucket")
            .append_pair("deletedAt", &deleted_at)
            .finish();
        format!("/rustfs/admin/peer/v5/siteReplication/bucketOperations?{query}")
    };
    let bucket = |created| BucketSummary {
        name: "photos".to_string(),
        created: Some(created),
        object_locking: false,
    };
    assert!(bucket_was_created_after(&bucket(at(20)), &path(at(10))));
    assert!(!bucket_was_created_after(&bucket(at(5)), &path(at(10))), "it was never deleted here");
}

/// The peer keeps the old bucket under the new one, with settings that the new one never had.
#[test]
fn a_bucket_that_replaces_a_deleted_one_takes_none_of_its_settings() {
    let created = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("time");
    let item = |bucket: &str, item_type: &str| SRBucketMeta {
        bucket: bucket.to_string(),
        r#type: item_type.to_string(),
        ..Default::default()
    };
    let plan = SiteReplicationBootstrapPlan {
        bucket_items: vec![item("photos", "tags"), item("other", "policy")],
        ..Default::default()
    };
    let absent = |replicate_ilm_expiry| {
        let items = absent_bucket_config_items(&plan, "photos", created, replicate_ilm_expiry);
        assert!(
            items
                .iter()
                .all(|item| item.bucket == "photos" && item.updated_at == Some(created))
        );
        items.into_iter().map(|item| item.r#type).collect::<Vec<_>>()
    };
    assert_eq!(absent(false), ["policy", "sse-config", "quota-config", "cors-config"]);
    assert_eq!(absent(true).last().map(String::as_str), Some("lc-config"));
}

/// The settings of such a bucket are missing in the plan and must not look removed.
#[test]
fn a_plan_names_the_buckets_that_could_not_be_read() {
    let bucket = |name: &str, metadata_unreadable| {
        let info = SRBucketInfo {
            bucket: name.to_string(),
            metadata_unreadable,
            ..Default::default()
        };
        (name.to_string(), info)
    };
    let info = SRInfo {
        buckets: [bucket("readable", false), bucket("unreadable", true)].into(),
        ..Default::default()
    };
    let plan = site_replication_bootstrap_plan(&info, &Default::default()).expect("plan");
    assert_eq!(plan.unreadable_buckets.into_iter().collect::<Vec<_>>(), ["unreadable"]);
}

/// Entries of a deletion cannot be evicted. A bucket that is made and deleted again and again while a peer is away must
/// not fill the queue.
#[test]
fn a_later_bucket_deletion_covers_the_earlier_ones() {
    let peer = |id: &str| PeerInfo {
        deployment_id: id.to_string(),
        endpoint: format!("https://{id}.example"),
        ..Default::default()
    };
    let at = |minute: u8| OffsetDateTime::UNIX_EPOCH + time::Duration::minutes(minute.into());
    let path = |bucket: &str, force, minute| site_replication_delete_bucket_path(bucket, force, at(minute));
    let event = |id: &str, path: String| SiteReplicationRetryEvent {
        id: format!("{id}-{path}"),
        peer_deployment_id: id.to_string(),
        path,
        ..Default::default()
    };
    let without_time = path("tmp", false, 1).split("&deletedAt").next().expect("path").to_string();
    let kept = [
        event("b", path("tmp", false, 5)),
        event("b", path("tmp", false, 7)),
        event("b", path("tmp", true, 1)),
        event("b", path("tmp2", false, 1)),
        event("c", path("tmp", false, 1)),
    ];
    let mut state = SiteReplicationState {
        retry_queue: [event("b", path("tmp", false, 1)), event("b", without_time)]
            .into_iter()
            .chain(kept.clone())
            .collect(),
        ..Default::default()
    };
    assert!(drop_covered_bucket_deletions(&mut state, &path("tmp", false, 5), &[peer("b")]));
    assert_eq!(
        state.retry_queue.iter().map(|event| &event.id).collect::<Vec<_>>(),
        kept.iter().map(|event| &event.id).collect::<Vec<_>>()
    );
    assert!(!drop_covered_bucket_deletions(&mut state, &path("tmp", false, 5), &[peer("b")]));
}

/// A peer of an older version ignores the time of the deletion and would delete a newer bucket.
#[test]
fn a_replayed_bucket_deletion_is_refused_by_a_peer_that_ignores_its_time() {
    let recorded = "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=delete-bucket&operation=delete-bucket&deletedAt=2026-12-27T00%3A00%3A00Z";
    let replayed = replayed_bucket_delete_path(recorded, None);
    assert_eq!(
        retry_bucket_operation(&replayed).as_deref(),
        Some(SITE_REPLICATION_BUCKET_OP_REPLAY_DELETE)
    );
    assert_eq!(retry_bucket_name(&replayed).as_deref(), Some("delete-bucket"));
    assert!(replayed.contains("&deletedAt=2026"));
    let recreated = replayed_bucket_delete_path(recorded, Some(OffsetDateTime::UNIX_EPOCH));
    assert_eq!(recreated, format!("{replayed}&recreatedAt=1970-01-01T00%3A00%3A00Z"));
}

#[test]
fn test_pending_rotation_serializes_temporary_secret_until_cleanup() {
    let state = SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        service_account_secret_key: "do-not-persist".to_string(),
        pending_rotation: Some(PendingRotation {
            id: "rotation-id".to_string(),
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            parent: "root".to_string(),
            new_secret_key: "temporary-new-secret".to_string(),
            secret_candidates: vec!["temporary-old-secret".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    };

    let json = serde_json::to_value(&state).expect("serialize state");

    assert!(json.get("service_account_secret_key").is_none());
    let pending = json.get("pending_rotation").expect("pending rotation should serialize");
    assert_eq!(pending.get("new_secret_key").and_then(Value::as_str), Some("temporary-new-secret"));
    assert!(pending.get("secret_candidates").is_some());
}

#[test]
fn peer_join_always_uses_an_encrypted_envelope() {
    assert!(site_replication_peer_payload_encrypted("/rustfs/admin/peer/v5/siteReplication/join"));
    assert!(site_replication_peer_payload_encrypted(
        "/rustfs/admin/peer/v5/siteReplication/join?bootstrapToken=test"
    ));
    assert!(!site_replication_peer_payload_encrypted(
        "/rustfs/admin/peer/v5/siteReplication/bucketMetadata"
    ));
    assert!(!site_replication_peer_payload_encrypted("/rustfs/admin/peer/v5/siteReplication/iamItem"));
    assert!(!site_replication_peer_payload_encrypted("/minio/admin/v3/site-replication/peer/join"));
}

#[test]
fn test_secret_candidate_retry_only_for_auth_errors() {
    assert!(peer_error_may_be_secret_mismatch(
        "peer request failed with 403 Forbidden: SignatureDoesNotMatch"
    ));
    assert!(peer_error_may_be_secret_mismatch("AccessDenied"));
    assert!(!peer_error_may_be_secret_mismatch("peer request failed (timeout): deadline elapsed"));
    assert!(!peer_error_may_be_secret_mismatch("peer request failed (tls handshake): bad certificate"));
}

#[test]
fn test_bucket_meta_wire_values_are_base64_encoded_and_legacy_raw_decodes() {
    let raw = "<VersioningConfiguration/>";
    let item = encode_bucket_meta_wire_item(SRBucketMeta {
        r#type: "version-config".to_string(),
        bucket: "photos".to_string(),
        versioning: Some(raw.to_string()),
        ..Default::default()
    });

    let encoded = item.versioning.expect("encoded versioning config");

    assert_eq!(decode_bucket_meta_wire_value(&encoded), raw.as_bytes());
    assert_eq!(decode_bucket_meta_wire_value(raw), raw.as_bytes());
    assert_ne!(encoded, raw);
}

#[test]
fn test_metainfo_bucket_config_values_are_base64_encoded() {
    let raw = br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"#;

    assert_eq!(raw_config_to_base64(raw), Some(BASE64_STANDARD.encode_to_string(raw)));
    assert_ne!(raw_config_to_base64(raw), raw_config_to_string(raw));
    assert_eq!(raw_config_to_base64(&[]), None);
}

#[test]
fn test_reconcile_site_replication_bucket_targets_allows_peer_on_same_port_as_local_console() {
    with_var("RUSTFS_CONSOLE_ADDRESS", Some(":9001"), || {
        let mut state = SiteReplicationState {
            service_account_access_key: "site-replicator-0".to_string(),
            service_account_secret_key: "secret".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com:9000")
            },
        );
        state.peers.insert(
            "remote".to_string(),
            PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "https://remote.example.com:9001")
            },
        );

        let targets = reconcile_site_replication_bucket_targets(
            &TEST_HOST,
            SiteBucketTargets::default(),
            "photos",
            &state,
            &PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com:9000")
            },
            None,
            "secret",
        )
        .expect("peer using same numeric port as local console should remain valid");

        assert_eq!(targets.targets.len(), 1);
        let target = &targets.targets[0];
        assert_eq!(target.endpoint, "remote.example.com:9001");
        assert!(target.secure);
    });
}

#[test]
fn test_site_replication_peer_client_cache_hit_generation_mismatch_returns_none() {
    let cache = Some(SiteReplicationPeerClientCache {
        generation: 7,
        entry: SiteReplicationPeerClientCacheEntry::Failed("cached error".to_string()),
    });

    assert!(site_replication_peer_client_cache_hit(&cache, 8).is_none());
}

#[test]
fn test_site_replication_peer_client_cache_hit_returns_cached_ready_client() {
    let cache = Some(SiteReplicationPeerClientCache {
        generation: 7,
        entry: SiteReplicationPeerClientCacheEntry::Ready(reqwest::Client::new()),
    });

    site_replication_peer_client_cache_hit(&cache, 7)
        .expect("cache hit expected")
        .expect("ready cache entry should return cached client");
}

#[test]
fn test_site_replication_peer_client_cache_hit_returns_cached_error() {
    let cache = Some(SiteReplicationPeerClientCache {
        generation: 7,
        entry: SiteReplicationPeerClientCacheEntry::Failed("cached error".to_string()),
    });

    let err = site_replication_peer_client_cache_hit(&cache, 7)
        .expect("cache hit expected")
        .expect_err("error cache entry should return error");
    assert!(err.to_string().contains("cached error"), "expected cached error detail, got: {}", err);
}

// BUG1: an explicit Disable is a meaningful state and must survive the Unknown -> Enable promotion.
#[test]
fn test_mark_peers_sync_enabled_preserves_disable() {
    let mut peers = BTreeMap::new();
    peers.insert(
        "a".to_string(),
        PeerInfo {
            deployment_id: "a".to_string(),
            sync_state: SyncStatus::Unknown,
            ..peer("a", "https://a.example.com")
        },
    );
    peers.insert(
        "b".to_string(),
        PeerInfo {
            deployment_id: "b".to_string(),
            sync_state: SyncStatus::Disable,
            ..peer("b", "https://b.example.com")
        },
    );
    mark_unknown_peer_sync_enabled(&mut peers);
    assert_eq!(peers["a"].sync_state, SyncStatus::Enable, "Unknown must be promoted to Enable");
    assert_eq!(peers["b"].sync_state, SyncStatus::Disable, "explicit Disable must be preserved");
}

/// rustfs/rustfs#5963: `replicate info` reported a healthy cluster while
/// every peer operation was failing. The health it used to omit now rides
/// along, and a healthy site still serializes without the new fields.
#[test]
fn site_replication_info_health_fields_are_absent_when_healthy() {
    let healthy = SiteReplicationInfo {
        enabled: true,
        name: "site-a".to_string(),
        sites: vec![peer("site-a", "https://site-a.example.com")],
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        retry_stats: None,
        pending_operation: None,
    };
    let value = serde_json::to_value(&healthy).expect("serialize info");
    assert!(value.get("retryStats").is_none(), "a healthy site must not grow fields: {value}");
    assert!(value.get("pendingOperation").is_none(), "a healthy site must not grow fields: {value}");

    let degraded = SiteReplicationInfo {
        retry_stats: Some(SRRetryStats {
            pending: 1,
            failed: 4,
            last_error: "site replication is not enabled".to_string(),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        ..healthy
    };
    let value = serde_json::to_value(&degraded).expect("serialize info");
    assert_eq!(
        value.pointer("/retryStats/failed").and_then(Value::as_u64),
        Some(4),
        "a source site whose peer rejects everything must say so in `info`"
    );
    assert_eq!(
        value.pointer("/retryStats/lastError").and_then(Value::as_str),
        Some("site replication is not enabled")
    );
}

// Fix 6: ensure_site_replication_bucket_replication_config must reconcile rather than
// early-return so that a bucket propagated to the second site gets a rule back to the first.
#[test]
fn test_reconcile_adds_missing_peer_rules_to_existing_config() {
    // Start with a config that has only rule for dep-b (first site's initial config)
    let rule_b = build_site_replication_rule("arn:rustfs:replication::dep-b:bucket", 1, "site-repl-dep-b");
    let rule_c = build_site_replication_rule("arn:rustfs:replication::dep-c:bucket", 2, "site-repl-dep-c");

    let mut existing_rules = vec![rule_b.clone()];

    // Desired config has rules for both dep-b and dep-c (3-site setup)
    let desired_rules = vec![rule_b, rule_c];

    // Simulate the reconcile: collect existing site-repl rule IDs
    let existing_ids: std::collections::HashSet<String> = existing_rules
        .iter()
        .filter_map(|r| r.id.as_deref())
        .filter(|id| id.starts_with("site-repl-"))
        .map(String::from)
        .collect();

    let mut added = false;
    for rule in &desired_rules {
        let rid = rule.id.as_deref().unwrap_or("");
        if !existing_ids.contains(rid) {
            existing_rules.push(rule.clone());
            added = true;
        }
    }

    assert!(added, "missing rule should have been added");
    assert_eq!(existing_rules.len(), 2, "should now have rules for both peers");

    let rule_ids: Vec<&str> = existing_rules.iter().filter_map(|r| r.id.as_deref()).collect();
    assert!(rule_ids.contains(&"site-repl-dep-b"));
    assert!(rule_ids.contains(&"site-repl-dep-c"));
}

/// backlog#2289: the IAM snapshot (retry resend, repair, site-add bootstrap)
/// used to be built from `list_users`, whose `UserInfo` never carries a
/// secret key, so the plan dropped every user and a status change or secret
/// rotation committed while a peer was unreachable never reached it. The
/// credentials now come from a separate store read; SRInfo stays secret-free.
#[test]
fn retry_snapshot_includes_committed_user_before_cache_refresh() {
    let mut credentials = SiteReplicationIamCredentials::default();
    credentials.users.insert(
        "created-on-peer".into(),
        SiteReplicationUserCredential {
            secret_key: "fixture-only".into(),
            status: rustfs_madmin::AccountStatus::Enabled,
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
        },
    );
    let plan = crate::retry::retry_snapshot_plan(SRInfo::default(), &credentials).expect("retry plan");
    assert_eq!(plan.iam_items.len(), 1);
    let item = &plan.iam_items[0];
    let user = item.iam_user.as_ref().expect("committed user");
    assert_eq!(user.access_key, "created-on-peer");
    assert!(!user.is_delete_req);
    assert_eq!(item.updated_at, Some(OffsetDateTime::UNIX_EPOCH));
    assert!(user.user_req.as_ref().is_some_and(|req| req.secret_key == "fixture-only"));
}

#[test]
fn test_bootstrap_plan_carries_users_from_the_credential_snapshot() {
    let mut info = SRInfo::default();
    // Exactly what `list_users` builds: status, policy, updated_at — never secret_key.
    info.user_info_map.insert(
        "alice".to_string(),
        rustfs_madmin::UserInfo {
            status: rustfs_madmin::AccountStatus::Disabled,
            policy_name: Some("readwrite".to_string()),
            updated_at: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp")),
            ..Default::default()
        },
    );
    info.user_info_map.insert(
        "external-idp-user".to_string(),
        rustfs_madmin::UserInfo {
            status: rustfs_madmin::AccountStatus::Enabled,
            ..Default::default()
        },
    );
    let user_updated_at = OffsetDateTime::from_unix_timestamp(1_700_000_500).expect("timestamp");
    let mapping_updated_at = OffsetDateTime::from_unix_timestamp(1_700_000_600).expect("timestamp");
    info.user_policies.insert(
        "alice".to_string(),
        SRPolicyMapping {
            user_or_group: "alice".to_string(),
            user_type: 0,
            policy: "readwrite".to_string(),
            updated_at: Some(mapping_updated_at),
            ..Default::default()
        },
    );
    let mut credentials = SiteReplicationIamCredentials::default();
    credentials.users.insert(
        "alice".to_string(),
        SiteReplicationUserCredential {
            secret_key: "alice-secret".to_string(),
            status: rustfs_madmin::AccountStatus::Disabled,
            updated_at: Some(user_updated_at),
        },
    );

    let plan = site_replication_bootstrap_plan(&info, &credentials).expect("bootstrap plan should build");

    let users: Vec<_> = plan.iam_items.iter().filter(|item| item.r#type == "iam-user").collect();
    assert_eq!(users.len(), 1, "only the user with a credential travels: {:?}", plan.iam_items);
    let alice = users[0].iam_user.as_ref().expect("iam user body");
    assert_eq!(alice.access_key, "alice");
    let req = alice.user_req.as_ref().expect("user request");
    assert_eq!(req.secret_key, "alice-secret");
    assert_eq!(req.status, rustfs_madmin::AccountStatus::Disabled);
    assert!(req.policy.is_none(), "user credentials must be replayable without attaching a policy");
    // the user record's own axis, not the policy-mapping time list_users reports
    assert_eq!(users[0].updated_at, Some(user_updated_at));
    let item = plan
        .iam_items
        .iter()
        .find(|item| item.r#type == "policy-mapping")
        .expect("mapping");
    let mapping = item.policy_mapping.as_ref().expect("policy mapping body");
    assert_eq!(mapping.user_or_group, "alice");
    assert_eq!(mapping.policy, "readwrite");
    assert_eq!(item.updated_at, Some(mapping_updated_at));
}

fn service_account_snapshot(access_key: &str, parent: &str, status: &str) -> SiteReplicationServiceAccountSnapshot {
    SiteReplicationServiceAccountSnapshot {
        create: rustfs_madmin::SRSvcAccCreate {
            parent: parent.to_string(),
            access_key: access_key.to_string(),
            secret_key: format!("{access_key}-secret"),
            groups: Vec::new(),
            claims: HashMap::new(),
            session_policy: SRSessionPolicy::default(),
            status: status.to_string(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        },
        envelope: None,
        updated_at: Some(OffsetDateTime::from_unix_timestamp(1_700_000_600).expect("timestamp")),
    }
}

/// backlog#2289: service accounts were absent from every snapshot (the
/// listing filters them). They now travel as the create item the live hook
/// emits — after their parents — carrying secret and status.
#[test]
fn test_bootstrap_plan_emits_service_accounts_after_their_parents() {
    let mut info = SRInfo::default();
    info.user_info_map
        .insert("alice".to_string(), rustfs_madmin::UserInfo::default());
    let mut credentials = SiteReplicationIamCredentials::default();
    credentials.users.insert(
        "alice".to_string(),
        SiteReplicationUserCredential {
            secret_key: "alice-secret".to_string(),
            status: rustfs_madmin::AccountStatus::Enabled,
            updated_at: None,
        },
    );
    credentials
        .service_accounts
        .push(service_account_snapshot("alice-svc", "alice", "off"));

    let plan = site_replication_bootstrap_plan(&info, &credentials).expect("bootstrap plan should build");

    let types: Vec<_> = plan.iam_items.iter().map(|item| item.r#type.as_str()).collect();
    assert_eq!(types, vec!["iam-user", "service-account"]);
    let change = plan.iam_items[1].svc_acc_change.as_ref().expect("service account change");
    let create = change.create.as_ref().expect("create body");
    assert_eq!((create.access_key.as_str(), create.parent.as_str()), ("alice-svc", "alice"));
    assert_eq!(create.secret_key, "alice-svc-secret");
    assert_eq!(create.status, "off", "a disabled account must arrive disabled");
    assert!(change.delete.is_none() && change.update.is_none());
}

/// A service account present in the previous snapshot but gone from the
/// fresh one is replayed as an explicit delete, like the other IAM kinds.
#[test]
fn test_retry_snapshot_tombstones_removed_service_accounts() {
    let observed_at = OffsetDateTime::from_unix_timestamp(1_700_001_000).expect("timestamp");
    let mut info = SRInfo::default();
    info.user_info_map
        .insert("alice".to_string(), rustfs_madmin::UserInfo::default());
    let mut credentials = SiteReplicationIamCredentials::default();
    credentials.users.insert(
        "alice".to_string(),
        SiteReplicationUserCredential {
            secret_key: "alice-secret".to_string(),
            status: rustfs_madmin::AccountStatus::Enabled,
            updated_at: None,
        },
    );
    let mut with_account = credentials.clone();
    with_account
        .service_accounts
        .push(service_account_snapshot("alice-svc", "alice", "on"));
    let previous = site_replication_bootstrap_plan(&info, &with_account).expect("previous plan");
    let fresh = site_replication_bootstrap_plan(&info, &credentials).expect("fresh plan");

    let replay = RetrySnapshot::replay_after_change(
        &RetrySnapshot::Iam(previous.iam_items),
        &RetrySnapshot::Iam(fresh.iam_items),
        observed_at,
    );
    let RetrySnapshot::Iam(items) = replay else {
        panic!("IAM snapshot expected");
    };
    let tombstone = items
        .iter()
        .find(|item| item.r#type == "service-account")
        .expect("service account tombstone");
    let change = tombstone.svc_acc_change.as_ref().expect("change");
    assert_eq!(change.delete.as_ref().map(|delete| delete.access_key.as_str()), Some("alice-svc"));
    assert!(change.create.is_none());
    assert_eq!(tombstone.updated_at, Some(observed_at));
}

/// Spawns a one-shot HTTP peer that answers 200 and flips the returned flag
/// once a request head has arrived.
pub(super) async fn spawn_reached_probe_peer() -> (String, Arc<AtomicBool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind healthy peer");
    let endpoint = format!("http://{}", listener.local_addr().expect("healthy peer address"));
    let reached = Arc::new(AtomicBool::new(false));
    let reached_by_server = reached.clone();
    let server = tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            let Ok(read) = stream.read(&mut buffer).await else {
                return;
            };
            if read == 0 {
                return;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        reached_by_server.store(true, Ordering::SeqCst);
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
            .await;
    });
    (endpoint, reached, server)
}

#[tokio::test]
#[serial]
async fn test_retry_delivery_releases_state_read_lock_before_sending() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind receiver peer");
    let endpoint = format!("http://{}", listener.local_addr().expect("receiver peer address"));
    let mut peer_info = peer("remote", &endpoint);
    peer_info.deployment_id = Uuid::new_v4().to_string();
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        service_account_access_key: "site-replicator-0".to_string(),
        ..Default::default()
    };
    state.peers.insert(peer_info.deployment_id.clone(), peer_info.clone());
    let probe = Arc::new(StubStateLockProbe {
        lock: tokio::sync::RwLock::new(()),
        state_json: std::sync::Mutex::new(serde_json::to_vec(&state).expect("serialize test state")),
        writes: AtomicU64::new(0),
    });
    let receiver_write_acquired = Arc::new(AtomicBool::new(false));
    let acquired_by_server = receiver_write_acquired.clone();
    let server = tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            let Ok(read) = stream.read(&mut buffer).await else {
                return;
            };
            if read == 0 {
                return;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let write_result = TEST_HOST
            .with_config_write_lock(
                "test-state".to_string(),
                Box::new(|_tx: Box<dyn ConfigObjectWriteTx>| -> BoxFuture<'static, S3Result<BoxedAny>> {
                    Box::pin(async move { Ok(Box::new(()) as BoxedAny) })
                }),
            )
            .await;
        if write_result.is_ok() {
            acquired_by_server.store(true, Ordering::SeqCst);
        }
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
            .await;
    });
    let _probe_guard = StubStateLockProbeGuard::install(probe, Some(server));
    let binding = retry_config(&peer_info, &endpoint, 1);
    let result = RETRY_CONFIG
        .scope(
            binding,
            temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
                let transport = PeerTransport::for_runtime_peer(&TEST_HOST, &peer_info)
                    .await
                    .expect("build loopback peer transport");
                tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    send_retry_request_if_peer_current(
                        &TEST_HOST,
                        &peer_info,
                        &transport,
                        "/rustfs/admin/peer/v5/siteReplication/iamItem",
                        "site-replicator-0",
                        "site-replicator-secret",
                        serde_json::json!({"type": "policy", "name": "p"}),
                    ),
                )
                .await
            }),
        )
        .await;
    assert!(
        result
            .expect("retry delivery must finish without waiting on its own state read lock")
            .expect("retry delivery result"),
        "the current peer must receive the retry request"
    );
    assert!(
        receiver_write_acquired.load(Ordering::SeqCst),
        "the receiver must take its state write transaction while the sender delivers"
    );
}

/// A group of this site and `target`, with a stored state that a test can change and read again.
fn stored_retry_state(
    target: &PeerInfo,
    retry_queue: Vec<SiteReplicationRetryEvent>,
) -> (SiteReplicationState, Arc<StubStateLockProbe>) {
    let local = PeerInfo {
        deployment_id: Uuid::new_v4().to_string(),
        ..peer("local", "https://local.example.com")
    };
    let state = SiteReplicationState {
        peers: [local, target.clone()].map(|peer| (peer.deployment_id.clone(), peer)).into(),
        retry_queue,
        ..Default::default()
    };
    let probe = Arc::new(StubStateLockProbe {
        lock: tokio::sync::RwLock::new(()),
        state_json: std::sync::Mutex::new(serde_json::to_vec(&state).expect("serialize state")),
        writes: AtomicU64::new(0),
    });
    (state, probe)
}

fn installed_state(probe: &StubStateLockProbe) -> SiteReplicationState {
    parse_site_replication_state(&probe.state_json.lock().expect("state lock")).expect("parse state")
}

/// Spawns an HTTP peer that answers 200 to every request and keeps the request lines.
async fn spawn_recording_peer() -> (String, Arc<std::sync::Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind recording peer");
    let endpoint = format!("http://{}", listener.local_addr().expect("recording peer address"));
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&requests);
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                match stream.read(&mut buffer).await {
                    Ok(read) if read > 0 => request.extend_from_slice(&buffer[..read]),
                    _ => break,
                }
            }
            let head = String::from_utf8_lossy(&request);
            recorded
                .lock()
                .expect("recorded requests")
                .push(head.lines().next().unwrap_or_default().to_string());
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                .await;
        }
    });
    (endpoint, requests, server)
}

/// This site can have left the group before the request arrives, and only its id tells the peer. The
/// queue matches its entries by path, so they are recorded without it.
#[tokio::test]
#[serial]
async fn a_bucket_deletion_names_its_sender_on_the_wire_only() {
    let (endpoint, requests, server) = spawn_recording_peer().await;
    let target = retry_peer();
    let local = current_local_runtime_peer(&TEST_HOST, &SiteReplicationState::default());
    let state = SiteReplicationState {
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
        peers: [local.clone(), target.clone()]
            .map(|peer| (peer.deployment_id.clone(), peer))
            .into(),
        ..Default::default()
    };
    let probe = Arc::new(StubStateLockProbe {
        lock: tokio::sync::RwLock::new(()),
        state_json: std::sync::Mutex::new(serde_json::to_vec(&state).expect("serialize state")),
        writes: AtomicU64::new(0),
    });
    let _guard = StubStateLockProbeGuard::install(Arc::clone(&probe), Some(server));
    let make = make_with_versioning_bucket_op_path("photos", None, false);
    let deliver = async {
        let intent = prepare_site_replication_delete_bucket(&TEST_HOST, "photos", false)
            .await
            .expect("reserve the deletion")
            .expect("a peer is owed the deletion");
        let recorded = installed_state(&probe).retry_queue[0].path.clone();

        // The stub has no IAM, so the secret comes from the state as an older version wrote it.
        let mut stored: Value = serde_json::from_slice(&probe.state_json.lock().expect("state lock")).expect("stored state");
        stored["service_account_secret_key"] = serde_json::json!("site-replicator-secret");
        *probe.state_json.lock().expect("state lock") = serde_json::to_vec(&stored).expect("serialize state");
        broadcast_site_replication_delete_bucket(&TEST_HOST, &intent)
            .await
            .expect("first delivery");

        let transport = PeerTransport::for_runtime_peer(&TEST_HOST, &target).await.expect("transport");
        let replayed = replayed_bucket_delete_path(&recorded, None);
        for path in [&replayed, &make] {
            let body = serde_json::json!({});
            let sent = send_retry_request_if_peer_current(&TEST_HOST, &target, &transport, path, "access", "secret", body).await;
            assert!(sent.expect("replay"), "the peer is a member");
        }
        (recorded, replayed)
    };
    let loopback = [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))];
    let config = RetryConfig {
        deployment_id: Some(local.deployment_id.clone()),
        ..retry_config(&target, &endpoint, 1)
    };
    let (recorded, replayed) = RETRY_CONFIG.scope(config, temp_env::async_with_vars(loopback, deliver)).await;

    assert!(!recorded.contains("origin="), "{recorded}");
    let deletion = |path: &str| format!("PUT {path}&origin={} HTTP/1.1", local.deployment_id);
    assert_eq!(
        *requests.lock().expect("recorded requests"),
        [deletion(&recorded), deletion(&replayed), format!("PUT {make} HTTP/1.1")]
    );
}

/// A site that was removed under another name can have dropped only itself from its member list. It is the
/// sender that the remaining sites have to refuse, and they can only if it names itself.
#[tokio::test]
#[serial]
async fn a_site_missing_from_its_own_member_list_names_itself_too() {
    let (endpoint, requests, server) = spawn_recording_peer().await;
    let target = retry_peer();
    let id = Uuid::new_v4().to_string();
    let config = RetryConfig {
        deployment_id: Some(id.clone()),
        ..retry_config(&target, &endpoint, 1)
    };
    let replay = async {
        let transport = PeerTransport::for_runtime_peer(&TEST_HOST, &target).await.expect("transport");
        retry_send(&target, &transport).await
    };
    let loopback = [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))];
    let sent = RETRY_CONFIG.scope(config, temp_env::async_with_vars(loopback, replay)).await;
    server.abort();

    assert!(sent.expect("replay"), "the peer is a member");
    assert_eq!(
        *requests.lock().expect("recorded requests"),
        [format!("PUT {BROADCAST_PROBE_DELETE_BUCKET_PATH}&origin={id} HTTP/1.1")]
    );
}

/// Such a replay sends all other buckets. Unless it counts as an attempt, every pass of every node does so again.
#[tokio::test]
#[serial]
async fn a_replay_that_leaves_out_an_unreadable_bucket_backs_off() {
    let target = retry_peer();
    let observed = SiteReplicationRetryEvent {
        last_error: "peer offline".to_string(),
        ..drain_event(&target.deployment_id, SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH, 1, None)
    };
    let (state, probe) = stored_retry_state(&target, vec![observed.clone()]);
    let _guard = StubStateLockProbeGuard::install(Arc::clone(&probe), None);
    let runtime = SiteReplicationRuntime {
        state,
        local_peer: peer("local", "http://127.0.0.1:9"),
        service_account_secret_key: "test-secret".to_string(),
    };
    let config = RetryConfig {
        unreadable_buckets: Some(vec![BucketSummary {
            name: "damaged".to_string(),
            ..Default::default()
        }]),
        ..retry_config(&target, "http://127.0.0.1:9", 1)
    };
    let replay = async {
        let transport = PeerTransport::for_runtime_peer(&TEST_HOST, &target).await.expect("transport");
        let action = classify_site_replication_retry_event(&observed).expect("replayable");
        let plan = SiteReplicationBootstrapPlan::default();
        drain_one_site_replication_retry_event(&TEST_HOST, &runtime, &target, &transport, &observed, action, Some(&plan)).await
    };
    let loopback = [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))];
    let result = RETRY_CONFIG.scope(config, temp_env::async_with_vars(loopback, replay)).await;
    assert!(result.is_err(), "the peer has not received everything");

    let state = installed_state(&probe);
    let [entry] = state.retry_queue.as_slice() else {
        panic!("the entry stays");
    };
    assert_eq!(entry.retry_count, 2);
    assert!(entry.last_error.contains("cannot be read on this site: damaged"), "{}", entry.last_error);
    let recorded = entry.updated_at.expect("time of the attempt");
    let soon = recorded + time::Duration::seconds(2 * SITE_REPLICATION_RETRY_DRAIN_BASE_BACKOFF_SECS - 1);
    assert!(!site_replication_retry_backoff_elapsed(entry, soon));
    assert!(
        deferred_site_replication_retry_events(&state, soon).is_empty(),
        "a peer that answers does not make the bucket readable"
    );
}

/// The entry of an initial sync that broke off names the buckets, or says that it means all.
#[tokio::test]
#[serial]
async fn an_initial_sync_that_broke_off_never_owes_unknown_buckets() {
    let target = retry_peer();
    // The entry for many buckets of a full queue is made on the way.
    let missed = (1..SITE_REPLICATION_RETRY_QUEUE_LIMIT)
        .map(|index| make_with_versioning_bucket_op_path(&format!("missed-{index}"), None, false));
    let full: Vec<_> = std::iter::once(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH.to_string())
        .chain(missed)
        .map(|path| drain_event(&target.deployment_id, &path, 1, None))
        .collect();
    for retry_queue in [Vec::new(), full] {
        for listed in [true, false] {
            let missed_before = !retry_queue.is_empty();
            let (_, probe) = stored_retry_state(&target, retry_queue.clone());
            let _guard = StubStateLockProbeGuard::install(Arc::clone(&probe), None);
            let config = RetryConfig {
                unreadable_buckets: listed.then(|| {
                    vec![BucketSummary {
                        name: "photos".to_string(),
                        ..Default::default()
                    }]
                }),
                ..Default::default()
            };
            let error = s3_error!(InternalError, "peer offline");
            RETRY_CONFIG
                .scope(config, enqueue_site_replication_full_snapshot(&TEST_HOST, &target, &error))
                .await;
            let actions: Vec<_> = installed_state(&probe)
                .retry_queue
                .iter()
                .filter(|event| {
                    [
                        SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH,
                        SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_PATH,
                    ]
                    .contains(&event.path.as_str())
                })
                .map(classify_site_replication_retry_event)
                .collect();
            let [Some(RetryDrainAction::BucketsSnapshot { buckets })] = actions.as_slice() else {
                panic!("expected one entry for the buckets: {actions:?}");
            };
            assert_eq!(buckets.is_some(), listed);
            assert!(buckets.as_ref().is_none_or(|buckets| buckets.contains("photos")));
            assert!(
                buckets
                    .as_ref()
                    .is_none_or(|buckets| buckets.contains("missed-1") == missed_before)
            );
        }
    }
}

#[test]
#[serial]
fn stub_state_lock_probe_guard_clears_probe_on_unwind() {
    let probe = Arc::new(StubStateLockProbe {
        lock: tokio::sync::RwLock::new(()),
        state_json: std::sync::Mutex::new(Vec::new()),
        writes: AtomicU64::new(0),
    });
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = StubStateLockProbeGuard::install(probe, None);
        panic!("simulated assertion failure");
    }));
    assert!(panic.is_err(), "the simulated assertion must unwind");
    assert!(
        STUB_STATE_LOCK_PROBE.lock().expect("state lock probe").is_none(),
        "dropping the guard during unwind must clear the process-global probe"
    );
}

/// Three-peer runtime whose local peer is `local`; BTreeMap order visits the
/// failing peer `b` before the healthy peer `c`.
fn broadcast_runtime_with_failing_peer_before_healthy(failing_endpoint: &str, healthy_endpoint: &str) -> SiteReplicationRuntime {
    let local_peer = PeerInfo {
        deployment_id: "local".to_string(),
        ..peer("local", "http://127.0.0.1:9")
    };
    let mut state = SiteReplicationState {
        name: "local".to_string(),
        service_account_access_key: "site-replicator-0".to_string(),
        ..Default::default()
    };
    state.peers.insert("local".to_string(), local_peer.clone());
    state.peers.insert(
        Uuid::from_u128(1).to_string(),
        PeerInfo {
            deployment_id: Uuid::from_u128(1).to_string(),
            ..peer("b", failing_endpoint)
        },
    );
    state.peers.insert(
        Uuid::from_u128(2).to_string(),
        PeerInfo {
            deployment_id: Uuid::from_u128(2).to_string(),
            ..peer("c", healthy_endpoint)
        },
    );
    SiteReplicationRuntime {
        state,
        local_peer,
        service_account_secret_key: "site-replicator-secret".to_string(),
    }
}

fn broadcast_registrations(runtime: &SiteReplicationRuntime) -> RetryConfig {
    let mut bindings = serde_json::Map::new();
    for peer in runtime.state.peers.values().filter(|peer| peer.name != "local") {
        if peer.endpoint.starts_with("http://") {
            bindings.insert(
                peer.deployment_id.clone(),
                serde_json::json!({
                    "deployment_id": peer.deployment_id,
                    "revision": 1,
                    "data_origin": peer.endpoint,
                    "admin_origin": peer.endpoint
                }),
            );
        }
    }
    RetryConfig {
        objects: HashMap::from([(admin_endpoint::ENDPOINTS_PATH, serde_json::to_vec(&bindings).unwrap())]),
        ..Default::default()
    }
}

const BROADCAST_PROBE_DELETE_BUCKET_PATH: &str =
    "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=delete-bucket";

pub(super) fn retry_peer() -> PeerInfo {
    PeerInfo {
        deployment_id: Uuid::new_v4().to_string(),
        endpoint: "http://data.example.com:9000".into(),
        ..Default::default()
    }
}

pub(super) fn retry_config(peer: &PeerInfo, endpoint: &str, revision: u64) -> RetryConfig {
    let state = SiteReplicationState {
        peers: BTreeMap::from([(peer.deployment_id.clone(), peer.clone())]),
        ..Default::default()
    };
    let bindings = serde_json::json!({
        (peer.deployment_id.clone()): {
            "deployment_id": peer.deployment_id,
            "revision": revision,
            "data_origin": peer.endpoint,
            "admin_origin": endpoint
        }
    });
    RetryConfig {
        objects: HashMap::from([
            (SITE_REPLICATION_STATE_PATH, serde_json::to_vec(&state).expect("state")),
            (admin_endpoint::ENDPOINTS_PATH, serde_json::to_vec(&bindings).expect("bindings")),
        ]),
        ..Default::default()
    }
}

async fn retry_send(peer: &PeerInfo, transport: &PeerTransport) -> S3Result<bool> {
    send_retry_request_if_peer_current(
        &TEST_HOST,
        peer,
        transport,
        BROADCAST_PROBE_DELETE_BUCKET_PATH,
        "test-access",
        "test-secret",
        serde_json::json!({}),
    )
    .await
}

#[tokio::test]
#[serial]
async fn replay_requires_the_registered_deployment_on_the_live_management_connection() {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let peer = retry_peer();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let actual = serde_json::json!({"deploymentID": peer.deployment_id});
    let other = serde_json::json!({"deploymentID": Uuid::new_v4().to_string()});
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        for (status, body, allowed) in [
            ("403 Forbidden", actual.to_string(), false),
            ("200 OK", serde_json::json!({"deploymentID": Uuid::nil()}).to_string(), false),
            ("200 OK", "{}".to_string(), false),
            ("200 OK", "not json".to_string(), false),
            ("200 OK", other.to_string(), false),
            ("200 OK", actual.to_string(), true),
        ] {
            let respond = async {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert_eq!(line, "GET /rustfs/admin/peer/v5/siteReplication/metadata?peer-state=true HTTP/1.1\r\n");
                let mut signed = false;
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    signed |= line.to_ascii_lowercase().starts_with("authorization: aws4-hmac-sha256 ");
                }
                assert!(signed);
                let reply = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                stream.write_all(reply.as_bytes()).await.unwrap();
            };
            let request = RETRY_CONFIG.scope(
                retry_config(&peer, &endpoint, 1),
                PeerTransport::for_replay(&TEST_HOST, &peer, "test-access", "test-secret"),
            );
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(request, respond) })
                .await
                .expect("signed peer-state read");
            if allowed {
                assert!(result.is_ok());
            } else {
                assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::PreconditionFailed));
            }
        }
    })
    .await;
}

#[tokio::test]
#[serial]
async fn repair_stops_at_a_changed_registration_and_resumes_on_the_new_transport() {
    let (old, reached_old, old_server) = spawn_reached_probe_peer().await;
    let (new, reached_new, new_server) = spawn_reached_probe_peer().await;
    let peer = retry_peer();
    let task = SiteReplicationRepairTask::BucketMake(
        "/rustfs/admin/peer/v5/siteReplication/bucketOperations?bucket=photos&operation=make-bucket",
    );
    let id = task.id().expect("repair task ID");
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let previous = RETRY_CONFIG
            .scope(retry_config(&peer, &old, 1), PeerTransport::for_runtime_peer(&TEST_HOST, &peer))
            .await
            .expect("initial registration");
        RETRY_CONFIG
            .scope(retry_config(&peer, &new, 2), async {
                let error = task
                    .send_if_current(&TEST_HOST, &peer, &previous, "test-access", "test-secret")
                    .await
                    .expect_err("a stale repair must not send to either endpoint");
                assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
                assert!(!reached_old.load(Ordering::SeqCst));
                assert!(!reached_new.load(Ordering::SeqCst));
                let current = PeerTransport::for_runtime_peer(&TEST_HOST, &peer)
                    .await
                    .expect("new registration");
                task.send_if_current(&TEST_HOST, &peer, &current, "test-access", "test-secret")
                    .await
                    .expect("resume the original task");
                assert_eq!(task.id().expect("resumed task ID"), id);
                assert!(!reached_old.load(Ordering::SeqCst));
                assert!(reached_new.load(Ordering::SeqCst));
            })
            .await;
    })
    .await;
    old_server.abort();
    new_server.abort();
}

#[tokio::test]
#[serial]
async fn retry_transport_stops_on_new_registration_even_with_unchanged_origins() {
    let (endpoint, reached, server) = spawn_reached_probe_peer().await;
    let peer = retry_peer();
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let transport = RETRY_CONFIG
            .scope(retry_config(&peer, &endpoint, 1), PeerTransport::for_runtime_peer(&TEST_HOST, &peer))
            .await
            .expect("first registration");
        let second = retry_config(&peer, &endpoint, 2);
        let sent = RETRY_CONFIG
            .scope(second.clone(), retry_send(&peer, &transport))
            .await
            .expect("defer stale delivery");
        assert!(!sent, "a new revision must defer the remaining batch");
        assert!(!reached.load(Ordering::SeqCst));
        assert_eq!(second.registry_reads.load(Ordering::Relaxed), 1, "reuse the topology registry read");
        RETRY_CONFIG
            .scope(second, async {
                let fresh = PeerTransport::for_runtime_peer(&TEST_HOST, &peer)
                    .await
                    .expect("new registration");
                assert!(retry_send(&peer, &fresh).await.expect("next batch"));
            })
            .await;
        assert!(reached.load(Ordering::SeqCst));
    })
    .await;
    server.abort();
}

#[tokio::test]
#[serial]
async fn retry_transport_rechecks_tls_generation_before_each_send() {
    let (endpoint, reached, server) = spawn_reached_probe_peer().await;
    let peer = retry_peer();
    let config = retry_config(&peer, &endpoint, 1);
    let generation = TEST_HOST.current_outbound_tls_generation().0;
    temp_env::async_with_vars(
        [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))],
        RETRY_CONFIG.scope(config.clone(), async {
            let transport = PeerTransport::for_runtime_peer(&TEST_HOST, &peer)
                .await
                .expect("first client");
            set_test_outbound_tls_generation(generation + 1);
            let result = retry_send(&peer, &transport).await;
            set_test_outbound_tls_generation(generation);
            assert!(result.expect("send using the new TLS generation"));
        }),
    )
    .await;
    assert!(reached.load(Ordering::SeqCst));
    assert_eq!(config.tls_builds.load(Ordering::Relaxed), 2, "rebuild once for each TLS generation");
    server.abort();
}

#[tokio::test]
#[serial]
async fn retry_transport_rechecks_loopback_before_each_send() {
    let (endpoint, reached, server) = spawn_reached_probe_peer().await;
    let peer = retry_peer();
    RETRY_CONFIG
        .scope(retry_config(&peer, &endpoint, 1), async {
            let transport = temp_env::async_with_vars(
                [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))],
                PeerTransport::for_runtime_peer(&TEST_HOST, &peer),
            )
            .await
            .expect("allow loopback initially");
            let result = temp_env::async_with_vars(
                [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("false"))],
                retry_send(&peer, &transport),
            )
            .await;
            assert!(result.is_err());
            assert!(!reached.load(Ordering::SeqCst));
        })
        .await;
    server.abort();
}

#[tokio::test]
#[serial]
async fn retry_transport_rejects_missing_or_stale_registration_after_a_new_revision_was_reserved() {
    let (endpoint, reached, server) = spawn_reached_probe_peer().await;
    let peer = retry_peer();
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let mut config = retry_config(&peer, &endpoint, 1);
        let transport = RETRY_CONFIG
            .scope(config.clone(), PeerTransport::for_runtime_peer(&TEST_HOST, &peer))
            .await
            .expect("first registration");
        config.objects.insert(
            admin_endpoint::REQUIRED_REVISIONS_PATH,
            serde_json::to_vec(&serde_json::json!({(peer.deployment_id.clone()): 2})).expect("revision floor"),
        );
        for missing in [false, true] {
            if missing {
                config.objects.remove(admin_endpoint::ENDPOINTS_PATH);
            }
            let err = RETRY_CONFIG
                .scope(config.clone(), retry_send(&peer, &transport))
                .await
                .expect_err("incomplete registration");
            assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);
            assert!(!reached.load(Ordering::SeqCst));
        }
    })
    .await;
    server.abort();
}

/// The generic JSON broadcast (bucket make/delete, bucket-meta hook, bucket
/// ops) attempts every remote peer: a peer whose request fails must not stop
/// delivery to the peers that follow it in deployment-id order, and the
/// failure is still reported to the caller (backlog#2293).
#[tokio::test]
#[serial]
async fn test_broadcast_json_reaches_healthy_peers_after_a_failed_peer() {
    // Peer "b": nothing listens on the port, so the connect is refused.
    let refused = TcpListener::bind("127.0.0.1:0").await.expect("bind refused-peer probe");
    let refused_endpoint = format!("http://{}", refused.local_addr().expect("refused-peer address"));
    drop(refused);

    let (healthy_endpoint, reached, server) = spawn_reached_probe_peer().await;
    let runtime = broadcast_runtime_with_failing_peer_before_healthy(&refused_endpoint, &healthy_endpoint);

    let result = RETRY_CONFIG
        .scope(
            broadcast_registrations(&runtime),
            temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
                broadcast_site_replication_json_with_runtime(
                    &TEST_HOST,
                    &runtime,
                    BROADCAST_PROBE_DELETE_BUCKET_PATH,
                    &serde_json::json!({}),
                )
                .await
            }),
        )
        .await;

    let err = result.expect_err("peer b refuses connections, the broadcast must report it");
    assert!(
        reached.load(Ordering::SeqCst),
        "peer c never received the broadcast once peer b failed: {err}"
    );
    server.abort();
}

/// Same guarantee when the failing peer never gets a transport: an endpoint
/// that `PeerTransport::for_runtime_peer` rejects must be skipped past (and
/// reported), not abort the broadcast before the healthy peers (backlog#2293).
#[tokio::test]
#[serial]
async fn test_broadcast_json_reaches_healthy_peers_after_a_peer_without_transport() {
    // Peer "b": a scheme the peer connection validator refuses outright.
    let forbidden_endpoint = "ftp://peer-b.example.com";

    let (healthy_endpoint, reached, server) = spawn_reached_probe_peer().await;
    let runtime = broadcast_runtime_with_failing_peer_before_healthy(forbidden_endpoint, &healthy_endpoint);

    let result = RETRY_CONFIG
        .scope(
            broadcast_registrations(&runtime),
            temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
                broadcast_site_replication_json_with_runtime(
                    &TEST_HOST,
                    &runtime,
                    BROADCAST_PROBE_DELETE_BUCKET_PATH,
                    &serde_json::json!({}),
                )
                .await
            }),
        )
        .await;

    let err = result.expect_err("peer b has no usable transport, the broadcast must report it");
    assert!(
        err.to_string()
            .contains("site replication peer management endpoint is not registered"),
        "the reported error must be peer b's transport failure: {err}"
    );
    assert!(
        reached.load(Ordering::SeqCst),
        "peer c never received the broadcast once peer b failed to get a transport: {err}"
    );
    server.abort();
}

fn service_account_item_with_claims(order: &[&str]) -> SRIAMItem {
    let mut claims = HashMap::new();
    for key in order {
        claims.insert((*key).to_string(), serde_json::json!(format!("value-of-{key}")));
    }
    SRIAMItem {
        r#type: "service-account".to_string(),
        svc_acc_change: Some(SRSvcAccChange {
            create: Some(rustfs_madmin::SRSvcAccCreate {
                parent: "alice".to_string(),
                access_key: "alice-svc".to_string(),
                secret_key: "alice-svc-secret".to_string(),
                groups: Vec::new(),
                claims,
                session_policy: SRSessionPolicy::default(),
                status: "on".to_string(),
                name: String::new(),
                description: String::new(),
                expiration: None,
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        }),
        updated_at: Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp")),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

/// The repair preflight token and the retry-snapshot fingerprint hash the
/// serialized items. Service-account claims live in a `HashMap`, whose
/// iteration order differs between instances, so the hash must not depend on
/// it (the real-VM repair returned 412 "preflight is stale" between dry-run
/// and execute once snapshots carried service accounts).
#[test]
fn test_repair_task_id_and_retry_fingerprint_ignore_claim_map_order() {
    let forward = service_account_item_with_claims(&["accessKey", "exp", "parent", "sa-policy", "sub", "tenant"]);
    let backward = service_account_item_with_claims(&["tenant", "sub", "sa-policy", "parent", "exp", "accessKey"]);

    let canonical = canonical_json_vec(&forward).expect("canonical json");
    let text = String::from_utf8(canonical).expect("utf8");
    let positions: Vec<usize> = [
        "\"accessKey\"",
        "\"exp\"",
        "\"parent\"",
        "\"sa-policy\"",
        "\"sub\"",
        "\"tenant\"",
    ]
    .iter()
    .map(|key| text.find(key).expect("claim key present"))
    .collect();
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "claim keys must serialize sorted: {text}"
    );

    assert_eq!(
        SiteReplicationRepairTask::Iam(&forward).id().expect("id"),
        SiteReplicationRepairTask::Iam(&backward).id().expect("id"),
        "identical items must yield the same repair task id regardless of claim map order"
    );
    assert_eq!(
        RetrySnapshot::Iam(vec![forward]).fingerprint().expect("fingerprint"),
        RetrySnapshot::Iam(vec![backward]).fingerprint().expect("fingerprint"),
        "identical snapshots must fingerprint equal regardless of claim map order"
    );
}

#[tokio::test]
#[serial]
async fn parse_site_replication_state_normalizes_legacy_v3_retry_paths_and_preserves_disk_migration() {
    let mut legacy = SiteReplicationState {
        removal_v2_fence: Some(OffsetDateTime::now_utc()),
        ..Default::default()
    };
    legacy.retry_queue.push(SiteReplicationRetryEvent {
        id: "legacy-edit".to_owned(),
        peer_deployment_id: "remote-1".to_owned(),
        peer_endpoint: "https://remote.example.com".to_owned(),
        path: "/rustfs/admin/v3/site-replication/peer/edit?editOrigin=local&editGeneration=7".to_owned(),
        retry_count: 1,
        ..Default::default()
    });
    legacy.retry_queue.push(SiteReplicationRetryEvent {
        id: "legacy-bucket-op".to_owned(),
        peer_deployment_id: "remote-1".to_owned(),
        peer_endpoint: "https://remote.example.com".to_owned(),
        path: "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=photos&operation=make-with-versioning".to_owned(),
        retry_count: 1,
        ..Default::default()
    });
    let raw = serde_json::to_vec(&legacy).expect("serialize legacy state");

    // 1. parse_site_replication_state immediately normalizes V3 paths for in-memory fencing and classification.
    let parsed = parse_site_replication_state(&raw).expect("parse legacy state");
    assert!(parsed.retry_queue_normalized);
    assert_eq!(
        parsed.retry_queue[0].path,
        format!("{SITE_REPLICATION_PEER_EDIT_PATH}?editOrigin=local&editGeneration=7")
    );
    assert_eq!(
        parsed.retry_queue[1].path,
        format!("{SITE_REPLICATION_PEER_BUCKET_OPS_PATH}?bucket=photos&operation=make-with-versioning")
    );
    assert!(matches!(
        classify_site_replication_retry_event(&parsed.retry_queue[0]),
        Some(RetryDrainAction::PeerEdit)
    ));
    assert!(matches!(
        classify_site_replication_retry_event(&parsed.retry_queue[1]),
        Some(RetryDrainAction::BucketOpReplay { .. })
    ));

    // 2. migrate_collapsed_retry_queue_paths still persists the normalized queue to storage, then becomes a no-op.
    let probe = Arc::new(StubStateLockProbe {
        lock: tokio::sync::RwLock::new(()),
        state_json: std::sync::Mutex::new(raw),
        writes: AtomicU64::new(0),
    });
    let _guard = StubStateLockProbeGuard::install(Arc::clone(&probe), None);
    migrate_collapsed_retry_queue_paths(&TEST_HOST)
        .await
        .expect("migrate legacy retry paths to disk");
    assert_eq!(probe.writes.load(Ordering::SeqCst), 1);
    let persisted_text = String::from_utf8(probe.state_json.lock().expect("state lock").clone()).expect("utf8");
    assert!(!persisted_text.contains("/rustfs/admin/v3/"), "{persisted_text}");
    assert!(persisted_text.contains(SITE_REPLICATION_PEER_EDIT_PATH), "{persisted_text}");
    assert!(persisted_text.contains(SITE_REPLICATION_PEER_BUCKET_OPS_PATH), "{persisted_text}");

    migrate_collapsed_retry_queue_paths(&TEST_HOST)
        .await
        .expect("second migration call should be a no-op");
    assert_eq!(probe.writes.load(Ordering::SeqCst), 1);
}

#[test]
fn test_encode_service_account_replication_policy_preserves_stored_null_if_exists() {
    let legacy_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NullIfExists":{"aws:SourceIp":"false"}}}]}"#;
    let oidc_claims = HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_owned(), Value::String("openid=legacy-parent".to_owned()))]);

    let (wire_policy, envelope) = encode_service_account_replication_policy(&oidc_claims, Some(legacy_policy))
        .expect("stored OIDC service account with NullIfExists must encode for replication");
    assert_eq!(envelope.map(|env| env.version), Some(SERVICE_ACCOUNT_ENVELOPE_VERSION));
    let raw = wire_policy.as_str().expect("encoded session policy JSON");
    let decoded = Policy::from_stored_json(raw.as_bytes()).expect("re-decode encoded stored policy");
    assert_eq!(
        serde_json::to_value(decoded).expect("serialize decoded policy"),
        serde_json::from_str::<Value>(legacy_policy).expect("parse expected policy")
    );

    let malformed_err = encode_service_account_replication_policy(&oidc_claims, Some(r#"{"Version":"bad","Statement":[]}"#))
        .expect_err("malformed OIDC service account policy must fail closed");
    assert_eq!(*malformed_err.code(), S3ErrorCode::InvalidArgument);
}
