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

use super::config::{FtpsConfig, FtpsInitError};
use super::driver::FtpsDriver;
use crate::common::client::s3::StorageBackend;
use crate::common::session::{Protocol, ProtocolPrincipal, SessionContext, is_temporary_credential};
use crate::constants::paths::ROOT_PATH;
use libunftp::options::FtpsRequired;
use rustfs_config::{DEFAULT_TLS_RELOAD_ENABLE, DEFAULT_TLS_RELOAD_INTERVAL, ENV_TLS_RELOAD_ENABLE, ENV_TLS_RELOAD_INTERVAL};
use rustfs_tls_runtime::{ReloadableServerCertResolver, TlsReloadOptions, spawn_server_cert_reload_loop};
use rustfs_utils::MaskedAccessKey;
use std::fmt::{Debug, Display, Formatter};
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::sync::broadcast;
use tokio::sync::watch;
use tracing::{debug, error, info, warn};
use unftp_core::auth::{
    AuthenticationError, Authenticator, Credentials, Principal, UserDetail, UserDetailError, UserDetailProvider,
};

const LOG_COMPONENT_PROTOCOLS: &str = "protocols";
const LOG_SUBSYSTEM_FTPS_SERVER: &str = "ftps_server";
const LOG_SUBSYSTEM_FTPS_AUTH: &str = "ftps_auth";
const EVENT_FTPS_SERVER_STATE: &str = "ftps_server_state";
const EVENT_FTPS_TLS_STATE: &str = "ftps_tls_state";
const EVENT_FTPS_CONFIG_STATE: &str = "ftps_config_state";
const EVENT_FTPS_RUNTIME_STATE: &str = "ftps_runtime_state";
const EVENT_FTPS_AUTH_STATE: &str = "ftps_auth_state";

/// FTPS user implementation
#[derive(Debug, Clone)]
pub struct FtpsUser {
    /// Username for the FTP session
    pub username: String,
    /// User's display name
    pub name: Option<String>,
    /// Session context for this user
    pub session_context: SessionContext,
}

impl UserDetail for FtpsUser {
    fn home(&self) -> Option<&Path> {
        Some(Path::new(ROOT_PATH))
    }
}

impl Display for FtpsUser {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match &self.name {
            Some(display_name) => write!(f, "FtpsUser({} - {})", self.username, display_name),
            None => write!(f, "FtpsUser({})", self.username),
        }
    }
}

/// FTPS server implementation
pub struct FtpsServer<S> {
    /// Server configuration
    config: FtpsConfig,
    /// S3 storage backend
    storage: S,
}

impl<S> FtpsServer<S>
where
    S: StorageBackend + Clone + Send + Sync + 'static + Debug,
{
    fn tls_reload_options() -> TlsReloadOptions {
        TlsReloadOptions {
            enabled: rustfs_utils::get_env_bool(ENV_TLS_RELOAD_ENABLE, DEFAULT_TLS_RELOAD_ENABLE),
            interval: Duration::from_secs(rustfs_utils::get_env_u64(ENV_TLS_RELOAD_INTERVAL, DEFAULT_TLS_RELOAD_INTERVAL).max(5)),
            ..TlsReloadOptions::default()
        }
    }

    /// Create a new FTPS server
    pub async fn new(config: FtpsConfig, storage: S) -> Result<Self, FtpsInitError> {
        config.validate().await?;
        Ok(Self { config, storage })
    }

    /// Start the FTPS server
    ///
    /// This method binds the listener first to ensure the port is available,
    /// then spawns the server loop in a background task.
    pub async fn start(&self, shutdown_rx: broadcast::Receiver<()>) -> Result<(), FtpsInitError> {
        let authenticator: Arc<dyn Authenticator + Send + Sync> = Arc::new(ConnectionAuthenticator {
            require_data_tls: self.config.tls_enabled && (self.config.ftps_required || self.config.ca_file.is_some()),
        });
        let user_detail_provider: Arc<dyn UserDetailProvider<User = FtpsUser> + Send + Sync> =
            Arc::new(ConnectionUserDetailProvider);
        self.start_with_auth(shutdown_rx, authenticator, user_detail_provider).await
    }

    async fn start_with_auth(
        &self,
        mut shutdown_rx: broadcast::Receiver<()>,
        authenticator: Arc<dyn Authenticator + Send + Sync>,
        user_detail_provider: Arc<dyn UserDetailProvider<User = FtpsUser> + Send + Sync>,
    ) -> Result<(), FtpsInitError> {
        info!(
            event = EVENT_FTPS_SERVER_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
            state = "starting",
            bind_addr = %self.config.bind_addr,
            tls_enabled = self.config.tls_enabled,
            ftps_required = self.config.ftps_required,
            "FTPS server starting"
        );
        if self.config.tls_enabled && self.config.cert_dir.is_some() {
            rustfs_tls_runtime::ensure_crypto_provider().map_err(|err| FtpsInitError::InvalidConfig(err.to_string()))?;
        }
        let (reload_shutdown_tx, reload_shutdown_rx) = watch::channel(false);

        let storage_clone = self.storage.clone();
        let mut server_builder = libunftp::ServerBuilder::with_user_detail_provider(
            Box::new(move || FtpsDriver::new(storage_clone.clone())),
            user_detail_provider,
        )
        .authenticator(authenticator);

        // Configure passive ports for data connections
        if let Some(passive_ports) = &self.config.passive_ports {
            let range = self.config.parse_passive_ports()?;
            debug!(
                event = EVENT_FTPS_CONFIG_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                state = "passive_ports_configured",
                passive_ports = %passive_ports,
                passive_port_range = ?range,
                "FTPS passive ports configured"
            );
            server_builder = server_builder.passive_ports(range);
        } else {
            warn!(
                event = EVENT_FTPS_CONFIG_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                result = "system_assigned_passive_ports",
                "FTPS passive ports defaulted"
            );
        }

        // Configure external IP address for passive mode
        if let Some(ref external_ip) = self.config.external_ip {
            debug!(
                event = EVENT_FTPS_CONFIG_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                state = "external_ip_configured",
                external_ip = %external_ip,
                "FTPS external IP configured"
            );
            server_builder = server_builder.passive_host(external_ip.as_str());
        }

        // Data connections are passive only. Active mode (PORT) makes the server open
        // an outbound TCP connection to a client-supplied IPv4 address before peer
        // validation runs; keep libunftp's PassiveOnly default explicit here.
        use libunftp::options::ActivePassiveMode;
        server_builder = server_builder.active_passive_mode(ActivePassiveMode::PassiveOnly);
        debug!(
            event = EVENT_FTPS_CONFIG_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
            state = "active_passive_mode_configured",
            mode = "passive_only",
            "FTPS active/passive mode configured"
        );

        // Configure FTPS / TLS
        if self.config.tls_enabled {
            if let Some(cert_dir) = &self.config.cert_dir {
                debug!(
                    event = EVENT_FTPS_TLS_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                    state = "enabled",
                    cert_dir = %cert_dir,
                    "FTPS TLS enabled"
                );

                let resolver = ReloadableServerCertResolver::load_from_directory(cert_dir)
                    .map_err(|e| FtpsInitError::InvalidConfig(format!("Failed to create certificate resolver: {}", e)))?;
                let _reload_task = spawn_server_cert_reload_loop(
                    "ftps",
                    resolver.clone(),
                    Self::tls_reload_options(),
                    reload_shutdown_rx.clone(),
                );

                let server_config = crate::common::tls::server_config(resolver, self.config.ca_file.as_deref())
                    .map_err(|error| FtpsInitError::InvalidConfig(format!("Invalid client CA configuration: {error}")))?;

                // libunftp replaces the cache with per-control-connection storage so TLS 1.3
                // tickets can be reused by successive protected data connections.
                server_builder = server_builder.ftps_manual::<std::path::PathBuf>(Arc::new(server_config));

                if self.config.ftps_required || self.config.ca_file.is_some() {
                    debug!(
                        event = EVENT_FTPS_TLS_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                        state = "required",
                        "FTPS TLS required"
                    );
                    server_builder = server_builder.ftps_required(FtpsRequired::All, FtpsRequired::All);
                }
            } else if self.config.ftps_required || self.config.ca_file.is_some() {
                return Err(FtpsInitError::InvalidConfig(
                    "FTPS required but certificate directory not provided".into(),
                ));
            }
        } else {
            info!(
                event = EVENT_FTPS_TLS_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                state = "disabled",
                mode = "plain_ftp",
                "FTPS TLS disabled"
            );
        }

        // Build the server instance
        let server = server_builder.build().map_err(FtpsInitError::Server)?;

        // libunftp's listen() binds to the address and runs the loop
        let bind_addr = self.config.bind_addr.to_string();
        let mut server_handle = tokio::spawn(async move {
            if let Err(e) = server.listen(bind_addr).await {
                error!(
                    event = EVENT_FTPS_RUNTIME_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                    result = "runtime_error",
                    error = %e,
                    "ftps runtime state changed"
                );
                return Err(FtpsInitError::Server(e));
            }
            Ok(())
        });

        // Wait for shutdown signal or server failure
        tokio::select! {
            result = &mut server_handle => {
                let _ = reload_shutdown_tx.send(true);
                match result {
                    Ok(Ok(())) => {
                        debug!(
                            event = EVENT_FTPS_SERVER_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            state = "stopped",
                            result = "ok",
                            "FTPS server stopped"
                        );
                        Ok(())
                    }
                    Ok(Err(e)) => {
                        error!(
                            event = EVENT_FTPS_RUNTIME_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            result = "internal_error",
                            error = %e,
                            "ftps runtime state changed"
                        );
                        Err(e)
                    }
                    Err(e) => {
                        error!(
                            event = EVENT_FTPS_RUNTIME_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            result = "task_failed",
                            error = %e,
                            "ftps runtime state changed"
                        );
                        Err(FtpsInitError::Bind(std::io::Error::other(e.to_string())))
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                info!(
                    event = EVENT_FTPS_SERVER_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                    state = "shutdown_requested",
                    "FTPS shutdown requested"
                );
                let _ = reload_shutdown_tx.send(true);
                // Abort the listener task and await it so the bound socket is
                // dropped before shutdown is reported as complete.
                server_handle.abort();
                match server_handle.await {
                    Ok(Ok(())) => {
                        debug!(
                            event = EVENT_FTPS_SERVER_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            state = "stopped",
                            result = "ok",
                            "FTPS server stopped"
                        );
                        Ok(())
                    }
                    Ok(Err(e)) => {
                        error!(
                            event = EVENT_FTPS_RUNTIME_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            result = "internal_error",
                            error = %e,
                            "ftps runtime state changed"
                        );
                        Err(e)
                    }
                    Err(e) if e.is_cancelled() => {
                        debug!(
                            event = EVENT_FTPS_SERVER_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            state = "stopped",
                            result = "aborted",
                            "FTPS server stopped"
                        );
                        Ok(())
                    }
                    Err(e) => {
                        error!(
                            event = EVENT_FTPS_RUNTIME_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_FTPS_SERVER,
                            result = "task_failed",
                            error = %e,
                            "ftps runtime state changed"
                        );
                        Err(FtpsInitError::Bind(std::io::Error::other(e.to_string())))
                    }
                }
            }
        }
    }

    /// Get server configuration
    pub fn config(&self) -> &FtpsConfig {
        &self.config
    }

    /// Get storage backend
    pub fn storage(&self) -> &S {
        &self.storage
    }
}

/// FTPS user detail provider implementation
#[derive(Debug)]
pub struct FtpsUserDetailProvider;

impl FtpsUserDetailProvider {
    async fn provide_user_detail_with_context(
        &self,
        username: &str,
        source_ip: IpAddr,
        secure_transport: bool,
    ) -> Result<FtpsUser, UserDetailError> {
        use rustfs_iam::get;
        let masked_username = MaskedAccessKey(username);

        // Access IAM system
        let iam_sys = get().map_err(|e| {
            error!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "iam_unavailable",
                phase = "user_detail",
                error = %e,
                "FTPS user-detail IAM unavailable"
            );
            UserDetailError::ImplPropagated("Internal authentication service unavailable".to_string(), Some(Box::new(e)))
        })?;

        let (user_identity, _is_valid) = iam_sys.check_key(username).await.map_err(|e| {
            error!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "check_key_failed",
                phase = "user_detail",
                username = %masked_username,
                error = %e,
                "FTPS user-detail key check failed"
            );
            UserDetailError::ImplPropagated("Authentication verification failed".to_string(), Some(Box::new(e)))
        })?;

        let identity = user_identity.ok_or_else(|| {
            error!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "identity_missing",
                phase = "user_detail",
                username = %masked_username,
                "FTPS user-detail identity missing"
            );
            UserDetailError::UserNotFound {
                username: username.to_string(),
            }
        })?;

        let mut session_context =
            SessionContext::new(ProtocolPrincipal::new(Arc::new(identity.clone())), Protocol::Ftps, source_ip);
        session_context.secure_transport = secure_transport;

        let ftps_user = FtpsUser {
            username: username.to_string(),
            name: identity.credentials.name,
            session_context,
        };

        Ok(ftps_user)
    }
}

#[async_trait::async_trait]
impl UserDetailProvider for FtpsUserDetailProvider {
    type User = FtpsUser;

    async fn provide_user_detail(&self, principal: &Principal) -> Result<Self::User, UserDetailError> {
        self.provide_user_detail_with_context(&principal.username, IpAddr::V4(Ipv4Addr::UNSPECIFIED), false)
            .await
    }
}

// libunftp passes only Principal between authentication and user construction.
// Encode the verified connection attributes in that private handoff so concurrent
// logins for the same account cannot overwrite each other's source address.
#[derive(Debug)]
struct ConnectionAuthenticator {
    require_data_tls: bool,
}

#[async_trait::async_trait]
impl Authenticator for ConnectionAuthenticator {
    async fn authenticate(&self, username: &str, creds: &Credentials) -> Result<Principal, AuthenticationError> {
        let principal = FtpsAuthenticator::new().authenticate(username, creds).await?;
        let secure =
            self.require_data_tls && matches!(creds.command_channel_security, unftp_core::auth::ChannelEncryptionState::Tls);
        let username = serde_json::to_string(&(principal.username, creds.source_ip, secure)).map_err(|error| {
            AuthenticationError::ImplPropagated("Connection context unavailable".to_owned(), Some(Box::new(error)))
        })?;
        Ok(Principal { username })
    }
}

#[derive(Debug)]
struct ConnectionUserDetailProvider;

#[async_trait::async_trait]
impl UserDetailProvider for ConnectionUserDetailProvider {
    type User = FtpsUser;

    async fn provide_user_detail(&self, principal: &Principal) -> Result<Self::User, UserDetailError> {
        let (username, source_ip, secure_transport): (String, IpAddr, bool) = serde_json::from_str(&principal.username)
            .map_err(|error| UserDetailError::with_source("Invalid connection context", error))?;
        FtpsUserDetailProvider
            .provide_user_detail_with_context(&username, source_ip, secure_transport)
            .await
    }
}

/// FTPS authenticator implementation
#[derive(Debug, Default)]
pub struct FtpsAuthenticator;

impl FtpsAuthenticator {
    /// Create a new FTPS authenticator
    pub fn new() -> Self {
        Self
    }
}

#[async_trait::async_trait]
impl Authenticator for FtpsAuthenticator {
    /// Authenticate FTP user against RustFS IAM system
    async fn authenticate(&self, username: &str, creds: &Credentials) -> Result<Principal, AuthenticationError> {
        use rustfs_credentials::Credentials as S3Credentials;
        use rustfs_iam::get;
        let masked_username = MaskedAccessKey(username);

        // Access IAM system
        let iam_sys = get().map_err(|e| {
            error!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "iam_unavailable",
                phase = "authenticate",
                error = %e,
                "FTPS auth IAM unavailable"
            );
            AuthenticationError::ImplPropagated("Internal authentication service unavailable".to_string(), Some(Box::new(e)))
        })?;

        let s3_creds = S3Credentials {
            access_key: username.to_string(),
            secret_key: creds.password.clone().unwrap_or_default(),
            session_token: String::new(),
            expiration: None,
            status: String::new(),
            parent_user: String::new(),
            groups: None,
            claims: None,
            name: None,
            description: None,
        };

        let (user_identity, is_valid) = iam_sys.check_key(&s3_creds.access_key).await.map_err(|e| {
            error!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "check_key_failed",
                phase = "authenticate",
                username = %masked_username,
                error = %e,
                "FTPS auth key check failed"
            );
            AuthenticationError::ImplPropagated("Authentication verification failed".to_string(), Some(Box::new(e)))
        })?;

        if !is_valid {
            warn!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "invalid_access_key",
                phase = "authenticate",
                username = %masked_username,
                "FTPS auth rejected access key"
            );
            return Err(AuthenticationError::BadUser);
        }

        let identity = user_identity.ok_or_else(|| {
            error!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "identity_missing",
                phase = "authenticate",
                username = %masked_username,
                "FTPS auth identity missing"
            );
            AuthenticationError::BadUser
        })?;

        if is_temporary_credential(&identity.credentials) {
            warn!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "temporary_credential_rejected",
                phase = "authenticate",
                username = %masked_username,
                "FTPS auth rejected temporary credential"
            );
            return Err(AuthenticationError::BadUser);
        }

        // Constant-time secret comparison to prevent timing side-channel
        // attacks. Same primitive used by the SFTP handler and rustfs/src/auth.rs.
        let secret_matches: bool = identity
            .credentials
            .secret_key
            .as_bytes()
            .ct_eq(s3_creds.secret_key.as_bytes())
            .into();
        if !secret_matches {
            warn!(
                event = EVENT_FTPS_AUTH_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
                result = "invalid_secret_key",
                phase = "authenticate",
                username = %masked_username,
                "FTPS auth rejected secret key"
            );
            return Err(AuthenticationError::BadPassword);
        }

        debug!(
            event = EVENT_FTPS_AUTH_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_FTPS_AUTH,
            result = "authenticated",
            phase = "authenticate",
            username = %masked_username,
            "FTPS auth accepted"
        );
        Ok(Principal {
            username: username.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::dummy_storage::DummyBackend;
    use crate::common::session::test_session;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[derive(Debug)]
    struct AllowAllTestAuth;

    #[async_trait::async_trait]
    impl Authenticator for AllowAllTestAuth {
        async fn authenticate(&self, username: &str, _creds: &Credentials) -> Result<Principal, AuthenticationError> {
            Ok(Principal {
                username: username.to_string(),
            })
        }
    }

    #[derive(Debug)]
    struct TestUserProvider;

    #[async_trait::async_trait]
    impl UserDetailProvider for TestUserProvider {
        type User = FtpsUser;

        async fn provide_user_detail(&self, principal: &Principal) -> Result<Self::User, UserDetailError> {
            Ok(FtpsUser {
                username: principal.username.clone(),
                name: None,
                session_context: test_session(Protocol::Ftps),
            })
        }
    }

    async fn read_reply(read: &mut tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>) -> String {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), read.read_line(&mut line))
            .await
            .expect("FTP reply timeout")
            .expect("read FTP reply");
        line
    }

    #[tokio::test]
    async fn ftps_server_rejects_port_with_502_without_connecting_and_allows_pasv() {
        let reservation = TcpListener::bind("127.0.0.1:0").await.expect("reserve FTP port");
        let bind_addr = reservation.local_addr().expect("FTP addr");
        drop(reservation);

        let probe_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind probe listener");
        let probe_port = probe_listener.local_addr().expect("probe addr").port();

        let server = FtpsServer::new(
            FtpsConfig {
                bind_addr,
                tls_enabled: false,
                ftps_required: false,
                ..Default::default()
            },
            DummyBackend::new(),
        )
        .await
        .expect("create FTPS server");

        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let server_task = tokio::spawn(async move {
            server
                .start_with_auth(shutdown_rx, Arc::new(AllowAllTestAuth), Arc::new(TestUserProvider))
                .await
        });

        let stream = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match TcpStream::connect(bind_addr).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .expect("FTP listener ready");

        let (read, mut write) = stream.into_split();
        let mut read = tokio::io::BufReader::new(read);

        assert!(read_reply(&mut read).await.starts_with("220"));
        for (cmd, expected) in [("USER test-user\r\n", "331"), ("PASS test-secret\r\n", "230")] {
            write.write_all(cmd.as_bytes()).await.expect("send login command");
            let reply = read_reply(&mut read).await;
            assert!(reply.starts_with(expected), "unexpected login reply: {reply}");
        }

        let port_cmd = format!("PORT 127,0,0,1,{},{}\r\n", probe_port >> 8, probe_port & 0xff);
        write.write_all(port_cmd.as_bytes()).await.expect("send PORT");
        let port_reply = read_reply(&mut read).await;
        assert!(
            port_reply.starts_with("502"),
            "PORT must be rejected with 502 in passive-only mode: {port_reply}"
        );

        let probe_attempt = tokio::time::timeout(Duration::from_millis(150), probe_listener.accept()).await;
        assert!(
            probe_attempt.is_err(),
            "server must not open any outbound TCP connection on rejected PORT"
        );

        write.write_all(b"PASV\r\n").await.expect("send PASV");
        let pasv_reply = read_reply(&mut read).await;
        assert!(pasv_reply.starts_with("227"), "PASV must remain supported: {pasv_reply}");

        write.write_all(b"QUIT\r\n").await.expect("send QUIT");
        assert!(read_reply(&mut read).await.starts_with("221"));

        shutdown_tx.send(()).expect("signal shutdown");
        server_task.await.expect("server task").expect("clean server exit");
    }

    #[tokio::test]
    async fn ftps_shutdown_releases_listener_bind() {
        let reservation = TcpListener::bind("127.0.0.1:0").await.expect("reserve FTP port");
        let bind_addr = reservation.local_addr().expect("FTP addr");
        drop(reservation);

        let server = FtpsServer::new(
            FtpsConfig {
                bind_addr,
                tls_enabled: false,
                ftps_required: false,
                ..Default::default()
            },
            DummyBackend::new(),
        )
        .await
        .expect("create FTPS server");

        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let server_task = tokio::spawn(async move {
            server
                .start_with_auth(shutdown_rx, Arc::new(AllowAllTestAuth), Arc::new(TestUserProvider))
                .await
        });

        let stream = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match TcpStream::connect(bind_addr).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .expect("FTP listener ready");
        drop(stream);

        shutdown_tx.send(()).expect("signal shutdown");
        tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server shutdown timeout")
            .expect("server task")
            .expect("clean server exit");

        let rebound = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match TcpListener::bind(bind_addr).await {
                    Ok(listener) => break listener,
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .expect("listener port must be released after shutdown");
        drop(rebound);
    }

    #[tokio::test]
    async fn connection_user_detail_provider_rejects_malformed_context_without_panicking() {
        let provider = ConnectionUserDetailProvider;
        let err = provider
            .provide_user_detail(&Principal {
                username: "not-valid-connection-context".to_string(),
            })
            .await
            .expect_err("malformed connection context must fail closed");
        assert!(matches!(err, UserDetailError::ImplPropagated(_, _)), "unexpected error: {err:?}");
    }
}
