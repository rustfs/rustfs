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

use crate::{
    config::Config,
    server::{BoundHttpListener, ListenerRole, ServiceState, ServiceStateManager, ShutdownHandle},
    startup_runtime_sources,
    storage_api::server::http::ServerContextSlot,
    storage_api::startup::runtime_sources::InstanceContext,
};
use futures::FutureExt as _;
use rustfs_common::GlobalReadiness;
use rustfs_utils::net::parse_and_resolve_address;
use std::{
    io::{Error, ErrorKind, Result},
    net::SocketAddr,
    path::Path,
    sync::Arc,
    thread,
    time::Duration,
};
use tempfile::TempDir;
use tracing::{debug, error, info, warn};

const LOG_COMPONENT_MAIN: &str = "main";
const LOG_SUBSYSTEM_STARTUP: &str = "startup";
const LOG_SUBSYSTEM_AUTH: &str = "auth";
const EVENT_DEFAULT_CREDENTIALS_DETECTED: &str = "default_credentials_detected";
const EVENT_SERVER_CONFIG_SANITIZED: &str = "server_config_sanitized";
const EVENT_SERVER_STARTING: &str = "server_starting";
const EVENT_ACTION_CREDENTIALS_INITIALIZED: &str = "action_credentials_initialized";
const EVENT_ACTION_CREDENTIALS_INITIALIZATION_FAILED: &str = "action_credentials_initialization_failed";
const EVENT_RPC_SECRET_FILE_LOADED: &str = "rpc_secret_file_loaded";
const EVENT_RPC_SECRET_ENV_IGNORED: &str = "rpc_secret_env_ignored";
const EVENT_RPC_SECRET_FILE_REJECTED: &str = "rpc_secret_file_rejected";
const DEFAULT_CREDENTIALS_WARNING_MESSAGE: &str = "Detected default root credentials; set RUSTFS_ACCESS_KEY and RUSTFS_SECRET_KEY to non-default values for production deployments";

pub(crate) struct StartupListenContext {
    pub(crate) readiness: Arc<GlobalReadiness>,
    pub(crate) server_addr: SocketAddr,
    pub(crate) server_address: String,
}

pub(crate) struct EmbeddedStartupListenContext {
    pub(crate) readiness: Arc<GlobalReadiness>,
    pub(crate) server_addr: SocketAddr,
    pub(crate) server_address: String,
}

pub(crate) struct EmbeddedStartupConfig {
    pub(crate) config: Config,
    pub(crate) identity: EmbeddedServerIdentity,
    pub(crate) temp_dir_guard: Option<TempDir>,
}

pub(crate) struct EmbeddedServerIdentity {
    pub(crate) access_key: String,
    pub(crate) secret_key: String,
    pub(crate) region: String,
}

pub(crate) struct BoundHttpServers {
    data: (Config, BoundHttpListener),
    management: Option<(Config, BoundHttpListener)>,
}

pub(crate) struct StartedHttpServers {
    pub(crate) data: (ShutdownHandle, SocketAddr),
    pub(crate) management: Option<(ShutdownHandle, SocketAddr)>,
}

pub(crate) struct StartupHttpServers {
    pub(crate) state_manager: Arc<ServiceStateManager>,
    pub(crate) s3_shutdown_tx: Option<ShutdownHandle>,
    pub(crate) console_shutdown_tx: Option<ShutdownHandle>,
}

/// cuObject S3-over-RDMA servers live for the process lifetime; they stop with it.
#[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
async fn init_cuobject_servers() -> Result<()> {
    crate::app::object::cuobject::init_cuobject_service().await?;
    // Bucket engines move data over the same NIXL server only when the external
    // S3-over-RDMA surface (`RUSTFS_NIXL_ENABLE`) is enabled.
    #[cfg(feature = "nixl")]
    if crate::app::object::cuobject::s3_rdma_service_running()
        && let Some(server) = crate::storage_api::startup::storage::nixl_server()
    {
        crate::bucket_engine::rdma::set_server(server, crate::app::object::cuobject::s3_rdma_chunk_permits());
    }
    Ok(())
}

#[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
async fn init_cuobject_servers() -> Result<()> {
    Ok(())
}

pub(crate) async fn init_startup_listen_context(
    config: &Config,
    instance_ctx: &Arc<InstanceContext>,
) -> Result<StartupListenContext> {
    crate::config::refuse_retired_s3_stack_selector()?;
    crate::server::init_console_prefix()?;
    log_sanitized_server_config(config);
    let readiness = Arc::new(GlobalReadiness::new());

    if let Some(region_str) = &config.region {
        let (region, additional_regions) = parse_region_list(region_str)?;
        startup_runtime_sources::publish_region(instance_ctx, region, additional_regions);
    }

    let server_addr = parse_and_resolve_address(config.address.as_str()).map_err(Error::other)?;
    validate_console_listener_address(config, server_addr)?;
    let server_port = server_addr.port();
    let server_address = server_addr.to_string();

    if config.is_using_default_credentials() {
        warn!(
            target: "rustfs::main::run",
            event = EVENT_DEFAULT_CREDENTIALS_DETECTED,
            component = LOG_COMPONENT_MAIN,
            subsystem = LOG_SUBSYSTEM_AUTH,
            warning = DEFAULT_CREDENTIALS_WARNING_MESSAGE,
            "{DEFAULT_CREDENTIALS_WARNING_MESSAGE}"
        );
    }

    info!(
        target: "rustfs::main::run",
        event = EVENT_SERVER_STARTING,
        component = LOG_COMPONENT_MAIN,
        subsystem = LOG_SUBSYSTEM_STARTUP,
        server_address = %server_address,
        ip = %server_addr.ip(),
        port = %server_port,
        version = %crate::version::get_version(),
        "Starting RustFS server"
    );

    // Before the root credentials are published: a rejected RPC secret file
    // stops the start with no credentials published and no RPC secret stored.
    init_startup_rpc_secrets()?;
    init_startup_action_credentials(config)?;
    startup_runtime_sources::publish_server_port(server_port);
    startup_runtime_sources::publish_server_addr(&config.address).await;

    Ok(StartupListenContext {
        readiness,
        server_addr,
        server_address,
    })
}

pub(crate) async fn prepare_embedded_startup_config(
    address: String,
    access_key: String,
    secret_key: String,
    mut volumes: Vec<String>,
    region: String,
) -> Result<EmbeddedStartupConfig> {
    Config::validate_root_credentials(&access_key, &secret_key)?;
    let mut temp_dir_guard = None;
    if volumes.is_empty() {
        let dir = tempfile::tempdir().map_err(|err| Error::other(format!("failed to create temp dir: {err}")))?;
        volumes.push(dir.path().display().to_string());
        temp_dir_guard = Some(dir);
    }

    for volume in &volumes {
        let path = Path::new(volume);
        if !path.exists() {
            tokio::fs::create_dir_all(path)
                .await
                .map_err(|err| Error::other(format!("failed to create volume dir {volume}: {err}")))?;
        }
    }

    let mut config = Config::new(&address, volumes);
    config.access_key = access_key.clone();
    config.secret_key = secret_key.clone();
    config.region = Some(region.clone());
    config.console_enable = false;
    // An embedded server refuses the retired stack selector the same way the binary does.
    crate::config::refuse_retired_s3_stack_selector()?;

    Ok(EmbeddedStartupConfig {
        config,
        identity: EmbeddedServerIdentity {
            access_key,
            secret_key,
            region,
        },
        temp_dir_guard,
    })
}

pub(crate) fn find_embedded_available_port() -> Result<u16> {
    let mut last_err = None;

    for _ in 0..8 {
        match std::net::TcpListener::bind("127.0.0.1:0") {
            Ok(listener) => {
                let port = listener.local_addr()?.port();
                drop(listener);
                return Ok(port);
            }
            Err(err)
                if matches!(
                    err.kind(),
                    ErrorKind::AddrInUse | ErrorKind::AddrNotAvailable | ErrorKind::Interrupted | ErrorKind::WouldBlock
                ) =>
            {
                last_err = Some(err);
                thread::sleep(Duration::from_millis(5));
            }
            Err(err) => return Err(err),
        }
    }

    Err(last_err.unwrap_or_else(|| Error::other("failed to reserve an embedded TCP port")))
}

pub(crate) async fn init_embedded_startup_listen_context(
    config: &Config,
    instance_ctx: &Arc<InstanceContext>,
) -> Result<EmbeddedStartupListenContext> {
    let readiness = Arc::new(GlobalReadiness::new());

    let server_addr =
        parse_and_resolve_address(config.address.as_str()).map_err(|err| Error::other(format!("address: {err}")))?;
    if server_addr.port() == 0 {
        return Err(Error::other(
            "port 0 is not supported in embedded mode because startup requires \
             a stable listen address and port before endpoint/global initialization. \
             Use `find_available_port()` to obtain a free port.",
        ));
    }

    // Before the root credentials are published: a rejected RPC secret file
    // stops the start with no credentials published and no RPC secret stored.
    init_startup_rpc_secrets()?;

    // Embedded startup tolerates already-initialized credentials so multiple
    // servers can coexist (backlog#1052 S5). Per-server dispatch owns the
    // real credentials via ActionCredentialHandle; the global only needs to
    // remember the first server's identity for ambient readers.
    startup_runtime_sources::publish_action_credentials_tolerant(config.access_key.clone(), config.secret_key.clone())
        .map_err(|err| Error::other(format!("credentials: {err:?}")))?;

    if let Some(region_str) = &config.region {
        let (region, additional_regions) = parse_region_list(region_str)?;
        // The instance context is per-server, so region publication cannot
        // panic on a second embedded server; the process still has one region
        // for legacy ambient readers.
        instance_ctx.set_region(region);
        instance_ctx.set_additional_regions(additional_regions);
    }

    startup_runtime_sources::publish_server_port(server_addr.port());
    startup_runtime_sources::publish_server_addr(&config.address).await;

    Ok(EmbeddedStartupListenContext {
        readiness,
        server_addr,
        server_address: server_addr.to_string(),
    })
}

impl BoundHttpServers {
    pub(crate) fn bind(config: &Config) -> Result<Self> {
        // Reserve both endpoints before either starts serving. A failed second
        // bind drops the first socket without starting a task or a readiness hold.
        let s3_config = s3_http_server_config(config);
        let console_config = console_http_server_config(config)?;
        let data = BoundHttpListener::bind(&s3_config, ListenerRole::Data)?;
        let management = console_config
            .map(|config| BoundHttpListener::bind(&config, ListenerRole::Management).map(|listener| (config, listener)))
            .transpose()?;
        Ok(Self {
            data: (s3_config, data),
            management,
        })
    }

    pub(crate) async fn start(
        self,
        readiness: Arc<GlobalReadiness>,
        server_ctx: Arc<ServerContextSlot>,
    ) -> Result<StartedHttpServers> {
        let (config, listener) = self.data;
        let data = listener.start(&config, readiness.clone(), server_ctx.clone()).await?;
        let management = if let Some((config, listener)) = self.management {
            // Both roles share a single logical server and context slot.
            match listener.start(&config, readiness, server_ctx).await {
                Ok(started) => Some(started),
                Err(err) => {
                    data.0.shutdown().await;
                    return Err(err);
                }
            }
        } else {
            None
        };
        Ok(StartedHttpServers { data, management })
    }
}

pub(crate) async fn init_startup_http_servers(
    config: &Config,
    readiness: Arc<GlobalReadiness>,
    server_ctx: Arc<ServerContextSlot>,
) -> Result<StartupHttpServers> {
    async move {
        let listeners = BoundHttpServers::bind(config)?;

        let state_manager = Arc::new(ServiceStateManager::new());
        state_manager.update(ServiceState::Starting);
        readiness.arm_startup_hold(rustfs_common::default_startup_readiness_hold_duration());

        let started = match listeners.start(readiness.clone(), server_ctx).await {
            Ok(started) => started,
            Err(err) => {
                readiness.disarm_startup_hold();
                return Err(err);
            }
        };

        let (s3_shutdown_tx, _) = started.data;
        let console_shutdown_tx = started.management.map(|(handle, _)| handle);

        if let Err(err) = init_cuobject_servers().await {
            s3_shutdown_tx.signal();
            if let Some(management) = console_shutdown_tx {
                management.shutdown().await;
            }
            s3_shutdown_tx.wait().await;
            readiness.disarm_startup_hold();
            return Err(err);
        }

        Ok(StartupHttpServers {
            state_manager,
            s3_shutdown_tx: Some(s3_shutdown_tx),
            console_shutdown_tx,
        })
    }
    .boxed()
    .await
}

fn log_sanitized_server_config(config: &Config) {
    debug!(
        target: "rustfs::main::run",
        event = EVENT_SERVER_CONFIG_SANITIZED,
        component = LOG_COMPONENT_MAIN,
        subsystem = LOG_SUBSYSTEM_STARTUP,
        address = %config.address,
        volume_count = config.volumes.len(),
        server_domain_count = config.server_domains.len(),
        console_enable = config.console_enable,
        console_address = %config.console_address,
        tls_enabled = config.tls_path.as_deref().is_some_and(|value| !value.trim().is_empty()),
        kms_enable = config.kms_enable,
        kms_backend = %config.kms_backend,
        region = config.region.as_deref().unwrap_or_default(),
        buffer_profile = %config.buffer_profile,
        "Loaded sanitized server configuration"
    );
}

fn init_startup_action_credentials(config: &Config) -> Result<()> {
    match startup_runtime_sources::init_action_credentials(config.access_key.clone(), config.secret_key.clone()) {
        Ok(_) => {
            debug!(
                target: "rustfs::main::run",
                event = EVENT_ACTION_CREDENTIALS_INITIALIZED,
                component = LOG_COMPONENT_MAIN,
                subsystem = LOG_SUBSYSTEM_AUTH,
                result = "ok",
                "Initialized global action credentials"
            );
            Ok(())
        }
        Err(err) => {
            let msg = format!("init global action credentials failed: {err:?}");
            error!(
                target: "rustfs::main::run",
                event = EVENT_ACTION_CREDENTIALS_INITIALIZATION_FAILED,
                component = LOG_COMPONENT_MAIN,
                subsystem = LOG_SUBSYSTEM_AUTH,
                error = %err,
                "Failed to initialize global action credentials"
            );
            Err(Error::other(msg))
        }
    }
}

/// Load the RPC secrets from the RPC secret file when one is configured.
///
/// A configured file that cannot be used stops the start in every topology.
/// There is no fallback to `RUSTFS_RPC_SECRET` or to the secret derived from
/// the root credentials: this server would sign with a value its peers may
/// not accept.
fn init_startup_rpc_secrets() -> Result<()> {
    match startup_runtime_sources::init_rpc_secrets() {
        Ok(None) => Ok(()),
        Ok(Some(loaded)) => {
            info!(
                target: "rustfs::main::run",
                event = EVENT_RPC_SECRET_FILE_LOADED,
                component = LOG_COMPONENT_MAIN,
                subsystem = LOG_SUBSYSTEM_AUTH,
                path = %loaded.path.display(),
                accept_only_configured = loaded.accept_only_configured,
                "Loaded the RPC secrets from the RPC secret file"
            );
            if loaded.env_secret_ignored {
                warn!(
                    target: "rustfs::main::run",
                    event = EVENT_RPC_SECRET_ENV_IGNORED,
                    component = LOG_COMPONENT_MAIN,
                    subsystem = LOG_SUBSYSTEM_AUTH,
                    "RUSTFS_RPC_SECRET is ignored because RUSTFS_RPC_SECRET_FILE is set"
                );
            }
            Ok(())
        }
        Err(err) => {
            let message = rpc_secret_file_rejected_message(&err);
            error!(
                target: "rustfs::main::run",
                event = EVENT_RPC_SECRET_FILE_REJECTED,
                component = LOG_COMPONENT_MAIN,
                subsystem = LOG_SUBSYSTEM_AUTH,
                path = %err.path.display(),
                category = err.error.kind.as_str(),
                "{message}"
            );
            Err(Error::other(message))
        }
    }
}

// The prefix is the one the log-analyzer `rpc-secret-resolution` rule anchors
// on. The rest names the setting, the path and a category, never file content.
fn rpc_secret_file_rejected_message(err: &rustfs_credentials::RpcSecretFileLoadError) -> String {
    format!(
        "RPC auth secret resolution failed: {}: {err}",
        rustfs_credentials::RPC_SECRET_FILE_OPERATOR_MESSAGE
    )
}

fn s3_http_server_config(config: &Config) -> Config {
    let mut s3_config = config.clone();
    s3_config.console_enable = false;
    s3_config
}

fn console_http_server_config(config: &Config) -> Result<Option<Config>> {
    Ok(console_listener_address(config)?.map(|console_address| {
        let mut console_config = config.clone();
        console_config.address = console_address.to_owned();
        console_config.console_address = console_address.to_owned();
        console_config
    }))
}

fn console_listener_address(config: &Config) -> Result<Option<&str>> {
    let address = config.console_address.trim();
    if config.admin_legacy_on_s3.is_none() {
        return Ok((config.console_enable && !address.is_empty()).then_some(address));
    }

    // Resolving :0 twice could advertise a different port from the one bound.
    for (name, endpoint) in [("RUSTFS_ADDRESS", config.address.trim()), ("RUSTFS_CONSOLE_ADDRESS", address)] {
        if !endpoint
            .rsplit_once(':')
            .is_some_and(|(_, port)| port.parse::<u16>().is_ok_and(|p| p != 0))
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!("{name} requires an address with a nonzero port"),
            ));
        }
    }
    Ok(Some(address))
}

fn validate_console_listener_address(config: &Config, s3_addr: SocketAddr) -> Result<()> {
    let Some(console_address) = console_listener_address(config)? else {
        return Ok(());
    };

    let console_addr = parse_and_resolve_address(console_address)
        .map_err(|err| Error::other(format!("console address '{}': {err}", config.console_address)))?;

    if listener_addresses_overlap(s3_addr, console_addr) {
        return Err(Error::new(
            ErrorKind::AddrInUse,
            format!(
                "console address '{}' resolves to {console_addr} and conflicts with S3 address '{}' ({s3_addr}); \
                 set RUSTFS_CONSOLE_ADDRESS to a different port",
                config.console_address, config.address
            ),
        ));
    }

    Ok(())
}

/// Parse `RUSTFS_REGION` / `--region`: one region, or a comma-separated list
/// whose first entry is the server's own region and whose rest are further
/// regions `CreateBucket` accepts as a `LocationConstraint`. Whitespace around
/// entries is ignored; an empty or invalid entry is an error, as an invalid
/// single region always was.
fn parse_region_list(region_str: &str) -> Result<(rustfs_s3_types::Region, Vec<rustfs_s3_types::Region>)> {
    let mut regions = region_str.split(',').map(|entry| {
        entry
            .trim()
            .parse::<rustfs_s3_types::Region>()
            .map_err(|err| Error::other(format!("invalid region '{region_str}': {err}")))
    });
    let region = regions
        .next()
        .ok_or_else(|| Error::other(format!("invalid region '{region_str}'")))??;
    Ok((region, regions.collect::<Result<_>>()?))
}

fn listener_addresses_overlap(left: SocketAddr, right: SocketAddr) -> bool {
    let left_ip = left.ip().to_canonical();
    let right_ip = right.ip().to_canonical();
    left.port() == right.port() && (left_ip == right_ip || left_ip.is_unspecified() || right_ip.is_unspecified())
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_CREDENTIALS_WARNING_MESSAGE, console_http_server_config, find_embedded_available_port,
        init_embedded_startup_listen_context, init_startup_listen_context, listener_addresses_overlap, parse_region_list,
        prepare_embedded_startup_config, rpc_secret_file_rejected_message, s3_http_server_config,
        validate_console_listener_address,
    };
    use crate::config::Config;
    use crate::storage_api::startup::runtime_sources::InstanceContext;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    use std::sync::Arc;

    #[test]
    fn rpc_secret_file_rejection_names_the_setting_the_path_and_the_category() {
        let err = rustfs_credentials::RpcSecretFileLoadError {
            path: "/etc/rustfs/rpc-secret/rpc-secret.json".into(),
            error: rustfs_credentials::RpcSecretFileError {
                kind: rustfs_credentials::RpcSecretFileErrorKind::InvalidSchema,
                detail: "not an object with the expected fields",
                field: None,
                position: None,
                io_kind: None,
            },
        };

        assert_eq!(
            rpc_secret_file_rejected_message(&err),
            "RPC auth secret resolution failed: RUSTFS_RPC_SECRET_FILE is set, so the file is the only source of the RPC \
             secret: RPC secret file /etc/rustfs/rpc-secret/rpc-secret.json rejected: invalid_schema: not an object with the expected fields"
        );
    }

    #[test]
    fn parse_region_list_takes_first_entry_as_server_region() {
        let (region, additional) = parse_region_list("us-east-1").expect("single region");
        assert_eq!(region.as_str(), "us-east-1");
        assert!(additional.is_empty());

        let (region, additional) = parse_region_list("ap-southeast-2, us-west-2").expect("region list");
        assert_eq!(region.as_str(), "ap-southeast-2");
        assert_eq!(additional.iter().map(|region| region.as_str()).collect::<Vec<_>>(), ["us-west-2"]);
    }

    #[test]
    fn parse_region_list_rejects_empty_and_invalid_entries() {
        for value in ["", "us-east-1,", "us-east-1,,us-west-2", "us-east-1,US_WEST"] {
            assert!(parse_region_list(value).is_err(), "{value:?} must be rejected");
        }
    }

    #[test]
    fn s3_http_server_config_disables_console_without_changing_address() {
        let mut config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = "127.0.0.1:9001".to_string();

        let s3_config = s3_http_server_config(&config);

        assert!(!s3_config.console_enable);
        assert_eq!(s3_config.address, "127.0.0.1:9000");
        assert_eq!(s3_config.console_address, "127.0.0.1:9001");
    }

    #[test]
    fn console_http_server_config_uses_console_address_when_enabled() {
        let mut config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = "127.0.0.1:9001".to_string();

        let Some(console_config) = console_http_server_config(&config).expect("valid console address") else {
            panic!("enabled console should build config");
        };

        assert_eq!(console_config.address, "127.0.0.1:9001");
        assert_eq!(console_config.console_address, "127.0.0.1:9001");
        assert!(console_config.console_enable);
    }

    #[test]
    fn console_http_server_config_trims_console_address() {
        let mut config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = " 127.0.0.1:9001 ".to_string();

        let Some(console_config) = console_http_server_config(&config).expect("valid console address") else {
            panic!("enabled console should build config");
        };

        assert_eq!(console_config.address, "127.0.0.1:9001");
        assert_eq!(console_config.console_address, "127.0.0.1:9001");
    }

    #[test]
    fn console_http_server_config_skips_disabled_or_empty_console() {
        let mut config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = false;
        config.console_address = "127.0.0.1:9001".to_string();
        assert!(console_http_server_config(&config).expect("legacy config").is_none());

        config.console_enable = true;
        config.console_address.clear();
        assert!(console_http_server_config(&config).expect("legacy config").is_none());

        config.console_address = "   ".to_string();
        assert!(console_http_server_config(&config).expect("legacy config").is_none());
    }

    #[test]
    fn migrated_management_listener_requires_a_fixed_address_even_without_ui() {
        let mut config = Config::new("127.0.0.1:9000", Vec::new());
        let data = config.address.parse().expect("data address");
        config.console_enable = false;
        for legacy in [false, true] {
            config.admin_legacy_on_s3 = Some(legacy);
            config.console_address = " 127.0.0.1:9755 ".to_owned();
            let management = console_http_server_config(&config)
                .expect("valid address")
                .expect("management listener");
            assert!(!management.console_enable);
            assert_eq!(management.address, "127.0.0.1:9755");
            assert_eq!(management.admin_legacy_on_s3, Some(legacy));
            validate_console_listener_address(&config, data).expect("different management endpoint");
            for invalid in ["", "127.0.0.1:0", "[::1]:000", ":0", "localhost"] {
                config.address = invalid.to_owned();
                let error = validate_console_listener_address(&config, data).expect_err("fixed data port");
                assert!(error.to_string().contains("RUSTFS_ADDRESS"));
            }
            config.address = data.to_string();
            for invalid in [
                "",
                "   ",
                ":0",
                "127.0.0.1:000",
                "[::1]:0",
                ":invalid",
                ":9000",
                "127.0.0.1:9000",
            ] {
                config.console_address = invalid.to_owned();
                assert!(validate_console_listener_address(&config, data).is_err(), "{invalid:?}");
            }
        }
    }

    #[tokio::test]
    async fn management_bind_failure_releases_the_prebound_data_socket() {
        use crate::storage_api::server::http::ServerContextSlot;
        use std::net::TcpListener;

        let occupied = TcpListener::bind("127.0.0.1:0").expect("occupy management port");
        let reserved = TcpListener::bind("127.0.0.1:0").expect("reserve data port");
        let data = reserved.local_addr().expect("data address");
        let mut config = Config::new(data.to_string(), Vec::new());
        config.console_enable = false;
        config.admin_legacy_on_s3 = Some(false);
        config.console_address = occupied.local_addr().expect("management address").to_string();
        drop(reserved);

        let result =
            super::init_startup_http_servers(&config, Arc::new(rustfs_common::GlobalReadiness::new()), ServerContextSlot::new())
                .await;
        let Err(error) = result else {
            panic!("startup must not silently fall back to a different listener");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
        let _released = TcpListener::bind(data).expect("prebound data socket released before returning");
    }

    #[test]
    fn validate_console_listener_address_rejects_same_endpoint() {
        let mut config = Config::new("127.0.0.1:9001", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = "127.0.0.1:9001".to_string();

        let err = validate_console_listener_address(&config, "127.0.0.1:9001".parse().expect("valid socket address"))
            .expect_err("console must not bind the S3 endpoint");

        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        let message = err.to_string();
        assert!(message.contains("RUSTFS_CONSOLE_ADDRESS"));
        assert!(message.contains("127.0.0.1:9001"));
    }

    #[test]
    fn validate_console_listener_address_rejects_wildcard_same_port() {
        let mut config = Config::new("127.0.0.1:9001", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = " :9001 ".to_string();

        let err = validate_console_listener_address(&config, "127.0.0.1:9001".parse().expect("valid socket address"))
            .expect_err("wildcard console listener covers the S3 endpoint port");

        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    }

    #[test]
    fn validate_console_listener_address_allows_different_ports() {
        let mut config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = ":9001".to_string();

        validate_console_listener_address(&config, "127.0.0.1:9000".parse().expect("valid socket address"))
            .expect("different listener ports should be allowed");
    }

    #[test]
    fn validate_console_listener_address_skips_disabled_or_empty_console() {
        let mut config = Config::new("127.0.0.1:9001", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = false;
        config.console_address = "127.0.0.1:9001".to_string();
        validate_console_listener_address(&config, "127.0.0.1:9001".parse().expect("valid socket address"))
            .expect("disabled console should not reserve a listener");

        config.console_enable = true;
        config.console_address.clear();
        validate_console_listener_address(&config, "127.0.0.1:9001".parse().expect("valid socket address"))
            .expect("empty console address should skip console listener");

        config.console_address = "   ".to_string();
        validate_console_listener_address(&config, "127.0.0.1:9001".parse().expect("valid socket address"))
            .expect("blank console address should skip console listener");
    }

    #[test]
    fn listener_addresses_overlap_treats_unspecified_as_covering_the_port() {
        assert!(listener_addresses_overlap(
            SocketAddr::new(IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()), 9001),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
        ));
        assert!(listener_addresses_overlap(
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 9001),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
        ));
        assert!(!listener_addresses_overlap(
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 9001),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9002),
        ));
    }

    #[tokio::test]
    async fn init_startup_listen_context_rejects_console_s3_port_conflict() {
        let mut config = Config::new("127.0.0.1:9001", vec!["/tmp/rustfs-data".to_string()]);
        config.console_enable = true;
        config.console_address = ":9001".to_string();
        let instance_ctx = Arc::new(InstanceContext::new());

        let err = match init_startup_listen_context(&config, &instance_ctx).await {
            Ok(_) => panic!("startup should reject overlapping S3 and console listeners before binding sockets"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        assert!(err.to_string().contains("RUSTFS_CONSOLE_ADDRESS"));
    }

    /// Marks the child process in which a start case runs its assertions.
    const RPC_SECRET_START_CHILD: &str = "RUSTFS_TEST_RPC_SECRET_FILE_START_CHILD";
    /// Printed by a start case after its last assertion.
    const RPC_SECRET_START_CASE_OK: &str = "RPC_SECRET_FILE_START_CASE_OK";

    /// Run the named test again in a child process of this test executable.
    ///
    /// The RPC secrets are set once per process, so a start case needs a process in which
    /// nothing has resolved them. The child gets an RPC secret file that does not exist, and a
    /// value in `RUSTFS_RPC_SECRET` that a fallback would use. It must print the marker, which
    /// shows that its assertions ran.
    fn run_rpc_secret_start_case_in_a_fresh_process(test: &str) {
        let missing = std::env::temp_dir().join(format!("rustfs-absent-rpc-secret-{}.json", std::process::id()));
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", test, "--nocapture", "--test-threads=1"])
            .env(RPC_SECRET_START_CHILD, "1")
            .env(rustfs_credentials::ENV_RPC_SECRET_FILE, &missing)
            .env(rustfs_credentials::ENV_RPC_SECRET, "rpc-secret-from-the-environment")
            .output()
            .expect("run the start case in a child process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "the start case failed in the child process: {stdout}{stderr}");
        assert!(
            stdout.contains(RPC_SECRET_START_CASE_OK),
            "the child process must run every assertion: {stdout}"
        );
    }

    fn assert_start_stopped_by_the_rpc_secret_file(err: &std::io::Error) {
        let message = err.to_string();
        assert!(
            message.starts_with("RPC auth secret resolution failed: RUSTFS_RPC_SECRET_FILE is set"),
            "{message}"
        );
        assert!(message.contains("rejected: missing"), "{message}");
        // Nothing was stored, and the value of `RUSTFS_RPC_SECRET` was not used instead.
        assert!(rustfs_credentials::try_get_rpc_token().is_err());
        println!("{RPC_SECRET_START_CASE_OK}");
    }

    #[tokio::test]
    async fn init_startup_listen_context_stops_on_an_unusable_rpc_secret_file() {
        const TEST: &str = "startup_server::tests::init_startup_listen_context_stops_on_an_unusable_rpc_secret_file";
        if std::env::var_os(RPC_SECRET_START_CHILD).is_none() {
            run_rpc_secret_start_case_in_a_fresh_process(TEST);
            return;
        }
        let config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        let instance_ctx = Arc::new(InstanceContext::new());

        let err = match init_startup_listen_context(&config, &instance_ctx).await {
            Ok(_) => panic!("startup must stop when the configured RPC secret file is unusable"),
            Err(err) => err,
        };

        assert_start_stopped_by_the_rpc_secret_file(&err);
    }

    #[tokio::test]
    async fn init_embedded_startup_listen_context_stops_on_an_unusable_rpc_secret_file() {
        const TEST: &str = "startup_server::tests::init_embedded_startup_listen_context_stops_on_an_unusable_rpc_secret_file";
        if std::env::var_os(RPC_SECRET_START_CHILD).is_none() {
            run_rpc_secret_start_case_in_a_fresh_process(TEST);
            return;
        }
        let config = Config::new("127.0.0.1:9000", vec!["/tmp/rustfs-data".to_string()]);
        let instance_ctx = Arc::new(InstanceContext::new());

        let err = match init_embedded_startup_listen_context(&config, &instance_ctx).await {
            Ok(_) => panic!("embedded startup must stop when the configured RPC secret file is unusable"),
            Err(err) => err,
        };

        assert_start_stopped_by_the_rpc_secret_file(&err);
    }

    #[test]
    fn is_using_default_credentials_returns_true_for_default_keys() {
        let mut config = Config::new("127.0.0.1:9000", Vec::new());
        config.console_enable = true;
        config.console_address = "127.0.0.1:9001".to_string();

        assert!(config.is_using_default_credentials());
    }

    #[test]
    fn is_using_default_credentials_returns_false_for_custom_keys() {
        let mut config = Config::new("127.0.0.1:9000", Vec::new());
        config.access_key = "custom-access-key".to_string();
        config.secret_key = "custom-secret-key".to_string();

        assert!(!config.is_using_default_credentials());
    }

    #[test]
    fn default_credentials_messages_are_actionable_without_exposing_values() {
        assert!(DEFAULT_CREDENTIALS_WARNING_MESSAGE.contains(rustfs_config::ENV_RUSTFS_ACCESS_KEY));
        assert!(DEFAULT_CREDENTIALS_WARNING_MESSAGE.contains(rustfs_config::ENV_RUSTFS_SECRET_KEY));
        assert!(!DEFAULT_CREDENTIALS_WARNING_MESSAGE.contains(rustfs_credentials::DEFAULT_ACCESS_KEY));
        assert!(!DEFAULT_CREDENTIALS_WARNING_MESSAGE.contains(rustfs_credentials::DEFAULT_SECRET_KEY));
    }

    #[test]
    fn find_embedded_available_port_returns_tcp_port() {
        let port = match find_embedded_available_port() {
            Ok(port) => port,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("available port should be found: {err}"),
        };

        assert_ne!(port, 0);
    }

    #[tokio::test]
    async fn prepare_embedded_startup_config_creates_temp_volume_when_missing() {
        let prepared = prepare_embedded_startup_config(
            "127.0.0.1:9000".to_string(),
            "access".to_string(),
            "embedded-secret".to_string(),
            Vec::new(),
            "us-west-2".to_string(),
        )
        .await
        .expect("embedded startup config should be prepared");

        assert_eq!(prepared.config.address, "127.0.0.1:9000");
        assert_eq!(prepared.config.access_key, "access");
        assert_eq!(prepared.config.secret_key, "embedded-secret");
        assert_eq!(prepared.config.region.as_deref(), Some("us-west-2"));
        assert_eq!(prepared.identity.access_key, "access");
        assert_eq!(prepared.identity.secret_key, "embedded-secret");
        assert_eq!(prepared.identity.region, "us-west-2");
        assert!(!prepared.config.console_enable);
        assert_eq!(prepared.config.volumes.len(), 1);
        assert!(std::path::Path::new(&prepared.config.volumes[0]).exists());
        assert!(prepared.temp_dir_guard.is_some());
    }

    #[tokio::test]
    async fn prepare_embedded_startup_config_rejects_short_keys_before_creating_volumes() {
        let parent = tempfile::tempdir().expect("temp parent");
        let volume = parent.path().join("data");
        let result = prepare_embedded_startup_config(
            "127.0.0.1:0".to_string(),
            "root".to_string(),
            "1234567".to_string(),
            vec![volume.display().to_string()],
            "us-east-1".to_string(),
        )
        .await;

        assert!(matches!(result, Err(err) if err.kind() == std::io::ErrorKind::InvalidInput));
        assert!(!volume.exists());
    }

    #[tokio::test]
    async fn prepare_embedded_startup_config_creates_missing_custom_volume() {
        let parent = tempfile::tempdir().expect("temp parent");
        let volume = parent.path().join("data");

        let prepared = prepare_embedded_startup_config(
            "127.0.0.1:9000".to_string(),
            "access".to_string(),
            "embedded-secret".to_string(),
            vec![volume.display().to_string()],
            "us-east-1".to_string(),
        )
        .await
        .expect("embedded startup config should create custom volume");

        assert_eq!(prepared.config.volumes, vec![volume.display().to_string()]);
        assert!(volume.exists());
        assert!(prepared.temp_dir_guard.is_none());
    }
}
