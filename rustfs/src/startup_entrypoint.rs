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
    config::{
        CommandResult, Config, ConnectClientPerformanceOperation, ConnectClientPerformanceOpts, ConnectDrivePerformanceOpts,
        ConnectEnvironmentInventoryOpts, ConnectHealthOpts, ConnectInspectObjectOpts, ConnectLicenseCommands,
        ConnectLicenseScopeOpts, ConnectLogsMode, ConnectLogsOpts, ConnectNetworkPerformanceOpts,
        ConnectObjectPerformanceOperation, ConnectObjectPerformanceOpts, ConnectProfileOpts, ConnectProfileTool,
        ConnectRelayMaterialKind, ConnectRelayOpts, ConnectReportUploadOpts, ConnectSiteReplicationPerformanceOpts,
        ConnectTelemetryArtifactOpts, ConnectTelemetryCommands, ConnectThreadProfileScope, ConnectTopCommands, Opt,
    },
    startup_lifecycle::{StartupRuntimeLifecycle, StartupShutdownFailure, run_startup_runtime_lifecycle},
    startup_preflight::{StartupServerPreflightError, bootstrap_external_prefix_compat, init_startup_server_preflight},
    startup_server::{StartupHttpServers, StartupListenContext, init_startup_http_servers, init_startup_listen_context},
    startup_services::init_startup_runtime_services,
    startup_storage::{
        StartupEndpointDiscoveryTimeout, StartupStorageRuntime, init_startup_storage_foundation, init_startup_storage_runtime,
    },
    storage_api::server::http::ServerContextSlot,
    storage_api::startup::storage::bootstrap_instance_ctx,
};
use futures::{FutureExt as _, future::BoxFuture};
use std::io::{Error, Read as _, Result, Write as _};
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;
use tracing::error;

const LOG_COMPONENT_MAIN: &str = "main";
const LOG_SUBSYSTEM_STARTUP: &str = "startup";
const EVENT_SERVER_RUNTIME_FAILED: &str = "server_runtime_failed";
const OBSERVABILITY_INIT_FATAL_ALREADY_REPORTED: &str = "observability initialization failure already reported";

/// Thread name for the thread that drives the root startup future.
const STARTUP_THREAD_NAME: &str = "rustfs-main";

/// Stack reserved for the thread that drives the root startup future.
///
/// `block_on` polls `async_main` on the calling thread, so the whole startup
/// chain runs on that thread's stack rather than on a Tokio worker. The native
/// main thread only gets what the platform hands out: 8 MiB from `ulimit -s`
/// on Linux and macOS, but the 1 MiB PE default on Windows, where a debug
/// build overflows before it starts listening. `RUST_MIN_STACK` does not apply
/// to the native main thread, so the budget is set here explicitly instead.
/// Startup currently peaks near 2 MiB in a debug build and under 1 MiB in a
/// release build; 8 MiB keeps the budget Linux and macOS already had.
const STARTUP_THREAD_STACK_SIZE: usize = 8 * 1024 * 1024;

#[cfg(feature = "internode-transport")]
use crate::storage_api::startup::storage::{
    ExternalControlService, InstalledControlService, InstanceContext, InternodeDataTransport, PeerControlClient,
};
#[cfg(feature = "internode-transport")]
use std::sync::Arc;

#[cfg(feature = "internode-transport")]
type BuildPeerTransport = Box<dyn FnOnce(Arc<InstanceContext>) -> Result<Arc<InstalledControlService>> + Send>;

/// Runs the server with one instance-owned peer stream provider. The factory receives
/// the node's authenticated control client after its topology has been initialized.
/// Outbound selection uses the configured internode transport. The provider handles
/// inbound controls until server shutdown, which waits for its workers by a deadline.
#[cfg(feature = "internode-transport")]
pub fn run_process_with_peer_transport<T>(build: impl FnOnce(PeerControlClient) -> Result<Arc<T>> + Send + 'static) -> ExitCode
where
    T: InternodeDataTransport + ExternalControlService + 'static,
{
    let install = Box::new(move |instance: Arc<InstanceContext>| {
        let provider = build(PeerControlClient::new(&instance))?;
        let control = InstalledControlService::new(provider.clone(), instance.clone())?;
        instance.install_internode_data_transport(provider)?;
        Ok(Arc::new(control))
    });
    run_on_startup_thread(move || run_process_on_current_thread(Some(install)))
}

pub fn run_process() -> ExitCode {
    if let Some(exit_code) = try_run_lightweight_health_subcommand() {
        return exit_code;
    }
    #[cfg(not(feature = "internode-transport"))]
    let run = run_process_on_current_thread;
    #[cfg(feature = "internode-transport")]
    let run = || run_process_on_current_thread(None);
    run_on_startup_thread(run)
}

/// Short-circuit `rustfs health` before allocating the 8 MiB startup stack or
/// multi-threaded server Tokio runtime so periodic container `exec` probes stay fast.
fn try_run_lightweight_health_subcommand() -> Option<ExitCode> {
    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.get(1).map(String::as_str) != Some("health") {
        return None;
    }
    if let Err(err) = bootstrap_external_prefix_compat() {
        emit_fatal_stderr("Environment prefix bootstrap failed", err);
        return Some(ExitCode::FAILURE);
    }
    match Opt::parse_command(raw_args) {
        Ok(CommandResult::Health(opts)) => match crate::health_probe::run_health_probe_cli(&opts) {
            Ok(()) => Some(ExitCode::SUCCESS),
            Err(err) => {
                emit_fatal_stderr("Health probe failed", err);
                Some(ExitCode::FAILURE)
            }
        },
        Ok(_) => None,
        Err(err) => {
            emit_fatal_stderr("Command parse failed", err);
            Some(ExitCode::FAILURE)
        }
    }
}

/// Run `f` on a thread whose stack is [`STARTUP_THREAD_STACK_SIZE`] on every
/// platform, propagating its panic so the process exit status is unchanged.
fn run_on_startup_thread<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    // Failing to spawn the startup thread is a startup fatal boundary.
    let handle = std::thread::Builder::new()
        .name(STARTUP_THREAD_NAME.to_owned())
        .stack_size(STARTUP_THREAD_STACK_SIZE)
        .spawn(f)
        .expect("Failed to spawn startup thread");
    match handle.join() {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

fn run_process_on_current_thread(#[cfg(feature = "internode-transport")] build: Option<BuildPeerTransport>) -> ExitCode {
    crate::storage_api::set_build_commit_id(crate::version::get_commit_id());
    crate::connect::ensure_connect_host_installed();
    let (runtime, dial9_guard) = match crate::server::build_tokio_runtime() {
        Ok(runtime) => runtime,
        Err(err) => {
            emit_fatal_stderr("Server startup failed", err);
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(async_main(
        #[cfg(feature = "internode-transport")]
        build,
    ));

    // Preserve the existing trace flush/seal order before runtime teardown.
    // A disabled telemetry guard remains a no-op.
    #[allow(clippy::drop_non_drop)]
    drop(dial9_guard);

    let exit_code = if let Err(ref e) = result {
        if e.to_string() != OBSERVABILITY_INIT_FATAL_ALREADY_REPORTED {
            // Tracing may not be initialized when startup fails this early.
            emit_fatal_stderr("Server runtime failed", e);
        }
        let _ = crate::startup_runtime_sources::shutdown_observability_guard();
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    };
    shutdown_process_runtime(runtime, result);
    exit_code
}

fn shutdown_process_runtime(runtime: tokio::runtime::Runtime, result: Result<()>) {
    let retirement_timed_out = result.as_ref().err().and_then(Error::get_ref).is_some_and(|source| {
        source.is::<StartupEndpointDiscoveryTimeout>()
            || source
                .downcast_ref::<StartupShutdownFailure>()
                .is_some_and(StartupShutdownFailure::http12_retirement_timed_out)
    });
    drop(result);

    // An unresolved resolver or TLS file read can outlive its Tokio observer.
    // Unconfirmed HTTP shutdown keeps recovery markers in place.
    if retirement_timed_out {
        runtime.shutdown_background();
    } else {
        drop(runtime);
    }
}

fn format_fatal_stderr_message(context: &str, error: impl std::fmt::Display) -> String {
    format!("[FATAL] {context}: {error}")
}

fn emit_fatal_stderr(context: &str, error: impl std::fmt::Display) {
    // Pre-observability startup failures cannot rely on tracing.
    eprintln!("{}", format_fatal_stderr_message(context, error));
}

fn async_main(#[cfg(feature = "internode-transport")] build: Option<BuildPeerTransport>) -> BoxFuture<'static, Result<()>> {
    async move {
        #[cfg(feature = "e2e-test-hooks")]
        if let Ok(nonce) = std::env::var("RUSTFS_E2E_STARTUP_CAS_PROBE") {
            let nonce = uuid::Uuid::parse_str(&nonce).map_err(Error::other)?;
            // This precedes CLI parsing and observability, including `--help`.
            println!(
                "RUSTFS_E2E_STARTUP_CAS {}",
                serde_json::json!({
                    "kind": "capability", "schema": "fresh-startup-cas/v1", "nonce": nonce,
                })
            );
            return Ok(());
        }
        #[cfg(feature = "e2e-test-hooks")]
        if let Ok(nonce) = std::env::var("RUSTFS_E2E_STARTUP_CAS_NONCE") {
            let nonce = uuid::Uuid::parse_str(&nonce).map_err(Error::other)?;
            let line = format!(
                "RUSTFS_E2E_STARTUP_CAS {}\n",
                serde_json::json!({
                    "kind": "observer-ready", "nonce": nonce, "pid": std::process::id(),
                })
            );
            let _ = std::io::Write::write_all(&mut std::io::stderr().lock(), line.as_bytes());
        }
        hotpath::tokio_runtime!();

        // Log container resource detection early in startup
        // This helps operators verify that RustFS correctly detected cgroup limits
        crate::cgroup_resources::log_container_resources();

        let env_compat_report = bootstrap_external_prefix_compat()?;

        // Parse command line arguments
        let args: Vec<String> = std::env::args().collect();
        let command_result = match Opt::parse_command(args) {
            Ok(result) => result,
            Err(e) => {
                emit_fatal_stderr("Command parse failed", e);
                let _ = crate::startup_runtime_sources::shutdown_observability_guard();
                std::process::exit(1);
            }
        };

        crate::startup_runtime_hooks::install_default_crypto_provider()?;

        // Execute subcommand, or prepare config for `server` subcommand
        let config = match command_result {
            CommandResult::Info(opts) => {
                crate::config::execute_info(&opts);
                return Ok(());
            }
            CommandResult::Tls(opts) => return crate::tls::execute_tls(&opts),
            // Diagnose short-circuits before observability init on purpose:
            // the report goes to stdout and must not be wrapped by the JSON logger.
            CommandResult::Diagnose(opts) => return crate::diagnose::execute_diagnose(&opts),
            // Inspect is offline like diagnose: read-only against drive paths, output
            // to stdout/--out, and must run before any observability/storage init.
            CommandResult::Inspect(opts) => return crate::inspect::execute_inspect(&opts).await,
            CommandResult::ConnectRegister(opts) => {
                let registered = crate::connect::register_from_protected_input(
                    &opts.endpoint,
                    &opts.ca_file,
                    &opts.state_dir,
                    opts.token_file.as_deref(),
                )
                .boxed()
                .await
                .map_err(Error::other)?;
                println!("device={} cluster={}", registered.device_uid, registered.cluster_name);
                return Ok(());
            }
            CommandResult::ConnectLicense(command) => return execute_connect_license(command).await,
            CommandResult::ConnectRelay(options) => return execute_connect_relay(*options).await,
            CommandResult::ConnectReportUpload(options) => return execute_connect_report_upload(options).await,
            CommandResult::ConnectEnvironmentInventory(options) => {
                return execute_connect_environment_inventory(options).await;
            }
            CommandResult::ConnectClientPerformance(options) => return execute_connect_client_performance(*options).await,
            CommandResult::ConnectDrivePerformance(options) => return execute_connect_drive_performance(options).await,
            CommandResult::ConnectNetworkPerformance(options) => return execute_connect_network_performance(options).await,
            CommandResult::ConnectObjectPerformance(options) => return execute_connect_object_performance(options).await,
            CommandResult::ConnectSiteReplicationPerformance(options) => {
                return execute_connect_site_replication_performance(*options).await;
            }
            CommandResult::ConnectProfile(options) => return execute_connect_profile(options).await,
            CommandResult::ConnectHealth(options) => return execute_connect_health(options).await,
            CommandResult::ConnectLogs(options) => return execute_connect_logs(options).await,
            CommandResult::ConnectTelemetry(command) => return execute_connect_telemetry(command).await,
            CommandResult::ConnectTop(command) => return execute_connect_top(command).await,
            CommandResult::ConnectInspect(options) => return execute_connect_inspect(options).await,
            CommandResult::Health(options) => return crate::health_probe::execute_health_probe(&options).await,
            CommandResult::Server(config) => config,
        };

        match init_startup_server_preflight(&config, &env_compat_report).await {
            Ok(()) => {}
            Err(StartupServerPreflightError::ObservabilityInit(err)) => {
                // Structured logging is unavailable until observability initializes.
                emit_fatal_stderr("Observability initialization failed", err);
                return Err(Error::other(OBSERVABILITY_INIT_FATAL_ALREADY_REPORTED));
            }
            Err(StartupServerPreflightError::Other(err)) => return Err(err),
        }

        match run(
            *config,
            #[cfg(feature = "internode-transport")]
            build,
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                error!(
                    target: "rustfs::main",
                    event = EVENT_SERVER_RUNTIME_FAILED,
                    component = LOG_COMPONENT_MAIN,
                    subsystem = LOG_SUBSYSTEM_STARTUP,
                    error = %e,
                    "Server runtime failed"
                );
                Err(e)
            }
        }
    }
    .boxed()
}

fn execute_connect_inspect(options: ConnectInspectObjectOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::IdentityStore;
        use crate::connect::diagnostics::{
            InspectArtifactConsent, InspectProvenance, InspectRequest, InspectRule, InspectRun, export_inspect_summary,
            save_signed_inspect_export,
        };
        use rand::{TryRng as _, rngs::SysRng};

        let identity = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect inspect requires an enrolled device identity"))?;
        let produced_at_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(Error::other)
            .and_then(|duration| i64::try_from(duration.as_secs()).map_err(Error::other))?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = InspectRequest {
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: options.schema_version,
            capability: options.capability,
            consent: InspectArtifactConsent {
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                expires_at_unix: options.consent_expires_at_unix,
                confirmed: options.acknowledge_l3,
            },
            produced_at_unix,
            expires_at_unix: options.expires_at_unix,
            nonce,
            drive_roots: options.paths,
            bucket: options.bucket,
            object: options.object,
            version_id: options.version_id,
            rules: vec![
                InspectRule::ShardBitrot,
                InspectRule::ShardAvailability,
                InspectRule::MetadataIdentity,
            ],
            max_duration: Duration::from_millis(options.duration_millis),
            max_read_bytes: options.max_read_bytes,
            max_memory_bytes: options.max_memory_bytes,
            provenance: InspectProvenance::new(
                crate::version::build::COMMIT_HASH.to_string(),
                hash_current_executable()?,
                env!("CARGO_PKG_VERSION").to_string(),
                enabled_build_features(),
            ),
        };
        let cancel = CancellationToken::new();
        let worker_cancel = cancel.clone();
        let worker_request = request.clone();
        let mut worker = tokio::task::spawn_blocking(move || export_inspect_summary(&worker_request, &identity, &worker_cancel));
        let run = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                worker.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut worker => result.map_err(Error::other)?.map_err(Error::other)?,
        };
        match run {
            InspectRun::Terminal(result) => {
                println!("result={}", serde_json::to_string(&result).map_err(Error::other)?);
                Err(Error::other("inspect collection did not produce an artifact"))
            }
            InspectRun::Signed(export) => {
                let output = options.output;
                let writer_cancel = cancel.clone();
                let mut writer =
                    tokio::task::spawn_blocking(move || save_signed_inspect_export(&output, &export, &writer_cancel));
                let receipt = tokio::select! {
                    biased;
                    signal = tokio::signal::ctrl_c() => {
                        signal.map_err(Error::other)?;
                        cancel.cancel();
                        writer.await.map_err(Error::other)?.map_err(Error::other)?
                    }
                    result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
                };
                println!(
                    "artifact={} bytes={} sha256={}",
                    receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
                );
                println!("upload=not-performed");
                Ok(())
            }
        }
    }
    .boxed()
}

fn execute_connect_environment_inventory(options: ConnectEnvironmentInventoryOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::environment::collect_environment;
        use crate::connect::inventory::InventoryStateStore;
        use crate::connect::{EnvironmentCollectionRequest, EnvironmentError};

        let request = EnvironmentCollectionRequest::negotiate(
            options.schema_version,
            &options.capability,
            Duration::from_secs(options.timeout_seconds),
        )
        .map_err(Error::other)?;
        let store = InventoryStateStore::from_state_root(&options.state_dir).map_err(Error::other)?;
        let persisted = tokio::task::spawn_blocking(move || store.read_latest(chrono::Utc::now()))
            .await
            .map_err(Error::other)?
            .map_err(Error::other)?;
        let cancel = CancellationToken::new();
        let collection = collect_environment(&persisted.snapshot, request, &cancel);
        tokio::pin!(collection);
        let inventory = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                collection.await.map_err(Error::other)?
            }
            result = collection.as_mut() => result.map_err(|error| match error {
                EnvironmentError::Cancelled => Error::other("inventory environment collection cancelled"),
                error => Error::other(error),
            })?,
        };
        let Some(output) = options.output else {
            println!("{}", serde_json::to_string(&inventory).map_err(Error::other)?);
            return Ok(());
        };
        use crate::connect::{
            EnvironmentExportRequest, IdentityStore, save_signed_environment_export, sign_environment_inventory,
        };
        use rand::{TryRng as _, rngs::SysRng};
        let required =
            |value: Option<String>, name: &str| value.ok_or_else(|| Error::other(format!("--{name} is required with --output")));
        let key = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect environment export requires an enrolled device identity"))?;
        let produced_at_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(Error::other)
            .and_then(|d| i64::try_from(d.as_secs()).map_err(Error::other))?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = EnvironmentExportRequest {
            confirmed: options.acknowledge_l1,
            organization_name: required(options.organization, "organization")?,
            cluster_name: required(options.cluster, "cluster")?,
            device_name: required(options.device, "device")?,
            run_uid: required(options.run_uid, "run-uid")?,
            artifact_uid: required(options.artifact_uid, "artifact-uid")?,
            consent_uid: required(options.consent_uid, "consent-uid")?,
            policy_revision: options
                .policy_revision
                .ok_or_else(|| Error::other("--policy-revision is required with --output"))?,
            produced_at_unix,
            expires_at_unix: options
                .expires_at_unix
                .ok_or_else(|| Error::other("--expires-at is required with --output"))?,
            nonce,
            source_commit: crate::version::build::COMMIT_HASH.to_owned(),
            executable_sha256: hash_current_executable()?,
            rustfs_version: env!("CARGO_PKG_VERSION").to_owned(),
            build_features: enabled_build_features(),
        };
        let export =
            sign_environment_inventory(&inventory, &request, &key, Duration::from_secs(options.timeout_seconds), &cancel)
                .map_err(Error::other)?;
        let writer_cancel = cancel.clone();
        let receipt = tokio::task::spawn_blocking(move || save_signed_environment_export(&output, &export, &writer_cancel))
            .await
            .map_err(Error::other)?
            .map_err(Error::other)?;
        println!("tool=inventory.environment outcome=SUCCEEDED reason=COMPLETE");
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_logs(options: ConnectLogsOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            CaptureMode, IdentityStore, LocalLogConsent, LogCaptureRequest, LogProvenance, export_logs, save_signed_log_export,
        };
        use rand::{TryRng as _, rngs::SysRng};

        let key = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect logs requires an enrolled device identity"))?;
        let executable_sha256 = hash_current_executable()?;
        let produced_at_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(Error::other)
            .and_then(|duration| i64::try_from(duration.as_secs()).map_err(Error::other))?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = LogCaptureRequest {
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: options.schema_version,
            capability: options.capability,
            consent: LocalLogConsent {
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                expires_at_unix: options.consent_expires_at_unix,
                confirmed: options.acknowledge_l3,
            },
            produced_at_unix,
            expires_at_unix: options.expires_at_unix,
            nonce,
            mode: match options.mode {
                ConnectLogsMode::Batch => CaptureMode::Batch,
                ConnectLogsMode::Live => CaptureMode::Live,
            },
            duration: Duration::from_millis(options.duration_millis),
            max_events: options.max_events,
            provenance: LogProvenance::new(
                crate::version::build::COMMIT_HASH,
                executable_sha256,
                env!("CARGO_PKG_VERSION"),
                enabled_build_features(),
            ),
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let export = {
            let capture = export_logs(&request, &key, &cancel);
            tokio::pin!(capture);
            tokio::select! {
                biased;
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(Error::other)?;
                    cancel.cancel();
                    return Err(Error::other("log collection cancelled"));
                }
                result = capture.as_mut() => result.map_err(Error::other)?,
            }
        };
        let output = options.output;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || save_signed_log_export(&output, &export, &writer_cancel));
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };

        println!("tool=logs.capture outcome=SUCCEEDED reason=COMPLETE");
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_telemetry(command: ConnectTelemetryCommands) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            LocalOtlpHeaders, LocallyReviewedTraceArtifact, MAX_OTLP_BODY_BYTES, MAX_TELEMETRY_RESULT_BYTES, OtlpBatch,
            RecordedTrace, TelemetryDiagnosticResult, TelemetryProducerError, TelemetryTool, TraceRecordLimits, analyze_trace,
            export_trace_otlp_result, record_diagnostic_result, replay_trace_result, request_local_trace_capture,
        };
        use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};

        match command {
            ConnectTelemetryCommands::Record(options) => {
                let (key, request, _consent) = telemetry_context(&options.artifact)?;
                request.validate().map_err(Error::other)?;
                if options.duration_millis == 0
                    || options.duration_millis > 30_000
                    || options.max_spans == 0
                    || options.max_spans > 1_024
                {
                    return Err(Error::other("telemetry record limits are invalid"));
                }
                let cancel = CancellationToken::new();
                let started = Instant::now();
                let capture = request_local_trace_capture(
                    &options.artifact.state_dir,
                    options.artifact.consent_expires_at_unix,
                    TraceRecordLimits {
                        duration: Duration::from_millis(options.duration_millis),
                        max_spans: options.max_spans,
                    },
                    &cancel,
                );
                tokio::pin!(capture);
                let capture = tokio::select! {
                    biased;
                    signal = tokio::signal::ctrl_c() => {
                        signal.map_err(Error::other)?;
                        cancel.cancel();
                        return Err(Error::other("telemetry record cancelled"));
                    }
                    result = capture.as_mut() => result,
                };
                match capture {
                    Ok(capture) => {
                        let result = record_diagnostic_result(&request, capture, started.elapsed());
                        save_telemetry_result(&options.artifact, &request, &result, &key, &cancel, None)
                    }
                    Err(crate::connect::LocalTraceCaptureError::Producer(TelemetryProducerError::SourceUnavailable)) => {
                        let result = TelemetryDiagnosticResult::<RecordedTrace>::unsupported(
                            &request,
                            TelemetryTool::Record,
                            started.elapsed(),
                        );
                        println!("{}", serde_json::to_string(&result).map_err(Error::other)?);
                        Ok(())
                    }
                    Err(error) => Err(Error::other(error)),
                }
            }
            ConnectTelemetryCommands::Otlp(options) => {
                let (key, request, consent) = telemetry_context(&options.artifact)?;
                request.validate().map_err(Error::other)?;
                let body = read_bounded_stdin(MAX_OTLP_BODY_BYTES)?;
                let batch = OtlpBatch::new(body).map_err(Error::other)?;
                let endpoint = reqwest::Url::parse(&options.endpoint).map_err(|_| Error::other("invalid OTLP endpoint"))?;
                let mut headers = HeaderMap::new();
                if let Some(name) = options.authorization_env.as_deref() {
                    if !valid_environment_name(name) {
                        return Err(Error::other("invalid OTLP authorization environment variable name"));
                    }
                    let value = std::env::var(name).map_err(|_| Error::other("OTLP authorization is unavailable"))?;
                    let value = HeaderValue::from_str(&value).map_err(|_| Error::other("OTLP authorization is invalid"))?;
                    headers.insert(AUTHORIZATION, value);
                }
                let cancel = CancellationToken::new();
                let result = export_trace_otlp_result(
                    &request,
                    endpoint,
                    LocalOtlpHeaders::new(headers),
                    batch,
                    consent,
                    Duration::from_millis(options.timeout_millis),
                    &cancel,
                )
                .await
                .map_err(Error::other)?;
                save_telemetry_result(&options.artifact, &request, &result, &key, &cancel, None)
            }
            ConnectTelemetryCommands::Replay(options) => {
                let (key, request, consent) = telemetry_context(&options.artifact)?;
                request.validate().map_err(Error::other)?;
                let bytes = read_bounded_stdin(MAX_TELEMETRY_RESULT_BYTES)?;
                let cancel = CancellationToken::new();
                let result = replay_trace_result(
                    &request,
                    LocallyReviewedTraceArtifact::new(&bytes).map_err(Error::other)?,
                    consent,
                    &cancel,
                )
                .map_err(Error::other)?;
                let analysis = analyze_trace(
                    result
                        .data()
                        .ok_or_else(|| Error::other("telemetry replay returned no data"))?,
                    consent,
                    &cancel,
                )
                .map_err(Error::other)?;
                save_telemetry_result(
                    &options.artifact,
                    &request,
                    &result,
                    &key,
                    &cancel,
                    Some(serde_json::to_value(analysis).map_err(Error::other)?),
                )
            }
        }
    }
    .boxed()
}

fn telemetry_context(
    options: &ConnectTelemetryArtifactOpts,
) -> Result<(
    crate::connect::DeviceIdentity,
    crate::connect::TelemetryArtifactRequest,
    crate::connect::LocalTelemetryConsent,
)> {
    use crate::connect::{
        IdentityStore, LocalTelemetryConsent, TelemetryArtifactConsent, TelemetryArtifactRequest, TelemetryProvenance,
    };
    use rand::{TryRng as _, rngs::SysRng};

    let key = IdentityStore::new(options.state_dir.join("identity"))
        .load()
        .map_err(Error::other)?
        .ok_or_else(|| Error::other("connect telemetry requires an enrolled device identity"))?;
    let executable_sha256 = hash_current_executable()?;
    let produced_at_unix = unix_now()?;
    let remaining = options
        .consent_expires_at_unix
        .checked_sub(produced_at_unix)
        .and_then(|seconds| u64::try_from(seconds).ok())
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| Error::other("local telemetry consent is expired"))?;
    let consent = LocalTelemetryConsent::new(
        Instant::now()
            .checked_add(Duration::from_secs(remaining))
            .ok_or_else(|| Error::other("local telemetry consent is expired"))?,
    )
    .map_err(Error::other)?;
    let mut nonce = [0_u8; 32];
    SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
    let request = TelemetryArtifactRequest {
        organization_name: options.organization.clone(),
        cluster_name: options.cluster.clone(),
        device_name: options.device.clone(),
        run_uid: options.run_uid.clone(),
        artifact_uid: options.artifact_uid.clone(),
        schema_version: crate::connect::TELEMETRY_SCHEMA_VERSION,
        consent: TelemetryArtifactConsent {
            consent_uid: options.consent_uid.clone(),
            policy_revision: options.policy_revision,
            expires_at_unix: options.consent_expires_at_unix,
            confirmed: options.acknowledge_l3,
        },
        produced_at_unix,
        expires_at_unix: options.expires_at_unix,
        nonce,
        provenance: TelemetryProvenance::new(
            crate::version::build::COMMIT_HASH,
            executable_sha256,
            env!("CARGO_PKG_VERSION"),
            enabled_build_features(),
        ),
    };
    Ok((key, request, consent))
}

fn save_telemetry_result<T: serde::Serialize>(
    options: &ConnectTelemetryArtifactOpts,
    request: &crate::connect::TelemetryArtifactRequest,
    result: &crate::connect::TelemetryDiagnosticResult<T>,
    key: &crate::connect::DeviceIdentity,
    cancel: &CancellationToken,
    analysis: Option<serde_json::Value>,
) -> Result<()> {
    let export = crate::connect::encode_signed_telemetry_export(request, result, key, cancel).map_err(Error::other)?;
    let receipt = crate::connect::save_signed_telemetry_export(&options.output, &export, cancel).map_err(Error::other)?;
    println!(
        "{}",
        serde_json::json!({
            "toolId": export.tool.id(),
            "outcome": export.outcome.as_str(),
            "reasonCode": export.reason_code.as_str(),
            "artifactUid": receipt.artifact_uid,
            "archiveSizeBytes": receipt.archive_size_bytes,
            "archiveSha256": receipt.archive_sha256,
            "analysis": analysis,
            "upload": "NOT_PERFORMED",
        })
    );
    Ok(())
}

fn read_bounded_stdin(limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(limit.min(64 * 1024));
    std::io::stdin()
        .take(u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(Error::other("telemetry stdin is empty or exceeds its limit"));
    }
    Ok(bytes)
}

fn valid_environment_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

fn unix_now() -> Result<i64> {
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).map_err(Error::other)?;
    i64::try_from(duration.as_secs()).map_err(Error::other)
}

fn execute_connect_top(command: ConnectTopCommands) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            IdentityStore, LocalTopConsent, MAX_TOP_DURATION, MAX_TOP_EXPORT_VALIDITY, TOP_CLASSIFICATION, TopCaptureLimits,
            TopCaptureRequest, TopCaptureScope, capture_top_net,
        };

        let (tool_id, options) = match command {
            ConnectTopCommands::Api(options) => ("top.api", options),
            ConnectTopCommands::Disk(options) => ("top.disk", options),
            ConnectTopCommands::Locks(options) => ("top.locks", options),
            ConnectTopCommands::Net(options) => ("top.net", options),
            ConnectTopCommands::Rpc(options) => ("top.rpc", options),
        };
        let window = Duration::from_millis(options.window_millis);
        let export_validity = Duration::from_secs(options.export_validity_seconds);
        if window.is_zero() || window > MAX_TOP_DURATION || export_validity.is_zero() || export_validity > MAX_TOP_EXPORT_VALIDITY
        {
            return Err(Error::other("connect_top_limits_invalid"));
        }

        if matches!(tool_id, "top.api" | "top.disk" | "top.locks" | "top.rpc") {
            let offline_key_id = options
                .offline_key_id
                .ok_or_else(|| Error::other("--offline-key-id must select an existing offline identity"))?;
            let input = crate::connect::diagnostics::LocalTopRequest {
                offline_key_id,
                organization_name: options.organization,
                cluster_name: options.cluster,
                device_name: options.device,
                run_uid: options.run_uid,
                artifact_uid: options.artifact_uid,
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                consent_expires_at_unix: options.consent_expires_at_unix,
                acknowledge_l3: options.acknowledge_l3,
                run_expires_at_unix: options.run_expires_at_unix,
                window_millis: options.window_millis,
                export_validity_seconds: options.export_validity_seconds,
            };
            let cancel = CancellationToken::new();
            let capture = async {
                match tool_id {
                    "top.api" => crate::connect::request_local_top_api(&options.state_dir, input, &cancel).await,
                    "top.disk" => crate::connect::request_local_top_disk(&options.state_dir, input, &cancel).await,
                    "top.locks" => crate::connect::request_local_top_locks(&options.state_dir, input, &cancel).await,
                    "top.rpc" => crate::connect::request_local_top_rpc(&options.state_dir, input, &cancel).await,
                    _ => unreachable!("closed local top command"),
                }
            };
            tokio::pin!(capture);
            let export = tokio::select! {
                biased;
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(Error::other)?;
                    cancel.cancel();
                    return match capture.await {
                        Err(error) => Err(Error::other(error)),
                        Ok(_) => Err(Error::other("top collection cancelled")),
                    };
                }
                result = &mut capture => result.map_err(Error::other)?,
            };
            let writer_cancel = cancel.clone();
            let mut writer = tokio::task::spawn_blocking(move || {
                crate::connect::diagnostics::save_top_archive(
                    &options.output,
                    &export.artifact_uid,
                    &export.archive_bytes,
                    &export.archive_sha256,
                    &writer_cancel,
                )
            });
            let receipt = tokio::select! {
                biased;
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(Error::other)?; cancel.cancel();
                    writer.await.map_err(Error::other)?.map_err(Error::other)?
                }
                result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
            };
            println!(
                "artifact={} bytes={} sha256={}",
                receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
            );
            println!("upload=not-performed");
            return Ok(());
        }
        if options.offline_key_id.is_some() {
            return Err(Error::other("--offline-key-id is only supported for top api, disk, locks or rpc"));
        }
        let identity = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect top requires an enrolled device identity"))?;
        let request = TopCaptureRequest {
            scope: TopCaptureScope {
                organization_name: options.organization,
                cluster_name: options.cluster,
                device_name: options.device,
                run_uid: options.run_uid,
                artifact_uid: options.artifact_uid,
                policy_revision: options.policy_revision,
                run_expires_at_unix: options.run_expires_at_unix,
                executable_sha256: hash_current_executable()?,
                build_features: enabled_build_features(),
                consent: LocalTopConsent {
                    uid: options.consent_uid,
                    tool_id: tool_id.to_owned(),
                    classification: TOP_CLASSIFICATION.to_owned(),
                    active: options.acknowledge_l3,
                    expires_at_unix: options.consent_expires_at_unix,
                },
            },
            limits: TopCaptureLimits::default(),
            window,
            export_validity,
        };
        let cancel = CancellationToken::new();
        match tool_id {
            "top.net" => {
                let result = await_top_capture(capture_top_net(&request, &cancel), &cancel).await?;
                finish_top_capture(&request, result, &identity, options.output, &cancel).await
            }
            _ => unreachable!("closed top command"),
        }
    }
    .boxed()
}

async fn await_top_capture<T, F>(future: F, cancel: &CancellationToken) -> Result<crate::connect::TopResult<T>>
where
    T: serde::Serialize,
    F: std::future::Future<Output = std::result::Result<crate::connect::TopResult<T>, crate::connect::TopCaptureError>>,
{
    tokio::pin!(future);
    tokio::select! {
        biased;
        signal = tokio::signal::ctrl_c() => {
            signal.map_err(Error::other)?;
            cancel.cancel();
            future.await.map_err(Error::other)
        }
        result = future.as_mut() => result.map_err(Error::other),
    }
}

fn finish_top_capture<'a, T: serde::Serialize + Send + 'a>(
    request: &'a crate::connect::TopCaptureRequest,
    result: crate::connect::TopResult<T>,
    identity: &'a crate::connect::DeviceIdentity,
    output: std::path::PathBuf,
    cancel: &'a CancellationToken,
) -> BoxFuture<'a, Result<()>> {
    async move {
        use crate::connect::{TopOutcome, save_signed_top_export, sign_top_export};

        println!("result={}", serde_json::to_string(&result).map_err(Error::other)?);
        std::io::stdout().flush()?;
        if !matches!(result.outcome, TopOutcome::Succeeded | TopOutcome::Partial) {
            return Err(Error::other(format!(
                "top capture ended with {} ({})",
                result.outcome.as_str(),
                result.reason_code.as_str()
            )));
        }

        let export = sign_top_export(request, &result, identity, cancel).map_err(Error::other)?;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || save_signed_top_export(&output, &export, &writer_cancel));
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_client_performance(options: ConnectClientPerformanceOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            ClientOperation, ClientOutcome, ClientPerformanceRequest, ClientProvenance, HttpClientProbe, IdentityStore,
            LocalClientConsent, measure_client, read_protected_client_credential, save_signed_client_export, sign_client_export,
            validate_client_limits,
        };
        use rand::{TryRng as _, rngs::SysRng};
        use zeroize::Zeroizing;

        let duration = Duration::from_millis(options.duration_millis);
        validate_client_limits(duration, options.traffic_bytes).map_err(Error::other)?;
        let key = if let Some(offline_key_id) = options.offline_key_id.as_deref() {
            crate::connect::load_selected_offline_key(&options.state_dir, offline_key_id).map_err(Error::other)?
        } else {
            IdentityStore::new(options.state_dir.join("identity"))
                .load()
                .map_err(Error::other)?
                .ok_or_else(|| Error::other("connect client performance requires an enrolled device identity"))?
        };
        let access_key = read_protected_client_credential(&options.access_key_file).map_err(Error::other)?;
        let secret_key = read_protected_client_credential(&options.secret_key_file).map_err(Error::other)?;
        let session_token = options
            .session_token_file
            .as_deref()
            .map(read_protected_client_credential)
            .transpose()
            .map_err(Error::other)?
            .unwrap_or_else(|| Zeroizing::new(String::new()));
        let root_ca = if let Some(path) = options.ca_file.as_deref() {
            const MAX_ROOT_CA_BYTES: u64 = 1_048_576;
            let mut bytes = Vec::with_capacity(16 * 1024);
            std::fs::File::open(path)?
                .take(MAX_ROOT_CA_BYTES + 1)
                .read_to_end(&mut bytes)?;
            let max_bytes = usize::try_from(MAX_ROOT_CA_BYTES).map_err(Error::other)?;
            if bytes.len() > max_bytes {
                return Err(Error::other("connect client root CA exceeds the 1048576-byte limit"));
            }
            Some(bytes)
        } else {
            None
        };
        let probe = HttpClientProbe::new(
            &options.endpoint,
            root_ca.as_deref(),
            options.proxy.as_deref(),
            access_key,
            secret_key,
            session_token,
            duration,
        )
        .map_err(Error::other)?;
        let executable_sha256 = hash_current_executable()?;
        let produced_at_unix = unix_now()?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = ClientPerformanceRequest {
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: options.schema_version,
            capability: options.capability,
            consent: LocalClientConsent {
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                expires_at_unix: options.consent_expires_at_unix,
                confirmed: options.acknowledge_l1,
            },
            produced_at_unix,
            expires_at_unix: options.expires_at_unix,
            nonce,
            duration,
            operation: match options.operation {
                ConnectClientPerformanceOperation::Get => ClientOperation::GetObject,
                ConnectClientPerformanceOperation::Put => ClientOperation::PutObject,
            },
            traffic_bytes: options.traffic_bytes,
            target_alias: options.target_alias,
            provenance: ClientProvenance::new(
                crate::version::build::COMMIT_HASH,
                executable_sha256,
                env!("CARGO_PKG_VERSION"),
                enabled_build_features(),
            ),
        };
        let cancel = CancellationToken::new();
        let measurement = measure_client(&request, &probe, &cancel);
        tokio::pin!(measurement);
        let measurement = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                measurement.await.map_err(Error::other)?
            }
            result = measurement.as_mut() => result.map_err(Error::other)?,
        };
        let target_json = serde_json::to_string(&measurement.target).map_err(Error::other)?;
        println!(
            "tool=performance.client outcome={} reason={}",
            measurement.result.outcome().as_str(),
            measurement.result.reason_code().as_str()
        );
        println!("target={target_json}");
        std::io::stdout().flush()?;
        if measurement.result.outcome() != ClientOutcome::Succeeded {
            return Err(Error::other(format!(
                "client performance collection ended with {}",
                measurement.result.outcome().as_str()
            )));
        }

        let export = sign_client_export(&request, &measurement, &key, &cancel).map_err(Error::other)?;
        let output = options.output;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || save_signed_client_export(&output, &export, &writer_cancel));
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_object_performance(options: ConnectObjectPerformanceOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            IdentityStore, LocalObjectConsent, ObjectOperation, ObjectOutcome, ObjectPerformanceRequest, ObjectProvenance,
            S3ObjectProbe, measure_object, read_protected_object_credential, save_signed_object_export, sign_object_export,
            validate_object_limits,
        };
        use rand::{TryRng as _, rngs::SysRng};
        use zeroize::Zeroizing;

        let duration = Duration::from_millis(options.duration_millis);
        let operation = match options.operation {
            ConnectObjectPerformanceOperation::Get => ObjectOperation::GetObject,
            ConnectObjectPerformanceOperation::Put => ObjectOperation::PutObject,
        };
        validate_object_limits(duration, operation, options.traffic_bytes).map_err(Error::other)?;
        let key = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect object performance requires an enrolled device identity"))?;
        let access_key = read_protected_object_credential(&options.access_key_file).map_err(Error::other)?;
        let secret_key = read_protected_object_credential(&options.secret_key_file).map_err(Error::other)?;
        let session_token = options
            .session_token_file
            .as_deref()
            .map(read_protected_object_credential)
            .transpose()
            .map_err(Error::other)?
            .unwrap_or_else(|| Zeroizing::new(String::new()));
        let root_ca = if let Some(path) = options.ca_file.as_deref() {
            const MAX_ROOT_CA_BYTES: u64 = 1_048_576;
            let mut bytes = Vec::with_capacity(16 * 1024);
            std::fs::File::open(path)?
                .take(MAX_ROOT_CA_BYTES + 1)
                .read_to_end(&mut bytes)?;
            let max_bytes = usize::try_from(MAX_ROOT_CA_BYTES).map_err(Error::other)?;
            if bytes.len() > max_bytes {
                return Err(Error::other("connect object root CA exceeds the 1048576-byte limit"));
            }
            Some(bytes)
        } else {
            None
        };
        let probe = S3ObjectProbe::new(
            &options.endpoint,
            root_ca.as_deref(),
            options.proxy.as_deref(),
            access_key,
            secret_key,
            session_token,
            duration,
        )
        .map_err(Error::other)?;
        let executable_sha256 = hash_current_executable()?;
        let produced_at_unix = unix_now()?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = ObjectPerformanceRequest {
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: options.schema_version,
            capability: options.capability,
            consent: LocalObjectConsent {
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                expires_at_unix: options.consent_expires_at_unix,
                confirmed: options.acknowledge_l1,
            },
            produced_at_unix,
            expires_at_unix: options.expires_at_unix,
            nonce,
            duration,
            operation,
            traffic_bytes: options.traffic_bytes,
            target_alias: options.target_alias,
            provenance: ObjectProvenance::new(
                crate::version::build::COMMIT_HASH,
                executable_sha256,
                env!("CARGO_PKG_VERSION"),
                enabled_build_features(),
            ),
        };
        let cancel = CancellationToken::new();
        let measurement = measure_object(&request, &probe, &cancel);
        tokio::pin!(measurement);
        let measurement = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                measurement.await.map_err(Error::other)?
            }
            result = measurement.as_mut() => result.map_err(Error::other)?,
        };
        let target_json = serde_json::to_string(&measurement.target).map_err(Error::other)?;
        println!(
            "tool=performance.object outcome={} reason={}",
            measurement.result.outcome().as_str(),
            measurement.result.reason_code().as_str()
        );
        println!("target={target_json}");
        std::io::stdout().flush()?;
        if measurement.result.outcome() != ObjectOutcome::Succeeded {
            return Err(Error::other(format!(
                "object performance collection ended with {}",
                measurement.result.outcome().as_str()
            )));
        }

        let export = sign_object_export(&request, &measurement, &key, &cancel).map_err(Error::other)?;
        let output = options.output;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || save_signed_object_export(&output, &export, &writer_cancel));
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_site_replication_performance(
    options: ConnectSiteReplicationPerformanceOpts,
) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            IdentityStore, LocalSiteReplicationConsent, S3SiteReplicationProbe, SiteReplicationCredentials,
            SiteReplicationEndpoint, SiteReplicationOutcome, SiteReplicationPerformanceRequest, SiteReplicationProvenance,
            measure_site_replication, read_protected_site_replication_credential, save_signed_site_replication_export,
            sign_site_replication_export, validate_site_replication_limits,
        };
        use rand::{TryRng as _, rngs::SysRng};
        use zeroize::Zeroizing;

        let duration = Duration::from_millis(options.duration_millis);
        let late_arrival_cleanup = Duration::from_millis(options.late_arrival_cleanup_millis);
        validate_site_replication_limits(duration, options.traffic_bytes, late_arrival_cleanup).map_err(Error::other)?;
        let key = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect site-replication performance requires an enrolled device identity"))?;
        let source_access_key =
            read_protected_site_replication_credential(&options.source_access_key_file).map_err(Error::other)?;
        let source_secret_key =
            read_protected_site_replication_credential(&options.source_secret_key_file).map_err(Error::other)?;
        let source_session_token = options
            .source_session_token_file
            .as_deref()
            .map(read_protected_site_replication_credential)
            .transpose()
            .map_err(Error::other)?
            .unwrap_or_else(|| Zeroizing::new(String::new()));
        let destination_access_key =
            read_protected_site_replication_credential(&options.destination_access_key_file).map_err(Error::other)?;
        let destination_secret_key =
            read_protected_site_replication_credential(&options.destination_secret_key_file).map_err(Error::other)?;
        let destination_session_token = options
            .destination_session_token_file
            .as_deref()
            .map(read_protected_site_replication_credential)
            .transpose()
            .map_err(Error::other)?
            .unwrap_or_else(|| Zeroizing::new(String::new()));
        let source_ca = read_optional_root_ca(options.source_ca_file.as_deref(), "source")?;
        let destination_ca = read_optional_root_ca(options.destination_ca_file.as_deref(), "destination")?;
        let source = SiteReplicationEndpoint::new(
            options.source_alias.clone(),
            options.source_deployment_id.clone(),
            &options.source_endpoint,
            source_ca.as_deref(),
            SiteReplicationCredentials {
                access_key: source_access_key,
                secret_key: source_secret_key,
                session_token: source_session_token,
            },
            duration,
        )
        .map_err(Error::other)?;
        let destination = SiteReplicationEndpoint::new(
            options.destination_alias.clone(),
            options.destination_deployment_id.clone(),
            &options.destination_endpoint,
            destination_ca.as_deref(),
            SiteReplicationCredentials {
                access_key: destination_access_key,
                secret_key: destination_secret_key,
                session_token: destination_session_token,
            },
            duration,
        )
        .map_err(Error::other)?;
        let probe = S3SiteReplicationProbe::new(source, destination);
        let executable_sha256 = hash_current_executable()?;
        let produced_at_unix = unix_now()?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = SiteReplicationPerformanceRequest {
            organization_name: options.organization,
            cluster_name: options.cluster,
            destination_cluster_name: options.destination_cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: options.schema_version,
            capability: options.capability,
            consent: LocalSiteReplicationConsent {
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                expires_at_unix: options.consent_expires_at_unix,
                nonce,
                confirmed: options.acknowledge_l2,
            },
            produced_at_unix,
            expires_at_unix: options.expires_at_unix,
            duration,
            traffic_bytes: options.traffic_bytes,
            source_alias: options.source_alias,
            source_deployment_id: options.source_deployment_id,
            destination_alias: options.destination_alias,
            destination_deployment_id: options.destination_deployment_id,
            scratch_bucket: options.scratch_bucket,
            late_arrival_cleanup,
            provenance: SiteReplicationProvenance::new(
                crate::version::build::COMMIT_HASH,
                executable_sha256,
                env!("CARGO_PKG_VERSION"),
                enabled_build_features(),
            ),
        };
        let cancel = CancellationToken::new();
        let measurement = measure_site_replication(&request, &probe, &cancel);
        tokio::pin!(measurement);
        let measurement = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                measurement.await.map_err(Error::other)?
            }
            result = measurement.as_mut() => result.map_err(Error::other)?,
        };
        let target_json = serde_json::to_string(&measurement.target).map_err(Error::other)?;
        println!(
            "tool=performance.siteReplication outcome={} reason={}",
            measurement.result.outcome().as_str(),
            measurement.result.reason_code().as_str()
        );
        println!("target={target_json}");
        std::io::stdout().flush()?;

        // Measurement cancellation has already completed bounded late-arrival
        // cleanup. Preserve that terminal result in the signed offline artifact.
        let writer_cancel = CancellationToken::new();
        let export = sign_site_replication_export(&request, &measurement, &key, &writer_cancel).map_err(Error::other)?;
        let output = options.output;
        let save_cancel = writer_cancel.clone();
        let receipt = tokio::task::spawn_blocking(move || save_signed_site_replication_export(&output, &export, &save_cancel))
            .await
            .map_err(Error::other)?
            .map_err(Error::other)?;
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        if measurement.result.outcome() != SiteReplicationOutcome::Succeeded {
            return Err(Error::other(format!(
                "site-replication performance collection ended with {}",
                measurement.result.outcome().as_str()
            )));
        }
        Ok(())
    }
    .boxed()
}

fn read_optional_root_ca(path: Option<&std::path::Path>, label: &str) -> Result<Option<Vec<u8>>> {
    let Some(path) = path else {
        return Ok(None);
    };
    const MAX_ROOT_CA_BYTES: u64 = 1_048_576;
    let mut bytes = Vec::with_capacity(16 * 1024);
    std::fs::File::open(path)?
        .take(MAX_ROOT_CA_BYTES + 1)
        .read_to_end(&mut bytes)?;
    let max_bytes = usize::try_from(MAX_ROOT_CA_BYTES).map_err(Error::other)?;
    if bytes.len() > max_bytes {
        return Err(Error::other(format!(
            "connect site-replication {label} root CA exceeds the 1048576-byte limit"
        )));
    }
    Ok(Some(bytes))
}

fn read_relay_root_ca(path: &std::path::Path) -> Result<Vec<u8>> {
    const MAX_ROOT_CA_BYTES: u64 = 1_048_576;
    let mut bytes = Vec::with_capacity(16 * 1024);
    std::fs::File::open(path)?
        .take(MAX_ROOT_CA_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() as u64 > MAX_ROOT_CA_BYTES {
        return Err(Error::other("connect relay root CA is empty or exceeds the 1048576-byte limit"));
    }
    Ok(bytes)
}

fn execute_connect_drive_performance(options: ConnectDrivePerformanceOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            DriveOutcome, DrivePerformanceRequest, DriveProvenance, IdentityStore, LocalDriveConsent, measure_drive,
            save_signed_drive_export, sign_drive_export, validate_drive_limits,
        };
        use rand::{TryRng as _, rngs::SysRng};

        let duration = Duration::from_millis(options.duration_millis);
        validate_drive_limits(duration, options.scratch_bytes, options.block_bytes).map_err(Error::other)?;
        let key = IdentityStore::new(options.state_dir.join("identity"))
            .load()
            .map_err(Error::other)?
            .ok_or_else(|| Error::other("connect drive performance requires an enrolled device identity"))?;
        let executable_sha256 = hash_current_executable()?;
        let produced_at_unix = unix_now()?;
        let mut nonce = [0_u8; 32];
        SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
        let request = DrivePerformanceRequest {
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: options.schema_version,
            capability: options.capability,
            consent: LocalDriveConsent {
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                expires_at_unix: options.consent_expires_at_unix,
                confirmed: options.acknowledge_l1,
            },
            produced_at_unix,
            expires_at_unix: options.expires_at_unix,
            nonce,
            duration,
            target_alias: "drive-1".to_owned(),
            scratch_root: options.scratch_dir,
            scratch_bytes: options.scratch_bytes,
            block_bytes: options.block_bytes,
            provenance: DriveProvenance::new(
                crate::version::build::COMMIT_HASH,
                executable_sha256,
                env!("CARGO_PKG_VERSION"),
                enabled_build_features(),
            ),
        };
        let cancel = CancellationToken::new();
        let measurement = measure_drive(&request, &cancel);
        tokio::pin!(measurement);
        let measurement = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                measurement.await.map_err(Error::other)?
            }
            result = measurement.as_mut() => result.map_err(Error::other)?,
        };
        let target_json = serde_json::to_string(&measurement.target).map_err(Error::other)?;
        println!(
            "tool=performance.drive outcome={} reason={}",
            measurement.result.outcome().as_str(),
            measurement.result.reason_code().as_str()
        );
        println!("target={target_json}");
        std::io::stdout().flush()?;
        if measurement.result.outcome() != DriveOutcome::Succeeded {
            return Err(Error::other(format!(
                "drive performance collection ended with {}",
                measurement.result.outcome().as_str()
            )));
        }

        let export = sign_drive_export(&request, &measurement, &key, &cancel).map_err(Error::other)?;
        let output = options.output;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || save_signed_drive_export(&output, &export, &writer_cancel));
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_network_performance(options: ConnectNetworkPerformanceOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        let cancel = CancellationToken::new();
        let request = crate::connect::LocalNetworkRequest {
            offline_key_id: options.offline_key_id,
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            consent_uid: options.consent_uid,
            policy_revision: options.policy_revision,
            consent_expires_at_unix: options.consent_expires_at_unix,
            acknowledge_l1: options.acknowledge_l1,
            expires_at_unix: options.expires_at_unix,
            duration_millis: options.duration_millis,
            traffic_bytes: options.traffic_bytes,
        };
        let capture = crate::connect::request_local_network(&options.state_dir, request, &cancel);
        tokio::pin!(capture);
        let archive = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                return match capture.await {
                    Err(error) => Err(Error::other(error)),
                    Ok(_) => Err(Error::other("network performance collection cancelled")),
                };
            }
            result = &mut capture => result.map_err(Error::other)?,
        };
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || {
            crate::connect::diagnostics::save_top_archive(
                &options.output,
                &archive.artifact_uid,
                &archive.archive_bytes,
                &archive.archive_sha256,
                &writer_cancel,
            )
        });
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };
        println!("tool=performance.network");
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_health(options: ConnectHealthOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        let cancel = CancellationToken::new();
        let request = crate::connect::LocalHealthRequest {
            offline_key_id: options.offline_key_id,
            organization_name: options.organization,
            cluster_name: options.cluster,
            device_name: options.device,
            run_uid: options.run_uid,
            artifact_uid: options.artifact_uid,
            schema_version: 1,
            capability: crate::connect::HEALTH_SERVICE_CAPABILITY.to_owned(),
            consent_uid: options.consent_uid,
            policy_revision: options.policy_revision,
            consent_expires_at_unix: options.consent_expires_at_unix,
            acknowledge_l0: options.acknowledge_l0,
            expires_at_unix: options.expires_at_unix,
        };
        let capture = crate::connect::request_local_health(&options.state_dir, request, &cancel);
        tokio::pin!(capture);
        let archive = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                return match capture.await {
                    Err(error) => Err(Error::other(error)),
                    Ok(_) => Err(Error::other("health collection cancelled")),
                };
            }
            result = &mut capture => result.map_err(Error::other)?,
        };
        let size = archive.archive_bytes.len();
        let sha256 = archive.archive_sha256.clone();
        let artifact_uid = archive.artifact_uid.clone();
        let output = options.output;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || {
            crate::connect::save_signed_health_export(&output, &archive.archive_bytes, &archive.artifact_uid, &writer_cancel)
        });
        tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?;
                return Err(Error::other("health export cancelled"));
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        }
        println!("tool=health.check outcome=PARTIAL");
        println!("artifact={artifact_uid} bytes={size} sha256={sha256}");
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn execute_connect_profile(options: ConnectProfileOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            IdentityStore, LocalProfileConsent, ProfileCaptureRequest, ProfileProvenance, ThreadProfileScope, export_cpu_profile,
            export_memory_profile, export_thread_profile, save_signed_profile_export,
        };
        use rand::{TryRng as _, rngs::SysRng};

        let service_profile = (options.tool == ConnectProfileTool::Threads && options.thread_scope.is_some())
            || (options.tool != ConnectProfileTool::Threads && options.offline_key_id.is_some());
        if options.tool != ConnectProfileTool::Threads && options.thread_scope.is_some() {
            return Err(Error::other("--thread-scope is valid only for the threads profile"));
        }
        if !service_profile && options.offline_key_id.is_some() {
            return Err(Error::other("--offline-key-id is valid only for a service profile"));
        }
        let cancel = tokio_util::sync::CancellationToken::new();
        let export = if service_profile {
            let native_threads = options.thread_scope == Some(ConnectThreadProfileScope::NativeThreads);
            let offline_key_id = options
                .offline_key_id
                .ok_or_else(|| Error::other("--offline-key-id must explicitly select an existing offline identity"))?;
            let input = crate::connect::diagnostics::LocalRuntimeProfileRequest {
                offline_key_id,
                organization_name: options.organization,
                cluster_name: options.cluster,
                device_name: options.device,
                run_uid: options.run_uid,
                artifact_uid: options.artifact_uid,
                schema_version: options.schema_version,
                capability: options.capability,
                consent_uid: options.consent_uid,
                policy_revision: options.policy_revision,
                consent_expires_at_unix: options.consent_expires_at_unix,
                acknowledge_l3: options.acknowledge_l3,
                expires_at_unix: options.expires_at_unix,
                duration_millis: options.duration_millis,
                sample_period_micros: options.sample_period_micros,
            };
            let capture = async {
                if native_threads {
                    crate::connect::request_local_native_threads_profile(&options.state_dir, input, &cancel).await
                } else {
                    crate::connect::request_local_runtime_profile(&options.state_dir, input, &cancel).await
                }
            };
            tokio::pin!(capture);
            tokio::select! {
                biased;
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(Error::other)?;
                    cancel.cancel();
                    return match capture.await {
                        Err(error) => Err(Error::other(error)),
                        Ok(_) => Err(Error::other("profile collection cancelled")),
                    };
                }
                result = &mut capture => result.map_err(Error::other)?,
            }
        } else {
            let key = IdentityStore::new(options.state_dir.join("identity"))
                .load()
                .map_err(Error::other)?
                .ok_or_else(|| Error::other("connect profile requires an enrolled device identity"))?;
            let executable_sha256 = hash_current_executable()?;
            let produced_at_unix = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(Error::other)
                .and_then(|duration| i64::try_from(duration.as_secs()).map_err(Error::other))?;
            let mut nonce = [0_u8; 32];
            SysRng.try_fill_bytes(&mut nonce).map_err(Error::other)?;
            let request = ProfileCaptureRequest {
                organization_name: options.organization,
                cluster_name: options.cluster,
                device_name: options.device,
                run_uid: options.run_uid,
                artifact_uid: options.artifact_uid,
                schema_version: options.schema_version,
                capability: options.capability,
                consent: LocalProfileConsent {
                    consent_uid: options.consent_uid,
                    policy_revision: options.policy_revision,
                    expires_at_unix: options.consent_expires_at_unix,
                    confirmed: options.acknowledge_l3,
                },
                produced_at_unix,
                expires_at_unix: options.expires_at_unix,
                nonce,
                duration: Duration::from_millis(options.duration_millis),
                sample_period: Duration::from_micros(options.sample_period_micros),
                provenance: ProfileProvenance::new(
                    crate::version::build::COMMIT_HASH,
                    executable_sha256,
                    env!("CARGO_PKG_VERSION"),
                    enabled_build_features(),
                ),
            };

            {
                let capture = async {
                    match options.tool {
                        ConnectProfileTool::Cpu => {
                            if options.thread_scope.is_some() {
                                return Err(Error::other("--thread-scope is valid only for the threads profile"));
                            }
                            export_cpu_profile(&request, &key, &cancel).await.map_err(Error::other)
                        }
                        ConnectProfileTool::Memory => {
                            if options.thread_scope.is_some() {
                                return Err(Error::other("--thread-scope is valid only for the threads profile"));
                            }
                            export_memory_profile(&request, &key, &cancel).await.map_err(Error::other)
                        }
                        ConnectProfileTool::Threads => {
                            let scope = match options.thread_scope {
                                Some(ConnectThreadProfileScope::TokioRuntime) => ThreadProfileScope::TokioRuntime,
                                Some(ConnectThreadProfileScope::NativeThreads) => ThreadProfileScope::NativeThreads,
                                None => return Err(Error::other("--thread-scope is required for the threads profile")),
                            };
                            export_thread_profile(&request, scope, &key, &cancel)
                                .await
                                .map_err(Error::other)
                        }
                    }
                };
                tokio::pin!(capture);
                tokio::select! {
                    biased;
                    signal = tokio::signal::ctrl_c() => {
                        signal.map_err(Error::other)?;
                        cancel.cancel();
                        return Err(Error::other("profile collection cancelled"));
                    }
                    result = capture.as_mut() => result?,
                }
            }
        };
        let tool = export.tool;
        let outcome = export.outcome;
        let reason_code = export.reason_code;
        let output = options.output;
        let writer_cancel = cancel.clone();
        let mut writer = tokio::task::spawn_blocking(move || save_signed_profile_export(&output, &export, &writer_cancel));
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancel.cancel();
                writer.await.map_err(Error::other)?.map_err(Error::other)?
            }
            result = &mut writer => result.map_err(Error::other)?.map_err(Error::other)?,
        };

        println!("tool={} outcome={} reason={}", tool.id(), outcome.as_str(), reason_code.as_str());
        println!(
            "artifact={} bytes={} sha256={}",
            receipt.artifact_uid, receipt.archive_size_bytes, receipt.archive_sha256
        );
        println!("upload=not-performed");
        Ok(())
    }
    .boxed()
}

fn hash_current_executable() -> Result<String> {
    use sha2::{Digest as _, Sha256};

    const MAX_EXECUTABLE_BYTES: u64 = 8_589_934_592;
    let path = std::env::current_exe().map_err(Error::other)?;
    let mut file = std::fs::File::open(path).map_err(Error::other)?;
    let metadata = file.metadata().map_err(Error::other)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_EXECUTABLE_BYTES {
        return Err(Error::other("current executable is outside the diagnostic provenance limit"));
    }
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut read_bytes = 0_u64;
    loop {
        let count = file.read(&mut buffer).map_err(Error::other)?;
        if count == 0 {
            break;
        }
        read_bytes = read_bytes
            .checked_add(u64::try_from(count).map_err(Error::other)?)
            .ok_or_else(|| Error::other("current executable is outside the diagnostic provenance limit"))?;
        if read_bytes > MAX_EXECUTABLE_BYTES {
            return Err(Error::other("current executable is outside the diagnostic provenance limit"));
        }
        hasher.update(&buffer[..count]);
    }
    if read_bytes != metadata.len() {
        return Err(Error::other("current executable changed while hashing diagnostic provenance"));
    }
    Ok(hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower))
}

fn enabled_build_features() -> Vec<String> {
    let mut features = Vec::new();
    for (enabled, name) in [
        (cfg!(feature = "connect-e2e-short-credentials"), "connect-e2e-short-credentials"),
        (cfg!(feature = "dial9"), "dial9"),
        (cfg!(feature = "e2e-test-hooks"), "e2e-test-hooks"),
        (cfg!(feature = "ftps"), "ftps"),
        (cfg!(feature = "full"), "full"),
        (cfg!(feature = "gcs"), "gcs"),
        (cfg!(feature = "hotpath"), "hotpath"),
        (cfg!(feature = "hotpath-alloc"), "hotpath-alloc"),
        (cfg!(feature = "hotpath-cpu"), "hotpath-cpu"),
        (cfg!(feature = "io-scheduler-debug"), "io-scheduler-debug"),
        (cfg!(feature = "license"), "license"),
        (cfg!(feature = "metrics-gpu"), "metrics-gpu"),
        (cfg!(feature = "offline-enrollment-e2e-root"), "offline-enrollment-e2e-root"),
        (cfg!(feature = "pyroscope"), "pyroscope"),
        (cfg!(feature = "m-compatible"), "m-compatible"),
        (cfg!(feature = "sftp"), "sftp"),
        (cfg!(feature = "swift"), "swift"),
        (cfg!(feature = "tracing-chunk-debug"), "tracing-chunk-debug"),
        (cfg!(feature = "webdav"), "webdav"),
    ] {
        if enabled {
            features.push(name.to_owned());
        }
    }
    features
}

fn execute_connect_license(command: ConnectLicenseCommands) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            CredentialStore, HeartbeatConfig, IdentityStore, LicenseRenewalClient, LicenseRenewalOutcome, ProxyConfig,
            apply_license_artifact, inspect_installed_license, verify_license_artifact,
        };

        let scope = match &command {
            ConnectLicenseCommands::Import(options) | ConnectLicenseCommands::Verify(options) => &options.scope,
            ConnectLicenseCommands::Show(options) => options,
            ConnectLicenseCommands::Renew(options) => &options.scope,
            ConnectLicenseCommands::RelayExport(options) => &options.scope,
            ConnectLicenseCommands::RelayImport(options) => &options.scope,
        };
        if let ConnectLicenseCommands::Renew(options) = &command {
            let context = license_context(scope).map_err(Error::other)?;
            let root_ca_pem = std::fs::read(&options.ca_file).map_err(Error::other)?;
            let mut config = HeartbeatConfig::new(
                &options.endpoint,
                root_ca_pem,
                IdentityStore::new(scope.state_dir.join("identity")),
                CredentialStore::new(scope.state_dir.join("credential")),
                scope.state_dir.join("heartbeat/state.json"),
            );
            config.proxy = ProxyConfig::from_env().map_err(Error::other)?;
            let outcome = LicenseRenewalClient::new(config)
                .map_err(Error::other)?
                .renew_installed(&scope.state_dir, &context)
                .await
                .map_err(Error::other)?;
            match outcome {
                LicenseRenewalOutcome::Requested => println!("{{\"status\":\"REQUESTED\"}}"),
                LicenseRenewalOutcome::Pending { replacement_license_uid } => println!(
                    "{}",
                    serde_json::json!({
                        "status": "PENDING",
                        "replacementLicenseUid": replacement_license_uid,
                    })
                ),
                LicenseRenewalOutcome::Installed(report) => print_license_report(&report)?,
            }
            return Ok(());
        }
        if let ConnectLicenseCommands::RelayExport(options) = &command {
            let context = license_context(scope).map_err(Error::other)?;
            let exported = crate::connect::export_service_license_relay(
                &options.artifact,
                &options.envelope,
                &options.transfer_uid,
                &scope.state_dir,
                &context,
                options.acknowledge_reviewed,
            )
            .map_err(Error::other)?;
            println!("{}", serde_json::to_string(&exported).map_err(Error::other)?);
            return Ok(());
        }
        if let ConnectLicenseCommands::RelayImport(options) = &command {
            let context = license_context(scope).map_err(Error::other)?;
            let signer = crate::connect::DestinationReceiptSigner::from_private_key_file(
                &options.receipt_signing_key_file,
                options.receipt_key_id.clone(),
            )
            .map_err(Error::other)?;
            let received = crate::connect::receive_service_license_relay(
                &options.envelope,
                &scope.state_dir,
                &context,
                &signer,
                options.acknowledge_reviewed,
            )
            .map_err(Error::other)?;
            std::io::stdout().write_all(&received.receipt_bytes)?;
            std::io::stdout().write_all(b"\n")?;
            return Ok(());
        }
        let context = license_context(scope);
        let report = match context {
            Ok(context) => match &command {
                ConnectLicenseCommands::Import(options) => apply_license_artifact(&options.artifact, &scope.state_dir, &context),
                ConnectLicenseCommands::Verify(options) => verify_license_artifact(&options.artifact, &scope.state_dir, &context),
                ConnectLicenseCommands::Show(_) => inspect_installed_license(&scope.state_dir, &context),
                ConnectLicenseCommands::Renew(_) => unreachable!("renewal is handled before local license commands"),
                ConnectLicenseCommands::RelayExport(_) | ConnectLicenseCommands::RelayImport(_) => {
                    unreachable!("relay commands are handled before local license commands")
                }
            }
            .unwrap_or_else(|error| {
                let installed = matches!(&command, ConnectLicenseCommands::Show(_))
                    && error.status != crate::connect::LicenseArtifactStatus::Missing;
                error.report(installed)
            }),
            Err(error) => error.report(false),
        };
        print_license_report(&report)?;
        if report.is_valid() {
            Ok(())
        } else {
            Err(Error::other(format!("Connect service license status is {}", report.status)))
        }
    }
    .boxed()
}

fn execute_connect_report_upload(options: ConnectReportUploadOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{CredentialStore, HeartbeatConfig, IdentityStore, ProxyConfig, ReportUploadClient};

        let root_ca_pem = std::fs::read(&options.ca_file).map_err(Error::other)?;
        let mut config = HeartbeatConfig::new(
            &options.endpoint,
            root_ca_pem,
            IdentityStore::new(options.state_dir.join("identity")),
            CredentialStore::new(options.state_dir.join("credential")),
            options.state_dir.join("heartbeat/state.json"),
        );
        config.proxy = ProxyConfig::from_env().map_err(Error::other)?;
        let client =
            ReportUploadClient::new(config, Duration::from_secs(options.upload_timeout_seconds)).map_err(Error::other)?;
        let cancellation = CancellationToken::new();
        let upload = client.upload(&options.archive, &cancellation);
        tokio::pin!(upload);
        let receipt = tokio::select! {
            biased;
            signal = tokio::signal::ctrl_c() => {
                signal.map_err(Error::other)?;
                cancellation.cancel();
                return Err(Error::other("connect report upload cancelled"));
            }
            result = upload.as_mut() => result.map_err(Error::other)?,
        };
        println!("{}", serde_json::to_string(&receipt).map_err(Error::other)?);
        Ok(())
    }
    .boxed()
}

fn execute_connect_relay(options: ConnectRelayOpts) -> BoxFuture<'static, Result<()>> {
    async move {
        use crate::connect::{
            ProxyConfig, RelayHttpClient, RelayMaterialKind, RelayParty, TrustedReceiptSigner, prepare_approved_artifact,
            read_protected_relay_artifact, read_protected_relay_authentication,
        };

        if options.timeout_seconds == 0 || options.timeout_seconds > 300 {
            return Err(Error::other("relay timeout must be between 1 and 300 seconds"));
        }
        let artifact = read_protected_relay_artifact(&options.artifact).map_err(Error::other)?;
        let root_ca_pem = read_relay_root_ca(&options.ca_file)?;
        let cookie = read_protected_relay_authentication(&options.session_cookie_file).map_err(Error::other)?;
        let csrf_token = read_protected_relay_authentication(&options.csrf_token_file).map_err(Error::other)?;
        let receipt_trust = TrustedReceiptSigner::from_public_key_file(&options.receipt_public_key_file, options.receipt_key_id)
            .map_err(Error::other)?;
        let material_kind = match options.material_kind {
            ConnectRelayMaterialKind::OfflineEnrollmentResponse => RelayMaterialKind::OfflineEnrollmentResponse,
            ConnectRelayMaterialKind::DiagnosticBundleManifest => RelayMaterialKind::DiagnosticBundleManifest,
        };
        let organization_name = format!("organizations/{}", options.organization_uid);
        let prepared = prepare_approved_artifact(
            &options.transfer_uid,
            material_kind,
            &artifact,
            RelayParty {
                party_type: "DEVICE".to_owned(),
                name: options.producer_name,
                key_id: Some(options.producer_key_id),
            },
            RelayParty {
                party_type: "CONNECT".to_owned(),
                name: organization_name,
                key_id: None,
            },
            |_| options.acknowledge_reviewed,
        )
        .map_err(Error::other)?;
        let proxy = ProxyConfig::from_env().map_err(Error::other)?;
        let client = RelayHttpClient::new(
            &options.endpoint,
            &root_ca_pem,
            &options.organization_uid,
            options.approval_reference,
            &cookie,
            &csrf_token,
            Duration::from_secs(options.timeout_seconds),
            proxy.as_ref(),
        )
        .map_err(Error::other)?;
        let delivery = client.deliver(prepared, &receipt_trust).await.map_err(Error::other)?;
        let receipt: serde_json::Value = serde_json::from_slice(&delivery.receipt_bytes).map_err(Error::other)?;
        println!(
            "{}",
            serde_json::json!({
                "attempts": delivery.attempts,
                "receipt": receipt,
                "review": delivery.review,
            })
        );
        Ok(())
    }
    .boxed()
}

fn license_context(
    scope: &ConnectLicenseScopeOpts,
) -> std::result::Result<crate::connect::LicenseVerificationContext, crate::connect::LicenseArtifactError> {
    crate::connect::LicenseVerificationContext::from_public_key_file(
        &scope.public_key_file,
        scope.key_id.clone(),
        scope.issuer.clone(),
        scope.audience.clone(),
        scope.organization.clone(),
        scope.deployment.clone(),
        scope.service_code.clone(),
    )
}

fn print_license_report(report: &crate::connect::LicenseReport) -> Result<()> {
    let output = serde_json::to_string(report).map_err(Error::other)?;
    println!("{output}");
    Ok(())
}

fn run(
    config: Config,
    #[cfg(feature = "internode-transport")] build: Option<BuildPeerTransport>,
) -> BoxFuture<'static, Result<()>> {
    tracing::Instrument::instrument(
        async move {
            // Single-instance startup threads the process bootstrap context through
            // the storage path explicitly (Phase 5 follow-up, backlog#1052); a future
            // multi-instance server constructs its own context here instead.
            let instance_ctx = bootstrap_instance_ctx();
            let listen = init_startup_listen_context(&config, &instance_ctx).await?;
            let endpoint_pools = init_startup_storage_foundation(&listen.server_address, &config.volumes, &instance_ctx).await?;
            #[cfg(not(feature = "internode-transport"))]
            let server_ctx = ServerContextSlot::with_instance_context(instance_ctx.clone());
            #[cfg(feature = "internode-transport")]
            let mut peer_control = build.map(|install| install(instance_ctx.clone())).transpose()?;
            #[cfg(feature = "internode-transport")]
            let server_ctx = ServerContextSlot::with_peer_control(instance_ctx.clone(), peer_control.as_ref());
            let result = run_server(
                config,
                listen,
                endpoint_pools,
                instance_ctx,
                server_ctx,
                #[cfg(feature = "internode-transport")]
                &mut peer_control,
            )
            .await;
            #[cfg(feature = "internode-transport")]
            if let Some(control) = peer_control {
                let shutdown = control.shutdown(Instant::now() + Duration::from_secs(10)).await;
                return match (result, shutdown) {
                    (Err(run), Err(close)) => Err(Error::new(run.kind(), format!("{run}; peer transport shutdown: {close}"))),
                    (result, Ok(())) => result,
                    (Ok(()), Err(close)) => Err(close),
                };
            }
            result
        },
        tracing::info_span!("run"),
    )
    .boxed()
}

fn run_server<'a>(
    config: Config,
    listen: StartupListenContext,
    endpoint_pools: crate::storage_api::startup::storage::EndpointServerPools,
    instance_ctx: std::sync::Arc<crate::storage_api::startup::storage::InstanceContext>,
    server_ctx: std::sync::Arc<ServerContextSlot>,
    #[cfg(feature = "internode-transport")] peer_control: &'a mut Option<Arc<InstalledControlService>>,
) -> BoxFuture<'a, Result<()>> {
    async move {
        let StartupListenContext {
            readiness,
            server_addr,
            server_address,
        } = listen;
        let StartupHttpServers {
            state_manager,
            s3_shutdown_tx,
            console_shutdown_tx,
        } = init_startup_http_servers(&config, readiness.clone(), server_ctx.clone()).await?;

        // Register PoolReloadRuntime immediately after the HTTP/gRPC server binds so
        // newly added pool nodes waiting in `pool_join_standby` can answer preflight
        // probes (`PEER_OP_PROBE`) and join commits (`PEER_OP_COMMIT`) from the active cluster.
        let storage_shutdown_token = CancellationToken::new();
        let reload_slot = server_ctx.clone();
        let reload_state_begin = state_manager.clone();
        let reload_state_end = state_manager.clone();
        crate::pool_reload::register_runtime(
            reload_slot,
            server_addr,
            server_address.clone(),
            config.volumes.clone(),
            storage_shutdown_token.clone(),
            crate::pool_reload::PoolReloadHooks {
                on_reload_begin: Some(std::sync::Arc::new(move || {
                    reload_state_begin.notify_reloading();
                })),
                on_reload_end: Some(std::sync::Arc::new(move || {
                    reload_state_end.notify_reloaded();
                })),
            },
        );

        let startup_plan = match crate::pool_reload::verify_startup_peer_topology_agreement_pre_store(
            &server_ctx,
            &endpoint_pools,
            &instance_ctx,
            &storage_shutdown_token,
        )
        .await
        {
            Ok(plan) => plan,
            Err(err) => {
                crate::pool_reload::unregister_runtime(&server_ctx);
                return Err(err);
            }
        };

        let (active_endpoint_pools, staged_rolling_prefix) = match startup_plan {
            crate::pool_reload::StartupTopologyPlan::Full => (endpoint_pools.clone(), false),
            crate::pool_reload::StartupTopologyPlan::StagedRollingPrefix { prefix_pool_count } => {
                let prefix_pools = crate::storage_api::startup::storage::EndpointServerPools::from(
                    endpoint_pools.as_ref()[..prefix_pool_count].to_vec(),
                );
                let prefix_volumes: Vec<String> = prefix_pools.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
                instance_ctx.replace_endpoints(prefix_pools.clone());
                if let Err(err) = crate::storage_api::startup::storage::stage_prefix_local_disks_preserving_rpc_map(
                    &instance_ctx,
                    prefix_pools.clone(),
                )
                .await
                {
                    crate::pool_reload::unregister_runtime(&server_ctx);
                    return Err(Error::other(err));
                }
                crate::storage_api::startup::storage::prewarm_local_disk_id_map_with_instance_ctx(&instance_ctx).await;
                crate::storage_api::startup::storage::refresh_lock_clients(prefix_pools.clone());
                crate::pool_reload::stage_rolling_expansion_prefix_volumes(&server_ctx, prefix_volumes);
                (prefix_pools, true)
            }
        };

        let StartupStorageRuntime {
            store,
            shutdown_token: ctx,
        } = match init_startup_storage_runtime(
            server_addr,
            &active_endpoint_pools,
            readiness.clone(),
            instance_ctx,
            storage_shutdown_token,
        )
        .await
        {
            Ok(runtime) => runtime,
            Err(err) => {
                crate::pool_reload::unregister_runtime(&server_ctx);
                return Err(err);
            }
        };

        crate::pool_reload::clear_startup_peer_drift_error(&server_ctx);
        crate::pool_reload::reconcile_startup_maintenance_state(&server_ctx, &store).await;
        if !staged_rolling_prefix {
            crate::pool_reload::notify_peers_rolling_expansion_committed(&server_ctx, &active_endpoint_pools).await;
        }

        #[cfg(feature = "e2e-test-hooks")]
        if let Ok(nonce) = std::env::var("RUSTFS_E2E_STARTUP_CAS_NONCE") {
            let nonce = uuid::Uuid::parse_str(&nonce).map_err(Error::other)?;
            let release = std::path::PathBuf::from(
                std::env::var_os("RUSTFS_E2E_STARTUP_CAS_RELEASE")
                    .ok_or_else(|| Error::other("startup CAS fixture requires a release path"))?,
            );
            if server_ctx.installed_object_store().is_some() {
                return Err(Error::other("startup CAS gate reached an installed slot"));
            }
            let line = format!(
                "RUSTFS_E2E_STARTUP_CAS {}\n",
                serde_json::json!({
                    "kind": "gate", "nonce": nonce, "pid": std::process::id(), "slot_installed": false,
                })
            );
            let _ = std::io::Write::write_all(&mut std::io::stderr().lock(), line.as_bytes());
            tokio::time::timeout(std::time::Duration::from_secs(180), async {
                while !tokio::fs::try_exists(&release).await? {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                Ok::<_, Error>(())
            })
            .await
            .map_err(|_| Error::other("startup CAS gate release timed out"))??;
        }

        let capacity_tasks = crate::capacity::capacity_integration::init_capacity_management_managed().await;

        #[cfg(all(test, unix))]
        let catalog_worker_context = server_ctx.clone();
        // Deferred IAM bootstrap can make the server ready before lifecycle startup finishes.
        let shutdown = crate::server::ShutdownSignal::listen();
        let service_runtime = match init_startup_runtime_services(
            &config,
            active_endpoint_pools,
            store.clone(),
            ctx.clone(),
            readiness.clone(),
            state_manager.clone(),
            server_ctx.clone(),
        )
        .await
        {
            Ok(runtime) => runtime,
            Err(err) => {
                crate::pool_reload::unregister_runtime(&server_ctx);
                return Err(err);
            }
        };

        if staged_rolling_prefix {
            crate::pool_reload::spawn_staged_rolling_expansion_watcher(&server_ctx);
        } else {
            let wakeup_ctx = server_ctx.clone();
            let wakeup_eps = endpoint_pools;
            tokio::spawn(async move {
                crate::pool_reload::notify_peers_rolling_expansion_committed(&wakeup_ctx, &wakeup_eps).await;
            });
        }

        #[cfg(all(test, unix))]
        let _catalog_worker = catalog_worker::start_if_configured(store.clone(), catalog_worker_context, ctx.clone()).await?;

        run_startup_runtime_lifecycle(
            StartupRuntimeLifecycle {
                server_address,
                server_ctx,
                state_manager,
                s3_shutdown_tx,
                console_shutdown_tx,
                capacity_tasks,
                service_runtime,
                store,
                shutdown_token: ctx,
                readiness,
            },
            shutdown,
            #[cfg(feature = "internode-transport")]
            peer_control,
        )
        .await
    }
    .boxed()
}

#[cfg(all(test, unix))]
mod catalog_worker;

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn catalog_worker_native_lifecycle() -> Result<()> {
        use std::io::{BufRead as _, Write as _};
        use std::os::unix::fs::PermissionsExt as _;
        use std::os::unix::net::UnixStream;
        use std::process::{Child, Command, Stdio};

        const WORKER_TEST: &str = "startup_entrypoint::tests::catalog_worker_native_lifecycle";
        const WORKER_ENV: [&str; 3] = [
            "RUSTFS_CATALOG_WORKER_SOCKET",
            "RUSTFS_CATALOG_WORKER_NODE_ID",
            "RUSTFS_CATALOG_WORKER_NONCE",
        ];
        let configured = WORKER_ENV.iter().filter(|key| std::env::var_os(key).is_some()).count();
        if configured != 0 {
            if configured != WORKER_ENV.len() {
                return Err(Error::other("catalog worker requires all three private control settings"));
            }
            return run_on_startup_thread(|| {
                let (runtime, _dial9_guard) = crate::server::build_tokio_runtime().map_err(Error::other)?;
                runtime.block_on(async {
                    let compatibility = bootstrap_external_prefix_compat()?;
                    let CommandResult::Server(config) = Opt::parse_command(vec!["rustfs".to_owned()]).map_err(Error::other)?
                    else {
                        return Err(Error::other("catalog worker requires a server configuration"));
                    };
                    init_startup_server_preflight(&config, &compatibility)
                        .await
                        .map_err(Error::other)?;
                    run(
                        *config,
                        #[cfg(feature = "internode-transport")]
                        None,
                    )
                    .await
                })
            });
        }

        struct OwnedChild(Child);
        impl Drop for OwnedChild {
            fn drop(&mut self) {
                if !matches!(self.0.try_wait(), Ok(Some(_))) {
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                }
            }
        }

        fn call(socket: &std::path::Path, nonce: &str, action: serde_json::Value) -> Result<serde_json::Value> {
            let request_id = uuid::Uuid::new_v4().to_string();
            let mut stream = UnixStream::connect(socket)?;
            stream.set_read_timeout(Some(Duration::from_secs(90)))?;
            stream.set_write_timeout(Some(Duration::from_secs(10)))?;
            serde_json::to_writer(
                &mut stream,
                &serde_json::json!({"version": 1, "nonce": nonce, "request_id": request_id, "action": action}),
            )
            .map_err(Error::other)?;
            stream.write_all(b"\n")?;
            let mut response = String::new();
            std::io::BufReader::new(std::io::Read::take(stream, 16 * 1024 * 1024 + 1)).read_line(&mut response)?;
            if response.len() > 16 * 1024 * 1024 || !response.ends_with('\n') {
                return Err(Error::other("catalog worker response exceeded its bound or lacked a terminator"));
            }
            let response: serde_json::Value = serde_json::from_str(&response).map_err(Error::other)?;
            assert_eq!(response["version"], 1);
            assert_eq!(response["request_id"], request_id);
            assert_eq!(response["node_id"], "self-test");
            assert_eq!(response["status"], "ok", "worker response: {response}");
            Ok(response)
        }

        let directory = tempfile::Builder::new().prefix("cw-").tempdir()?;
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
        let socket = directory.path().join("node.sock");
        let nonce = uuid::Uuid::new_v4().to_string();
        let address = {
            let reservation = std::net::TcpListener::bind("127.0.0.1:0")?;
            reservation.local_addr()?.to_string()
        };
        let volumes = (0..4)
            .map(|index| {
                let path = directory.path().join(format!("drive{index}"));
                std::fs::create_dir(&path)?;
                Ok(path.to_string_lossy().into_owned())
            })
            .collect::<Result<Vec<_>>>()?;
        let log_path = directory.path().join("node.log");
        let log = std::fs::File::create(&log_path)?;
        let mut command = Command::new(std::env::current_exe()?);
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("RUSTFS_") {
                command.env_remove(key);
            }
        }
        command
            .args(["--exact", WORKER_TEST, "--nocapture", "--test-threads=1"])
            .env(WORKER_ENV[0], &socket)
            .env(WORKER_ENV[1], "self-test")
            .env(WORKER_ENV[2], &nonce)
            .env("RUSTFS_VOLUMES", volumes.join(" "))
            .env("RUSTFS_ADDRESS", &address)
            .env("RUSTFS_ACCESS_KEY", format!("test{}", uuid::Uuid::new_v4().simple()))
            .env("RUSTFS_SECRET_KEY", uuid::Uuid::new_v4().to_string())
            .env("RUSTFS_CONSOLE_ENABLE", "false")
            .env("RUSTFS_KMS_ENABLE", "false")
            .env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")
            .env("RUSTFS_TABLE_CATALOG_BACKING", "object")
            .env("NO_PROXY", "127.0.0.1,localhost,::1")
            .env("no_proxy", "127.0.0.1,localhost,::1")
            .env("HTTP_PROXY", "")
            .env("HTTPS_PROXY", "")
            .env("http_proxy", "")
            .env("https_proxy", "")
            .env("ALL_PROXY", "")
            .env("all_proxy", "")
            .current_dir(directory.path())
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log));
        let mut child = OwnedChild(command.spawn()?);
        let deadline = std::time::Instant::now() + Duration::from_secs(180);
        while !socket.exists() {
            if let Some(status) = child.0.try_wait()? {
                return Err(Error::other(format!(
                    "catalog worker exited before readiness: {status}; {}",
                    std::fs::read_to_string(&log_path)?
                )));
            }
            if std::time::Instant::now() >= deadline {
                return Err(Error::other(format!(
                    "catalog worker readiness timed out; {}",
                    std::fs::read_to_string(&log_path)?
                )));
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let ping = call(&socket, &nonce, serde_json::json!({"op": "ping"}))?;
        assert_eq!(ping["pid"], child.0.id());
        assert_eq!(ping["result"]["store_context_matches"], true);
        uuid::Uuid::parse_str(
            ping["boot_id"]
                .as_str()
                .ok_or_else(|| Error::other("missing worker boot ID"))?,
        )
        .map_err(Error::other)?;
        let created = call(
            &socket,
            &nonce,
            serde_json::json!({"op":"create", "public_name":"native-catalog-test", "index_name":"index.v1", "dimension":3}),
        )?;
        let session = created["result"]["session_id"].clone();
        let prepared = call(
            &socket,
            &nonce,
            serde_json::json!({"op":"prepare", "session_id":session, "commit_id":uuid::Uuid::new_v4().to_string(), "idempotency_key":"native-successor"}),
        )?;
        let initial = call(&socket, &nonce, serde_json::json!({"op":"read", "session_id":session}))?;
        assert_eq!(initial["result"]["manifest_version"], 1, "an unpublished candidate must remain invisible");
        call(
            &socket,
            &nonce,
            serde_json::json!({"op":"commit", "prepared_token":prepared["result"]["prepared_token"]}),
        )?;
        let current = call(&socket, &nonce, serde_json::json!({"op":"read", "session_id":session}))?;
        assert_eq!(current["result"]["manifest_version"], 2);
        assert_eq!(current["result"]["manifest"]["sha256"], prepared["result"]["candidate"]["sha256"]);
        assert!(
            current["result"]["manifest"]["sha256"]
                .as_str()
                .is_some_and(|digest| digest.len() == 64)
        );
        let signal = Command::new("kill").args(["-TERM", &child.0.id().to_string()]).status()?;
        assert!(signal.success(), "signal the owned worker process");
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            if let Some(status) = child.0.try_wait()? {
                assert!(status.success(), "worker shutdown: {status}; {}", std::fs::read_to_string(&log_path)?);
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(Error::other("catalog worker did not complete shutdown"));
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        Ok(())
    }

    #[test]
    fn fatal_stderr_message_uses_consistent_prefix_and_context() {
        assert_eq!(
            format_fatal_stderr_message("Observability initialization failed", "collector unavailable"),
            "[FATAL] Observability initialization failed: collector unavailable"
        );
    }

    /// Consume roughly `bytes` of stack through non-elidable recursive frames.
    #[inline(never)]
    fn consume_stack(bytes: usize) -> u8 {
        const FRAME: usize = 64 * 1024;
        let mut frame = [0_u8; FRAME];
        std::hint::black_box(&mut frame);
        if bytes <= FRAME {
            return frame[0];
        }
        frame[0].wrapping_add(consume_stack(bytes - FRAME))
    }

    #[test]
    fn startup_thread_provides_documented_stack_budget() {
        // Half the budget exceeds both the 2 MiB Rust thread default and the
        // 1 MiB Windows main thread, so this overflows unless the startup
        // thread really gets its explicit budget.
        let used = STARTUP_THREAD_STACK_SIZE / 2;
        let name = run_on_startup_thread(move || {
            std::hint::black_box(consume_stack(used));
            std::thread::current().name().map(str::to_owned)
        });
        assert_eq!(name.as_deref(), Some(STARTUP_THREAD_NAME));
    }

    #[test]
    fn startup_thread_returns_process_exit_codes() {
        for code in [ExitCode::SUCCESS, ExitCode::FAILURE] {
            assert_eq!(run_on_startup_thread(move || code), code);
        }
    }

    #[test]
    fn endpoint_discovery_timeout_does_not_wait_for_a_blocking_resolver() {
        std::thread::scope(|scope| {
            let (started, wait_for_start) = std::sync::mpsc::channel();
            let (release, wait_for_release) = std::sync::mpsc::channel::<()>();
            let (stopped, wait_for_stop) = std::sync::mpsc::channel();
            let (completed, wait_for_completion) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("create owned startup runtime");
                runtime.spawn_blocking(move || {
                    started.send(()).expect("report resolver start");
                    let _ = wait_for_release.recv();
                    completed.send(()).expect("report resolver completion");
                });
                wait_for_start.recv_timeout(Duration::from_secs(5)).expect("resolver started");
                let err = Error::new(std::io::ErrorKind::TimedOut, "startup DNS deadline elapsed");
                shutdown_process_runtime(runtime, Err(Error::other(StartupEndpointDiscoveryTimeout(err))));
                let _ = stopped.send(());
            });

            let before_release = wait_for_stop.recv_timeout(Duration::from_secs(5));
            drop(release);
            wait_for_completion
                .recv_timeout(Duration::from_secs(5))
                .expect("resolver completed");
            before_release.expect("startup shutdown must return while the resolver is still blocked");
        });
    }

    #[test]
    fn startup_thread_propagates_panics() {
        let result = std::panic::catch_unwind(|| run_on_startup_thread(|| panic!("startup thread panic")));
        let payload = result.expect_err("startup thread panic must propagate");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"startup thread panic"));
    }
}
