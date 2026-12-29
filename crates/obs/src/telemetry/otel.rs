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

//! OpenTelemetry HTTP exporter initialisation.
//!
//! This module sets up full OTLP/HTTP pipelines for:
//! - **Traces** via [`opentelemetry_otlp::SpanExporter`]
//! - **Metrics** via [`opentelemetry_otlp::MetricExporter`]
//! - **Logs** via [`opentelemetry_otlp::LogExporter`]
//!
//! Each signal has a dedicated endpoint field in [`OtelConfig`].  When a
//! per-signal endpoint is absent, the function falls back to appending the
//! standard OTLP path suffix to the root `endpoint` field:
//!
//! | Signal  | Fallback path   |
//! |---------|-----------------|
//! | Traces  | `/v1/traces`    |
//! | Metrics | `/v1/metrics`   |
//! | Logs    | `/v1/logs`      |
//!
//! All exporters use **HTTP binary** (Protobuf) encoding with **gzip**
//! compression for efficiency over the wire.
//!
//! If log export is not configured, this module deliberately falls back to the
//! same rolling-file logging path used by the local backend so applications can
//! combine OTLP traces/metrics with on-disk logs.

use crate::cleaner::types::FileMatchMode;
use crate::config::OtelConfig;
use crate::global::set_observability_metric_enabled;
use crate::telemetry::filter::{build_env_filter, pyroscope_log_filter, s3_dependency_log_filter};
use crate::telemetry::guard::{OtelGuard, ProfilingAgent};
use crate::telemetry::local::{build_json_log_layer, open_rolling_appender, spawn_cleanup_task};
use crate::telemetry::rate_limit::{FileSinkRateLimitFilter, RateLimitedLayer};
use crate::telemetry::recorder::{Recorder, install_process_global_recorder};
use crate::telemetry::resource::build_resource;
use crate::telemetry::rolling::Rotation;
// Import helper functions from local.rs (sibling module)
use crate::TelemetryError;
use metrics::counter;
use opentelemetry::{global, propagation::TextMapCompositePropagator, trace::TracerProvider};
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{Compression, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::{
    logs::SdkLoggerProvider,
    metrics::{Aggregation, Instrument, PeriodicReader, SdkMeterProvider, Stream},
    trace::{RandomIdGenerator, Sampler, SdkTracerProvider},
};
use percent_encoding::percent_decode_str;
use rustfs_config::observability::DEFAULT_OBS_LOG_MATCH_MODE;
use rustfs_config::{
    APP_NAME, DEFAULT_LOG_KEEP_FILES, DEFAULT_LOG_ROTATION_TIME, DEFAULT_OBS_LOGS_EXPORT_ENABLED,
    DEFAULT_OBS_METRICS_EXPORT_ENABLED, DEFAULT_OBS_TRACES_EXPORT_ENABLED, METER_INTERVAL, SAMPLE_RATIO,
};
use std::collections::HashMap;
use std::{fs, io::IsTerminal, path::Path, time::Duration};
use tracing::{info, warn};
use tracing_error::ErrorLayer;
use tracing_opentelemetry::{MetricsLayer, OpenTelemetryLayer};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

const GET_OBJECT_DURATION_HISTOGRAM_METRICS: &[&str] = &[
    "rustfs_io_get_object_request_duration_seconds",
    "rustfs_io_get_object_total_duration_seconds",
    "rustfs_io_get_object_total_duration_seconds_with_path",
    "rustfs_io_get_object_stage_duration_seconds",
    "rustfs_io_get_object_stage_duration_seconds_by_size",
];

const GET_OBJECT_DURATION_HISTOGRAM_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05, 0.075,
    0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

// Keep millisecond resolution for fast requests and coarser buckets for long streams.
const HTTP_SERVER_DURATION_HISTOGRAM_BUCKETS: &[f64] = &[
    0.0001, 0.001, 0.002, 0.003, 0.005, 0.01, 0.025, 0.05, 0.25, 1.0, 5.0, 25.0, 120.0, 600.0, 2500.0, 10000.0,
];

const LOCAL_BATCH_DURATION_HISTOGRAM_METRICS: &[&str] = &[
    "rustfs_io_get_object_local_batch_prepare_seconds",
    "rustfs_io_get_object_local_batch_stage_seconds",
];

const LOCAL_BATCH_DURATION_HISTOGRAM_BUCKETS: &[f64] = &[
    0.0000001, 0.00000025, 0.0000005, 0.000001, 0.0000025, 0.000005, 0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001,
    0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

const OBJECT_LOCK_DURATION_HISTOGRAM_METRICS: &[&str] = &[
    "rustfs_object_lock_diag_acquire_duration_seconds",
    "rustfs_object_lock_diag_hold_duration_seconds",
    "rustfs_commit_lock_hold_seconds",
    "rustfs_commit_lock_wait_seconds",
    "rustfs_commit_lock_held_rename_seconds",
];

// Resolve millisecond acquisitions without losing long-held delete and recovery locks.
const OBJECT_LOCK_DURATION_HISTOGRAM_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05, 0.075,
    0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 15.0, 20.0, 30.0, 60.0, 120.0,
];

// Default sub-second boundaries (50 us .. 60 s) for any `rustfs_*_seconds` histogram
// not listed in a specialized family above, preventing fallback to OpenTelemetry SDK's
// millisecond-oriented `[0.0, 5.0, 10.0, 25.0, ...]` default buckets.
const DEFAULT_RUSTFS_SECONDS_HISTOGRAM_BUCKETS: &[f64] = &[
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

const INTERNODE_DURATION_HISTOGRAM_METRICS: &[&str] = &[
    "rustfs_system_network_internode_operation_duration_ms",
    "rustfs_system_network_internode_operation_server_duration_ms",
    "rustfs_system_network_internode_bulk_body_wait_duration_ms",
];
// Internode instruments record milliseconds, including sub-millisecond control RPCs.
const INTERNODE_DURATION_HISTOGRAM_BUCKETS: &[f64] = &[
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 7.5, 10.0, 15.0, 20.0, 30.0, 50.0, 75.0, 100.0, 250.0,
    500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0, 60000.0, 120000.0,
];

// Powers of four from 256 B to 64 GiB for any `rustfs_*_bytes` histogram, so object,
// request, and buffer sizes do not all land in the `+Inf` bucket of the SDK default
// `[0.0, 5.0, ..., 10000.0]` boundaries.
const BYTE_SIZE_HISTOGRAM_BUCKETS: &[f64] = &[
    256.0,
    1_024.0,
    4_096.0,
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
    268_435_456.0,
    1_073_741_824.0,
    4_294_967_296.0,
    17_179_869_184.0,
    68_719_476_736.0,
];

// Row-count boundaries for `rustfs_vector_*_rows` histograms, aligned with S3 Vectors
// adaptive index thresholds (1,024 IVF_FLAT, 10,000 Key BTree, 25,000 IVF_SQ) up to 16M rows.
const VECTOR_ROW_COUNT_HISTOGRAM_BUCKETS: &[f64] = &[
    0.0,
    1.0,
    4.0,
    16.0,
    64.0,
    256.0,
    1_024.0,
    4_096.0,
    10_000.0,
    25_000.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
];

const DEFAULT_OTLP_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const OTEL_EXPORTER_OTLP_TIMEOUT: &str = "OTEL_EXPORTER_OTLP_TIMEOUT";
const OTEL_EXPORTER_OTLP_TRACES_TIMEOUT: &str = "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT";
const OTEL_EXPORTER_OTLP_METRICS_TIMEOUT: &str = "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT";
const OTEL_EXPORTER_OTLP_LOGS_TIMEOUT: &str = "OTEL_EXPORTER_OTLP_LOGS_TIMEOUT";

#[cfg(all(
    feature = "pyroscope",
    any(target_os = "macos", all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))
))]
const REDACTED_PROFILING_ENDPOINT: &str = "[redacted]";

#[cfg(all(
    feature = "pyroscope",
    any(target_os = "macos", all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))
))]
fn log_profiler_failure(result: &'static str, error_kind: &'static str) {
    warn!(
        backend = "pyroscope",
        endpoint = REDACTED_PROFILING_ENDPOINT,
        result,
        error_kind,
        "Profiling export agent initialization failed"
    );
}

/// Initialize the full OpenTelemetry HTTP pipeline (traces + metrics + logs).
///
/// This function is invoked when at least one OTLP endpoint has been
/// configured.  It creates exporters, wires them into SDK providers, installs
/// a global tracer/meter, and builds a `tracing_subscriber` registry that
/// bridges Rust's `tracing` macros to the OTLP pipelines.
///
/// # Arguments
/// * `config`        - Fully populated observability configuration.
/// * `logger_level`  - Effective log level string (e.g., `"info"`).
/// * `is_production` - Controls span verbosity and stdout layer defaults.
///
/// # Returns
/// An [`OtelGuard`] owning all created providers.  Dropping it triggers an
/// ordered shutdown and flushes all pending telemetry data.
///
/// # Errors
/// Returns [`TelemetryError`] if any exporter or provider fails to build.
///
/// # Note
/// This function is intentionally kept unchanged from the pre-refactor
/// implementation to preserve existing OTLP behavior.
pub(super) fn init_observability_http(
    config: &OtelConfig,
    logger_level: &str,
    is_production: bool,
) -> Result<OtelGuard, TelemetryError> {
    let otlp_tls = OtlpTlsConfig::load(config)?;

    // ── Resource & sampling ──────────────────────────────────────────────────
    // Build the common resource once so all enabled signals report the same
    // service identity and deployment metadata.
    let res = build_resource(config);
    let service_name = config.service_name.as_deref().unwrap_or(APP_NAME).to_owned();
    let use_stdout = resolve_otlp_use_stdout(config.use_stdout, is_production);
    let sample_ratio = config.sample_ratio.unwrap_or(SAMPLE_RATIO);
    let sampler = build_tracer_sampler(sample_ratio);

    // ── Endpoint resolution ───────────────────────────────────────────────────
    // Each signal may have a dedicated endpoint; if absent, fall back to the
    // root endpoint with the standard OTLP path suffix appended.
    let root_ep = normalize_otlp_root_endpoint(&config.endpoint);

    let trace_ep = resolve_signal_endpoint(config.trace_endpoint.as_deref(), root_ep, "/v1/traces");
    let metric_ep = resolve_signal_endpoint(config.metric_endpoint.as_deref(), root_ep, "/v1/metrics");

    // If `log_endpoint` is not explicitly set, fall back to `root_ep/v1/logs`
    // only when a root endpoint exists. An empty result intentionally triggers
    // the file-logging path below instead of silently disabling application logs.
    let log_ep = resolve_signal_endpoint(config.log_endpoint.as_deref(), root_ep, "/v1/logs");

    // ── Tracer provider (HTTP) ────────────────────────────────────────────────
    let tracer_provider = build_tracer_provider(&trace_ep, config, otlp_tls.as_ref(), res.clone(), sampler, use_stdout)?;

    // ── Meter provider (HTTP) ─────────────────────────────────────────────────
    let meter_provider = build_meter_provider(&metric_ep, config, otlp_tls.as_ref(), res.clone(), &service_name, use_stdout)?;

    // ── Logger Logic ──────────────────────────────────────────────────────────
    // Logging is the only signal that may intentionally route to either OTLP
    // or local files depending on configuration completeness.
    let mut logger_provider: Option<SdkLoggerProvider> = None;
    let mut otel_bridge = None;
    let mut file_layer_opt = None; // File layer (File mode)
    let mut stdout_layer_opt = None; // Stdout layer (File mode)
    let mut cleanup_handle = None;
    let mut tracing_guard = None; // Guard for file writer
    let mut stdout_guard = None; // Guard for stdout writer (File mode)
    let mut force_stdout_logging = false;

    // ── Case 1: OTLP Logging
    if !log_ep.is_empty() {
        // Init OTLP logger logic.
        // We initialize the OTLP collector and honor the configured stdout setting
        // (e.g. via RUSTFS_OBS_USE_STDOUT / config.use_stdout) when building the provider.
        logger_provider = build_logger_provider(&log_ep, config, otlp_tls.as_ref(), res, use_stdout)?;

        // Build bridge to capture `tracing` events.
        otel_bridge = logger_provider.as_ref().map(OpenTelemetryTracingBridge::new);

        // No separate formatting layer is added here; when OTLP logging is
        // active, the OpenTelemetry bridge is the authoritative sink for
        // `tracing` events unless local file logging is needed as a fallback.
    }
    let span_events = crate::telemetry::local::resolve_span_events();
    let span_list = crate::telemetry::local::resolve_span_list(logger_level);
    // ── Case 2: File Logging
    // If a log directory is configured and OTLP log export is unavailable, use
    // the same rolling-file behavior as the local-only telemetry backend.
    if let Some(log_directory) = config.log_directory.as_deref().filter(|s| !s.is_empty())
        && logger_provider.is_none()
    {
        let log_filename = config.log_filename.as_deref().unwrap_or(&service_name);
        let keep_files = config.log_keep_files.unwrap_or(DEFAULT_LOG_KEEP_FILES);
        let file_logging_result = (|| -> Result<_, TelemetryError> {
            fs::create_dir_all(log_directory).map_err(|e| TelemetryError::Io(e.to_string()))?;

            #[cfg(unix)]
            crate::telemetry::local::ensure_dir_permissions(log_directory)?;

            let rotation_str = config
                .log_rotation_time
                .as_deref()
                .unwrap_or(DEFAULT_LOG_ROTATION_TIME)
                .to_lowercase();
            let match_mode =
                FileMatchMode::from_config_str(config.log_match_mode.as_deref().unwrap_or(DEFAULT_OBS_LOG_MATCH_MODE));
            let rotation = match rotation_str.as_str() {
                "minutely" => Rotation::Minutely,
                "hourly" => Rotation::Hourly,
                "daily" => Rotation::Daily,
                _ => Rotation::Daily,
            };
            let (file_appender, roll_signal) = open_rolling_appender(config, log_directory, log_filename, rotation, match_mode)?;
            crate::telemetry::local::validate_stdout_sink(&file_appender)?;

            let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);
            let file_layer = RateLimitedLayer::new(
                build_json_log_layer(non_blocking, false, span_events.clone(), span_list),
                FileSinkRateLimitFilter::from_config(config),
            );
            let cleanup_handle = spawn_cleanup_task(config, log_directory, log_filename, keep_files, roll_signal);
            Ok((file_layer, guard, cleanup_handle, rotation_str))
        })();

        match file_logging_result {
            Ok((file_layer, guard, new_cleanup_handle, rotation_str)) => {
                tracing_guard = Some(guard);
                file_layer_opt = Some(file_layer);
                cleanup_handle = Some(new_cleanup_handle);

                info!(
                    backend = "local",
                    sink = "file",
                    output_format = "json",
                    log_directory,
                    rotation = %rotation_str,
                    keep_files,
                    stdout_mirror_enabled = crate::telemetry::local::resolve_file_stdout_mirror(
                        config.log_stdout_enabled,
                        is_production,
                    ),
                    logger_level,
                    is_production,
                    "Initialized local logging fallback for observability"
                );
            }
            Err(error) if crate::telemetry::local::should_fallback_to_stdout(&error) => {
                crate::telemetry::local::emit_file_logging_fallback_warning(log_directory, &error);
                force_stdout_logging = true;
            }
            Err(error) => return Err(error),
        }
    }

    // ── Tracing subscriber registry ───────────────────────────────────────────
    let tracer_layer = tracer_provider
        .as_ref()
        .map(|p| OpenTelemetryLayer::new(p.tracer(service_name.to_string())));
    let metrics_layer = meter_provider.as_ref().map(|p| MetricsLayer::new(p.clone()));

    // Optional stdout mirror (matching init_file_logging_internal logic)
    // This is separate from OTLP stdout logic. If file logging is enabled, we honor its stdout rules.
    if force_stdout_logging || crate::telemetry::local::resolve_file_stdout_mirror(config.log_stdout_enabled, is_production) {
        let (stdout_nb, stdout_g) = tracing_appender::non_blocking(std::io::stdout());
        stdout_guard = Some(stdout_g);
        stdout_layer_opt = Some(build_json_log_layer(stdout_nb, std::io::stdout().is_terminal(), span_events, span_list));
    }
    let local_file_fallback_enabled = file_layer_opt.is_some();
    let stdout_mirror_enabled = stdout_guard.is_some();
    let filter = build_env_filter(logger_level, None);
    tracing_subscriber::registry()
        .with(filter)
        .with(crate::observations::LogLayer)
        .with(super::http2_ping_timeout_layer())
        .with(pyroscope_log_filter())
        .with(s3_dependency_log_filter())
        .with(ErrorLayer::default())
        .with(file_layer_opt)
        .with(stdout_layer_opt)
        .with(tracer_layer)
        .with(otel_bridge)
        .with(metrics_layer)
        .try_init()
        .map_err(|err| TelemetryError::SubscriberInit(err.to_string()))?;

    counter!("rustfs_start_total").increment(1);
    let redacted_trace_ep = sanitize_otlp_endpoint_for_log(&trace_ep);
    let redacted_metric_ep = sanitize_otlp_endpoint_for_log(&metric_ep);
    let redacted_log_ep = sanitize_otlp_endpoint_for_log(&log_ep);
    info!(
        backend = "otlp_http",
        trace_endpoint = %redacted_trace_ep,
        metric_endpoint = %redacted_metric_ep,
        log_endpoint = %redacted_log_ep,
        local_file_fallback_enabled,
        stdout_mirror_enabled,
        output_format = "json",
        logger_level,
        is_production,
        "Initialized observability"
    );

    Ok(OtelGuard {
        tracer_provider,
        meter_provider,
        logger_provider,
        profiling_agent: None,
        tracing_guard,
        stdout_guard,
        cleanup_handle,
    })
}

// ─── Private builder helpers ──────────────────────────────────────────────────

/// Build an optional [`SdkTracerProvider`] for the given trace endpoint.
///
/// Returns `None` when the endpoint is empty or trace export is disabled.
/// When enabled, the provider is also registered as the global tracer provider
/// and installs a composite propagator supporting both W3C TraceContext
/// (traceparent header) and W3C Baggage (baggage header) propagation.
fn build_tracer_provider(
    trace_ep: &str,
    config: &OtelConfig,
    otlp_tls: Option<&OtlpTlsConfig>,
    res: opentelemetry_sdk::Resource,
    sampler: Sampler,
    use_stdout: bool,
) -> Result<Option<SdkTracerProvider>, TelemetryError> {
    if trace_ep.is_empty() || !config.traces_export_enabled.unwrap_or(DEFAULT_OBS_TRACES_EXPORT_ENABLED) {
        return Ok(None);
    }

    let mut exporter_builder = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(trace_ep)
        .with_protocol(Protocol::HttpBinary)
        .with_compression(Compression::Gzip);
    let trace_headers = resolve_signal_headers(config.endpoint_headers.as_deref(), config.trace_headers.as_deref());
    if !trace_headers.is_empty() {
        exporter_builder = exporter_builder.with_headers(trace_headers);
    }
    let timeout = resolve_signal_timeout(config.endpoint_timeout_millis, config.trace_timeout_millis);
    if let Some(timeout) = timeout {
        exporter_builder = exporter_builder.with_timeout(timeout);
    }
    if let Some(http_client) = build_otlp_http_client(otlp_tls, timeout, OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)? {
        exporter_builder = exporter_builder.with_http_client(http_client);
    }
    let exporter = exporter_builder
        .build()
        .map_err(|e| TelemetryError::BuildSpanExporter(e.to_string()))?;

    let mut builder = SdkTracerProvider::builder()
        .with_sampler(sampler)
        .with_id_generator(RandomIdGenerator::default())
        .with_resource(res)
        .with_batch_exporter(exporter);

    if use_stdout {
        builder = builder.with_batch_exporter(opentelemetry_stdout::SpanExporter::default());
    }

    let provider = builder.build();
    global::set_tracer_provider(provider.clone());

    // Configure composite propagator to support multiple trace context formats:
    // - W3C TraceContext (traceparent header) - standard format for distributed tracing
    // - W3C Baggage (baggage header) - for propagating user-defined key-value pairs
    let propagator =
        TextMapCompositePropagator::new(vec![Box::new(TraceContextPropagator::new()), Box::new(BaggagePropagator::new())]);
    global::set_text_map_propagator(propagator);

    Ok(Some(provider))
}

/// Convert a configured sample ratio into the SDK sampler strategy.
///
/// Invalid or non-finite ratios fall back to `AlwaysOn` so telemetry does not
/// disappear due to configuration mistakes.
fn build_tracer_sampler(sample_ratio: f64) -> Sampler {
    if sample_ratio.is_finite() && (0.0..=1.0).contains(&sample_ratio) {
        Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(sample_ratio)))
    } else {
        Sampler::ParentBased(Box::new(Sampler::AlwaysOn))
    }
}

fn resolve_otlp_use_stdout(config_use_stdout: Option<bool>, is_production: bool) -> bool {
    config_use_stdout.unwrap_or(!is_production)
}

fn normalize_otlp_root_endpoint(root_ep: &str) -> &str {
    root_ep.trim_end_matches('/')
}

/// Strip userinfo, query parameters, and fragments from OTLP endpoint URLs
/// before emitting them in structured startup logs.
fn sanitize_otlp_endpoint_for_log(endpoint: &str) -> String {
    if endpoint.is_empty() {
        return String::new();
    }
    let Ok(mut parsed) = url::Url::parse(endpoint) else {
        return "[redacted]".to_string();
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return "[redacted]".to_string();
    }
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_query(None);
    parsed.set_fragment(None);
    parsed.to_string()
}

fn resolve_signal_endpoint(signal_endpoint: Option<&str>, root_ep: &str, suffix: &str) -> String {
    signal_endpoint
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| {
            if root_ep.is_empty() {
                String::new()
            } else {
                format!("{root_ep}{suffix}")
            }
        })
}

/// Build an optional [`SdkMeterProvider`] for the given metrics endpoint.
///
/// Returns `None` when the endpoint is empty or metric export is disabled.
/// The provider is paired with the crate's metrics recorder so `metrics` crate
/// instruments flow into OpenTelemetry readers.
fn build_meter_provider(
    metric_ep: &str,
    config: &OtelConfig,
    otlp_tls: Option<&OtlpTlsConfig>,
    res: opentelemetry_sdk::Resource,
    service_name: &str,
    use_stdout: bool,
) -> Result<Option<SdkMeterProvider>, TelemetryError> {
    if metric_ep.is_empty() || !config.metrics_export_enabled.unwrap_or(DEFAULT_OBS_METRICS_EXPORT_ENABLED) {
        return Ok(None);
    }

    let mut exporter_builder = opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .with_endpoint(metric_ep)
        .with_temporality(opentelemetry_sdk::metrics::Temporality::default())
        .with_protocol(Protocol::HttpBinary)
        .with_compression(Compression::Gzip);
    let metric_headers = resolve_signal_headers(config.endpoint_headers.as_deref(), config.metric_headers.as_deref());
    if !metric_headers.is_empty() {
        exporter_builder = exporter_builder.with_headers(metric_headers);
    }
    let timeout = resolve_signal_timeout(config.endpoint_timeout_millis, config.metric_timeout_millis);
    if let Some(timeout) = timeout {
        exporter_builder = exporter_builder.with_timeout(timeout);
    }
    if let Some(http_client) = build_otlp_http_client(otlp_tls, timeout, OTEL_EXPORTER_OTLP_METRICS_TIMEOUT)? {
        exporter_builder = exporter_builder.with_http_client(http_client);
    }
    let exporter = exporter_builder
        .build()
        .map_err(|e| TelemetryError::BuildMetricExporter(e.to_string()))?;

    let meter_interval = resolve_meter_interval(config);

    let (provider, recorder) = Recorder::builder(service_name.to_string())
        .with_meter_provider(|b: opentelemetry_sdk::metrics::MeterProviderBuilder| {
            let b = b
                .with_resource(res)
                .with_reader(
                    PeriodicReader::builder(exporter)
                        .with_interval(Duration::from_secs(meter_interval))
                        .build(),
                )
                .with_view(duration_histogram_view);
            if use_stdout {
                b.with_reader(create_periodic_reader(meter_interval))
            } else {
                b
            }
        })
        .build();

    global::set_meter_provider(provider.clone());
    install_process_global_recorder(recorder).map_err(|e| TelemetryError::InstallMetricsRecorder(e.to_string()))?;
    set_observability_metric_enabled(true);
    Ok(Some(provider))
}

/// Apply RustFS's explicit histogram bucket views for duration (`_seconds` / internode `_ms`),
/// byte-size (`_bytes`), and vector row-count (`rustfs_vector_*_rows`) instruments.
pub fn default_histogram_view(instrument: &Instrument) -> Option<Stream> {
    duration_histogram_view(instrument)
}

fn duration_histogram_view(instrument: &Instrument) -> Option<Stream> {
    if !matches!(instrument.kind(), opentelemetry_sdk::metrics::InstrumentKind::Histogram) {
        return None;
    }
    let boundaries = duration_histogram_buckets(instrument.name())
        .or_else(|| byte_size_histogram_buckets(instrument.name()))
        .or_else(|| vector_row_count_histogram_buckets(instrument.name()))?;

    Stream::builder()
        .with_aggregation(Aggregation::ExplicitBucketHistogram {
            boundaries: boundaries.to_vec(),
            record_min_max: true,
        })
        .build()
        .ok()
}

fn duration_histogram_buckets(name: &str) -> Option<&'static [f64]> {
    match name {
        "rustfs_http_server_request_duration_seconds"
        | "rustfs_http_server_response_body_chunk_latency_seconds"
        | "rustfs_http_server_response_body_stream_duration_seconds" => Some(HTTP_SERVER_DURATION_HISTOGRAM_BUCKETS),
        _ if LOCAL_BATCH_DURATION_HISTOGRAM_METRICS.contains(&name) => Some(LOCAL_BATCH_DURATION_HISTOGRAM_BUCKETS),
        _ if GET_OBJECT_DURATION_HISTOGRAM_METRICS.contains(&name) => Some(GET_OBJECT_DURATION_HISTOGRAM_BUCKETS),
        _ if OBJECT_LOCK_DURATION_HISTOGRAM_METRICS.contains(&name) => Some(OBJECT_LOCK_DURATION_HISTOGRAM_BUCKETS),
        _ if INTERNODE_DURATION_HISTOGRAM_METRICS.contains(&name) => Some(INTERNODE_DURATION_HISTOGRAM_BUCKETS),
        _ if name.starts_with("rustfs_") && name.ends_with("_seconds") => Some(DEFAULT_RUSTFS_SECONDS_HISTOGRAM_BUCKETS),
        _ => None,
    }
}

fn byte_size_histogram_buckets(name: &str) -> Option<&'static [f64]> {
    (name.starts_with("rustfs_") && name.ends_with("_bytes")).then_some(BYTE_SIZE_HISTOGRAM_BUCKETS)
}

fn vector_row_count_histogram_buckets(name: &str) -> Option<&'static [f64]> {
    (name.starts_with("rustfs_vector_") && name.ends_with("_rows")).then_some(VECTOR_ROW_COUNT_HISTOGRAM_BUCKETS)
}

/// Build an optional [`SdkLoggerProvider`] for the given log endpoint.
///
/// Returns `None` when the endpoint is empty or log export is disabled.
/// The caller wraps the resulting provider in an OpenTelemetry tracing bridge.
fn build_logger_provider(
    log_ep: &str,
    config: &OtelConfig,
    otlp_tls: Option<&OtlpTlsConfig>,
    res: opentelemetry_sdk::Resource,
    use_stdout: bool,
) -> Result<Option<SdkLoggerProvider>, TelemetryError> {
    if log_ep.is_empty() || !config.logs_export_enabled.unwrap_or(DEFAULT_OBS_LOGS_EXPORT_ENABLED) {
        return Ok(None);
    }

    let mut exporter_builder = opentelemetry_otlp::LogExporter::builder()
        .with_http()
        .with_endpoint(log_ep)
        .with_protocol(Protocol::HttpBinary)
        .with_compression(Compression::Gzip);
    let log_headers = resolve_signal_headers(config.endpoint_headers.as_deref(), config.log_headers.as_deref());
    if !log_headers.is_empty() {
        exporter_builder = exporter_builder.with_headers(log_headers);
    }
    let timeout = resolve_signal_timeout(config.endpoint_timeout_millis, config.log_timeout_millis);
    if let Some(timeout) = timeout {
        exporter_builder = exporter_builder.with_timeout(timeout);
    }
    if let Some(http_client) = build_otlp_http_client(otlp_tls, timeout, OTEL_EXPORTER_OTLP_LOGS_TIMEOUT)? {
        exporter_builder = exporter_builder.with_http_client(http_client);
    }
    let exporter = exporter_builder
        .build()
        .map_err(|e| TelemetryError::BuildLogExporter(e.to_string()))?;

    let mut builder = SdkLoggerProvider::builder().with_resource(res);
    builder = builder.with_batch_exporter(exporter);
    if use_stdout {
        builder = builder.with_batch_exporter(opentelemetry_stdout::LogExporter::default());
    }
    Ok(Some(builder.build()))
}

/// Start the Pyroscope continuous profiling agent when profiling is enabled.
///
/// Returns `None` when profiling export is disabled, when no usable
/// profiling endpoint is configured, or when building or starting the agent
/// fails.
#[cfg(all(
    feature = "pyroscope",
    any(target_os = "macos", all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))
))]
pub(super) fn init_profiler(config: &OtelConfig) -> Option<ProfilingAgent> {
    use pyroscope::backend::{BackendConfig, PprofConfig, pprof_backend};
    use pyroscope::pyroscope::PyroscopeAgentBuilder;
    use rustfs_config::VERSION;

    if !config
        .profiling_export_enabled
        .unwrap_or(rustfs_config::DEFAULT_OBS_PROFILING_EXPORT_ENABLED)
    {
        return None;
    }

    let Some(endpoint) = config
        .profiling_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|endpoint| !endpoint.is_empty())
    else {
        warn!(
            backend = "pyroscope",
            result = "profiling_endpoint_missing",
            "Profiling export is enabled but no profiling endpoint was configured"
        );
        return None;
    };

    if url::Url::parse(endpoint).is_err() {
        log_profiler_failure("profiling_endpoint_invalid", "invalid_endpoint");
        return None;
    }

    // Configure Pyroscope Agent
    let backend = pprof_backend(PprofConfig::default(), BackendConfig::default());
    let service_name = config.service_name.as_deref().unwrap_or(APP_NAME);
    let version = config.service_version.as_deref().unwrap_or(VERSION);
    let sample_rate = 100; // 100 Hz

    let agent = match PyroscopeAgentBuilder::new(endpoint, service_name, sample_rate, "pyroscope-rs", "1.0.1", backend)
        .tags(vec![("version", version), ("profile_type", "cpu")])
        .build()
    {
        Ok(agent) => agent,
        Err(_) => {
            log_profiler_failure("profiling_agent_build_failed", "build");
            return None;
        }
    };

    match agent.start() {
        Ok(agent) => Some(agent),
        Err(_) => {
            log_profiler_failure("profiling_agent_start_failed", "start");
            None
        }
    }
}

#[cfg(not(all(
    feature = "pyroscope",
    any(target_os = "macos", all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))
)))]
pub(super) fn init_profiler(config: &OtelConfig) -> Option<ProfilingAgent> {
    if config
        .profiling_export_enabled
        .unwrap_or(rustfs_config::DEFAULT_OBS_PROFILING_EXPORT_ENABLED)
    {
        warn!(
            backend = "pyroscope",
            result = "profiling_feature_not_compiled",
            required_feature = "pyroscope",
            "Profiling export is enabled but this binary was built without Pyroscope support"
        );
    }
    None
}

/// Create a stdout periodic metrics reader for the given interval.
///
/// This helper is primarily used for local development and diagnostics when
/// operators want to see exported metric points without an OTLP collector.
fn create_periodic_reader(interval: u64) -> PeriodicReader<opentelemetry_stdout::MetricExporter> {
    PeriodicReader::builder(opentelemetry_stdout::MetricExporter::default())
        .with_interval(Duration::from_secs(interval))
        .build()
}

fn resolve_meter_interval(config: &OtelConfig) -> u64 {
    match config.meter_interval {
        Some(0) => {
            warn!(
                result = "invalid_meter_interval",
                configured_seconds = 0_u64,
                fallback_seconds = METER_INTERVAL,
                "Metrics export interval is invalid; using default interval"
            );
            METER_INTERVAL
        }
        Some(interval) => interval,
        None => METER_INTERVAL,
    }
}

fn resolve_signal_headers(common_headers: Option<&str>, signal_headers: Option<&str>) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    if let Some(raw_headers) = common_headers {
        headers.extend(parse_otlp_headers(raw_headers));
    }
    if let Some(raw_headers) = signal_headers {
        headers.extend(parse_otlp_headers(raw_headers));
    }
    headers
}

fn parse_otlp_headers(raw_headers: &str) -> HashMap<String, String> {
    raw_headers
        .split(',')
        .filter_map(|entry| {
            let (key, value) = entry.split_once('=')?;
            let key = key.trim();
            if key.is_empty() {
                return None;
            }
            let value = percent_decode_str(value.trim()).decode_utf8().ok()?;
            Some((key.to_string(), value.into_owned()))
        })
        .collect()
}

fn resolve_signal_timeout(common_timeout_millis: Option<u64>, signal_timeout_millis: Option<u64>) -> Option<Duration> {
    signal_timeout_millis
        .or(common_timeout_millis)
        .filter(|timeout_millis| *timeout_millis > 0)
        .map(Duration::from_millis)
}

struct OtlpTlsConfig {
    certificates: Vec<reqwest::Certificate>,
    identity: Option<reqwest::Identity>,
}

impl OtlpTlsConfig {
    fn load(config: &OtelConfig) -> Result<Option<Self>, TelemetryError> {
        let certificates = match config.tls_ca_file.as_deref() {
            Some(ca_file) => load_otlp_tls_ca_bundle(ca_file)?,
            None => Vec::new(),
        };
        let identity =
            load_otlp_tls_client_identity(config.tls_client_cert_file.as_deref(), config.tls_client_key_file.as_deref())?;
        if certificates.is_empty() && identity.is_none() {
            return Ok(None);
        }
        Ok(Some(Self { certificates, identity }))
    }

    fn build_http_client(
        &self,
        configured_timeout: Option<Duration>,
        otel_signal_timeout_env: &str,
    ) -> Result<reqwest::blocking::Client, TelemetryError> {
        // OpenTelemetry's default processors call exporters on standard threads without a Tokio runtime.
        let timeout = configured_timeout.unwrap_or_else(|| resolve_otlp_http_timeout(otel_signal_timeout_env));
        std::thread::Builder::new()
            .name("otlp-http-client-init".to_string())
            .spawn({
                let certificates = self.certificates.clone();
                let identity = self.identity.clone();
                move || {
                    let mut builder = reqwest::blocking::Client::builder().timeout(timeout);
                    if !certificates.is_empty() {
                        builder = builder.tls_certs_merge(certificates);
                    }
                    if let Some(identity) = identity {
                        builder = builder.identity(identity);
                    }
                    builder.build()
                }
            })
            .map_err(|error| TelemetryError::Io(error.to_string()))?
            .join()
            .map_err(|_| TelemetryError::Io("OTLP HTTP client initialization thread panicked".to_string()))?
            .map_err(TelemetryError::BuildOtlpHttpClient)
    }
}

fn load_otlp_tls_ca_bundle(ca_file: &str) -> Result<Vec<reqwest::Certificate>, TelemetryError> {
    let path = Path::new(ca_file);
    if !path.is_absolute() {
        return Err(TelemetryError::OtlpTlsCaPathNotAbsolute);
    }

    let pem_bundle = fs::read(path).map_err(TelemetryError::OtlpTlsCaRead)?;
    if pem_bundle.iter().all(u8::is_ascii_whitespace) {
        return Err(TelemetryError::OtlpTlsCaEmpty);
    }
    let certificates = reqwest::Certificate::from_pem_bundle(&pem_bundle).map_err(TelemetryError::OtlpTlsCaParse)?;
    if certificates.is_empty() {
        return Err(TelemetryError::OtlpTlsCaInvalid);
    }
    Ok(certificates)
}

fn load_otlp_tls_client_identity(
    client_cert_file: Option<&str>,
    client_key_file: Option<&str>,
) -> Result<Option<reqwest::Identity>, TelemetryError> {
    let (Some(client_cert_file), Some(client_key_file)) = (client_cert_file, client_key_file) else {
        if client_cert_file.is_some() || client_key_file.is_some() {
            return Err(TelemetryError::OtlpTlsClientIdentityIncomplete);
        }
        return Ok(None);
    };

    let cert_path = Path::new(client_cert_file);
    if !cert_path.is_absolute() {
        return Err(TelemetryError::OtlpTlsClientCertPathNotAbsolute);
    }
    let key_path = Path::new(client_key_file);
    if !key_path.is_absolute() {
        return Err(TelemetryError::OtlpTlsClientKeyPathNotAbsolute);
    }

    let cert_pem = fs::read(cert_path).map_err(TelemetryError::OtlpTlsClientCertRead)?;
    if cert_pem.iter().all(u8::is_ascii_whitespace) {
        return Err(TelemetryError::OtlpTlsClientCertEmpty);
    }
    let certificates = reqwest::Certificate::from_pem_bundle(&cert_pem).map_err(TelemetryError::OtlpTlsClientCertParse)?;
    if certificates.is_empty() {
        return Err(TelemetryError::OtlpTlsClientCertInvalid);
    }

    let key_pem = fs::read(key_path).map_err(TelemetryError::OtlpTlsClientKeyRead)?;
    if key_pem.iter().all(u8::is_ascii_whitespace) {
        return Err(TelemetryError::OtlpTlsClientKeyEmpty);
    }

    let mut identity_pem = cert_pem;
    identity_pem.push(b'\n');
    identity_pem.extend_from_slice(&key_pem);
    reqwest::Identity::from_pem(&identity_pem)
        .map(Some)
        .map_err(TelemetryError::OtlpTlsClientIdentityParse)
}

fn build_otlp_http_client(
    otlp_tls: Option<&OtlpTlsConfig>,
    configured_timeout: Option<Duration>,
    otel_signal_timeout_env: &str,
) -> Result<Option<reqwest::blocking::Client>, TelemetryError> {
    otlp_tls
        .map(|tls| tls.build_http_client(configured_timeout, otel_signal_timeout_env))
        .transpose()
}

fn resolve_otlp_http_timeout(signal_timeout_env: &str) -> Duration {
    [signal_timeout_env, OTEL_EXPORTER_OTLP_TIMEOUT]
        .into_iter()
        .find_map(|name| std::env::var(name).ok().and_then(|value| value.parse::<u64>().ok()))
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_OTLP_HTTP_TIMEOUT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;
    use std::io::{self, Write};
    use std::path::Path;
    use std::process::Command;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const LOG_TRACER_CHILD_ENV: &str = "RUSTFS_OBS_LOG_TRACER_CHILD";

    fn config_with_tls_ca_file(path: &Path) -> OtelConfig {
        OtelConfig {
            tls_ca_file: Some(path.display().to_string()),
            ..OtelConfig::default()
        }
    }

    fn load_tls_config(config: &OtelConfig) -> OtlpTlsConfig {
        OtlpTlsConfig::load(config)
            .expect("load OTLP TLS config")
            .expect("configured TLS files should produce a TLS config")
    }

    fn load_tls_ca_bundle(path: &Path) -> OtlpTlsConfig {
        load_tls_config(&config_with_tls_ca_file(path))
    }

    struct TestClientIdentity {
        cert_pem: String,
        key_pem: String,
    }

    fn generate_test_client_identity() -> (String, TestClientIdentity) {
        use rcgen::{
            BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
        };

        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let ca_key = KeyPair::generate().expect("generate client CA key");
        let ca = CertifiedIssuer::self_signed(ca_params, ca_key).expect("generate client CA certificate");

        let client_key = KeyPair::generate().expect("generate client key");
        let mut client_params = CertificateParams::default();
        client_params.is_ca = IsCa::ExplicitNoCa;
        client_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let client_cert = client_params
            .signed_by(&client_key, &ca)
            .expect("sign client certificate with test CA");
        (
            ca.pem(),
            TestClientIdentity {
                cert_pem: client_cert.pem(),
                key_pem: client_key.serialize_pem(),
            },
        )
    }

    async fn spawn_test_mtls_server(
        expected_connections: usize,
    ) -> (String, String, TestClientIdentity, tokio::task::JoinHandle<(usize, usize)>) {
        use rustls_pki_types::pem::PemObject;

        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let (client_ca_pem, client_identity) = generate_test_client_identity();
        let certified =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate TLS server certificate");
        let server_ca_pem = certified.cert.pem();
        let private_key = rustls_pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der())
            .expect("convert TLS server private key");
        let mut client_roots = rustls::RootCertStore::empty();
        client_roots
            .add(rustls_pki_types::CertificateDer::from_pem_slice(client_ca_pem.as_bytes()).expect("parse client CA certificate"))
            .expect("trust client CA certificate");
        let provider = rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .expect("installed test TLS provider");
        let client_verifier =
            rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(client_roots), provider.clone())
                .build()
                .expect("build client certificate verifier");
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("test TLS protocol versions")
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(vec![certified.cert.der().clone()], private_key)
            .expect("build mTLS server config");
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mTLS test server");
        let endpoint = format!("https://{}", listener.local_addr().expect("read mTLS test server address"));
        let server = tokio::spawn(async move {
            let (mut accepted, mut rejected) = (0, 0);
            while accepted + rejected < expected_connections {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let Ok(mut stream) = acceptor.accept(stream).await else {
                    rejected += 1;
                    continue;
                };
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1_024];
                while let Ok(read) = stream.read(&mut buffer).await {
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                if stream
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    .await
                    .is_err()
                    || stream.shutdown().await.is_err()
                {
                    break;
                }
                accepted += 1;
            }
            (accepted, rejected)
        });
        (endpoint, server_ca_pem, client_identity, server)
    }

    async fn spawn_test_tls_server() -> (String, String, tokio::task::JoinHandle<bool>) {
        spawn_test_tls_server_with_requests(1).await
    }

    async fn spawn_test_tls_server_with_requests(request_count: usize) -> (String, String, tokio::task::JoinHandle<bool>) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certified =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate TLS server certificate");
        let ca_pem = certified.cert.pem();
        let private_key = rustls_pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der())
            .expect("convert TLS server private key");
        let config = rustls::ServerConfig::builder_with_provider(
            rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .expect("installed test TLS provider"),
        )
        .with_safe_default_protocol_versions()
        .expect("test TLS protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certified.cert.der().clone()], private_key)
        .expect("build TLS server config");
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind TLS test server");
        let endpoint = format!("https://{}", listener.local_addr().expect("read TLS test server address"));
        let server = tokio::spawn(async move {
            for _ in 0..request_count {
                let Ok((stream, _)) = listener.accept().await else {
                    return false;
                };
                let Ok(mut stream) = acceptor.accept(stream).await else {
                    return false;
                };
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1_024];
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
                if stream
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    .await
                    .is_err()
                    || stream.shutdown().await.is_err()
                {
                    return false;
                }
            }
            true
        });
        (endpoint, ca_pem, server)
    }

    #[tokio::test]
    async fn periodic_reader_exports_with_custom_ca_without_a_tokio_reactor() {
        use opentelemetry::metrics::MeterProvider as _;

        let (endpoint, ca_pem, server) = spawn_test_tls_server_with_requests(2).await;
        let file = tempfile::NamedTempFile::new().expect("create CA file");
        std::fs::write(file.path(), ca_pem).expect("write CA file");
        let bundle = load_tls_ca_bundle(file.path());
        let client = build_otlp_http_client(Some(&bundle), Some(Duration::from_secs(1)), OTEL_EXPORTER_OTLP_METRICS_TIMEOUT)
            .expect("build custom CA client")
            .expect("custom CA should build a client");
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_endpoint(endpoint)
            .with_protocol(Protocol::HttpBinary)
            .with_http_client(client)
            .build()
            .expect("build OTLP metrics exporter");
        let reader = PeriodicReader::builder(exporter)
            .with_interval(Duration::from_secs(60))
            .build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let counter = provider.meter("test").u64_counter("test.counter").build();
        counter.add(1, &[]);

        tokio::task::spawn_blocking(move || {
            provider.force_flush().expect("flush metric through periodic reader");
            provider.shutdown().expect("shutdown periodic reader");
        })
        .await
        .expect("periodic reader worker task");
        assert!(server.await.expect("TLS test server task"));
    }

    #[tokio::test]
    async fn otlp_http_client_trusts_every_certificate_in_a_pem_bundle() {
        let (first_endpoint, first_ca_pem, first_server) = spawn_test_tls_server().await;
        let (second_endpoint, second_ca_pem, second_server) = spawn_test_tls_server().await;
        let file = tempfile::NamedTempFile::new().expect("create CA bundle file");
        std::fs::write(file.path(), format!("{first_ca_pem}\n{second_ca_pem}")).expect("write CA bundle");

        let bundle = load_tls_ca_bundle(file.path());
        let client = build_otlp_http_client(Some(&bundle), Some(Duration::from_millis(250)), OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
            .expect("build client with CA bundle")
            .expect("custom CA should build a client");
        // Exercise the client on a blocking worker without a Tokio reactor, as the default exporters do.
        let first_client = client.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || first_client.get(first_endpoint).send().map(|response| response.status()))
                .await
                .expect("first blocking client request task")
                .expect("first bundled CA should complete TLS handshake"),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            tokio::task::spawn_blocking(move || client.get(second_endpoint).send().map(|response| response.status()))
                .await
                .expect("second blocking client request task")
                .expect("second bundled CA should complete TLS handshake"),
            reqwest::StatusCode::OK
        );
        assert!(first_server.await.expect("first bundled TLS server task"));
        assert!(second_server.await.expect("second bundled TLS server task"));
    }

    #[test]
    fn otlp_http_client_rejects_relative_missing_empty_and_invalid_ca_files() {
        let relative = OtelConfig {
            tls_ca_file: Some("otlp-ca.pem".to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(OtlpTlsConfig::load(&relative), Err(TelemetryError::OtlpTlsCaPathNotAbsolute)));

        let missing_directory = tempfile::tempdir().expect("create missing CA directory");
        let missing = OtelConfig {
            tls_ca_file: Some(missing_directory.path().join("otlp-ca.pem").display().to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(OtlpTlsConfig::load(&missing), Err(TelemetryError::OtlpTlsCaRead(_))));

        let empty = tempfile::NamedTempFile::new().expect("create empty CA file");
        assert!(matches!(
            OtlpTlsConfig::load(&config_with_tls_ca_file(empty.path())),
            Err(TelemetryError::OtlpTlsCaEmpty)
        ));

        let invalid = tempfile::NamedTempFile::new().expect("create invalid CA file");
        std::fs::write(invalid.path(), b"not a PEM certificate").expect("write invalid CA file");
        assert!(matches!(
            OtlpTlsConfig::load(&config_with_tls_ca_file(invalid.path())),
            Err(TelemetryError::OtlpTlsCaInvalid)
        ));
    }

    #[tokio::test]
    async fn otlp_http_client_trusts_the_configured_ca_and_rejects_another_ca() {
        let (endpoint, ca_pem, trusted_server) = spawn_test_tls_server().await;
        let trusted_file = tempfile::NamedTempFile::new().expect("create trusted CA file");
        std::fs::write(trusted_file.path(), ca_pem).expect("write trusted CA file");
        let trusted_bundle = load_tls_ca_bundle(trusted_file.path());
        let trusted_client =
            build_otlp_http_client(Some(&trusted_bundle), Some(Duration::from_secs(1)), OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
                .expect("build trusted client")
                .expect("custom CA should build a client");
        assert_eq!(
            tokio::task::spawn_blocking(move || trusted_client.get(&endpoint).send().map(|response| response.status()))
                .await
                .expect("trusted blocking client request task")
                .expect("configured CA should complete TLS handshake"),
            reqwest::StatusCode::OK
        );
        assert!(trusted_server.await.expect("trusted TLS server task"));

        let (endpoint, _ca_pem, untrusted_server) = spawn_test_tls_server().await;
        let wrong_ca =
            rcgen::generate_simple_self_signed(vec!["wrong.test".to_string()]).expect("generate unrelated CA certificate");
        let untrusted_file = tempfile::NamedTempFile::new().expect("create unrelated CA file");
        std::fs::write(untrusted_file.path(), wrong_ca.cert.pem()).expect("write unrelated CA file");
        let untrusted_bundle = load_tls_ca_bundle(untrusted_file.path());
        let untrusted_client =
            build_otlp_http_client(Some(&untrusted_bundle), Some(Duration::from_secs(1)), OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
                .expect("build untrusted client")
                .expect("custom CA should build a client");
        assert!(
            tokio::task::spawn_blocking(move || untrusted_client.get(&endpoint).send().is_err())
                .await
                .expect("untrusted blocking client request task")
        );
        assert!(!untrusted_server.await.expect("untrusted TLS server task"));
    }

    #[test]
    fn otlp_http_client_is_not_built_without_a_custom_ca_file() {
        assert!(
            build_otlp_http_client(None, None, OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
                .expect("no CA file keeps the default client")
                .is_none()
        );
        assert!(
            OtlpTlsConfig::load(&OtelConfig::default())
                .expect("default config has no OTLP TLS files")
                .is_none()
        );
    }

    #[test]
    fn otlp_http_client_builds_identity_only_configuration_without_a_custom_ca() {
        let certified = rcgen::generate_simple_self_signed(vec!["client.test".to_string()]).expect("generate client certificate");
        let cert_file = tempfile::NamedTempFile::new().expect("create client certificate file");
        std::fs::write(cert_file.path(), certified.cert.pem()).expect("write client certificate file");
        let key_file = tempfile::NamedTempFile::new().expect("create client key file");
        std::fs::write(key_file.path(), certified.signing_key.serialize_pem()).expect("write client key file");
        let config = OtelConfig {
            tls_client_cert_file: Some(cert_file.path().display().to_string()),
            tls_client_key_file: Some(key_file.path().display().to_string()),
            ..OtelConfig::default()
        };

        let tls = load_tls_config(&config);
        assert!(
            build_otlp_http_client(Some(&tls), Some(Duration::from_secs(1)), OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
                .expect("identity-only TLS config should build a client")
                .is_some()
        );
    }

    #[test]
    fn otlp_http_client_rejects_incomplete_or_invalid_client_identity_files() {
        let certified = rcgen::generate_simple_self_signed(vec!["client.test".to_string()]).expect("generate client certificate");
        let valid_cert = tempfile::NamedTempFile::new().expect("create client certificate file");
        std::fs::write(valid_cert.path(), certified.cert.pem()).expect("write client certificate file");
        let valid_key = tempfile::NamedTempFile::new().expect("create client key file");
        std::fs::write(valid_key.path(), certified.signing_key.serialize_pem()).expect("write client key file");

        let only_cert = OtelConfig {
            tls_client_cert_file: Some(valid_cert.path().display().to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(
            OtlpTlsConfig::load(&only_cert),
            Err(TelemetryError::OtlpTlsClientIdentityIncomplete)
        ));
        let only_key = OtelConfig {
            tls_client_key_file: Some(valid_key.path().display().to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(
            OtlpTlsConfig::load(&only_key),
            Err(TelemetryError::OtlpTlsClientIdentityIncomplete)
        ));

        let relative_cert = OtelConfig {
            tls_client_cert_file: Some("otlp-client.pem".to_string()),
            tls_client_key_file: Some(valid_key.path().display().to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(
            OtlpTlsConfig::load(&relative_cert),
            Err(TelemetryError::OtlpTlsClientCertPathNotAbsolute)
        ));
        let relative_key = OtelConfig {
            tls_client_cert_file: Some(valid_cert.path().display().to_string()),
            tls_client_key_file: Some("otlp-client-key.pem".to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(
            OtlpTlsConfig::load(&relative_key),
            Err(TelemetryError::OtlpTlsClientKeyPathNotAbsolute)
        ));

        let missing_directory = tempfile::tempdir().expect("create missing client identity directory");
        let missing_cert = OtelConfig {
            tls_client_cert_file: Some(missing_directory.path().join("client.pem").display().to_string()),
            tls_client_key_file: Some(valid_key.path().display().to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(
            OtlpTlsConfig::load(&missing_cert),
            Err(TelemetryError::OtlpTlsClientCertRead(_))
        ));
        let missing_key = OtelConfig {
            tls_client_cert_file: Some(valid_cert.path().display().to_string()),
            tls_client_key_file: Some(missing_directory.path().join("client-key.pem").display().to_string()),
            ..OtelConfig::default()
        };
        assert!(matches!(OtlpTlsConfig::load(&missing_key), Err(TelemetryError::OtlpTlsClientKeyRead(_))));

        let empty_cert = tempfile::NamedTempFile::new().expect("create empty client certificate file");
        let empty_key = tempfile::NamedTempFile::new().expect("create empty client key file");
        assert!(matches!(
            OtlpTlsConfig::load(&OtelConfig {
                tls_client_cert_file: Some(empty_cert.path().display().to_string()),
                tls_client_key_file: Some(valid_key.path().display().to_string()),
                ..OtelConfig::default()
            }),
            Err(TelemetryError::OtlpTlsClientCertEmpty)
        ));
        assert!(matches!(
            OtlpTlsConfig::load(&OtelConfig {
                tls_client_cert_file: Some(valid_cert.path().display().to_string()),
                tls_client_key_file: Some(empty_key.path().display().to_string()),
                ..OtelConfig::default()
            }),
            Err(TelemetryError::OtlpTlsClientKeyEmpty)
        ));

        let invalid_cert = tempfile::NamedTempFile::new().expect("create invalid client certificate file");
        std::fs::write(invalid_cert.path(), b"not a PEM certificate").expect("write invalid client certificate file");
        assert!(matches!(
            OtlpTlsConfig::load(&OtelConfig {
                tls_client_cert_file: Some(invalid_cert.path().display().to_string()),
                tls_client_key_file: Some(valid_key.path().display().to_string()),
                ..OtelConfig::default()
            }),
            Err(TelemetryError::OtlpTlsClientCertInvalid)
        ));

        let invalid_key = tempfile::NamedTempFile::new().expect("create invalid client key file");
        std::fs::write(invalid_key.path(), b"not a PEM private key").expect("write invalid client key file");
        assert!(matches!(
            OtlpTlsConfig::load(&OtelConfig {
                tls_client_cert_file: Some(valid_cert.path().display().to_string()),
                tls_client_key_file: Some(invalid_key.path().display().to_string()),
                ..OtelConfig::default()
            }),
            Err(TelemetryError::OtlpTlsClientIdentityParse(_))
        ));
    }

    #[tokio::test]
    async fn otlp_http_client_presents_client_certificate_for_mutual_tls() {
        let (endpoint, server_ca_pem, client_identity, server) = spawn_test_mtls_server(2).await;
        let ca_file = tempfile::NamedTempFile::new().expect("create server CA file");
        std::fs::write(ca_file.path(), &server_ca_pem).expect("write server CA file");
        let cert_file = tempfile::NamedTempFile::new().expect("create client certificate file");
        std::fs::write(cert_file.path(), &client_identity.cert_pem).expect("write client certificate file");
        let key_file = tempfile::NamedTempFile::new().expect("create client key file");
        std::fs::write(key_file.path(), &client_identity.key_pem).expect("write client key file");

        let ca_only_tls = load_tls_ca_bundle(ca_file.path());
        let ca_only_client =
            build_otlp_http_client(Some(&ca_only_tls), Some(Duration::from_secs(1)), OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
                .expect("build CA-only client")
                .expect("CA-only config should build a client");
        let endpoint_for_ca_only = endpoint.clone();
        assert!(
            tokio::task::spawn_blocking(move || ca_only_client.get(endpoint_for_ca_only).send().is_err())
                .await
                .expect("CA-only blocking client request task"),
            "a server requiring client certificates must reject a client without an identity"
        );

        let mtls_config = OtelConfig {
            tls_ca_file: Some(ca_file.path().display().to_string()),
            tls_client_cert_file: Some(cert_file.path().display().to_string()),
            tls_client_key_file: Some(key_file.path().display().to_string()),
            ..OtelConfig::default()
        };
        let mtls_tls = load_tls_config(&mtls_config);
        let mtls_client =
            build_otlp_http_client(Some(&mtls_tls), Some(Duration::from_secs(1)), OTEL_EXPORTER_OTLP_TRACES_TIMEOUT)
                .expect("build mTLS client")
                .expect("mTLS config should build a client");
        assert_eq!(
            tokio::task::spawn_blocking(move || mtls_client.get(&endpoint).send().map(|response| response.status()))
                .await
                .expect("mTLS blocking client request task")
                .expect("mTLS client should complete TLS handshake"),
            reqwest::StatusCode::OK
        );
        let (accepted, rejected) = tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("mTLS test server task should finish")
            .expect("mTLS test server task");
        assert_eq!((accepted, rejected), (1, 1));
    }

    #[derive(Clone)]
    struct TestWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for TestWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("lock test log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for TestWriter {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    /// Valid ratios should produce trace-id-ratio sampling.
    fn test_build_tracer_sampler_uses_trace_ratio_for_valid_values() {
        let sampler = build_tracer_sampler(0.0);
        let rendered = format!("{sampler:?}");
        assert!(rendered.contains("ParentBased"));
        assert!(rendered.contains("TraceIdRatioBased"));

        let sampler = build_tracer_sampler(1.0);
        let rendered = format!("{sampler:?}");
        assert!(rendered.contains("ParentBased"));
        assert!(rendered.contains("TraceIdRatioBased"));

        let sampler = build_tracer_sampler(0.5);
        let rendered = format!("{sampler:?}");
        assert!(rendered.contains("ParentBased"));
        assert!(rendered.contains("TraceIdRatioBased"));
    }

    #[test]
    /// Invalid ratios should degrade to the safest non-dropping sampler.
    fn test_build_tracer_sampler_rejects_invalid_ratio_with_always_on() {
        let sampler = build_tracer_sampler(-0.1);
        let rendered = format!("{sampler:?}");
        assert!(rendered.contains("ParentBased"));
        assert!(rendered.contains("AlwaysOn"));

        let sampler = build_tracer_sampler(1.2);
        let rendered = format!("{sampler:?}");
        assert!(rendered.contains("ParentBased"));
        assert!(rendered.contains("AlwaysOn"));
    }

    #[test]
    fn test_parse_otlp_headers_ignores_invalid_entries() {
        let headers = parse_otlp_headers("Authorization=Bearer%20abc,empty=,missing, =ignored,key=value,bad=%FF");
        assert_eq!(headers.len(), 3);
        assert_eq!(headers.get("Authorization"), Some(&"Bearer abc".to_string()));
        assert_eq!(headers.get("empty"), Some(&"".to_string()));
        assert_eq!(headers.get("key"), Some(&"value".to_string()));
    }

    #[test]
    fn test_resolve_signal_headers_signal_overrides_common() {
        let headers = resolve_signal_headers(Some("k1=v1,k2=common"), Some("k2=signal,k3=v3"));
        assert_eq!(headers.get("k1"), Some(&"v1".to_string()));
        assert_eq!(headers.get("k2"), Some(&"signal".to_string()));
        assert_eq!(headers.get("k3"), Some(&"v3".to_string()));
    }

    #[test]
    fn test_resolve_signal_timeout_prefers_signal_value() {
        assert_eq!(resolve_signal_timeout(Some(2_000), Some(5_000)), Some(Duration::from_millis(5_000)));
    }

    #[test]
    fn test_resolve_signal_timeout_falls_back_to_common() {
        assert_eq!(resolve_signal_timeout(Some(3_000), None), Some(Duration::from_millis(3_000)));
        assert_eq!(resolve_signal_timeout(None, None), None);
        assert_eq!(resolve_signal_timeout(Some(0), None), None);
        assert_eq!(resolve_signal_timeout(None, Some(0)), None);
    }

    #[test]
    fn test_normalize_otlp_root_endpoint_trims_trailing_slashes() {
        assert_eq!(normalize_otlp_root_endpoint("http://collector:4318/"), "http://collector:4318");
        assert_eq!(normalize_otlp_root_endpoint("http://collector:4318///"), "http://collector:4318");
        assert_eq!(normalize_otlp_root_endpoint("http://collector:4318"), "http://collector:4318");
    }

    #[test]
    fn test_resolve_signal_endpoint_avoids_double_slashes() {
        assert_eq!(
            resolve_signal_endpoint(None, normalize_otlp_root_endpoint("http://collector:4318/"), "/v1/traces"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            resolve_signal_endpoint(Some("http://custom:4318/v1/custom"), "http://collector:4318", "/v1/traces"),
            "http://custom:4318/v1/custom"
        );
        assert_eq!(resolve_signal_endpoint(None, "", "/v1/traces"), "");
    }

    #[test]
    fn test_resolve_otlp_use_stdout_honors_config_or_environment_default() {
        assert!(resolve_otlp_use_stdout(Some(true), true));
        assert!(!resolve_otlp_use_stdout(Some(false), false));
        assert!(resolve_otlp_use_stdout(None, false));
        assert!(!resolve_otlp_use_stdout(None, true));
    }

    #[test]
    fn test_resolve_meter_interval_rejects_zero() {
        let config = OtelConfig {
            meter_interval: Some(0),
            ..OtelConfig::default()
        };

        assert_eq!(resolve_meter_interval(&config), METER_INTERVAL);
    }

    #[test]
    fn test_duration_histogram_metric_match_is_scoped() {
        for name in [
            "rustfs_io_get_object_stage_duration_seconds",
            "rustfs_io_get_object_request_duration_seconds",
        ] {
            assert_eq!(duration_histogram_buckets(name), Some(GET_OBJECT_DURATION_HISTOGRAM_BUCKETS));
        }
        for name in LOCAL_BATCH_DURATION_HISTOGRAM_METRICS {
            assert_eq!(duration_histogram_buckets(name), Some(LOCAL_BATCH_DURATION_HISTOGRAM_BUCKETS));
        }
        for name in OBJECT_LOCK_DURATION_HISTOGRAM_METRICS {
            assert_eq!(duration_histogram_buckets(name), Some(OBJECT_LOCK_DURATION_HISTOGRAM_BUCKETS));
        }
        for name in INTERNODE_DURATION_HISTOGRAM_METRICS {
            assert_eq!(duration_histogram_buckets(name), Some(INTERNODE_DURATION_HISTOGRAM_BUCKETS));
        }
        for name in [
            "rustfs_io_put_object_request_duration_seconds",
            "rustfs_io_disk_permit_wait_duration_seconds",
            "rustfs_s3_http_entry_to_dispatch_duration_seconds",
            "rustfs_io_get_object_shard_read_duration_seconds",
            "rustfs_io_get_object_shard_bitrot_verify_duration_seconds",
            "rustfs_delete_tail_activity_duration_seconds",
            "rustfs_local_walk_duration_seconds",
            "rustfs_scanner_cache_save_duration_seconds",
        ] {
            assert_eq!(duration_histogram_buckets(name), Some(DEFAULT_RUSTFS_SECONDS_HISTOGRAM_BUCKETS));
        }
        for name in [
            "rustfs_io_get_object_response_size_bytes",
            "rustfs_io_get_object_local_batch_shards",
            "rustfs_object_lock_diag_slow_acquire_total",
            "rustfs_object_lock_diag_acquire_duration_seconds_bucket",
            "rustfs_http_server_response_body_chunk_size_bytes",
            "process_cpu_seconds",
        ] {
            assert!(duration_histogram_buckets(name).is_none());
        }
    }

    #[test]
    fn http_server_duration_histograms_export_seconds_buckets() {
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter,
            data::{AggregatedMetrics, MetricData},
        };

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(Duration::from_secs(60))
            .build();
        let (provider, recorder) = Recorder::builder("http-server-duration-test")
            .with_meter_provider(|builder| builder.with_reader(reader).with_view(duration_histogram_view))
            .build();
        let instruments = [
            "rustfs_http_server_request_duration_seconds",
            "rustfs_http_server_response_body_chunk_latency_seconds",
            "rustfs_http_server_response_body_stream_duration_seconds",
        ];
        let observations = [
            (0.00008, 0.0001),
            (0.0024, 0.003),
            (0.037, 0.05),
            (42.0, 120.0),
            (4000.0, 10000.0),
            (12000.0, f64::INFINITY),
        ];
        metrics::with_local_recorder(&recorder, || {
            for name in instruments {
                let histogram = metrics::histogram!(name);
                for (seconds, _) in observations {
                    histogram.record(seconds);
                }
            }
        });

        provider.force_flush().expect("export HTTP duration observations");
        let exported = exporter.get_finished_metrics().expect("read exported HTTP histograms");
        let expected_sum = observations.iter().map(|(seconds, _)| seconds).sum::<f64>();
        let expected_buckets = observations.map(|(_, bound)| (bound, 1));
        for name in instruments {
            let metric = exported
                .iter()
                .flat_map(|resource| resource.scope_metrics())
                .flat_map(|scope| scope.metrics())
                .find(|metric| metric.name() == name)
                .unwrap_or_else(|| panic!("{name} must be exported"));
            let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
                panic!("{name} must export as an f64 histogram");
            };
            let mut points = histogram.data_points();
            let point = points.next().unwrap_or_else(|| panic!("{name} must export a point"));
            assert!(points.next().is_none(), "{name} must export one point");
            assert_eq!(point.count(), 6, "{name} must retain every observation");
            assert!((point.sum() - expected_sum).abs() < 1e-9, "{name} must retain the sum in seconds");
            assert_eq!(point.bucket_counts().count(), 17, "{name} must have 16 finite buckets and overflow");
            let occupied: Vec<_> = point
                .bounds()
                .chain([f64::INFINITY])
                .zip(point.bucket_counts())
                .filter(|(_, count)| *count != 0)
                .collect();
            assert_eq!(occupied, expected_buckets, "{name}");
        }
        provider.shutdown().expect("stop HTTP histogram test provider");
    }

    #[test]
    fn object_lock_histograms_export_millisecond_and_long_hold_buckets() {
        use metrics::Recorder as _;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter,
            data::{AggregatedMetrics, MetricData},
        };

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(Duration::from_secs(60))
            .build();
        let (provider, recorder) = Recorder::builder("lock-histogram-test")
            .with_meter_provider(|builder| builder.with_reader(reader).with_view(duration_histogram_view))
            .build();
        let metadata = metrics::Metadata::new(module_path!(), metrics::Level::INFO, None);

        for (name, observations) in [
            (OBJECT_LOCK_DURATION_HISTOGRAM_METRICS[0], [0.002, 0.004, 0.012]),
            (OBJECT_LOCK_DURATION_HISTOGRAM_METRICS[1], [0.002, 12.9, 31.0]),
            (INTERNODE_DURATION_HISTOGRAM_METRICS[0], [0.04, 3.2, 31000.0]),
            (INTERNODE_DURATION_HISTOGRAM_METRICS[1], [0.02, 1.2, 1300.0]),
            (INTERNODE_DURATION_HISTOGRAM_METRICS[2], [0.01, 4.2, 1200.0]),
        ] {
            let histogram = recorder.register_histogram(&metrics::Key::from_name(name), &metadata);
            for seconds in observations {
                histogram.record(seconds);
            }
        }
        provider.force_flush().expect("export lock duration observations");
        let exported = exporter.get_finished_metrics().expect("read exported lock histograms");
        let mut checked = 0;
        for metric in exported
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
        {
            let expected = match metric.name() {
                "rustfs_object_lock_diag_acquire_duration_seconds" => [(0.002, 1), (0.004, 1), (0.015, 1)],
                "rustfs_object_lock_diag_hold_duration_seconds" => [(0.002, 1), (15.0, 1), (60.0, 1)],
                "rustfs_system_network_internode_operation_duration_ms" => [(0.05, 1), (4.0, 1), (60000.0, 1)],
                "rustfs_system_network_internode_operation_server_duration_ms" => [(0.025, 1), (1.5, 1), (2500.0, 1)],
                "rustfs_system_network_internode_bulk_body_wait_duration_ms" => [(0.01, 1), (5.0, 1), (2500.0, 1)],
                _ => continue,
            };
            let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
                panic!("lock duration must export as an f64 histogram");
            };
            let points: Vec<_> = histogram.data_points().collect();
            assert_eq!(points.len(), 1, "one time series for each lock duration instrument");
            let point = points[0];
            assert_eq!(point.count(), 3, "all observations reach the exporter");
            let counts: Vec<_> = point.bucket_counts().collect();
            assert_eq!(counts.last(), Some(&0), "observations do not fall into the overflow bucket");
            let occupied: Vec<_> = point.bounds().zip(counts).filter(|(_, count)| *count != 0).collect();
            assert_eq!(occupied, expected, "seconds remain distinct at millisecond and long-hold scales");
            checked += 1;
        }
        assert_eq!(checked, 5, "lock and internode duration histograms were exported");
        provider.shutdown().expect("stop lock histogram test provider");
    }

    #[test]
    fn test_byte_size_histogram_metric_match_is_scoped() {
        assert!(BYTE_SIZE_HISTOGRAM_BUCKETS.windows(2).all(|pair| pair[0] < pair[1]));
        for name in [
            "rustfs_s3_put_object_size_bytes",
            "rustfs_http_server_response_body_chunk_size_bytes",
            "rustfs_system_network_internode_operation_payload_bytes",
        ] {
            assert_eq!(byte_size_histogram_buckets(name), Some(BYTE_SIZE_HISTOGRAM_BUCKETS));
        }
        for name in [
            "rustfs_io_get_object_request_duration_seconds",
            "rustfs_io_get_object_local_batch_shards",
            "rustfs_s3_put_object_size_bytes_bucket",
            "process_resident_memory_bytes",
        ] {
            assert!(byte_size_histogram_buckets(name).is_none());
        }
    }

    #[test]
    fn byte_size_histograms_export_kib_to_gib_buckets() {
        use metrics::Recorder as _;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter,
            data::{AggregatedMetrics, MetricData},
        };

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(Duration::from_secs(60))
            .build();
        let (provider, recorder) = Recorder::builder("byte-size-histogram-test")
            .with_meter_provider(|builder| builder.with_reader(reader).with_view(duration_histogram_view))
            .build();
        let metadata = metrics::Metadata::new(module_path!(), metrics::Level::INFO, None);
        let names = [
            "rustfs_s3_put_object_size_bytes",
            "rustfs_s3_get_object_size_bytes",
            "rustfs_http_server_request_body_size_bytes",
        ];
        for name in names {
            let histogram = recorder.register_histogram(&metrics::Key::from_name(name), &metadata);
            for bytes in [512.0, 1_048_576.0, 5.0 * 1_048_576.0] {
                histogram.record(bytes);
            }
        }
        provider.force_flush().expect("export byte-size observations");
        let exported = exporter.get_finished_metrics().expect("read exported byte-size histograms");
        let mut checked = 0;
        for metric in exported
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
        {
            if !names.contains(&metric.name()) {
                continue;
            }
            let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
                panic!("byte size must export as an f64 histogram");
            };
            let points: Vec<_> = histogram.data_points().collect();
            assert_eq!(points.len(), 1, "one time series for each byte-size instrument");
            let point = points[0];
            assert_eq!(point.count(), 3, "all observations reach the exporter");
            let counts: Vec<_> = point.bucket_counts().collect();
            assert_eq!(
                counts.last(),
                Some(&0),
                "{}: observations do not fall into the overflow bucket",
                metric.name()
            );
            let occupied: Vec<_> = point.bounds().zip(counts).filter(|(_, count)| *count != 0).collect();
            assert_eq!(
                occupied,
                [(1024.0, 1), (1_048_576.0, 1), (16_777_216.0, 1)],
                "{}: KiB and MiB sizes remain distinct",
                metric.name()
            );
            checked += 1;
        }
        assert_eq!(checked, names.len(), "byte-size histograms were exported");
        provider.shutdown().expect("stop byte-size histogram test provider");
    }

    #[test]
    fn test_vector_row_count_histogram_metric_match_is_scoped() {
        assert!(VECTOR_ROW_COUNT_HISTOGRAM_BUCKETS.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            vector_row_count_histogram_buckets("rustfs_vector_query_rows"),
            Some(VECTOR_ROW_COUNT_HISTOGRAM_BUCKETS)
        );
        assert!(vector_row_count_histogram_buckets("rustfs_s3_put_object_size_bytes").is_none());
        assert!(vector_row_count_histogram_buckets("rustfs_table_catalog_commit_rows").is_none());
    }

    #[test]
    fn test_get_object_duration_histogram_buckets_are_sorted() {
        assert!(GET_OBJECT_DURATION_HISTOGRAM_BUCKETS.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(GET_OBJECT_DURATION_HISTOGRAM_BUCKETS.first(), Some(&0.0001));
        assert_eq!(GET_OBJECT_DURATION_HISTOGRAM_BUCKETS.last(), Some(&10.0));
    }

    #[test]
    fn local_batch_duration_buckets_resolve_sub_microsecond_operations() {
        assert!(
            LOCAL_BATCH_DURATION_HISTOGRAM_BUCKETS
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        );
        assert_eq!(LOCAL_BATCH_DURATION_HISTOGRAM_BUCKETS.first(), Some(&0.0000001));
        assert_eq!(LOCAL_BATCH_DURATION_HISTOGRAM_BUCKETS.last(), Some(&10.0));
    }

    #[cfg(all(
        feature = "pyroscope",
        any(target_os = "macos", all(target_os = "linux", target_env = "gnu", target_arch = "x86_64"))
    ))]
    #[test]
    fn test_init_profiler_invalid_endpoint_redacts_sensitive_components() {
        let endpoint = "https://profile-user:profile-token@10.24.0.5:invalid/private/profiles?access_token=query-secret";
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = TestWriter(Arc::clone(&buffer));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(writer)
            .finish();

        let config = OtelConfig {
            profiling_export_enabled: Some(true),
            profiling_endpoint: Some(endpoint.to_string()),
            ..OtelConfig::default()
        };

        tracing::subscriber::with_default(subscriber, || assert!(init_profiler(&config).is_none()));

        let rendered = String::from_utf8(buffer.lock().expect("lock test log buffer").clone()).expect("decode test log");
        assert!(rendered.contains(REDACTED_PROFILING_ENDPOINT));
        assert!(rendered.contains("error_kind=\"invalid_endpoint\""));
        for leaked in [
            "profile-user",
            "profile-token",
            "10.24.0.5",
            "private/profiles",
            "query-secret",
        ] {
            assert!(!rendered.contains(leaked), "profiling log leaked {leaked}: {rendered}");
        }
    }

    #[test]
    fn test_pyroscope_upload_failure_targets_stay_filtered_when_env_filter_enables_them() {
        let endpoint = "https://profile-user:profile-token@10.24.0.5/private/profiles?access_token=query-secret";
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = TestWriter(Arc::clone(&buffer));
        let env_filter = tracing_subscriber::EnvFilter::new("pyroscope=trace")
            .add_directive("trace".parse().expect("parse trace filter directive"))
            .add_directive("Pyroscope::Session=trace".parse().expect("parse Pyroscope filter directive"));
        let subscriber = tracing_subscriber::registry()
            .with(env_filter)
            .with(pyroscope_log_filter())
            .with(s3_dependency_log_filter())
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .without_time()
                    .with_writer(writer),
            );

        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(target: "pyroscope::session", "SessionManager - Failed to send session: {endpoint}");
            tracing::error!(target: "Pyroscope::Session", "SessionManager - Failed to send session: {endpoint}");
        });

        let rendered = String::from_utf8(buffer.lock().expect("lock test log buffer").clone()).expect("decode test log");
        assert!(rendered.is_empty(), "filtered Pyroscope upload failure reached a log sink: {rendered}");
    }

    #[test]
    fn test_pyroscope_log_facade_upload_failure_is_filtered() {
        let endpoint = "https://profile-user:profile-token@10.24.0.5/private/profiles?access_token=query-secret";
        if env::var_os(LOG_TRACER_CHILD_ENV).is_some() {
            tracing_subscriber::registry()
                .with(build_env_filter("info", None))
                .with(pyroscope_log_filter())
                .with(s3_dependency_log_filter())
                .with(tracing_subscriber::fmt::layer().with_ansi(false).without_time())
                .try_init()
                .expect("install isolated LogTracer subscriber");
            log::error!(target: "pyroscope::session", "SessionManager - Failed to send session: {endpoint}");
            log::error!(target: "Pyroscope::Session", "SessionManager - Failed to send session: {endpoint}");
            return;
        }

        let output = Command::new(env::current_exe().expect("resolve test executable"))
            .args([
                "--exact",
                "telemetry::otel::tests::test_pyroscope_log_facade_upload_failure_is_filtered",
                "--nocapture",
            ])
            .env(LOG_TRACER_CHILD_ENV, "1")
            .env("RUST_LOG", "trace,pyroscope=trace,Pyroscope::Session=trace")
            .output()
            .expect("run isolated LogTracer test process");
        assert!(output.status.success(), "isolated LogTracer test failed: {output:?}");

        let rendered = format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        for leaked in [
            "profile-user",
            "profile-token",
            "10.24.0.5",
            "private/profiles",
            "query-secret",
        ] {
            assert!(!rendered.contains(leaked), "LogTracer path leaked {leaked}: {rendered}");
        }
    }

    const FAKE_OTLP_CHILD_ENV: &str = "RUSTFS_OBS_FAKE_OTLP_CHILD";
    const FAKE_OTLP_ENDPOINT_ENV: &str = "RUSTFS_OBS_FAKE_OTLP_ENDPOINT";
    const FAKE_OTLP_TIMEOUT_MS_ENV: &str = "RUSTFS_OBS_FAKE_OTLP_TIMEOUT_MS";
    const FAKE_OTLP_SCENARIO_ENV: &str = "RUSTFS_OBS_FAKE_OTLP_SCENARIO";
    const SENTINEL_OTLP_BEARER: &str = "SENTINEL_OTLP_BEARER_TOKEN_98765";
    const SENTINEL_OTLP_URL_PASS: &str = "SENTINEL_OTLP_URL_PASS_54321";
    const SENTINEL_OTLP_URL_QUERY: &str = "SENTINEL_OTLP_QUERY_KEY_24680";

    #[derive(Clone, Debug)]
    struct RecordedOtlpRequest {
        path: String,
        headers: Vec<(String, String)>,
        body_len: usize,
    }

    #[derive(Clone, Copy, Debug)]
    enum FakeOtlpBehavior {
        Status(u16),
        DelayThenStatus(Duration, u16),
    }

    struct FakeOtlpCollector {
        addr: std::net::SocketAddr,
        behavior: Arc<Mutex<FakeOtlpBehavior>>,
        requests: Arc<Mutex<Vec<RecordedOtlpRequest>>>,
        shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<()>>,
    }

    impl FakeOtlpCollector {
        async fn start(initial: FakeOtlpBehavior) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake OTLP collector");
            let addr = listener.local_addr().expect("fake OTLP collector local addr");
            let behavior = Arc::new(Mutex::new(initial));
            let requests = Arc::new(Mutex::new(Vec::new()));
            let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();

            let behavior_bg = Arc::clone(&behavior);
            let requests_bg = Arc::clone(&requests);

            let task = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut shutdown_rx => break,
                        accept_res = listener.accept() => {
                            let Ok((mut stream, _)) = accept_res else { break };
                            let behavior_conn = Arc::clone(&behavior_bg);
                            let requests_conn = Arc::clone(&requests_bg);
                            tokio::spawn(async move {
                                let mut raw = Vec::new();
                                let mut buf = [0_u8; 4096];
                                let header_end = loop {
                                    let Ok(read) = stream.read(&mut buf).await else { return };
                                    if read == 0 {
                                        return;
                                    }
                                    raw.extend_from_slice(&buf[..read]);
                                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                                        break pos + 4;
                                    }
                                    if raw.len() > 64 * 1024 {
                                        return;
                                    }
                                };
                                let head = String::from_utf8_lossy(&raw[..header_end]);
                                let mut lines = head.split("\r\n");
                                let path = lines
                                    .next()
                                    .and_then(|line| line.split_whitespace().nth(1))
                                    .unwrap_or_default()
                                    .to_string();
                                let mut headers = Vec::new();
                                let mut content_length: usize = 0;
                                for line in lines {
                                    if let Some((k, v)) = line.split_once(':') {
                                        let key = k.trim().to_ascii_lowercase();
                                        let val = v.trim().to_string();
                                        if key == "content-length" {
                                            content_length = val.parse().unwrap_or(0);
                                        }
                                        headers.push((key, val));
                                    }
                                }
                                while raw.len().saturating_sub(header_end) < content_length {
                                    let Ok(read) = stream.read(&mut buf).await else { break };
                                    if read == 0 {
                                        break;
                                    }
                                    raw.extend_from_slice(&buf[..read]);
                                }
                                let body_len = raw.len().saturating_sub(header_end);
                                requests_conn.lock().expect("lock recorded OTLP requests").push(RecordedOtlpRequest {
                                    path,
                                    headers,
                                    body_len,
                                });

                                let mode = *behavior_conn.lock().expect("lock fake OTLP behavior");
                                let status = match mode {
                                    FakeOtlpBehavior::Status(code) => code,
                                    FakeOtlpBehavior::DelayThenStatus(delay, code) => {
                                        tokio::time::sleep(delay).await;
                                        code
                                    }
                                };
                                let reason = match status {
                                    200 => "OK",
                                    401 => "Unauthorized",
                                    500 => "Internal Server Error",
                                    _ => "Error",
                                };
                                let resp = format!(
                                    "HTTP/1.1 {status} {reason}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                                );
                                let _ = stream.write_all(resp.as_bytes()).await;
                                let _ = stream.shutdown().await;
                            });
                        }
                    }
                }
            });

            Self {
                addr,
                behavior,
                requests,
                shutdown_tx: Some(shutdown_tx),
                task: Some(task),
            }
        }

        fn set_behavior(&self, mode: FakeOtlpBehavior) {
            *self.behavior.lock().expect("lock fake OTLP behavior") = mode;
        }

        fn base_url(&self) -> String {
            format!("http://{}", self.addr)
        }

        fn credentialed_url(&self) -> String {
            format!(
                "http://otel-user:{SENTINEL_OTLP_URL_PASS}@{}?api_key={SENTINEL_OTLP_URL_QUERY}",
                self.addr
            )
        }

        fn recorded_requests(&self) -> Vec<RecordedOtlpRequest> {
            self.requests.lock().expect("lock recorded OTLP requests").clone()
        }

        async fn stop(mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = self.task.take() {
                handle.abort();
                let _ = handle.await;
            }
        }
    }

    async fn run_isolated_otlp_child(test_name: &str, scenario: &str, endpoint: &str, timeout_ms: u64) -> std::process::Output {
        let test_name = test_name.to_string();
        let scenario = scenario.to_string();
        let endpoint = endpoint.to_string();
        tokio::task::spawn_blocking(move || {
            Command::new(env::current_exe().expect("resolve test executable"))
                .args(["--exact", &test_name, "--nocapture"])
                // Exercise the configured logger level even when the parent filters out INFO.
                .env_remove("RUST_LOG")
                .env_remove("HTTP_PROXY")
                .env_remove("HTTPS_PROXY")
                .env_remove("http_proxy")
                .env_remove("https_proxy")
                .env_remove("ALL_PROXY")
                .env_remove("all_proxy")
                .env("NO_PROXY", "127.0.0.1,localhost")
                .env("no_proxy", "127.0.0.1,localhost")
                .env(FAKE_OTLP_CHILD_ENV, "1")
                .env(FAKE_OTLP_SCENARIO_ENV, &scenario)
                .env(FAKE_OTLP_ENDPOINT_ENV, &endpoint)
                .env(FAKE_OTLP_TIMEOUT_MS_ENV, timeout_ms.to_string())
                .output()
                .expect("spawn isolated OTLP fault test child")
        })
        .await
        .expect("join isolated OTLP fault test child")
    }

    fn assert_no_otlp_sentinels(label: &str, text: &str) {
        for sentinel in [SENTINEL_OTLP_BEARER, SENTINEL_OTLP_URL_PASS, SENTINEL_OTLP_URL_QUERY] {
            assert!(!text.contains(sentinel), "{label} leaked secret sentinel `{sentinel}`:\n{text}");
        }
    }

    #[test]
    fn test_sanitize_otlp_endpoint_for_log_strips_userinfo_and_query() {
        assert_eq!(sanitize_otlp_endpoint_for_log(""), "");
        assert_eq!(
            sanitize_otlp_endpoint_for_log("http://otel-user:secret-pass@127.0.0.1:4318/v1/traces?api_key=query-secret#frag"),
            "http://127.0.0.1:4318/v1/traces"
        );
        assert_eq!(
            sanitize_otlp_endpoint_for_log("http://127.0.0.1:4318/v1/metrics"),
            "http://127.0.0.1:4318/v1/metrics"
        );
        assert_eq!(sanitize_otlp_endpoint_for_log("not-a-valid-url://user:secret@bad"), "[redacted]");
        assert_eq!(sanitize_otlp_endpoint_for_log("://user:secret@bad:port"), "[redacted]");
    }

    #[tokio::test]
    async fn test_otlp_export_handles_401_500_connection_refused_and_recovers() {
        use opentelemetry::trace::Tracer as _;

        if env::var_os(FAKE_OTLP_CHILD_ENV).is_some() {
            let endpoint = env::var(FAKE_OTLP_ENDPOINT_ENV).expect("child endpoint env");
            let timeout_ms: u64 = env::var(FAKE_OTLP_TIMEOUT_MS_ENV)
                .expect("child timeout env")
                .parse()
                .expect("valid timeout_ms");
            let scenario = env::var(FAKE_OTLP_SCENARIO_ENV).expect("child scenario env");

            let config = OtelConfig {
                endpoint: endpoint.clone(),
                endpoint_headers: Some(format!("Authorization=Bearer%20{SENTINEL_OTLP_BEARER}")),
                endpoint_timeout_millis: Some(timeout_ms),
                traces_export_enabled: Some(true),
                metrics_export_enabled: Some(false),
                logs_export_enabled: Some(false),
                use_stdout: Some(false),
                ..OtelConfig::default()
            };
            let res = build_resource(&config);
            let trace_ep = resolve_signal_endpoint(None, normalize_otlp_root_endpoint(&config.endpoint), "/v1/traces");
            let provider = build_tracer_provider(&trace_ep, &config, None, res, Sampler::AlwaysOn, false)
                .expect("build tracer provider")
                .expect("tracer provider should be enabled");

            let emit_and_flush = |provider: &SdkTracerProvider, span_name: &'static str| {
                let tracer = provider.tracer("rustfs-obs-fault-test");
                tracer.in_span(span_name, |_cx| {});
                provider.force_flush()
            };

            let flush_result = tokio::task::spawn_blocking({
                let provider = provider.clone();
                move || emit_and_flush(&provider, "fault-span")
            })
            .await
            .expect("flush task");

            match scenario.as_str() {
                "status_401" | "status_500" | "conn_refused" => {
                    let err = flush_result.expect_err("faulty OTLP export must return an observable error");
                    assert_no_otlp_sentinels("force_flush error", &err.to_string());
                }
                "status_200" => {
                    flush_result.expect("healthy OTLP export must succeed");
                }
                other => panic!("unexpected scenario: {other}"),
            }

            let _ = tokio::task::spawn_blocking(move || provider.shutdown())
                .await
                .expect("shutdown task");
            return;
        }

        let test_name = "telemetry::otel::tests::test_otlp_export_handles_401_500_connection_refused_and_recovers";

        // 1. HTTP 401 Unauthorized
        let collector = FakeOtlpCollector::start(FakeOtlpBehavior::Status(401)).await;
        let out_401 = run_isolated_otlp_child(test_name, "status_401", &collector.base_url(), 1_000).await;
        let combined_401 = format!("{}{}", String::from_utf8_lossy(&out_401.stdout), String::from_utf8_lossy(&out_401.stderr));
        assert!(out_401.status.success(), "401 child failed:\n{combined_401}");
        assert_no_otlp_sentinels("401 child output", &combined_401);
        let reqs_401 = collector.recorded_requests();
        assert!(!reqs_401.is_empty(), "401 collector must receive at least one OTLP POST");
        assert!(
            reqs_401.iter().any(|r| {
                r.path == "/v1/traces"
                    && r.body_len > 0
                    && r.headers
                        .iter()
                        .any(|(k, v)| k == "authorization" && v == &format!("Bearer {SENTINEL_OTLP_BEARER}"))
            }),
            "401 OTLP export must carry non-empty body and configured Authorization header to /v1/traces: {reqs_401:?}"
        );

        // 2. HTTP 500 Internal Server Error
        collector.set_behavior(FakeOtlpBehavior::Status(500));
        let before_500 = collector.recorded_requests().len();
        let out_500 = run_isolated_otlp_child(test_name, "status_500", &collector.base_url(), 1_000).await;
        let combined_500 = format!("{}{}", String::from_utf8_lossy(&out_500.stdout), String::from_utf8_lossy(&out_500.stderr));
        assert!(out_500.status.success(), "500 child failed:\n{combined_500}");
        assert_no_otlp_sentinels("500 child output", &combined_500);
        assert!(
            collector.recorded_requests().len() > before_500,
            "500 collector must observe export attempt"
        );

        // 3. Recovery to HTTP 200 OK
        collector.set_behavior(FakeOtlpBehavior::Status(200));
        let before_200 = collector.recorded_requests().len();
        let out_200 = run_isolated_otlp_child(test_name, "status_200", &collector.base_url(), 1_000).await;
        let combined_200 = format!("{}{}", String::from_utf8_lossy(&out_200.stdout), String::from_utf8_lossy(&out_200.stderr));
        assert!(out_200.status.success(), "200 recovery child failed:\n{combined_200}");
        assert_no_otlp_sentinels("200 recovery child output", &combined_200);
        assert!(
            collector.recorded_requests().len() > before_200,
            "recovered collector must receive subsequent OTLP export"
        );
        collector.stop().await;

        // 4. Connection refused (unbound local port)
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ephemeral port");
        let closed_addr = closed_listener.local_addr().expect("ephemeral port addr");
        drop(closed_listener);
        let started = std::time::Instant::now();
        let out_refused = run_isolated_otlp_child(test_name, "conn_refused", &format!("http://{closed_addr}"), 1_000).await;
        let combined_refused = format!(
            "{}{}",
            String::from_utf8_lossy(&out_refused.stdout),
            String::from_utf8_lossy(&out_refused.stderr)
        );
        assert!(out_refused.status.success(), "connection-refused child failed:\n{combined_refused}");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "connection-refused export must terminate promptly"
        );
        assert_no_otlp_sentinels("connection-refused child output", &combined_refused);
    }

    #[tokio::test]
    async fn test_otlp_export_enforces_configured_timeout_on_stalled_collector() {
        use opentelemetry::trace::Tracer as _;

        if env::var_os(FAKE_OTLP_CHILD_ENV).is_some() {
            let endpoint = env::var(FAKE_OTLP_ENDPOINT_ENV).expect("child endpoint env");
            let timeout_ms: u64 = env::var(FAKE_OTLP_TIMEOUT_MS_ENV)
                .expect("child timeout env")
                .parse()
                .expect("valid timeout_ms");
            let config = OtelConfig {
                endpoint,
                endpoint_headers: Some(format!("Authorization=Bearer%20{SENTINEL_OTLP_BEARER}")),
                endpoint_timeout_millis: Some(timeout_ms),
                traces_export_enabled: Some(true),
                metrics_export_enabled: Some(false),
                logs_export_enabled: Some(false),
                use_stdout: Some(false),
                ..OtelConfig::default()
            };
            let res = build_resource(&config);
            let trace_ep = resolve_signal_endpoint(None, normalize_otlp_root_endpoint(&config.endpoint), "/v1/traces");
            let provider = build_tracer_provider(&trace_ep, &config, None, res, Sampler::AlwaysOn, false)
                .expect("build tracer provider")
                .expect("tracer provider should be enabled");

            let started = std::time::Instant::now();
            let flush_result = tokio::task::spawn_blocking({
                let provider = provider.clone();
                move || {
                    let tracer = provider.tracer("rustfs-obs-timeout-test");
                    tracer.in_span("stalled-span", |_cx| {});
                    provider.force_flush()
                }
            })
            .await
            .expect("flush task");
            let elapsed = started.elapsed();

            let err = flush_result.expect_err("stalled collector must fail with timeout");
            assert_no_otlp_sentinels("timeout error", &err.to_string());
            assert!(
                elapsed < Duration::from_secs(4),
                "export waited {elapsed:?} instead of respecting 1000ms timeout against 5s stalled collector"
            );

            let _ = tokio::task::spawn_blocking(move || provider.shutdown())
                .await
                .expect("shutdown task");
            return;
        }

        let collector = FakeOtlpCollector::start(FakeOtlpBehavior::DelayThenStatus(Duration::from_secs(5), 200)).await;
        let test_name = "telemetry::otel::tests::test_otlp_export_enforces_configured_timeout_on_stalled_collector";
        let out = run_isolated_otlp_child(test_name, "timeout", &collector.base_url(), 1_000).await;
        let combined = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success(), "timeout child failed:\n{combined}");
        assert_no_otlp_sentinels("timeout child output", &combined);
        assert!(
            !collector.recorded_requests().is_empty(),
            "stalled collector must have received the OTLP request before client timeout"
        );
        collector.stop().await;
    }

    #[tokio::test]
    async fn test_init_observability_http_redacts_secrets_across_export_faults_and_shutdown() {
        if env::var_os(FAKE_OTLP_CHILD_ENV).is_some() {
            let endpoint = env::var(FAKE_OTLP_ENDPOINT_ENV).expect("child endpoint env");
            let timeout_ms: u64 = env::var(FAKE_OTLP_TIMEOUT_MS_ENV)
                .expect("child timeout env")
                .parse()
                .expect("valid timeout_ms");
            let config = OtelConfig {
                endpoint,
                endpoint_headers: Some(format!("Authorization=Bearer%20{SENTINEL_OTLP_BEARER}")),
                endpoint_timeout_millis: Some(timeout_ms),
                traces_export_enabled: Some(true),
                metrics_export_enabled: Some(true),
                logs_export_enabled: Some(true),
                meter_interval: Some(1),
                use_stdout: Some(false),
                log_stdout_enabled: Some(true),
                ..OtelConfig::default()
            };
            let guard = init_observability_http(&config, "info", false).expect("init_observability_http should succeed");
            let span = tracing::info_span!("fault_isolated_span");
            {
                let _enter = span.enter();
                tracing::info!("observability fault probe");
                counter!("rustfs_obs_fault_probe_total").increment(1);
            }
            tokio::task::spawn_blocking(move || drop(guard))
                .await
                .expect("drop OtelGuard cleanly");
            return;
        }

        let collector = FakeOtlpCollector::start(FakeOtlpBehavior::Status(401)).await;
        let test_name = "telemetry::otel::tests::test_init_observability_http_redacts_secrets_across_export_faults_and_shutdown";
        let out = run_isolated_otlp_child(test_name, "full_init_401", &collector.credentialed_url(), 1_000).await;
        let combined = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success(), "isolated init_observability_http child failed:\n{combined}");
        assert!(
            combined.contains("Initialized observability"),
            "startup log should still be emitted after endpoint redaction:\n{combined}"
        );
        assert!(
            !collector.recorded_requests().is_empty(),
            "fake OTLP collector must receive export attempt(s) during full init + shutdown"
        );
        assert_no_otlp_sentinels("init_observability_http stdout/stderr", &combined);
        collector.stop().await;
    }
}
