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

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use crate::init::{init_auto_tuner, init_update_check, print_server_info};
use crate::startup_runtime_sources;
use crate::storage_api::startup::storage::{ECStore, init_compression_total_memory_from_backend};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

pub(crate) async fn init_observability_runtime(store: Arc<ECStore>, ctx: CancellationToken) {
    print_server_info();
    init_update_check();
    crate::allocator_reclaim::init_allocator_reclaim(ctx.clone());

    let metrics_enabled = startup_runtime_sources::observability_metric_enabled();
    configure_metric_gates(metrics_enabled);

    if rustfs_io_metrics::get_stage_local_summary_enabled() {
        init_get_stage_local_summary_runtime(ctx.clone());
    }

    if metrics_enabled {
        // Load persisted compression stats into memory early, before any PUTs can occur.
        init_compression_total_memory_from_backend(store).await;
        startup_runtime_sources::init_metrics_runtime(ctx.clone());
        crate::memory_observability::init_memory_observability(ctx.clone());
        init_auto_tuner(ctx).await;
    }
}

fn configure_metric_gates(metrics_enabled: bool) {
    let local_summary_enabled =
        rustfs_utils::get_env_bool(rustfs_config::observability::ENV_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED, false);
    let sample_rate =
        rustfs_utils::get_env_u64(rustfs_config::observability::ENV_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE, 64).max(1);
    startup_runtime_sources::set_get_stage_local_summary_enabled(local_summary_enabled);
    startup_runtime_sources::set_get_stage_local_summary_sample_rate(sample_rate);
    let put_stage_metrics_enabled = (metrics_enabled || local_summary_enabled)
        && rustfs_utils::get_env_bool(
            rustfs_config::observability::ENV_OBS_PUT_STAGE_METRICS_ENABLED,
            rustfs_config::DEFAULT_OBS_PUT_STAGE_METRICS_ENABLED,
        );
    startup_runtime_sources::set_put_stage_metrics_enabled(put_stage_metrics_enabled);
    startup_runtime_sources::set_get_stage_metrics_enabled(metrics_enabled || local_summary_enabled);
    startup_runtime_sources::set_metrics_enabled(metrics_enabled);
}

fn format_stage_local_summary(rows: &[rustfs_io_metrics::GetStageLocalSummaryWithMax]) -> (String, String) {
    let mut summary = String::new();
    let mut max_ns = String::new();
    for (index, row) in rows.iter().enumerate() {
        if index != 0 {
            summary.push(';');
            max_ns.push(';');
        }
        let stage = &row.summary;
        let _ = write!(
            summary,
            "{}|{}|{}|{}|{}|{}",
            stage.path, stage.stage, stage.object_class, stage.size_bucket, stage.sampled_count, stage.duration_nanoseconds,
        );
        let _ = write!(max_ns, "{}", row.max_duration_nanoseconds);
    }
    (summary, max_ns)
}

fn init_get_stage_local_summary_runtime(ctx: CancellationToken) {
    let interval_secs =
        rustfs_utils::get_env_u64(rustfs_config::observability::ENV_OBS_GET_STAGE_LOCAL_SUMMARY_INTERVAL_SECS, 15).max(1);
    let summary_file = rustfs_utils::get_env_opt_str(rustfs_config::observability::ENV_OBS_GET_STAGE_LOCAL_SUMMARY_FILE)
        .unwrap_or_else(|| rustfs_config::observability::DEFAULT_OBS_GET_STAGE_LOCAL_SUMMARY_FILE.to_owned());
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
        interval.tick().await;
        loop {
            tokio::select! {
                _ = ctx.cancelled() => break,
                _ = interval.tick() => {
                    let replies=hyper::ext::lock_lab::drain_replies();
                    if !replies.is_empty() && let Ok(mut out)=tokio::fs::OpenOptions::new().create(true).append(true).open(format!("{summary_file}.replies")).await {
                        let _=out.write_all(replies.as_bytes()).await;
                    }
                    let path_rows=rustfs_io_metrics::put_path::drain();
                    if !path_rows.is_empty() && let Ok(mut out)=tokio::fs::OpenOptions::new().create(true).append(true).open(format!("{summary_file}.put")).await {
                        let _=out.write_all(path_rows.as_bytes()).await;
                    }
                    let rows = rustfs_io_metrics::take_get_stage_local_summary_with_max();
                    let rename = rustfs_io_metrics::snapshot_ecstore_rename_diagnostics();
                    if rows.is_empty() && rename.is_empty() {
                        continue;
                    }
                    // Each maximum uses the same row index as the existing stages field.
                    let (summary, max_ns) = format_stage_local_summary(&rows);
                    let timestamp_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis();
                    let line = format!(
                        "timestamp_ms={timestamp_ms}\tsample_rate={}\tstage_count={}\tstages={summary}\trename_diag_version=4\trename_rpc={}\trename_remote_width={}\trename_batchable_width={}\trename_coverage={}\trename_batch_execution={}\trename_admission={}\trename_quarantine={}\trename_batch_timing_count={}\trename_batch_timing_total_ns={}\trename_batch_timing_max_ns={}\tstage_max_ns={max_ns}\n",
                        rustfs_io_metrics::get_stage_local_summary_sample_rate(),
                        rows.len(),
                        rustfs_io_metrics::ECSTORE_RENAME_RPC_KINDS.iter().zip(rename.rpc_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_PEER_WIDTHS.iter().zip(rename.remote_width_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_PEER_WIDTHS.iter().zip(rename.batchable_width_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_COVERAGE.iter().zip(rename.coverage_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_BATCH_EXECUTION.iter().zip(rename.batch_execution_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_ADMISSION.iter().zip(rename.admission_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_QUARANTINE.iter().zip(rename.quarantine_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_BATCH_TIMING.iter().zip(rename.batch_timing_counts).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_BATCH_TIMING.iter().zip(rename.batch_timing_total_ns).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                        rustfs_io_metrics::ECSTORE_RENAME_BATCH_TIMING.iter().zip(rename.batch_timing_max_ns).map(|(label, count)| format!("{label}:{count}")).collect::<Vec<_>>().join(","),
                    );
                    let Ok(mut file) = tokio::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&summary_file)
                        .await
                    else {
                        break;
                    };
                    if file.write_all(line.as_bytes()).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    const PUT_STAGE_ENV: &str = rustfs_config::observability::ENV_OBS_PUT_STAGE_METRICS_ENABLED;
    const LOCAL_SUMMARY_ENV: &str = rustfs_config::observability::ENV_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED;
    const LOCAL_SUMMARY_RATE_ENV: &str = rustfs_config::observability::ENV_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE;

    #[test]
    #[serial_test::serial]
    fn get_stage_local_summary_can_run_without_metrics_export() {
        let previous_metrics = rustfs_io_metrics::metrics_enabled();
        let previous_get_stages = rustfs_io_metrics::get_stage_metrics_enabled();
        let previous_local_summary = rustfs_io_metrics::get_stage_local_summary_enabled();
        let previous_sample_rate = rustfs_io_metrics::get_stage_local_summary_sample_rate();

        temp_env::with_var(LOCAL_SUMMARY_ENV, Some("true"), || {
            temp_env::with_var(LOCAL_SUMMARY_RATE_ENV, Some("1"), || {
                configure_metric_gates(false);
                assert!(!rustfs_io_metrics::metrics_enabled());
                assert!(rustfs_io_metrics::get_stage_metrics_enabled());
                assert!(rustfs_io_metrics::get_stage_local_summary_enabled());
                rustfs_io_metrics::take_get_stage_local_summary();

                rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "metadata", 0.001);
                rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "metadata", 0.003);
                rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "metadata", 0.002);
                rustfs_io_metrics::record_get_object_stage_duration_by_size(
                    "legacy_duplex",
                    "inline_direct.decode",
                    "plain_single_part",
                    "le_4kib",
                    0.002,
                );

                let rows = rustfs_io_metrics::take_get_stage_local_summary_with_max();
                let metadata = rows
                    .iter()
                    .find(|row| row.summary.path == "legacy_duplex" && row.summary.stage == "metadata")
                    .expect("local summary should retain sampled metadata observations");
                assert_eq!(metadata.summary.sampled_count, 3);
                assert_eq!(metadata.summary.duration_nanoseconds, 6_000_000);
                assert_eq!(metadata.max_duration_nanoseconds, 3_000_000);
                assert_eq!(
                    format_stage_local_summary(&rows),
                    (
                        "legacy_duplex|inline_direct.decode|plain_single_part|le_4kib|1|2000000;legacy_duplex|metadata|||3|6000000"
                            .into(),
                        "2000000;3000000".into(),
                    )
                );

                rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "metadata", 0.001);
                let rows = rustfs_io_metrics::take_get_stage_local_summary_with_max();
                assert_eq!(
                    format_stage_local_summary(&rows),
                    ("legacy_duplex|metadata|||1|1000000".into(), "1000000".into())
                );
            });
        });

        startup_runtime_sources::set_metrics_enabled(previous_metrics);
        startup_runtime_sources::set_get_stage_metrics_enabled(previous_get_stages);
        startup_runtime_sources::set_get_stage_local_summary_enabled(previous_local_summary);
        startup_runtime_sources::set_get_stage_local_summary_sample_rate(previous_sample_rate);
    }

    #[test]
    #[serial_test::serial]
    fn explicit_local_summary_can_run_with_metrics_export() {
        let previous_metrics = rustfs_io_metrics::metrics_enabled();
        let previous_get_stages = rustfs_io_metrics::get_stage_metrics_enabled();
        let previous_local_summary = rustfs_io_metrics::get_stage_local_summary_enabled();

        temp_env::with_var(LOCAL_SUMMARY_ENV, Some("true"), || {
            configure_metric_gates(true);
            assert!(rustfs_io_metrics::metrics_enabled());
            assert!(rustfs_io_metrics::get_stage_metrics_enabled());
            assert!(rustfs_io_metrics::get_stage_local_summary_enabled());
        });

        startup_runtime_sources::set_metrics_enabled(previous_metrics);
        startup_runtime_sources::set_get_stage_metrics_enabled(previous_get_stages);
        startup_runtime_sources::set_get_stage_local_summary_enabled(previous_local_summary);
    }

    #[test]
    #[serial_test::serial]
    fn put_stage_local_summary_requires_explicit_opt_in() {
        let previous_metrics = rustfs_io_metrics::metrics_enabled();
        let previous_get_stages = rustfs_io_metrics::get_stage_metrics_enabled();
        let previous_put_stages = rustfs_io_metrics::put_stage_metrics_enabled();
        let previous_local_summary = rustfs_io_metrics::get_stage_local_summary_enabled();
        let previous_sample_rate = rustfs_io_metrics::get_stage_local_summary_sample_rate();

        temp_env::with_var(LOCAL_SUMMARY_ENV, Some("true"), || {
            temp_env::with_var(LOCAL_SUMMARY_RATE_ENV, Some("1"), || {
                temp_env::with_var(PUT_STAGE_ENV, None::<&str>, || {
                    configure_metric_gates(false);
                    assert!(!rustfs_io_metrics::put_stage_metrics_enabled());
                });

                temp_env::with_var(PUT_STAGE_ENV, Some("true"), || {
                    configure_metric_gates(false);
                    assert!(!rustfs_io_metrics::metrics_enabled());
                    assert!(rustfs_io_metrics::put_stage_metrics_enabled());
                    rustfs_io_metrics::take_get_stage_local_summary();

                    rustfs_io_metrics::record_put_object_stage_duration("multipart_store_write", 2.0);
                    rustfs_io_metrics::record_put_object_stage_duration("multipart_store_write", 4.0);
                    rustfs_io_metrics::record_stage_duration("erasure_encode_write", 1.0);

                    let rows = rustfs_io_metrics::take_get_stage_local_summary();
                    let store_write = rows
                        .iter()
                        .find(|row| row.path == "put" && row.stage == "multipart_store_write")
                        .expect("local summary should retain PUT stage observations");
                    assert_eq!(store_write.sampled_count, 2);
                    assert_eq!(store_write.duration_nanoseconds, 6_000_000);
                    assert!(
                        rows.iter()
                            .any(|row| row.path == "internal" && row.stage == "erasure_encode_write")
                    );
                });
            });
        });

        startup_runtime_sources::set_metrics_enabled(previous_metrics);
        startup_runtime_sources::set_get_stage_metrics_enabled(previous_get_stages);
        startup_runtime_sources::set_put_stage_metrics_enabled(previous_put_stages);
        startup_runtime_sources::set_get_stage_local_summary_enabled(previous_local_summary);
        startup_runtime_sources::set_get_stage_local_summary_sample_rate(previous_sample_rate);
    }

    #[test]
    #[serial_test::serial]
    fn put_stage_metrics_require_explicit_opt_in() {
        let previous_metrics = rustfs_io_metrics::metrics_enabled();
        let previous_get_stages = rustfs_io_metrics::get_stage_metrics_enabled();
        let previous_put_stages = rustfs_io_metrics::put_stage_metrics_enabled();

        temp_env::with_var(PUT_STAGE_ENV, None::<&str>, || {
            configure_metric_gates(true);
            assert!(rustfs_io_metrics::metrics_enabled());
            assert!(rustfs_io_metrics::get_stage_metrics_enabled());
            assert!(!rustfs_io_metrics::put_stage_metrics_enabled());
        });

        temp_env::with_var(PUT_STAGE_ENV, Some("true"), || {
            configure_metric_gates(true);
            assert!(rustfs_io_metrics::metrics_enabled());
            assert!(rustfs_io_metrics::get_stage_metrics_enabled());
            assert!(rustfs_io_metrics::put_stage_metrics_enabled());

            configure_metric_gates(false);
            assert!(!rustfs_io_metrics::metrics_enabled());
            assert!(!rustfs_io_metrics::get_stage_metrics_enabled());
            assert!(!rustfs_io_metrics::put_stage_metrics_enabled());
        });

        startup_runtime_sources::set_metrics_enabled(previous_metrics);
        startup_runtime_sources::set_get_stage_metrics_enabled(previous_get_stages);
        startup_runtime_sources::set_put_stage_metrics_enabled(previous_put_stages);
    }
}
