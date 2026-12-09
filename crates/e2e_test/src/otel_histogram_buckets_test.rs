// Copyright 2026 RustFS Team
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

//! End-to-end OTLP Protobuf histogram bucket verification (BUG-NEW-3).
//!
//! Spawns a real `rustfs` server exporting OTLP HTTP binary (gzipped Protobuf)
//! metrics to an in-process receiver, drives live S3 PUT / GET / Range / LIST /
//! DELETE operations, decodes `ExportMetricsServiceRequest`, and asserts that
//! every emitted `rustfs_*_seconds` histogram carries explicit sub-second
//! bucket boundaries (`first_bound <= 0.001`) instead of OpenTelemetry SDK's
//! default `[0.0, 5.0, 10.0, 25.0, ...]` millisecond-oriented buckets.

#[cfg(test)]
mod tests {
    use crate::common::{RustFSTestEnvironment, init_logging, rustfs_binary_path};
    use aws_sdk_s3::primitives::ByteStream;
    use flate2::read::GzDecoder;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::metric::Data as ProtoMetricData;
    use prost::Message as _;
    use std::collections::BTreeMap;
    use std::error::Error;
    use std::io::Read as _;
    use std::process::Command;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{Notify, oneshot};

    type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

    struct OtlpMetricsCapture {
        endpoint: String,
        payloads: Arc<Mutex<Vec<Vec<u8>>>>,
        notify: Arc<Notify>,
        shutdown_tx: Option<oneshot::Sender<()>>,
        handle: Option<tokio::task::JoinHandle<()>>,
    }

    impl OtlpMetricsCapture {
        async fn start() -> Result<Self, Box<dyn Error + Send + Sync>> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let payloads = Arc::new(Mutex::new(Vec::new()));
            let notify = Arc::new(Notify::new());
            let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

            let payloads_bg = Arc::clone(&payloads);
            let notify_bg = Arc::clone(&notify);
            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut shutdown_rx => break,
                        accepted = listener.accept() => {
                            let Ok((mut stream, _)) = accepted else { break };
                            let payloads_conn = Arc::clone(&payloads_bg);
                            let notify_conn = Arc::clone(&notify_bg);
                            tokio::spawn(async move {
                                let mut raw = Vec::new();
                                let mut buf = [0u8; 16384];
                                let header_end = loop {
                                    let Ok(n) = stream.read(&mut buf).await else { return };
                                    if n == 0 {
                                        return;
                                    }
                                    raw.extend_from_slice(&buf[..n]);
                                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                                        break pos + 4;
                                    }
                                    if raw.len() > 256 * 1024 {
                                        return;
                                    }
                                };
                                let head = String::from_utf8_lossy(&raw[..header_end]);
                                let mut lines = head.split("\r\n");
                                let req_line = lines.next().unwrap_or_default();
                                let path = req_line.split_whitespace().nth(1).unwrap_or_default().to_string();
                                let mut content_length = 0usize;
                                let mut is_gzip = false;
                                for line in lines {
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.trim().eq_ignore_ascii_case("content-length") {
                                            content_length = v.trim().parse().unwrap_or(0);
                                        } else if k.trim().eq_ignore_ascii_case("content-encoding")
                                            && v.to_ascii_lowercase().contains("gzip")
                                        {
                                            is_gzip = true;
                                        }
                                    }
                                }
                                while raw.len().saturating_sub(header_end) < content_length {
                                    let Ok(n) = stream.read(&mut buf).await else { break };
                                    if n == 0 {
                                        break;
                                    }
                                    raw.extend_from_slice(&buf[..n]);
                                }
                                let body_end = (header_end + content_length).min(raw.len());
                                let wire_body = &raw[header_end..body_end];
                                if path.contains("/v1/metrics") {
                                    let decoded = if is_gzip {
                                        let mut out = Vec::new();
                                        let _ = GzDecoder::new(wire_body).read_to_end(&mut out);
                                        out
                                    } else {
                                        wire_body.to_vec()
                                    };
                                    if !decoded.is_empty() {
                                        payloads_conn.lock().expect("payload lock").push(decoded);
                                        notify_conn.notify_waiters();
                                    }
                                }
                                let _ = stream
                                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                    .await;
                            });
                        }
                    }
                }
            });

            Ok(Self {
                endpoint: format!("http://{addr}"),
                payloads,
                notify,
                shutdown_tx: Some(shutdown_tx),
                handle: Some(handle),
            })
        }

        fn decode_seconds_histogram_bounds(&self) -> BTreeMap<String, Vec<f64>> {
            let snapshots = self.payloads.lock().expect("payload lock").clone();
            let mut out = BTreeMap::new();
            for buf in snapshots {
                let Ok(req) = ExportMetricsServiceRequest::decode(buf.as_slice()) else {
                    continue;
                };
                for rm in req.resource_metrics {
                    for sm in rm.scope_metrics {
                        for metric in sm.metrics {
                            if !(metric.name.starts_with("rustfs_") && metric.name.ends_with("_seconds")) {
                                continue;
                            }
                            if let Some(ProtoMetricData::Histogram(hist)) = metric.data {
                                for dp in hist.data_points {
                                    if !dp.explicit_bounds.is_empty() {
                                        out.insert(metric.name.clone(), dp.explicit_bounds);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            out
        }

        async fn stop(mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(());
            }
            if let Some(h) = self.handle.take() {
                let _ = h.await;
            }
        }
    }

    #[tokio::test]
    async fn all_exported_rustfs_seconds_histograms_have_subsecond_explicit_bounds() -> TestResult {
        init_logging();
        let collector = OtlpMetricsCapture::start().await?;
        let mut env = RustFSTestEnvironment::new().await?;
        env.cleanup_existing_processes().await?;

        let binary_path = rustfs_binary_path();
        let mut cmd = Command::new(&binary_path);
        cmd.env("RUSTFS_CONSOLE_ENABLE", "false")
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("HTTP_PROXY", "")
            .env("HTTPS_PROXY", "")
            .env("RUSTFS_OBS_ENDPOINT", &collector.endpoint)
            .env("RUSTFS_OBS_METRIC_ENDPOINT", format!("{}/v1/metrics", collector.endpoint))
            .env("RUSTFS_OBS_METER_INTERVAL", "1")
            .env("RUSTFS_OBS_PUT_STAGE_METRICS_ENABLED", "true")
            .args([
                "--address",
                &env.address,
                "--access-key",
                &env.access_key,
                "--secret-key",
                &env.secret_key,
                &env.temp_dir,
            ]);
        crate::common::capture_command_logs(&mut cmd, env.capture_log_path.as_deref())?;
        env.process = Some(cmd.spawn()?);
        env.wait_for_server_ready().await?;

        let s3 = env.create_s3_client();
        let bucket = "ephyra-otel-hist-bucket";
        s3.create_bucket().bucket(bucket).send().await?;

        let payload = vec![b'R'; 65_536];
        for idx in 0..6 {
            let key = format!("obj-{idx}.bin");
            s3.put_object()
                .bucket(bucket)
                .key(&key)
                .body(ByteStream::from(payload.clone()))
                .send()
                .await?;
            let _ = s3.get_object().bucket(bucket).key(&key).send().await?.body.collect().await?;
            let _ = s3
                .get_object()
                .bucket(bucket)
                .key(&key)
                .range("bytes=1024-8191")
                .send()
                .await?
                .body
                .collect()
                .await?;
        }
        s3.list_objects_v2().bucket(bucket).send().await?;
        s3.delete_object().bucket(bucket).key("obj-0.bin").send().await?;

        // Wait for at least two periodic OTLP metric exports so request/IO/lock histograms flush.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        while tokio::time::Instant::now() < deadline {
            let bounds = collector.decode_seconds_histogram_bounds();
            if bounds.contains_key("rustfs_http_server_request_duration_seconds")
                && bounds.contains_key("rustfs_io_put_object_request_duration_seconds")
            {
                break;
            }
            let _ = tokio::time::timeout(Duration::from_millis(600), collector.notify.notified()).await;
        }

        let bounds_map = collector.decode_seconds_histogram_bounds();
        assert!(!bounds_map.is_empty(), "OTLP collector must receive rustfs_*_seconds histogram metrics");
        assert!(
            bounds_map.contains_key("rustfs_http_server_request_duration_seconds"),
            "missing rustfs_http_server_request_duration_seconds in {:?}",
            bounds_map.keys().collect::<Vec<_>>()
        );
        assert!(
            bounds_map.contains_key("rustfs_io_put_object_request_duration_seconds"),
            "missing rustfs_io_put_object_request_duration_seconds in {:?}",
            bounds_map.keys().collect::<Vec<_>>()
        );

        // Core BUG-NEW-3 invariant: NO `rustfs_*_seconds` histogram may fall back to
        // OpenTelemetry SDK's `[0.0, 5.0, 10.0, ...]` default buckets; every one must
        // resolve sub-millisecond latencies (`<= 0.001` s) and have strictly sorted bounds.
        for (metric_name, bounds) in &bounds_map {
            assert!(
                bounds.windows(2).all(|w| w[0] < w[1]),
                "{metric_name} has unsorted explicit_bounds: {bounds:?}"
            );
            let min_positive = bounds.iter().copied().find(|b| *b > 0.0).unwrap_or(f64::INFINITY);
            assert!(
                min_positive <= 0.001,
                "BUG-NEW-3 regression: {metric_name} has coarse first positive bucket {min_positive} (bounds={bounds:?})"
            );
        }

        drop(env);
        collector.stop().await;
        Ok(())
    }
}
