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

//! Proxy-target selection for reads of objects not yet replicated locally
//! (MinIO `getProxyTargets`, bucket-replication.go).
//!
//! During the active-active replication lag window a GET/HEAD/Tagging request
//! for an object the local site does not have yet may be served by proxying to
//! a replication target. This module only *selects* the candidate targets; the
//! request-path callers perform the remote calls and response translation.

use std::sync::Arc;
use std::time::Duration;

use tracing::debug;

use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt as _};
use super::replication_object_config::get_replication_config;
use super::replication_storage_boundary::ObjectOptions;
use super::replication_target_boundary::{ReplicationTargetStore, TargetClient};

/// How often a proxied request looks at the health its target has by now.
const OFFLINE_CHECK_INTERVAL: Duration = Duration::from_millis(500);

/// Returns the replication-target clients eligible to serve a proxied read of
/// `bucket/object`, in rule order. Mirrors MinIO's `getProxyTargets`:
///
/// - the `source-proxy-request` header family was present at all
///   (`opts.proxy_request` / `opts.proxy_header_set`, MinIO `ProxyRequest` /
///   `ProxyHeaderSet`) -> empty. "true" is the anti-loop marker of an
///   already-proxied client read; "false" is what a peer's replication
///   worker sends on convergence HEADs so the receiver answers locally —
///   proxying that miss back would echo the source object and fake
///   convergence, permanently skipping replication;
/// - the bucket's versioning is suspended for the object -> empty;
/// - no replication configuration / no matching rule -> empty;
/// - otherwise every distinct target ARN whose rules match the object,
///   resolved through the bucket target system, skipping targets that opted
///   out of proxying (`disable_proxy`) and targets known to be offline: a
///   miss, which any absent key is, would wait out their request timeout.
pub async fn get_proxy_targets(bucket: &str, object: &str, opts: &ObjectOptions) -> Vec<Arc<TargetClient>> {
    if opts.proxy_request || opts.proxy_header_set {
        return Vec::new();
    }
    if opts.version_suspended {
        return Vec::new();
    }

    let cfg = match get_replication_config(bucket).await {
        Ok(Some(cfg)) => cfg,
        Ok(None) => return Vec::new(),
        Err(err) => {
            debug!(bucket, object, error = %err, "read proxy: failed to load replication config; not proxying");
            return Vec::new();
        }
    };

    let arns = cfg.filter_target_arns(&ObjectOpts {
        name: object.to_string(),
        ..Default::default()
    });

    online_proxy_targets(bucket, object, arns).await
}

async fn online_proxy_targets(bucket: &str, object: &str, arns: Vec<String>) -> Vec<Arc<TargetClient>> {
    let mut targets = Vec::with_capacity(arns.len());
    for arn in arns {
        let Some(client) = ReplicationTargetStore::remote_target_client(bucket, &arn).await else {
            debug!(bucket, object, arn, "read proxy: no client for replication target ARN");
            continue;
        };
        if client.disable_proxy {
            continue;
        }
        if ReplicationTargetStore::target_is_known_offline(&client).await {
            debug!(bucket, object, arn, "read proxy: replication target is offline");
            continue;
        }
        targets.push(client);
    }

    targets
}

/// Waits for the answer of a request proxied to `target`, or for the heartbeat
/// to find the target offline, which returns `None`.
///
/// A target that stops answering is still online for [`get_proxy_targets`]
/// until the next heartbeat. Without this the requests sent to it in between
/// hold their clients for the whole request timeout, although the heartbeat
/// has long settled that no answer will come. A target that is merely slow
/// passes its health checks and is waited for.
///
/// Only for reads: a target can go offline after it applied a change and
/// before it answered.
pub async fn proxied_request<T>(target: &Arc<TargetClient>, request: impl Future<Output = T>) -> Option<T> {
    let mut request = std::pin::pin!(request);
    loop {
        tokio::select! {
            answer = &mut request => return Some(answer),
            () = tokio::time::sleep(OFFLINE_CHECK_INTERVAL) => {
                if ReplicationTargetStore::target_is_known_offline(target).await {
                    return None;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> ObjectOptions {
        ObjectOptions::default()
    }

    async fn published_target(bucket: &str) -> Arc<TargetClient> {
        let arn = format!("arn:rustfs:replication:us-east-1:target:{}", uuid::Uuid::new_v4());
        publish_target(bucket, arn).await
    }

    async fn publish_target(bucket: &str, arn: String) -> Arc<TargetClient> {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .build();
        let target = Arc::new(TargetClient {
            source_bucket: bucket.to_string(),
            capabilities: Default::default(),
            upload_slots: None,
            endpoint: "http://127.0.0.1:1".to_string(),
            credentials: None,
            bucket: "target".to_string(),
            storage_class: String::new(),
            disable_proxy: false,
            arn,
            reset_id: String::new(),
            site_peer_deployment_id: String::new(),
            replica_repair_endpoint: None,
            secure: false,
            health_check_duration: Duration::from_secs(5),
            replicate_sync: false,
            client: Arc::new(aws_sdk_s3::Client::from_conf(config)),
            timeouts: Default::default(),
        });
        ReplicationTargetStore::register_test_target(&target).await;
        target
    }

    /// With one of two targets down, a miss is offered to the other one only.
    #[tokio::test]
    async fn offline_targets_are_not_asked() {
        let bucket = "read-proxy-offline-target";
        let (down, up) = (published_target(bucket).await, published_target(bucket).await);
        let arns = vec![down.arn.clone(), up.arn.clone()];
        assert_eq!(online_proxy_targets(bucket, "object", arns.clone()).await.len(), 2);

        ReplicationTargetStore::mark_target_offline_for_test(&down).await;

        let targets = online_proxy_targets(bucket, "object", arns).await;
        assert_eq!(targets.iter().map(|target| &target.arn).collect::<Vec<_>>(), [&up.arn]);
    }

    /// A read already waiting for a target that stopped answering ends when the heartbeat finds out; a slow answer from a
    /// healthy target is waited for.
    #[tokio::test(start_paused = true)]
    async fn a_read_waits_for_its_target_only_while_the_target_is_online() {
        let target = published_target("read-proxy-waiting").await;
        let slow = async {
            tokio::time::sleep(Duration::from_secs(40)).await;
            "answer"
        };
        assert_eq!(proxied_request(&target, slow).await, Some("answer"));

        let waiting = proxied_request(&target, std::future::pending::<()>());
        let heartbeat = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            ReplicationTargetStore::mark_target_offline_for_test(&target).await;
        };
        let started = tokio::time::Instant::now();
        assert_eq!(tokio::join!(waiting, heartbeat).0, None);
        assert!(started.elapsed() < Duration::from_secs(6));
    }

    /// Loading the configuration of the bucket again replaces its clients. The site behind them is as reachable as before.
    #[tokio::test(start_paused = true)]
    async fn a_read_is_not_given_up_because_its_client_was_replaced() {
        let old = published_target("read-proxy-replaced").await;
        let new = publish_target("read-proxy-replaced", old.arn.clone()).await;
        assert!(!Arc::ptr_eq(&old, &new));
        let slow = async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            "answer"
        };
        assert_eq!(proxied_request(&old, slow).await, Some("answer"));
    }

    /// Anti-loop: a request that was already proxied by a peer must never be
    /// proxied onward, regardless of replication configuration.
    #[tokio::test]
    async fn proxy_request_yields_no_targets() {
        let targets = get_proxy_targets(
            "bucket",
            "object",
            &ObjectOptions {
                proxy_request: true,
                ..opts()
            },
        )
        .await;
        assert!(targets.is_empty());
    }

    /// MinIO `ProxyHeaderSet` parity: the header family being present at all
    /// disables proxying, even with the value "false" — that is what a
    /// peer's replication worker sends on convergence HEADs.
    #[tokio::test]
    async fn proxy_header_set_yields_no_targets() {
        let targets = get_proxy_targets(
            "bucket",
            "object",
            &ObjectOptions {
                proxy_header_set: true,
                proxy_request: false,
                ..opts()
            },
        )
        .await;
        assert!(targets.is_empty());
    }

    /// Suspended versioning disables proxying (MinIO parity): the local null
    /// version is authoritative and a remote read could resurrect data.
    #[tokio::test]
    async fn version_suspended_yields_no_targets() {
        let targets = get_proxy_targets(
            "bucket",
            "object",
            &ObjectOptions {
                version_suspended: true,
                ..opts()
            },
        )
        .await;
        assert!(targets.is_empty());
    }

    /// A bucket without replication configuration has nothing to proxy to.
    /// (No metadata system is running in unit tests, so the config lookup
    /// resolves to "no configuration" — the same empty-result contract.)
    #[tokio::test]
    async fn missing_replication_config_yields_no_targets() {
        let targets = get_proxy_targets("bucket-without-replication", "object", &opts()).await;
        assert!(targets.is_empty());
    }
}
