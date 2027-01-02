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
use super::replication_filemeta_boundary::ReplicationType;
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

/// The targets for a proxied change of `bucket/object`. Empty unless every target of the object can
/// be asked and is told about version deletes.
///
/// A target that has the object where another does not may simply not know yet that the version was
/// deleted, and it would replicate the change, and with it the version, back to all others. So the
/// caller also has to see the same version of the object on each of these targets before it changes
/// that version on one.
pub async fn get_proxy_write_targets(bucket: &str, object: &str, opts: &ObjectOptions) -> Vec<Arc<TargetClient>> {
    if opts.proxy_request || opts.proxy_header_set || opts.version_suspended {
        return Vec::new();
    }
    let Ok(Some(cfg)) = get_replication_config(bucket).await else {
        return Vec::new();
    };
    let object_opts = |op_type| ObjectOpts {
        name: object.to_string(),
        op_type,
        version_id: Some(uuid::Uuid::max()),
        ..Default::default()
    };
    let arns = cfg.filter_target_arns(&object_opts(ReplicationType::Object));
    let told_about_deletes: Vec<_> = cfg
        .filter_target_replication_decisions(&object_opts(ReplicationType::Delete))
        .into_iter()
        .filter_map(|(arn, replicates)| replicates.then_some(arn))
        .collect();
    if !arns.iter().all(|arn| told_about_deletes.contains(arn)) {
        return Vec::new();
    }
    let expected = arns.len();
    let targets = online_proxy_targets(bucket, object, arns).await;
    if targets.len() == expected { targets } else { Vec::new() }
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
    use super::super::runtime_boundary as runtime_sources;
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

    /// A target that is not told about version deletes, or that cannot be asked, may hold a version that is deleted
    /// elsewhere. No target may change its tags then.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_change_is_proxied_only_if_every_target_knows_about_deletes() {
        use super::super::replication_metadata_boundary::{
            bucket_metadata_sys_of, init_bucket_metadata_sys, set_bucket_metadata_in,
            test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_storage_boundary::{BucketOperations, MakeBucketOptions};

        let bucket = "write-proxy-targets";
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(store.clone()).await;
        let versioned = MakeBucketOptions {
            versioning_enabled: true,
            ..Default::default()
        };
        store.make_bucket(bucket, &versioned).await.expect("create bucket");
        let targets = [published_target(bucket).await, published_target(bucket).await];
        let install = async |version_deletes: [&str; 2]| {
            let rules: String = targets
                .iter()
                .zip(version_deletes)
                .enumerate()
                .map(|(index, (target, status))| {
                    format!(
                        "<Rule><ID>rule-{index}</ID><Priority>{}</Priority><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><DeleteReplication><Status>{status}</Status></DeleteReplication><Destination><Bucket>{}</Bucket></Destination></Rule>",
                        index + 1,
                        target.arn
                    )
                })
                .collect();
            let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
            let mut metadata = (*sys.read().await.get(bucket).await.expect("bucket metadata")).clone();
            metadata.replication_config_xml =
                format!("<ReplicationConfiguration><Role></Role>{rules}</ReplicationConfiguration>").into_bytes();
            set_bucket_metadata_in(&store.ctx, metadata).await.expect("install the rules");
            // Loading a configuration that names no target drops the clients.
            for target in &targets {
                ReplicationTargetStore::register_test_target(target).await;
            }
        };

        install(["Enabled", "Disabled"]).await;
        assert_eq!(get_proxy_targets(bucket, "object", &opts()).await.len(), 2, "a read asks both");
        assert!(get_proxy_write_targets(bucket, "object", &opts()).await.is_empty());

        install(["Enabled", "Enabled"]).await;
        assert_eq!(get_proxy_write_targets(bucket, "object", &opts()).await.len(), 2);
        let proxied = ObjectOptions {
            proxy_request: true,
            ..opts()
        };
        assert!(get_proxy_write_targets(bucket, "object", &proxied).await.is_empty());

        ReplicationTargetStore::mark_target_offline_for_test(&targets[1]).await;
        assert!(get_proxy_write_targets(bucket, "object", &opts()).await.is_empty());
        assert_eq!(get_proxy_targets(bucket, "object", &opts()).await.len(), 1, "a read asks the other one");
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
