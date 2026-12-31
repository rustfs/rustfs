// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::harness::{
    DistCluster, TestResult, cluster_admin_ok, enable_versioning, put_object, unique_bucket, wait_for_replicated_bytes,
    wait_until,
};
use crate::common::init_logging;
use crate::replication_extension_test::site_endpoints::{self, Site};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{ObjectLockMode, ObjectLockRetention, ObjectLockRetentionMode, ReplicationStatus};
use http::{Method, StatusCode};
use rustfs_madmin::PeerSite;
use serde_json::{Value, json};
use std::time::Duration;

async fn site_replication_info(cluster: &crate::common::RustFSTestClusterEnvironment) -> TestResult<Value> {
    let body = cluster_admin_ok(cluster, Method::GET, "/rustfs/admin/v5/siteReplication?view=HEALTH", None).await?;
    Ok(serde_json::from_str(&body)?)
}

async fn wait_for_site_replication_enabled(cluster: &crate::common::RustFSTestClusterEnvironment) -> TestResult {
    wait_until(
        Duration::from_secs(30),
        || async {
            let info = site_replication_info(cluster).await?;
            Ok(info["enabled"] == true
                && info["sites"]
                    .as_array()
                    .is_some_and(|sites| sites.len() == 2 && sites.iter().all(|site| site["state"] == "ENABLED")))
        },
        "site replication enabled with two synchronized sites",
    )
    .await
}

#[tokio::test]
async fn four_node_site_replication_replicates_object_to_peer_site() -> TestResult {
    init_logging();
    let (site_a, site_b) = DistCluster::start_replication_pair().await?;
    let bucket = unique_bucket("siterepl");
    site_a.create_bucket(&bucket).await?;
    site_b.create_bucket(&bucket).await?;

    let client_a = site_a.client(0)?;
    let client_b = site_b.client(0)?;
    enable_versioning(&client_a, &bucket).await?;
    enable_versioning(&client_b, &bucket).await?;

    pair_sites(&site_a, &site_b).await?;

    let info_a = site_replication_info(&site_a.cluster).await?;
    let sites = info_a["sites"].as_array().ok_or("missing peers")?;
    let remote = sites
        .iter()
        .find(|site| site["displayName"] == "site-b")
        .ok_or_else(|| format!("site A info omitted the configured site-b peer: {info_a:?}"))?;
    assert_eq!(remote["s3Endpoint"], site_b.cluster.nodes[0].url);
    let mut deployments = std::collections::BTreeSet::new();
    for site in sites {
        let id = site["name"]
            .as_str()
            .and_then(|s| s.strip_prefix("replicationSites/"))
            .ok_or("invalid peer resource")?;
        let uuid = uuid::Uuid::parse_str(id)?;
        assert!(!uuid.is_nil() && deployments.insert(uuid));
    }
    assert_eq!(deployments.len(), 2);
    let work = &info_a["operationSummary"];
    assert_eq!(work["pendingRetries"], "0");
    assert_eq!(work["failedRetries"], "0");
    assert!(work.get("pendingOperation").is_none(), "site A has a pending operation: {info_a:?}");

    let key = "site-object.bin";
    let body = b"four-node-site-replication".to_vec();
    put_object(&client_a, &bucket, key, body.clone()).await?;
    wait_for_replicated_bytes(&client_b, &bucket, key, &body, Duration::from_secs(60)).await?;

    let peer_b = site_b.client(3)?;
    wait_for_replicated_bytes(&peer_b, &bucket, key, &body, Duration::from_secs(20)).await?;

    let reverse_key = "reverse/site-object.bin";
    let reverse_body = b"site-b-to-site-a".to_vec();
    put_object(&site_b.client(2)?, &bucket, reverse_key, reverse_body.clone()).await?;
    wait_for_replicated_bytes(&site_a.client(3)?, &bucket, reverse_key, &reverse_body, Duration::from_secs(60)).await?;
    Ok(())
}

async fn node_admin(
    cluster: &crate::common::RustFSTestClusterEnvironment,
    node_idx: usize,
    method: Method,
    path_and_query: &str,
    body: Option<String>,
) -> TestResult<(StatusCode, String)> {
    crate::common::admin_request(
        &cluster.nodes[node_idx].admin_url(),
        method,
        path_and_query,
        body,
        &cluster.access_key,
        &cluster.secret_key,
    )
    .await
}

/// Pair two clusters through site A's first node and wait until both report
/// the two-site topology as enabled.
async fn pair_sites(site_a: &DistCluster, site_b: &DistCluster) -> TestResult {
    let sites = [("site-a", site_a), ("site-b", site_b)].map(|(name, site)| Site {
        data: PeerSite {
            name: name.to_string(),
            endpoint: site.cluster.nodes[0].url.clone(),
            access_key: site.cluster.access_key.clone(),
            secret_key: site.cluster.secret_key.clone(),
            ..Default::default()
        },
        management: site.cluster.nodes[0].admin_url(),
    });
    site_endpoints::join(&sites).await?;
    wait_for_site_replication_enabled(&site_a.cluster).await?;
    wait_for_site_replication_enabled(&site_b.cluster).await?;
    // Every site, the one that received `add` included, carries the name the request gave it. The
    // endpoints are loopback addresses, so a name inferred from the host could not pass for either.
    for (cluster, own_name) in [(&site_a.cluster, "site-a"), (&site_b.cluster, "site-b")] {
        let info = site_replication_info(cluster).await?;
        let sites = info["sites"].as_array().ok_or("missing sites")?;
        let local = sites
            .iter()
            .find(|site| site["name"] == info["localSite"])
            .ok_or("missing local site")?;
        let mut names = sites
            .iter()
            .filter_map(|site| site["displayName"].as_str())
            .collect::<Vec<_>>();
        names.sort_unstable();
        assert_eq!(
            (local["displayName"].as_str().ok_or("missing local name")?, names.as_slice()),
            (own_name, ["site-a", "site-b"].as_slice()),
            "site names differ from the add request on {own_name}"
        );
    }
    Ok(())
}

async fn user_exists(
    cluster: &crate::common::RustFSTestClusterEnvironment,
    node_idx: usize,
    access_key: &str,
) -> TestResult<bool> {
    let name = format!("users/{access_key}");
    let (status, body) = node_admin(cluster, node_idx, Method::GET, &format!("/rustfs/admin/v5/{name}"), None).await?;
    if status == StatusCode::NOT_FOUND {
        return Ok(false);
    }
    if status != StatusCode::OK {
        return Err(format!("GetUser on node {node_idx} failed: {status} {body}").into());
    }
    let user: Value = serde_json::from_str(&body)?;
    assert_eq!(user["name"], name);
    Ok(true)
}

/// backlog#2367 A-7 / functional SITE-102: an IAM change handled by a node
/// other than the one that ran `siteReplication:addSites` must still reach the
/// peer site. Behind a load balancer every admin call may land on a
/// different node, so the coordinator node is not special.
#[tokio::test]
async fn four_node_site_replication_converges_iam_user_created_on_a_non_coordinator_node() -> TestResult {
    init_logging();
    let (site_a, site_b) = DistCluster::start_replication_pair().await?;
    pair_sites(&site_a, &site_b).await?;

    let user = format!("siteuser-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let body = serde_json::json!({ "secretKey": "siteuser-secret-key-1234" }).to_string();
    let (status, response) = node_admin(
        &site_a.cluster,
        1,
        Method::POST,
        &format!("/rustfs/admin/v5/users?userId={user}"),
        Some(body),
    )
    .await?;
    assert!(status.is_success(), "CreateUser on site A node 1 failed: {status} {response}");

    let site_b_cluster = &site_b.cluster;
    let user_ref = user.as_str();
    wait_until(
        Duration::from_secs(90),
        || async move { user_exists(site_b_cluster, 0, user_ref).await },
        "user created on site A node 1 visible on site B",
    )
    .await?;
    assert!(
        user_exists(&site_a.cluster, 2, &user).await?,
        "the user must be visible on every site A node"
    );

    let path = format!("/rustfs/admin/v5/users/{user}");
    let read = |node| node_admin(&site_a.cluster, node, Method::GET, &path, None);
    let (status, body) = read(2).await?;
    assert_eq!(status, StatusCode::OK);
    let initial: Value = serde_json::from_str(&body)?;
    assert_eq!(initial["status"], "ENABLED");
    let condition = serde_json::json!({"etag": initial["etag"]}).to_string();
    let (status, _) = node_admin(&site_a.cluster, 3, Method::POST, &format!("{path}:disable"), Some(condition.clone())).await?;
    assert_eq!(status, StatusCode::OK);
    let (stale, _) = node_admin(&site_a.cluster, 0, Method::POST, &format!("{path}:enable"), Some(condition)).await?;
    assert_eq!(stale, StatusCode::CONFLICT);
    let path_ref = path.as_str();
    wait_until(
        Duration::from_secs(90),
        || async move {
            let (status, body) = node_admin(site_b_cluster, 1, Method::GET, path_ref, None).await?;
            Ok(status == StatusCode::OK && serde_json::from_str::<Value>(&body)?["status"] == "DISABLED")
        },
        "disabled user on site B",
    )
    .await?;
    let (status, body) = read(0).await?;
    assert_eq!(status, StatusCode::OK);
    let disabled: Value = serde_json::from_str(&body)?;
    assert_eq!(disabled["status"], "DISABLED");
    let revision = disabled["etag"].as_str().ok_or("missing disabled user revision")?;
    let deletion = format!("{path}?etag={}", urlencoding::encode(revision));
    let (status, _) = node_admin(&site_a.cluster, 1, Method::DELETE, &deletion, None).await?;
    assert!(status.is_success());
    wait_until(
        Duration::from_secs(90),
        || async move { Ok(!user_exists(site_b_cluster, 2, user_ref).await?) },
        "user tombstone on site B",
    )
    .await?;
    assert!(!user_exists(&site_a.cluster, 3, &user).await?);
    Ok(())
}

/// backlog#2367 A-5 / functional SITE-105: a resync started right after
/// pairing must not report buckets as failed. The bucket carrying an
/// operator-configured bucket-replication target to the peer (the shape the
/// functional suite leaves behind) and a plain versioned bucket are both
/// wired by the pairing itself.
#[tokio::test]
async fn four_node_site_replication_resync_start_right_after_pairing_reports_no_failed_bucket() -> TestResult {
    init_logging();
    let (site_a, site_b) = DistCluster::start_replication_pair().await?;

    let pre_src = unique_bucket("pre-src");
    let pre_dst = unique_bucket("pre-dst");
    let plain = unique_bucket("plain");
    site_a.create_bucket(&pre_src).await?;
    site_b.create_bucket(&pre_dst).await?;
    site_a.create_bucket(&plain).await?;
    enable_versioning(&site_a.client(0)?, &pre_src).await?;
    enable_versioning(&site_b.client(0)?, &pre_dst).await?;
    enable_versioning(&site_a.client(0)?, &plain).await?;
    let arn = super::harness::set_remote_target(&site_a.cluster, &pre_src, &site_b.cluster, &pre_dst).await?;
    super::harness::put_bucket_replication(&site_a.cluster, &pre_src, &arn).await?;

    pair_sites(&site_a, &site_b).await?;

    let (status, info) = node_admin(&site_a.cluster, 1, Method::GET, "/rustfs/admin/v5/siteReplication", None).await?;
    assert_eq!(status, StatusCode::OK, "siteReplication failed: {info}");
    let info: Value = serde_json::from_str(&info)?;
    let peer = info["sites"]
        .as_array()
        .and_then(|sites| sites.iter().find(|site| site["displayName"] == "site-b"))
        .ok_or_else(|| format!("site-b peer missing from info: {info}"))?;

    // Through a non-coordinator node, like a load-balanced admin call.
    let (status, response) = node_admin(
        &site_a.cluster,
        1,
        Method::POST,
        &format!("/rustfs/admin/v5/siteResyncs?requestId={}", uuid::Uuid::new_v4()),
        Some(json!({"site":peer["name"]}).to_string()),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "resync start failed: {response}");
    let resync: Value = serde_json::from_str(&response)?;
    assert_eq!(resync["site"], peer["name"]);
    assert_eq!(resync["failedBuckets"], "0", "{resync}");
    let buckets = resync["buckets"].as_array().ok_or("resync omitted its bucket inventory")?;
    assert!(
        buckets
            .iter()
            .all(|bucket| bucket["state"].as_str().is_some_and(|state| state != "FAILED")),
        "{buckets:?}"
    );
    for expected in [pre_src, plain] {
        assert!(
            buckets.iter().any(|bucket| bucket["bucket"] == expected),
            "missing {expected} from resync: {resync}"
        );
    }
    Ok(())
}

/// The GOVERNANCE retain-until date the site holds for its own replica of the version, or `None`
/// while the replica has not landed. A site answers a read for a version it does not hold by
/// proxying it to the peer, so only a response that reports the version as a replica counts.
async fn governance_replica_retain_until(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    version: &str,
) -> TestResult<Option<i64>> {
    match client.head_object().bucket(bucket).key(key).version_id(version).send().await {
        Ok(head)
            if head.replication_status() == Some(&ReplicationStatus::Replica)
                && head.object_lock_mode() == Some(&ObjectLockMode::Governance) =>
        {
            Ok(head.object_lock_retain_until_date().map(DateTime::secs))
        }
        Ok(_) => Ok(None),
        Err(error) if error.as_service_error().is_some_and(|service| service.is_not_found()) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Two paired sites and, on both, one version of `key` under GOVERNANCE retention for two days.
/// Returns the sites, the bucket, the version id and the retain-until date.
async fn paired_sites_with_governance_replica(key: &str) -> TestResult<(DistCluster, DistCluster, String, String, i64)> {
    let (site_a, site_b) = DistCluster::start_replication_pair().await?;
    pair_sites(&site_a, &site_b).await?;

    let client_a = site_a.client(0)?;
    let client_b = site_b.client(0)?;
    let bucket = unique_bucket("govbypass");
    client_a
        .create_bucket()
        .bucket(&bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    wait_until(
        Duration::from_secs(60),
        || async { Ok(client_b.head_bucket().bucket(&bucket).send().await.is_ok()) },
        "object-lock bucket created on the peer site",
    )
    .await?;

    let retain_until = time::OffsetDateTime::now_utc().unix_timestamp() + 2 * 86_400;
    let put = client_a
        .put_object()
        .bucket(&bucket)
        .key(key)
        .object_lock_mode(ObjectLockMode::Governance)
        .object_lock_retain_until_date(DateTime::from_secs(retain_until))
        .body(ByteStream::from_static(b"governance-retained"))
        .send()
        .await?;
    let version = put
        .version_id()
        .ok_or("missing version id for the retained object")?
        .to_string();
    wait_until(
        Duration::from_secs(60),
        || async { Ok(governance_replica_retain_until(&client_b, &bucket, key, &version).await? == Some(retain_until)) },
        "retained version replicated to the peer as a GOVERNANCE replica",
    )
    .await?;
    Ok((site_a, site_b, bucket, version, retain_until))
}

/// rustfs/rustfs#6850: a version under GOVERNANCE retention that is permanently deleted on one site
/// with an authorized bypass must also leave the peer. Replication forwards no bypass header, so the
/// peer lets the purge through only when the replication account itself may bypass GOVERNANCE
/// retention; without that the sites stay diverged until the lock on the replica lapses.
#[tokio::test]
async fn four_node_site_replication_replicates_bypass_authorized_governance_version_purge() -> TestResult {
    init_logging();
    let key = "purged.bin";
    let (site_a, site_b, bucket, version, _) = paired_sites_with_governance_replica(key).await?;
    let client_a = site_a.client(0)?;
    let client_b = site_b.client(0)?;

    let refused = client_a
        .delete_object()
        .bucket(&bucket)
        .key(key)
        .version_id(&version)
        .send()
        .await
        .expect_err("a version delete without bypass must be refused under GOVERNANCE retention");
    assert_eq!(
        refused.as_service_error().and_then(ProvideErrorMetadata::code),
        Some("AccessDenied"),
        "the refusal must be the object-lock denial: {refused:?}"
    );

    client_a
        .delete_object()
        .bucket(&bucket)
        .key(key)
        .version_id(&version)
        .bypass_governance_retention(true)
        .send()
        .await?;

    // The version is gone on the source, so a proxied read cannot stand in for it any more: the peer
    // reports it missing only once its own copy has been purged.
    wait_until(
        Duration::from_secs(60),
        || async {
            match client_b
                .head_object()
                .bucket(&bucket)
                .key(key)
                .version_id(&version)
                .send()
                .await
            {
                Ok(_) => Ok(false),
                Err(error) if error.as_service_error().is_some_and(|service| service.is_not_found()) => Ok(true),
                Err(error) => Err(error.into()),
            }
        },
        "bypass-authorized version purge replicated to the peer",
    )
    .await
}

/// A GOVERNANCE retention period shortened on one site with an authorized bypass must shorten on
/// the peer too. The replica write carries the new date and no bypass header, so the peer applies
/// it to its retained replica only when the replication account itself may bypass GOVERNANCE
/// retention. Single-part object: a multipart replica takes a different write path.
#[tokio::test]
async fn four_node_site_replication_replicates_bypass_authorized_governance_retention_shortening() -> TestResult {
    init_logging();
    let key = "shortened.bin";
    let (site_a, site_b, bucket, version, retain_until) = paired_sites_with_governance_replica(key).await?;
    let client_a = site_a.client(0)?;
    let client_b = site_b.client(0)?;

    let shortened_until = retain_until - 86_400;
    client_a
        .put_object_retention()
        .bucket(&bucket)
        .key(key)
        .version_id(&version)
        .bypass_governance_retention(true)
        .retention(
            ObjectLockRetention::builder()
                .mode(ObjectLockRetentionMode::Governance)
                .retain_until_date(DateTime::from_secs(shortened_until))
                .build(),
        )
        .send()
        .await?;
    wait_until(
        Duration::from_secs(60),
        || async { Ok(governance_replica_retain_until(&client_b, &bucket, key, &version).await? == Some(shortened_until)) },
        "bypass-authorized GOVERNANCE retention shortening replicated to the peer",
    )
    .await
}
