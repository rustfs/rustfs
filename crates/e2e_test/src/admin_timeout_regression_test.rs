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

use crate::common::{RustFSTestClusterEnvironment, RustFSTestEnvironment, init_logging, local_http_client, signed_request};
use crate::fault_proxy::{Direction, FaultMode, FaultProxy};
use aws_sdk_s3::primitives::ByteStream;
use http::{Method, StatusCode};
use rustfs_madmin::{ITEM_OFFLINE, ITEM_ONLINE, ITEM_UNKNOWN, InfoMessage, StorageInfo};
use serde::Deserialize;
use std::error::Error;
use tokio::time::{Duration, sleep, timeout};
use uuid::Uuid;

const BUCKET: &str = "issue-2525-admin-timeout";

#[derive(Deserialize)]
struct AdminInfoResponse<T> {
    info: T,
}

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

async fn signed_get(cluster: &RustFSTestClusterEnvironment, url: &str) -> TestResult<reqwest::Response> {
    signed_request(Method::GET, url, &cluster.access_key, &cluster.secret_key, None, None).await
}

async fn fetch_info(cluster: &RustFSTestClusterEnvironment) -> Result<InfoMessage, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/info", cluster.nodes[0].admin_url());
    let response = signed_get(cluster, &url).await?;
    let wrapper: AdminInfoResponse<InfoMessage> = parse_json_response(response, "cluster info").await?;
    let servers = wrapper.info.servers.as_ref().ok_or("cluster info is missing servers")?;
    assert_eq!(servers.len(), cluster.nodes.len(), "cluster info must account for every node");
    assert!(wrapper.info.backend.is_some(), "cluster info is missing disk counts");
    Ok(wrapper.info)
}

async fn fetch_storage_info(cluster: &RustFSTestClusterEnvironment) -> Result<StorageInfo, Box<dyn Error + Send + Sync>> {
    let url = format!("{}/rustfs/admin/v3/storageinfo", cluster.nodes[0].admin_url());
    let response = signed_get(cluster, &url).await?;
    let wrapper: AdminInfoResponse<StorageInfo> = parse_json_response(response, "storage info").await?;
    Ok(wrapper.info)
}

async fn parse_json_response<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    label: &str,
) -> Result<T, Box<dyn Error + Send + Sync>> {
    let status = response.status();
    let body = response.bytes().await?;
    if status != StatusCode::OK {
        return Err(format!("{label} request failed: {status} {}", String::from_utf8_lossy(body.as_ref())).into());
    }

    Ok(serde_json::from_slice(&body)?)
}

fn offline_server_count(info: &InfoMessage) -> usize {
    info.servers
        .as_ref()
        .map(|servers| servers.iter().filter(|server| server.state == ITEM_OFFLINE).count())
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_single_admin_timeout_does_not_immediately_mark_peer_offline() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.enable_management_listeners().await?;
    cluster.start().await?;
    assert_node_health(&cluster).await?;
    cluster.create_test_bucket(BUCKET).await?;

    let warm_info = fetch_info(&cluster).await?;
    assert_eq!(
        warm_info
            .backend
            .as_ref()
            .map(|backend| backend.offline_disks)
            .unwrap_or_default(),
        0,
        "cluster should start with zero offline disks"
    );

    let warm_storage = fetch_storage_info(&cluster).await?;
    assert_eq!(
        warm_storage.backend.offline_disks.sum(),
        0,
        "storage info should start with zero offline disks"
    );

    let client = cluster.create_s3_client(0)?;
    let key = format!("issue-2525/{}", Uuid::new_v4().simple());
    let payload = b"admin timeout regression payload".to_vec();

    let mut peer = cluster.nodes[1].suspend()?;
    let resume = async move {
        sleep(Duration::from_secs(6)).await;
        peer.resume()
    };
    let during = timeout(Duration::from_secs(20), async {
        tokio::join!(fetch_info(&cluster), fetch_storage_info(&cluster), async {
            client
                .put_object()
                .bucket(BUCKET)
                .key(&key)
                .body(ByteStream::from(payload.clone()))
                .send()
                .await?;
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    });
    let (resumed, during) = tokio::join!(resume, during);
    resumed?;

    let (info_during, storage_during, put_result) =
        during.map_err(|_| "timed out while waiting for admin queries during suspended peer")?;
    let info_during = info_during?;
    let storage_during = storage_during?;
    put_result?;

    assert_eq!(
        info_during
            .backend
            .as_ref()
            .map(|backend| backend.offline_disks)
            .unwrap_or_default(),
        0,
        "single admin timeout must not synthesize offline disks in /info"
    );
    assert_eq!(
        offline_server_count(&info_during),
        0,
        "single admin timeout must not mark any server offline in /info"
    );
    assert_eq!(
        storage_during.backend.offline_disks.sum(),
        0,
        "single admin timeout must not synthesize offline disks in /storageinfo"
    );
    assert!(
        storage_during.disks.iter().all(|disk| disk.state != ITEM_OFFLINE),
        "single admin timeout must not synthesize offline disk entries in /storageinfo"
    );

    assert_node_health(&cluster).await?;
    let recovered_info = fetch_info(&cluster).await?;
    assert_eq!(
        recovered_info
            .backend
            .as_ref()
            .map(|backend| backend.offline_disks)
            .unwrap_or_default(),
        0,
        "offline disk count should stay at zero after the peer resumes"
    );

    let body = client
        .get_object()
        .bucket(BUCKET)
        .key(&key)
        .send()
        .await?
        .body
        .collect()
        .await?
        .into_bytes();
    assert_eq!(body.as_ref(), b"admin timeout regression payload");

    Ok(())
}

#[tokio::test]
async fn concurrent_s3_fixtures_keep_independent_listeners_across_restart() -> TestResult {
    let mut first = RustFSTestEnvironment::new().await?;
    let mut second = RustFSTestEnvironment::new().await?;
    tokio::try_join!(
        first.start_rustfs_server_without_cleanup(vec![]),
        second.start_rustfs_server_without_cleanup(vec![]),
    )?;
    let first_management = first.management_url()?;
    let second_management = second.management_url()?;
    let addresses = [&first.url, &second.url, &first_management, &second_management];
    assert_eq!(addresses.into_iter().collect::<std::collections::HashSet<_>>().len(), 4);
    for env in [&first, &second] {
        let data = env.address.parse::<std::net::SocketAddr>()?;
        let management = env.admin_address().parse::<std::net::SocketAddr>()?;
        assert!(data.port().abs_diff(management.port()) > 1);
    }
    let other = second.create_s3_client();
    first.restart_server_preserving_data(vec![], &[]).await?;
    assert_eq!(first.management_url()?, first_management);
    assert_eq!(second.management_url()?, second_management);
    other.list_buckets().send().await?;
    Ok(())
}

#[tokio::test]
async fn failed_management_bind_releases_the_data_listener_for_retry() -> TestResult {
    let mut env = RustFSTestEnvironment::new_with_management().await?;
    let management = env.management_url()?;
    let occupied = std::net::TcpListener::bind(env.admin_address())?;
    assert!(env.start_rustfs_server_without_cleanup(vec![]).await.is_err());
    assert!(env.process.is_none());
    let released = std::net::TcpListener::bind(&env.address)?;
    drop((occupied, released));
    env.start_rustfs_server_without_cleanup(vec![]).await?;
    assert_eq!(env.management_url()?, management);
    env.create_s3_client().list_buckets().send().await?;
    Ok(())
}

async fn assert_node_health(cluster: &RustFSTestClusterEnvironment) -> TestResult {
    let client = local_http_client();
    for node in &cluster.nodes {
        let management = node.admin_url();
        assert_ne!(management, node.url, "test requires a dedicated admin listener");
        for endpoint in [&node.url, &management] {
            for probe in ["/health", "/health/ready"] {
                let url = format!("{endpoint}{probe}");
                let response = client.get(&url).timeout(Duration::from_secs(5)).send().await?;
                assert_eq!(response.status(), StatusCode::OK, "{url}");
            }
        }
    }
    Ok(())
}

fn assert_disk_observations(storage: &StorageInfo, nodes: usize, unknown: usize) {
    // This fixture has one drive per node. The legacy disk state and the
    // runtime observation use different names for a healthy drive.
    assert_eq!(storage.backend.offline_disks.sum(), 0);
    assert_eq!(storage.disks.len(), nodes);
    let mut missed = 0;
    for disk in &storage.disks {
        match (disk.state.as_str(), disk.runtime_state.as_deref()) {
            ("ok", Some(ITEM_ONLINE)) => {}
            (ITEM_UNKNOWN, Some(ITEM_UNKNOWN)) => missed += 1,
            state => panic!("unexpected storage observation {state:?}"),
        }
    }
    assert_eq!(missed, unknown);
}

// Drop only the reply to one signed HTTP request. A direct connection to the
// other listener on the same node must keep working while that request stalls.
async fn lose_listener_reply(cluster: &RustFSTestClusterEnvironment, target: &str, path: &str, other: &str) -> TestResult {
    let proxy = FaultProxy::start(
        target
            .strip_prefix("http://")
            .ok_or("expected a local HTTP fixture")?
            .parse()?,
    )
    .await?;
    let url = format!("http://{}{path}", proxy.local_addr());
    assert_eq!(signed_get(cluster, &url).await?.status(), StatusCode::OK);
    let forwarded = proxy.forwarded_bytes();
    proxy.set_mode(FaultMode::Partition(Direction::ServerToClient));
    let (blocked, healthy) = tokio::join!(
        timeout(Duration::from_secs(3), signed_get(cluster, &url)),
        timeout(Duration::from_secs(3), signed_get(cluster, other))
    );
    assert!(blocked.is_err(), "the isolated listener must time out");
    assert_eq!(healthy??.status(), StatusCode::OK);
    assert!(
        proxy.forwarded_bytes() > forwarded && proxy.dropped_bytes() > 0,
        "the target must have replied"
    );
    assert_eq!(offline_server_count(&fetch_info(cluster).await?), 0);
    assert_disk_observations(&fetch_storage_info(cluster).await?, cluster.nodes.len(), 0);
    proxy.set_mode(FaultMode::Pass);
    assert_eq!(signed_get(cluster, &url).await?.status(), StatusCode::OK);
    proxy.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn management_s3_and_peer_rpc_timeouts_are_isolated() -> TestResult {
    init_logging();
    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.set_env("RUSTFS_ADMIN_PEER_PROBE_TIMEOUT_SECS", "2");
    let rpc = cluster.start_rpc_proxy_for_node(1).await?;
    cluster.start().await?;
    assert_node_health(&cluster).await?;
    let peer = &cluster.nodes[1];
    let management = peer.admin_url();
    let info = "/rustfs/admin/v3/info";
    let admin_url = format!("{management}{info}");
    let s3_url = format!("{}/", peer.url);
    assert_eq!(
        signed_get(&cluster, &format!("{}{info}", peer.url)).await?.status(),
        StatusCode::NOT_FOUND
    );
    lose_listener_reply(&cluster, &management, info, &s3_url).await?;
    lose_listener_reply(&cluster, &peer.url, "/", &admin_url).await?;

    // Block only the peer inventory RPC, after warming the inventory used to
    // survive one missed observation. Do not suspend the process or either listener.
    let warm = fetch_storage_info(&cluster).await?;
    assert_disk_observations(&warm, cluster.nodes.len(), 0);
    let pause = rpc.pause(&["LocalStorageInfo"], 1, None)?;
    let (observed, available) = timeout(Duration::from_secs(15), async {
        tokio::join!(fetch_storage_info(&cluster), async {
            pause.wait_for_hits(1).await?;
            assert_eq!(signed_get(&cluster, &s3_url).await?.status(), StatusCode::OK);
            assert_eq!(signed_get(&cluster, &admin_url).await?.status(), StatusCode::OK);
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        })
    })
    .await?;
    available?;
    assert_eq!(pause.hits(), 1);
    assert_eq!(pause.forwarded(), 0);
    pause.discard_pending();
    drop(pause);
    assert_disk_observations(&observed?, cluster.nodes.len(), 1);
    assert_node_health(&cluster).await?;
    assert_eq!(offline_server_count(&fetch_info(&cluster).await?), 0);
    assert_disk_observations(&fetch_storage_info(&cluster).await?, cluster.nodes.len(), 0);
    Ok(())
}
