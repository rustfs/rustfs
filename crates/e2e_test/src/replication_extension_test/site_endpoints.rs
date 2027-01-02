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

use super::TestResult;
use crate::common::{RustFSTestEnvironment, admin_request};
use http::{Method, StatusCode};
use rustfs_madmin::{PeerInfo, PeerSite};
use serde_json::{Value, json};
use std::error::Error;

const ADMIN_ENDPOINT_PATH: &str = "/rustfs/admin/v5/siteReplication/adminEndpoint";

/// Every site must learn
/// the verified management origin of every deployment, including its own.
pub(crate) struct Site {
    pub(crate) data: PeerSite,
    pub(crate) management: String,
}

impl Site {
    fn single(name: &str, env: &RustFSTestEnvironment) -> std::io::Result<Self> {
        Ok(Self {
            data: PeerSite {
                name: name.to_string(),
                endpoint: env.url.clone(),
                access_key: env.access_key.clone(),
                secret_key: env.secret_key.clone(),
                ..Default::default()
            },
            management: env.management_url()?,
        })
    }

    async fn request(&self, method: Method, path: &str, body: Option<String>) -> Result<Value, Box<dyn Error + Send + Sync>> {
        let (status, response) =
            admin_request(&self.management, method, path, body, &self.data.access_key, &self.data.secret_key).await?;
        if status != StatusCode::OK {
            return Err(format!("{} {path} returned {status}", self.data.name).into());
        }
        Ok(serde_json::from_str(&response)?)
    }

    fn registration(&self, deployment: &str, revision: u64) -> String {
        assert_ne!(self.data.endpoint, self.management);
        json!({
            "dataEndpoint": self.data.endpoint,
            "adminEndpoint": self.management,
            "accessKey": self.data.access_key,
            "secretKey": self.data.secret_key,
            "expectedDeploymentId": deployment,
            "expectedRevision": revision,
        })
        .to_string()
    }

    async fn register(&self, owners: &[Self], deployment: &str, revision: u64) -> TestResult {
        let body = self.registration(deployment, revision);
        for owner in owners {
            let receipt = owner.request(Method::PUT, ADMIN_ENDPOINT_PATH, Some(body.clone())).await?;
            assert_eq!(receipt, json!({"deploymentId": deployment, "revision": revision + 1}));
        }
        Ok(())
    }

    /// The revision a site already holds for a deployment, zero before the first registration.
    async fn registered_revision(&self, deployment: &str) -> Result<u64, Box<dyn Error + Send + Sync>> {
        let path = format!("{ADMIN_ENDPOINT_PATH}?deploymentId={deployment}");
        let (status, response) =
            admin_request(&self.management, Method::GET, &path, None, &self.data.access_key, &self.data.secret_key).await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(0);
        }
        if status != StatusCode::OK {
            return Err(format!("{} {path} returned {status}", self.data.name).into());
        }
        let registration: Value = serde_json::from_str(&response)?;
        registration["revision"]
            .as_u64()
            .ok_or_else(|| "registration did not report its revision".into())
    }
}

async fn register_all(sites: &[Site]) -> TestResult {
    let mut deployments = std::collections::BTreeSet::new();
    for target in sites {
        let info = target.request(Method::GET, "/rustfs/admin/v5/cluster", None).await?;
        let id = info["deploymentId"].as_str().ok_or("site did not report its deployment ID")?;
        let uuid = uuid::Uuid::parse_str(id)?;
        assert!(!uuid.is_nil() && deployments.insert(uuid));
        for owner in sites {
            let revision = owner.registered_revision(id).await?;
            target.register(std::slice::from_ref(owner), id, revision).await?;
        }
    }
    Ok(())
}

pub(crate) async fn join(sites: &[Site]) -> TestResult {
    register_all(sites).await?;
    let peers: Vec<_> = sites
        .iter()
        .map(|site| {
            json!({
                "displayName":site.data.name, "s3Endpoint":site.data.endpoint, "adminEndpoint":site.management,
                "credentials":{"accessKey":site.data.access_key, "secretKey":site.data.secret_key}
            })
        })
        .collect();
    let topology = sites[0]
        .request(Method::GET, "/rustfs/admin/v5/siteReplication", None)
        .await?;
    let request_id = uuid::Uuid::new_v4().to_string();
    let body = json!({"sites":peers, "etag":topology["etag"], "requestId":request_id});
    let receipt = sites[0]
        .request(Method::POST, "/rustfs/admin/v5/siteReplication:addSites", Some(body.to_string()))
        .await?;
    assert_eq!(receipt["name"], format!("operations/add-replication-sites-{request_id}"));
    assert_eq!(receipt["done"], true);
    assert!(receipt.get("error").is_none(), "join operation failed: {receipt}");
    assert_eq!(receipt["metadata"]["state"], "SUCCEEDED");
    assert_eq!(receipt["response"]["enabled"], true);
    let progress = &receipt["response"]["addProgress"];
    assert_eq!(progress["serviceAccountReady"], true);
    assert_eq!(progress["topologyCommitted"], true);
    for field in ["remoteCount", "joinedCount", "synchronizedCount"] {
        assert_eq!(progress[field], sites.len() - 1, "{field} in {progress}");
    }
    Ok(())
}

fn single_nodes(named: &[(&str, &RustFSTestEnvironment)]) -> std::io::Result<Vec<Site>> {
    named.iter().map(|(name, env)| Site::single(name, env)).collect()
}

pub(super) async fn join_single_nodes(named: &[(&str, &RustFSTestEnvironment)]) -> TestResult {
    join(&single_nodes(named)?).await
}

/// Register the sites and return what a legacy add request lists for them.
pub(super) async fn register_single_nodes(
    named: &[(&str, &RustFSTestEnvironment)],
) -> Result<Vec<PeerSite>, Box<dyn Error + Send + Sync>> {
    let sites = single_nodes(named)?;
    register_all(&sites).await?;
    Ok(sites.into_iter().map(|site| site.data).collect())
}

/// Try to register `target`, as the deployment that answers there now, at `owner`.
pub(super) async fn try_register(
    owner: &RustFSTestEnvironment,
    target: &RustFSTestEnvironment,
) -> Result<(StatusCode, String), Box<dyn Error + Send + Sync>> {
    let target = Site::single("target", target)?;
    let info = target.request(Method::GET, "/rustfs/admin/v5/cluster", None).await?;
    let deployment = info["deploymentId"].as_str().ok_or("site did not report its deployment ID")?;
    admin_request(
        &owner.management_url()?,
        Method::PUT,
        ADMIN_ENDPOINT_PATH,
        Some(target.registration(deployment, 0)),
        &owner.access_key,
        &owner.secret_key,
    )
    .await
}

/// These tests move each freshly registered data origin once. Verify the
/// replacement on every member before sending the distributed edit.
pub(super) async fn register_move(
    members: &[&RustFSTestEnvironment],
    target: &RustFSTestEnvironment,
    peer: &PeerInfo,
    management: String,
) -> TestResult {
    let owners = members
        .iter()
        .map(|env| Site::single(&env.url, env))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut moved = Site::single(&peer.name, target)?;
    moved.data.endpoint.clone_from(&peer.endpoint);
    moved.management = management;
    moved.register(&owners, &peer.deployment_id, 1).await
}
