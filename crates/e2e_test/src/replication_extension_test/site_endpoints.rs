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
use rustfs_madmin::{PeerInfo, PeerSite, ReplicateAddStatus};
use serde_json::{Value, json};
use std::error::Error;

/// The legacy join body carries only the data origin. Every site must learn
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

    async fn register(&self, owners: &[Self], deployment: &str, revision: u64) -> TestResult {
        assert_ne!(self.data.endpoint, self.management);
        let body = json!({
            "dataEndpoint": self.data.endpoint,
            "adminEndpoint": self.management,
            "accessKey": self.data.access_key,
            "secretKey": self.data.secret_key,
            "expectedDeploymentId": deployment,
            "expectedRevision": revision,
        });
        for owner in owners {
            let receipt = owner
                .request(Method::PUT, "/rustfs/admin/v3/site-replication/admin-endpoint", Some(body.to_string()))
                .await?;
            assert_eq!(receipt, json!({"deploymentId": deployment, "revision": revision + 1}));
        }
        Ok(())
    }
}

pub(crate) async fn join(sites: &[Site]) -> Result<ReplicateAddStatus, Box<dyn Error + Send + Sync>> {
    for target in sites {
        let info = target
            .request(Method::GET, "/rustfs/admin/v3/site-replication/metainfo?peer-state=true", None)
            .await?;
        let id = info["deploymentID"].as_str().ok_or("site did not report its deployment ID")?;
        target.register(sites, id, 0).await?;
    }
    let peers: Vec<_> = sites.iter().map(|site| &site.data).collect();
    let result = sites[0]
        .request(
            Method::PUT,
            "/rustfs/admin/v3/site-replication/add?replicateILMExpiry=false",
            Some(serde_json::to_string(&peers)?),
        )
        .await?;
    Ok(serde_json::from_value(result)?)
}

pub(super) async fn join_single_nodes(
    named: &[(&str, &RustFSTestEnvironment)],
) -> Result<ReplicateAddStatus, Box<dyn Error + Send + Sync>> {
    let sites = named
        .iter()
        .map(|(name, env)| Site::single(name, env))
        .collect::<std::io::Result<Vec<_>>>()?;
    join(&sites).await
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
