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

use crate::common::{RustFSTestEnvironment, admin_request, init_logging};
use http::{Method, StatusCode};
use serde::Deserialize;
use std::error::Error;

#[derive(Debug, Deserialize)]
struct PoolListItem {
    id: usize,
    cmdline: String,
    status: String,
}

#[tokio::test]
async fn single_drive_pools_list_succeeds_without_enabling_decommission_status() -> Result<(), Box<dyn Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new_with_management().await?;
    env.start_rustfs_server(vec![]).await?;

    let management = env.management_url()?;
    let list = "/rustfs/admin/v5/pools?view=DETAIL";
    let (status, _) = admin_request(&env.url, Method::GET, list, None, &env.access_key, &env.secret_key).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "pool operations must not use S3");

    let (status, body) = admin_request(&management, Method::GET, list, None, &env.access_key, &env.secret_key).await?;
    assert_eq!(status, StatusCode::OK, "pools list failed: {body}");
    let mut inventory: serde_json::Value = serde_json::from_str(&body)?;
    assert!(inventory["snapshotEtag"].as_str().is_some_and(|etag| !etag.is_empty()));
    let pools: Vec<PoolListItem> = serde_json::from_value(inventory["pools"].take())?;
    assert_eq!(pools.len(), 1);
    assert_eq!(pools[0].id, 0);
    assert_eq!(pools[0].cmdline, env.temp_dir);
    assert_eq!(pools[0].status, "active");

    let (status, body) = admin_request(
        &management,
        Method::GET,
        "/rustfs/admin/v5/decommissions?view=DETAIL",
        None,
        &env.access_key,
        &env.secret_key,
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::NOT_IMPLEMENTED,
        "decommission status changed for a single pool: {body}"
    );
    let failure: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(failure["error"]["status"], "UNIMPLEMENTED", "{body}");
    assert_eq!(failure["error"]["details"][0]["reason"], "NOT_IMPLEMENTED", "{body}");

    Ok(())
}
