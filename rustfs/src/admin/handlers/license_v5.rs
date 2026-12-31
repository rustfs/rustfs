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

//! Display proof of support for this deployment. Enterprise authorization uses a separate provider.

use super::{admin_v5, cluster_v5};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::s3::{S3ErrorCode, S3Result, error};
use crate::admin::utils::owned_json_response;
use crate::license::cluster::{self, Error};
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use serde::Deserialize;

pub(super) struct GetServerLicenseV5Handler;
pub(super) struct ImportServerLicenseV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportServerLicenseRequest {
    license: String,
}

fn response(result: Result<cluster::Report, Error>) -> S3Result<AdminResponse> {
    let report = result.map_err(|err| {
        let code = match err {
            Error::Invalid | Error::Inactive => S3ErrorCode::InvalidArgument,
            Error::Conflict => S3ErrorCode::PreconditionFailed,
            Error::Unconfigured | Error::Corrupt | Error::Unavailable => S3ErrorCode::ServiceUnavailable,
        };
        error(code, err.to_string())
    })?;
    owned_json_response(StatusCode::OK, &report)
}

#[async_trait::async_trait]
impl Operation for GetServerLicenseV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = cluster_v5::authorize(&req, AdminAction::ServerInfoAdminAction).await?;
        cluster_v5::no_query(&req)?;
        response(cluster::inspect(app.object_store()).await)
    }
}

#[async_trait::async_trait]
impl Operation for ImportServerLicenseV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = cluster_v5::authorize(&req, AdminAction::ConfigUpdateAdminAction).await?;
        let store = app.object_store();
        if !admin_v5::deployment_methods(&req, &store)
            .await
            .contains(&"ImportServerLicense")
        {
            return response(Err(Error::Unavailable));
        }
        // Leave room for the JSON wrapper. The verifier caps the decoded JWT separately.
        let body: ImportServerLicenseRequest = admin_v5::read_limited_json_body(&mut req, cluster::MAX_BYTES + 1024).await?;
        response(cluster::install(store, body.license.into_bytes()).await)
    }
}
