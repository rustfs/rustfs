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

use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::s3::{S3ErrorCode, S3Result, error};
use crate::admin::utils::{owned_json_response, read_compatible_admin_body};
use crate::license::cluster::{self, Error};
use crate::server::ADMIN_PREFIX;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};

enum License {
    Show,
    Import,
}

pub(crate) fn register(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(Method::GET, &format!("{ADMIN_PREFIX}/v3/license"), AdminOperation(&License::Show))?;
    router.insert(Method::PUT, &format!("{ADMIN_PREFIX}/v3/license"), AdminOperation(&License::Import))?;
    Ok(())
}

#[async_trait::async_trait]
impl Operation for License {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let action = match self {
            Self::Show => AdminAction::ServerInfoAdminAction,
            Self::Import => AdminAction::ConfigUpdateAdminAction,
        };
        let credentials = authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(action)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let app = app_context_from_envelope(req.envelope())
            .ok_or_else(|| error(S3ErrorCode::ServiceUnavailable, "object store is not initialized"))?;
        let store = app.object_store();
        let cache = app.server_license.clone();
        let result = match self {
            Self::Show => cluster::inspect(cache, store).await,
            Self::Import => {
                let bytes =
                    read_compatible_admin_body(req.take_body(), cluster::MAX_BYTES, req.uri().path(), &credentials.secret_key)
                        .await?;
                cluster::install(cache, store, bytes).await
            }
        };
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
}
