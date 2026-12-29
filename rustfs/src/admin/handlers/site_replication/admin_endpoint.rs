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

use super::{
    AdminAction, AdminRequest, AdminResponse, Operation, Params, PeerAdminRequest, PeerConnection, PeerInfo, PeerSite, S3Result,
    SRInfo, StatusCode, current_deployment_id, current_region, owned_json_response, read_site_replication_json,
    reject_site_replicator_on_public_admin, site_replication_client_for, validate_site_replication_admin_request,
};
use crate::admin::handlers::pagination_v5::parse_query;
use crate::site_replication::HOST;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::admin_endpoint::{
    EXPECTED_DEPLOYMENT_ID, SOURCE_DEPLOYMENT_ID, SiteAdminEndpoint, find_site_admin_endpoint, load_site_admin_endpoint,
    load_site_admin_endpoints, save_verified_site_admin_endpoint,
};
use serde::Deserialize;
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RegisterAdminEndpoint {
    data_endpoint: String,
    admin_endpoint: String,
    #[serde(default)]
    data_ca_cert_pem: String,
    #[serde(default)]
    admin_ca_cert_pem: String,
    access_key: String,
    secret_key: String,
    expected_deployment_id: Uuid,
    expected_revision: u64,
}

pub(in crate::admin::handlers) struct SiteAdminEndpointHandler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AdminEndpointQuery {
    deployment_id: Uuid,
}

pub(in crate::admin::handlers) struct GetSiteAdminEndpointHandler;

#[async_trait::async_trait]
impl Operation for GetSiteAdminEndpointHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let credential = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;
        reject_site_replicator_on_public_admin(&credential)?;
        let deployment_id = registration_deployment_id(req.uri().query())?;
        let binding = load_site_admin_endpoint(&HOST, deployment_id).await?.ok_or_else(|| {
            if crate::admin::route_table::is_admin_v5_path(req.uri().path()) {
                let mut error =
                    rustfs_s3_types::S3Error::new(rustfs_s3_types::S3ErrorCode::Custom("SiteAdminEndpointNotFound".into()));
                error.set_status_code(StatusCode::NOT_FOUND);
                error
            } else {
                s3_error!(NoSuchKey, "site replication management registration not found")
            }
        })?;
        owned_json_response(
            StatusCode::OK,
            &serde_json::json!({
                "deploymentId": binding.deployment_id(),
                "dataEndpoint": binding.data_origin(),
                "adminEndpoint": binding.admin_origin(),
                "revision": binding.revision(),
            }),
        )
    }
}

fn registration_deployment_id(query: Option<&str>) -> S3Result<Uuid> {
    let AdminEndpointQuery { deployment_id } = parse_query(query)?;
    if deployment_id.is_nil() {
        return Err(s3_error!(
            InvalidArgument,
            "site replication registration requires a non-null deployment ID"
        ));
    }
    Ok(deployment_id)
}

#[async_trait::async_trait]
impl Operation for SiteAdminEndpointHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let credential = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;
        reject_site_replicator_on_public_admin(&credential)?;
        let input: RegisterAdminEndpoint = if crate::admin::route_table::is_admin_v5_path(req.uri().path()) {
            let mut req = req;
            crate::admin::handlers::admin_v5::read_limited_json_body(&mut req, rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE).await?
        } else {
            read_site_replication_json(req, "", false).await?
        };
        if input.access_key.is_empty() || input.secret_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication registration requires peer credentials"));
        }

        let data = PeerConnection::new(&input.data_endpoint, false, &input.data_ca_cert_pem)?;
        let management = PeerConnection::new(&input.admin_endpoint, false, &input.admin_ca_cert_pem)?;
        let body = PeerAdminRequest::get(
            &management,
            "/rustfs/admin/peer/v5/siteReplication/metadata?peer-state=true",
            &input.access_key,
        )
        .send_get(&input.secret_key)
        .await?;
        let info: SRInfo = serde_json::from_slice(&body)
            .map_err(|_| s3_error!(InvalidRequest, "invalid site replication registration metainfo"))?;
        let deployment_id = input.expected_deployment_id;
        if deployment_id.is_nil() {
            return Err(s3_error!(
                InvalidRequest,
                "site replication registration requires a non-null deployment ID"
            ));
        }
        require_same_deployment(deployment_id, &info.deployment_id)?;
        let data_deployment = confirm_data_origin(&data, deployment_id, &input.access_key, &input.secret_key).await?;
        let peer = PeerInfo {
            deployment_id: deployment_id.to_string(),
            endpoint: data.endpoint().to_owned(),
            ca_cert_pem: input.data_ca_cert_pem,
            ..Default::default()
        };
        let revision = save_verified_site_admin_endpoint(
            &HOST,
            &peer,
            management.endpoint(),
            &input.admin_ca_cert_pem,
            data_deployment,
            deployment_id,
            input.expected_revision,
        )
        .await?;
        owned_json_response(StatusCode::OK, &serde_json::json!({"deploymentId": deployment_id, "revision": revision}))
    }
}

pub(super) async fn confirm_data_origin(
    data: &PeerConnection,
    deployment_id: Uuid,
    access_key: &str,
    secret_key: &str,
) -> S3Result<Uuid> {
    let mut url = data.endpoint.clone();
    url.set_query(Some("max-buckets=1"));
    let uri: http::Uri = url
        .as_str()
        .parse()
        .map_err(|_| s3_error!(InvalidRequest, "invalid site replication data URI"))?;
    let authority = uri
        .authority()
        .ok_or_else(|| s3_error!(InvalidRequest, "site replication data URI has no authority"))?;
    let request = http::Request::get(uri.clone())
        .header(http::header::HOST, authority.as_str())
        .header(EXPECTED_DEPLOYMENT_ID, deployment_id.to_string())
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .body(())
        .map_err(|_| s3_error!(InternalError, "failed to build site replication data probe"))?;
    let region = current_region();
    let signed = rustfs_signer::try_sign_v4(
        request,
        0,
        access_key,
        secret_key,
        "",
        region.as_ref().map_or("us-east-1", |region| region.as_str()),
    )
    .map_err(|_| s3_error!(InternalError, "failed to sign site replication data probe"))?;
    let client = site_replication_client_for(data).await?;
    let response = client
        .get(url)
        .headers(signed.into_parts().0.headers)
        .send()
        .await
        .map_err(|_| s3_error!(ServiceUnavailable, "site replication data endpoint is unavailable"))?;
    if !response.status().is_success() {
        return Err(s3_error!(
            PreconditionFailed,
            "site replication data identity probe returned {}",
            response.status()
        ));
    }
    let confirmed = response
        .headers()
        .get(SOURCE_DEPLOYMENT_ID)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    require_same_deployment(deployment_id, confirmed)?;
    Ok(deployment_id)
}

pub(super) fn require_same_deployment(expected: Uuid, observed: &str) -> S3Result<()> {
    if Uuid::parse_str(observed).ok() != Some(expected) {
        return Err(s3_error!(
            PreconditionFailed,
            "site replication response does not match the registered deployment ID"
        ));
    }
    Ok(())
}

pub(super) async fn site_add_management_connection(site: &PeerSite) -> S3Result<(PeerConnection, Uuid)> {
    let data = PeerConnection::try_from(site)?;
    let binding = find_site_admin_endpoint(&HOST, &data)
        .await?
        .ok_or_else(|| s3_error!(PreconditionFailed, "site management endpoint is not registered"))?;
    Ok((binding.management_connection()?, binding.deployment_id()))
}

pub(super) async fn registered_peer(deployment_id: &str) -> S3Result<Option<SiteAdminEndpoint>> {
    match Uuid::parse_str(deployment_id) {
        Ok(id) if !id.is_nil() => load_site_admin_endpoint(&HOST, id).await,
        _ => Ok(None),
    }
}

pub(super) async fn registered_local_data_origin(fallback: String) -> S3Result<String> {
    if let Some(id) = current_deployment_id()
        && let Some(binding) = registered_peer(&id).await?
    {
        return Ok(binding.data_origin().to_owned());
    }
    Ok(fallback)
}

pub(super) async fn registered_peers() -> S3Result<BTreeMap<Uuid, SiteAdminEndpoint>> {
    load_site_admin_endpoints(&HOST).await
}

pub(super) fn validate_registered_peer(bindings: &BTreeMap<Uuid, SiteAdminEndpoint>, peer: &PeerInfo) -> S3Result<()> {
    if let Ok(id) = Uuid::parse_str(&peer.deployment_id)
        && let Some(binding) = bindings.get(&id)
    {
        binding.admin_connection(peer)?;
    }
    Ok(())
}

pub(super) async fn validate_registered_join_peers(peers: &BTreeMap<String, PeerInfo>, require_registered: bool) -> S3Result<()> {
    let bindings = registered_peers().await?;
    for peer in peers.values() {
        if require_registered && !Uuid::parse_str(&peer.deployment_id).is_ok_and(|id| bindings.contains_key(&id)) {
            return Err(s3_error!(PreconditionFailed, "register all site replication peers before joining"));
        }
        validate_registered_peer(&bindings, peer)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn registration_checks_deployment_identity() {
        let deployment = Uuid::new_v4();
        assert!(require_same_deployment(deployment, &deployment.to_string()).is_ok());
        for observed in [String::new(), Uuid::nil().to_string(), Uuid::new_v4().to_string()] {
            assert_eq!(
                require_same_deployment(deployment, &observed)
                    .expect_err("deployment mismatch")
                    .code(),
                &rustfs_s3_types::S3ErrorCode::PreconditionFailed
            );
        }
    }

    proptest! {
        #[test]
        fn registration_lookup_requires_one_valid_deployment_id(hi: u64, lo: u64) {
            let deployment_id = Uuid::from_u64_pair(hi, lo);
            prop_assume!(!deployment_id.is_nil());
            let query = format!("deploymentId={deployment_id}");
            prop_assert_eq!(registration_deployment_id(Some(&query)).ok(), Some(deployment_id));
            for bad in [
                format!("{query}&{query}"),
                format!("{query}&extra=value"),
                "deploymentId=%FF".into(),
                format!("deploymentId={}", Uuid::nil()),
                String::new(),
            ] {
                let error = registration_deployment_id(Some(&bad)).expect_err("invalid selector");
                prop_assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
            }
        }

        #[test]
        fn registration_rejects_unknown_fields(field in "invalid[A-Z]{1,10}") {
            let mut input = serde_json::json!({
                "dataEndpoint": "https://data.example.test",
                "adminEndpoint": "https://admin.example.test",
                "accessKey": "fixture",
                "secretKey": "fixture",
                "expectedDeploymentId": Uuid::new_v4(),
                "expectedRevision": 0
            });
            prop_assert!(serde_json::from_value::<RegisterAdminEndpoint>(input.clone()).is_ok());
            input.as_object_mut().unwrap().insert(field, serde_json::Value::Null);
            prop_assert!(serde_json::from_value::<RegisterAdminEndpoint>(input).is_err());
        }
    }
}
