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

mod v5;
pub(in crate::admin::handlers) use v5::{RepairReplicaMetadataV5Handler, RepairReplicaTagsV5Handler};

use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context, authorize_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{app_context_from_envelope, current_region, object_store_from_envelope};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::replication::{
    AuditedReplicaRepairKind, LegacyReplicaRepairEvidence, REPLICA_REPAIR_DEPLOYMENT_HEADER, REPLICA_REPAIR_EVIDENCE_SHA256,
    REPLICA_REPAIR_GUARDED_DIGEST_HEADER, ReplicaTagRepairRequest, SiteReplicaRepairEndpoint, SiteReplicaRepairEndpointResolver,
    inspect_legacy_replica_metadata_with_site_admin,
};
use crate::admin::utils::{owned_empty_response, owned_json_response, query_value_exact, query_values_exact};
use crate::app::object::shared::{reject_veeam_sosapi_mutation, validate_table_catalog_object_mutation};
use crate::app::storage_api::object_meta_usecase::{encode_stored_tags, validate_tag_set_entries};
use crate::error::ApiError;
use crate::site_replication::registered_peer_admin_connection;
use crate::storage::access_owned::object_meta::{
    RequestedObjectTags, authorize_replica_checksum_repair, authorize_replica_tag_repair,
};
use crate::storage::authorization::apply_bucket_generation_guard;
use crate::storage::storage_api::contract::object::ObjectOperations as _;
use crate::storage::storage_api::ecstore_object::ReplicaTagRepairCondition;
use crate::storage::storage_api::{ECStore, StorageObjectOptions};
use futures::future::BoxFuture;
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use matchit::Params;
use rustfs_gateway_types::cors_tagging::PersistedTag;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{Body, S3Result, s3_error};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

const LEGACY_REPLICA_METADATA_PATH: &str = "/rustfs/admin/v3/replication/legacy-metadata";
const REPLICA_REPAIR_MEDIA_PATH: &str = "/rustfs/admin/media/v5/replicaRepair";

pub(super) fn register_routes(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(Method::GET, REPLICA_REPAIR_MEDIA_PATH, AdminOperation(&PreviewLegacyReplicaMetadata))?;
    router.insert(Method::POST, REPLICA_REPAIR_MEDIA_PATH, AdminOperation(&RepairLegacyReplicaMetadata))?;
    router.insert(Method::GET, LEGACY_REPLICA_METADATA_PATH, AdminOperation(&PreviewLegacyReplicaMetadata))?;
    router.insert(Method::POST, LEGACY_REPLICA_METADATA_PATH, AdminOperation(&RepairLegacyReplicaMetadata))?;
    router.insert(
        Method::POST,
        "/rustfs/admin/peer/v5/replicaRepair/tags/{bucket}",
        AdminOperation(&ApplyReplicaTags),
    )?;
    router.insert(
        Method::POST,
        "/rustfs/admin/v3/replication/replica-tags/{bucket}",
        AdminOperation(&ApplyReplicaTags),
    )?;
    router.insert(
        Method::POST,
        "/rustfs/admin/peer/v5/replicaRepair/metadata/{bucket}",
        AdminOperation(&ApplyAuditedReplicaMetadata),
    )?;
    router.insert(
        Method::POST,
        "/rustfs/admin/v3/replication/replica-metadata/{bucket}",
        AdminOperation(&ApplyAuditedReplicaMetadata),
    )
}

// The evidence transport always binds a source deployment. Keep the unguarded
// versionId form and the empty-body tag repair exclusive to the old endpoint.
fn validate_media_query(uri: &Uri, verify_source: bool) -> S3Result<()> {
    let fields: &[&str] = if verify_source {
        &["bucket", "key", "sourceDeploymentId", "verifySource"]
    } else {
        &["bucket", "key", "sourceDeploymentId", "sourceVersionId", "arn"]
    };
    let pairs: Vec<(String, String)> = crate::admin::handlers::pagination_v5::parse_query(uri.query())?;
    if pairs.len() != fields.len()
        || !fields
            .iter()
            .all(|field| pairs.iter().any(|(key, value)| key == *field && !value.is_empty()))
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

fn required_query(uri: &Uri, name: &str) -> S3Result<String> {
    query_value_exact(uri, name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| s3_error!(InvalidRequest, "{name} is required"))
}

fn expected_source_deployment(uri: &Uri) -> S3Result<Option<Uuid>> {
    expected_repair_deployment(uri, "sourceDeploymentId")
}

fn expected_repair_deployment(uri: &Uri, parameter: &str) -> S3Result<Option<Uuid>> {
    match query_values_exact(uri, parameter).as_slice() {
        [] => Ok(None),
        [value] => Uuid::parse_str(value)
            .ok()
            .filter(|id| !id.is_nil())
            .map(Some)
            .ok_or_else(|| s3_error!(InvalidRequest, "{parameter} must be a non-null UUID")),
        _ => Err(s3_error!(InvalidRequest, "{parameter} must occur once")),
    }
}

fn legacy_replica_version(uri: &Uri, require_deployment: bool) -> S3Result<Uuid> {
    // Older receivers require versionId. The guarded form must fail there before reaching repair.
    let version = if require_deployment {
        match (query_value_exact(uri, "versionId"), query_values_exact(uri, "sourceVersionId").as_slice()) {
            (None, [value]) => value.clone(),
            _ => return Err(s3_error!(InvalidRequest, "a guarded repair requires exactly one sourceVersionId")),
        }
    } else {
        required_query(uri, "versionId")?
    };
    Uuid::parse_str(&version)
        .ok()
        .filter(|version| !version.is_nil())
        .ok_or_else(|| s3_error!(InvalidRequest, "a non-null source version is required"))
}

async fn authorize_legacy_replica_scope(req: &AdminRequest, action: AdminAction, bucket: &str, key: &str) -> S3Result<()> {
    authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(action)],
        AdminResourceScope::bucket_object(bucket, key),
    )
    .await?;
    crate::storage::storage_api::access_consumer::check_object_args(bucket, key).map_err(ApiError::from)?;
    Ok(())
}

fn verify_source_deployment(expected: Uuid, actual: Option<String>) -> S3Result<()> {
    verify_repair_deployment(expected, actual, "source")
}

fn verify_repair_deployment(expected: Uuid, actual: Option<String>, side: &str) -> S3Result<()> {
    let id = actual
        .and_then(|value| Uuid::parse_str(&value).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| s3_error!(ServiceUnavailable, "{side} deployment ID is unavailable"))?;
    if expected != id {
        return Err(s3_error!(PreconditionFailed, "{side} deployment ID does not match"));
    }
    Ok(())
}

fn request_deployment_id(req: &AdminRequest) -> Option<String> {
    app_context_from_envelope(req.envelope()).and_then(|context| context.deployment_id().get())
}

pub(super) fn site_resolver(
    store: Arc<ECStore>,
) -> impl Fn(rustfs_madmin::PeerInfo) -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> + Send + Sync {
    move |peer| -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> {
        let store = Arc::clone(&store);
        Box::pin(async move {
            Ok(registered_peer_admin_connection(store, &peer)
                .await?
                .map(|connection| SiteReplicaRepairEndpoint {
                    origin: connection.endpoint().to_owned(),
                    ca_cert_pem: connection.ca_cert_pem,
                }))
        })
    }
}

struct LegacyReplicaQuery {
    bucket: String,
    key: String,
    arn: String,
    version: Uuid,
}

impl LegacyReplicaQuery {
    async fn authorize(req: &AdminRequest, action: AdminAction) -> S3Result<Self> {
        let bucket = required_query(req.uri(), "bucket")?;
        let key = required_query(req.uri(), "key")?;
        let arn = required_query(req.uri(), "arn")?;
        let expected = expected_source_deployment(req.uri())?;
        let version = legacy_replica_version(req.uri(), expected.is_some())?;
        authorize_legacy_replica_scope(req, action, &bucket, &key).await?;
        if let Some(expected) = expected {
            verify_source_deployment(expected, request_deployment_id(req))?;
        }
        Ok(Self {
            bucket,
            key,
            arn,
            version,
        })
    }

    async fn respond(
        &self,
        req: &AdminRequest,
        apply: bool,
        evidence: Option<&LegacyReplicaRepairEvidence>,
    ) -> S3Result<AdminResponse> {
        let store = object_store_from_envelope(req.envelope())
            .ok_or_else(|| s3_error!(ServiceUnavailable, "object store is unavailable"))?;
        let resolve_site_admin = site_resolver(store.clone());
        let report = inspect_legacy_replica_metadata_with_site_admin(
            Arc::clone(&store),
            &self.bucket,
            &self.key,
            self.version,
            &self.arn,
            apply.then_some(&resolve_site_admin as &SiteReplicaRepairEndpointResolver<'_>),
            evidence,
        )
        .await
        .map_err(ApiError::from)?;
        owned_json_response(StatusCode::OK, &report)
    }
}

struct PreviewLegacyReplicaMetadata;

#[async_trait::async_trait]
impl Operation for PreviewLegacyReplicaMetadata {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let verify_source = query_value_exact(req.uri(), "verifySource").as_deref() == Some("true");
        if req.uri().path() == REPLICA_REPAIR_MEDIA_PATH {
            if !req.body_is_known_empty() {
                return Err(s3_error!(InvalidArgument));
            }
            validate_media_query(req.uri(), verify_source)?;
        }
        if verify_source {
            let bucket = required_query(req.uri(), "bucket")?;
            let key = required_query(req.uri(), "key")?;
            let expected = expected_source_deployment(req.uri())?
                .ok_or_else(|| s3_error!(InvalidRequest, "sourceDeploymentId is required"))?;
            authorize_legacy_replica_scope(&req, AdminAction::ReplicationDiff, &bucket, &key).await?;
            verify_source_deployment(expected, request_deployment_id(&req))?;
            return Ok(owned_empty_response(StatusCode::NO_CONTENT));
        }
        let query = LegacyReplicaQuery::authorize(&req, AdminAction::ReplicationDiff).await?;
        query.respond(&req, false, None).await
    }
}

struct RepairLegacyReplicaMetadata;

#[async_trait::async_trait]
impl Operation for RepairLegacyReplicaMetadata {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let media = req.uri().path() == REPLICA_REPAIR_MEDIA_PATH;
        if media {
            validate_media_query(req.uri(), false)?;
        }
        let query = LegacyReplicaQuery::authorize(&req, AdminAction::RepairReplicationMetadata).await?;
        let body = read_repair_body(&mut req).await?;
        let evidence = if body.is_empty() && !media {
            None
        } else {
            if media && !body.trim_ascii_start().starts_with(b"{") {
                return Err(s3_error!(InvalidArgument));
            }
            check_signed_evidence(req.headers(), &body)?;
            let evidence = decode_repair_evidence(&body)?;
            if evidence.key != query.key || evidence.source.bucket != query.bucket || evidence.source.version_id != query.version
            {
                return Err(s3_error!(
                    PreconditionFailed,
                    "replica evidence does not match the requested source version"
                ));
            }
            Some(evidence)
        };
        query.respond(&req, true, evidence.as_ref()).await
    }
}

const MAX_REPAIR_BODY: usize = 64 * 1024;

async fn read_repair_body(req: &mut AdminRequest) -> S3Result<bytes::Bytes> {
    req.take_body()
        .store_all_limited(MAX_REPAIR_BODY)
        .await
        .map_err(|_| s3_error!(InvalidRequest, "could not read replica repair request"))
}

fn check_signed_evidence(headers: &HeaderMap, body: &[u8]) -> S3Result<()> {
    check_signed_evidence_with_header(headers, body, REPLICA_REPAIR_EVIDENCE_SHA256)
}

fn check_signed_evidence_with_header(headers: &HeaderMap, body: &[u8], digest_header: &str) -> S3Result<()> {
    let digest_headers = headers.get_all(digest_header);
    let mut digest_headers = digest_headers.iter();
    let digest = digest_headers.next().and_then(|value| value.to_str().ok());
    let auth_headers = headers.get_all(http::header::AUTHORIZATION);
    let mut auth_headers = auth_headers.iter();
    let authorization = auth_headers
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(rustfs_gateway::sig::SigV4HeaderCoverage::parse);
    if digest_headers.next().is_some()
        || auth_headers.next().is_some()
        || !authorization.is_some_and(|auth| auth.algorithm() == "AWS4-HMAC-SHA256" && auth.covers_header(digest_header))
        || !rustfs_utils::crypto::hex_sha256(body, |value| Some(value) == digest)
    {
        return Err(s3_error!(AccessDenied, "replica repair evidence requires a signed body digest"));
    }
    Ok(())
}

fn decode_repair_evidence(data: &[u8]) -> S3Result<LegacyReplicaRepairEvidence> {
    let evidence: LegacyReplicaRepairEvidence =
        serde_json::from_slice(data).map_err(|_| s3_error!(InvalidRequest, "invalid replica repair evidence"))?;
    if !evidence.is_usable() {
        return Err(s3_error!(PreconditionFailed, "incomplete or conflicting replica repair evidence"));
    }
    Ok(evidence)
}

fn decode_replica_tag_repair(data: &[u8]) -> S3Result<ReplicaTagRepairRequest> {
    let repair: ReplicaTagRepairRequest =
        serde_json::from_slice(data).map_err(|_| s3_error!(InvalidRequest, "invalid replica tag repair request"))?;
    if repair.key.is_empty()
        || repair.key.len() > 1024
        || repair.version_id.is_nil()
        || repair.etag.trim_matches('"').is_empty()
        || repair.etag.len() > 256
        || repair.tagging_timestamp <= OffsetDateTime::UNIX_EPOCH
        || repair.tagging_timestamp > OffsetDateTime::now_utc()
        || !(1..=10).contains(&repair.tags.len())
    {
        return Err(s3_error!(InvalidRequest, "invalid replica tag repair fields"));
    }
    validate_tag_set_entries(&repair.tags).map_err(|reason| s3_error!(InvalidTag, "{reason}"))?;
    Ok(repair)
}

async fn confirm_replica_repair_destination(req: &AdminRequest, bucket: &str, expected: Option<Uuid>) -> S3Result<AdminResponse> {
    let expected = expected.ok_or_else(|| s3_error!(InvalidRequest, "destinationDeploymentId is required"))?;
    authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::S3Action(S3Action::GetBucketVersioningAction)],
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    verify_repair_deployment(expected, request_deployment_id(req), "destination")?;
    let mut headers = HeaderMap::new();
    let confirmed = HeaderValue::from_str(&expected.to_string()).map_err(|_| s3_error!(InternalError))?;
    headers.insert(REPLICA_REPAIR_DEPLOYMENT_HEADER, confirmed);
    Ok(AdminResponse::with_headers(StatusCode::NO_CONTENT, Body::empty(), headers))
}

fn check_destination_evidence(req: &AdminRequest, body: &[u8], expected: Option<Uuid>) -> S3Result<()> {
    let header = if expected.is_some() {
        REPLICA_REPAIR_GUARDED_DIGEST_HEADER
    } else {
        REPLICA_REPAIR_EVIDENCE_SHA256
    };
    check_signed_evidence_with_header(req.headers(), body, header)
}

fn destination_deployment(uri: &Uri) -> S3Result<Option<Uuid>> {
    let expected = expected_repair_deployment(uri, "destinationDeploymentId")?;
    if uri.path().starts_with("/rustfs/admin/peer/v5/") && expected.is_none() {
        return Err(s3_error!(InvalidRequest, "destinationDeploymentId is required"));
    }
    Ok(expected)
}

#[cfg(test)]
#[test]
fn peer_repair_requires_a_destination_for_both_actions() {
    let id = Uuid::new_v4();
    for action in ["tags", "metadata"] {
        let path = format!("/rustfs/admin/peer/v5/replicaRepair/{action}/destination");
        assert!(destination_deployment(&path.parse().unwrap()).is_err());
        assert!(destination_deployment(&format!("{path}?destinationDeploymentId={}", Uuid::nil()).parse().unwrap()).is_err());
        let uri = format!("{path}?destinationDeploymentId={id}").parse().unwrap();
        assert_eq!(destination_deployment(&uri).unwrap(), Some(id));
    }
}

struct ApplyReplicaTags;

#[async_trait::async_trait]
impl Operation for ApplyReplicaTags {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let expected = destination_deployment(req.uri())?;
        if query_value_exact(req.uri(), "verifyDestination").as_deref() == Some("true") {
            return confirm_replica_repair_destination(&req, bucket, expected).await;
        }
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "signature is required"))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let body = read_repair_body(&mut req).await?;
        check_destination_evidence(&req, &body, expected)?;
        let repair = decode_replica_tag_repair(&body)?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        let target = Destination::Tags {
            key: &repair.key,
            version: repair.version_id,
            tags: &repair.tags,
        };
        let destination = prepare_destination(&mut req, bucket, target, expected).await?;
        destination.apply_tags(bucket, repair).await
    }
}

struct ApplyAuditedReplicaMetadata;

#[async_trait::async_trait]
impl Operation for ApplyAuditedReplicaMetadata {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let expected = destination_deployment(req.uri())?;
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "signature is required"))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let body = read_repair_body(&mut req).await?;
        check_destination_evidence(&req, &body, expected)?;
        let evidence = decode_repair_evidence(&body)?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });

        let destination = prepare_destination(&mut req, bucket, Destination::Metadata(&evidence), expected).await?;
        destination.apply_metadata(bucket, evidence).await
    }
}

#[derive(Clone, Copy)]
enum Destination<'a> {
    Tags {
        key: &'a str,
        version: Uuid,
        tags: &'a [PersistedTag],
    },
    Metadata(&'a LegacyReplicaRepairEvidence),
}

struct AuthorizedDestination {
    store: Arc<ECStore>,
    opts: StorageObjectOptions,
}

// Both protocols check the final destination and the exact selected version.
// Only the audited operation requires admin:RepairReplicationMetadata.
async fn prepare_destination(
    req: &mut AdminRequest,
    bucket: &str,
    destination: Destination<'_>,
    expected: Option<Uuid>,
) -> S3Result<AuthorizedDestination> {
    let (key, version, tags) = match destination {
        Destination::Tags { key, version, tags } => (key, version, Some(tags)),
        Destination::Metadata(evidence) => {
            let tags = match &evidence.repair {
                AuditedReplicaRepairKind::Tags { .. } => Some(evidence.source.tags.as_slice()),
                AuditedReplicaRepairKind::Crc32 { .. } => None,
            };
            (evidence.key.as_str(), evidence.target.version_id, tags)
        }
    };
    crate::storage::storage_api::access_consumer::check_object_args(bucket, key).map_err(ApiError::from)?;
    if let Destination::Metadata(evidence) = destination {
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::RepairReplicationMetadata)],
            AdminResourceScope::bucket_object(bucket, key),
        )
        .await?;
        if evidence.target.bucket != bucket {
            return Err(s3_error!(PreconditionFailed, "replica evidence does not match the target bucket"));
        }
    }
    let server = req
        .envelope()
        .server_context()
        .cloned()
        .ok_or_else(|| s3_error!(ServiceUnavailable, "server context is unavailable"))?;
    let version_id = version.to_string();
    if let Some(tags) = tags {
        let requested_tags = RequestedObjectTags(
            tags.iter()
                .filter_map(|tag| Some((tag.key.clone()?, tag.value.clone()?)))
                .collect(),
        );
        authorize_replica_tag_repair(req.envelope_mut(), &server, bucket, key, &version_id, requested_tags).await?;
    } else {
        authorize_replica_checksum_repair(req.envelope_mut(), &server, bucket, key, &version_id).await?;
    }
    if let Some(expected) = expected {
        verify_repair_deployment(expected, request_deployment_id(req), "destination")?;
    }
    let store =
        object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable, "object store is unavailable"))?;
    reject_veeam_sosapi_mutation(|| Some(store.clone()), bucket, key).await?;
    validate_table_catalog_object_mutation(bucket, key).await?;
    let mut opts = crate::storage::options::get_opts(bucket, key, Some(version_id), None, &HeaderMap::new())
        .await
        .map_err(ApiError::from)?;
    apply_bucket_generation_guard(req.envelope(), bucket, &mut opts)?;
    if let Destination::Metadata(evidence) = destination
        && opts.expected_bucket_incarnation_id != Some(evidence.target.bucket_incarnation_id)
    {
        return Err(s3_error!(
            PreconditionFailed,
            "replica evidence does not match the target bucket incarnation"
        ));
    }
    Ok(AuthorizedDestination { store, opts })
}

impl AuthorizedDestination {
    async fn apply_tags(mut self, bucket: &str, repair: ReplicaTagRepairRequest) -> S3Result<AdminResponse> {
        self.opts.replication_request = true;
        self.opts.replication_tagging_timestamp = Some(repair.tagging_timestamp);
        self.opts.replica_tag_repair = Some(ReplicaTagRepairCondition {
            version_id: repair.version_id,
            etag: repair.etag,
        });
        let info = self
            .store
            .put_object_tags(bucket, &repair.key, &encode_stored_tags(repair.tags), &self.opts)
            .await
            .map_err(ApiError::from)?;
        repair_response(bucket, &repair.key, repair.version_id, info.version_id)
    }

    async fn apply_metadata(mut self, bucket: &str, evidence: LegacyReplicaRepairEvidence) -> S3Result<AdminResponse> {
        let evidence = Arc::new(evidence);
        self.opts.audited_replica_repair = Some(Arc::clone(&evidence));
        let info = self
            .store
            .put_object_metadata(bucket, &evidence.key, &self.opts)
            .await
            .map_err(ApiError::from)?;
        repair_response(bucket, &evidence.key, evidence.target.version_id, info.version_id)
    }
}

fn repair_response(bucket: &str, key: &str, expected: Uuid, version: Option<Uuid>) -> S3Result<AdminResponse> {
    if version != Some(expected) {
        return Err(s3_error!(InternalError, "replica repair returned an unexpected version"));
    }
    rustfs_scanner::record_dirty_usage_object_from_producer(
        bucket,
        key,
        rustfs_scanner::SegmentInvalidationProducerIdentity::ObjectMetadata,
    );
    let mut headers = HeaderMap::new();
    let value = HeaderValue::from_str(&expected.to_string()).map_err(|_| s3_error!(InternalError, "invalid version response"))?;
    headers.insert("x-amz-version-id", value);
    Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), headers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;

    #[test]
    fn replica_repair_media_requires_an_exact_guarded_selection() {
        let binding = format!("bucket=source&key=a%2B%20%25%2Fb&sourceDeploymentId={}", Uuid::from_u128(17));
        let select = format!("{binding}&arn=target&sourceVersionId={}", Uuid::from_u128(21));
        let verify = format!("{binding}&verifySource=true");
        let uri = |raw: &str| format!("{REPLICA_REPAIR_MEDIA_PATH}?{raw}").parse::<Uri>().unwrap();
        assert!(validate_media_query(&uri(&select), false).is_ok());
        assert_eq!(required_query(&uri(&select), "key").unwrap(), "a+ %/b");
        assert!(validate_media_query(&uri(&verify), true).is_ok());
        assert!(validate_media_query(&uri(&verify), false).is_err());
        assert!(validate_media_query(&uri(&select), true).is_err());
        for query in [
            select.replace("sourceVersionId", "versionId"),
            select.replace("sourceDeploymentId", "deploymentId"),
            select.replace("arn=target", "key=other"),
            select.replace("arn=target", "arn="),
            select.replace("%2B", "%FF"),
            format!("{select}&%6Bey=other"),
            format!("{select}&verifySource=true"),
        ] {
            assert!(validate_media_query(&uri(&query), false).is_err());
        }
    }

    #[tokio::test]
    async fn replica_repair_media_does_not_accept_unguarded_v3_requests() {
        let uri = format!(
            "{REPLICA_REPAIR_MEDIA_PATH}?bucket=source&key=object&arn=target&versionId={}",
            Uuid::from_u128(21)
        );
        let get = TestRequest::new(Method::GET, uri.as_str()).build();
        let post = TestRequest::new(Method::POST, uri.as_str()).build();
        for result in [
            PreviewLegacyReplicaMetadata.call(get, Params::new()).await,
            RepairLegacyReplicaMetadata.call(post, Params::new()).await,
        ] {
            assert!(matches!(result, Err(error) if error.code() == &rustfs_s3_types::S3ErrorCode::InvalidArgument));
        }
    }

    #[test]
    fn guarded_legacy_repairs_require_an_unambiguous_deployment_and_version() {
        let deployment = Uuid::from_u128(17);
        let version = Uuid::from_u128(21);
        let legacy: Uri = format!("/?versionId={version}").parse().expect("legacy query");
        assert_eq!(expected_source_deployment(&legacy).expect("unbound"), None);
        assert_eq!(legacy_replica_version(&legacy, false).expect("legacy version"), version);

        let guarded: Uri = format!("/?sourceDeploymentId={deployment}&sourceVersionId={version}")
            .parse()
            .expect("guarded query");
        assert_eq!(expected_source_deployment(&guarded).expect("bound"), Some(deployment));
        assert_eq!(legacy_replica_version(&guarded, true).expect("guarded version"), version);
        assert!(required_query(&guarded, "versionId").is_err());
        for query in [
            format!("/?sourceDeploymentId={deployment}&versionId={version}"),
            format!("/?sourceDeploymentId={deployment}&sourceVersionId={version}&sourceVersionId={version}"),
            format!("/?sourceDeploymentId={deployment}&sourceVersionId={version}&versionId={version}"),
        ] {
            assert!(legacy_replica_version(&query.parse().expect("invalid combination query"), true).is_err());
        }
        let duplicate: Uri = format!("/?sourceDeploymentId={deployment}&sourceDeploymentId={deployment}")
            .parse()
            .expect("duplicate deployment query");
        assert!(expected_source_deployment(&duplicate).is_err());
        assert!(verify_source_deployment(deployment, Some(deployment.to_string())).is_ok());
        assert!(matches!(
            verify_source_deployment(deployment, Some(version.to_string())),
            Err(error) if error.code() == &rustfs_s3_types::S3ErrorCode::PreconditionFailed
        ));
        assert!(verify_source_deployment(deployment, None).is_err());
    }

    #[tokio::test]
    async fn replica_source_binding_rejects_unsigned_requests() {
        let req = TestRequest::new(
            Method::GET,
            "/?bucket=source&key=object&verifySource=true&sourceDeploymentId=00000000-0000-0000-0000-000000000011",
        )
        .build();
        let result = PreviewLegacyReplicaMetadata.call(req, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &rustfs_s3_types::S3ErrorCode::InvalidRequest));
    }

    #[tokio::test]
    async fn replica_tag_repair_receiver_rejects_unsigned_requests() {
        let mut router = matchit::Router::new();
        router.insert("/{bucket}", ()).expect("register bucket parameter");
        let params = router.at("/destination").expect("match a destination").params;
        let req = TestRequest::new(Method::POST, "/rustfs/admin/v3/replication/replica-tags/destination").build();
        let result = ApplyReplicaTags.call(req, params).await;
        assert!(matches!(result, Err(error) if error.code() == &rustfs_s3_types::S3ErrorCode::AccessDenied));
    }

    #[tokio::test]
    async fn audited_replica_receiver_rejects_unsigned_requests() {
        let mut router = matchit::Router::new();
        router.insert("/{bucket}", ()).expect("register bucket parameter");
        let params = router.at("/destination").expect("match a destination").params;
        let req = TestRequest::new(Method::POST, "/rustfs/admin/v3/replication/replica-metadata/destination").build();
        let result = ApplyAuditedReplicaMetadata.call(req, params).await;
        assert!(matches!(result, Err(error) if error.code() == &rustfs_s3_types::S3ErrorCode::AccessDenied));
    }

    #[test]
    fn guarded_replica_destination_requires_its_own_signed_digest() {
        let deployment = Uuid::from_u128(5);
        let uri: Uri = format!("/?destinationDeploymentId={deployment}")
            .parse()
            .expect("destination query");
        assert_eq!(expected_repair_deployment(&uri, "destinationDeploymentId").unwrap(), Some(deployment));
        let body = b"exact replica repair evidence";
        let digest = rustfs_utils::crypto::hex_sha256(body, str::to_owned);
        let request = TestRequest::new(Method::POST, uri)
            .header(REPLICA_REPAIR_GUARDED_DIGEST_HEADER, &digest)
            .header(
                "authorization",
                &format!(
                    "AWS4-HMAC-SHA256 Credential=test/20261207/us-east-1/s3/aws4_request, SignedHeaders=host;{REPLICA_REPAIR_GUARDED_DIGEST_HEADER}, Signature={}",
                    "0".repeat(64)
                )
            )
            .build();
        assert!(check_destination_evidence(&request, body, Some(deployment)).is_ok());
        assert!(check_destination_evidence(&request, body, None).is_err());
        assert!(check_destination_evidence(&request, b"other evidence", Some(deployment)).is_err());
    }

    #[test]
    fn audit_evidence_digest_must_be_covered_and_match_full_body() {
        let mut headers = HeaderMap::new();
        let body = br#"{"key":"original"}"#;
        let digest = rustfs_utils::crypto::hex_sha256(body, str::to_owned);
        headers.insert(REPLICA_REPAIR_EVIDENCE_SHA256, HeaderValue::from_str(&digest).expect("hex digest header"));
        let authorization = |names: &str| {
            HeaderValue::from_str(&format!(
                "AWS4-HMAC-SHA256 Credential=test/20261207/us-east-1/s3/aws4_request, SignedHeaders={names}, Signature={}",
                "0".repeat(64),
            ))
            .expect("SigV4 header shape")
        };
        headers.insert(http::header::AUTHORIZATION, authorization("host;x-amz-date"));
        assert!(check_signed_evidence(&headers, body).is_err());
        headers.insert(
            http::header::AUTHORIZATION,
            authorization("host;x-amz-date;x-rustfs-replication-evidence-sha256"),
        );
        assert!(check_signed_evidence(&headers, body).is_ok());
        assert!(check_signed_evidence(&headers, br#"{"key":"changed"}"#).is_err());
        headers.append(
            REPLICA_REPAIR_EVIDENCE_SHA256,
            HeaderValue::from_str(&digest).expect("duplicate digest header"),
        );
        assert!(check_signed_evidence(&headers, body).is_err());
    }

    proptest! {
        #[test]
        fn replica_repair_media_binds_the_exact_key(key in ".{1,128}") {
            let query = url::form_urlencoded::Serializer::new(String::new()).append_pair("key", &key).finish();
            let raw = format!("{REPLICA_REPAIR_MEDIA_PATH}?bucket=source&{query}&arn=target&sourceDeploymentId={}&sourceVersionId={}",
                Uuid::from_u128(17), Uuid::from_u128(21));
            let uri: Uri = raw.parse().unwrap();
            prop_assert!(validate_media_query(&uri, false).is_ok());
            prop_assert_eq!(required_query(&uri, "key").unwrap(), key);
            let repeated: Uri = format!("{raw}&{query}").parse().unwrap();
            prop_assert!(validate_media_query(&repeated, false).is_err());
        }

        #[test]
        fn replica_tag_repair_decoder_checks_untrusted_fields(input in proptest::collection::vec(any::<u8>(), 0..4096)) {
            if let Ok(request) = decode_replica_tag_repair(&input) {
                prop_assert!(!request.version_id.is_nil());
                prop_assert!((1..=10).contains(&request.tags.len()));
                prop_assert!(validate_tag_set_entries(&request.tags).is_ok());
                prop_assert!(request.tagging_timestamp > OffsetDateTime::UNIX_EPOCH);
            }
        }
        #[test]
        fn audited_replica_decoder_rejects_unproved_identity(input in proptest::collection::vec(any::<u8>(), 0..4096)) {
            if let Ok(evidence) = decode_repair_evidence(&input) {
                prop_assert!(evidence.is_usable());
                prop_assert!(!evidence.source.version_id.is_nil());
                prop_assert!(!evidence.target.version_id.is_nil());
                prop_assert_eq!(&evidence.target_receipt_id, &evidence.source_target_receipt_id);
                prop_assert_eq!(evidence.target_receipt_id, evidence.target_last_category_write_id);
            }
        }
    }

    #[test]
    fn replica_tag_repair_decoder_refuses_duplicates_and_unknown_fields() {
        let mut payload = serde_json::json!({
            "key": "key",
            "version_id": "26ccc912-40d3-4285-8803-79d05a749b9d",
            "etag": "\"0123456789abcdef\"",
            "tagging_timestamp": "1970-01-02T00:00:00Z",
            "tags": [{"key": "repaired", "value": "yes"}],
        });
        let request = decode_replica_tag_repair(&serde_json::to_vec(&payload).expect("encode valid payload"))
            .expect("decode valid replica tags");
        assert_eq!(serde_json::to_value(&request).expect("serialize replica tags"), payload);
        payload["tags"][0]["force"] = serde_json::json!(true);
        assert!(decode_replica_tag_repair(&serde_json::to_vec(&payload).expect("encode invalid tag")).is_err());
        payload["tags"] = serde_json::json!([{"key": "duplicate", "value": "one"}, {"key": "duplicate", "value": "two"}]);
        assert!(decode_replica_tag_repair(&serde_json::to_vec(&payload).unwrap()).is_err());
        payload["tags"] = serde_json::json!([{"key": "repaired", "value": "yes"}]);
        payload["force"] = serde_json::json!(true);
        assert!(decode_replica_tag_repair(&serde_json::to_vec(&payload).unwrap()).is_err());
    }
}
