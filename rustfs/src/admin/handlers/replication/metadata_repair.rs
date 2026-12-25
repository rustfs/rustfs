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

use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context, authorize_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{app_context_from_envelope, current_region, object_store_from_envelope};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::replication::{
    AuditedReplicaRepairKind, LegacyReplicaRepairEvidence, REPLICA_REPAIR_EVIDENCE_SHA256, ReplicaTagRepairRequest,
    inspect_legacy_replica_metadata,
};
use crate::admin::utils::{owned_empty_response, owned_json_response, query_value_exact, query_values_exact};
use crate::app::object::shared::{reject_veeam_sosapi_mutation, validate_table_catalog_object_mutation};
use crate::app::storage_api::object_meta_usecase::{encode_stored_tags, validate_tag_set_entries};
use crate::error::ApiError;
use crate::storage::access_owned::object_meta::{
    RequestedObjectTags, authorize_replica_checksum_repair, authorize_replica_tag_repair,
};
use crate::storage::authorization::apply_bucket_generation_guard;
use crate::storage::storage_api::contract::object::ObjectOperations as _;
use crate::storage::storage_api::ecstore_object::ReplicaTagRepairCondition;
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Result, s3_error};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

const LEGACY_REPLICA_METADATA_PATH: &str = "/rustfs/admin/v3/replication/legacy-metadata";

pub(super) fn register_routes(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(Method::GET, LEGACY_REPLICA_METADATA_PATH, AdminOperation(&PreviewLegacyReplicaMetadata))?;
    router.insert(Method::POST, LEGACY_REPLICA_METADATA_PATH, AdminOperation(&RepairLegacyReplicaMetadata))?;
    router.insert(
        Method::POST,
        "/rustfs/admin/v3/replication/replica-tags/{bucket}",
        AdminOperation(&ApplyReplicaTags),
    )?;
    router.insert(
        Method::POST,
        "/rustfs/admin/v3/replication/replica-metadata/{bucket}",
        AdminOperation(&ApplyAuditedReplicaMetadata),
    )
}

fn required_query(uri: &Uri, name: &str) -> S3Result<String> {
    query_value_exact(uri, name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| s3_error!(InvalidRequest, "{name} is required"))
}

fn expected_source_deployment(uri: &Uri) -> S3Result<Option<Uuid>> {
    match query_values_exact(uri, "sourceDeploymentId").as_slice() {
        [] => Ok(None),
        [value] => Uuid::parse_str(value)
            .ok()
            .filter(|id| !id.is_nil())
            .map(Some)
            .ok_or_else(|| s3_error!(InvalidRequest, "sourceDeploymentId must be a non-null UUID")),
        _ => Err(s3_error!(InvalidRequest, "sourceDeploymentId must occur once")),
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
    let id = actual
        .and_then(|value| Uuid::parse_str(&value).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| s3_error!(ServiceUnavailable, "source deployment ID is unavailable"))?;
    if expected != id {
        return Err(s3_error!(PreconditionFailed, "source deployment ID does not match"));
    }
    Ok(())
}

fn request_deployment_id(req: &AdminRequest) -> Option<String> {
    app_context_from_envelope(req.envelope()).and_then(|context| context.deployment_id().get())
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
        let report = inspect_legacy_replica_metadata(store, &self.bucket, &self.key, self.version, &self.arn, apply, evidence)
            .await
            .map_err(ApiError::from)?;
        owned_json_response(StatusCode::OK, &report)
    }
}

struct PreviewLegacyReplicaMetadata;

#[async_trait::async_trait]
impl Operation for PreviewLegacyReplicaMetadata {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if query_value_exact(req.uri(), "verifySource").as_deref() == Some("true") {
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
        let query = LegacyReplicaQuery::authorize(&req, AdminAction::RepairReplicationMetadata).await?;
        let body = read_repair_body(&mut req).await?;
        let evidence = if body.is_empty() {
            None
        } else {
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
    let digest_headers = headers.get_all(REPLICA_REPAIR_EVIDENCE_SHA256);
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
        || !authorization
            .is_some_and(|auth| auth.algorithm() == "AWS4-HMAC-SHA256" && auth.covers_header(REPLICA_REPAIR_EVIDENCE_SHA256))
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

struct ApplyReplicaTags;

#[async_trait::async_trait]
impl Operation for ApplyReplicaTags {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "signature is required"))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let server = req
            .envelope()
            .server_context()
            .cloned()
            .ok_or_else(|| s3_error!(ServiceUnavailable, "server context is unavailable"))?;
        let body = read_repair_body(&mut req).await?;
        check_signed_evidence(req.headers(), &body)?;
        let repair = decode_replica_tag_repair(&body)?;
        crate::storage::storage_api::access_consumer::check_object_args(bucket, &repair.key).map_err(ApiError::from)?;
        let version_id = repair.version_id.to_string();
        let requested_tags = RequestedObjectTags(
            repair
                .tags
                .iter()
                .filter_map(|tag| Some((tag.key.clone()?, tag.value.clone()?)))
                .collect(),
        );
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        authorize_replica_tag_repair(req.envelope_mut(), &server, bucket, &repair.key, &version_id, requested_tags).await?;

        let store = object_store_from_envelope(req.envelope())
            .ok_or_else(|| s3_error!(ServiceUnavailable, "object store is unavailable"))?;
        reject_veeam_sosapi_mutation(|| Some(store.clone()), bucket, &repair.key).await?;
        validate_table_catalog_object_mutation(bucket, &repair.key).await?;
        let mut opts = crate::storage::options::get_opts(bucket, &repair.key, Some(version_id), None, &HeaderMap::new())
            .await
            .map_err(ApiError::from)?;
        apply_bucket_generation_guard(req.envelope(), bucket, &mut opts)?;
        opts.replication_request = true;
        opts.replication_tagging_timestamp = Some(repair.tagging_timestamp);
        opts.replica_tag_repair = Some(ReplicaTagRepairCondition {
            version_id: repair.version_id,
            etag: repair.etag,
        });
        let info = store
            .put_object_tags(bucket, &repair.key, &encode_stored_tags(repair.tags), &opts)
            .await
            .map_err(ApiError::from)?;
        repair_response(bucket, &repair.key, repair.version_id, info.version_id)
    }
}

struct ApplyAuditedReplicaMetadata;

#[async_trait::async_trait]
impl Operation for ApplyAuditedReplicaMetadata {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "signature is required"))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let body = read_repair_body(&mut req).await?;
        check_signed_evidence(req.headers(), &body)?;
        let evidence = decode_repair_evidence(&body)?;
        let key = &evidence.key;
        crate::storage::storage_api::access_consumer::check_object_args(bucket, key).map_err(ApiError::from)?;
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::RepairReplicationMetadata)],
            AdminResourceScope::bucket_object(bucket, key),
        )
        .await?;
        if evidence.target.bucket != bucket {
            return Err(s3_error!(PreconditionFailed, "replica evidence does not match the target bucket"));
        }
        let server = req
            .envelope()
            .server_context()
            .cloned()
            .ok_or_else(|| s3_error!(ServiceUnavailable, "server context is unavailable"))?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        let version = evidence.target.version_id;
        let version_id = version.to_string();
        match &evidence.repair {
            AuditedReplicaRepairKind::Tags { .. } => {
                let requested_tags = RequestedObjectTags(
                    evidence
                        .source
                        .tags
                        .iter()
                        .filter_map(|tag| Some((tag.key.clone()?, tag.value.clone()?)))
                        .collect(),
                );
                authorize_replica_tag_repair(req.envelope_mut(), &server, bucket, key, &version_id, requested_tags).await?;
            }
            AuditedReplicaRepairKind::Crc32 { .. } => {
                authorize_replica_checksum_repair(req.envelope_mut(), &server, bucket, key, &version_id).await?;
            }
        }

        let store = object_store_from_envelope(req.envelope())
            .ok_or_else(|| s3_error!(ServiceUnavailable, "object store is unavailable"))?;
        reject_veeam_sosapi_mutation(|| Some(store.clone()), bucket, key).await?;
        validate_table_catalog_object_mutation(bucket, key).await?;
        let mut opts = crate::storage::options::get_opts(bucket, key, Some(version_id), None, &HeaderMap::new())
            .await
            .map_err(ApiError::from)?;
        apply_bucket_generation_guard(req.envelope(), bucket, &mut opts)?;
        if opts.expected_bucket_incarnation_id != Some(evidence.target.bucket_incarnation_id) {
            return Err(s3_error!(
                PreconditionFailed,
                "replica evidence does not match the target bucket incarnation"
            ));
        }
        let evidence = Arc::new(evidence);
        opts.audited_replica_repair = Some(Arc::clone(&evidence));
        let info = store
            .put_object_metadata(bucket, &evidence.key, &opts)
            .await
            .map_err(ApiError::from)?;
        repair_response(bucket, &evidence.key, version, info.version_id)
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
