// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Empty-only deletion of the bucket incarnation shown by ListBucketSummaries.

use super::admin_v5::{etag_mismatch, valid_etag};
use super::bucket_settings_v5::authenticate_settings_request;
use super::bucket_summaries_v5::bucket_etag;
use super::mutation_receipt_v5::{Admission, Request};
use super::pagination_v5::parse_query;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::DefaultBucketUsecase;
use crate::storage::authorization::{
    authorize_bucket_config_mutation, authorize_bucket_request, bucket_config_mutation_incarnation,
};
use http::{HeaderMap, StatusCode};
use matchit::Params;
use rustfs_gateway_types::{BucketName, dto::DeleteBucketInput};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::json;

pub(super) struct DeleteBucketV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteQuery {
    etag: String,
    request_id: Option<String>,
}

fn deletion_query(query: Option<&str>, headers: &HeaderMap, empty: bool) -> S3Result<DeleteQuery> {
    let query: DeleteQuery = parse_query(query)?;
    if !empty
        || !valid_etag(&query.etag)
        || headers.contains_key("x-rustfs-force-delete")
        || headers.contains_key("x-minio-force-delete")
    {
        return Err(s3_error!(InvalidArgument));
    }
    super::upload_v5::request_id(query.request_id.as_deref())?;
    Ok(query)
}

#[async_trait::async_trait]
impl Operation for DeleteBucketV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
            return Err(s3_error!(NoSuchBucket));
        }
        let query = deletion_query(req.uri().query(), req.headers(), req.body_is_known_empty())?;
        let store = authenticate_settings_request(&mut req).await?;
        let action = Action::S3Action(S3Action::DeleteBucketAction);
        let server = req
            .envelope()
            .server_context()
            .cloned()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        // A legacy bucket may need identity initialization. Check access before
        // capturing it and bind the repeated decision to that incarnation.
        authorize_bucket_request(req.envelope_mut(), bucket, action).await?;
        // The listed etag already binds the deployment, bucket and incarnation.
        // A committed deletion no longer has a bucket snapshot to load.
        let receipt = Request::new(&req, "DeleteBucket", query.request_id.as_deref(), &(bucket, &query.etag))?;
        if let Some(value) = receipt.lookup(&store).await? {
            return owned_json_response(StatusCode::OK, &value);
        }
        authorize_bucket_config_mutation(&server, req.envelope_mut(), bucket, action).await?;
        let incarnation =
            bucket_config_mutation_incarnation(req.envelope(), bucket)?.ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if incarnation.is_nil() || bucket_etag(store.id, bucket, incarnation) != query.etag {
            return Err(etag_mismatch());
        }
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let input = DeleteBucketInput {
            bucket: BucketName::new(bucket).map_err(|_| s3_error!(InvalidBucketName))?,
            ..Default::default()
        };
        let permit = match receipt.begin(&store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(value) => return owned_json_response(StatusCode::OK, &value),
        };
        DefaultBucketUsecase::with_context(Some(context))
            .execute_delete_bucket(req.into_envelope(), input)
            .await
            .map_err(|err| {
                if err.code() == &S3ErrorCode::PreconditionFailed {
                    etag_mismatch()
                } else {
                    err
                }
            })?;
        let result = json!({});
        permit.finish(&result).await?;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use uuid::Uuid;

    #[test]
    fn delete_bucket_uses_the_listed_incarnation_and_accepts_only_one_canonical_request_id() {
        let deployment = Uuid::new_v4();
        let incarnation = Uuid::new_v4();
        let etag = bucket_etag(deployment, "sample", incarnation);
        let query = format!("etag=%22{}%22", etag.trim_matches('"'));
        let mut headers = HeaderMap::new();
        assert_eq!(deletion_query(Some(&query), &headers, true).unwrap().etag, etag);
        let id = Uuid::new_v4().to_string();
        let bound = format!("{query}&requestId={id}");
        assert_eq!(deletion_query(Some(&bound), &headers, true).unwrap().request_id, Some(id.clone()));
        assert!(deletion_query(Some(&format!("{bound}&requestId={id}")), &headers, true).is_err());
        assert_ne!(etag, bucket_etag(deployment, "sample", Uuid::new_v4()));
        assert_ne!(etag, bucket_etag(deployment, "another", incarnation));
        assert_ne!(etag, bucket_etag(Uuid::new_v4(), "sample", incarnation));
        assert!(deletion_query(Some(&query), &headers, false).is_err());
        assert!(deletion_query(None, &headers, true).is_err());
        for extra in ["etag=other", "force=true", "requestId=unbound", "recursive=true"] {
            assert!(deletion_query(Some(&format!("{query}&{extra}")), &headers, true).is_err());
        }
        for name in ["x-minio-force-delete", "x-rustfs-force-delete"] {
            headers.insert(name, "true".parse().unwrap());
            assert!(deletion_query(Some(&query), &headers, true).is_err());
            headers.clear();
        }
    }

    proptest! {
        #[test]
        fn delete_bucket_rejects_unknown_query_selectors(name in "[a-zA-Z]{1,30}") {
            let tag = bucket_etag(Uuid::nil(), "sample", Uuid::nil());
            let query = format!("etag={tag}&{name}=test");
            prop_assert!(deletion_query(Some(&query), &HeaderMap::new(), true).is_err());
        }
    }
}
