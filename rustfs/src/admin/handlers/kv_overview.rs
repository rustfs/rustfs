// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! KV placement and an independently authorized, bounded sample of entry metadata.

use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_object_store_handle, current_region, object_store_from_envelope};
use crate::admin::storage_api::bucket::{
    metadata_sys::{BucketEngineSnapshot, read_scoped_engine_snapshot},
    utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::error::StorageError;
use crate::bucket_engine::{BoundBucket, dispatch};
use crate::storage::authorization::authorize_bucket_request;
use crate::storage::req_info::ReqInfo;
use http::StatusCode;
use matchit::Params;
use rustfs_bucket_engine::{BucketEngineBinding, EngineObjectInfo, ListQuery};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) struct GetKvOverviewV5Handler;

const SAMPLE_SIZE: usize = 4;

fn include_sample(query: Option<&str>) -> S3Result<bool> {
    match query {
        None | Some("" | "includeSample=false") => Ok(false),
        Some("includeSample=true") => Ok(true),
        _ => Err(s3_error!(InvalidArgument, "invalid KV overview query")),
    }
}

pub(super) fn binding_etag(bucket: &str, snapshot: &BucketEngineSnapshot) -> String {
    let mut hash = Sha256::new();
    hash.update(bucket.as_bytes());
    hash.update(snapshot.bucket_incarnation.as_bytes());
    hash.update(snapshot.updated_at.unix_timestamp_nanos().to_be_bytes());
    hash.update(&snapshot.binding);
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

pub(super) fn verify_binding(bucket: &str, snapshot: &BucketEngineSnapshot, bound: &BoundBucket) -> S3Result<()> {
    let binding =
        BucketEngineBinding::from_slice(&snapshot.binding).map_err(|_| s3_error!(ServiceUnavailable, "KV binding unreadable"))?;
    if bound.context.bucket != bucket
        || bound.context.incarnation != snapshot.bucket_incarnation.as_u128()
        || bound.context.binding != binding
    {
        return Err(s3_error!(ServiceUnavailable, "KV binding changed"));
    }
    Ok(())
}

#[cfg(feature = "bucket-engines")]
fn placement(bound: &BoundBucket) -> S3Result<Value> {
    use crate::bucket_engine::EngineRegistry;
    use crate::kvcache_engine::{KV_CACHE_ENGINE, placement_reply};
    if bound.context.binding.engine.as_str() != KV_CACHE_ENGINE {
        return Err(s3_error!(InvalidArgument, "bucket has no KV binding"));
    }
    let environment = EngineRegistry::global()
        .environment()
        .ok_or_else(|| s3_error!(ServiceUnavailable, "KV placement unavailable"))?;
    let view = placement_reply(&environment.placement());
    if view.nodes.is_empty() || view.nodes.iter().any(|n| n.drives == 0) {
        return Err(s3_error!(ServiceUnavailable, "KV placement unavailable"));
    }
    // The native placement includes local liveness observations. Only the
    // membership fields participate in the portable placement contract.
    let nodes: Vec<_> = view
        .nodes
        .iter()
        .map(|n| json!({"node": n.node, "drives": n.drives}))
        .collect();
    Ok(json!({"version": view.version.to_string(), "hash": view.hash, "replicas": view.replicas, "nodes": nodes}))
}

#[cfg(not(feature = "bucket-engines"))]
fn placement(_bound: &BoundBucket) -> S3Result<Value> {
    Err(s3_error!(ServiceUnavailable, "KV support unavailable"))
}

pub(super) fn sample_entry(object: EngineObjectInfo) -> S3Result<Value> {
    let modified = jiff::Timestamp::from_second(object.last_modified_unix_secs)
        .map_err(|_| s3_error!(ServiceUnavailable, "KV sample time unavailable"))?;
    Ok(json!({
        "key": object.key,
        "sizeBytes": object.size.to_string(),
        "etag": object.etag,
        "lastModified": modified
    }))
}

async fn sample(req: &AdminRequest, bound: &BoundBucket) -> S3Result<Vec<Value>> {
    let mut listing = req.envelope().fork_for_authorization();
    // Conditions such as s3:prefix and s3:max-keys must see the actual listing
    // rather than the outer includeSample query. Preserve the signed request.
    *listing.uri_mut() = format!("/{}?list-type=2&prefix=&max-keys={SAMPLE_SIZE}", bound.context.bucket)
        .parse()
        .map_err(|_| s3_error!(InvalidBucketName))?;
    authorize_bucket_request(&mut listing, &bound.context.bucket, Action::S3Action(S3Action::ListBucketAction)).await?;
    let query = ListQuery {
        prefix: "",
        delimiter: None,
        start_after: None,
        max_keys: SAMPLE_SIZE,
    };
    let page = dispatch::list_page(bound, &query).await?;
    page.objects.into_iter().take(SAMPLE_SIZE).map(sample_entry).collect()
}

#[async_trait::async_trait]
impl Operation for GetKvOverviewV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let with_sample = include_sample(req.uri().query())?;
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        // Pin the attached engine across the S3 policy decision. Do not reveal
        // the presence of an engine, or its errors, until that decision succeeds.
        let attached = dispatch::bound_bucket(bucket);
        authorize_bucket_request(req.envelope_mut(), bucket, Action::S3Action(S3Action::GetObjectAction)).await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        // The registry is process-wide. An embedded store cannot use a binding
        // attached for a different store, even if their bucket names match.
        if current_object_store_handle().is_none_or(|active| !Arc::ptr_eq(&active, &store)) {
            return Err(s3_error!(ServiceUnavailable, "KV registry unavailable"));
        }
        let snapshot = read_scoped_engine_snapshot(&store, bucket)
            .await
            .map_err(|err| match err {
                StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
                _ => s3_error!(ServiceUnavailable, "KV binding unavailable"),
            })?
            .ok_or_else(|| s3_error!(InvalidArgument, "bucket has no KV binding"))?;
        let bound = attached?.ok_or_else(|| s3_error!(ServiceUnavailable, "KV binding not attached"))?;
        verify_binding(bucket, &snapshot, &bound)?;
        let mut result = json!({
            "name": format!("buckets/{bucket}/kvOverview"),
            "bindingEtag": binding_etag(bucket, &snapshot),
            "placement": placement(&bound)?,
        });
        if with_sample {
            match sample(&req, &bound).await {
                Ok(entries) => {
                    result["sampleState"] = "AVAILABLE".into();
                    result["sample"] = Value::Array(entries);
                }
                Err(err) if err.code() == &S3ErrorCode::AccessDenied => result["sampleState"] = "PERMISSION_DENIED".into(),
                Err(_) => result["sampleState"] = "UNAVAILABLE".into(),
            }
        }
        if dispatch::bound_bucket(bucket)?.is_none_or(|now| !Arc::ptr_eq(&now, &bound)) {
            return Err(s3_error!(ServiceUnavailable, "KV binding changed"));
        }
        Ok(AdminResponse::new(StatusCode::OK, result.to_string().into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn only_one_explicit_true_requests_the_sample(extra in ".{0,128}") {
            let appended = format!("includeSample=true&{extra}");
            let prepended = format!("{extra}&includeSample=false");
            prop_assert!(include_sample(Some(&appended)).is_err());
            prop_assert!(include_sample(Some(&prepended)).is_err());
            let expected = match extra.as_str() {
                "" | "includeSample=false" => Some(false),
                "includeSample=true" => Some(true),
                _ => None,
            };
            prop_assert_eq!(include_sample(Some(&extra)).ok(), expected);
        }
    }
}
