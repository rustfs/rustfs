// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Explicit verification reads one KV entry on its owner. Never return the value.

use super::admin_v5::read_json_body;
use super::kv_overview::{binding_etag, verify_binding};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_object_store_handle, current_region, object_store_from_envelope};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::bucket::{metadata_sys::read_scoped_engine_snapshot, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::bucket_engine::{BoundBucket, dispatch};
use crate::storage::authorization::authorize_object_request;
use http::StatusCode;
use matchit::Params;
use rustfs_bucket_engine::ReadVerification;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, SUFFIX_SOURCE_REPLICATION_CHECK, get_header};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

pub(super) struct VerifyKvEntryReadV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Verify {
    key: String,
    binding_etag: String,
}

impl Verify {
    fn validate(&self) -> S3Result<()> {
        let etag = self.binding_etag.strip_prefix('"').and_then(|s| s.strip_suffix('"'));
        if self.key.is_empty()
            || self.key.len() > 1024
            || self.key.contains('\0')
            || self.key.split('/').any(|s| matches!(s, "." | ".."))
            || etag.is_none_or(|s| s.is_empty() || s.contains('"') || s.chars().any(char::is_control))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }
}

fn binding_changed() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("KvBindingChanged".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

pub(super) async fn check_binding(
    store: &Arc<ECStore>,
    bucket: &str,
    expected: &str,
    attached: Option<&Arc<BoundBucket>>,
) -> S3Result<Arc<BoundBucket>> {
    let snapshot = read_scoped_engine_snapshot(store, bucket)
        .await
        .map_err(|err| match err {
            StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
            _ => s3_error!(ServiceUnavailable),
        })?
        .ok_or_else(binding_changed)?;
    if binding_etag(bucket, &snapshot) != expected {
        return Err(binding_changed());
    }
    let bound = dispatch::bound_bucket(bucket)?.ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if current_object_store_handle().is_none_or(|active| !Arc::ptr_eq(&active, store))
        || attached.is_none_or(|original| !Arc::ptr_eq(original, &bound))
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    verify_binding(bucket, &snapshot, &bound)?;
    #[cfg(feature = "bucket-engines")]
    if bound.context.binding.engine.as_str() != crate::kvcache_engine::KV_CACHE_ENGINE {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(bound)
}

#[async_trait::async_trait]
impl Operation for VerifyKvEntryReadV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some()
            || get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).is_some()
            || req
                .headers()
                .keys()
                .any(|key| key.as_str().starts_with("x-amz-server-side-encryption-customer-"))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let input: Verify = read_json_body(&mut req).await?;
        input.validate()?;
        let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        // Capture before authorization, but do not disclose the binding or its
        // availability until GetObject succeeds for this exact key.
        let attached = dispatch::bound_bucket(bucket);
        authorize_object_request(req.envelope_mut(), bucket, &input.key, None, Action::S3Action(S3Action::GetObjectAction))
            .await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let attached = attached?;
        let bound = check_binding(&store, bucket, &input.binding_etag, attached.as_ref()).await?;
        let result = tokio::time::timeout(Duration::from_secs(30), bound.engine.verify_object_read(&bound.context, &input.key))
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let response = match result {
            ReadVerification::Readable(bytes) => json!({"state":"READABLE","bytesVerified":bytes.to_string()}),
            ReadVerification::Missing => json!({"state":"MISSING"}),
            ReadVerification::Exhausted => {
                let mut error = S3Error::new(S3ErrorCode::Custom("KvReadBudgetExceeded".into()));
                error.set_status_code(StatusCode::TOO_MANY_REQUESTS);
                return Err(error);
            }
        };
        check_binding(&store, bucket, &input.binding_etag, attached.as_ref()).await?;
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn kv_verify_checks_utf8_bytes_and_preserves_literal_keys(key in ".{0,1100}") {
            let raw = json!({"key":key, "bindingEtag":"\"generation\""});
            let input: Verify = serde_json::from_value(raw).unwrap();
            let valid = (1..=1024).contains(&key.len()) && !key.contains('\0')
                && !key.split('/').any(|s| matches!(s, "." | ".."));
            prop_assert_eq!(input.validate().is_ok(),valid);
            prop_assert_eq!(input.key,key);
        }

        #[test]
        fn kv_verify_rejects_duplicate_selectors_and_partial_bindings(value in ".{0,64}") {
            let escaped = serde_json::to_string(&value).unwrap();
            let duplicate = format!(r#"{{"key":"first","key":{escaped},"bindingEtag":"\"a\""}}"#);
            prop_assert!(serde_json::from_str::<Verify>(&duplicate).is_err());
            let input = Verify { key: "nested + %".into(), binding_etag: format!("\"{value}") };
            if !value.ends_with('"') {
                prop_assert!(input.validate().is_err());
            }
        }
    }
}
