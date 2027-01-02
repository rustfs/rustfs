// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Console operations not covered by KV overview, verifyRead and object deletion.
//! The signed request identifies a bucket, never a backing endpoint or engine.

use super::admin_v5::{read_limited_json_body, valid_etag};
use super::bucket_settings_v5::authenticate_settings_request;
use super::kv_overview::sample_entry;
use super::kv_verify_v5::check_binding;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::DefaultBucketUsecase;
use crate::bucket_engine::dispatch;
use crate::storage::authorization::{authorize_bucket_config_mutation, authorize_bucket_request, authorize_object_request};
use crate::storage_api::server::http::access::access_owned::bucket_core::{authorize_create_bucket, authorize_delete_bucket};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use matchit::Params;
use rustfs_bucket_engine::{CREATE_BUCKET_ENGINE_HEADER, ListQuery};
use rustfs_gateway_types::{
    BucketName,
    dto::{CreateBucketInput, DeleteBucketInput},
};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{Body, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, SUFFIX_SOURCE_REPLICATION_CHECK, get_header};
use serde::Deserialize;
use serde_json::json;

pub(super) struct ConsoleKv;

#[derive(Debug, Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Command {
    Create {},
    Remove {
        binding_etag: String,
        force: bool,
    },
    List {
        binding_etag: String,
        prefix: String,
        token: Option<String>,
        limit: usize,
    },
    DeleteEntry {
        binding_etag: String,
        key: String,
    },
    Head {
        binding_etag: String,
        key: String,
    },
    Query {
        binding_etag: String,
        keys: Vec<String>,
    },
}

fn valid_prefix(value: &str) -> bool {
    value.len() <= 1024 && !value.contains('\0') && !value.split('/').any(|part| matches!(part, "." | ".."))
}

impl Command {
    fn validate(&self) -> S3Result<()> {
        let valid = match self {
            Self::Create {} => true,
            Self::Remove { binding_etag, .. } => valid_etag(binding_etag),
            Self::List {
                binding_etag,
                prefix,
                token,
                limit,
            } => {
                valid_etag(binding_etag)
                    && (1..=1000).contains(limit)
                    && valid_prefix(prefix)
                    && token
                        .as_ref()
                        .is_none_or(|s| !s.is_empty() && s.len() <= 1024 && s.starts_with(prefix))
            }
            Self::Head { binding_etag, key } | Self::DeleteEntry { binding_etag, key } => {
                valid_etag(binding_etag) && !key.is_empty() && valid_prefix(key)
            }
            // The native prefix-query parser validates and authorizes every object key.
            Self::Query { binding_etag, keys } => valid_etag(binding_etag) && (1..=4096).contains(&keys.len()),
        };
        if !valid {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Operation for ConsoleKv {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if bucket.ends_with("--x-s3")
            || get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some()
            || get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).is_some()
            || req
                .headers()
                .keys()
                .any(|name| name.as_str().starts_with("x-amz-server-side-encryption-customer-"))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let name = BucketName::new(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let command: Command = read_limited_json_body(&mut req, super::CONSOLE_KV_BODY_LIMIT).await?;
        command.validate()?;
        let store = authenticate_settings_request(&mut req).await?;
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let uri = format!("/{bucket}").parse().map_err(|_| s3_error!(InvalidBucketName))?;
        let mut headers = HeaderMap::new();
        let attached = dispatch::bound_bucket(bucket);
        let get = Action::S3Action(S3Action::GetObjectAction);
        let result = match command {
            Command::Create {} => {
                headers.insert(
                    CREATE_BUCKET_ENGINE_HEADER,
                    HeaderValue::from_static(crate::kvcache_engine::KV_CACHE_ENGINE),
                );
                let mut envelope = req.envelope().fork_for_object_operation(Method::PUT, uri, headers);
                authorize_create_bucket(&mut envelope, bucket, None, false).await?;
                DefaultBucketUsecase::with_context(Some(context))
                    .execute_create_bucket_if_absent(
                        envelope,
                        CreateBucketInput {
                            bucket: name,
                            ..Default::default()
                        },
                    )
                    .await?;
                json!({})
            }
            Command::Remove { binding_etag, force } => {
                if force {
                    headers.insert("x-rustfs-force-delete", HeaderValue::from_static("true"));
                }
                let mut envelope = req.envelope().fork_for_object_operation(Method::DELETE, uri, headers);
                let server = envelope
                    .server_context()
                    .cloned()
                    .ok_or_else(|| s3_error!(ServiceUnavailable))?;
                authorize_delete_bucket(&mut envelope, bucket).await?;
                authorize_bucket_config_mutation(&server, &mut envelope, bucket, Action::S3Action(S3Action::DeleteBucketAction))
                    .await?;
                let bound = check_binding(&store, bucket, &binding_etag, attached?.as_ref()).await?;
                DefaultBucketUsecase::with_context(Some(context))
                    .execute_delete_bucket_with_binding(
                        envelope,
                        DeleteBucketInput {
                            bucket: name,
                            ..Default::default()
                        },
                        Some(bound),
                    )
                    .await?;
                json!({})
            }
            Command::List {
                binding_etag,
                prefix,
                token,
                limit,
            } => {
                let uri = {
                    let mut query = url::form_urlencoded::Serializer::new(String::new());
                    query
                        .append_pair("list-type", "2")
                        .append_pair("prefix", &prefix)
                        .append_pair("max-keys", &limit.to_string());
                    if let Some(token) = &token {
                        query.append_pair("continuation-token", token);
                    }
                    format!("/{bucket}?{}", query.finish())
                        .parse()
                        .map_err(|_| s3_error!(InvalidArgument))?
                };
                let mut envelope = req.envelope().fork_for_object_operation(Method::GET, uri, headers);
                authorize_bucket_request(&mut envelope, bucket, Action::S3Action(S3Action::ListBucketAction)).await?;
                let bound = check_binding(&store, bucket, &binding_etag, attached?.as_ref()).await?;
                let page = dispatch::list_page(
                    &bound,
                    &ListQuery {
                        prefix: &prefix,
                        delimiter: None,
                        start_after: token.as_deref(),
                        max_keys: limit,
                    },
                )
                .await?;
                let items = page.objects.into_iter().map(sample_entry).collect::<S3Result<Vec<_>>>()?;
                check_binding(&store, bucket, &binding_etag, Some(&bound)).await?;
                json!({"items":items,"nextToken":page.next_start_after})
            }
            Command::DeleteEntry { binding_etag, key } => {
                // Distributed engine entries have no local V5 worker receipt.
                // Keep the original synchronous operation bound to this instance.
                authorize_object_request(req.envelope_mut(), bucket, &key, None, Action::S3Action(S3Action::DeleteObjectAction))
                    .await?;
                if super::admin_v5::single_node_deployment(&store)
                    || req
                        .disabled_v5_methods
                        .as_ref()
                        .is_some_and(|off| off.iter().any(|name| name == "CreateObjectDeletion"))
                {
                    return Err(s3_error!(NotImplemented));
                }
                let bound = check_binding(&store, bucket, &binding_etag, attached?.as_ref()).await?;
                dispatch::delete_object(&bound, &key, None).await?;
                check_binding(&store, bucket, &binding_etag, Some(&bound)).await?;
                json!({})
            }
            Command::Head { binding_etag, key } => {
                authorize_object_request(req.envelope_mut(), bucket, &key, None, get).await?;
                let bound = check_binding(&store, bucket, &binding_etag, attached?.as_ref()).await?;
                let head = dispatch::head_object(&bound, &key, dispatch::ObjectRead::default(), req.headers()).await;
                check_binding(&store, bucket, &binding_etag, Some(&bound)).await?;
                match head {
                    Ok(head) => sample_entry(head.info)?,
                    Err(err) if err.code() == &S3ErrorCode::NoSuchKey => {
                        let status = StatusCode::NOT_FOUND;
                        let body = super::admin_v5::error_details(
                            status,
                            "NOT_FOUND",
                            "KV_ENTRY_NOT_FOUND",
                            "The cache key was not found.",
                        );
                        return Ok(AdminResponse::new(status, Body::from(body)));
                    }
                    Err(err) => return Err(err),
                }
            }
            Command::Query { binding_etag, keys } => {
                // Like the overview, first authorize access to this KV binding.
                let mut probe = req.envelope().fork_for_authorization();
                authorize_bucket_request(&mut probe, bucket, get).await?;
                let bound = check_binding(&store, bucket, &binding_etag, attached?.as_ref()).await?;
                let body = serde_json::to_vec(&json!({"keys":keys})).map_err(|_| s3_error!(InvalidArgument))?;
                let bytes = crate::server::console_prefix_query(req.envelope_mut(), name, body.into(), &bound).await?;
                check_binding(&store, bucket, &binding_etag, Some(&bound)).await?;
                serde_json::from_slice(&bytes).map_err(|_| s3_error!(InternalError))?
            }
        };
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn console_kv_validates_binding_and_bounds(key in ".{0,1050}", n in 0usize..1100) {
            let etag = format!("\"{}\"", "a".repeat(64));
            let cmd:Command = serde_json::from_value(json!({"action":"list","prefix":key,"bindingEtag":etag,"limit":n})).unwrap();
            let allowed = key.len() <= 1024 && !key.contains('\0') && !key.split('/').any(|s|matches!(s,"."|"..")) && (1..=1000).contains(&n);
            prop_assert_eq!(cmd.validate().is_ok(),allowed);
            let invalid = Command::Remove{binding_etag:format!("\"{key}"),force:true};
            if !key.ends_with('"') { prop_assert!(invalid.validate().is_err()); }
        }
    }

    #[test]
    fn console_kv_rejects_force_on_create_unknown_actions_and_unbound_removal() {
        for raw in [
            r#"{"action":"create","force":true}"#,
            r#"{"action":"remove","force":true}"#,
            r#"{"action":"create","action":"remove"}"#,
            r#"{"action":"batch-write"}"#,
        ] {
            assert!(serde_json::from_str::<Command>(raw).is_err(), "{raw}");
        }
    }
}
