// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A deletion job owns its selection. The worker records the selected generations
//! before deleting anything and reuses the native, conditional single-object path.

mod kv;
mod plan;
mod receipt;
#[cfg(test)]
mod tests;

use super::admin_v5::{deployment_methods, read_json_body_with_validated_query, single_node_deployment};
use super::bucket_settings_v5::{authenticate_settings_request, named_fields, present_value};
use super::inspection_v5::{Inspect, present_version};
use super::operation_claims_v5::caller_digest;
use super::pagination_v5::parse_query;
use super::upload_v5::{canonical_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::bucket::{metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict};
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::ECStore;
use http::StatusCode;
use matchit::Params;
use receipt::{Key, Worker};
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) use receipt::{cancel, get, list_ids, results, visible};
pub(super) struct CreateObjectDeletionV5Handler;

const PREFIX: &str = "object-deletion-";
const PAGE: usize = 64;

pub(super) fn operation_id(name: &str) -> Option<Uuid> {
    canonical_id(name.strip_prefix(PREFIX)?)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument, "invalid object deletion selection")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Hash)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Item {
    object: String,
    #[serde(default, deserialize_with = "present_version", skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
}

impl Item {
    fn inspect(&self) -> Inspect {
        Inspect {
            object: self.object.clone(),
            version_id: self.version_id.clone(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(transparent)]
struct Selected(#[serde(deserialize_with = "named_fields")] Item);

#[derive(Deserialize, Serialize)]
#[serde(
    tag = "scope",
    rename_all = "SCREAMING_SNAKE_CASE",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Input {
    Exact {
        object: String,
        #[serde(default, deserialize_with = "present_version", skip_serializing_if = "Option::is_none")]
        version_id: Option<String>,
        all_versions: bool,
        confirm: bool,
    },
    Prefix {
        prefix: String,
        all_versions: bool,
        confirm: bool,
    },
    Selection {
        objects: Vec<Selected>,
        #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
        binding_etag: Option<String>,
        all_versions: bool,
        confirm: bool,
    },
}

enum Selection {
    Items(Vec<Item>),
    Scan { prefix: String, exact: bool, versions: bool },
}

impl Input {
    fn validate(self, bucket: &str) -> S3Result<Selection> {
        match self {
            Self::Exact {
                object,
                version_id,
                all_versions,
                confirm: true,
            } => {
                let item = Item { object, version_id };
                item.inspect().validate(bucket)?;
                if !all_versions {
                    return Ok(Selection::Items(vec![item]));
                }
                if item.version_id.is_some() {
                    return Err(invalid());
                }
                Ok(Selection::Scan {
                    prefix: item.object,
                    exact: true,
                    versions: true,
                })
            }
            Self::Prefix {
                prefix,
                all_versions,
                confirm: true,
            } if prefix.ends_with('/') && !prefix.trim_matches('/').is_empty() => {
                Inspect {
                    object: prefix.clone(),
                    version_id: None,
                }
                .validate(bucket)?;
                Ok(Selection::Scan {
                    prefix,
                    exact: false,
                    versions: all_versions,
                })
            }
            Self::Selection {
                objects,
                all_versions: false,
                confirm: true,
                binding_etag,
            } if (1..=1000).contains(&objects.len()) => {
                if binding_etag.as_deref().is_some_and(|tag| !super::admin_v5::valid_etag(tag)) {
                    return Err(invalid());
                }
                let mut seen = HashSet::with_capacity(objects.len());
                for Selected(item) in &objects {
                    item.inspect().validate(bucket)?;
                    if binding_etag.is_some()
                        && (item.version_id.is_some()
                            || item.object.len() > 1024
                            || item.object.chars().any(char::is_control)
                            || item.object.split('/').any(|part| matches!(part, "" | "." | "..")))
                    {
                        return Err(invalid());
                    }
                    if !seen.insert(item) {
                        return Err(invalid());
                    }
                }
                Ok(Selection::Items(objects.into_iter().map(|selected| selected.0).collect()))
            }
            _ => Err(invalid()),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum Grant {
    Item(Item),
    Listing { prefix: String, versions: bool },
}

impl Selection {
    async fn grant(&self, req: &AdminRequest, bucket: &str) -> S3Result<Grant> {
        match self {
            Self::Scan { prefix, versions, .. } => {
                plan::authorize_list(req, bucket, prefix, *versions).await?;
                Ok(Grant::Listing {
                    prefix: prefix.clone(),
                    versions: *versions,
                })
            }
            Self::Items(items) => {
                // A denied sibling is recorded separately. Never admit a selection
                // entirely outside the caller's authority.
                for item in items {
                    match plan::authorize_item(req, bucket, item).await {
                        Ok(_) => return Ok(Grant::Item(item.clone())),
                        Err(err) if err.code() == &S3ErrorCode::AccessDenied => continue,
                        Err(err) => return Err(err),
                    }
                }
                Err(s3_error!(AccessDenied))
            }
        }
    }
}

impl Grant {
    async fn authorize(&self, req: &AdminRequest, bucket: &str) -> S3Result<()> {
        match self {
            Self::Item(item) => plan::authorize_item(req, bucket, item).await.map(|_| ()),
            Self::Listing { prefix, versions } => plan::authorize_list(req, bucket, prefix, *versions).await,
        }
    }
}

async fn snapshot(store: &Arc<ECStore>, bucket: &str) -> S3Result<(Uuid, Vec<u8>)> {
    if crate::bucket_engine::dispatch::bound_bucket(bucket)?
        .is_some_and(|bound| bound.context.binding.engine.as_str() == "kv-cache")
    {
        return Err(invalid());
    }
    crate::bucket_engine::dispatch::refuse_unrouted(bucket, "CreateObjectDeletion")?;
    let settings = BucketSettingsSnapshot::read(store.clone(), bucket)
        .await
        .map_err(|_| unavailable())?;
    let row = settings.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    if row.engine_config().is_some() || store.table_bucket_enabled(bucket).await.map_err(|_| unavailable())? {
        return Err(s3_error!(AccessDenied));
    }
    if row.bucket_incarnation_id.is_nil() {
        return Err(unavailable());
    }
    Ok((row.bucket_incarnation_id, row.versioning_config_xml.clone()))
}

#[async_trait::async_trait]
impl Operation for CreateObjectDeletionV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(invalid)?.to_owned();
        check_valid_bucket_name_strict(&bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let query: Query = parse_query(req.uri().query())?;
        let id = canonical_id(&query.request_id).ok_or_else(invalid)?;
        let store = authenticate_settings_request(&mut req).await?;
        let input: Input = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&(&bucket, &input)).map_err(|_| invalid())?).into();
        let binding_etag = match &input {
            Input::Selection { binding_etag, .. } => binding_etag.clone(),
            _ => None,
        };
        let selection = input.validate(&bucket)?;
        let key = Key::new(&store, caller_digest(&req)?, id);
        let pinned = match &binding_etag {
            Some(tag) => kv::Binding::observe(&store, &bucket, tag)
                .await
                .map(|binding| (binding.incarnation(), Vec::new(), Some(binding))),
            None => snapshot(&store, &bucket).await.map(|(id, versioning)| (id, versioning, None)),
        };
        let grant = selection.grant(&req, &bucket).await?;
        let (incarnation, versioning, binding) = pinned?;
        if !single_node_deployment(&store) || !deployment_methods(&req, &store).await.contains(&"CreateObjectDeletion") {
            return Err(unavailable());
        }
        if let Some(saved) = key.read(&store).await? {
            return saved.replay(&req, &store, incarnation, digest).await;
        }
        let worker = Worker::reserve()?;
        let kv_plan = match binding {
            Some(binding) => Some(binding.prepare(&req, &store, &selection).await?),
            None => None,
        };
        // KV preparation takes authoritative metadata snapshots. Reacquire the
        // topology guard only after those reads to avoid recursive read locks.
        let topology = store.try_pin_topology().ok_or_else(unavailable)?;
        if !single_node_deployment(&store) {
            return Err(unavailable());
        }
        let mut receipt = receipt::Receipt::new(key, bucket, incarnation, digest, grant, worker.id());
        receipt.binding_etag = binding_etag;
        if !receipt.admit(&store).await? {
            drop(topology);
            return key
                .read(&store)
                .await?
                .ok_or_else(unavailable)?
                .replay(&req, &store, incarnation, digest)
                .await;
        }
        let response = receipt.render()?;
        match kv_plan {
            Some(plan) => tokio::spawn(plan.run(req, store, worker, receipt)),
            None => tokio::spawn(plan::run(req, store, worker, receipt, selection, versioning)),
        };
        owned_json_response(StatusCode::ACCEPTED, &response)
    }
}
