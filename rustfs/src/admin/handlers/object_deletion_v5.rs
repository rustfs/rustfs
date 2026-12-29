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
#[serde(transparent)]
struct BatchItem(#[serde(deserialize_with = "named_fields")] Target);

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Target {
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    object: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    prefix: Option<String>,
    #[serde(default, deserialize_with = "present_version", skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
}

enum BatchTarget {
    Key(Item, Option<String>),
    Scan { prefix: String, exact: bool, versions: bool },
}

fn batch(items: Vec<BatchItem>, all: bool, bucket: &str) -> S3Result<Selection> {
    if !(1..=1000).contains(&items.len()) {
        return Err(invalid());
    }
    let mut seen = HashSet::new();
    let mut prefixes = Vec::new();
    let mut plan = Vec::with_capacity(items.len());
    for BatchItem(t) in items {
        match (t.object, t.prefix) {
            (Some(object), None) => {
                let item = Item {
                    object,
                    version_id: t.version_id,
                };
                item.inspect().validate(bucket)?;
                if !seen.insert(item.clone())
                    || (all && (item.version_id.is_some() || t.revision.is_some()))
                    || t.revision.as_ref().is_some_and(|v| v.is_empty() || v.len() > 128)
                {
                    return Err(invalid());
                }
                if all {
                    plan.push(BatchTarget::Scan {
                        prefix: item.object,
                        exact: true,
                        versions: true,
                    })
                } else {
                    plan.push(BatchTarget::Key(item, t.revision))
                }
            }
            (None, Some(prefix))
                if t.revision.is_none()
                    && t.version_id.is_none()
                    && prefix.ends_with('/')
                    && !prefix.trim_matches('/').is_empty() =>
            {
                Inspect {
                    object: prefix.clone(),
                    version_id: None,
                }
                .validate(bucket)?;
                if prefixes
                    .iter()
                    .any(|p: &String| p.starts_with(&prefix) || prefix.starts_with(p))
                {
                    return Err(invalid());
                }
                prefixes.push(prefix.clone());
                plan.push(BatchTarget::Scan {
                    prefix,
                    exact: false,
                    versions: all,
                });
            }
            _ => return Err(invalid()),
        }
    }
    if seen.iter().any(|item| prefixes.iter().any(|p| item.object.starts_with(p))) {
        return Err(invalid());
    }
    Ok(Selection::Batch(plan))
}

#[derive(Deserialize, Serialize)]
#[serde(
    tag = "scope",
    rename_all = "SCREAMING_SNAKE_CASE",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Input {
    Batch {
        items: Vec<BatchItem>,
        #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
        bucket_etag: Option<String>,
        all_versions: bool,
        confirm: bool,
    },
    Exact {
        object: String,
        #[serde(default, deserialize_with = "present_version", skip_serializing_if = "Option::is_none")]
        version_id: Option<String>,
        all_versions: bool,
        confirm: bool,
    },
    Prefix {
        prefix: String,
        #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
        confirm_force: Option<bool>,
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
    Batch(Vec<BatchTarget>),
    Items(Vec<Item>),
    Scan { prefix: String, exact: bool, versions: bool },
}

impl Input {
    fn validate(self, bucket: &str) -> S3Result<Selection> {
        match self {
            Self::Batch {
                items,
                all_versions,
                confirm: true,
                ..
            } => batch(items, all_versions, bucket),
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
                confirm_force,
                confirm: true,
            } if (confirm_force.is_none() || (confirm_force == Some(true) && all_versions))
                && prefix.ends_with('/')
                && !prefix.trim_matches('/').is_empty() =>
            {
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

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct ListingScope {
    prefix: String,
    versions: bool,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum Grant {
    Force { prefix: String },
    Item(Item),
    Listing { prefix: String, versions: bool },
    Listings(Vec<ListingScope>),
}

impl BatchTarget {
    fn listing_scope(&self) -> Option<ListingScope> {
        let Self::Scan { prefix, versions, .. } = self else { return None };
        Some(ListingScope {
            prefix: prefix.clone(),
            versions: *versions,
        })
    }
}

fn batch_listing_grant(items: &[BatchTarget]) -> Option<Grant> {
    let mut scopes = items.iter().filter_map(BatchTarget::listing_scope).collect::<Vec<_>>();
    match scopes.len() {
        0 => None,
        1 => {
            let scope = scopes.pop()?;
            Some(Grant::Listing {
                prefix: scope.prefix,
                versions: scope.versions,
            })
        }
        _ => Some(Grant::Listings(scopes)),
    }
}

impl Selection {
    async fn grant(&self, req: &AdminRequest, bucket: &str) -> S3Result<Grant> {
        match self {
            Self::Batch(items) => {
                // Expanding even one prefix breaks the one-to-one mapping
                // between request indices and outcomes. Prefer its list grants
                // in either input order, and recheck every expanded scope.
                if let Some(grant) = batch_listing_grant(items) {
                    grant.authorize(req, bucket).await?;
                    return Ok(grant);
                }
                for target in items {
                    let BatchTarget::Key(item, _) = target else { return Err(invalid()) };
                    match plan::authorize_item(req, bucket, item).await {
                        Ok(_) => return Ok(Grant::Item(item.clone())),
                        Err(err) if err.code() == &S3ErrorCode::AccessDenied => continue,
                        Err(err) => return Err(err),
                    }
                }
                Err(s3_error!(AccessDenied))
            }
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
            Self::Listings(scopes) => {
                if scopes.is_empty() {
                    return Err(unavailable());
                }
                for scope in scopes {
                    plan::authorize_list(req, bucket, &scope.prefix, scope.versions).await?;
                }
                Ok(())
            }
            Self::Force { prefix } => {
                plan::authorize_list(req, bucket, prefix, true).await?;
                plan::authorize_force(req, bucket, prefix).await
            }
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
        let expected_bucket = match &input {
            Input::Batch { bucket_etag, .. } if crate::admin::route_table::is_object_api_path(req.uri().path()) => {
                bucket_etag.clone()
            }
            Input::Batch { .. } => return Err(invalid()),
            _ => None,
        };
        let binding_etag = match &input {
            Input::Selection { binding_etag, .. } => binding_etag.clone(),
            _ => None,
        };
        let force = match &input {
            Input::Prefix {
                confirm_force: Some(true),
                prefix,
                ..
            } if crate::admin::route_table::is_object_api_path(req.uri().path()) => Some(prefix.clone()),
            Input::Prefix {
                confirm_force: Some(_), ..
            } => return Err(invalid()),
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
        let grant = if let Some(prefix) = force {
            let grant = Grant::Force { prefix };
            grant.authorize(&req, &bucket).await?;
            grant
        } else {
            selection.grant(&req, &bucket).await?
        };
        let (incarnation, versioning, binding) = pinned?;
        if expected_bucket.is_some_and(|etag| etag != super::bucket_summaries_v5::bucket_etag(store.id, &bucket, incarnation)) {
            return Err(s3_error!(PreconditionFailed));
        }
        // The original endpoints and engine-bound KV jobs retain their local
        // worker semantics. Management jobs use the shared attempt protocol.
        let shared = crate::admin::route_table::is_object_api_path(req.uri().path()) && binding.is_none();
        if shared {
            if !super::admin_v5::supports_revisioned_writes(&store) {
                return Err(unavailable());
            }
        } else if !single_node_deployment(&store) || !deployment_methods(&req, &store).await.contains(&"CreateObjectDeletion") {
            return Err(unavailable());
        }
        if let Some(saved) = key.read(&store).await? {
            if shared != saved.shared() {
                return Err(request_id_reused());
            }
            let response = saved.replay(&req, &store, incarnation, digest).await?;
            if shared && !saved.finished() {
                saved.check_binding(&req, Some(&versioning)).await?;
                if let Ok(worker) = Worker::reserve() {
                    tokio::spawn(plan::run(req, store, worker, saved, selection, versioning));
                }
            }
            return Ok(response);
        }
        let worker = Worker::reserve()?;
        let kv_plan = match binding {
            Some(binding) => Some(binding.prepare(&req, &store, &selection).await?),
            None => None,
        };
        // KV preparation takes authoritative metadata snapshots. Reacquire the
        // topology guard only after those reads to avoid recursive read locks.
        let topology = store.try_pin_topology().ok_or_else(unavailable)?;
        if (!shared && !single_node_deployment(&store)) || (shared && !super::admin_v5::supports_revisioned_writes(&store)) {
            return Err(unavailable());
        }
        let mut receipt = receipt::Receipt::new(key, bucket, incarnation, digest, grant, worker.id());
        receipt.binding_etag = binding_etag;
        if shared {
            receipt.bind(&req, &versioning).await?;
        }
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
