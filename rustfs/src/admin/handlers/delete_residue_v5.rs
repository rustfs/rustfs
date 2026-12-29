// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bounded physical discovery with an exact-key inspection before any discard.

use super::admin_v5::read_json_body_with_validated_query;
use super::bucket_settings_v5::present_request_id;
use super::mutation_receipt_v5::{Admission, Request};
use super::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query};
use super::pool_inventory_v5::{Inventory, inventory};
use super::recovery_identity;
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{app_context_from_envelope, object_store_from_envelope};
use crate::admin::storage_api::bucket::{
    is_reserved_or_invalid_bucket,
    metadata::BucketMetadata,
    utils::{check_valid_bucket_name_strict, is_valid_object_prefix},
};
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_madmin::heal_commands::DeleteResidueInspection;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

pub(super) struct ListDeleteResiduesV5Handler;
pub(super) struct InspectDeleteResidueV5Handler;
pub(super) struct GetDeleteResidueV5Handler;
pub(super) struct DiscardDeleteResidueV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ListQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PhysicalPage {
    view: String,
    bucket: String,
    cursor: Option<Uuid>,
    limit: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExactObject {
    bucket: String,
    object: String,
    pool: usize,
    set: usize,
}

#[derive(Default, Serialize, Deserialize)]
struct Position {
    bucket: usize,
    cursor: Option<Uuid>,
    incomplete: bool,
}

impl Position {
    fn advance(&mut self, cursor: Option<Uuid>, incomplete_sources: usize) {
        self.incomplete |= incomplete_sources != 0;
        self.cursor = cursor;
        if self.cursor.is_none() {
            self.bucket += 1;
        }
    }
}

// A sealed identity identifies evidence. Authorization is always checked again.
// Never resolve a pool by its old index or a recreated bucket by name alone.
#[derive(Serialize, Deserialize)]
struct Target {
    bucket: String,
    incarnation: Uuid,
    object: String,
    pool: String,
    set: usize,
    transaction: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Discard {
    expected_fingerprint: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

struct Context {
    store: Arc<ECStore>,
    pools: Inventory,
    owner: [u8; 32],
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn storage_error(error: StorageError) -> S3Error {
    match error {
        StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
        StorageError::PreconditionFailed => s3_error!(PreconditionFailed),
        StorageError::SlowDown => s3_error!(SlowDown),
        _ => unavailable(),
    }
}

fn valid_fingerprint(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_bucket(bucket: &str) -> bool {
    check_valid_bucket_name_strict(bucket).is_ok()
        && !is_reserved_or_invalid_bucket(bucket, false)
        && !BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
}

fn bucket_filter(filter: &str) -> S3Result<String> {
    let (field, value) = filter.split_once('=').ok_or_else(|| s3_error!(InvalidArgument))?;
    let bucket: String = serde_json::from_str(value.trim()).map_err(|_| s3_error!(InvalidArgument))?;
    if field.trim() != "bucket" || !valid_bucket(&bucket) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(bucket)
}

async fn heal_caller(req: &AdminRequest, scope: AdminResourceScope<'_>) -> S3Result<[u8; 32]> {
    let credential = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::HealAdminAction)],
        scope,
    )
    .await?;
    Ok(super::operation_claims_v5::credential_digest(&credential))
}

async fn authorize(req: &AdminRequest, scope: AdminResourceScope<'_>) -> S3Result<Context> {
    let owner = heal_caller(req, scope).await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let store = app.object_store();
    recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
    let pools = inventory(&app, false).await?;
    let context = Context { store, pools, owner };
    context.check(req)?;
    Ok(context)
}

impl Context {
    fn check(&self, req: &AdminRequest) -> S3Result<()> {
        if self.pools.generation != self.store.topology_generation()
            || !object_store_from_envelope(req.envelope()).is_some_and(|store| Arc::ptr_eq(&self.store, &store))
        {
            return Err(unavailable());
        }
        Ok(())
    }

    fn response(&self, req: &AdminRequest, value: &Value) -> S3Result<AdminResponse> {
        self.check(req)?;
        Ok(recovery_identity::attach(owned_json_response(StatusCode::OK, value)?, self.store.id))
    }

    async fn buckets(&self, filter: Option<&str>) -> S3Result<Vec<String>> {
        if let Some(bucket) = filter {
            return Ok(vec![bucket.to_owned()]);
        }
        // Collect only the sorted bucket roster. Each page visits at most one
        // drive of one bucket, even when there are no matching transactions.
        let listing = timeout(
            Duration::from_secs(5),
            self.store.list_bucket_for_scanner(&BucketOptions {
                no_metadata: true,
                ..Default::default()
            }),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
        if !listing.topology_complete
            && (listing.divergent_buckets.is_empty()
                || listing
                    .divergent_buckets
                    .iter()
                    .any(|name| !BucketMetadata::is_canonical_vector_storage_bucket_id(name)))
        {
            return Err(unavailable());
        }
        let mut buckets: Vec<_> = listing
            .buckets
            .into_iter()
            .map(|entry| entry.name)
            .filter(|name| !BucketMetadata::is_canonical_vector_storage_bucket_id(name))
            .collect();
        buckets.sort_unstable();
        Ok(buckets)
    }

    async fn visible(&self, req: &AdminRequest, scope: AdminResourceScope<'_>) -> S3Result<bool> {
        match heal_caller(req, scope).await {
            Ok(owner) if owner == self.owner => Ok(true),
            Ok(_) => Err(s3_error!(AccessDenied)),
            Err(err) if err.code() == &S3ErrorCode::AccessDenied => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn resolve(&self, target: &Target) -> S3Result<usize> {
        let pool = self
            .pools
            .names
            .iter()
            .position(|name| *name == target.pool)
            .ok_or_else(|| s3_error!(NoSuchKey))?;
        let live = self
            .store
            .find_live_bucket_incarnation_id_from_disk(&target.bucket)
            .await
            .map_err(storage_error)?;
        if live != Some(target.incarnation) {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(pool)
    }

    async fn inspect(&self, target: &Target, pool: usize) -> S3Result<DeleteResidueInspection> {
        let inspection = self
            .store
            .inspect_delete_residue(&target.bucket, &target.object, pool, target.set)
            .await
            .map_err(storage_error)?;
        if !target.matches(&inspection, pool) {
            // A partial inspection cannot establish that the named evidence vanished.
            return Err(if inspection.complete {
                s3_error!(NoSuchKey)
            } else {
                unavailable()
            });
        }
        Ok(inspection)
    }
}

fn names(req: &AdminRequest) -> S3Result<PageScope> {
    PageScope::new(req, "DeleteResidue", &())
}

async fn authorize_target(req: &AdminRequest, id: Option<&str>) -> S3Result<(Context, Target)> {
    let target = names(req).and_then(|scope| {
        scope
            .decode::<Target>(id)
            .map_err(|_| s3_error!(InvalidArgument))?
            .ok_or_else(|| s3_error!(InvalidArgument))
    });
    let scope = match &target {
        Ok(target) => AdminResourceScope::bucket_object(&target.bucket, &target.object),
        Err(_) => AdminResourceScope::bucket_object("", ""),
    };
    let context = authorize(req, scope).await?;
    Ok((context, target?))
}

impl Target {
    fn matches(&self, report: &DeleteResidueInspection, pool: usize) -> bool {
        let transaction_id = self.transaction.to_string();
        report.bucket == self.bucket
            && report.object == self.object
            && report.pool == pool
            && report.set == self.set
            && report.incarnation == self.incarnation.to_string()
            && report.transactions.iter().any(|transaction| transaction.id == transaction_id)
    }

    fn projection(&self, id: &str, report: &DeleteResidueInspection, detail: bool) -> Value {
        let proof = fingerprint(report);
        let reason = match report.reason.as_str() {
            "discard_eligible" if proof.is_some() => "DISCARD_ELIGIBLE",
            "bucket_protected" => "BUCKET_PROTECTED",
            "conflicting_history" => "CONFLICTING_HISTORY",
            "current_object_present" => "CURRENT_OBJECT_PRESENT",
            "unsafe_layout" => "UNSAFE_LAYOUT",
            "work_limit" => "WORK_LIMIT",
            "no_legacy_residue" => "NO_LEGACY_RESIDUE",
            _ => "INCOMPLETE",
        };
        let mut value = json!({
            "name":format!("deleteResidues/{id}"), "pool":self.pool, "set":self.set,
            "discardable":proof.is_some(), "reason":reason,
        });
        if let Some(value_hash) = proof {
            value["fingerprint"] = json!(value_hash);
        }
        if detail {
            value["object"] = json!({"bucket":self.bucket, "object":self.object});
        }
        value
    }
}

fn fingerprint(report: &DeleteResidueInspection) -> Option<&str> {
    report
        .fingerprint
        .as_deref()
        .filter(|value| report.complete && report.reason == "discard_eligible" && valid_fingerprint(value))
}

// A physical scan may see the same key on many drives and under several
// sibling transactions. Emit the first observed copy in a stable set only once.
fn representative(report: &DeleteResidueInspection) -> Option<(usize, Uuid)> {
    report
        .transactions
        .iter()
        .filter_map(|transaction| {
            let slot = transaction
                .copies
                .iter()
                .filter(|copy| copy.backup_present == Some(true) || copy.journal_present == Some(true))
                .map(|copy| copy.slot)
                .min()?;
            Some((slot, Uuid::parse_str(&transaction.id).ok()?))
        })
        .min()
}

fn next_page(scope: &PageScope, position: Position, count: usize, values: Vec<Value>) -> S3Result<Value> {
    let mut result = json!({"deleteResidues":values});
    if position.incomplete {
        result["incomplete"] = json!(true);
    }
    if position.bucket < count {
        result["nextPageToken"] = json!(scope.encode(&position)?);
    }
    Ok(result)
}

async fn physical_page(req: &AdminRequest) -> S3Result<AdminResponse> {
    let parsed = parse_query::<PhysicalPage>(req.uri().query());
    let bucket = parsed.as_ref().map_or("", |q| q.bucket.as_str());
    let context = authorize(req, AdminResourceScope::bucket(bucket)).await?;
    let page = parsed?;
    if req.method() != Method::GET || !req.body_is_known_empty() || page.view != "DETAIL" || !valid_bucket(&page.bucket) {
        return Err(s3_error!(InvalidArgument));
    }
    let mut result = context
        .store
        .list_delete_residue_candidates(&page.bucket, page.cursor, page.limit.unwrap_or(32))
        .await
        .map_err(storage_error)?;
    let mut visible = Vec::with_capacity(result.candidates.len());
    for item in result.candidates {
        if context
            .visible(req, AdminResourceScope::bucket_object(&page.bucket, &item.object))
            .await?
        {
            visible.push(item);
        }
    }
    result.candidates = visible;
    context.response(req, &serde_json::to_value(result).map_err(|_| unavailable())?)
}

fn exact_object(query: Option<&str>) -> S3Result<ExactObject> {
    let key: ExactObject = parse_query(query)?;
    if !valid_bucket(&key.bucket)
        || key.object.is_empty()
        || key.object.len() > 1024
        || key.object.starts_with('/')
        || !is_valid_object_prefix(&key.object)
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(key)
}

#[async_trait::async_trait]
impl Operation for InspectDeleteResidueV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let parsed = exact_object(req.uri().query());
        let scope = match &parsed {
            Ok(key) => AdminResourceScope::bucket_object(&key.bucket, &key.object),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        let context = authorize(&req, scope).await?;
        if req.method() != Method::GET || !req.body_is_known_empty() {
            return Err(s3_error!(InvalidRequest));
        }
        let key = parsed?;
        let pool = context.pools.names.get(key.pool).ok_or_else(|| s3_error!(InvalidArgument))?;
        let report = context
            .store
            .inspect_delete_residue(&key.bucket, &key.object, key.pool, key.set)
            .await
            .map_err(storage_error)?;
        let mut result = serde_json::to_value(&report).map_err(|_| unavailable())?;
        if let Some((_, transaction)) = representative(&report) {
            let target = Target {
                bucket: key.bucket,
                object: key.object,
                pool: pool.clone(),
                set: key.set,
                transaction,
                incarnation: Uuid::parse_str(&report.incarnation).map_err(|_| unavailable())?,
            };
            if !target.matches(&report, key.pool) {
                return Err(s3_error!(PreconditionFailed));
            }
            result["name"] = json!(format!("deleteResidues/{}", names(&req)?.encode(&target)?));
            if let Some(proof) = fingerprint(&report) {
                result["etag"] = json!(format!("\"{proof}\""));
            }
        }
        context.response(&req, &result)
    }
}

#[async_trait::async_trait]
impl Operation for ListDeleteResiduesV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req
            .uri()
            .query()
            .is_some_and(|query| url::form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == "view"))
        {
            return physical_page(&req).await;
        }
        let parsed = parse_query::<ListQuery>(req.uri().query()).and_then(|query| {
            let filter = query.filter.as_deref().map(bucket_filter).transpose()?;
            Ok((query, filter))
        });
        let bucket = parsed
            .as_ref()
            .ok()
            .and_then(|(_, filter)| filter.as_deref())
            .unwrap_or_default();
        let context = authorize(&req, AdminResourceScope::bucket(bucket)).await?;
        if req.method() != Method::GET || !req.body_is_known_empty() {
            return Err(s3_error!(InvalidRequest));
        }
        let (query, filter) = parsed?;
        // Each row needs an all-drive inspection. Bound both the scan and the
        // number of sequential inspections, independently of the caller's limit.
        let limit = page_size(query.page_size.as_deref())?.min(16) as u32;
        let buckets = context.buckets(filter.as_deref()).await?;
        let scope = PageScope::new(&req, "ListDeleteResidues", &(&filter, &context.pools.etag, &buckets))?;
        let mut position: Position = scope.decode(query.page_token.as_deref())?.unwrap_or_default();
        let Some(bucket) = buckets.get(position.bucket) else {
            return context.response(&req, &json!({"deleteResidues":[]}));
        };
        if filter.is_none() && !context.visible(&req, AdminResourceScope::bucket(bucket)).await? {
            position.advance(None, 0);
            return context.response(&req, &next_page(&scope, position, buckets.len(), Vec::new())?);
        }
        let page = context
            .store
            .list_delete_residue_candidates(bucket, position.cursor, limit)
            .await
            .map_err(|err| {
                if position.cursor.is_some() && matches!(err, StorageError::PreconditionFailed) {
                    invalid_page_token()
                } else {
                    storage_error(err)
                }
            })?;
        position.advance(page.next_cursor, page.incomplete_sources);
        let source = page.source;
        let pool = context.pools.names.get(source.pool).ok_or_else(unavailable)?;
        let names = names(&req)?;
        let mut candidates = BTreeMap::<String, Vec<Uuid>>::new();
        for candidate in page.candidates {
            candidates.entry(candidate.object).or_default().push(candidate.transaction);
        }
        let mut values = Vec::new();
        for (object, transactions) in candidates {
            if !context
                .visible(&req, AdminResourceScope::bucket_object(bucket, &object))
                .await?
            {
                continue;
            }
            let report = context
                .store
                .inspect_delete_residue(bucket, &object, source.pool, source.set)
                .await
                .map_err(storage_error)?;
            if report.incarnation != page.incarnation.to_string() {
                return Err(s3_error!(PreconditionFailed));
            }
            position.incomplete |= !report.complete;
            let transaction = match representative(&report) {
                Some((drive, id)) if source.drive == drive && transactions.contains(&id) => id,
                Some(_) => continue,
                None if report.complete => continue,
                None => *transactions.first().ok_or_else(unavailable)?,
            };
            let target = Target {
                bucket: bucket.clone(),
                incarnation: page.incarnation,
                object,
                pool: pool.clone(),
                set: source.set,
                transaction,
            };
            values.push(target.projection(&names.encode(&target)?, &report, false));
        }
        context.response(&req, &next_page(&scope, position, buckets.len(), values)?)
    }
}

#[async_trait::async_trait]
impl Operation for GetDeleteResidueV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let id = params.get("residue");
        let (context, target) = authorize_target(&req, id).await?;
        if req.method() != Method::GET || !req.body_is_known_empty() || req.uri().query().is_some() {
            return Err(s3_error!(InvalidRequest));
        }
        let id = id.ok_or_else(|| s3_error!(InvalidArgument))?;
        let pool = context.resolve(&target).await?;
        let report = context.inspect(&target, pool).await?;
        context.response(&req, &target.projection(id, &report, true))
    }
}

#[async_trait::async_trait]
impl Operation for DiscardDeleteResidueV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (context, target) = authorize_target(&req, params.get("residue")).await?;
        if req.method() != Method::POST || !matches!(req.uri().query(), None | Some("view=DETAIL")) {
            return Err(s3_error!(InvalidRequest));
        }
        let detail = req.uri().query().is_some();
        let body: Discard = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        if !valid_fingerprint(&body.expected_fingerprint) {
            return Err(s3_error!(InvalidArgument));
        }
        let pool = context.resolve(&target).await?;
        let method = "DiscardDeleteResidue";
        let id = body.request_id.as_deref();
        let owner = || Ok(context.owner);
        let request = if detail {
            Request::for_owner(&req, method, id, &(&target, &body.expected_fingerprint, "DETAIL"), owner)?
        } else {
            Request::for_owner(&req, method, id, &(&target, &body.expected_fingerprint), owner)?
        };
        if let Some(value) = request.lookup(&context.store).await? {
            return context.response(&req, &value);
        }
        let report = context.inspect(&target, pool).await;
        if !matches!(&report, Ok(observed) if fingerprint(observed) == Some(body.expected_fingerprint.as_str())) {
            // A concurrent duplicate may already have removed the evidence.
            if let Some(value) = request.lookup(&context.store).await? {
                return context.response(&req, &value);
            }
            report?;
            return Err(s3_error!(PreconditionFailed));
        }
        context.check(&req)?;
        let permit = match request.begin(&context.store).await? {
            Admission::Replay(value) => return context.response(&req, &value),
            Admission::Fresh(permit) => permit,
        };
        // The operator takes the lifecycle, configuration and exact-key locks
        // and recomputes all sibling and drive evidence before the first write.
        let report = context
            .store
            .discard_delete_residue(&target.bucket, &target.object, pool, target.set, &body.expected_fingerprint)
            .await
            .map_err(storage_error)?;
        let result = if detail {
            serde_json::to_value(report).map_err(|_| unavailable())?
        } else {
            json!({})
        };
        permit.finish(&result).await?;
        context.response(&req, &result)
    }
}

#[cfg(test)]
#[path = "delete_residue_v5_tests.rs"]
mod tests;
