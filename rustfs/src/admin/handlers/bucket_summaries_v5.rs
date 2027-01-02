// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bucket discovery pages with independently authorized, read-only projections.

use super::pagination_v5::{PageScope, invalid_page_token, page_size};
use crate::admin::auth::{
    AdminResourceScope, action_credentials_from_envelope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope, ready_iam_handle_from_envelope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::bucket::metadata::BucketMetadata;
use crate::admin::storage_api::bucket::metadata_sys::read_scoped_listing_snapshot;
use crate::admin::storage_api::contract::bucket::{BucketKind, BucketOptions};
use crate::admin::storage_api::data_usage::AdminUsageSnapshot;
use crate::admin::storage_api::metadata_sys::{BucketMetadataSys, CachedBucketSummary};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::bucket_policy_has_unconditional_public_grant;
use crate::app::vector_usecase::list_vector_buckets_for_admin;
use crate::auth::get_scoped_admin_condition_values;
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_credentials::Credentials;
use rustfs_data_usage::BucketUsageValueState;
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::sys::{IamSys, PreparedIamAuth};
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_policy::policy::probe::bucket_policy_probe_decision;
use rustfs_policy::policy::{Args, BucketPolicy, BucketPolicyArgs, Validator};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use time::format_description::well_known::Rfc3339;
use time::{OffsetDateTime, UtcOffset};
use tokio::time::timeout;
use url::form_urlencoded;
use uuid::Uuid;

pub(super) struct ListBucketSummariesV5Handler;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
enum View {
    Basic,
    Full,
    Catalog,
}

#[derive(Debug, Serialize)]
enum Filter {
    Equal(String),
    Contains(String),
}

impl Filter {
    fn parse(input: &str) -> S3Result<Self> {
        let invalid = || s3_error!(InvalidArgument, "invalid bucket filter");
        let (field, value) = input.split_once(['=', ':']).ok_or_else(invalid)?;
        let operator = input.as_bytes()[field.len()];
        let literal: String = serde_json::from_str(value.trim()).map_err(|_| invalid())?;
        match (field.trim(), operator) {
            ("bucket", b':') => Ok(Self::Contains(literal.to_ascii_lowercase())),
            ("bucket", b'=') => Ok(Self::Equal(literal)),
            ("name", b'=') => Ok(Self::Equal(literal.strip_prefix("buckets/").ok_or_else(invalid)?.to_owned())),
            _ => Err(invalid()),
        }
    }

    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Equal(value) => name == value,
            Self::Contains(value) => name.to_ascii_lowercase().contains(value),
        }
    }
}

#[derive(Debug)]
struct Query {
    kind: Option<BucketKind>,
    prefix: Option<String>,
    view: View,
    filter: Option<Filter>,
    order: String,
    size: usize,
    token: Option<String>,
}

impl Query {
    fn parse(raw: Option<&str>) -> S3Result<Self> {
        let mut params = HashMap::new();
        let raw = raw.unwrap_or_default();
        if !raw.is_empty() && raw.split('&').any(str::is_empty) {
            return Err(s3_error!(InvalidArgument, "empty query parameter"));
        }
        for (key, value) in form_urlencoded::parse(raw.as_bytes()) {
            if !matches!(key.as_ref(), "view" | "kind" | "prefix" | "filter" | "orderBy" | "pageSize" | "pageToken")
                || params.insert(key.into_owned(), value.into_owned()).is_some()
            {
                return Err(s3_error!(InvalidArgument, "unknown or duplicate query parameter"));
            }
        }
        let kind = match params.get("kind").map(String::as_str) {
            None => None,
            Some("GENERAL") => Some(BucketKind::General),
            Some("TABLE") => Some(BucketKind::Table),
            Some("VECTOR") => Some(BucketKind::Vector),
            _ => return Err(s3_error!(InvalidArgument, "invalid bucket kind")),
        };
        let view = match params.get("view").map(String::as_str) {
            None | Some("FULL") => View::Full,
            Some("BASIC") => View::Basic,
            Some("CATALOG") => View::Catalog,
            _ => return Err(s3_error!(InvalidArgument, "invalid bucket summary view")),
        };
        let order = params.remove("orderBy").unwrap_or_else(|| "name".to_owned());
        match order.split_once(' ').unwrap_or((&order, "asc")) {
            ("name" | "bucket" | "createTime", "asc" | "desc") => {}
            _ => return Err(s3_error!(InvalidArgument, "invalid bucket summary order")),
        }
        let prefix = params.remove("prefix");
        if kind == Some(BucketKind::Vector) {
            if view == View::Catalog
                || !matches!(order.as_str(), "name" | "name asc" | "bucket" | "bucket asc")
                || params.contains_key("filter")
            {
                return Err(s3_error!(InvalidArgument, "vector buckets support prefix and ascending name order"));
            }
        } else if prefix.is_some() {
            return Err(s3_error!(InvalidArgument, "prefix requires VECTOR"));
        }
        Ok(Self {
            kind,
            prefix,
            view,
            filter: params.get("filter").map(|value| Filter::parse(value)).transpose()?,
            order,
            size: page_size(params.get("pageSize").map(String::as_str))?,
            token: params.remove("pageToken"),
        })
    }
}

struct Entry {
    bucket: String,
    created: Option<OffsetDateTime>,
}

fn page_start(req: &AdminRequest, query: &Query, entries: &mut [Entry]) -> S3Result<(PageScope, usize)> {
    let by_time = query.order.starts_with("createTime");
    let descending = query.order.ends_with(" desc");
    entries.sort_unstable_by(|a, b| {
        let order = if by_time {
            a.created.cmp(&b.created)
        } else {
            a.bucket.cmp(&b.bucket)
        };
        let order = if descending { order.reverse() } else { order };
        order.then_with(|| a.bucket.cmp(&b.bucket))
    });
    let mut hash = Sha256::new();
    for entry in entries.iter() {
        hash.update(entry.bucket.as_bytes());
        hash.update([0]);
        hash.update(entry.created.map_or(0, |time| time.unix_timestamp_nanos()).to_be_bytes());
    }
    let snapshot = faster_hex::hex_string(&hash.finalize());
    let selection = (query.view, &query.filter, &query.order, snapshot);
    let scope = match query.kind {
        Some(kind) => PageScope::new(req, "ListBucketSummaries", &(kind, selection))?,
        None => PageScope::new(req, "ListBucketSummaries", &selection)?,
    };
    let cursor = scope.decode::<usize>(query.token.as_deref())?;
    if cursor.is_some_and(|start| start == 0 || start >= entries.len()) {
        return Err(invalid_page_token());
    }
    Ok((scope, cursor.unwrap_or_default()))
}

async fn vector_page(req: &AdminRequest, query: Query) -> S3Result<AdminResponse> {
    let scope = PageScope::new(req, "ListBucketSummaries", &(query.kind, query.view, &query.prefix, &query.order))?;
    let cursor = scope.decode::<String>(query.token.as_deref())?;
    let page = list_vector_buckets_for_admin(req.envelope(), query.prefix, cursor, query.size).await?;
    let mut rows = Vec::with_capacity(page.vector_buckets.len());
    for item in page.vector_buckets {
        let bucket = item.vector_bucket_name;
        let created = OffsetDateTime::from_unix_timestamp_nanos((item.creation_time * 1e9) as i128)
            .ok()
            .and_then(|time| time.format(&Rfc3339).ok())
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        rows.push(json!({
            "name":format!("vectorBuckets/{bucket}"), "bucket":bucket,
            "kind":"VECTOR", "arn":item.vector_bucket_arn, "createTime":created
        }));
    }
    let mut response = json!({"bucketSummaries":rows});
    if let Some(next) = page.next_token {
        response["nextPageToken"] = json!(scope.encode(&next)?);
    }
    owned_json_response(StatusCode::OK, &response)
}

/// Use the serving instance's peer-reloaded bucket metadata. Only cold
/// candidates require storage reads, bounded independently of the page size.
async fn read_candidates(
    store: &Arc<ECStore>,
    sys: &BucketMetadataSys,
    names: &[String],
) -> S3Result<HashMap<String, CachedBucketSummary>> {
    let mut rows = sys
        .cached_bucket_summaries(store, names)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let missing = names.iter().filter(|name| !rows.contains_key(*name)).collect::<Vec<_>>();
    for batch in missing.chunks(16) {
        let metadata = futures::future::try_join_all(batch.iter().map(|name| sys.read_bucket_summary(store, name)))
            .await
            .map_err(|_| s3_error!(ServiceUnavailable, "Bucket metadata unavailable"))?;
        for (name, row) in batch.iter().zip(metadata) {
            if let Some(row) = row {
                rows.insert((**name).clone(), row);
            }
        }
    }
    Ok(rows)
}

type SummaryPage = (Vec<String>, HashMap<String, CachedBucketSummary>, Option<String>);

async fn typed_page(
    req: &AdminRequest,
    query: &Query,
    kind: BucketKind,
    store: &Arc<ECStore>,
    sys: &BucketMetadataSys,
    access: &FieldAccess<'_>,
    entries: &mut [Entry],
) -> S3Result<SummaryPage> {
    let by_time = query.order.starts_with("createTime");
    let (scope, start) = page_start(req, query, entries)?;
    let mut names = Vec::with_capacity(query.size);
    let mut page = HashMap::new();
    let batch_size = query.size.clamp(16, 128);
    for (offset, candidates) in entries[start..].chunks(batch_size).enumerate() {
        let allowed = if by_time {
            candidates.iter().map(|entry| entry.bucket.clone()).collect()
        } else {
            access.classifiable(candidates).await?
        };
        let mut index = read_candidates(store, sys, &allowed).await?;
        for (position, entry) in candidates.iter().enumerate() {
            let Some(row) = index.remove(&entry.bucket) else { continue };
            if by_time && row.created() != entry.created {
                return Err(s3_error!(ServiceUnavailable, "Bucket inventory changed"));
            }
            if row.bucket_kind().map_err(|_| s3_error!(ServiceUnavailable))? != kind {
                continue;
            }
            if names.len() == query.size {
                let next = scope.encode(&(start + offset * batch_size + position))?;
                return Ok((names, page, Some(next)));
            }
            names.push(entry.bucket.clone());
            page.insert(entry.bucket.clone(), row);
        }
    }
    Ok((names, page, None))
}

struct FieldAccess<'a> {
    iam: &'a IamSys<ObjectStore>,
    prepared: PreparedIamAuth,
    args: Args<'a>,
    parent: &'a str,
}

impl FieldAccess<'_> {
    async fn classifiable(&self, entries: &[Entry]) -> S3Result<Vec<String>> {
        let mut allowed = Vec::with_capacity(entries.len());
        for entry in entries {
            match self
                .check(&entry.bucket, &[Action::AdminAction(AdminAction::GetTableBucketAction)])
                .await
            {
                Ok(()) => allowed.push(entry.bucket.clone()),
                Err("PERMISSION_DENIED") => {}
                Err(_) => return Err(s3_error!(ServiceUnavailable, "Bucket kind authorization unavailable")),
            }
        }
        Ok(allowed)
    }

    async fn check(&self, bucket: &str, actions: &[Action]) -> Result<(), &'static str> {
        // An external evaluator has no bulk authorization API. Do not contact
        // it once per field per row or substitute a local IAM decision.
        if self.prepared.uses_policy_plugin() {
            return Err("UNAVAILABLE");
        }
        let mut denied = "PERMISSION_DENIED";
        for &action in actions {
            let args = Args {
                action,
                bucket,
                ..self.args.clone()
            };
            if self.prepared.has_unknown_probe_conditions(&args).await {
                denied = "UNKNOWN";
            } else if self.iam.eval_prepared(&self.prepared, &args).await {
                return Ok(());
            }
        }
        Err(denied)
    }

    async fn policy_status(&self, bucket: &str, policy: &BucketPolicy) -> Result<(), &'static str> {
        let action = Action::S3Action(S3Action::GetBucketPolicyStatusAction);
        if self.prepared.uses_policy_plugin() {
            return Err("UNAVAILABLE");
        }
        // As in the S3 GetBucketPolicyStatus gate, a bucket Deny binds both
        // the signing key and the parent of derived credentials, even for owners.
        let args = BucketPolicyArgs {
            bucket,
            action,
            is_owner: true,
            account: self.args.account,
            groups: self.args.groups,
            conditions: self.args.conditions,
            object: "",
        };
        for account in [self.args.account, self.parent].into_iter().filter(|value| !value.is_empty()) {
            match bucket_policy_probe_decision(policy, &BucketPolicyArgs { account, ..args.clone() }).await {
                Some(true) => {}
                Some(false) => return Err("PERMISSION_DENIED"),
                None => return Err("UNKNOWN"),
            }
        }
        let mut iam_args = Args {
            action,
            bucket,
            ..self.args.clone()
        };
        if self.prepared.has_unknown_probe_conditions(&iam_args).await {
            return Err("UNKNOWN");
        }
        if self
            .iam
            .try_eval_prepared(&self.prepared, &iam_args)
            .await
            .map_err(|_| "PERMISSION_DENIED")?
        {
            return Ok(());
        }
        iam_args.deny_only = true;
        if !self.prepared.permits_bucket_policy_probe_fallback()
            || (self.prepared.combined_policy_for_view().is_some() && self.prepared.probe_decision(&iam_args).await != Some(true))
        {
            return Err("PERMISSION_DENIED");
        }
        match bucket_policy_probe_decision(
            policy,
            &BucketPolicyArgs {
                is_owner: self.args.is_owner,
                ..args
            },
        )
        .await
        {
            Some(true) => Ok(()),
            Some(false) => Err("PERMISSION_DENIED"),
            None => Err("UNKNOWN"),
        }
    }
}

async fn is_public(policy: &BucketPolicy, bucket: &str, conditions: &HashMap<String, Vec<String>>) -> bool {
    for (action, object) in [
        (S3Action::ListBucketAction, ""),
        (S3Action::PutObjectAction, ""),
        (S3Action::GetObjectAction, "*"),
    ] {
        if policy
            .is_allowed(&BucketPolicyArgs {
                bucket,
                action: Action::S3Action(action),
                is_owner: false,
                account: "",
                groups: &None,
                conditions,
                object,
            })
            .await
        {
            return true;
        }
    }
    bucket_policy_has_unconditional_public_grant(policy, bucket)
}

// A peer's discovery cache cannot certify a deletion. Read only the
// authorized page, bound the number of concurrent quorum reads, and omit
// the conditional action for each unverified or engine-backed bucket.
async fn distributed_bucket_identities(store: &Arc<ECStore>, names: &[String]) -> HashMap<String, Uuid> {
    let mut identities = HashMap::new();
    for batch in names.chunks(16) {
        let reads = batch.iter().map(|name| read_scoped_listing_snapshot(store, name, false));
        for (name, snapshot) in batch.iter().zip(futures::future::join_all(reads).await) {
            if let Ok(snapshot) = snapshot {
                identities.insert(name.clone(), snapshot.bucket_incarnation);
            }
        }
    }
    identities
}

// A stale kind or creation time must not be paired with a replacement
// bucket's deletion token, even though that token itself would be valid.
fn distributed_etag(deployment: Uuid, bucket: &str, current: Uuid, discovered: Option<Uuid>) -> Option<String> {
    (!current.is_nil() && discovered.is_none_or(|id| id == current)).then(|| bucket_etag(deployment, bucket, current))
}

pub(super) fn bucket_etag(deployment: Uuid, bucket: &str, incarnation: Uuid) -> String {
    let mut digest = Sha256::new();
    digest.update(deployment.as_bytes());
    digest.update(incarnation.as_bytes());
    digest.update(bucket.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

#[async_trait::async_trait]
impl Operation for ListBucketSummariesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = Query::parse(req.uri().query())?;
        let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (cred, owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        if query.kind == Some(BucketKind::Vector) {
            return vector_page(&req, query).await;
        }
        let owner = owner && cred.session_token.is_empty() && !cred.is_service_account();
        let action = if query.kind == Some(BucketKind::Table) {
            Action::AdminAction(AdminAction::GetTableBucketAction)
        } else {
            Action::S3Action(S3Action::ListAllMyBucketsAction)
        };
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &cred,
            owner,
            vec![action],
            AdminResourceScope::bucket(""),
        )
        .await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let generation = store.topology_generation();
        let sys = store.instance_bucket_metadata_sys().await.ok();
        let metadata_generation = sys.as_ref().and_then(|sys| sys.summary_generation(&store));
        // Discovery returns volume names and creation times without fetching
        // per-bucket metadata. As in S3 ListBuckets, vector storage is private.
        let listing = timeout(
            Duration::from_secs(5),
            store.list_bucket_for_scanner(&BucketOptions {
                no_metadata: true,
                ..Default::default()
            }),
        )
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
        .map_err(|_| s3_error!(ServiceUnavailable))?;
        if !listing.topology_complete
            && (listing.divergent_buckets.is_empty()
                || listing
                    .divergent_buckets
                    .iter()
                    .any(|name| !BucketMetadata::is_canonical_vector_storage_bucket_id(name)))
        {
            return Err(s3_error!(ServiceUnavailable, "Bucket inventory incomplete"));
        }
        let mut entries = listing
            .buckets
            .into_iter()
            .filter(|entry| !BucketMetadata::is_canonical_vector_storage_bucket_id(&entry.name))
            .filter(|entry| query.filter.as_ref().is_none_or(|filter| filter.matches(&entry.name)))
            .map(|entry| Entry {
                bucket: entry.name,
                created: None,
            })
            .collect::<Vec<_>>();
        let root = action_credentials_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let iam = ready_iam_handle_from_envelope(Some(req.envelope()))?;
        let conditions = get_scoped_admin_condition_values(
            req.headers(),
            &cred,
            req.policy_source_addr(),
            req.client_info(),
            &root.access_key,
            |user| iam.user_group_memberships(user),
        );
        let anonymous = get_scoped_admin_condition_values(
            req.headers(),
            &Credentials::default(),
            req.policy_source_addr(),
            req.client_info(),
            &root.access_key,
            |_| Vec::new(),
        );
        let args = Args {
            account: &cred.access_key,
            groups: &cred.groups,
            action: Action::None,
            conditions: &conditions,
            is_owner: owner,
            claims: cred.claims_or_empty(),
            deny_only: false,
            bucket: "",
            object: "",
        };
        let prepared = rustfs_iam::sys::with_scoped_root_credentials(Some(root), iam.prepare_auth(&args)).await;
        let access = FieldAccess {
            iam: &iam,
            prepared,
            args,
            parent: &cred.parent_user,
        };
        let delegated = ["rustfs:table-bucket", "rustfs:table-id", "rustfs:credential-scope-prefix"]
            .iter()
            .any(|claim| cred.claims_or_empty().contains_key(*claim));
        if query.kind.is_some() && delegated {
            return Err(s3_error!(AccessDenied));
        }
        // Only a time sort needs metadata from the whole candidate set. Keep
        // just the keys until the page is known, including on distributed stores.
        if query.order.starts_with("createTime") && !entries.is_empty() {
            let sys = sys.as_ref().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let mut ordered = Vec::with_capacity(entries.len());
            for batch in entries.chunks(128) {
                let allowed = if query.kind.is_some() {
                    access.classifiable(batch).await?
                } else {
                    batch.iter().map(|entry| entry.bucket.clone()).collect()
                };
                let rows = read_candidates(&store, sys, &allowed).await?;
                for bucket in allowed {
                    let Some(row) = rows.get(&bucket) else {
                        if query.kind.is_some() {
                            continue;
                        }
                        return Err(s3_error!(ServiceUnavailable, "Bucket creation times unavailable"));
                    };
                    if let Some(kind) = query.kind {
                        if row.bucket_kind().map_err(|_| s3_error!(ServiceUnavailable))? != kind {
                            continue;
                        }
                    } else if row.created().is_none() {
                        return Err(s3_error!(ServiceUnavailable, "Bucket creation times unavailable"));
                    }
                    // Legacy volumes have no timestamp. Keep them in typed pages
                    // and use the bucket name to break ties between unknown dates.
                    ordered.push(Entry {
                        bucket,
                        created: row.created(),
                    });
                }
            }
            entries = ordered;
        }
        let (names, index, next) = if let Some(kind) = query.kind {
            let sys = sys.as_ref().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let (names, index, next) = typed_page(&req, &query, kind, &store, sys, &access, &mut entries).await?;
            (names, Some(index), next)
        } else {
            let (scope, start) = page_start(&req, &query, &mut entries)?;
            let end = (start + query.size).min(entries.len());
            let next = (end < entries.len()).then(|| scope.encode(&end)).transpose()?;
            let names = entries[start..end]
                .iter()
                .map(|entry| entry.bucket.clone())
                .collect::<Vec<_>>();
            let index = match &sys {
                Some(sys) if metadata_generation.is_some() => sys.cached_bucket_summaries(&store, &names).await.ok(),
                Some(sys) if query.view == View::Catalog || query.order.starts_with("createTime") => {
                    read_candidates(&store, sys, &names).await.ok()
                }
                Some(_) => Some(HashMap::new()),
                None => None,
            };
            (names, index, next)
        };
        let distributed_ids = if query.view == View::Full
            && metadata_generation.is_none()
            && !super::admin_v5::single_node_deployment(&store)
            && super::admin_v5::supports_revisioned_writes(&store)
            && !req
                .disabled_v5_methods
                .as_deref()
                .is_some_and(|methods| methods.iter().any(|name| name == "DeleteBucket"))
        {
            distributed_bucket_identities(&store, &names).await
        } else {
            HashMap::new()
        };
        let mut rows = Vec::with_capacity(names.len());
        let mut usage_ids = HashMap::new();
        let mut catalog_ready = None;
        for bucket in &names {
            let mut row = json!({"name":format!("buckets/{bucket}"), "bucket":bucket});
            if let Some(kind) = query.kind {
                row["kind"] = json!(if kind == BucketKind::Table { "TABLE" } else { "GENERAL" });
            }
            let metadata = index.as_ref().and_then(|map| map.get(bucket));
            if let Some(time) = metadata
                .and_then(|metadata| metadata.created())
                .and_then(|time| time.checked_to_offset(UtcOffset::UTC))
                .and_then(|time| time.format(&Rfc3339).ok())
            {
                row["createTime"] = json!(time);
            }
            // Peer discovery rows alone never certify policy, usage or an etag.
            let certified = metadata.filter(|row| metadata_generation.is_some() && !row.incarnation().is_nil());
            if let Some(metadata) = certified {
                row["etag"] = json!(bucket_etag(store.id, bucket, metadata.incarnation()));
            } else if let Some(current) = distributed_ids.get(bucket)
                && let Some(etag) = distributed_etag(store.id, bucket, *current, metadata.map(CachedBucketSummary::incarnation))
            {
                row["etag"] = json!(etag);
            }
            let missing = if index.is_some() { "UNKNOWN" } else { "UNAVAILABLE" };
            match query.view {
                View::Basic => {}
                View::Full => {
                    let metadata = certified;
                    let state = match metadata.map(|metadata| metadata.policy()) {
                        Some(Ok(Some(policy))) if policy.is_valid().is_ok() => match access.policy_status(bucket, policy).await {
                            Ok(()) => {
                                row["isPublic"] = json!(is_public(policy, bucket, &anonymous).await);
                                "AVAILABLE"
                            }
                            Err(state) => state,
                        },
                        other => match access
                            .check(bucket, &[Action::S3Action(S3Action::GetBucketPolicyStatusAction)])
                            .await
                        {
                            Err(state) => state,
                            Ok(()) => match other {
                                None => missing,
                                Some(Ok(None)) => "NOT_CONFIGURED",
                                _ => "UNAVAILABLE",
                            },
                        },
                    };
                    row["policyStatus"] = json!({"state":state});
                    let usage = access
                        .check(
                            bucket,
                            &[
                                Action::AdminAction(AdminAction::DataUsageInfoAdminAction),
                                Action::S3Action(S3Action::ListBucketAction),
                            ],
                        )
                        .await;
                    match (usage, metadata) {
                        (Err(state), _) => row["usage"] = json!({"state":state}),
                        (_, None) => row["usage"] = json!({"state":missing}),
                        (_, Some(metadata)) => {
                            usage_ids.insert(bucket.clone(), metadata.incarnation().to_string());
                        }
                    }
                }
                View::Catalog => {
                    let permission = if delegated {
                        Err("PERMISSION_DENIED")
                    } else {
                        access
                            .check(bucket, &[Action::AdminAction(AdminAction::GetTableBucketAction)])
                            .await
                    };
                    let state = match (permission, metadata) {
                        (Err(state), _) => state,
                        (_, None) => missing,
                        (_, Some(_))
                            if !*catalog_ready.get_or_insert_with(|| {
                                crate::app::table_usecase::table_catalog_store_from_envelope(req.envelope()).is_ok()
                            }) =>
                        {
                            "UNAVAILABLE"
                        }
                        (_, Some(metadata)) => {
                            row["catalog"] = json!({"enabled":metadata.table_bucket_enabled(), "disableSupported":true});
                            "AVAILABLE"
                        }
                    };
                    row["catalogStatus"] = json!({"state":state});
                }
            }
            rows.push(row);
        }
        if !usage_ids.is_empty() {
            let usage = timeout(Duration::from_secs(5), AdminUsageSnapshot::load_for_page(store.clone(), &usage_ids))
                .await
                .ok()
                .and_then(Result::ok);
            for (name, row) in names.iter().zip(&mut rows) {
                if !usage_ids.contains_key(name) {
                    continue;
                }
                let Some(sample) = usage.as_ref().and_then(|samples| samples.get(name)) else {
                    let state = if usage.is_some() { "UNKNOWN" } else { "UNAVAILABLE" };
                    row["usage"] = json!({"state":state});
                    continue;
                };
                let time = sample
                    .usage_certification
                    .and_then(|cert| Timestamp::try_from(cert.certified_at).ok());
                let stale = sample.usage_value_state == Some(BucketUsageValueState::Carried);
                if stale && time.is_none() {
                    row["usage"] = json!({"state":"UNKNOWN"});
                    continue;
                }
                row["usage"] = json!({"state":"AVAILABLE"});
                if let Some(time) = time {
                    row["usage"]["sampleTime"] = json!(time);
                }
                if stale {
                    row["usage"]["stale"] = json!(true);
                }
                row["usedBytes"] = json!(sample.size.to_string());
                row["objectCount"] = json!(sample.objects_count.to_string());
            }
        }
        if store.topology_generation() != generation
            || sys.as_ref().and_then(|sys| sys.summary_generation(&store)) != metadata_generation
        {
            return Err(s3_error!(ServiceUnavailable, "Bucket inventory changed"));
        }
        let mut response = json!({"bucketSummaries":rows});
        if let Some(next) = next {
            response["nextPageToken"] = json!(next);
        }
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_summary_filters_and_order_have_explicit_whitelists() {
        assert_eq!(Query::parse(None).unwrap().view, View::Full);
        assert_eq!(Query::parse(None).unwrap().kind, None);
        let vector = Query::parse(Some("kind=VECTOR&prefix=vec&view=BASIC")).unwrap();
        assert_eq!(vector.kind, Some(BucketKind::Vector));
        assert_eq!(vector.prefix.as_deref(), Some("vec"));
        for filter in [r#"bucket : "LPH""#, r#"bucket = "alpha""#, r#"name = "buckets/alpha""#] {
            let filter = Filter::parse(filter).unwrap();
            assert!(filter.matches("alpha"));
            assert!(!filter.matches("beta"));
        }
        for invalid in [
            r#"name = "alpha""#,
            r#"bucket > "x""#,
            "bucket : x",
            r#"bucket = "a" AND bucket = "b""#,
        ] {
            assert!(Filter::parse(invalid).is_err());
        }
        for invalid in [
            "kind=general",
            "kind=TABLE&kind=GENERAL",
            "kind=DIRECTORY",
            "kind=",
            "kind=VECTOR&view=CATALOG",
            "kind=VECTOR&orderBy=name%20desc",
            "kind=VECTOR&filter=bucket%3D%22alpha%22",
            "kind=TABLE&prefix=alpha",
            "view=BASIC&view=FULL",
            "view=BASIC&%76iew=FULL",
            "pageToken=a&pageToken=b",
            "orderBy=bucket%20down",
            "orderBy=usage",
            "view=CATALOG&",
        ] {
            assert!(Query::parse(Some(invalid)).is_err());
        }
    }

    #[test]
    #[serial_test::serial]
    fn distributed_etags_require_an_authoritative_listing_identity() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::storage_api::startup::bucket_metadata::init_bucket_metadata_sys;

        crate::app::gating_test_env::run_isolated_root_test("bucket-summary-etags", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            let bucket = "listed-identity";
            store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
            let listing = read_scoped_listing_snapshot(&store, bucket, false).await.unwrap();
            let rows = distributed_bucket_identities(&store, &[bucket.to_owned(), "absent-identity".to_owned()]).await;
            assert_eq!(rows.len(), 1);
            let current = rows[bucket];
            assert_eq!(current, listing.bucket_incarnation);
            let expected = bucket_etag(store.id, bucket, current);
            for discovered in [None, Some(current)] {
                assert_eq!(distributed_etag(store.id, bucket, current, discovered).as_ref(), Some(&expected));
            }
            for stale in [Uuid::new_v4(), Uuid::nil()] {
                assert_eq!(distributed_etag(store.id, bucket, current, Some(stale)), None);
            }
            assert_eq!(distributed_etag(store.id, bucket, Uuid::nil(), None), None);
        });
    }

    #[test]
    fn bucket_summary_etag_is_bound_to_the_bucket_generation() {
        let deployment = Uuid::new_v4();
        let generation = Uuid::new_v4();
        let current = bucket_etag(deployment, "alpha", generation);
        assert_ne!(current, bucket_etag(deployment, "alpha", Uuid::new_v4()));
        assert_ne!(current, bucket_etag(deployment, "beta", generation));
        assert_ne!(current, bucket_etag(Uuid::new_v4(), "alpha", generation));
    }

    proptest::proptest! {
        #[test]
        fn bucket_summary_query_rejects_duplicate_selectors(extra in ".{0,128}") {
            for key in ["view", "kind", "prefix", "filter", "orderBy", "pageSize", "pageToken"] {
                let query = format!("{key}=x&{key}={extra}");
                proptest::prop_assert!(Query::parse(Some(&query)).is_err());
            }
        }
    }
}
