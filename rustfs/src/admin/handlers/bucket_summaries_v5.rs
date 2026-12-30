// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bucket discovery pages with independently authorized, read-only projections.

use super::bucket_settings_v5::{authenticate_engine_request, engine_name};
use super::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query};
use crate::admin::auth::{
    AdminResourceScope, action_credentials_from_envelope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope, ready_iam_handle_from_envelope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, metadata_sys::BucketSettingsSnapshot};
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::data_usage::AdminUsageSnapshot;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::bucket_policy_has_unconditional_public_grant;
use crate::auth::get_scoped_admin_condition_values;
use crate::storage::authorization::prepare_list_buckets_iam_authorization;
use futures::future::join_all;
use http::StatusCode;
use jiff::Timestamp;
use matchit::Params;
use rustfs_bucket_engine::EngineName;
use rustfs_credentials::Credentials;
use rustfs_data_usage::BucketUsageValueState;
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::sys::{IamSys, PreparedIamAuth};
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_policy::policy::probe::bucket_policy_probe_decision;
use rustfs_policy::policy::{Args, BucketPolicy, BucketPolicyArgs, Validator};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::time::Duration;
use time::format_description::well_known::Rfc3339;
use time::{OffsetDateTime, UtcOffset};
use tokio::time::timeout;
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Parameters {
    view: Option<String>,
    filter: Option<String>,
    order_by: Option<String>,
    engine: Option<EngineName>,
    prefix: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

enum Query {
    Summary(SummaryQuery),
    Engine {
        engine: EngineName,
        prefix: String,
        size: usize,
        token: Option<String>,
    },
}

struct SummaryQuery {
    view: View,
    filter: Option<Filter>,
    order: String,
    size: usize,
    token: Option<String>,
}

impl Query {
    fn parse(raw: Option<&str>) -> S3Result<Self> {
        let params: Parameters = parse_query(raw)?;
        let size = page_size(params.page_size.as_deref())?;
        let token = params.page_token;
        let view = match params.view.as_deref() {
            None | Some("FULL") => View::Full,
            Some("BASIC") => View::Basic,
            Some("CATALOG") => View::Catalog,
            Some("ENGINE") => {
                if params.filter.is_some() || params.order_by.is_some() {
                    return Err(s3_error!(InvalidArgument, "ENGINE accepts engine and prefix selectors only"));
                }
                let engine = params
                    .engine
                    .ok_or_else(|| s3_error!(InvalidArgument, "engine is required"))?;
                return Ok(Self::Engine {
                    engine,
                    prefix: params.prefix.unwrap_or_default(),
                    size,
                    token,
                });
            }
            _ => return Err(s3_error!(InvalidArgument, "invalid bucket summary view")),
        };
        if params.engine.is_some() || params.prefix.is_some() {
            return Err(s3_error!(InvalidArgument, "engine and prefix require the ENGINE view"));
        }
        let order = params.order_by.unwrap_or_else(|| "name".to_owned());
        match order.split_once(' ').unwrap_or((&order, "asc")) {
            ("name" | "bucket" | "createTime", "asc" | "desc") => {}
            _ => return Err(s3_error!(InvalidArgument, "invalid bucket summary order")),
        }
        Ok(Self::Summary(SummaryQuery {
            view,
            filter: params.filter.as_deref().map(Filter::parse).transpose()?,
            order,
            size,
            token,
        }))
    }
}

struct Entry {
    bucket: String,
    created: Option<OffsetDateTime>,
}

fn select_page(
    req: &AdminRequest,
    query: &SummaryQuery,
    entries: &mut [Entry],
) -> S3Result<(std::ops::Range<usize>, Option<String>)> {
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
    let scope = PageScope::new(req, "ListBucketSummaries", &(query.view, &query.filter, &query.order, snapshot))?;
    let cursor = scope.decode::<usize>(query.token.as_deref())?;
    if cursor.is_some_and(|start| start == 0 || start >= entries.len()) {
        return Err(invalid_page_token());
    }
    let start = cursor.unwrap_or_default();
    let end = start.saturating_add(query.size).min(entries.len());
    let next = (end < entries.len()).then(|| scope.encode(&end)).transpose()?;
    Ok((start..end, next))
}

struct FieldAccess<'a> {
    iam: &'a IamSys<ObjectStore>,
    prepared: PreparedIamAuth,
    args: Args<'a>,
    parent: &'a str,
}

impl FieldAccess<'_> {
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

pub(super) fn bucket_etag(deployment: Uuid, bucket: &str, incarnation: Uuid) -> String {
    let mut digest = Sha256::new();
    digest.update(deployment.as_bytes());
    digest.update(incarnation.as_bytes());
    digest.update(bucket.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

/// The scanner merges names in lexical order across sets. Discovery must not
/// present a partial inventory as a complete page, or expose private vector volumes.
async fn inventory_bucket_names(store: &ECStore) -> S3Result<impl Iterator<Item = String> + use<>> {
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
    Ok(listing
        .buckets
        .into_iter()
        .map(|entry| entry.name)
        .filter(|name| !BucketMetadata::is_canonical_vector_storage_bucket_id(name)))
}

fn summary_response(rows: Vec<Value>, next: Option<String>) -> S3Result<AdminResponse> {
    let mut response = json!({});
    response["bucketSummaries"] = Value::Array(rows);
    if let Some(token) = next {
        response["nextPageToken"] = Value::String(token);
    }
    owned_json_response(StatusCode::OK, &response)
}

#[derive(PartialEq, Eq)]
enum Candidate {
    Hidden,
    Visible,
    Match,
}

const ENGINE_SCAN_LIMIT: usize = 500;

async fn require_visible_bucket<'a, F>(names: impl Iterator<Item = &'a str>, probe: impl Fn(&'a str, bool) -> F) -> S3Result<()>
where
    F: Future<Output = S3Result<Candidate>>,
{
    for name in names {
        if probe(name, false).await? != Candidate::Hidden {
            return Ok(());
        }
    }
    Err(s3_error!(AccessDenied))
}

/// Scan the requested prefix and continuation first. A grant elsewhere matters
/// only when distinguishing an empty selection from a caller with no access.
async fn matching_buckets<'a, F>(
    names: &'a [String],
    size: usize,
    mut visible: bool,
    selected: impl Fn(&str) -> bool,
    probe: impl Fn(&'a str, bool) -> F,
) -> S3Result<(Vec<&'a str>, Option<&'a str>)>
where
    F: Future<Output = S3Result<Candidate>>,
{
    const CONCURRENCY: usize = 8;
    let mut found = Vec::with_capacity(size);
    let mut remaining = ENGINE_SCAN_LIMIT;
    let mut candidates = names.iter().map(String::as_str).filter(|name| selected(name));
    // A small, dense first page needs at most one extra read. If the first
    // batch misses, use the full read window even when only one row is missing.
    let mut limit = (size + 1).min(CONCURRENCY);
    while found.len() < size && remaining > 0 {
        let batch = candidates.by_ref().take(limit.min(remaining)).map(|name| {
            let read = probe(name, true);
            async move { (name, read.await) }
        });
        let results = join_all(batch).await;
        if results.is_empty() {
            break;
        }
        remaining -= results.len();
        for (name, result) in results {
            match result? {
                Candidate::Hidden => continue,
                Candidate::Visible => {}
                Candidate::Match if found.len() == size => return Ok((found, Some(name))),
                Candidate::Match => found.push(name),
            }
            visible = true;
        }
        limit = CONCURRENCY;
    }
    // Once access is established, never scan a hidden tail past the page
    // budget just to prove another visible bucket exists.
    if found.len() == size || remaining == 0 {
        for name in candidates {
            if remaining == 0 && visible {
                return Ok((found, Some(name)));
            }
            remaining = remaining.saturating_sub(1);
            if probe(name, false).await? != Candidate::Hidden {
                return Ok((found, Some(name)));
            }
        }
    }
    if !visible {
        require_visible_bucket(names.iter().map(String::as_str).filter(|name| !selected(name)), probe).await?;
    }
    Ok((found, None))
}

async fn engine_page(
    mut req: AdminRequest,
    engine: EngineName,
    prefix: String,
    size: usize,
    token: Option<String>,
) -> S3Result<AdminResponse> {
    let unavailable = || s3_error!(ServiceUnavailable, "bucket engine metadata unavailable");
    let store = authenticate_engine_request(&mut req).await?;
    let auth = prepare_list_buckets_iam_authorization(req.envelope()).await?;
    if auth.denies_all_without_policy_evaluation() || auth.is_list_all_my_buckets_explicitly_denied().await {
        return Err(s3_error!(AccessDenied));
    }
    let list_all = auth.try_is_allowed("", S3Action::ListAllMyBucketsAction, None).await?;
    // OPA has no local policy document. Only a per-bucket decision can
    // establish visibility when the provider does not grant ListAllMyBuckets.
    let potential = !list_all && auth.has_bucket_discovery_potential().await;
    if !list_all && !potential && !auth.needs_bucket_tags() {
        return Err(s3_error!(AccessDenied));
    }
    let generation = store.topology_generation();
    let names = inventory_bucket_names(&store).await?.collect::<Vec<_>>();
    let mut visible = list_all || (names.is_empty() && potential);
    let auth = &auth;
    let store = &store;
    let engine = engine.as_str();
    let probe = |bucket, check_engine: bool| async move {
        // Pin OPA's tags and the projected binding to one bucket incarnation.
        let snapshot = if !list_all && auth.needs_bucket_tags() {
            let snapshot = BucketSettingsSnapshot::read_for_engine_listing(store.clone(), bucket)
                .await
                .map_err(|_| unavailable())?;
            if snapshot.metadata().is_none() {
                return Ok(Candidate::Hidden);
            }
            Some(snapshot)
        } else {
            None
        };
        if !list_all {
            let tags = snapshot
                .as_ref()
                .map(BucketSettingsSnapshot::tags_for_engine_discovery)
                .transpose()
                .map_err(|_| unavailable())?;
            if !auth.try_is_allowed(bucket, S3Action::ListBucketAction, tags.as_ref()).await?
                && !auth
                    .try_is_allowed(bucket, S3Action::GetBucketLocationAction, tags.as_ref())
                    .await?
            {
                return Ok(Candidate::Hidden);
            }
        }
        let snapshot = match snapshot {
            Some(snapshot) => snapshot,
            None => BucketSettingsSnapshot::read_for_engine_listing(store.clone(), bucket)
                .await
                .map_err(|_| unavailable())?,
        };
        let Some(row) = snapshot.metadata() else {
            return Ok(Candidate::Hidden);
        };
        if !check_engine {
            return Ok(Candidate::Visible);
        }
        let name = engine_name(row)?;
        Ok(if name == engine {
            Candidate::Match
        } else {
            Candidate::Visible
        })
    };
    if token.is_some() && !visible {
        let all = names.iter().map(String::as_str);
        let inside = all.clone().filter(|name| name.starts_with(&prefix));
        let outside = all.filter(|name| !name.starts_with(&prefix));
        require_visible_bucket(inside.chain(outside), probe).await?;
        visible = true;
    }
    let scope = PageScope::new(&req, "ListBucketSummaries", &("ENGINE", engine, &prefix))?;
    let start = scope.decode::<String>(token.as_deref())?;
    let (matches, position) = matching_buckets(
        &names,
        size,
        visible,
        |name| name.starts_with(&prefix) && start.as_deref().is_none_or(|first| name >= first.trim_end()),
        probe,
    )
    .await?;
    // The next unexamined bucket may be private. Hide its length as well
    // as its name inside the opaque cursor.
    let next = position.map(|first| scope.encode(&format!("{first:<63}"))).transpose()?;
    if store.topology_generation() != generation {
        return Err(s3_error!(ServiceUnavailable, "bucket inventory changed"));
    }
    let rows = matches
        .iter()
        .map(|bucket| json!({"name":format!("buckets/{bucket}"), "bucket":bucket, "engine":engine}))
        .collect();
    summary_response(rows, next)
}

#[async_trait::async_trait]
impl Operation for ListBucketSummariesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = match Query::parse(req.uri().query())? {
            Query::Summary(query) => query,
            Query::Engine {
                engine,
                prefix,
                size,
                token,
            } => {
                return timeout(Duration::from_secs(10), engine_page(req, engine, prefix, size, token))
                    .await
                    .map_err(|_| s3_error!(ServiceUnavailable, "bucket engine discovery timed out"))?;
            }
        };
        let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (cred, owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &cred,
            owner,
            vec![Action::S3Action(S3Action::ListAllMyBucketsAction)],
            AdminResourceScope::bucket(""),
        )
        .await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let generation = store.topology_generation();
        let sys = store.instance_bucket_metadata_sys().await.ok();
        let metadata_generation = sys.as_ref().and_then(|sys| sys.summary_generation(&store));
        let mut entries = inventory_bucket_names(&store)
            .await?
            .filter(|name| query.filter.as_ref().is_none_or(|filter| filter.matches(name)))
            .map(|bucket| Entry { bucket, created: None })
            .collect::<Vec<_>>();
        // ListVolumes does not stat individual directories. Only a time sort
        // needs the creation keys for all matching names before pagination.
        if query.order.starts_with("createTime") && !entries.is_empty() {
            let names = entries.iter().map(|entry| entry.bucket.as_str()).collect::<Vec<_>>();
            let times = sys
                .as_ref()
                .ok_or_else(|| s3_error!(ServiceUnavailable))?
                .cached_bucket_creation_times(&store, &names)
                .await
                .ok_or_else(|| s3_error!(ServiceUnavailable, "Bucket creation times unavailable"))?;
            for (entry, time) in entries.iter_mut().zip(times) {
                entry.created = Some(time);
            }
        }
        let (range, next) = select_page(&req, &query, &mut entries)?;
        let page = &entries[range];
        let names = page.iter().map(|entry| entry.bucket.clone()).collect::<Vec<_>>();
        let index = match &sys {
            Some(sys) if metadata_generation.is_some() => sys.cached_bucket_summaries(&store, &names).await.ok(),
            Some(_) => Some(HashMap::new()),
            None => None,
        };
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
        let mut rows = Vec::with_capacity(page.len());
        let mut usage_ids = HashMap::new();
        let mut catalog_ready = None;
        for entry in page {
            let bucket = &entry.bucket;
            let mut row = json!({"name":format!("buckets/{bucket}"), "bucket":bucket});
            let metadata = index.as_ref().and_then(|map| map.get(bucket));
            if let Some(time) = metadata
                .and_then(|metadata| metadata.created())
                .and_then(|time| time.checked_to_offset(UtcOffset::UTC))
                .and_then(|time| time.format(&Rfc3339).ok())
            {
                row["createTime"] = json!(time);
            }
            if let Some(metadata) = metadata {
                row["etag"] = json!(bucket_etag(store.id, bucket, metadata.incarnation()));
            }
            let missing = if index.is_some() { "UNKNOWN" } else { "UNAVAILABLE" };
            match query.view {
                View::Basic => {}
                View::Full => {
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
        summary_response(rows, next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_summary_filters_and_order_have_explicit_whitelists() {
        assert!(matches!(
            Query::parse(None).unwrap(),
            Query::Summary(SummaryQuery { view: View::Full, .. })
        ));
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
            "view=BASIC&view=FULL",
            "view=BASIC&%76iew=FULL",
            "pageToken=a&pageToken=b",
            "orderBy=bucket%20down",
            "orderBy=usage",
            "view=CATALOG&",
            "view=ENGINE",
            "view=ENGINE&engine=KV-Cache",
            "view=ENGINE&engine=kv-cache&orderBy=createTime",
            "view=ENGINE&engine=object&filter=bucket%20%3D%20%22a%22",
            "view=ENGINE&engine=object&prefix=%FF",
            "view=ENGINE&engine=object&prefix=%",
            "view=FULL&engine=kv-cache",
            "prefix=app",
        ] {
            assert!(Query::parse(Some(invalid)).is_err());
        }
    }

    #[tokio::test]
    async fn bucket_summary_engine_page_stops_at_the_next_visible_candidate() {
        use std::cell::Cell;
        use std::future::ready;

        let names = (0..10_000).map(|index| format!("cache-{index:05}")).collect::<Vec<_>>();
        let checks = Cell::new(0);
        let reads = Cell::new(0);
        let (first, cursor) = matching_buckets(
            &names,
            1,
            false,
            |_| true,
            |name, check_engine| {
                checks.set(checks.get() + 1);
                if check_engine {
                    reads.set(reads.get() + 1);
                }
                ready(Ok(match name {
                    "cache-00000" if check_engine => Candidate::Match,
                    "cache-00002" => Candidate::Hidden,
                    _ => Candidate::Visible,
                }))
            },
        )
        .await
        .unwrap();
        assert_eq!(first, ["cache-00000"]);
        assert_eq!(checks.get(), 4);
        assert_eq!(reads.get(), 2);
        assert_eq!(cursor, Some("cache-00003"));

        let (last, cursor) = matching_buckets(
            &names,
            2,
            false,
            |name| name.starts_with("cache-0999") && name > "cache-09997",
            |name, _| {
                assert!(name >= "cache-09998", "unrelated permission check for {name}");
                ready(Ok(Candidate::Match))
            },
        )
        .await
        .unwrap();
        assert_eq!(last, ["cache-09998", "cache-09999"]);
        assert_eq!(cursor, None);
    }

    #[tokio::test]
    async fn bucket_summary_sparse_engine_pages_keep_reads_parallel_and_ordered() {
        use std::cell::Cell;

        let names = (0..32).map(|index| format!("cache-{index:02}")).collect::<Vec<_>>();
        let active = Cell::new(0);
        let peak = Cell::new(0);
        let (active, peak) = (&active, &peak);
        let read = |name, check_engine| async move {
            active.set(active.get() + 1);
            peak.set(peak.get().max(active.get()));
            tokio::task::yield_now().await;
            active.set(active.get() - 1);
            Ok(if check_engine && matches!(name, "cache-00" | "cache-15" | "cache-16" | "cache-31") {
                Candidate::Match
            } else {
                Candidate::Visible
            })
        };
        let (first, cursor) = matching_buckets(&names, 2, true, |_| true, read).await.unwrap();
        assert_eq!(first, ["cache-00", "cache-15"]);
        assert_eq!(peak.get(), 8);
        let start = cursor.expect("more matching buckets");
        let (last, cursor) = matching_buckets(&names, 2, true, |name| name >= start, read).await.unwrap();
        assert_eq!(last, ["cache-16", "cache-31"]);
        assert_eq!(cursor, None);
    }

    #[tokio::test]
    async fn bucket_summary_engine_empty_windows_are_bounded_and_resume_at_the_next_candidate() {
        use std::cell::Cell;
        use std::future::ready;

        let names = (0..10_000).map(|i| format!("bucket-{i:05}")).collect::<Vec<_>>();
        let reads = Cell::new(0);
        let probe = |name, check_engine| {
            reads.set(reads.get() + 1);
            ready(Ok(match name {
                "bucket-00500" => Candidate::Hidden,
                "bucket-00501" if check_engine => Candidate::Match,
                _ => Candidate::Visible,
            }))
        };
        let (empty, next) = matching_buckets(&names, 1, false, |_| true, probe).await.unwrap();
        assert!(empty.is_empty());
        assert_eq!(reads.get(), 500);
        let start = next.expect("more candidates");
        assert_eq!(start, "bucket-00500");
        let (page, _) = matching_buckets(&names, 1, false, |name| name >= start, probe).await.unwrap();
        assert_eq!(page, ["bucket-00501"]);
        reads.set(0);
        let (_, next) = matching_buckets(
            &names,
            1,
            false,
            |_| true,
            |name, _| {
                reads.set(reads.get() + 1);
                ready(Ok(if name == "bucket-00000" {
                    Candidate::Match
                } else {
                    Candidate::Hidden
                }))
            },
        )
        .await
        .unwrap();
        assert_eq!(reads.get(), 500);
        assert_eq!(next, Some("bucket-00500"));
    }

    #[tokio::test]
    async fn bucket_summary_engine_page_never_continues_for_hidden_buckets() {
        use std::future::ready;
        let names = ["allowed", "denied-a", "denied-b"].map(str::to_owned);
        let probe = |name, check_engine| {
            ready(Ok(match (name, check_engine) {
                ("allowed", true) => Candidate::Match,
                ("allowed", false) => Candidate::Visible,
                _ => Candidate::Hidden,
            }))
        };
        let (page, cursor) = matching_buckets(&names, 1, false, |_| true, probe).await.unwrap();
        assert_eq!(page, ["allowed"]);
        assert_eq!(cursor, None);
        let outside = matching_buckets(&names, 1, false, |name| name.starts_with("denied"), probe)
            .await
            .unwrap();
        assert_eq!(outside, (Vec::new(), None));
        let forbidden = matching_buckets(&names, 1, false, |_| false, |_, _| ready(Ok(Candidate::Hidden)))
            .await
            .unwrap_err();
        assert_eq!(forbidden.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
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
        fn bucket_summary_engine_selectors_are_decoded_once(engine in "[a-z][a-z0-9-]{0,31}", prefix in ".{0,64}") {
            let query = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("view", "ENGINE")
                .append_pair("engine", &engine)
                .append_pair("prefix", &prefix)
                .finish();
            let Query::Engine { engine: parsed, prefix: selected, size, token } = Query::parse(Some(&query)).unwrap() else {
                unreachable!("engine selection")
            };
            proptest::prop_assert_eq!(parsed.as_str(), engine);
            proptest::prop_assert_eq!(selected, prefix);
            proptest::prop_assert_eq!((size, token), (50, None));
            for key in ["engine", "%65ngine", "prefix", "view"] {
                let duplicate = format!("{query}&{key}=other");
                proptest::prop_assert!(Query::parse(Some(&duplicate)).is_err());
            }
        }

        #[test]
        fn bucket_summary_query_rejects_duplicate_selectors(extra in ".{0,128}") {
            for key in ["view", "filter", "orderBy", "pageSize", "pageToken"] {
                let query = format!("{key}=x&{key}={extra}");
                proptest::prop_assert!(Query::parse(Some(&query)).is_err());
            }
        }
    }
}
