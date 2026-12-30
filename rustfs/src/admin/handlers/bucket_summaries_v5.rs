// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bucket discovery pages with independently authorized, read-only projections.

use super::bucket_settings_v5::{authenticate_settings_request, engine_name};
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
use futures::future::try_join_all;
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

/// Read at most one extra match to decide whether a continuation is needed.
/// A permission check can call an external policy service. Keep both checks
/// and metadata reads limited to the candidates needed for this page.
async fn matching_buckets<A, M>(
    mut names: impl Iterator<Item = String>,
    size: usize,
    mut visible: bool,
    selected: impl Fn(&str) -> bool,
    mut authorized_bucket: impl FnMut(String) -> A,
    matching_bucket: impl Fn(String) -> M,
) -> S3Result<Vec<String>>
where
    A: Future<Output = Option<String>>,
    M: Future<Output = S3Result<Option<String>>>,
{
    let mut found = Vec::with_capacity(size + 1);
    while found.len() <= size {
        let limit = (size + 1 - found.len()).min(8);
        let mut batch = Vec::with_capacity(limit);
        for name in names.by_ref() {
            let include = selected(&name);
            // ListBuckets distinguishes a caller with no discovery rights from
            // one who can see a bucket outside the requested selection.
            if !include && visible {
                continue;
            }
            let Some(name) = authorized_bucket(name).await else {
                continue;
            };
            visible = true;
            if include {
                batch.push(matching_bucket(name));
                if batch.len() == limit {
                    break;
                }
            }
        }
        if batch.is_empty() {
            break;
        }
        found.extend(try_join_all(batch).await?.into_iter().flatten());
    }
    if !visible {
        return Err(s3_error!(AccessDenied));
    }
    Ok(found)
}

async fn engine_page(
    mut req: AdminRequest,
    engine: EngineName,
    prefix: String,
    size: usize,
    token: Option<String>,
) -> S3Result<AdminResponse> {
    let unavailable = || s3_error!(ServiceUnavailable, "bucket engine metadata unavailable");
    let store = authenticate_settings_request(&mut req).await?;
    let auth = prepare_list_buckets_iam_authorization(req.envelope()).await?;
    if auth.denies_all_without_policy_evaluation() || auth.is_list_all_my_buckets_explicitly_denied().await {
        return Err(s3_error!(AccessDenied));
    }
    let list_all = auth.is_allowed("", S3Action::ListAllMyBucketsAction).await;
    let scope = PageScope::new(&req, "ListBucketSummaries", &("ENGINE", &engine, &prefix))?;
    let after = scope.decode::<String>(token.as_deref())?;
    let generation = store.topology_generation();
    let mut names = inventory_bucket_names(&store).await?.peekable();
    let visible = list_all || (names.peek().is_none() && auth.has_bucket_discovery_potential().await);
    let mut matches = matching_buckets(
        names,
        size,
        visible,
        |name| name.starts_with(&prefix) && after.as_deref().is_none_or(|last| name > last),
        |name| {
            let auth = &auth;
            async move {
                (list_all
                    || auth.is_allowed(&name, S3Action::ListBucketAction).await
                    || auth.is_allowed(&name, S3Action::GetBucketLocationAction).await)
                    .then_some(name)
            }
        },
        |bucket| {
            let store = store.clone();
            let engine = engine.as_str();
            async move {
                let snapshot = BucketSettingsSnapshot::read(store, &bucket)
                    .await
                    .map_err(|_| unavailable())?;
                let name = engine_name(snapshot.metadata().ok_or_else(unavailable)?)?;
                Ok((name == engine).then_some(bucket))
            }
        },
    )
    .await?;
    let next = if matches.len() > size {
        matches.pop();
        matches.last().map(|last| scope.encode(last)).transpose()?
    } else {
        None
    };
    if store.topology_generation() != generation {
        return Err(s3_error!(ServiceUnavailable, "bucket inventory changed"));
    }
    let rows = matches
        .iter()
        .map(|bucket| json!({"name":format!("buckets/{bucket}"), "bucket":bucket, "engine":engine.as_str()}))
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
            } => return engine_page(req, engine, prefix, size, token).await,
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
    async fn bucket_summary_engine_page_stops_authorizing_after_one_extra_match() {
        let mut checks = 0;
        let names = (0..10_000).map(|index| format!("cache-{index:05}"));
        let found = matching_buckets(
            names,
            1,
            false,
            |_| true,
            |name| {
                checks += 1;
                std::future::ready((name != "cache-00001").then_some(name))
            },
            |name| std::future::ready(Ok((name != "cache-00002").then_some(name))),
        )
        .await
        .unwrap();
        assert_eq!(found, ["cache-00000", "cache-00003"]);
        assert_eq!(checks, 4);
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
