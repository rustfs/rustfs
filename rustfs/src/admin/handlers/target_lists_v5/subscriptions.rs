// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! On-demand expansion of one notification target. The directory and ARN
//! picker never enumerate buckets or inspect their notification documents.

use super::*;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::single_node_deployment,
    bucket_notifications_v5::revision,
    bucket_settings_v5::authenticate_settings_request,
    pagination_v5::{PageScope, invalid_page_token, page_size, valid_escapes},
    target_directory_v5::subscription_target,
};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata, metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::runtime::ECStore;
use crate::storage::authorization::authorize_bucket_setting_read;
use http::Method;
use percent_encoding::percent_decode_str;
use rustfs_gateway_types::persistence::parse_notification;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, s3_error};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) struct ListTargetSubscriptionsV5Handler;

const MAX_BUCKETS_PER_PAGE: usize = 50;
const GET_RULES: S3Action = S3Action::GetBucketNotificationAction;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}
fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Serialize)]
enum Filter {
    Equal(String),
    Contains(String),
}

impl Filter {
    fn parse(raw: &str) -> S3Result<Self> {
        let rest = raw.trim().strip_prefix("bucket").ok_or_else(invalid)?.trim_start();
        let (operator, value) = rest.split_at_checked(1).ok_or_else(invalid)?;
        let literal: String = serde_json::from_str(value.trim()).map_err(|_| invalid())?;
        match operator {
            "=" if check_valid_bucket_name_strict(&literal).is_ok() => Ok(Self::Equal(literal)),
            ":" if !literal.is_empty() => Ok(Self::Contains(literal.to_ascii_lowercase())),
            _ => Err(invalid()),
        }
    }

    fn matches(&self, bucket: &str) -> bool {
        match self {
            Self::Equal(name) => bucket == name,
            Self::Contains(part) => bucket.contains(part),
        }
    }
}

fn target_key(raw: &str) -> S3Result<String> {
    if !valid_escapes(raw) {
        return Err(invalid());
    }
    percent_decode_str(raw)
        .decode_utf8()
        .map(|key| key.into_owned())
        .map_err(|_| invalid())
}

#[derive(Serialize)]
struct Subscription {
    name: String,
    bucket: String,
    events: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    subscriptions: Vec<Subscription>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

struct Destination {
    key: String,
    arn: String,
}

struct Matches {
    revision: String,
    rows: Vec<Subscription>,
}

impl Destination {
    fn matches(&self, bucket: &str, incarnation: Uuid, revision: String, raw: &[u8]) -> S3Result<Matches> {
        let mut rows = Vec::new();
        if !raw.is_empty() {
            let config = parse_notification(raw).map_err(|_| unavailable())?;
            let routes = config.behavior();
            let mut seen = HashSet::new();
            for (kind, group) in [
                ("QUEUE", routes.queue_routes),
                ("TOPIC", routes.topic_routes),
                ("LAMBDA", routes.lambda_routes),
            ] {
                for (index, route) in group.into_iter().enumerate() {
                    if route.destination != self.arn {
                        continue;
                    }
                    if route.events.is_empty() || route.events.iter().any(|event| event.trim().is_empty()) {
                        return Err(unavailable());
                    }
                    // Identified rules keep their names across edits. A legacy
                    // rule without an ID exists only within this XML revision.
                    let id = route.id.as_deref().filter(|id| !id.trim().is_empty());
                    let position = id.is_none().then_some((&revision, index));
                    let identity =
                        serde_json::to_vec(&(&self.arn, bucket, incarnation, kind, id, position)).map_err(|_| unavailable())?;
                    let digest = Sha256::digest(identity);
                    if !seen.insert(digest) {
                        return Err(unavailable());
                    }
                    rows.push(Subscription {
                        name: format!("notificationTargets/{}/subscriptions/{}", self.key, faster_hex::hex_string(&digest)),
                        bucket: bucket.to_owned(),
                        events: route.events,
                    });
                }
            }
        }
        rows.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Matches { revision, rows })
    }
}

trait RuleSource {
    fn load(&mut self, bucket: &str) -> impl Future<Output = S3Result<Option<Matches>>> + Send;
}

struct BucketRules<'a> {
    target: &'a Destination,
    req: &'a mut AdminRequest,
    store: &'a Arc<ECStore>,
}

impl RuleSource for BucketRules<'_> {
    async fn load(&mut self, bucket: &str) -> S3Result<Option<Matches>> {
        let snapshot = BucketSettingsSnapshot::read(self.store.clone(), bucket)
            .await
            .map_err(|_| unavailable())?;
        match authorize_bucket_setting_read(self.req.envelope_mut(), bucket, GET_RULES, &snapshot).await {
            Ok(()) => {}
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => return Ok(None),
            Err(_) => return Err(unavailable()),
        }
        let row = snapshot.metadata().ok_or_else(unavailable)?;
        self.target
            .matches(bucket, row.bucket_incarnation_id, revision(row), &row.notification_config_xml)
            .map(Some)
    }
}

async fn access(req: &AdminRequest, bucket: &str, action: Action) -> S3Result<()> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        caller,
        info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
        vec![action],
        AdminResourceScope::bucket(bucket),
    )
    .await
}

async fn visible_buckets(req: &AdminRequest, store: &Arc<ECStore>, filter: Option<&Filter>) -> S3Result<Vec<String>> {
    let inventory = store
        .list_bucket_for_scanner(&BucketOptions {
            no_metadata: true,
            ..Default::default()
        })
        .await
        .map_err(|_| unavailable())?;
    if !inventory.topology_complete {
        return Err(unavailable());
    }
    let mut names = Vec::new();
    'buckets: for bucket in inventory.buckets {
        if BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) || filter.is_some_and(|f| !f.matches(&bucket.name))
        {
            continue;
        }
        // The admin authorizer accepts any action in one request. Require both before paging.
        for action in [
            Action::S3Action(S3Action::ListBucketAction),
            Action::AdminAction(AdminAction::GetBucketTargetAction),
        ] {
            match access(req, &bucket.name, action).await {
                Ok(()) => {}
                Err(error) if error.code() == &S3ErrorCode::AccessDenied => continue 'buckets,
                Err(_) => return Err(unavailable()),
            }
        }
        names.push(bucket.name);
    }
    names.sort_unstable();
    Ok(names)
}

#[derive(Default, Serialize, Deserialize)]
struct Position {
    bucket: usize,
    within: Option<(String, usize)>,
}

struct PageBudget {
    size: usize,
    remaining: usize,
}

impl PageBudget {
    fn new(size: usize) -> Self {
        Self {
            size,
            remaining: size.min(MAX_BUCKETS_PER_PAGE),
        }
    }

    fn can_restart(&self, query: &Query) -> bool {
        query.page_token.is_none() && self.remaining > 0
    }
}

// Each inspected bucket consumes budget, even when the caller cannot see its
// rules or there are no matches. Sparse pages can return an empty continuation.
async fn scan(
    names: &[String],
    budget: &mut PageBudget,
    cursor: Option<Position>,
    mut source: impl RuleSource,
) -> S3Result<(Vec<Subscription>, Option<Position>)> {
    if cursor.as_ref().is_some_and(|c| c.bucket >= names.len()) {
        return Err(invalid_page_token());
    }
    let mut position = cursor.unwrap_or_default();
    let size = budget.size;
    let mut rows = Vec::with_capacity(size);
    for bucket in names.iter().skip(position.bucket).take(budget.remaining) {
        budget.remaining -= 1;
        let Some(matched) = source.load(bucket).await? else {
            if position.within.is_some() {
                return Err(invalid_page_token());
            }
            position.bucket += 1;
            continue;
        };
        let start = match position.within.take() {
            Some((rev, offset)) if rev == matched.revision && offset > 0 && offset < matched.rows.len() => offset,
            Some(_) => return Err(invalid_page_token()),
            None => 0,
        };
        let count = matched.rows.len();
        let take = (size - rows.len()).min(count - start);
        rows.extend(matched.rows.into_iter().skip(start).take(take));
        if start + take < count {
            position.within = Some((matched.revision, start + take));
        } else {
            position.bucket += 1;
        }
        if rows.len() == size {
            break;
        }
    }
    Ok((rows, (position.bucket < names.len()).then_some(position)))
}

async fn list(mut req: AdminRequest, raw: &str) -> S3Result<AdminResponse> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let store = authenticate_settings_request(&mut req).await?;
    access(&req, "", Action::AdminAction(AdminAction::GetBucketTargetAction)).await?;
    if !single_node_deployment(&store) {
        return Err(unavailable());
    }
    let query: Query = parse_query(req.uri().query())?;
    let filter = query.filter.as_deref().map(Filter::parse).transpose()?;
    let mut budget = PageBudget::new(page_size(query.page_size.as_deref())?);
    let key = target_key(raw)?;
    let topology = store.topology_generation();
    let sys = store.instance_bucket_metadata_sys().await.map_err(|_| unavailable())?;
    // A completed PUT can still reclaim its old metadata while the first
    // page is being built. Discard an unstable page, never rebase a cursor.
    for attempt in 0..2 {
        if attempt > 0 {
            if !budget.can_restart(&query) || topology != store.topology_generation() {
                return Err(unavailable());
            }
            let current = authenticate_settings_request(&mut req).await?;
            if !Arc::ptr_eq(&store, &current) {
                return Err(unavailable());
            }
            access(&req, "", Action::AdminAction(AdminAction::GetBucketTargetAction)).await?;
        }
        let published = sys.summary_generation(&store);
        let (arn, generation) = subscription_target(&req, &app, &key).await?;
        let target = Destination { key: key.clone(), arn };
        let names = visible_buckets(&req, &store, filter.as_ref()).await?;
        let mut digest = Sha256::new();
        for name in &names {
            digest.update(name.as_bytes());
            digest.update([0]);
        }
        let scope = PageScope::new(
            &req,
            "ListTargetSubscriptions",
            &(
                &target.key,
                &target.arn,
                generation,
                topology,
                published,
                &filter,
                faster_hex::hex_string(&digest.finalize()),
            ),
        )?;
        let cursor = scope.decode(query.page_token.as_deref())?;
        if published != sys.summary_generation(&store) {
            continue;
        }
        let source = BucketRules {
            target: &target,
            req: &mut req,
            store: &store,
        };
        let (subscriptions, next) = scan(&names, &mut budget, cursor, source).await?;
        if topology != store.topology_generation()
            || !Arc::ptr_eq(&store, &app.object_store())
            || !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &app))
        {
            return Err(unavailable());
        }
        if published != sys.summary_generation(&store) {
            continue;
        }
        let next_page_token = next.as_ref().map(|cursor| scope.encode(cursor)).transpose()?;
        return owned_json_response(
            StatusCode::OK,
            &Page {
                subscriptions,
                next_page_token,
            },
        );
    }
    Err(unavailable())
}

#[async_trait::async_trait]
impl Operation for ListTargetSubscriptionsV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        if !req.body_is_known_empty() {
            return Err(invalid());
        }
        let target = params.get("target").ok_or_else(invalid)?;
        timeout(Duration::from_secs(10), list(req, target))
            .await
            .map_err(|_| unavailable())?
    }
}
