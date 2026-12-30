// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read persisted engine names without loading an engine or exposing its configuration.

use super::bucket_settings_v5::{authenticate_settings_request, iam_access};
use super::bucket_summaries_v5::inventory_bucket_names;
use super::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::bucket::{
    metadata::{BucketMetadata, is_unreadable_config_error},
    metadata_sys::BucketSettingsSnapshot,
    utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::storage::authorization::{authorize_bucket_setting_read, prepare_list_buckets_iam_authorization};
use futures::{FutureExt, future::join_all};
use http::StatusCode;
use matchit::Params;
use rustfs_bucket_engine::{BucketEngineBinding, EngineName, OBJECT_ENGINE};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, timeout};

pub(super) struct GetBucketEngineV5Handler;
pub(super) struct ListBucketEnginesV5Handler;

fn engine_name(row: &BucketMetadata) -> S3Result<String> {
    let Some((bytes, _)) = row.engine_config() else {
        return Ok(OBJECT_ENGINE.to_owned());
    };
    let binding = BucketEngineBinding::from_slice(bytes)
        .map_err(|_| s3_error!(ServiceUnavailable, "bucket engine metadata unavailable"))?;
    Ok(binding.engine.into())
}

fn resource(bucket: &str, engine: &str) -> Value {
    json!({"name": format!("buckets/{bucket}/engine"), "bucket": bucket, "engine": engine})
}

/// Only the direct root identity can skip policy evaluation on an Admin request.
async fn authenticate_engine_request(req: &mut AdminRequest) -> S3Result<Arc<ECStore>> {
    let store = authenticate_settings_request(req).await?;
    let info = req.req_info_mut().ok_or_else(|| s3_error!(AccessDenied))?;
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    info.is_owner = info.is_owner && cred.session_token.is_empty() && !cred.is_service_account();
    Ok(store)
}

#[async_trait::async_trait]
impl Operation for GetBucketEngineV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
            return Err(s3_error!(NoSuchBucket));
        }
        if req.uri().query().is_some_and(|q| !q.is_empty()) {
            return Err(s3_error!(InvalidArgument, "unexpected bucket engine query"));
        }
        let store = authenticate_engine_request(&mut req).await?;
        let action = S3Action::GetBucketLocationAction;
        if let Ok(snapshot) = BucketSettingsSnapshot::read(store, bucket).await {
            match authorize_bucket_setting_read(req.envelope_mut(), bucket, action, &snapshot).await {
                Ok(()) => {
                    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
                    return owned_json_response(StatusCode::OK, &resource(bucket, &engine_name(row)?));
                }
                Err(error) if error.code() == &S3ErrorCode::AccessDenied => return Err(error),
                Err(_) => {}
            }
        }
        // Disclose a storage failure only to an independently authorized reader.
        iam_access(&req, bucket, vec![Action::S3Action(action)]).await?;
        Err(s3_error!(ServiceUnavailable, "bucket engine unavailable"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Query {
    engine: EngineName,
    #[serde(default)]
    prefix: String,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Serialize, Deserialize)]
enum Continuation {
    // No grant has been established. No rows may be returned in this state.
    Search { next: String, invalid: bool },
    // Recheck the scoped grant before opening the result position.
    Page { grant: Option<String>, position: String },
}

#[derive(PartialEq, Eq)]
enum Candidate {
    Hidden,
    Visible,
    Match,
}

const SCAN_LIMIT: usize = 500;
const CONCURRENCY: usize = 8;

struct Scan<'a> {
    prefix: &'a str,
    size: usize,
    global: bool,
    deadline: Instant,
}

#[derive(Default)]
struct Progress<'a> {
    rows: Vec<&'a str>,
    grant: Option<&'a str>,
    next: Option<String>,
    invalid: bool,
}

impl Scan<'_> {
    async fn page<'a, F>(
        &self,
        names: &'a [String],
        scope: &PageScope,
        token: Option<&str>,
        probe: impl Fn(&'a str, bool) -> F + Send + Sync,
    ) -> S3Result<Progress<'a>>
    where
        F: Future<Output = S3Result<Candidate>> + Send,
    {
        let mut progress = Progress::default();
        let start = match scope.decode::<Continuation>(token) {
            Ok(None) => None,
            Ok(Some(Continuation::Search { next, invalid })) => {
                progress.invalid = invalid;
                Some(next)
            }
            Ok(Some(Continuation::Page { grant, position })) => {
                if !self.global {
                    let index = grant
                        .as_ref()
                        .and_then(|name| names.binary_search(name).ok())
                        .ok_or_else(|| s3_error!(AccessDenied))?;
                    let bucket = &names[index];
                    if probe(bucket, false).await? == Candidate::Hidden {
                        return Err(s3_error!(AccessDenied));
                    }
                    progress.grant = Some(bucket);
                }
                scope.decode::<String>(Some(&position))?
            }
            Err(error) if self.global => return Err(error),
            Err(_) => {
                // Report invalid tokens only after establishing a live grant.
                progress.invalid = true;
                None
            }
        };
        self.search(names, start.as_deref().map(str::trim_end), progress, probe).await
    }

    async fn search<'a, F>(
        &self,
        names: &'a [String],
        start: Option<&str>,
        mut progress: Progress<'a>,
        probe: impl Fn(&'a str, bool) -> F + Send + Sync,
    ) -> S3Result<Progress<'a>>
    where
        F: Future<Output = S3Result<Candidate>> + Send,
    {
        // The grant recheck on a scoped continuation counts as a probe.
        let mut remaining = SCAN_LIMIT - usize::from(progress.grant.is_some());
        let mut advanced = false;
        // Only search outside the prefix if necessary to distinguish an empty
        // result from a caller without access to any bucket.
        let resume_outside = start.is_some_and(|name| !name.starts_with(self.prefix));
        for outside in [false, true] {
            if outside && (self.global || progress.grant.is_some()) {
                break;
            }
            if !outside && resume_outside {
                continue;
            }
            let lower = start.filter(|_| outside == resume_outside).unwrap_or_default();
            let first = names.partition_point(|name| name.as_str() < lower);
            let prefix = self.prefix;
            let mut candidates = names[first..]
                .iter()
                .map(String::as_str)
                .filter(move |name| name.starts_with(prefix) != outside);
            let mut limit = self.size.min(CONCURRENCY);
            while let Some(name) = candidates.next() {
                if remaining == 0 || progress.rows.len() == self.size || (advanced && Instant::now() >= self.deadline) {
                    progress.next = Some(format!("{name:<63}"));
                    return Ok(progress);
                }
                let batch: Vec<_> = std::iter::once(name)
                    .chain(candidates.by_ref())
                    .take(limit.min(remaining))
                    .collect();
                let reads: Vec<_> = batch.iter().map(|&name| probe(name, !outside && !progress.invalid)).collect();
                let results = join_all(reads).await;
                remaining -= results.len();
                advanced = true;
                for (name, result) in batch.into_iter().zip(results) {
                    if progress.rows.len() == self.size {
                        progress.next = Some(format!("{name:<63}"));
                        return Ok(progress);
                    }
                    let decision = result?;
                    if decision == Candidate::Hidden {
                        continue;
                    }
                    if progress.invalid {
                        return Err(invalid_page_token());
                    }
                    if !self.global {
                        progress.grant.get_or_insert(name);
                    }
                    if outside {
                        return Ok(progress);
                    }
                    if decision == Candidate::Match {
                        progress.rows.push(name);
                    }
                }
                // Sparse grants need parallel reads even when pageSize is one.
                limit = CONCURRENCY;
            }
        }
        if !self.global && progress.grant.is_none() {
            return Err(s3_error!(AccessDenied));
        }
        Ok(progress)
    }
}

impl Progress<'_> {
    fn response(self, scope: &PageScope, engine: &str, global: bool) -> S3Result<AdminResponse> {
        if !global && self.grant.is_none() {
            let next = self.next.ok_or_else(|| s3_error!(AccessDenied))?;
            let token = scope.encode(&Continuation::Search {
                next,
                invalid: self.invalid,
            })?;
            return owned_json_response(StatusCode::ACCEPTED, &json!({"nextPageToken": token}));
        }
        if self.invalid {
            return Err(invalid_page_token());
        }
        let mut response =
            json!({"bucketEngines": self.rows.into_iter().map(|bucket| resource(bucket, engine)).collect::<Vec<_>>()});
        if let Some(next) = self.next {
            let position = scope.encode(&next)?;
            let page = Continuation::Page {
                grant: self.grant.map(str::to_owned),
                position,
            };
            response["nextPageToken"] = json!(scope.encode(&page)?);
        }
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static SNAPSHOT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

async fn listing_snapshot(store: &Arc<ECStore>, bucket: &str) -> S3Result<Option<BucketSettingsSnapshot>> {
    #[cfg(test)]
    SNAPSHOT_READS.set(SNAPSHOT_READS.get() + 1);
    match BucketSettingsSnapshot::read_for_engine_listing(store.clone(), bucket).await {
        Ok(snapshot) => Ok(snapshot.metadata().is_some().then_some(snapshot)),
        Err(_) => Err(s3_error!(ServiceUnavailable, "bucket engine metadata unavailable")),
    }
}

async fn engine_page(
    mut req: AdminRequest,
    engine: EngineName,
    prefix: String,
    size: usize,
    token: Option<String>,
) -> S3Result<AdminResponse> {
    let deadline = Instant::now() + Duration::from_secs(6);
    let unavailable = || s3_error!(ServiceUnavailable, "bucket engine metadata unavailable");
    let store = authenticate_engine_request(&mut req).await?;
    let auth = prepare_list_buckets_iam_authorization(req.envelope()).await?;
    if auth.denies_all_without_policy_evaluation() || auth.is_list_all_my_buckets_explicitly_denied().await {
        return Err(s3_error!(AccessDenied));
    }
    let list_all = auth.try_is_allowed("", S3Action::ListAllMyBucketsAction, None).await?;
    // OPA has no local policy document. Only a per-bucket decision can
    // establish visibility when the provider does not grant ListAllMyBuckets.
    let potential = !list_all && auth.has_bucket_discovery_potential().boxed().await;
    if !list_all && !potential && !auth.needs_bucket_tags() {
        return Err(s3_error!(AccessDenied));
    }
    let generation = store.topology_generation();
    let mut names = inventory_bucket_names(&store).await?.collect::<Vec<_>>();
    names.sort_unstable();
    let auth = &auth;
    let store = &store;
    let engine = engine.as_str();
    let probe = move |bucket, check_engine: bool| async move {
        // Pin OPA's tags and the projected binding to one bucket incarnation.
        let snapshot = if !list_all && auth.needs_bucket_tags() {
            let Some(snapshot) = listing_snapshot(store, bucket).await? else {
                return Ok(Candidate::Hidden);
            };
            Some(snapshot)
        } else {
            None
        };
        if !list_all {
            let tags = match snapshot
                .as_ref()
                .map(BucketSettingsSnapshot::tags_for_engine_discovery)
                .transpose()
            {
                Ok(tags) => tags,
                Err(error) if is_unreadable_config_error(&error) => return Ok(Candidate::Hidden),
                Err(_) => return Err(unavailable()),
            };
            if !auth.try_is_allowed(bucket, S3Action::ListBucketAction, tags.as_ref()).await?
                && !auth
                    .try_is_allowed(bucket, S3Action::GetBucketLocationAction, tags.as_ref())
                    .await?
            {
                return Ok(Candidate::Hidden);
            }
        }
        let snapshot = match snapshot {
            Some(snapshot) => Some(snapshot),
            None => listing_snapshot(store, bucket).await?,
        };
        let Some(row) = snapshot.as_ref().and_then(BucketSettingsSnapshot::metadata) else {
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
    let scope = PageScope::new(&req, "ListBucketEngines", &(engine, &prefix))?;
    let scan = Scan {
        prefix: &prefix,
        size,
        global: list_all || (names.is_empty() && potential),
        deadline,
    };
    let progress = scan.page(&names, &scope, token.as_deref(), probe).boxed().await?;
    if store.topology_generation() != generation {
        return Err(s3_error!(ServiceUnavailable, "bucket inventory changed"));
    }
    progress.response(&scope, engine, scan.global)
}

#[async_trait::async_trait]
impl Operation for ListBucketEnginesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: Query = parse_query(req.uri().query())?;
        let size = page_size(query.page_size.as_deref())?;
        timeout(
            Duration::from_secs(10),
            engine_page(req, query.engine, query.prefix, size, query.page_token),
        )
        .await
        .map_err(|_| s3_error!(ServiceUnavailable, "bucket engine discovery timed out"))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    proptest::proptest! {
        #[test]
        fn bucket_engine_selectors_are_decoded_once(engine in "[a-z][a-z0-9-]{0,31}", prefix in ".{0,64}") {
            let query = url::form_urlencoded::Serializer::new(String::new())
                .append_pair("engine", &engine)
                .append_pair("prefix", &prefix)
                .finish();
            let parsed: Query = parse_query(Some(&query)).unwrap();
            proptest::prop_assert_eq!(parsed.engine.as_str(), engine);
            proptest::prop_assert_eq!(parsed.prefix, prefix);
            for key in ["engine", "%65ngine", "prefix", "view", "orderBy", "filter"] {
                let duplicate = format!("{query}&{key}=other");
                proptest::prop_assert!(parse_query::<Query>(Some(&duplicate)).is_err());
            }
        }
    }

    #[test]
    fn bucket_engine_query_requires_an_exact_engine_name() {
        for raw in [
            "",
            "prefix=x",
            "engine=",
            "engine=KV",
            "engine=kv%2Fcache",
            "engine=object&prefix=%FF",
            "engine=object&prefix=%",
        ] {
            assert!(parse_query::<Query>(Some(raw)).is_err(), "{raw}");
        }
    }

    #[tokio::test]
    async fn bucket_engine_permission_search_bounds_all_hidden_windows_and_prefix_fallback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let names = (0..10_001).map(|i| format!("test-{i:05}")).collect::<Vec<_>>();
        let scan = Scan {
            prefix: "test-04",
            global: false,
            size: 1,
            deadline: Instant::now() + Duration::from_secs(30),
        };
        let seen = AtomicUsize::new(0);
        let probe = |name: &str, selected| {
            seen.fetch_add(1, Ordering::Relaxed);
            assert_eq!(selected, name.starts_with(scan.prefix));
            std::future::ready(Ok(if name == "test-10000" {
                Candidate::Visible
            } else {
                Candidate::Hidden
            }))
        };
        let mut start = None::<String>;
        loop {
            let before = seen.load(Ordering::Relaxed);
            let page = scan
                .search(&names, start.as_deref().map(str::trim_end), Progress::default(), probe)
                .await
                .unwrap();
            assert!(page.rows.is_empty());
            assert!((1..=SCAN_LIMIT).contains(&(seen.load(Ordering::Relaxed) - before)));
            assert!(seen.load(Ordering::Relaxed) <= names.len());
            start = page.next;
            if start.is_none() {
                assert_eq!(page.grant, Some("test-10000"));
                break;
            }
            assert_eq!(start.as_ref().unwrap().len(), 63);
            assert!(page.grant.is_none());
        }
        assert_eq!(seen.load(Ordering::Relaxed), names.len());
        let denied = scan
            .search(&names, Some("test-10000"), Progress::default(), |_, _| async { Ok(Candidate::Hidden) })
            .await;
        assert!(matches!(denied, Err(error) if error.code() == &S3ErrorCode::AccessDenied));
    }

    #[tokio::test]
    async fn bucket_engine_slow_page_returns_the_first_unexamined_name() {
        let names = (0..20).map(|i| format!("test-{i:05}")).collect::<Vec<_>>();
        let scan = Scan {
            prefix: "",
            global: false,
            size: 2,
            deadline: Instant::now(),
        };
        let pending = scan
            .search(&names, None, Progress::default(), |_, _| async { Ok(Candidate::Hidden) })
            .await
            .unwrap();
        assert!(pending.grant.is_none());
        assert_eq!(pending.next.unwrap().trim_end(), names[2]);
    }
}
