// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Admin object pages retain the S3 listing's scope, table isolation and native cursor.

use super::inspection_v5::bind_tag_conditions;
use super::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_region, object_store_from_envelope};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::bucket::{metadata_sys::read_scoped_listing_snapshot, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::sse::{SseKmsPrincipal, SseKmsPrincipalExt as _, authorize_sse_kms_object_read};
use crate::admin::utils::owned_json_response;
use crate::app::RequestEnvelope;
use crate::app::bucket_usecase::{DefaultBucketUsecase, list_objects::listed_etag_owned};
use crate::app::metadata_listing::{self, MetadataListing};
use crate::storage::access_owned::listing_multipart::authorize_list_objects_v2;
use crate::storage::authorization::{AuthorizationRequest as _, authorize_bucket_request, authorize_object_request};
use crate::storage::sse::validate_ssec_for_read;
use crate::storage::storage_api::StorageObjectInfo;
use http::{StatusCode, Uri};
use matchit::Params;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_INCLUDE_DELETED, SUFFIX_SOURCE_PROXY_REQUEST, get_header, insert_header};
use serde::{Deserialize, Serialize};
use time::{UtcOffset, format_description::well_known::Rfc3339};
use url::form_urlencoded;

pub(super) struct ListObjectEntriesV5Handler;

// Bound both sparse searches and backends that advance without emitting any entries.
const MAX_SCAN_PAGES: usize = 8;
const MAX_SCAN_ENTRIES: usize = 1000;

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum DeletedView {
    #[default]
    Hide,
    Show,
    Only,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Query {
    prefix: Option<String>,
    delimiter: Option<String>,
    #[serde(default)]
    deleted_view: DeletedView,
    search: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
    include_actions: Option<bool>,
}

impl Query {
    fn parse(query: Option<&str>) -> S3Result<Self> {
        parse_query(query)
    }

    fn listing_uri(&self, bucket: &str, size: usize) -> S3Result<Uri> {
        // Preserve absent versus explicitly empty condition keys. Search never
        // narrows the IAM prefix and the page token never becomes a policy input.
        let mut query = form_urlencoded::Serializer::new(String::new());
        query.append_pair("list-type", "2").append_pair("max-keys", &size.to_string());
        if let Some(prefix) = &self.prefix {
            query.append_pair("prefix", prefix);
        }
        if let Some(delimiter) = &self.delimiter {
            query.append_pair("delimiter", delimiter);
        }
        format!("/{bucket}?{}", query.finish())
            .parse()
            .map_err(|_| s3_error!(InvalidArgument))
    }

    async fn authorize(&self, req: &AdminRequest, bucket: &str, size: usize) -> S3Result<RequestEnvelope> {
        self.authorize_with_suppression(req, bucket, size, false).await
    }

    async fn authorize_probe(&self, req: &AdminRequest, bucket: &str, size: usize) -> S3Result<RequestEnvelope> {
        self.authorize_with_suppression(req, bucket, size, true).await
    }

    async fn authorize_with_suppression(
        &self,
        req: &AdminRequest,
        bucket: &str,
        size: usize,
        suppress_denial: bool,
    ) -> S3Result<RequestEnvelope> {
        let mut listing = req.envelope().fork_for_authorization();
        if suppress_denial && let Some(info) = listing.req_info_mut() {
            info.suppress_denial_log = true;
            info.suppress_denial_audit = true;
        }
        *listing.uri_mut() = self.listing_uri(bucket, size)?;
        // Both the S3 access hook and the listing use case consume this header.
        // A client-supplied legacy header must not override deletedView.
        let include_deleted = if self.deleted_view == DeletedView::Hide {
            "false"
        } else {
            "true"
        };
        insert_header(listing.headers_mut(), SUFFIX_INCLUDE_DELETED, include_deleted);
        if let Some(slot) = req.envelope().server_context() {
            // The ordinary V2 hook also pins the on-demand migration source
            // before its policy decision. A server request cannot bind it later.
            authorize_list_objects_v2(slot, &mut listing, bucket).await?;
        } else {
            metadata_listing::authorize(&mut listing, MetadataListing::ListObjectsV2, bucket).await?;
        }
        Ok(listing)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ObjectEntry {
    object: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size_bytes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_modified: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
    delete_marker: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_actions: Option<Vec<&'static str>>,
}

#[derive(Serialize)]
struct SectionStatus {
    state: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PrefixActions {
    prefix: String,
    allowed_actions: Vec<&'static str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Entries {
    #[serde(skip_serializing_if = "Option::is_none")]
    prefix_actions: Option<Vec<PrefixActions>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bucket_etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    actions_status: Option<SectionStatus>,
    object_entries: Vec<ObjectEntry>,
    common_prefixes: Vec<String>,
    versioning: SectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    versioning_mode: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn matches_name(name: &str, prefix: &str, term: &str) -> bool {
    name.strip_prefix(prefix).is_some_and(|relative| {
        !(relative.is_empty() && prefix.ends_with('/')) && (term.is_empty() || relative.to_lowercase().contains(term))
    })
}

fn snapshot_error(error: StorageError) -> S3Error {
    match error {
        StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
        _ => s3_error!(ServiceUnavailable, "bucket listing unavailable"),
    }
}

async fn entry_actions(req: &AdminRequest, bucket: &str, object: &StorageObjectInfo) -> S3Result<Vec<&'static str>> {
    // Both objects:inspect and objectDownloads reject delete markers and SSE-C
    // objects without customer encryption headers.
    if object.delete_marker || validate_ssec_for_read(&object.user_defined, None, None).is_err() {
        return Ok(Vec::new());
    }
    let mut check = req
        .envelope()
        .fork_for_object_operation(http::Method::GET, http::Uri::default(), http::HeaderMap::new());
    if let Some(info) = check.req_info_mut() {
        info.suppress_denial_log = true;
        info.suppress_denial_audit = true;
    }
    bind_tag_conditions(&mut check, bucket, &object.name, None, object)?;
    let can_read = authorize_object_request(&mut check, bucket, &object.name, None, Action::S3Action(S3Action::GetObjectAction))
        .await
        .is_ok();
    let can_download = if can_read {
        match SseKmsPrincipal::from_request(&check) {
            Some(principal) => authorize_sse_kms_object_read(Some(&principal), &object.user_defined)
                .await
                .is_ok(),
            None => false,
        }
    } else {
        false
    };
    let can_inspect = if can_read {
        true
    } else {
        let mut allowed = false;
        for action in [
            S3Action::GetObjectTaggingAction,
            S3Action::GetObjectRetentionAction,
            S3Action::GetObjectLegalHoldAction,
        ] {
            if authorize_object_request(&mut check, bucket, &object.name, None, Action::S3Action(action))
                .await
                .is_ok()
            {
                allowed = true;
                break;
            }
        }
        allowed
    };
    let mut actions = Vec::new();
    if can_download {
        actions.push("DOWNLOAD");
    }
    if can_inspect {
        actions.push("INSPECT");
    }
    if can_download {
        actions.push("PREVIEW");
    }
    Ok(actions)
}

#[async_trait::async_trait]
impl Operation for ListObjectEntriesV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some() {
            return Err(s3_error!(InvalidArgument, "source proxy requests cannot list admin entries"));
        }
        let query = Query::parse(req.uri().query())?;
        let management = crate::admin::route_table::is_object_api_path(req.uri().path());
        if !management && query.include_actions.is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let actions = query.include_actions.unwrap_or(false);
        let size = page_size(query.page_size.as_deref())?;
        let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        // Capture the generation before authorization without disclosing even
        // its existence until ListBucket succeeds. Read no optional sections.
        let snapshot = read_scoped_listing_snapshot(&store, bucket, false).await;
        let mut listing = query.authorize(&req, bucket, size).await?;
        crate::bucket_engine::dispatch::refuse_unrouted(bucket, "ListObjectEntries")?;
        let snapshot = snapshot.map_err(snapshot_error)?;
        let scope = PageScope::new(
            &req,
            "ListObjectEntries",
            &(
                bucket,
                snapshot.bucket_incarnation,
                listing.table_list_access().map(|access| &access.snapshot_fingerprint),
                &query.prefix,
                &query.delimiter,
                &query.search,
                query.deleted_view,
            ),
        )?;
        let mut marker = scope.decode::<(String, usize)>(query.page_token.as_deref())?;
        let mut object_entries = Vec::new();
        let mut common_prefixes = Vec::new();
        let prefix = query.prefix.as_deref().unwrap_or_default();
        let term = query.search.as_deref().unwrap_or_default().trim().to_lowercase();
        let mut budget = MAX_SCAN_ENTRIES;
        for _ in 0..MAX_SCAN_PAGES {
            let filled = object_entries.len() + common_prefixes.len();
            // A native continuation advances past the whole backend page. Never
            // fetch more than can still fit, even when every remaining row matches.
            let capacity = size.saturating_sub(filled).min(budget);
            if capacity == 0 {
                break;
            }
            let page = DefaultBucketUsecase::list_object_entries_page(
                store.clone(),
                &mut listing,
                bucket,
                prefix,
                query.delimiter.as_deref(),
                i32::try_from(capacity).map_err(|_| s3_error!(InvalidArgument))?,
                marker.as_ref().map(|(cursor, width)| (cursor.as_str(), *width)),
            )
            .await
            .map_err(|err| {
                if marker.is_some() && err.code() == &S3ErrorCode::InvalidArgument {
                    invalid_page_token()
                } else {
                    err
                }
            })?;
            let scanned = page.objects.len() + page.prefixes.len();
            if scanned > capacity {
                return Err(s3_error!(ServiceUnavailable, "listing exceeded page size"));
            }
            budget -= scanned;
            for object in page.objects {
                if !matches_name(&object.name, prefix, &term)
                    || (object.delete_marker && query.deleted_view == DeletedView::Hide)
                    || (!object.delete_marker && query.deleted_view == DeletedView::Only)
                {
                    continue;
                }
                let size_bytes = (!object.delete_marker).then(|| object.get_actual_size_or_physical().to_string());
                let revision = if management {
                    super::object_versions_v5::version_revision(snapshot.bucket_incarnation, &object.name, &object).ok()
                } else {
                    None
                };
                let allowed_actions = if actions {
                    Some(entry_actions(&req, bucket, &object).await?)
                } else {
                    None
                };
                let content_etag = if object.delete_marker {
                    None
                } else {
                    listed_etag_owned(object.etag, &object.user_defined).map(|tag| tag.opaque_tag().to_owned())
                };
                object_entries.push(ObjectEntry {
                    revision,
                    allowed_actions,
                    object: object.name,
                    size_bytes,
                    last_modified: object
                        .mod_time
                        .and_then(|time| time.checked_to_offset(UtcOffset::UTC))
                        .and_then(|time| time.format(&Rfc3339).ok()),
                    content_etag,
                    version_id: object
                        .version_id
                        .filter(|id| query.deleted_view != DeletedView::Hide && !id.is_nil())
                        .map(|id| id.to_string()),
                    delete_marker: object.delete_marker,
                });
            }
            // ONLY retains directory navigation, just like the existing browser.
            common_prefixes.extend(page.prefixes.into_iter().filter(|name| matches_name(name, prefix, &term)));
            if !page.is_truncated {
                marker = None;
                break;
            }
            let next = page
                .next_continuation_token
                .filter(|next| !next.is_empty() && marker.as_ref().is_none_or(|(current, _)| current != next))
                .ok_or_else(|| s3_error!(ServiceUnavailable, "invalid listing progress"))?;
            marker = Some((next, capacity));
        }
        let mut versioning = req.envelope().fork_for_authorization();
        if let Some(info) = versioning.req_info_mut() {
            info.suppress_denial_log = true;
            info.suppress_denial_audit = true;
        }
        let version_auth =
            authorize_bucket_request(&mut versioning, bucket, Action::S3Action(S3Action::GetBucketVersioningAction)).await;
        let observed = read_scoped_listing_snapshot(&store, bucket, version_auth.is_ok())
            .await
            .map_err(snapshot_error)?;
        if observed.bucket_incarnation != snapshot.bucket_incarnation {
            return Err(s3_error!(ServiceUnavailable, "bucket changed during listing"));
        }
        let (state, versioning_mode) = match version_auth {
            Err(err) if err.code() == &S3ErrorCode::AccessDenied => ("PERMISSION_DENIED", None),
            Err(_) => ("UNAVAILABLE", None),
            Ok(()) => match observed.versioning {
                Ok(Some(config)) => match config.status.as_deref() {
                    Some("Enabled") => ("AVAILABLE", Some("ENABLED")),
                    Some("Suspended") => ("AVAILABLE", Some("SUSPENDED")),
                    _ => ("UNKNOWN", None),
                },
                Ok(None) => ("NOT_CONFIGURED", None),
                Err(_) => ("UNAVAILABLE", None),
            },
        };

        let mut prefix_actions = actions.then(Vec::new);
        if let Some(projections) = &mut prefix_actions {
            // Check the same list request as ZIP expansion. Individual
            // members still need independent read access on redemption.
            for prefix in &common_prefixes {
                let probe = Query {
                    prefix: Some(prefix.clone()),
                    delimiter: None,
                    deleted_view: DeletedView::Hide,
                    search: None,
                    page_size: None,
                    page_token: None,
                    include_actions: None,
                };
                let allowed = probe
                    .authorize_probe(&req, bucket, 1000)
                    .await
                    .is_ok_and(|auth| auth.table_list_access().is_none());
                projections.push(PrefixActions {
                    prefix: prefix.clone(),
                    allowed_actions: if allowed { vec!["DOWNLOAD"] } else { Vec::new() },
                });
            }
        }
        let result = Entries {
            prefix_actions,
            bucket_etag: management
                .then(|| super::bucket_summaries_v5::bucket_etag(store.id, bucket, snapshot.bucket_incarnation)),
            actions_status: actions.then_some(SectionStatus { state: "AVAILABLE" }),
            object_entries,
            common_prefixes,
            versioning: SectionStatus { state },
            versioning_mode,
            next_page_token: marker.as_ref().map(|marker| scope.encode(marker)).transpose()?,
        };
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn object_entries_query_rejects_invalid_or_ambiguous_inputs() {
        for raw in [
            "prefix=%",
            "search=%Fg",
            "prefix=%F0%80%80%80",
            "prefix=a&&search=b",
            "unknown=true",
            "prefix=one&prefix=two",
            "delimiter=%2F&delimiter=",
            "search=&search=x",
            "pageSize=1&pageSize=2",
            "pageToken=a&pageToken=b",
            "deletedView=HIDE&deletedView=ONLY",
            "deletedView=include",
        ] {
            assert!(Query::parse(Some(raw)).is_err(), "{raw}");
        }
        let parsed = Query::parse(Some("deletedView=ONLY&delimiter=%2F&prefix=%E6%A1%B6%2F%2B%252F%20")).unwrap();
        assert_eq!(parsed.prefix.as_deref(), Some("桶/+%2F "));
        assert_eq!(parsed.delimiter.as_deref(), Some("/"));
        assert!(parsed.deleted_view == DeletedView::Only);
    }

    #[test]
    fn object_entries_search_never_expands_the_prefix_or_matches_the_parent() {
        assert!(!matches_name("private/name", "private/", "private"));
        assert!(!matches_name("other/private/name", "private/", "name"));
        assert!(!matches_name("private/", "private/", ""));
        assert!(matches_name("private/MiX+%/目录", "private/", "mix+%"));
        assert!(matches_name("private/key", "private/key", ""));
    }

    proptest! {
        #[test]
        fn object_entries_policy_and_execution_share_the_decoded_prefix(prefix in ".{0,120}") {
            let raw = form_urlencoded::Serializer::new(String::new()).append_pair("prefix", &prefix).finish();
            let query = Query::parse(Some(&raw)).unwrap();
            let uri = query.listing_uri("bucket", 50).unwrap();
            let applied = form_urlencoded::parse(uri.query().unwrap().as_bytes()).any(|(key, value)| key == "prefix" && value == prefix);
            prop_assert_eq!(query.prefix.as_deref(), Some(prefix.as_str()));
            prop_assert!(applied);
            let repeated = format!("{raw}&{raw}");
            prop_assert!(Query::parse(Some(&repeated)).is_err());
        }
    }

    #[test]
    #[serial_test::serial]
    fn entry_actions_bind_listed_tags_and_enforce_ssec_kms_and_quiet_probes() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectIO as _;
        use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
        use crate::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
        use crate::storage::sse::{RecordingKmsKeyAuthorizer, TestAuthorizationHooks, sse_kms_object_metadata};
        use crate::storage_api::startup::bucket_metadata::init_bucket_metadata_sys;
        use rustfs_iam::store::{Store as _, UserType};
        use rustfs_madmin::AddOrUpdateUserReq;
        use rustfs_madmin::user::AccountStatus;
        use rustfs_policy::policy::Policy;
        use rustfs_policy::policy::action::KmsAction;
        use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tracing::instrument::WithSubscriber as _;
        use tracing_subscriber::layer::SubscriberExt as _;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }
        struct DenialLogCounter(Arc<AtomicUsize>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for DenialLogCounter {
            fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
                if event.metadata().target().contains("authorization") && *event.metadata().level() <= tracing::Level::WARN {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        crate::app::gating_test_env::run_isolated_root_test("object-entries-actions-unit", || async {
            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            store
                .make_bucket("entries-unit", &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            // Store inverted on-disk tag ("private") to prove entry_actions uses listed user_tags, not a storage tag RPC.
            store
                .put_object(
                    "entries-unit",
                    "listed-tag.txt",
                    &mut StoragePutObjReader::from_vec(b"data".to_vec()),
                    &StorageObjectOptions {
                        user_defined: [(AMZ_OBJECT_TAGGING.to_owned(), "security=private".to_owned())].into(),
                        ..Default::default()
                    },
                )
                .await
                .expect("put object");

            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            for (user, policy_json) in [
                (
                    "tag-reader",
                    serde_json::json!({
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Action": ["s3:GetObject"],
                            "Resource": "arn:aws:s3:::entries-unit/*",
                            "Condition": {
                                "StringEquals": {
                                    "s3:ExistingObjectTag/security": "public"
                                }
                            }
                        }]
                    }),
                ),
                (
                    "tags-only",
                    serde_json::json!({
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Action": ["s3:GetObjectTagging"],
                            "Resource": "arn:aws:s3:::entries-unit/*"
                        }]
                    }),
                ),
            ] {
                iam.create_user(
                    user,
                    &AddOrUpdateUserReq {
                        secret_key: "secret-key-12345".to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create user");
                iam.set_policy(
                    user,
                    Policy::parse_config(&serde_json::to_vec(&policy_json).unwrap()).expect("parse policy"),
                )
                .await
                .expect("set policy");
                iam.policy_db_set(user, UserType::Reg, false, user)
                    .await
                    .expect("attach policy");
            }

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "entries-unit-root".to_owned(),
                secret_key: "entries-unit-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            let make_req = |user: &str, hooks: Option<TestAuthorizationHooks>| {
                let mut builder =
                    TestRequest::new(http::Method::GET, "/rustfs/admin/buckets/entries-unit/objectEntries?includeActions=true")
                        .credentials(user, "secret-key-12345", None);
                if let Some(hooks) = hooks {
                    builder = builder.extension(hooks);
                }
                let mut req = builder.build();
                req.install_req_info(ReqInfo {
                    cred: Some(rustfs_credentials::Credentials {
                        access_key: user.to_owned(),
                        secret_key: "secret-key-12345".to_owned(),
                        status: "on".to_owned(),
                        ..Default::default()
                    }),
                    is_owner: false,
                    region: current_region(),
                    ..Default::default()
                });
                req
            };

            let listed_public = StorageObjectInfo {
                bucket: "entries-unit".to_owned(),
                name: "listed-tag.txt".to_owned(),
                user_tags: Arc::new("security=public".to_owned()),
                ..Default::default()
            };
            let listed_private = StorageObjectInfo {
                bucket: "entries-unit".to_owned(),
                name: "listed-tag.txt".to_owned(),
                user_tags: Arc::new("security=private".to_owned()),
                ..Default::default()
            };
            let ssec_object = StorageObjectInfo {
                bucket: "entries-unit".to_owned(),
                name: "ssec.bin".to_owned(),
                user_tags: Arc::new("security=public".to_owned()),
                user_defined: Arc::new(HashMap::from([
                    ("x-amz-server-side-encryption-customer-algorithm".to_owned(), "AES256".to_owned()),
                    (
                        "x-amz-server-side-encryption-customer-key-md5".to_owned(),
                        "AAAAAAAAAAAAAAAAAAAAAA==".to_owned(),
                    ),
                ])),
                ..Default::default()
            };
            let kms_object = StorageObjectInfo {
                bucket: "entries-unit".to_owned(),
                name: "kms.bin".to_owned(),
                user_tags: Arc::new("security=public".to_owned()),
                user_defined: Arc::new(sse_kms_object_metadata()),
                ..Default::default()
            };

            let denial_warnings = Arc::new(AtomicUsize::new(0));
            let subscriber = tracing_subscriber::registry().with(DenialLogCounter(Arc::clone(&denial_warnings)));
            async {
                let reader = make_req("tag-reader", None);
                // Uses listed user_tags ("public") rather than on-disk tag ("private").
                assert_eq!(
                    entry_actions(&reader, "entries-unit", &listed_public).await.unwrap(),
                    vec!["DOWNLOAD", "INSPECT", "PREVIEW"]
                );
                // Denied tag probe must suppress WARN logs and audit.
                assert_eq!(entry_actions(&reader, "entries-unit", &listed_private).await.unwrap(), Vec::<&str>::new());
                // SSE-C object must advertise no actions.
                assert_eq!(entry_actions(&reader, "entries-unit", &ssec_object).await.unwrap(), Vec::<&str>::new());

                // Unauthorized SSE-KMS object must not advertise DOWNLOAD or PREVIEW (INSPECT remains metadata-only).
                let deny_kms = RecordingKmsKeyAuthorizer::new(false);
                let denied_kms_req = make_req(
                    "tag-reader",
                    Some(TestAuthorizationHooks {
                        enforced: true,
                        authorizer: deny_kms.clone(),
                    }),
                );
                assert_eq!(
                    entry_actions(&denied_kms_req, "entries-unit", &kms_object).await.unwrap(),
                    vec!["INSPECT"]
                );
                assert_eq!(deny_kms.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_owned())]);

                // Authorized SSE-KMS object advertises DOWNLOAD, INSPECT, PREVIEW.
                let allow_kms = RecordingKmsKeyAuthorizer::new(true);
                let allowed_kms_req = make_req(
                    "tag-reader",
                    Some(TestAuthorizationHooks {
                        enforced: true,
                        authorizer: allow_kms.clone(),
                    }),
                );
                assert_eq!(
                    entry_actions(&allowed_kms_req, "entries-unit", &kms_object).await.unwrap(),
                    vec!["DOWNLOAD", "INSPECT", "PREVIEW"]
                );
                assert_eq!(allow_kms.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_owned())]);

                // Tags-only caller can INSPECT non-SSE-C objects, but never DOWNLOAD/PREVIEW or SSE-C.
                let tags_req = make_req("tags-only", None);
                assert_eq!(entry_actions(&tags_req, "entries-unit", &listed_private).await.unwrap(), vec!["INSPECT"]);
                assert_eq!(entry_actions(&tags_req, "entries-unit", &ssec_object).await.unwrap(), Vec::<&str>::new());
            }
            .with_subscriber(subscriber)
            .await;

            assert_eq!(
                denial_warnings.load(Ordering::Relaxed),
                0,
                "capability probes must suppress authorization WARN logs"
            );

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }
}
