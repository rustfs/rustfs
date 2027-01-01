// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read a single object's history through the native version-list authorization.

use super::admin_v5::read_json_body;
use super::bucket_settings_v5::present_value;
use super::inspection_v5::{bind_tag_conditions, revision};
use super::object_transfer_v5::ObjectRef;
use super::pagination_v5::{PageScope, invalid_page_token, page_size};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_region, object_store_from_envelope};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::bucket::{metadata_sys::read_scoped_listing_snapshot, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::sse::{SseKmsPrincipal, SseKmsPrincipalExt as _, authorize_sse_kms_object_read};
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::list_objects::listed_etag_owned;
use crate::app::metadata_listing::{self, MetadataListing};
use crate::storage::access_owned::object_commit::authorize_copy_object_tags;
use crate::storage::access_owned::object_misc::authorize_delete_object;
use crate::storage::authorization::TableDataPlaneListAccess;
use crate::storage::authorization::authorize_object_request;
use crate::storage::authorization_actions::versioned_read_action;
use crate::storage::sse::validate_ssec_for_read;
use crate::storage::storage_api::{StorageObjectInfo, ecstore_bucket::utils::check_object_args};
use http::{HeaderMap, Method, StatusCode, Uri};
use matchit::Params;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, get_header};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use time::{UtcOffset, format_description::well_known::Rfc3339};
use url::form_urlencoded;
use uuid::Uuid;

pub(super) struct SearchObjectVersionsV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Search {
    object: String,
    #[serde(default)]
    page_size: u32,
    #[serde(default, deserialize_with = "present_token")]
    page_token: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    include_actions: Option<bool>,
}

// Omitted means first page. A supplied JSON null must not restart a listing.
fn present_token<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

impl Search {
    fn validate(&self, bucket: &str) -> S3Result<usize> {
        // Apply the storage key rules to the literal JSON string. In particular
        // a percent escape here is data and must never become a path separator.
        if self.object.contains(['\n', '\r'])
            || self.object.contains(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
            || check_object_args(bucket, &self.object).is_err()
        {
            return Err(s3_error!(InvalidArgument, "invalid object key"));
        }
        page_size(Some(&self.page_size.to_string()))
    }

    fn listing_uri(&self, bucket: &str, size: usize) -> S3Result<Uri> {
        // Conditions see the full key and the effective page limit. This is
        // not a delimited listing, even for a key ending in a slash.
        let mut query = form_urlencoded::Serializer::new(String::new());
        query
            .append_pair("versions", "")
            .append_pair("prefix", &self.object)
            .append_pair("max-keys", &size.to_string());
        format!("/{bucket}?{}", query.finish())
            .parse()
            .map_err(|_| s3_error!(InvalidArgument))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    key_marker: String,
    version_id_marker: String,
    modified_nanos: i128,
    null_revision: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    head_revision: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ObjectVersion {
    object: String,
    version_id: String,
    latest: bool,
    delete_marker: bool,
    last_modified: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size_bytes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_actions: Option<Vec<&'static str>>,
}

impl ObjectVersion {
    fn project(item: StorageObjectInfo, key: &str) -> S3Result<Self> {
        if item.name != key {
            return Err(s3_error!(ServiceUnavailable));
        }
        let last_modified = item
            .mod_time
            .and_then(|time| time.checked_to_offset(UtcOffset::UTC))
            .and_then(|time| time.format(&Rfc3339).ok())
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let (size_bytes, content_etag) = if item.delete_marker {
            (None, None)
        } else {
            let size = u64::try_from(item.get_actual_size_or_physical()).map_err(|_| s3_error!(ServiceUnavailable))?;
            let tag = listed_etag_owned(item.etag, &item.user_defined).map(|tag| tag.opaque_tag().to_owned());
            (Some(size.to_string()), tag)
        };
        Ok(Self {
            object: item.name,
            version_id: item
                .version_id
                .filter(|id| !id.is_nil())
                .map_or_else(|| "null".to_owned(), |id| id.to_string()),
            latest: item.is_latest,
            delete_marker: item.delete_marker,
            last_modified,
            size_bytes,
            content_etag,
            revision: None,
            allowed_actions: None,
        })
    }
}

pub(super) fn version_revision(incarnation: Uuid, key: &str, info: &StorageObjectInfo) -> S3Result<String> {
    if !info.delete_marker {
        return revision(incarnation, key, info);
    }
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.object-delete-marker.v1\0");
    hash.update(
        info.deletion_revision(incarnation)
            .ok_or_else(|| s3_error!(ServiceUnavailable))?,
    );
    hash.update(key);
    Ok(faster_hex::hex_string(&hash.finalize()))
}

async fn version_actions(
    req: &AdminRequest,
    bucket: &str,
    item: &StorageObjectInfo,
    can_restore: bool,
) -> S3Result<Vec<&'static str>> {
    let version = item
        .version_id
        .filter(|id| !id.is_nil())
        .map_or_else(|| "null".to_owned(), |id| id.to_string());
    let source = ObjectRef {
        bucket: bucket.to_owned(),
        object: item.name.clone(),
        version_id: Some(version.clone()),
    };
    let null = (version == "null").then(|| Uuid::nil().to_string());
    let selector = null.as_deref().or(Some(version.as_str()));
    let mut actions = Vec::new();
    let mut delete = source.request(req, Method::DELETE, "", HeaderMap::new())?;
    if let Some(info) = delete.req_info_mut() {
        info.suppress_denial_log = true;
        info.suppress_denial_audit = true;
    }
    bind_tag_conditions(&mut delete, bucket, &item.name, selector, item)?;
    let server = req.envelope().server_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    if authorize_delete_object(server, &mut delete, bucket, &item.name, selector)
        .await
        .is_ok()
    {
        actions.push("DELETE_VERSION");
    }
    if item.delete_marker {
        return Ok(actions);
    }
    let mut read = source.request(req, Method::GET, "", HeaderMap::new())?;
    if let Some(info) = read.req_info_mut() {
        info.suppress_denial_log = true;
        info.suppress_denial_audit = true;
    }
    bind_tag_conditions(&mut read, bucket, &item.name, selector, item)?;
    if authorize_object_request(&mut read, bucket, &item.name, selector, versioned_read_action(Some(&version)))
        .await
        .is_err()
        || validate_ssec_for_read(&item.user_defined, None, None).is_err()
    {
        return Ok(actions);
    }
    let Some(principal) = SseKmsPrincipal::from_request(&read) else { return Ok(actions) };
    if authorize_sse_kms_object_read(Some(&principal), &item.user_defined)
        .await
        .is_err()
    {
        return Ok(actions);
    }
    actions.extend(["DOWNLOAD", "PREVIEW"]);
    if can_restore && !item.is_latest {
        let target = ObjectRef {
            version_id: None,
            ..source.clone()
        };
        let mut copy = source.copy_request(req, &target, false)?;
        if let Some(info) = copy.req_info_mut() {
            info.suppress_denial_log = true;
            info.suppress_denial_audit = true;
        }
        bind_tag_conditions(&mut copy, bucket, &item.name, Some(&version), item)?;
        if source.authorize_copy_envelope(&mut copy, &target).await.is_ok()
            && (item.user_tags.is_empty()
                || authorize_copy_object_tags(&mut copy, source.source_facts(), true, &item.user_tags, &item.user_tags)
                    .await
                    .is_ok())
        {
            actions.push("RESTORE");
        }
    }
    Ok(actions)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Versions {
    #[serde(skip_serializing_if = "Option::is_none")]
    head_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    actions_status: Option<serde_json::Value>,
    object_versions: Vec<ObjectVersion>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn check_table_key(access: &TableDataPlaneListAccess, bucket: &str, object: &str) -> S3Result<()> {
    if access.bucket != bucket || !access.allows_object(object) {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

fn listing_error(error: StorageError) -> S3Error {
    match error {
        StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
        StorageError::InvalidVersionID(..) => invalid_page_token(),
        _ => s3_error!(ServiceUnavailable, "object history unavailable"),
    }
}

#[async_trait::async_trait]
impl Operation for SearchObjectVersionsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let input = read_json_body::<Search>(&mut req).await?;
        let management = crate::admin::route_table::is_object_api_path(req.uri().path());
        if !management && input.include_actions.is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let size = input.validate(bucket)?;
        let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        // Pin before the policy decision and disclose errors only after an allow.
        let snapshot = read_scoped_listing_snapshot(&store, bucket, false).await;
        let mut listing = req.envelope().fork_for_authorization();
        *listing.uri_mut() = input.listing_uri(bucket, size)?;
        metadata_listing::authorize(&mut listing, MetadataListing::ListObjectVersions, bucket).await?;
        crate::bucket_engine::dispatch::refuse_unrouted(bucket, "SearchObjectVersions")?;
        let incarnation = snapshot.map_err(listing_error)?.bucket_incarnation;
        let table = listing.table_list_access();
        if let Some(access) = table {
            check_table_key(access, bucket, &input.object)?;
        } else if store.table_bucket_enabled(bucket).await.map_err(listing_error)? {
            return Err(s3_error!(AccessDenied));
        }
        let selection = (bucket, incarnation, &input.object, table.map(|access| &access.snapshot_fingerprint));
        let scope = if management {
            PageScope::new(&req, "SearchObjectVersions", &(selection, input.include_actions.unwrap_or(false)))?
        } else {
            PageScope::new(&req, "SearchObjectVersions", &selection)?
        };
        let position = scope.decode::<Position>(input.page_token.as_deref())?;
        if position.as_ref().is_some_and(|p| p.key_marker != input.object) {
            return Err(invalid_page_token());
        }
        let after = position
            .as_ref()
            .map(|p| (p.version_id_marker.as_str(), p.modified_nanos, p.null_revision));
        let page = store
            .list_admin_object_versions(bucket, incarnation, &input.object, size, after)
            .await
            .map_err(listing_error)?;
        // Keep the head from the original page. A concurrent write must
        // invalidate a restore based on this history, even on later pages.
        let head_revision = if management {
            match &position {
                Some(cursor) => cursor.head_revision.clone(),
                None => page
                    .objects
                    .iter()
                    .find(|entry| entry.is_latest)
                    .map(|entry| version_revision(incarnation, &input.object, entry))
                    .transpose()?,
            }
        } else {
            None
        };
        let next_page_token = if page.is_truncated {
            let last = page.objects.last().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let key_marker = page
                .next_marker
                .filter(|key| key == &input.object)
                .ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let version_id_marker = page.next_version_idmarker.ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let modified_nanos = last
                .mod_time
                .ok_or_else(|| s3_error!(ServiceUnavailable))?
                .unix_timestamp_nanos();
            let null_revision = if version_id_marker == "null" {
                last.logical_body_revision()
            } else {
                None
            };
            Some(scope.encode(&Position {
                key_marker,
                version_id_marker,
                modified_nanos,
                null_revision,
                head_revision: head_revision.clone(),
            })?)
        } else {
            None
        };
        let include_actions = input.include_actions == Some(true);
        let can_restore = include_actions
            && !req
                .disabled_v5_methods
                .as_ref()
                .is_some_and(|off| off.iter().any(|method| method == "RestoreObjectVersion"));
        let mut object_versions = Vec::with_capacity(page.objects.len());
        let mut actions_available = true;
        for item in page.objects {
            let rev = management
                .then(|| version_revision(incarnation, &input.object, &item))
                .transpose()?;
            let allowed_actions = if include_actions {
                match version_actions(&req, bucket, &item, can_restore).await {
                    Ok(actions) => Some(actions),
                    Err(_) => {
                        actions_available = false;
                        None
                    }
                }
            } else {
                None
            };
            let mut row = ObjectVersion::project(item, &input.object)?;
            row.revision = rev;
            row.allowed_actions = allowed_actions;
            object_versions.push(row);
        }
        let actions_status =
            include_actions.then(|| serde_json::json!({"state": if actions_available { "AVAILABLE" } else { "UNAVAILABLE" }}));
        owned_json_response(
            StatusCode::OK,
            &Versions {
                head_revision,
                actions_status,
                object_versions,
                next_page_token,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn exact_version_search_rejects_ambiguous_input_and_invalid_keys() {
        for raw in [
            r#"{}"#,
            r#"{"object":"key","object":"other"}"#,
            r#"{"object":"key","versionId":"null"}"#,
            r#"{"object":"key","pageSize":-1}"#,
            r#"{"object":"key","pageSize":1.5}"#,
            r#"{"object":"key","pageSize":"1"}"#,
            r#"{"object":"key","pageSize":null}"#,
            r#"{"object":"key","pageToken":null}"#,
            r#"{"object":"key","includeActions":null}"#,
            r#"{"object":"key","includeActions":"yes"}"#,
        ] {
            assert!(serde_json::from_str::<Search>(raw).is_err(), "{raw}");
        }
        for object in [
            "",
            "/outside",
            "a//b",
            "a/../b",
            "key\0",
            "key\n",
            "key\r",
            "key__XLDIR__",
            &"界".repeat(342),
        ] {
            let search = Search {
                object: object.to_owned(),
                page_size: 0,
                page_token: None,
                include_actions: None,
            };
            assert!(search.validate("bucket").is_err());
        }
        let search: Search = serde_json::from_str(r#"{"object":"folder/"}"#).unwrap();
        assert_eq!(search.validate("bucket").unwrap(), 50);
    }

    #[test]
    fn exact_version_search_respects_table_boundaries_and_storage_identity() {
        let access = TableDataPlaneListAccess::test_listing_fixture("bucket");
        check_table_key(&access, "bucket", "tables/table-id/a").unwrap();
        for (bucket, key) in [
            ("bucket", "tables/zz-denied/a"),
            ("bucket", ".rustfs-table/metadata/current.json"),
            ("other", "tables/table-id/a"),
        ] {
            assert_eq!(
                check_table_key(&access, bucket, key).unwrap_err().code(),
                &rustfs_s3_types::S3ErrorCode::AccessDenied
            );
        }
        assert!(
            ObjectVersion::project(
                StorageObjectInfo {
                    name: "key-other".into(),
                    mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
                    ..Default::default()
                },
                "key"
            )
            .is_err()
        );
    }

    #[test]
    fn history_revisions_match_inspection_and_bind_null_delete_markers() {
        let bucket = Uuid::new_v4();
        let mut item = StorageObjectInfo {
            version_id: Some(Uuid::nil()),
            data_dir: Some(Uuid::new_v4()),
            mod_time: Some(time::OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        };
        let content = version_revision(bucket, "key", &item).expect("live revision");
        assert_eq!(content, revision(bucket, "key", &item).expect("inspect revision"));
        item.delete_marker = true;
        item.data_dir = None;
        let marker = version_revision(bucket, "key", &item).expect("null marker");
        assert_ne!(marker, content);
        assert_ne!(marker, version_revision(bucket, "key/", &item).expect("folder marker"));
        item.mod_time = Some(time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1));
        assert_ne!(marker, version_revision(bucket, "key", &item).expect("replacement marker"));
    }

    proptest! {
        #[test]
        fn exact_version_condition_preserves_the_literal_key(suffix in ".{0,50}", size in any::<u32>()) {
            let key = format!("+%2F /目录/&?={suffix}");
            let raw = serde_json::to_vec(&serde_json::json!({"object":key, "pageSize":size})).unwrap();
            let search: Search = serde_json::from_slice(&raw).unwrap();
            let limit = page_size(Some(&size.to_string())).unwrap();
            let uri = search.listing_uri("bucket", limit).unwrap();
            let query = form_urlencoded::parse(uri.query().unwrap().as_bytes()).into_owned().collect::<Vec<_>>();
            prop_assert_eq!(query, vec![("versions".to_owned(), String::new()), ("prefix".to_owned(), key), ("max-keys".to_owned(), limit.to_string())]);
            prop_assert!((1..=500).contains(&limit));
        }

        #[test]
        fn exact_version_search_refuses_unknown_fields(name in "[a-z]{1,20}", value in any::<i64>()) {
            prop_assume!(name != "object");
            let raw = serde_json::to_vec(&serde_json::json!({"object":"key", (name):value})).unwrap();
            prop_assert!(serde_json::from_slice::<Search>(&raw).is_err());
        }
    }
}
