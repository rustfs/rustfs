// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional changes to a local object version's tags.

use super::admin_v5::{deployment_methods, etag_mismatch, read_json_body, single_node_deployment, valid_etag};
use super::bucket_settings_v5::{authenticate_settings_request, present_value};
use super::inspection_v5::{Inspect, bind_tag_conditions, present_version};
use super::mutation_receipt_v5::{Admission, Request};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::{metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::object::shared::{local_replication_delete_code, s3_response_version_id};
use crate::app::object_meta::ObjectMetaUsecase;
use crate::app::storage_api::object_meta_usecase::{decode_stored_tags, validate_tag_set_entries};
use crate::storage::access_owned::object_meta::{
    RequestedObjectTags, authorize_delete_object_tagging, authorize_object_tagging_request, authorize_put_object_tagging,
};
use crate::storage::authorization::authorize_missing_object_disclosure;
use crate::storage::storage_api::{is_err_object_not_found, is_err_version_not_found};
use http::StatusCode;
use matchit::Params;
use rustfs_gateway_types::{cors_tagging::PersistedTag, dto::Tag};
use rustfs_policy::policy::action::S3Action;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, SUFFIX_SOURCE_REPLICATION_CHECK, get_header};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::LazyLock;
use uuid::Uuid;

pub(super) struct ModifyObjectTagsV5Handler;

// A prior binary might preserve an unfamiliar internal marker while replacing
// the tags. Never accept a form across a restart or a mixed-version rollout.
static PROCESS: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);

pub(super) async fn edits_enabled(req: &AdminRequest, store: &ECStore) -> bool {
    if crate::admin::route_table::is_object_api_path(req.uri().path()) {
        return super::admin_v5::object_writes_available(req, store, "ModifyObjectTags").await;
    }
    single_node_deployment(store) && deployment_methods(req, store).await.contains(&"ModifyObjectTags")
}

pub(super) fn tag_etag(bucket: &str, key: &str, revision: [u8; 32]) -> String {
    scoped_etag(*PROCESS, bucket, key, revision)
}

pub(super) fn scoped_etag(scope: Uuid, bucket: &str, key: &str, revision: [u8; 32]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.object-tags\0");
    hash.update(scope.as_bytes());
    hash.update(revision);
    hash.update(bucket.as_bytes());
    hash.update([0]);
    hash.update(key.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    value: String,
}

impl Entry {
    fn persisted(&self) -> PersistedTag {
        PersistedTag {
            key: Some(self.key.clone()),
            value: Some(self.value.clone()),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Change {
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    object: String,
    #[serde(default, deserialize_with = "present_version")]
    version_id: Option<String>,
    etag: String,
    #[serde(default)]
    upsert: Vec<Entry>,
    #[serde(default)]
    remove: Vec<String>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

impl Change {
    fn validate(&self, bucket: &str) -> S3Result<Inspect> {
        super::upload_v5::request_id(self.request_id.as_deref())?;
        let target = Inspect {
            object: self.object.clone(),
            version_id: self.version_id.clone(),
        };
        target.validate(bucket)?;
        if !valid_etag(&self.etag)
            || self.upsert.len() > 10
            || self.remove.len() > 10
            || (self.upsert.is_empty() && self.remove.is_empty())
        {
            return Err(s3_error!(InvalidArgument));
        }
        // A single validation pass rejects duplicates within either operation
        // and keys present on both sides, including removals that would be no-ops.
        let entries: Vec<_> = self
            .upsert
            .iter()
            .map(Entry::persisted)
            .chain(self.remove.iter().map(|key| PersistedTag {
                key: Some(key.clone()),
                value: Some(String::new()),
            }))
            .collect();
        validate_tag_set_entries(&entries).map_err(|_| s3_error!(InvalidArgument))?;
        Ok(target)
    }

    fn merged(&self, raw: &str) -> S3Result<Vec<Entry>> {
        let existing = decode_stored_tags(raw);
        if existing.len() != raw.split('&').filter(|part| !part.is_empty()).count()
            || validate_tag_set_entries(&existing).is_err()
        {
            return Err(s3_error!(ServiceUnavailable));
        }
        let mut values = BTreeMap::new();
        for tag in existing {
            let (Some(key), Some(value)) = (tag.key, tag.value) else {
                return Err(s3_error!(ServiceUnavailable));
            };
            values.insert(key, value);
        }
        for key in &self.remove {
            values.remove(key);
        }
        for tag in &self.upsert {
            values.insert(tag.key.clone(), tag.value.clone());
        }
        if values.len() > 10 {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(values.into_iter().map(|(key, value)| Entry { key, value }).collect())
    }
}

#[async_trait::async_trait]
impl Operation for ModifyObjectTagsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some()
            || get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).is_some()
            || req.headers().contains_key("x-amz-tagging")
        {
            return Err(s3_error!(InvalidArgument));
        }
        let change: Change = read_json_body(&mut req).await?;
        let management = crate::admin::route_table::is_object_api_path(req.uri().path());
        if !management && change.revision.is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        let target = change.validate(bucket)?;
        let key = target.object.as_str();
        let version = target.version_id.as_deref();
        let store = authenticate_settings_request(&mut req).await?;
        if !edits_enabled(&req, &store).await {
            return Err(s3_error!(NotImplemented));
        }
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket).await;
        if let Some(id) = version {
            *req.envelope_mut().uri_mut() = format!("/{bucket}?versionId={id}")
                .parse()
                .map_err(|_| s3_error!(InvalidArgument))?;
        }
        let null_selector = (version == Some("null")).then(|| Uuid::nil().to_string());
        let selector = null_selector.as_deref().or(version);
        authorize_object_tagging_request(req.envelope_mut(), bucket, key, selector, S3Action::GetObjectTaggingAction).await?;
        crate::bucket_engine::dispatch::refuse_unrouted(bucket, "ModifyObjectTags")?;
        let snapshot = snapshot.map_err(|_| s3_error!(ServiceUnavailable))?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        if row.engine_config().is_some() {
            return Err(s3_error!(AccessDenied));
        }
        let incarnation = row.bucket_incarnation_id;
        let mut opts = target.read_options(bucket, &row.versioning_config_xml)?;
        let info = match store.get_object_info_for_delete(bucket, key, &opts).await {
            Ok(info) if local_replication_delete_code(&info, version.is_some()).is_none() => info,
            Ok(_) => return Err(s3_error!(NoSuchKey)),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => {
                if version.is_none() {
                    authorize_missing_object_disclosure(req.envelope_mut()).await?;
                }
                return Err(s3_error!(NoSuchKey));
            }
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        };
        let actual_version = s3_response_version_id(info.version_id);
        if version.is_some_and(|id| id != actual_version.as_deref().unwrap_or("null")) {
            return Err(s3_error!(ServiceUnavailable));
        }
        bind_tag_conditions(req.envelope_mut(), bucket, key, selector, &info)?;
        let body_revision = management
            .then(|| super::inspection_v5::revision(incarnation, key, &info))
            .transpose()?;
        if change
            .revision
            .as_ref()
            .is_some_and(|expected| Some(expected) != body_revision.as_ref())
        {
            return Err(s3_error!(PreconditionFailed));
        }
        let revision = info.tag_revision(incarnation).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let receipt = Request::new(
            &req,
            "ModifyObjectTags",
            change.request_id.as_deref(),
            &(bucket, incarnation, info.version_id, info.logical_body_revision(), &change),
        )?;
        let prior = receipt.lookup(&store).await?;
        // Recheck the original put or delete, including its requested tags.
        // Reapplying the patch to a newer tag set could choose another action.
        let tags: Vec<Entry> = match &prior {
            Some(value) => serde_json::from_value(value["tags"].clone()).map_err(|_| s3_error!(ServiceUnavailable))?,
            None => change.merged(&info.user_tags)?,
        };
        let server = req
            .envelope()
            .server_context()
            .cloned()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if tags.is_empty() {
            authorize_delete_object_tagging(req.envelope_mut(), &server, bucket, key, selector).await?;
        } else {
            let requested = RequestedObjectTags(tags.iter().map(|tag| (tag.key.clone(), tag.value.clone())).collect());
            authorize_put_object_tagging(req.envelope_mut(), &server, bucket, key, selector, requested).await?;
        }
        if req
            .envelope()
            .bucket_generation()
            .is_none_or(|guard| guard.incarnation_id != incarnation)
        {
            return Err(etag_mismatch());
        }
        if let Some(value) = prior {
            return owned_json_response(StatusCode::OK, &value);
        }
        let scope = if management { store.id } else { *PROCESS };
        if scoped_etag(scope, bucket, key, revision) != change.etag {
            return Err(etag_mismatch());
        }
        opts.expected_tag_revision = Some(revision);
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let service = ObjectMetaUsecase::with_context(Some(context));
        let permit = match receipt.begin(&store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(value) => return owned_json_response(StatusCode::OK, &value),
        };
        let next = if tags.is_empty() {
            service
                .delete_object_tagging_with_options(req.into_envelope(), bucket, key, target.version_id.clone(), Some(opts))
                .await
                .map(|(_, revision)| revision)
        } else {
            let replacement = tags
                .iter()
                .map(|tag| Tag {
                    key: Some(tag.key.clone()),
                    value: Some(tag.value.clone()),
                })
                .collect();
            service
                .put_object_tagging_with_options(
                    req.into_envelope(),
                    bucket,
                    key,
                    target.version_id.clone(),
                    replacement,
                    Some(opts),
                )
                .await
                .map(|(_, revision)| revision)
        }
        .map_err(|err| {
            if err.code() == &S3ErrorCode::PreconditionFailed {
                etag_mismatch()
            } else {
                err
            }
        })?
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let mut result = json!({"object":key, "etag":scoped_etag(scope,bucket, key, next), "tags":tags});
        if let Some(rev) = body_revision {
            result["revision"] = json!(rev);
        }
        if let Some(id) = actual_version.or(target.version_id) {
            result["versionId"] = json!(id);
        }
        permit.finish(&result).await?;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn change() -> serde_json::Value {
        json!({"object":"a/%2F+x","etag":tag_etag("sample","a/%2F+x",[1;32]),
            "upsert":[{"key":"a","value":"new value+"}],"remove":["old"]})
    }

    fn parse(value: serde_json::Value) -> Option<Change> {
        let update: Change = serde_json::from_value(value).ok()?;
        update.validate("sample").ok()?;
        Some(update)
    }

    #[test]
    fn object_tag_request_ids_are_optional_but_must_be_canonical_when_present() {
        let mut input = change();
        assert!(parse(input.clone()).is_some());
        input["requestId"] = json!(Uuid::new_v4());
        assert!(parse(input.clone()).is_some());
        input["requestId"] = json!(null);
        assert!(parse(input).is_none());
    }

    #[test]
    fn object_tag_edits_merge_keys_preserve_values_and_clear_only_the_last_tag() {
        let update = parse(change()).unwrap();
        let final_tags = update.merged("old=1&b=keep%2Bvalue&a=replace").unwrap();
        assert_eq!(
            json!(final_tags),
            json!([{"key":"a","value":"new value+"},{"key":"b","value":"keep+value"}])
        );
        assert!(update.merged("a=1&a=2").is_err());
        assert!(update.merged("=broken&b=2").is_err());
        let mut clear = change();
        clear["upsert"] = json!([]);
        assert!(parse(clear).unwrap().merged("old=1").unwrap().is_empty());
        let full = (0..10).map(|i| format!("tag{i}=ok")).collect::<Vec<_>>().join("&");
        assert!(update.merged(&full).is_err());
        assert_eq!(update.merged(&full.replace("tag0=", "old=")).unwrap().len(), 10);
    }

    #[test]
    fn object_tag_edits_reject_empty_duplicate_overlapping_and_ambiguous_input() {
        for (field, value) in [
            ("remove", json!(["a"])),
            ("remove", json!(["old", "old"])),
            ("remove", json!([""])),
            ("remove", json!(null)),
            ("upsert", json!([{"key":"x","value":"1"},{"key":"x","value":"2"}])),
            ("upsert", json!([{"key":"x","value":"1","unexpected":true}])),
            ("upsert", json!([{"key":"x","value":"v".repeat(257)}])),
            ("upsert", json!([{"key":"x","value":null}])),
            ("upsert", json!(null)),
            ("versionId", json!(null)),
            ("versionId", json!("")),
            ("versionId", json!(Uuid::nil().to_string())),
            ("requestId", json!("id")),
            ("etag", json!("wrong")),
            ("object", json!("")),
        ] {
            let mut request = change();
            request[field] = value;
            assert!(parse(request).is_none(), "{field}");
        }
        let mut request = change();
        request["upsert"] = json!([]);
        request["remove"] = json!([]);
        assert!(parse(request).is_none());
        for id in ["null".to_owned(), Uuid::new_v4().to_string()] {
            let mut request = change();
            request["versionId"] = json!(id);
            assert_eq!(parse(request).unwrap().version_id.as_deref(), Some(id.as_str()));
        }
    }

    #[test]
    fn object_tag_etags_are_scoped_to_a_bucket_exact_key_and_revision() {
        let etag = tag_etag("sample", "a/%2F+x", [1; 32]);
        assert!(valid_etag(&etag));
        assert_ne!(etag, tag_etag("sample", "a//+x", [1; 32]));
        assert_ne!(etag, tag_etag("another", "a/%2F+x", [1; 32]));
        assert_ne!(etag, tag_etag("sample", "a/%2F+x", [2; 32]));
    }

    proptest! {
        #[test]
        fn object_tag_changes_reject_overlapping_arbitrary_keys(key in ".{0,140}") {
            let mut request=change();
            request["upsert"]=json!([{"key":key,"value":"ok"}]);
            request["remove"]=json!([key]);
            prop_assert!(parse(request).is_none());
        }
    }
}
