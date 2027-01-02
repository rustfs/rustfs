// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Inspect one object generation. No body, prefix listing or remote HEAD is needed.

use super::admin_v5::read_json_body;
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_region, object_store_from_envelope};
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::bucket::{
    metadata_sys::{BucketSettingsSnapshot, read_scoped_listing_snapshot},
    utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::app::RequestEnvelope;
use crate::app::object::shared::{local_replication_delete_code, response_storage_class_name, s3_response_version_id};
use crate::app::storage_api::object_meta_usecase::decode_stored_tags;
use crate::storage::authorization::{
    ObjectTagConditions, authorize_missing_object_disclosure, authorize_object_request, authorize_request,
};
use crate::storage::authorization_actions::{versioned_read_action, versioned_tagging_action};
use crate::storage::options::{collect_object_response_metadata_btree, get_opts_with_versioning};
use crate::storage::sse::{read_response_etag, validate_sse_headers_for_read, validate_ssec_for_read};
use crate::storage::storage_api::{
    StorageObjectInfo, StorageObjectOptions, decode_tags_to_map, ecstore_bucket::utils::check_object_args,
    is_err_object_not_found, is_err_version_not_found,
};
use http::{HeaderMap, StatusCode};
use matchit::Params;
use rustfs_gateway_types::persistence::parse_versioning;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::{
    AMZ_OBJECT_LOCK_MODE_LOWER, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, SUFFIX_SOURCE_PROXY_REQUEST,
    SUFFIX_SOURCE_REPLICATION_CHECK, get_header, headers::AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(super) struct InspectObjectV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Inspect {
    pub(super) object: String,
    #[serde(default, deserialize_with = "present_version")]
    pub(super) version_id: Option<String>,
}

// JSON null must not silently change an explicit version read into a current read.
pub(super) fn present_version<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

impl Inspect {
    pub(super) fn read_options(&self, bucket: &str, versioning_xml: &[u8]) -> S3Result<StorageObjectOptions> {
        // A process-wide lookup by name may describe another instance's bucket.
        let config = if versioning_xml.is_empty() {
            Default::default()
        } else {
            let config = parse_versioning(versioning_xml).map_err(|_| s3_error!(ServiceUnavailable))?;
            if !matches!(config.status.as_deref(), Some("Enabled" | "Suspended")) {
                return Err(s3_error!(ServiceUnavailable));
            }
            config
        };
        get_opts_with_versioning(bucket, &self.object, self.version_id.clone(), None, &HeaderMap::new(), &config)
            .map_err(|_| s3_error!(InvalidArgument))
    }

    pub(super) fn validate(&self, bucket: &str) -> S3Result<()> {
        if self.object.contains(['\n', '\r'])
            || self.object.contains(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
            || check_object_args(bucket, &self.object).is_err()
        {
            return Err(s3_error!(InvalidArgument));
        }
        if let Some(id) = self.version_id.as_deref()
            && id != "null"
            && !Uuid::parse_str(id).is_ok_and(|parsed| !parsed.is_nil() && parsed.to_string() == id)
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }
}

fn utc(value: OffsetDateTime) -> S3Result<String> {
    value
        .checked_to_offset(UtcOffset::UTC)
        .filter(|time| (0..=9999).contains(&time.year()))
        .ok_or_else(|| s3_error!(ServiceUnavailable))?
        .format(&Rfc3339)
        .map_err(|_| s3_error!(ServiceUnavailable))
}

pub(super) fn revision(incarnation: Uuid, key: &str, info: &StorageObjectInfo) -> S3Result<String> {
    // Use the write-unique logical body identity even if two uploads share the
    // same bytes. Do not expose a disk directory or use a content ETag as CAS.
    let identity = info
        .logical_body_revision()
        .or(info.version_id.filter(|id| !id.is_nil()))
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.object\0");
    hash.update(incarnation.as_bytes());
    hash.update(info.version_id.unwrap_or_default().as_bytes());
    hash.update(identity.as_bytes());
    hash.update(key.as_bytes());
    Ok(faster_hex::hex_string(&hash.finalize()))
}

async fn metadata(bucket: &str, key: &str, info: &StorageObjectInfo) -> S3Result<Value> {
    let size = info
        .get_actual_size()
        .ok()
        .and_then(|size| u64::try_from(size).ok())
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let content_etag = read_response_etag(bucket, key, &info.user_defined, info.etag.as_deref()).await;
    let mut fields = json!({
        "sizeBytes":size.to_string(),
        "contentType": info.content_type,
        "contentEtag":content_etag,
        "lastModified":info.mod_time.map(utc).transpose()?,
        "storageClass":response_storage_class_name(info, &info.user_defined),
        "cacheControl":info.user_defined.get("cache-control"),
        "contentDisposition":info.user_defined.get("content-disposition"),
        "contentEncoding":info.content_encoding,
        "contentLanguage":info.user_defined.get("content-language"),
        "expiresAt":info.expires.map(utc).transpose()?,
    });
    if let Some(fields) = fields.as_object_mut() {
        fields.retain(|_, value| !value.is_null());
    }
    let visible = collect_object_response_metadata_btree(info.user_defined.clone());
    if !visible.is_empty() {
        fields["userMetadata"] = json!(visible);
    }
    Ok(fields)
}

async fn section_access(req: &RequestEnvelope, action: Action) -> &'static str {
    let mut probe = req.fork_for_authorization();
    if let Some(info) = probe.req_info_mut() {
        info.suppress_denial_audit = true;
        info.suppress_denial_log = true;
    }
    match authorize_request(&mut probe, action).await {
        Ok(()) => "AVAILABLE",
        Err(err) if err.code() == &S3ErrorCode::AccessDenied => "PERMISSION_DENIED",
        Err(_) => "UNAVAILABLE",
    }
}

pub(super) fn bind_tag_conditions(
    auth: &mut RequestEnvelope,
    bucket: &str,
    key: &str,
    selector: Option<&str>,
    info: &StorageObjectInfo,
) -> S3Result<()> {
    // If the initial read decision consulted tags, the version must still
    // carry the exact same policy inputs. All optional actions then see
    // the captured tags, never a newer generation sharing the same name.
    let values = decode_tags_to_map(&info.user_tags)
        .into_iter()
        .map(|(key, value)| (format!("ExistingObjectTag/{key}"), vec![value]))
        .collect();
    if let Some(checked) = auth.object_tag_conditions()
        && (!checked.matches(bucket, key, selector) || checked.values != values)
    {
        return Err(s3_error!(AccessDenied));
    }
    auth.install_object_tag_conditions(ObjectTagConditions::new(bucket, key, selector, values));
    Ok(())
}

pub(super) fn project_lock(result: &mut Value, field: &str, info: &StorageObjectInfo, enabled: Option<bool>) {
    let state = match enabled {
        None => "UNAVAILABLE",
        Some(false) => "NOT_CONFIGURED",
        Some(true) if field == "legalHold" => match info.user_defined.get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER).map(String::as_str) {
            Some(value @ ("ON" | "OFF")) => {
                result["legalHoldEnabled"] = json!(value == "ON");
                "AVAILABLE"
            }
            None | Some("") => "NOT_CONFIGURED",
            _ => "UNAVAILABLE",
        },
        Some(true) => {
            let mode = info
                .user_defined
                .get(AMZ_OBJECT_LOCK_MODE_LOWER)
                .map(String::as_str)
                .filter(|v| !v.is_empty());
            let until = info
                .user_defined
                .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
                .filter(|v| !v.is_empty());
            match (mode, until) {
                (None, None) => "NOT_CONFIGURED",
                (Some(mode @ ("COMPLIANCE" | "GOVERNANCE")), Some(date))
                    if let Some(until) = OffsetDateTime::parse(date, &Rfc3339).ok().and_then(|date| utc(date).ok()) =>
                {
                    result["retentionValue"] = json!({"mode":mode, "retainUntilTime":until});
                    "AVAILABLE"
                }
                _ => "UNAVAILABLE",
            }
        }
    };
    result[field] = json!({"state":state});
}

pub(super) struct ReadSnapshot {
    pub(super) incarnation: Uuid,
    pub(super) info: StorageObjectInfo,
    auth: RequestEnvelope,
    lock_enabled: Option<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Section {
    Metadata,
    Tags,
    Retention,
    LegalHold,
}

impl Section {
    fn read(self, version: Option<&str>) -> Action {
        match self {
            Self::Metadata => versioned_read_action(version),
            Self::Tags => versioned_tagging_action(S3Action::GetObjectTaggingAction, version),
            Self::Retention => Action::S3Action(S3Action::GetObjectRetentionAction),
            Self::LegalHold => Action::S3Action(S3Action::GetObjectLegalHoldAction),
        }
    }
}

pub(super) async fn read_snapshot(req: &mut AdminRequest, bucket: &str, input: &Inspect) -> S3Result<ReadSnapshot> {
    read_selected(req, bucket, input, None).await
}

/// Bind metadata, policy tag conditions and the bucket generation in one read.
async fn read_selected(
    req: &mut AdminRequest,
    bucket: &str,
    input: &Inspect,
    sections: Option<&[Section]>,
) -> S3Result<ReadSnapshot> {
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    if get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some()
        || get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).is_some()
    {
        return Err(s3_error!(InvalidArgument));
    }
    input.validate(bucket)?;
    let key = input.object.as_str();
    let version = input.version_id.as_deref();
    let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    req.install_req_info(ReqInfo {
        cred: Some(cred),
        is_owner,
        region: current_region(),
        ..Default::default()
    });
    let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket).await;
    let mut auth = req.envelope().fork_for_authorization();
    if let Some(id) = version {
        // Populate the same version condition as the native signed read.
        *auth.uri_mut() = format!("/{bucket}?versionId={id}")
            .parse()
            .map_err(|_| s3_error!(InvalidArgument))?;
    }
    // ExistingObjectTag reads use a storage selector. The policy layer
    // canonicalizes its nil UUID back to the literal null version.
    let null_selector = (version == Some("null")).then(|| Uuid::nil().to_string());
    let selector = null_selector.as_deref().or(version);
    // Without an explicit selection both the old inspection and every
    // media stream still require a content read. A tags-only view can
    // instead be admitted by its own permission.
    let required = sections.unwrap_or(&[Section::Metadata]);
    if required.is_empty() || required.len() > 4 || required.iter().enumerate().any(|(i, s)| required[..i].contains(s)) {
        return Err(s3_error!(InvalidArgument));
    }
    for (index, section) in required.iter().enumerate() {
        match authorize_object_request(&mut auth, bucket, key, selector, section.read(version)).await {
            Ok(()) => break,
            Err(err) if err.code() == &S3ErrorCode::AccessDenied && index + 1 < required.len() => continue,
            Err(err) => return Err(err),
        }
    }
    crate::bucket_engine::dispatch::refuse_unrouted(bucket, "InspectObject")?;
    let snapshot = snapshot.map_err(|_| s3_error!(ServiceUnavailable))?;
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    if row.engine_config().is_some() {
        return Err(s3_error!(AccessDenied));
    }
    let incarnation = row.bucket_incarnation_id;
    // Only the signed JSON selector can influence the object read. In particular,
    // forwarded replication and range headers must not change the generation.
    let opts = input.read_options(bucket, &row.versioning_config_xml)?;
    let info = match store.get_object_info_for_delete(bucket, key, &opts).await {
        Ok(info) if local_replication_delete_code(&info, version.is_some()).is_none() => info,
        Ok(_) => return Err(s3_error!(NoSuchKey)),
        Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => {
            if version.is_none() {
                authorize_missing_object_disclosure(&mut auth).await?;
            }
            return Err(s3_error!(NoSuchKey));
        }
        Err(_) => return Err(s3_error!(ServiceUnavailable)),
    };
    if version.is_some_and(|id| id != s3_response_version_id(info.version_id).as_deref().unwrap_or("null")) {
        return Err(s3_error!(ServiceUnavailable));
    }
    bind_tag_conditions(&mut auth, bucket, key, selector, &info)?;
    validate_sse_headers_for_read(&info.user_defined, req.headers())?;
    validate_ssec_for_read(&info.user_defined, None, None)?;
    let lock_enabled = snapshot
        .object_lock()
        .ok()
        .map(|config| config.is_some_and(|config| config.object_lock_enabled.as_deref() == Some("Enabled")));
    Ok(ReadSnapshot {
        incarnation,
        info,
        auth,
        lock_enabled,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Inspection {
    object: String,
    #[serde(default, deserialize_with = "present_version")]
    version_id: Option<String>,
    #[serde(default)]
    include_actions: bool,
    #[serde(default, deserialize_with = "super::bucket_settings_v5::present_value")]
    sections: Option<Vec<Section>>,
}

#[async_trait::async_trait]
impl Operation for InspectObjectV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let management = crate::admin::route_table::is_object_api_path(req.uri().path());
        let (input, include_actions, sections) = if management {
            let request = read_json_body::<Inspection>(&mut req).await?;
            (
                Inspect {
                    object: request.object,
                    version_id: request.version_id,
                },
                request.include_actions,
                request.sections,
            )
        } else {
            (read_json_body::<Inspect>(&mut req).await?, false, None)
        };
        let ReadSnapshot {
            incarnation,
            info,
            auth,
            lock_enabled,
        } = read_selected(&mut req, bucket, &input, sections.as_deref()).await?;
        let selected = |section| sections.as_ref().is_none_or(|list| list.contains(&section));
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let key = input.object.as_str();
        let version = input.version_id.as_deref();
        let revision = revision(incarnation, key, &info)?;
        let mut result = json!({"object":key,"revision":revision});
        if selected(Section::Metadata) {
            let status = if sections.is_some() {
                section_access(&auth, Section::Metadata.read(version)).await
            } else {
                "AVAILABLE"
            };
            result["metadata"] = json!({"state":status});
            if status == "AVAILABLE" {
                result["info"] = metadata(bucket, key, &info).await?;
            }
        }
        if let Some(id) = s3_response_version_id(info.version_id).or_else(|| input.version_id.clone()) {
            result["versionId"] = json!(id);
        }
        if selected(Section::Tags) {
            let tags = section_access(&auth, Section::Tags.read(version)).await;
            result["tags"] = json!({"state":tags});
            if tags == "AVAILABLE" {
                result["tags"]["canEdit"] = json!(false);
                if let Some(revision) = info.tag_revision(incarnation)
                    && super::object_tags_v5::edits_enabled(&req, &store).await
                {
                    let put = versioned_tagging_action(S3Action::PutObjectTaggingAction, version);
                    let delete = versioned_tagging_action(S3Action::DeleteObjectTaggingAction, version);
                    let editable =
                        section_access(&auth, put).await == "AVAILABLE" || section_access(&auth, delete).await == "AVAILABLE";
                    if editable {
                        result["tags"]["canEdit"] = json!(true);
                        result["tags"]["etag"] = json!(if management {
                            super::object_tags_v5::scoped_etag(store.id, bucket, key, revision)
                        } else {
                            super::object_tags_v5::tag_etag(bucket, key, revision)
                        });
                    }
                }
                let values: Vec<_> = decode_stored_tags(&info.user_tags)
                    .into_iter()
                    .map(|tag| json!({"key":tag.key, "value":tag.value}))
                    .collect();
                result["tagSet"] = Value::Array(values);
            }
        }
        for (field, section) in [("retention", Section::Retention), ("legalHold", Section::LegalHold)] {
            if !selected(section) {
                continue;
            }
            let status = section_access(&auth, section.read(version)).await;
            if status == "AVAILABLE" {
                project_lock(&mut result, field, &info, lock_enabled);
            } else {
                result[field] = json!({"state":status});
            }
        }
        if management {
            let mut actions = Vec::new();
            if result["metadata"]["state"] == "AVAILABLE" {
                actions.extend(["DOWNLOAD", "PREVIEW"]);
            }
            if result["tags"]["canEdit"].as_bool() == Some(true) {
                actions.push("EDIT_TAGS");
            }
            if let Some(enabled) = lock_enabled {
                result["objectLockEnabled"] = json!(enabled);
                if enabled {
                    for (field, write, action) in [
                        ("retention", S3Action::PutObjectRetentionAction, "EDIT_RETENTION"),
                        ("legalHold", S3Action::PutObjectLegalHoldAction, "EDIT_LEGAL_HOLD"),
                    ] {
                        if result.get(field).is_none() {
                            continue;
                        }
                        let authorized = section_access(&auth, Action::S3Action(write)).await == "AVAILABLE";
                        result[field]["canEdit"] = json!(authorized);
                        if authorized {
                            actions.push(action);
                        }
                    }
                }
            }
            if include_actions {
                result["actionsStatus"] = json!({"state":"AVAILABLE"});
                result["allowedActions"] = json!(actions);
            }
        }
        let current = read_scoped_listing_snapshot(&store, bucket, false)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        if current.bucket_incarnation != incarnation {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn inspect_object_uses_only_the_request_bucket_versioning_revision() {
        let mut input = Inspect {
            object: "item".into(),
            version_id: None,
        };
        let read = |raw| input.read_options("same-bucket", raw).unwrap();
        let enabled = read(b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>");
        let plain = read(b"");
        let suspended = read(b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>");
        assert!(enabled.versioned && !enabled.version_suspended);
        assert!(!plain.versioned && !plain.version_suspended);
        assert!(!suspended.versioned && suspended.version_suspended);
        assert!(plain.version_id.is_none());
        for bad in [
            "<",
            "<VersioningConfiguration/>",
            "<VersioningConfiguration><Status>Unknown</Status></VersioningConfiguration>",
        ] {
            assert!(matches!(
                input.read_options("same-bucket", bad.as_bytes()),
                Err(err) if err.code() == &S3ErrorCode::ServiceUnavailable
            ));
        }
        input.version_id = Some("null".into());
        assert_eq!(input.read_options("same-bucket", b"").unwrap().version_id, Some(Uuid::nil().to_string()));
    }

    #[test]
    fn inspect_object_selectors_are_literal_and_never_downgrade_a_version() {
        for raw in [
            r#"{"object":"k","versionId":null}"#,
            r#"{"object":"k","versionId":""}"#,
            r#"{"object":"k","versionId":"not-a-version"}"#,
            r#"{"object":"k","versionId":"00000000-0000-0000-0000-000000000000"}"#,
            r#"{"object":"k","object":"other"}"#,
            r#"{"object":"k","prefix":"other"}"#,
            r#"{"object":""}"#,
            r#"{"object":"../key"}"#,
            r#"{"object":"k\nx"}"#,
        ] {
            assert!(!serde_json::from_str::<Inspect>(raw).is_ok_and(|input| input.validate("photos").is_ok()));
        }
        let literal: Inspect = serde_json::from_value(json!({"object":"目录 +%/%2Fkey", "versionId":"null"})).unwrap();
        literal.validate("photos").unwrap();
        assert_eq!(literal.object, "目录 +%/%2Fkey");
        assert_eq!(literal.version_id.as_deref(), Some("null"));
    }

    #[test]
    fn inspect_object_revision_is_bound_to_the_body_and_version() {
        let bucket = Uuid::new_v4();
        let mut info = StorageObjectInfo {
            data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let first = revision(bucket, "a", &info).unwrap();
        assert_ne!(first, revision(bucket, "b", &info).unwrap());
        assert_ne!(first, revision(Uuid::new_v4(), "a", &info).unwrap());
        info.version_id = Some(Uuid::new_v4());
        assert_ne!(first, revision(bucket, "a", &info).unwrap());
        info.version_id = None;
        info.data_dir = Some(Uuid::new_v4());
        assert_ne!(first, revision(bucket, "a", &info).unwrap());
        info.data_dir = None;
        assert!(revision(bucket, "a", &info).is_err());
    }

    #[test]
    fn inspect_object_lock_distinguishes_absent_disabled_and_corrupt_values() {
        let mut result = json!({});
        let mut info = StorageObjectInfo::default();
        project_lock(&mut result, "legalHold", &info, Some(false));
        assert_eq!(result["legalHold"]["state"], "NOT_CONFIGURED");
        assert!(result.get("legalHoldEnabled").is_none());
        let fields = std::sync::Arc::make_mut(&mut info.user_defined);
        fields.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.into(), "OFF".into());
        fields.insert(AMZ_OBJECT_LOCK_MODE_LOWER.into(), "GOVERNANCE".into());
        project_lock(&mut result, "legalHold", &info, Some(true));
        for date in ["broken", "9999-12-31T23:59:59-23:59", "0000-01-01T00:00:00+23:59"] {
            std::sync::Arc::make_mut(&mut info.user_defined).insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.into(), date.into());
            project_lock(&mut result, "retention", &info, Some(true));
            assert_eq!(result["legalHoldEnabled"], false);
            assert_eq!(result["retention"]["state"], "UNAVAILABLE");
            assert!(result.get("retentionValue").is_none());
        }
        std::sync::Arc::make_mut(&mut info.user_defined)
            .insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.into(), "2030-01-01T08:00:00+08:00".into());
        project_lock(&mut result, "retention", &info, Some(true));
        assert_eq!(result["retention"]["state"], "AVAILABLE");
        assert_eq!(result["retentionValue"]["retainUntilTime"], "2030-01-01T00:00:00Z");
    }

    proptest! {
        #[test]
        fn inspect_object_accepts_only_explicit_canonical_versions(value in ".{0,80}") {
            let input: Inspect = serde_json::from_value(json!({"object":"key","versionId":value})).unwrap();
            if input.validate("photos").is_ok() {
                prop_assert!(value == "null" || Uuid::parse_str(&value).is_ok_and(|id| !id.is_nil() && id.to_string()==value));
            }
        }
    }
}
