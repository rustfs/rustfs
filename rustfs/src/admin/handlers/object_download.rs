// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Private, resumable object media. A URL identifies an immutable request,
//! never an authority. A fresh signed caller and live S3 policy are required
//! before each stream. Only the protected selection is persisted.

mod playlist;

use super::admin_v5::read_json_body;
use super::bucket_settings_v5::{authenticate_settings_request, present_value};
use super::groups_v5::batch::owner;
use super::inspection_v5::{Inspect, bind_tag_conditions, read_snapshot, revision};
use super::operation_claims_v5::write_bounded_operation_record;
use super::pagination_v5::{PageScope, parse_query};
use super::upload_v5::{canonical_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::access::authorize_get_object;
use crate::admin::storage_api::bucket::metadata_sys::read_scoped_listing_snapshot;
use crate::admin::utils::owned_json_response;
use crate::app::object::{BodyChunks, BoundObjectRead, GetObjectBody, GetObjectFields};
use crate::app::object_usecase::DefaultObjectUsecase;
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use matchit::Params;
use rustfs_s3_types::{Body, S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(super) struct CreateObjectDownloadHandler;
pub(super) struct ReadObjectDownloadHandler;
const MEDIA: &str = "/rustfs/admin/media/objectDownloads/";
const MAX_RECORD: usize = 2 * 1024 * 1024;
pub(in crate::admin::handlers) const MAX_AGE: i64 = 3600;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}
fn denied() -> S3Error {
    s3_error!(AccessDenied)
}
fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Intent {
    Download,
    Preview,
    Share,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Create {
    object: String,
    request_id: String,
    intent: Intent,
    #[serde(default, deserialize_with = "present_value")]
    version_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    revision: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    expire_duration: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    resource: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    bucket: String,
    incarnation: Uuid,
    object: String,
    version: Option<String>,
    revision: String,
    requested_revision: Option<String>,
    intent: Intent,
    duration: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Sealed {
    issued: i64,
    expires: i64,
    selection: serde_json::Value,
}

impl Sealed {
    fn validate(&self, now: i64) -> S3Result<()> {
        if self.issued > now || self.expires <= now || self.expires.saturating_sub(self.issued) > MAX_AGE {
            return Err(denied());
        }
        Ok(())
    }
}

/// The sealed record contains no caller credentials, decrypted object keys
/// or reusable authorization. The same identity must still own the session.
pub(super) struct MediaKey {
    path: String,
    scope: PageScope,
}

impl MediaKey {
    pub(super) async fn new(req: &AdminRequest, store: &ECStore, id: Uuid) -> S3Result<Self> {
        let owner = owner(req).await?;
        let scope = PageScope::for_media(req, &owner, id, "grant")?;
        let path = format!("admin/media/object-download/{}/{}/{id}.json", store.id, faster_hex::hex_string(&owner));
        Ok(Self { scope, path })
    }

    async fn load(&self, store: &Arc<ECStore>) -> S3Result<Sealed> {
        let (bytes, _) = com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path,
            &StorageObjectOptions::default(),
            MAX_RECORD,
        )
        .await
        .map_err(|e| match e {
            StorageError::ConfigNotFound => denied(),
            _ => unavailable(),
        })?;
        let encoded: String = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        let grant: Sealed = self.scope.decode_with_limit(&encoded, MAX_RECORD).map_err(|_| denied())?;
        grant.validate(OffsetDateTime::now_utc().unix_timestamp())?;
        Ok(grant)
    }

    pub(super) async fn open<T: DeserializeOwned>(&self, store: &Arc<ECStore>) -> S3Result<T> {
        serde_json::from_value(self.load(store).await?.selection).map_err(|_| denied())
    }

    pub(super) async fn reserve(
        &self,
        store: &Arc<ECStore>,
        selection: &impl Serialize,
        ttl: Duration,
    ) -> S3Result<OffsetDateTime> {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let grant = Sealed {
            issued: now,
            expires: now + ttl.whole_seconds(),
            selection: serde_json::to_value(selection).map_err(|_| unavailable())?,
        };
        self.install(store, grant).await
    }

    async fn install(&self, store: &Arc<ECStore>, grant: Sealed) -> S3Result<OffsetDateTime> {
        grant.validate(OffsetDateTime::now_utc().unix_timestamp())?;
        let encoded = self.scope.encode_with_limit(&grant, MAX_RECORD)?;
        let conditions = HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        let expires = match write_bounded_operation_record(store.clone(), &self.path, &encoded, conditions, MAX_RECORD).await {
            Ok(()) => grant.expires,
            Err(StorageError::PreconditionFailed) => {
                let existing = self.load(store).await?;
                if existing.selection != grant.selection {
                    return Err(request_id_reused());
                }
                existing.expires
            }
            Err(_) => return Err(unavailable()),
        };
        OffsetDateTime::from_unix_timestamp(expires).map_err(|_| unavailable())
    }
}

fn duration(raw: Option<&str>) -> S3Result<i64> {
    let Some(value) = raw else { return Ok(900) };
    let seconds = value
        .strip_suffix('s')
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|n| (1..=MAX_AGE).contains(n))
        .ok_or_else(invalid)?;
    if format!("{seconds}s") != value {
        return Err(invalid());
    }
    Ok(seconds)
}

#[async_trait::async_trait]
impl Operation for CreateObjectDownloadHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(invalid)?;
        let input: Create = read_json_body(&mut req).await?;
        // External delegation requires its own migrated object-scoped permission.
        if input.intent == Intent::Share {
            return Err(denied());
        }
        let id = canonical_id(&input.request_id).ok_or_else(invalid)?;
        let seconds = duration(input.expire_duration.as_deref())?;
        let selector = Inspect {
            object: input.object,
            version_id: input.version_id,
        };
        let snapshot = read_snapshot(&mut req, bucket, &selector).await?;
        let rev = revision(snapshot.incarnation, &selector.object, &snapshot.info)?;
        if input.revision.as_ref().is_some_and(|v| v != &rev) {
            return Err(s3_error!(PreconditionFailed));
        }
        let size = snapshot
            .info
            .get_actual_size()
            .ok()
            .filter(|s| *s >= 0)
            .ok_or_else(unavailable)?;
        let grant = Grant {
            bucket: bucket.into(),
            incarnation: snapshot.incarnation,
            object: selector.object,
            version: selector.version_id,
            revision: rev,
            requested_revision: input.revision,
            intent: input.intent,
            duration: seconds,
        };
        let store = crate::admin::runtime_sources::object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let key = MediaKey::new(&req, &store, id).await?;
        let expiry = key.reserve(&store, &grant, Duration::seconds(seconds)).await?;
        let mut result = json!({
            "name":format!("objectDownloads/{id}"),"uri":format!("{MEDIA}{id}"),"intent":grant.intent,
            "expireTime":expiry.format(&Rfc3339).map_err(|_|unavailable())?,
            "object":grant.object,"revision":grant.revision,
            "sizeBytes":size.to_string(),"fileName":grant.object.rsplit('/').next().unwrap_or_default(),
            "contentType":snapshot.info.content_type.as_deref().unwrap_or("application/octet-stream"),
        });
        if let Some(id) = &grant.version {
            result["versionId"] = json!(id)
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

fn media_type(raw: Option<&str>, is_preview: bool) -> &str {
    let content = raw.unwrap_or("").split(';').next().unwrap_or("").trim();
    match content {
        "image/png" | "image/webp" | "image/jpeg" | "image/gif" | "image/avif" | "video/mp4" | "video/webm" | "audio/wav"
        | "audio/mpeg" | "audio/mp4" | "audio/ogg" | "video/mp2t" | "audio/aac" | "text/plain"
            if is_preview =>
        {
            content
        }
        _ => "application/octet-stream",
    }
}

fn range(headers: &HeaderMap) -> S3Result<Option<rustfs_gateway_types::ByteRange>> {
    let mut values = headers.get_all(header::RANGE).iter();
    let Some(value) = values.next() else { return Ok(None) };
    if values.next().is_some() {
        return Err(s3_error!(InvalidRange));
    }
    value
        .to_str()
        .ok()
        .and_then(GetObjectFields::parse_range)
        .filter(|range| !matches!(range, rustfs_gateway_types::ByteRange::Suffix { length: 0 }))
        .map(Some)
        .ok_or_else(|| s3_error!(InvalidRange))
}

fn bind_stream(req: &AdminRequest, id: Uuid, incarnation: Uuid, pin: [u8; 32], target: &Inspect) -> BoundObjectRead {
    // Keep peer and transport facts in memory. A fresh request on every
    // retry avoids reusing previous IAM or object-tag decisions.
    let original = req
        .envelope()
        .fork_for_object_operation(Method::GET, req.uri().clone(), HeaderMap::new());
    let key = target.object.clone();
    let version = target.version_id.clone();
    BoundObjectRead {
        incarnation,
        revision: pin,
        reauthorize: Box::new(move || {
            let envelope = original.fork_for_authorization();
            let selected = Inspect {
                object: key.clone(),
                version_id: version.clone(),
            };
            Box::pin(async move {
                let mut req = AdminRequest::new(envelope, Body::empty());
                let store = authenticate_settings_request(&mut req).await?;
                let grant: Grant = MediaKey::new(&req, &store, id).await?.open(&store).await?;
                if grant.incarnation != incarnation || grant.intent == Intent::Share {
                    return Err(denied());
                }
                let root = Inspect {
                    object: grant.object,
                    version_id: grant.version,
                };
                let source = read_snapshot(&mut req, &grant.bucket, &root).await?;
                if source.incarnation != incarnation || revision(incarnation, &root.object, &source.info)? != grant.revision {
                    return Err(s3_error!(PreconditionFailed));
                }
                let snapshot = if root.object == selected.object && root.version_id == selected.version_id {
                    source
                } else {
                    if grant.intent != Intent::Preview {
                        return Err(denied());
                    }
                    read_snapshot(&mut req, &grant.bucket, &selected).await?
                };
                if snapshot.incarnation != incarnation || snapshot.info.deletion_revision(incarnation) != Some(pin) {
                    return Err(s3_error!(PreconditionFailed));
                }
                Ok(())
            })
        }),
    }
}

#[async_trait::async_trait]
impl Operation for ReadObjectDownloadHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let id = params.get("download").ok_or_else(invalid)?;
        let Read { resource } = parse_query(req.uri().query())?;
        if !req.body_is_known_empty() {
            return Err(invalid());
        }
        let store = authenticate_settings_request(&mut req).await?;
        let range = range(req.headers())?;
        if let Some(raw) = id.strip_prefix("zip-") {
            if resource.is_some() || range.is_some() {
                return Err(invalid());
            }
            return super::object_zip_download::read_private(&req, &store, canonical_id(raw).ok_or_else(invalid)?).await;
        }
        let id = canonical_id(id).ok_or_else(denied)?;
        let key = MediaKey::new(&req, &store, id).await?;
        let sealed = key.load(&store).await?;
        let grant: Grant = serde_json::from_value(sealed.selection).map_err(|_| denied())?;
        let preview = grant.intent == Intent::Preview;
        if grant.intent == Intent::Share {
            return Err(denied());
        }
        let mut target = Inspect {
            object: grant.object,
            version_id: grant.version,
        };
        let mut snapshot = read_snapshot(&mut req, &grant.bucket, &target).await?;
        if snapshot.incarnation != grant.incarnation
            || revision(snapshot.incarnation, &target.object, &snapshot.info)? != grant.revision
        {
            return Err(s3_error!(PreconditionFailed));
        }
        let resources = PageScope::for_media(&req, &owner(&req).await?, id, "hls")?;
        if let Some(resource) = resource {
            if !preview {
                return Err(denied());
            }
            let child: playlist::Resource = resources.decode(Some(&resource))?.ok_or_else(denied)?;
            target = Inspect {
                object: child.object,
                version_id: None,
            };
            snapshot = read_snapshot(&mut req, &grant.bucket, &target).await?;
            if snapshot.incarnation != grant.incarnation {
                return Err(s3_error!(PreconditionFailed));
            }
            // Pin a child on its first authorized read. A replayed segment or
            // byte range must not silently follow an overwrite. The parent
            // remains mandatory and no child outlives the original ticket.
            let digest = Sha256::digest(target.object.as_bytes());
            let child_key = MediaKey {
                path: format!("{}.resources/{}.json", key.path, faster_hex::hex_string(&digest)),
                scope: PageScope::for_media(&req, &owner(&req).await?, id, "hls-binding")?,
            };
            let rev = revision(snapshot.incarnation, &target.object, &snapshot.info)?;
            child_key
                .install(
                    &store,
                    Sealed {
                        issued: sealed.issued,
                        expires: sealed.expires,
                        selection: json!({"key":target.object,"revision":rev}),
                    },
                )
                .await?;
        }
        let manifest = preview && playlist::manifest(&target.object, snapshot.info.content_type.as_deref());
        if manifest && range.is_some() {
            return Err(s3_error!(InvalidRange));
        }
        let pin = snapshot.info.deletion_revision(grant.incarnation).ok_or_else(unavailable)?;
        let slot = req.envelope().server_context().ok_or_else(unavailable)?;
        let mut headers = HeaderMap::new();
        if let Some(value) = req.headers().get(header::RANGE) {
            headers.insert(header::RANGE, value.clone());
        }
        let uri = match &target.version_id {
            Some(version) => format!("/{}?versionId={version}", grant.bucket),
            None => format!("/{}", grant.bucket),
        }
        .parse()
        .map_err(|_| invalid())?;
        let mut envelope = req.envelope().fork_for_object_operation(Method::GET, uri, headers);
        let null_selector = (target.version_id.as_deref() == Some("null")).then(|| Uuid::nil().to_string());
        let selector = null_selector.as_deref().or(target.version_id.as_deref());
        bind_tag_conditions(&mut envelope, &grant.bucket, &target.object, selector, &snapshot.info)?;
        authorize_get_object(slot, &mut envelope, &grant.bucket, &target.object, selector).await?;
        let bound = bind_stream(&req, id, grant.incarnation, pin, &target);
        let input = GetObjectFields {
            bucket: grant.bucket.clone(),
            key: target.object.clone(),
            part_number: None,
            version_id: target.version_id,
            range,
            sse_customer_key: None,
            sse_customer_key_md5: None,
        };
        let usecase = DefaultObjectUsecase::with_context(slot.app_context());
        let result = usecase.execute_bound_get_object(envelope, input, Some(bound)).await?;
        let current = read_scoped_listing_snapshot(&store, &grant.bucket, false)
            .await
            .map_err(|_| unavailable())?;
        if current.bucket_incarnation != grant.incarnation {
            return Err(s3_error!(PreconditionFailed));
        }
        let output = result.output;
        let status = output.range_status().unwrap_or(StatusCode::OK);
        let mut body = match output.body {
            Some(GetObjectBody::Bytes(bytes)) => Body::from(bytes),
            Some(GetObjectBody::Stream(stream)) => {
                let stream = rustfs_gateway_stream::ByteStream::new(stream).map_err(|_| unavailable())?;
                Body::from_stream(BodyChunks::with_trailers(stream.into_body(), None).0)
            }
            None => Body::empty(),
        };
        let mut headers = HeaderMap::new();
        let mut length = output.dto.content_length;
        let content_type = if manifest {
            let rewritten = playlist::rewrite(body, &resources, id, &target.object).await?;
            length = Some(rewritten.len() as i64);
            body = Body::from(rewritten);
            "application/vnd.apple.mpegurl"
        } else {
            media_type(output.dto.content_type.as_deref(), preview)
        };
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_str(content_type).map_err(|_| unavailable())?);
        headers.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
        headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; sandbox"));
        headers.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static(if preview { "inline" } else { "attachment" }),
        );
        if !manifest {
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        }
        if let Some(len) = length.filter(|n| *n >= 0) {
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len as u64));
        }
        if let Some(content_range) = output.dto.content_range {
            headers.insert(header::CONTENT_RANGE, HeaderValue::from_str(&content_range).map_err(|_| unavailable())?);
        }
        Ok(AdminResponse::with_headers(status, body, headers))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn media_grant_is_not_valid_before_issue_or_at_expiry() {
        let grant = Sealed {
            issued: 10,
            expires: 20,
            selection: json!({}),
        };
        assert!(grant.validate(9).is_err());
        assert!(grant.validate(10).is_ok());
        assert!(grant.validate(19).is_ok());
        assert!(grant.validate(20).is_err());
        assert!(
            Sealed {
                expires: MAX_AGE + 11,
                ..grant
            }
            .validate(10)
            .is_err()
        );
        assert_eq!(duration(None).unwrap(), 900);
        for value in ["", "0s", "01s", "-1s", "+1s", "3601s", "10", "2.5s"] {
            assert!(duration(Some(value)).is_err());
        }
    }

    #[test]
    fn media_range_does_not_ignore_malformed_or_multiple_ranges() {
        let mut headers = HeaderMap::new();
        assert!(range(&headers).unwrap().is_none());
        for value in ["bytes=1-3,8-9", "items=2-4", "bytes=-", "invalid"] {
            headers.insert(header::RANGE, HeaderValue::from_static(value));
            assert!(range(&headers).is_err());
        }
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=2-"));
        assert!(range(&headers).unwrap().is_some());
        headers.append(header::RANGE, HeaderValue::from_static("bytes=3-"));
        assert!(range(&headers).is_err());
    }

    proptest! {
        #[test]
        fn media_durations_are_positive_bounded_canonical_seconds(raw in ".{0,48}") {
            if let Ok(seconds)=duration(Some(&raw)) {
                prop_assert!((1..=MAX_AGE).contains(&seconds));
                prop_assert_eq!(raw,format!("{seconds}s"));
            }
        }
        #[test]
        fn media_request_cannot_add_an_unsigned_source(name in "[A-Za-z]{1,32}",source in ".{0,1024}") {
            prop_assume!(!matches!(name.as_str(),"object"|"requestId"|"intent"|"versionId"|"revision"|"expireDuration"));
            let input=json!({"object":"folder/","requestId":Uuid::new_v4().to_string(),"intent":"PREVIEW",(name):source});
            prop_assert!(serde_json::from_value::<Create>(input).is_err());
        }
    }
}
