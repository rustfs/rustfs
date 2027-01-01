// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bound selections for the existing, staged ZIP download channel.

use super::*;
use crate::admin::auth::action_credentials_from_envelope;
use crate::admin::handlers::{
    admin_v5::read_json_body_with_validated_query,
    bucket_settings_v5::{authenticate_settings_request, present_value},
    operation_claims_v5::{MAX_RECORD_BYTES, caller_digest, write_operation_record},
    pagination_v5::parse_query,
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::utils::owned_json_response;
use crate::app::object::shared::{local_replication_delete_code, s3_response_version_id};
use crate::storage::{
    authorization::{authorize_missing_object_disclosure, authorize_object_request},
    authorization_actions::versioned_read_action,
    options::get_opts_with_versioning,
    sse::{validate_sse_headers_for_read, validate_ssec_for_read},
    storage_api::{
        ECStore, StorageObjectInfo, contract::object::HTTPPreconditions, decode_tags_to_map,
        ecstore_bucket::utils::check_object_args, ecstore_config::com, ecstore_error::Error as StorageError,
        is_err_object_not_found, is_err_version_not_found,
    },
};
use rustfs_gateway_types::persistence::PersistedVersioningConfiguration;
use rustfs_s3_types::s3_error;
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, SUFFIX_SOURCE_REPLICATION_CHECK, get_header};
use serde_json::{json, value::RawValue};

pub(in crate::admin::handlers) struct CreateObjectZipDownloadV5Handler;

const MAX_SELECTIONS: usize = 1_000;
const MAX_ENTRIES: usize = 10_000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    bucket: String,
    #[serde(default)]
    base_prefix: String,
    #[serde(default)]
    objects: Vec<Box<RawValue>>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default, deserialize_with = "present_value")]
    file_name: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    delivery: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Item {
    object: String,
    #[serde(default, deserialize_with = "present_value")]
    version_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    versions: BTreeMap<String, String>,
    digest: [u8; 32],
}

fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains('\\')
        && !name.chars().any(char::is_control)
        && !(name.as_bytes().get(1) == Some(&b':') && name.as_bytes()[0].is_ascii_alphabetic())
        && name.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

fn relative_name<'a>(base: &str, key: &'a str) -> S3Result<&'a str> {
    key.strip_prefix(base)
        .filter(|name| safe_name(name))
        .ok_or_else(|| s3_error!(InvalidArgument))
}

fn directory(prefix: &str) -> bool {
    prefix.len() <= 1024 && prefix.strip_suffix('/').is_some_and(safe_name)
}

fn valid_version(id: &str) -> bool {
    id == "null" || Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.to_string() == id)
}

impl Input {
    fn selection(self) -> S3Result<(CreateObjectZipDownloadRequest, BTreeMap<String, String>)> {
        check_valid_bucket_name_strict(&self.bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if !(1..=MAX_SELECTIONS).contains(&(self.objects.len() + self.prefixes.len()))
            || (!self.base_prefix.is_empty() && !directory(&self.base_prefix))
            || self
                .prefixes
                .iter()
                .any(|p| !directory(p) || !p.starts_with(&self.base_prefix))
            || self
                .file_name
                .as_ref()
                .is_some_and(|name| name.len() > 255 || name.trim().is_empty() || name.contains(['/', '"']) || !safe_name(name))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let mut objects = Vec::new();
        let mut versions = BTreeMap::new();
        let mut seen = HashSet::new();
        for raw in self.objects {
            // A struct alone would also accept a positional array.
            if !raw.get().starts_with('{') {
                return Err(s3_error!(InvalidArgument));
            }
            let Item { object, version_id } = serde_json::from_str(raw.get()).map_err(|_| s3_error!(InvalidArgument))?;
            if object.len() > 1024
                || object.contains(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
                || check_object_args(&self.bucket, &object).is_err()
                || version_id.as_deref().is_some_and(|id| !valid_version(id))
            {
                return Err(s3_error!(InvalidArgument));
            }
            relative_name(&self.base_prefix, &object)?;
            if seen.insert(object.clone()) {
                if let Some(id) = version_id {
                    versions.insert(object.clone(), id);
                }
                objects.push(object);
            } else if versions.get(&object) != version_id.as_ref() {
                return Err(s3_error!(InvalidArgument, "multiple versions have the same ZIP entry name"));
            }
        }
        let request = CreateObjectZipDownloadRequest {
            bucket: self.bucket,
            prefix: Some(self.base_prefix),
            objects,
            prefixes: self.prefixes,
            filename: self.file_name,
        };
        Ok((request, versions))
    }
}

// A preflight result lives only for the current request. A ticket binds the
// selection digest and original selectors, never a cached read decision.
pub(super) struct Entry {
    pub(super) item: ZipDownloadItem,
    selector: Option<String>,
    versioned: bool,
    suspended: bool,
    identity: [u8; 32],
}

fn fingerprint(info: &StorageObjectInfo) -> S3Result<[u8; 32]> {
    let body = info
        .logical_body_revision()
        .or_else(|| info.version_id.filter(|v| !v.is_nil()))
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let mut digest = Sha256::new();
    digest.update(info.version_id.unwrap_or_default().as_bytes());
    digest.update(body.as_bytes());
    digest.update(info.user_tags.as_bytes());
    Ok(digest.finalize().into())
}

impl Entry {
    pub(super) fn options(&self) -> ObjectOptions {
        ObjectOptions {
            version_id: self.selector.clone(),
            versioned: self.versioned,
            version_suspended: self.suspended,
            ..Default::default()
        }
    }

    pub(super) fn verify(&self, info: &StorageObjectInfo) -> S3Result<()> {
        if info.name != self.item.key
            || local_replication_delete_code(info, self.selector.is_some()).is_some()
            || fingerprint(info)? != self.identity
        {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }
}

struct Scope<'a> {
    record: &'a ObjectZipDownloadToken,
    store: &'a Arc<ECStore>,
    context: Option<&'a Arc<ServerContextSlot>>,
    versioning: PersistedVersioningConfiguration,
    principal: SseKmsPrincipal,
}

impl Scope<'_> {
    fn auth(&self, query: &str) -> S3Result<RequestEnvelope> {
        let bucket = &self.record.request.bucket;
        let uri = format!("/{bucket}{query}").parse().map_err(|_| s3_error!(InvalidArgument))?;
        let mut info = self.record.req_info.clone();
        info.bucket = Some(bucket.clone());
        info.object = None;
        info.version_id = None;
        Ok(token_authorization_request(
            Method::GET,
            uri,
            &self.record.auth_context,
            self.context.cloned(),
            Some(info),
        ))
    }

    async fn read(&self, key: &str, version: Option<&str>) -> S3Result<(Entry, u64)> {
        let bucket = &self.record.request.bucket;
        let query = version.map(|id| format!("?versionId={id}")).unwrap_or_default();
        let mut auth = self.auth(&query)?;
        // Use the same wire condition and storage selector as InspectObject.
        let opts = get_opts_with_versioning(bucket, key, version.map(str::to_owned), None, &HeaderMap::new(), &self.versioning)
            .map_err(|_| s3_error!(InvalidArgument))?;
        let selector = opts.version_id.as_deref();
        authorize_object_request(&mut auth, bucket, key, selector, versioned_read_action(version)).await?;
        let info = match self.store.get_object_info_for_delete(bucket, key, &opts).await {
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
        if info.name != key
            || version.is_some_and(|id| id != s3_response_version_id(info.version_id).as_deref().unwrap_or("null"))
        {
            return Err(s3_error!(ServiceUnavailable));
        }
        if let Some(checked) = auth.object_tag_conditions() {
            let values = decode_tags_to_map(&info.user_tags)
                .into_iter()
                .map(|(key, value)| (format!("ExistingObjectTag/{key}"), vec![value]))
                .collect();
            if !checked.matches(bucket, key, selector) || checked.values != values {
                return Err(s3_error!(AccessDenied));
            }
        }
        validate_sse_headers_for_read(&info.user_defined, &HeaderMap::new())?;
        validate_ssec_for_read(&info.user_defined, None, None)?;
        authorize_sse_kms_object_read(Some(&self.principal), &info.user_defined).await?;
        let entry = Entry {
            item: ZipDownloadItem {
                key: key.to_owned(),
                entry_name: relative_name(self.record.request.prefix.as_deref().unwrap_or_default(), key)?.to_owned(),
            },
            selector: opts.version_id,
            versioned: opts.versioned,
            suspended: opts.version_suspended,
            identity: fingerprint(&info)?,
        };
        Ok((entry, u64::try_from(info.size).map_err(|_| s3_error!(ServiceUnavailable))?))
    }

    async fn expand(&self, versions: &BTreeMap<String, String>) -> S3Result<BTreeMap<String, Option<String>>> {
        let request = &self.record.request;
        let mut keys: BTreeMap<_, _> = request
            .objects
            .iter()
            .map(|key| (key.clone(), versions.get(key).cloned()))
            .collect();
        for prefix in &request.prefixes {
            let mut auth = self.auth("?list-type=2&max-keys=1000")?;
            *auth.uri_mut() = uri_with_prefix_query(auth.uri(), prefix)?;
            authorize_owned_request(&mut auth, Action::S3Action(S3Action::ListBucketAction), None).await?;
            if auth.table_list_access().is_some() {
                return Err(s3_error!(AccessDenied));
            }
        }

        for prefix in normalized_listing_prefixes(request) {
            let mut cursor = None;
            loop {
                let page = self
                    .store
                    .clone()
                    .list_objects_v2(&request.bucket, &prefix, cursor.clone(), None, ZIP_LIST_MAX_KEYS, false, None, false)
                    .await
                    .map_err(storage_error_to_s3)?;
                for object in page.objects {
                    if !object.name.starts_with(&prefix) || object.delete_marker {
                        return Err(s3_error!(ServiceUnavailable));
                    }
                    if object.name.ends_with('/') && object.size == 0 {
                        continue;
                    }
                    if let Some(id) = versions.get(&object.name)
                        && id != s3_response_version_id(object.version_id).as_deref().unwrap_or("null")
                    {
                        return Err(s3_error!(InvalidArgument, "multiple versions have the same ZIP entry name"));
                    }
                    keys.entry(object.name).or_insert(None);
                    if keys.len() > MAX_ENTRIES {
                        return Err(s3_error!(EntityTooLarge));
                    }
                }
                if !page.is_truncated {
                    break;
                }
                let next = page
                    .next_continuation_token
                    .filter(|value| !value.is_empty() && Some(value) != cursor.as_ref())
                    .ok_or_else(|| s3_error!(ServiceUnavailable))?;
                cursor = Some(next);
            }
        }
        Ok(keys)
    }
}

async fn manifest(
    record: &ObjectZipDownloadToken,
    versions: &BTreeMap<String, String>,
    store: &Arc<ECStore>,
    context: Option<&Arc<ServerContextSlot>>,
) -> S3Result<(Vec<Entry>, [u8; 32])> {
    let bucket = &record.request.bucket;
    let snapshot = read_scoped_listing_snapshot(store, bucket, true)
        .await
        .map_err(|_| s3_error!(AccessDenied))?;
    if snapshot.bucket_incarnation != record.bucket_incarnation
        || store
            .table_bucket_enabled(bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
    {
        return Err(s3_error!(AccessDenied));
    }
    let scope = Scope {
        record,
        store,
        context,
        versioning: snapshot
            .versioning
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .unwrap_or_default(),
        principal: zip_download_sse_kms_principal(record)?,
    };
    let keys = scope.expand(versions).await?;
    if keys.is_empty() {
        return Err(s3_error!(InvalidArgument, "ZIP selection is empty"));
    }
    let mut digest = Sha256::new();
    let mut entries = Vec::with_capacity(keys.len());
    let mut size = 0_u64;
    for (key, version) in &keys {
        // Do not let extraction order decide whether a path is a file or a directory.
        if key.match_indices('/').any(|(index, _)| keys.contains_key(&key[..index])) {
            return Err(s3_error!(InvalidArgument, "ambiguous ZIP entry names"));
        }
        let (entry, length) = scope.read(key, version.as_deref()).await?;
        size = size.saturating_add(length);
        if size > OBJECT_ZIP_DOWNLOAD_MAX_ARCHIVE_BYTES {
            return Err(s3_error!(EntityTooLarge));
        }
        digest.update((key.len() as u64).to_be_bytes());
        digest.update(key.as_bytes());
        digest.update(entry.identity);
        entries.push(entry);
    }
    Ok((entries, digest.finalize().into()))
}

pub(super) async fn redeem(record: &ObjectZipDownloadToken, selection: &Selection, store: &Arc<ECStore>) -> S3Result<Vec<Entry>> {
    let (entries, digest) = manifest(record, &selection.versions, store, None).await?;
    if digest != selection.digest {
        return Err(s3_error!(AccessDenied));
    }
    Ok(entries)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    binding: [u8; 32],
    admitted_at: i64,
}

impl Receipt {
    fn issue_time(&self, binding: [u8; 32], now: OffsetDateTime) -> S3Result<OffsetDateTime> {
        let issued = OffsetDateTime::from_unix_timestamp(self.admitted_at).map_err(|_| s3_error!(ServiceUnavailable))?;
        if self.binding != binding || issued + OBJECT_ZIP_DOWNLOAD_TOKEN_TTL <= now {
            return Err(request_id_reused());
        }
        if issued > now {
            return Err(s3_error!(ServiceUnavailable));
        }
        Ok(issued)
    }
}

async fn admit(
    store: &Arc<ECStore>,
    owner: [u8; 32],
    record: &ObjectZipDownloadToken,
    now: OffsetDateTime,
) -> S3Result<OffsetDateTime> {
    // Persist only the immutable binding and original expiry. The token and
    // the caller's credentials are never saved or returned from a receipt.
    let path = format!("admin-v5/media/object-zip/{}/{}.json", faster_hex::hex_string(&owner), record.id);
    let scope = (record.bucket_incarnation, &record.request, &record.selection);
    let bytes = match record.identity_generation {
        Some(generation) => serde_json::to_vec(&(generation, scope)),
        None => serde_json::to_vec(&scope),
    }
    .map_err(|_| s3_error!(InternalError))?;
    let expected = Receipt {
        binding: Sha256::digest(bytes).into(),
        admitted_at: now.unix_timestamp(),
    };
    let conditions = HTTPPreconditions {
        if_none_match: Some("*".to_owned()),
        ..Default::default()
    };
    let receipt = match write_operation_record(Arc::clone(store), &path, &expected, conditions).await {
        Ok(()) => return expected.issue_time(expected.binding, now),
        Err(StorageError::PreconditionFailed) => {
            let (value, _) = com::read_config_limited_preserve_empty_with_metadata_opts(
                Arc::clone(store),
                &path,
                &ObjectOptions::default(),
                MAX_RECORD_BYTES,
            )
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
            serde_json::from_slice::<Receipt>(&value).map_err(|_| s3_error!(ServiceUnavailable))?
        }
        Err(_) => return Err(s3_error!(ServiceUnavailable)),
    };
    receipt.issue_time(expected.binding, now)
}

#[async_trait::async_trait]
impl Operation for CreateObjectZipDownloadV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let identity_generation =
            download_identity_generation(&req, req.req_info().ok_or_else(|| s3_error!(AccessDenied))?).await?;
        license_check().map_err(|e| {
            if e.kind() == io::ErrorKind::PermissionDenied {
                s3_error!(AccessDenied)
            } else {
                s3_error!(InternalError)
            }
        })?;
        if get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some()
            || get_header(req.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).is_some()
        {
            return Err(s3_error!(InvalidArgument));
        }
        let query: Query = parse_query(req.uri().query())?;
        let supplied = request_id(query.request_id.as_deref())?;
        let input: Input = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let private = crate::admin::route_table::is_object_api_path(req.uri().path());
        if input.delivery.as_deref() != private.then_some("ADMIN_MEDIA") || (private && supplied.is_none()) {
            return Err(s3_error!(InvalidArgument));
        }
        let (request, versions) = input.selection()?;
        let bucket_incarnation = read_scoped_listing_snapshot(&store, &request.bucket, false)
            .await
            .map_err(|_| s3_error!(AccessDenied))?
            .bucket_incarnation;
        let mut record = ObjectZipDownloadToken {
            id: supplied.unwrap_or_else(Uuid::new_v4).to_string(),
            principal: authenticated_zip_download_principal(&req)?,
            identity_generation,
            req_info: authenticated_zip_download_req_info(&req)?,
            auth_context: authenticated_zip_download_auth_context(&req),
            bucket_incarnation,
            request,
            selection: None,
        };
        let _permit = acquire_object_zip_download_permit(&record.principal)?;
        let (_, digest) = manifest(&record, &versions, &store, req.envelope().server_context()).await?;
        let observed = read_scoped_listing_snapshot(&store, &record.request.bucket, false)
            .await
            .map_err(|_| s3_error!(AccessDenied))?;
        if observed.bucket_incarnation != bucket_incarnation {
            return Err(s3_error!(AccessDenied));
        }
        record.selection = Some(Selection { versions, digest });
        if private {
            let id = supplied.ok_or_else(|| s3_error!(InvalidArgument))?;
            let key = crate::admin::handlers::object_download::MediaKey::new(&req, &store, id).await?;
            let selection = PrivateArchive {
                request: record.request,
                selection: record.selection.ok_or_else(|| s3_error!(InternalError))?,
                incarnation: record.bucket_incarnation,
            };
            let expiry = key.reserve(&store, &selection, OBJECT_ZIP_DOWNLOAD_TOKEN_TTL).await?;
            return owned_json_response(
                StatusCode::OK,
                &json!({
                    "name":format!("objectZipDownloads/{id}"),
                    "artifact":format!("/rustfs/admin/media/objectDownloads/zip-{id}"),
                    "expireTime":format_expires_at(expiry)?,
                }),
            );
        }
        let now = OffsetDateTime::now_utc();
        let issued = if supplied.is_some() {
            admit(&store, caller_digest(&req)?, &record, now).await?
        } else {
            now
        };
        let key = action_credentials_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let ticket = create_download_token(record, issued, &key)?;
        let artifact = format!("/rustfs/admin/media/v5/objectZipDownloads/{}.zip?token={}", ticket.id, ticket.token);
        if artifact.len() > u16::MAX as usize {
            return Err(s3_error!(EntityTooLarge));
        }
        owned_json_response(
            StatusCode::OK,
            &json!({
                "name":format!("objectZipDownloads/{}",ticket.id),
                "artifact":artifact,
                "expireTime":format_expires_at(ticket.expires_at)?,
            }),
        )
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivateArchive {
    request: CreateObjectZipDownloadRequest,
    selection: Selection,
    incarnation: Uuid,
}

pub(in crate::admin::handlers) async fn read_private(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
) -> S3Result<AdminResponse> {
    let key = crate::admin::handlers::object_download::MediaKey::new(req, store, id).await?;
    let selection: PrivateArchive = key.open(store).await?;
    let req_info = authenticated_zip_download_req_info(req)?;
    let record = ObjectZipDownloadToken {
        id: id.to_string(),
        principal: authenticated_zip_download_principal(req)?,
        identity_generation: download_identity_generation(req, &req_info).await?,
        req_info,
        auth_context: authenticated_zip_download_auth_context(req),
        request: selection.request,
        bucket_incarnation: selection.incarnation,
        selection: Some(selection.selection),
    };
    zip_response(record).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rustfs_s3_types::S3ErrorCode;

    const VERSION: &str = "de305d54-75b4-431b-adb2-eb6b9e546014";

    fn valid(input: serde_json::Value) -> bool {
        serde_json::from_slice::<Input>(&serde_json::to_vec(&input).unwrap()).is_ok_and(|request| request.selection().is_ok())
    }

    #[test]
    fn selection_preserves_literal_keys_and_versions() {
        let key = "folder/原始 + %2F:name";
        let raw = json!({
            "bucket":"photos","basePrefix":"folder/","fileName":"photos.zip",
            "objects":[{"object":key,"versionId":VERSION},{"object":key,"versionId":VERSION},
                        {"object":"folder/plain"},{"object":"folder/legacy","versionId":"null"}],
            "prefixes":["folder/other/","folder/other/child/"]
        });
        let input: Input = serde_json::from_slice(&serde_json::to_vec(&raw).unwrap()).unwrap();
        let (request, versions) = input.selection().unwrap();
        assert_eq!(request.objects, [key, "folder/plain", "folder/legacy"]);
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[key], VERSION);
        assert_eq!(versions["folder/legacy"], "null");
        assert_eq!(normalized_listing_prefixes(&request), ["folder/other/"]);
        assert_eq!(relative_name("folder/", key).unwrap(), "原始 + %2F:name");
        assert!(valid(json!({"bucket":"photos","objects":[{"object":"路".repeat(341)+"a"}]})));
        assert!(!valid(json!({"bucket":"photos","objects":[{"object":"路".repeat(341)+"ab"}]})));
    }

    #[test]
    fn selection_rejects_invalid_shapes_and_conflicting_scopes() {
        for body in [
            r#"{"bucket":"photos","basePrefix":"folder/"}"#,
            r#"{"bucket":"photos","objects":[],"prefixes":[]}"#,
            r#"{"bucket":"photos","objects":[["key","null"]]}"#,
            r#"{"bucket":"photos","objects":[{"object":"key","object":"next"}]}"#,
            r#"{"bucket":"photos","objects":[{"object":"key","versionId":null}]}"#,
            r#"{"bucket":"photos","objects":[{"object":"key","versionId":"null"},{"object":"key"}]}"#,
            r#"{"bucket":"photos","objects":[{"object":"key","versionId":"00000000-0000-0000-0000-000000000000"}]}"#,
            r#"{"bucket":"photos","objects":[{"object":"key","version":"unknown"}]}"#,
            r#"{"bucket":"photos","objects":[{"object":"outside"}],"basePrefix":"folder/"}"#,
            r#"{"bucket":"photos","basePrefix":"folder/","prefixes":["folder-other/"]}"#,
            r#"{"bucket":"photos","prefixes":["folder"]}"#,
            r#"{"bucket":"photos","prefixes":["folder/"],"fileName":"bad\nname.zip"}"#,
            r#"{"bucket":"photos","prefixes":["folder/"],"fileName":null}"#,
            r#"{"bucket":"photos","prefixes":["folder/"],"requestId":"use-query"}"#,
        ] {
            assert!(
                !serde_json::from_str::<Input>(body).is_ok_and(|input| input.selection().is_ok()),
                "{body}"
            );
        }
        for name in ["/absolute", "a/../escape", "a/./b", "a//b", "C:/escape", "a\\file", "../item"] {
            assert!(!valid(json!({"bucket":"photos","objects":[{"object":name}]})));
            assert!(!valid(json!({"bucket":"photos","prefixes":[format!("{name}/")]})));
        }
        assert!(!valid(json!({"bucket":"photos","prefixes":vec!["a/";MAX_SELECTIONS+1]})));
    }

    #[test]
    fn zip_receipts_never_extend_a_grant_or_rebind_a_request_id() {
        let time = OffsetDateTime::UNIX_EPOCH;
        let receipt = Receipt {
            binding: [5; 32],
            admitted_at: time.unix_timestamp(),
        };
        assert_eq!(receipt.issue_time([5; 32], time + Duration::seconds(299)).unwrap(), time);
        for (binding, now) in [([6; 32], time), ([5; 32], time + OBJECT_ZIP_DOWNLOAD_TOKEN_TTL)] {
            assert_eq!(receipt.issue_time(binding, now).unwrap_err().status_code(), Some(StatusCode::CONFLICT));
        }
    }

    #[test]
    fn versioned_ticket_round_trip_keeps_the_bound_selection() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let credentials = Credentials {
            secret_key: Uuid::new_v4().to_string(),
            ..Default::default()
        };
        let request = CreateObjectZipDownloadRequest {
            bucket: "photos".to_owned(),
            prefix: None,
            objects: vec!["raw + %".to_owned()],
            prefixes: vec![],
            filename: None,
        };
        let record = ObjectZipDownloadToken {
            id: Uuid::new_v4().to_string(),
            principal: "reader".to_owned(),
            identity_generation: Some([7; 16]),
            req_info: ReqInfo::default(),
            auth_context: ObjectZipDownloadAuthContext::default(),
            bucket_incarnation: Uuid::new_v4(),
            request,
            selection: Some(Selection {
                versions: BTreeMap::from([("raw + %".to_owned(), VERSION.to_owned())]),
                digest: [5; 32],
            }),
        };
        let ticket = create_download_token(record, now, &credentials).unwrap();
        let saved = validate_download_token(&ticket.id, &ticket.token, now, &credentials).unwrap();
        assert_eq!(saved.identity_generation, Some([7; 16]));
        let authorization = super::zip_download_authorization_request(&saved, None).unwrap();
        assert_eq!(
            authorization.uri().path(),
            format!("/rustfs/admin/media/v5/objectZipDownloads/{}.zip", ticket.id)
        );
        assert!(authorization.uri().query().is_none());
        let selection = saved.selection.unwrap();
        assert_eq!(selection.versions["raw + %"], VERSION);
        assert_eq!(selection.digest, [5; 32]);
        let expired =
            validate_download_token(&ticket.id, &ticket.token, now + OBJECT_ZIP_DOWNLOAD_TOKEN_TTL, &credentials).unwrap_err();
        assert_eq!(expired.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn opened_reader_must_match_the_preflight_generation() {
        let mut info = StorageObjectInfo {
            name: "folder/file".to_owned(),
            version_id: Some(Uuid::parse_str(VERSION).unwrap()),
            data_dir: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let entry = Entry {
            item: ZipDownloadItem {
                key: info.name.clone(),
                entry_name: "file".to_owned(),
            },
            selector: Some(VERSION.to_owned()),
            versioned: true,
            suspended: false,
            identity: fingerprint(&info).unwrap(),
        };
        assert_eq!(entry.options().version_id.as_deref(), Some(VERSION));
        entry.verify(&info).unwrap();
        info.delete_marker = true;
        assert!(entry.verify(&info).is_err());
        info.delete_marker = false;
        info.data_dir = Some(Uuid::new_v4());
        assert!(entry.verify(&info).is_err());
        info.version_id = Some(Uuid::new_v4());
        assert!(entry.verify(&info).is_err());
    }

    proptest! {
        #[test]
        fn zip_never_treats_an_invalid_version_as_current(id in ".{0,80}") {
            let input = json!({"bucket":"photos","objects":[{"object":"k","versionId":id}]});
            let canonical = id == "null" || Uuid::parse_str(&id).is_ok_and(|v| !v.is_nil() && v.hyphenated().to_string()==id);
            prop_assert_eq!(valid(input), canonical);
        }

        #[test]
        fn external_and_ambiguous_zip_names_fail_closed(suffix in "[a-z%+ ]{1,32}") {
            for leading in ["outside/","folder/../","folder//","folder/C:/"] {
                let key = format!("{leading}{suffix}");
                let input = json!({"bucket":"photos","basePrefix":"folder/","objects":[{"object":key}]});
                prop_assert!(!valid(input));
            }
        }
    }
}
