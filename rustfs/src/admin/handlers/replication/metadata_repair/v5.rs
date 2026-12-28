// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Exact-version repair at a replica. Keep the original evidence verifier,
//! S3 authorization and storage conditions shared with the v3 transport.
use super::*;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body},
    bucket_settings_v5::{authenticate_settings_request, named_fields, present_value},
    operation_claims_v5::{MAX_RECORD_BYTES, caller_digest, write_operation_record},
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::replication::ReplicationStatusType;
use crate::storage::storage_api::{
    contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError, with_config_object_write_lock,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, s3_error};
use rustfs_utils::http::{SUFFIX_TAGGING_TIMESTAMP, get_consistent_str};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use time::format_description::well_known::Rfc3339;

pub(crate) struct RepairReplicaTagsV5Handler;
pub(crate) struct RepairReplicaMetadataV5Handler;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Tag {
    key: String,
    value: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Tags {
    object: String,
    version_id: Uuid,
    tags: Vec<Tag>,
    expected_digest: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Metadata {
    object: String,
    version_id: Uuid,
    expected_digest: String,
    #[serde(deserialize_with = "named_fields")]
    metadata: LegacyReplicaRepairEvidence,
    reason: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}
fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn bucket_name(params: &Params<'_, '_>) -> S3Result<String> {
    let bucket = params.get("bucket").ok_or_else(invalid)?;
    check_valid_bucket_name_strict(bucket).map_err(|_| invalid())?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
        return Err(invalid());
    }
    Ok(bucket.to_string())
}

fn check_target(object: &str, version: Uuid) -> S3Result<()> {
    if object.is_empty() || object.len() > 1024 || object.contains('\0') || version.is_nil() {
        return Err(invalid());
    }
    Ok(())
}

impl Tags {
    fn prepare(self) -> S3Result<Repair> {
        check_target(&self.object, self.version_id)?;
        if !(1..=10).contains(&self.tags.len())
            || !(1..=256).contains(&self.expected_digest.len())
            || !self
                .expected_digest
                .bytes()
                .all(|byte| byte.is_ascii_graphic() && byte != b'"')
        {
            return Err(invalid());
        }
        let tags: Vec<_> = self
            .tags
            .into_iter()
            .map(|tag| PersistedTag {
                key: Some(tag.key),
                value: Some(tag.value),
            })
            .collect();
        validate_tag_set_entries(&tags).map_err(|_| s3_error!(InvalidTag))?;
        Ok(Repair::Tags {
            key: self.object,
            version: self.version_id,
            etag: self.expected_digest,
            tags,
        })
    }
}

impl Metadata {
    fn prepare(self) -> S3Result<Repair> {
        check_target(&self.object, self.version_id)?;
        if self.reason.trim().is_empty() || self.reason.len() > 512 || self.reason.chars().any(char::is_control) {
            return Err(invalid());
        }
        if !self.metadata.is_usable()
            || !self.expected_digest.bytes().all(|c| matches!(c,b'0'..=b'9'|b'a'..=b'f'))
            || self.metadata.key != self.object
            || self.metadata.target.version_id != self.version_id
            || self.metadata.body_sha256 != self.expected_digest
        {
            return Err(etag_mismatch());
        }
        Ok(Repair::Audited(Box::new(self.metadata)))
    }
}

enum Repair {
    Tags {
        key: String,
        version: Uuid,
        etag: String,
        tags: Vec<PersistedTag>,
    },
    Audited(Box<LegacyReplicaRepairEvidence>),
}

impl Repair {
    fn method(&self) -> &'static str {
        match self {
            Self::Tags { .. } => "RepairReplicaTags",
            Self::Audited(_) => "RepairReplicaMetadata",
        }
    }

    fn destination(&self) -> Destination<'_> {
        match self {
            Self::Tags { key, version, tags, .. } => Destination::Tags {
                key,
                version: *version,
                tags,
            },
            Self::Audited(evidence) => Destination::Metadata(evidence),
        }
    }

    async fn commit(self, bucket: &str, mut destination: AuthorizedDestination) -> S3Result<AdminResponse> {
        match self {
            Self::Audited(evidence) => destination.apply_metadata(bucket, *evidence).await,
            Self::Tags {
                key,
                version,
                etag,
                tags,
            } => {
                let info = destination
                    .store
                    .get_object_info_for_delete(bucket, &key, &destination.opts)
                    .await
                    .map_err(ApiError::from)?;
                if info.version_id != Some(version)
                    || info.delete_marker
                    || info.is_dir
                    || (!info.user_tags.is_empty() && info.user_tags.as_str() != encode_stored_tags(tags.clone()))
                    || info.replication_status != ReplicationStatusType::Replica
                    || info.etag.as_deref().map(|v| v.trim_matches('"')) != Some(etag.as_str())
                {
                    return Err(etag_mismatch());
                }
                let incarnation = destination.opts.expected_bucket_incarnation_id.ok_or_else(unavailable)?;
                destination.opts.expected_tag_revision = Some(info.tag_revision(incarnation).ok_or_else(etag_mismatch)?);
                // A local fill has no authority to advance the source clock.
                // A concurrent tag update also invalidates the locked revision.
                let tagging_timestamp = get_consistent_str(&info.user_defined, SUFFIX_TAGGING_TIMESTAMP)
                    .and_then(|clock| OffsetDateTime::parse(clock, &Rfc3339).ok())
                    .filter(|clock| *clock > OffsetDateTime::UNIX_EPOCH && *clock <= OffsetDateTime::now_utc())
                    .ok_or_else(etag_mismatch)?;
                destination
                    .apply_tags(
                        bucket,
                        ReplicaTagRepairRequest {
                            key,
                            version_id: version,
                            etag,
                            tagging_timestamp,
                            tags,
                        },
                    )
                    .await
            }
        }
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
enum State {
    Started,
    Applied,
    Conflict,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim {
    version: u8,
    binding: [u8; 32],
    incarnation: Uuid,
    created: OffsetDateTime,
    state: State,
}

fn accepted() -> S3Result<AdminResponse> {
    owned_json_response(StatusCode::OK, &json!({"accepted":true,"state":"APPLIED"}))
}

impl Claim {
    fn replay(&self, binding: [u8; 32], incarnation: Uuid) -> S3Result<AdminResponse> {
        if self.version != 1 || self.incarnation.is_nil() {
            return Err(unavailable());
        }
        if self.binding != binding || self.incarnation != incarnation {
            return Err(request_id_reused());
        }
        match self.state {
            State::Applied => accepted(),
            State::Conflict => Err(etag_mismatch()),
            // Loss of the completion record must not apply an earlier command
            // a second time after a later S3 mutation.
            State::Started => Err(unavailable()),
        }
    }

    async fn read(store: &Arc<ECStore>, path: &str) -> S3Result<Option<(Self, String)>> {
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(value) => value,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let record = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        let revision = info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?;
        Ok(Some((record, revision)))
    }
}

fn digest(bucket: &str, input: &impl Serialize) -> S3Result<[u8; 32]> {
    let bytes = serde_json::to_vec(&(bucket, input)).map_err(|_| invalid())?;
    Ok(Sha256::digest(bytes).into())
}

async fn execute(
    mut req: AdminRequest,
    store: Arc<ECStore>,
    bucket: String,
    id: Uuid,
    binding: [u8; 32],
    repair: Repair,
) -> S3Result<AdminResponse> {
    let owner = caller_digest(&req)?;
    let method = repair.method();
    let path = format!(
        "admin-v5/replica-repair/{method}/{}/{}/{id}.json",
        store.id,
        faster_hex::hex_string(&owner)
    );
    with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |lock| async move {
        if !Arc::ptr_eq(&authenticate_settings_request(&mut req).await?, &store) || caller_digest(&req)? != owner {
            return Err(s3_error!(AccessDenied));
        }
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&method) {
            return Err(unavailable());
        }
        let mut destination = prepare_destination(&mut req, &bucket, repair.destination(), Some(store.id)).await?;
        if !Arc::ptr_eq(&store, &destination.store) || lock.is_lock_lost() {
            return Err(unavailable());
        }
        let incarnation = destination
            .opts
            .expected_bucket_incarnation_id
            .filter(|id| !id.is_nil())
            .ok_or_else(unavailable)?;
        if let Some((previous, _)) = Claim::read(&store, &path).await? {
            return previous.replay(binding, incarnation);
        }
        let mut record = Claim {
            version: 1,
            incarnation,
            binding,
            created: OffsetDateTime::now_utc(),
            state: State::Started,
        };
        let create = HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        write_operation_record(store.clone(), &path, &record, create)
            .await
            .map_err(|_| unavailable())?;
        let (saved, etag) = Claim::read(&store, &path).await?.ok_or_else(unavailable)?;
        if saved.version != 1
            || saved.state != State::Started
            || saved.incarnation != incarnation
            || saved.binding != binding
            || lock.is_lock_lost()
        {
            return Err(unavailable());
        }
        if let Some(signal) = lock.lock_lost_signal() {
            destination.opts.add_namespace_lock_lost_signal(signal);
        }
        match repair.commit(&bucket, destination).await {
            Ok(_) => record.state = State::Applied,
            Err(error) if matches!(error.code(), S3ErrorCode::PreconditionFailed) || error.code().as_str() == "EtagMismatch" => {
                record.state = State::Conflict
            }
            Err(error) => return Err(error),
        }
        if lock.is_lock_lost() {
            return Err(unavailable());
        }
        let update = HTTPPreconditions {
            if_match: Some(etag),
            ..Default::default()
        };
        write_operation_record(store, &path, &record, update)
            .await
            .map_err(|_| unavailable())?;
        record.replay(binding, incarnation)
    })
    .await
    .map_err(|_| unavailable())?
}

#[async_trait::async_trait]
impl Operation for RepairReplicaTagsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_name(&params)?;
        let store = authenticate_settings_request(&mut req).await?;
        let input: Tags = read_limited_json_body(&mut req, MAX_REPAIR_BODY).await?;
        let id = request_id(input.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let binding = digest(&bucket, &input)?;
        execute(req, store, bucket, id, binding, input.prepare()?).await
    }
}

#[async_trait::async_trait]
impl Operation for RepairReplicaMetadataV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_name(&params)?;
        let store = authenticate_settings_request(&mut req).await?;
        let input: Metadata = read_limited_json_body(&mut req, MAX_REPAIR_BODY).await?;
        let id = request_id(input.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let binding = digest(&bucket, &input)?;
        execute(req, store, bucket, id, binding, input.prepare()?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::Value;

    const KEY: &str = "folder/a + %2F/汉字";
    fn tags() -> Value {
        json!({"object":KEY,"versionId":Uuid::new_v4(),"tags":[{"key":"stage","value":"one"}],"expectedDigest":"abc123-2"})
    }

    fn evidence() -> Value {
        let clock = "2023-05-06T12:00:11Z";
        let version = Uuid::new_v4();
        let target = json!({"bucket":"replica","bucket_incarnation_id":Uuid::new_v4(),"version_id":version,
            "data_dir":Uuid::new_v4(),"etag":"abc123","object_mtime":clock,"user_metadata":{},"tags":[]});
        let mut source = target.clone();
        source["bucket"] = json!("origin");
        source["bucket_incarnation_id"] = json!(Uuid::new_v4());
        source["tags"] = tags()["tags"].clone();
        json!({"object":KEY,"versionId":version,"expectedDigest":"a".repeat(64),"reason":"confirmed historical receipt",
            "metadata":{"key":KEY,"source_release":"1.0.0-beta.11","source":source,"target":target,
            "body_size":3,"body_sha256":"a".repeat(64),"source_target_receipt_id":"copy-1","target_receipt_id":"copy-1",
            "target_last_category_write_id":"copy-1","repair":{"kind":"tags","source_tag_request_id":"tag-1","source_tagging_timestamp":clock}}})
    }

    #[test]
    fn pure_repair_keeps_the_exact_key_and_validates_requested_tags_and_digest() {
        let input: Tags = serde_json::from_value(tags()).unwrap();
        let version = input.version_id;
        let repair = input.prepare().unwrap();
        assert!(matches!(repair.destination(),Destination::Tags{key:KEY,version:id,tags} if id==version && tags.len()==1));
        for (field, value) in [
            ("object", json!("")),
            ("versionId", json!(Uuid::nil())),
            ("tags", json!([])),
            ("tags", json!([{"key":"same","value":"one"},{"key":"same","value":"two"}])),
            ("expectedDigest", json!("")),
            ("expectedDigest", json!("\"abc\"")),
            ("expectedDigest", json!("a".repeat(257))),
            ("expectedDigest", json!("a\tb")),
            ("requestId", Value::Null),
            ("unknown", json!(true)),
        ] {
            let mut body = tags();
            body[field] = value;
            assert!(
                serde_json::from_value::<Tags>(body).map_or(true, |input| input.prepare().is_err()),
                "{field}"
            );
        }
    }

    #[test]
    fn evidence_and_request_must_agree_on_digest_target_version_and_literal_key() {
        let input: Metadata = serde_json::from_value(evidence()).unwrap();
        assert!(matches!(input.prepare().unwrap(), Repair::Audited(_)));
        for (field, value) in [
            ("object", json!(KEY.replace("%2F", "/"))),
            ("versionId", json!(Uuid::new_v4())),
            ("expectedDigest", json!("b".repeat(64))),
            ("reason", json!("  ")),
            ("reason", json!("a\nb")),
            ("reason", json!("中".repeat(171))),
            ("metadata", json!([])),
        ] {
            let mut body = evidence();
            body[field] = value;
            assert!(
                serde_json::from_value::<Metadata>(body).map_or(true, |input| input.prepare().is_err()),
                "{field}"
            );
        }
        let mut body = evidence();
        body["metadata"]["target_last_category_write_id"] = json!("newer");
        assert!(serde_json::from_value::<Metadata>(body).unwrap().prepare().is_err());
    }

    #[test]
    fn completed_receipt_only_replays_the_original_request_for_the_same_incarnation() {
        let input: Metadata = serde_json::from_value(evidence()).unwrap();
        let original = digest("replica", &input).unwrap();
        let incarnation = Uuid::new_v4();
        let mut claim = Claim {
            version: 1,
            binding: original,
            incarnation,
            created: OffsetDateTime::now_utc(),
            state: State::Started,
        };
        assert!(claim.replay(original, incarnation).is_err());
        claim.state = State::Applied;
        assert!(claim.replay(original, incarnation).is_ok());
        assert!(claim.replay(original, Uuid::new_v4()).is_err());
        assert!(claim.replay(digest("another", &input).unwrap(), incarnation).is_err());
        let mut changed = input;
        changed.reason.push('2');
        assert!(claim.replay(digest("replica", &changed).unwrap(), incarnation).is_err());
    }

    proptest! {
        #[test]
        fn only_named_versions_with_safe_entity_tags_are_accepted(value in ".{0,260}") {
            let mut body=tags();
            body["expectedDigest"]=json!(value);
            if serde_json::from_value::<Tags>(body).unwrap().prepare().is_ok() {
                prop_assert!((1..=256).contains(&value.len()));
                prop_assert!(value.bytes().all(|ch|ch.is_ascii_graphic() && ch!=b'"'));
            }
        }
    }
}
