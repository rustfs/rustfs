// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional revocation of local, registered data-object lock holders.

use super::super::admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, single_node_deployment, valid_etag};
use super::super::bucket_settings_v5::present_request_id;
use super::super::cluster_v5::{authenticate, authorize_with_credentials, authorize_with_scope};
use super::super::mutation_receipt_v5::{Admission, Request};
use super::super::operation_claims_v5::credential_digest;
use super::super::pagination_v5::{DirectoryPage, parse_query};
use super::super::recovery_identity;
use crate::admin::auth::AdminResourceScope;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use rustfs_lock::{FastObjectLockManager, ObjectKey, ObjectLockInfo};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use uuid::Uuid;

pub(in crate::admin::handlers) struct ListLocksV5Handler {}
pub(in crate::admin::handlers) struct ForceUnlockV5Handler {}

const TARGET_ESCAPES: &AsciiSet = &CONTROLS.add(b'%').add(b'?').add(b'#');
const LIST: &str = "ListLocks";
const UNLOCK: &str = "ForceUnlock";
// Physical guard IDs are allocated from a process-local counter.
static PROCESS: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);

fn local_manager(store: &ECStore) -> Option<Arc<FastObjectLockManager>> {
    if store.id.is_nil() || !single_node_deployment(store) {
        return None;
    }
    store.weak_instance_ctx().upgrade()?.lock_manager().as_fast_lock_manager()
}

pub(in crate::admin::handlers) async fn supported(store: &ECStore) -> bool {
    !store.setup_is_dist_erasure().await && local_manager(store).is_some()
}

async fn active(req: &AdminRequest, app: &Arc<AppContext>, method: &'static str) -> S3Result<Arc<FastObjectLockManager>> {
    let store = app.object_store();
    if !single_node_deployment(&store)
        || !deployment_methods(req, &store).await.contains(&method)
        || store.setup_is_dist_erasure().await
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    recovery_identity::require_active(req, app)?;
    local_manager(&store).ok_or_else(|| s3_error!(ServiceUnavailable))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Unlock {
    etag: String,
    reason: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

impl Unlock {
    fn validate(&self, id: &str) -> S3Result<()> {
        if id.len() != 64
            || !id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || !valid_etag(&self.etag)
            || self.reason.trim().is_empty()
            || self.reason.len() > 512
            || self.reason.chars().any(char::is_control)
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }
}

// Never list or revoke internal config, transaction, table or bucket
// lifecycle locks. In particular, durable receipt I/O acquires its own locks.
fn data_object(key: &ObjectKey) -> bool {
    check_valid_bucket_name_strict(&key.bucket).is_ok()
        && !key.object.is_empty()
        && ![".rustfs.sys", ".minio.sys", ".rustfs-table/", ".rustfs-vector/"]
            .iter()
            .any(|prefix| key.object.starts_with(*prefix))
        && key
            .version
            .as_deref()
            .is_none_or(|v| v == "null" || Uuid::try_parse(v).is_ok())
}

fn digest(input: &impl Serialize) -> S3Result<String> {
    let bytes = serde_json::to_vec(input).map_err(|_| s3_error!(InternalError))?;
    Ok(faster_hex::hex_string(&Sha256::digest(bytes)))
}

#[derive(Serialize)]
struct Lock {
    name: String,
    target: String,
    generation: String,
    etag: String,
    #[serde(skip)]
    holder: ObjectLockInfo,
    #[serde(skip)]
    ids: Vec<u64>,
}

fn locks(manager: &FastObjectLockManager, deployment: Uuid, topology: u64, process: Uuid) -> S3Result<BTreeMap<String, Lock>> {
    let mut rows = BTreeMap::new();
    for (holder, _, ids) in manager.list_locks_with_holder_generations() {
        let Some(ids) = ids.filter(|ids| !ids.is_empty() && data_object(&holder.key)) else {
            continue;
        };
        let key = &holder.key;
        let id = digest(&("lock", deployment, key, holder.mode, holder.owner.as_ref()))?;
        let name = format!("locks/{id}");
        let generation = digest(&("grants", process, topology, &id, &ids))?;
        let etag = format!("\"{}\"", digest(&("unlock", &name, &generation))?);
        let object = utf8_percent_encode(&key.object, TARGET_ESCAPES);
        let mut target = format!("{}/{object}", key.bucket);
        if let Some(version) = &key.version {
            target.push_str("?versionId=");
            target.push_str(version);
        }
        rows.insert(
            id,
            Lock {
                name,
                target,
                generation,
                etag,
                holder,
                ids,
            },
        );
    }
    Ok(rows)
}

#[async_trait::async_trait]
impl Operation for ListLocksV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _) = authorize_with_credentials(&req, AdminAction::TopLocksAdminAction).await?;
        if req.method() != Method::GET || !req.body_is_known_empty() {
            return Err(s3_error!(InvalidRequest));
        }
        let query: Query = parse_query(req.uri().query())?;
        let page = DirectoryPage::new("locks", query.filter.as_deref(), false, query.page_size.as_deref(), query.page_token)?;
        let manager = active(&req, &app, LIST).await?;
        let store = app.object_store();
        let topology = store.topology_generation();
        let rows = locks(&manager, store.id, topology, *PROCESS)?;
        let (entries, next) = page.select_searching(&req, LIST, &(topology, *PROCESS), rows, |row, term| {
            row.target.to_ascii_lowercase().contains(term)
        })?;
        let mut result = json!({"locks":entries});
        if let Some(next) = next {
            result["nextPageToken"] = json!(next);
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

fn receipt(value: &Value) -> S3Result<AdminResponse> {
    match value["accepted"].as_bool() {
        Some(true) if value["state"] == "RELEASED" => owned_json_response(StatusCode::OK, value),
        Some(false) => Err(etag_mismatch()),
        _ => Err(s3_error!(ServiceUnavailable)),
    }
}

async fn authorize_unlock(
    req: &AdminRequest,
    app: &Arc<AppContext>,
    owner: [u8; 32],
    bucket: &str,
    object: &str,
) -> S3Result<()> {
    let (active, credential) = authorize_with_scope(
        req,
        AdminAction::ForceUnlockAdminAction,
        AdminResourceScope::bucket_object(bucket, object),
    )
    .await?;
    if !Arc::ptr_eq(&active, app) || credential_digest(&credential) != owner {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

// Once the holder is gone, only the encrypted receipt can identify the
// resource whose current grant must be checked. Older receipts required a global grant.
fn replay_parts(value: &Value) -> S3Result<(&str, &str, &Value)> {
    match (value.get("bucket"), value.get("object"), value.get("result")) {
        (None, None, None) if value["accepted"].is_boolean() => Ok(("", "", value)),
        (Some(Value::String(bucket)), Some(Value::String(object)), Some(result)) if !bucket.is_empty() && !object.is_empty() => {
            Ok((bucket, object, result))
        }
        _ => Err(s3_error!(ServiceUnavailable)),
    }
}

async fn replay_receipt(req: &AdminRequest, app: &Arc<AppContext>, owner: [u8; 32], value: &Value) -> S3Result<AdminResponse> {
    let (bucket, object, result) = replay_parts(value)?;
    authorize_unlock(req, app, owner, bucket, object).await?;
    receipt(result)
}

#[async_trait::async_trait]
impl Operation for ForceUnlockV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, credential) = authenticate(&req).await?;
        let owner = credential_digest(&credential);
        if req.method() != Method::POST || req.uri().query().is_some() {
            return Err(s3_error!(InvalidRequest));
        }
        let body: Unlock = read_limited_json_body(&mut req, 4096).await?;
        let id = params.get("lock").ok_or_else(|| s3_error!(InvalidArgument))?;
        body.validate(id)?;
        let manager = active(&req, &app, UNLOCK).await?;
        let store = app.object_store();
        recovery_identity::check(req.headers(), None, store.id)?;
        let replay = Request::for_owner(&req, UNLOCK, body.request_id.as_deref(), &(id, &body.etag, &body.reason), || Ok(owner))?;
        let topology = store.topology_generation();
        let row = locks(&manager, store.id, topology, *PROCESS)?.remove(id);
        let Some(row) = row else {
            let recorded = replay.lookup(&store).await;
            if let Ok(Some(value)) = &recorded {
                return replay_receipt(&req, &app, owner, value).await;
            }
            authorize_unlock(&req, &app, owner, "", "").await?;
            return Err(recorded.err().unwrap_or_else(etag_mismatch));
        };
        let key = &row.holder.key;
        authorize_unlock(&req, &app, owner, &key.bucket, &key.object).await?;
        if let Some(value) = replay.lookup(&store).await? {
            return replay_receipt(&req, &app, owner, &value).await;
        }
        if row.etag != body.etag {
            return Err(etag_mismatch());
        }
        let permit = match replay.begin(&store).await? {
            Admission::Replay(value) => return replay_receipt(&req, &app, owner, &value).await,
            Admission::Fresh(permit) => permit,
        };

        // The claim is durable before revocation. Never hold a shard lock
        // across receipt I/O or call the unconditional v3 release primitive.
        authorize_unlock(&req, &app, owner, &key.bucket, &key.object).await?;
        let current = active(&req, &app, UNLOCK).await?;
        let released = Arc::ptr_eq(&manager, &current)
            && store.topology_generation() == topology
            && manager.force_unlock_holder(&row.holder, &row.ids);
        let value = if released {
            json!({"accepted":true,"state":"RELEASED"})
        } else {
            json!({"accepted":false})
        };
        permit
            .finish(&json!({"bucket": key.bucket, "object": key.object, "result": value}))
            .await?;
        receipt(&value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn replay_retains_the_literal_lock_resource_only_in_the_sealed_record() {
        let result = json!({"accepted":true,"state":"RELEASED"});
        let record = json!({"bucket":"photos","object":"folder/a%2Fb+name","result":result});
        assert_eq!(replay_parts(&record).unwrap(), ("photos", "folder/a%2Fb+name", &result));
        assert_eq!(replay_parts(&result).unwrap(), ("", "", &result));
        for malformed in [
            json!({"bucket":"photos","result":result}),
            json!({"object":"key","result":result}),
            json!({"bucket":"photos","object":"","result":result}),
        ] {
            assert!(replay_parts(&malformed).is_err());
        }
    }

    #[test]
    fn unlock_requires_a_single_canonical_holder_etag_and_reason() {
        let id = "ab".repeat(32);
        let mut value = json!({"etag":format!("\"{id}\""),"reason":"x".repeat(512)});
        let valid =
            |value: &Value| serde_json::from_value::<Unlock>(value.clone()).is_ok_and(|request| request.validate(&id).is_ok());
        assert!(valid(&value));
        value["requestId"] = json!(Uuid::new_v4());
        assert!(valid(&value));
        let input: Unlock = serde_json::from_value(value.clone()).expect("valid");
        for bad in [
            String::new(),
            id.to_uppercase(),
            format!("{id}/x"),
            "f".repeat(63),
            "g".repeat(64),
        ] {
            assert!(input.validate(&bad).is_err());
        }
        for (field, bad) in [
            ("reason", json!("  ")),
            ("reason", json!("x\ny")),
            ("reason", json!("事".repeat(171))),
            ("requestId", Value::Null),
            ("requestId", json!(Uuid::nil())),
            ("etag", json!(id)),
            ("etag", Value::Null),
            ("force", json!(true)),
        ] {
            let mut invalid = value.clone();
            invalid[field] = bad;
            assert!(!valid(&invalid));
        }
        assert!(parse_query::<Query>(Some("pageSize=2&pageSize=3")).is_err());
        assert!(parse_query::<Query>(Some("owner=other")).is_err());
        assert!(parse_query::<Query>(Some("filter=%FF")).is_err());
    }

    #[test]
    fn lock_observations_exclude_metadata_and_internal_ownership() {
        for key in [
            ObjectKey::new(".rustfs.sys", "admin-v5/mutation-receipts/user"),
            ObjectKey::new(".minio.sys", "config/iam/user"),
            ObjectKey::new("bucket", ""),
            ObjectKey::new("bucket", ".rustfs-table/warehouses/default/publication.lock"),
            ObjectKey::with_version("bucket", "key", "rustfs:delete-transaction:0:0"),
        ] {
            assert!(!data_object(&key));
        }
    }

    #[tokio::test]
    async fn lock_etag_binds_deployment_topology_process_version_and_guard_replacement() {
        let manager = FastObjectLockManager::new();
        let deployment = Uuid::new_v4();
        let process = Uuid::new_v4();
        let key = ObjectKey::new("bucket", "a?versionId=null");
        let mut first = manager
            .acquire_write_lock(key.clone(), "private-owner")
            .await
            .expect("writer");
        let observe = |site, topology, boot| {
            locks(&manager, site, topology, boot)
                .expect("observation")
                .into_values()
                .next()
                .expect("listed")
        };
        let original = observe(deployment, 1, process);
        assert!(valid_etag(&original.etag));
        assert_eq!(original.target, "bucket/a%3FversionId=null");
        let projection = json!(&original);
        assert_eq!(projection.as_object().expect("object").len(), 4);
        assert!(!projection.to_string().contains("private-owner"));
        assert_eq!(original.etag, observe(deployment, 1, process).etag);
        assert_ne!(original.etag, observe(Uuid::new_v4(), 1, process).etag);
        assert_ne!(original.etag, observe(deployment, 2, process).etag);
        assert_ne!(original.etag, observe(deployment, 1, Uuid::new_v4()).etag);
        assert!(first.release());
        let current = manager.acquire_write_lock(key, "private-owner").await.expect("successor");
        let replacement = observe(deployment, 1, process);
        assert_eq!(original.name, replacement.name);
        assert_ne!(original.generation, replacement.generation);
        assert_ne!(original.etag, replacement.etag);
        assert!(!manager.force_unlock_holder(&original.holder, &original.ids));

        let other = manager
            .acquire_write_lock(ObjectKey::with_version("bucket", "a", "null"), "private-owner")
            .await
            .expect("separate version");
        let internal = manager
            .acquire_write_lock(ObjectKey::new(".rustfs.sys", "config/iam/user"), "internal")
            .await
            .expect("internal");
        let rows = locks(&manager, deployment, 1, process).expect("observations");
        assert_eq!(rows.len(), 2);
        assert!(
            rows.values()
                .any(|row| row.target == "bucket/a?versionId=null" && row.name != original.name)
        );
        assert!(manager.force_unlock_holder(&replacement.holder, &replacement.ids));
        assert!(current.is_released());
        assert!(!other.is_released());
        assert!(!internal.is_released());
        manager.shutdown().await;
    }

    proptest! {
        #[test]
        fn unlock_reason_enforces_utf8_byte_limit_and_control_characters(reason in "(?s).{0,520}") {
            let id = "b".repeat(64);
            let input = Unlock { etag: format!("\"{id}\""), reason, request_id: None };
            let expected = !input.reason.trim().is_empty() && input.reason.len() <= 512 && !input.reason.chars().any(char::is_control);
            prop_assert_eq!(input.validate(&id).is_ok(), expected);
        }
    }
}
