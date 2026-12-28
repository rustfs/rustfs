// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Explicit, node-local cache invalidation. A retried flush must never evict a
//! later fill, even when the original response was lost at a different node.
mod receipt;
#[cfg(test)]
mod tests;

use crate::admin::auth::AdminResourceScope;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, read_limited_json_body},
    artifact_v5::root_key,
    bucket_settings_v5::present_value,
    cluster_v5,
    inspection_v5::Inspect,
    operation_claims_v5::credential_digest,
    pagination_v5::valid_escapes,
    upload_v5::{request_id, request_id_reused},
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, object_store_from_envelope};
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::utils::owned_json_response;
use crate::app::object_data_cache::ObjectDataCacheAdapter;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use http::{Method, StatusCode};
use matchit::Params;
use percent_encoding::percent_decode_str;
use receipt::{Key, Receipt};
pub(in crate::admin::handlers) use receipt::{get, list_ids, visible};
use rustfs_object_data_cache::ObjectDataCacheInvalidationReason;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub(in crate::admin::handlers) struct FlushObjectDataCacheV5Handler;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    scope: String,
    #[serde(default, deserialize_with = "present_value")]
    node: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
enum Scope {
    All,
    Bucket(String),
    Object(String, String),
}

impl Scope {
    fn parse(raw: &str) -> S3Result<Self> {
        if raw == "ALL" {
            return Ok(Self::All);
        }
        let mut parts = raw.strip_prefix("buckets/").ok_or_else(invalid)?.split('/');
        let bucket = parts.next().ok_or_else(invalid)?;
        check_valid_bucket_name_strict(bucket).map_err(|_| invalid())?;
        let Some(collection) = parts.next() else {
            return Ok(Self::Bucket(bucket.into()));
        };
        let key = parts.next().ok_or_else(invalid)?;
        // Split before decoding. A literal '+' is not a space, and %252F
        // identifies a literal %2F in the cache, not a path separator.
        if collection != "objects"
            || parts.next().is_some()
            || key.is_empty()
            || !valid_escapes(key)
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@%".contains(&b))
        {
            return Err(invalid());
        }
        let object = percent_decode_str(key).decode_utf8().map_err(|_| invalid())?.into_owned();
        let selector = Inspect {
            object,
            version_id: None,
        };
        selector.validate(bucket)?;
        Ok(Self::Object(bucket.into(), selector.object))
    }

    fn resource(&self) -> AdminResourceScope<'_> {
        match self {
            Self::All => AdminResourceScope::bucket(""),
            Self::Bucket(bucket) => AdminResourceScope::bucket(bucket),
            Self::Object(bucket, object) => AdminResourceScope::bucket_object(bucket, object),
        }
    }

    async fn invalidate(&self, cache: &ObjectDataCacheAdapter) {
        let reason = ObjectDataCacheInvalidationReason::Manual;
        match self {
            Self::All => cache.clear(reason).await,
            Self::Bucket(bucket) => cache.invalidate_bucket(bucket, reason).await,
            Self::Object(bucket, object) => cache.invalidate_object(bucket, object, reason).await,
        };
    }
}

struct Flush {
    key: Key,
    scope: Scope,
    node: String,
    digest: [u8; 32],
}

impl Request {
    fn prepare(self, deployment: Uuid, owner: [u8; 32], local: String) -> S3Result<Flush> {
        if self.node.as_ref().is_some_and(|node| node != &local) {
            return Err(invalid());
        }
        let scope = Scope::parse(&self.scope)?;
        let id = request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        // Bind an explicit node. If it was omitted, the first admission owns
        // the selection and all later retries return that node's receipt.
        let digest = Sha256::digest(serde_json::to_vec(&(&self.node, &scope)).map_err(|_| unavailable())?).into();
        Ok(Flush {
            key: Key { deployment, owner, id },
            scope,
            node: local,
            digest,
        })
    }
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>, owner: [u8; 32], scope: &Scope) -> S3Result<Arc<AppContext>> {
    let (app, credential) = cluster_v5::authorize_with_scope(req, AdminAction::ConfigUpdateAdminAction, scope.resource()).await?;
    if credential_digest(&credential) != owner {
        return Err(s3_error!(AccessDenied));
    }
    if store.id.is_nil()
        || !Arc::ptr_eq(&app.object_store(), store)
        || !object_store_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, store))
    {
        return Err(unavailable());
    }
    Ok(app)
}

async fn can_see_entries(req: &AdminRequest, app: &Arc<AppContext>, owner: [u8; 32]) -> bool {
    cluster_v5::authorize_with_credentials(req, AdminAction::ServerInfoAdminAction)
        .await
        .is_ok_and(|(current, credential)| Arc::ptr_eq(&current, app) && credential_digest(&credential) == owner)
}

impl Flush {
    async fn apply(self, req: AdminRequest, store: Arc<ECStore>, lock: WriteCommitGuard) -> S3Result<Value> {
        let app = authorize(&req, &store, self.key.owner, &self.scope).await?;
        if let Some((receipt, _)) = self.key.read(&store).await? {
            receipt.matches(&self)?;
            return receipt.response(&req, &app).await;
        }
        let mut receipt = Receipt::new(&self, root_key(&app)).await?;
        let revision = receipt.save(&store, &lock, None).await?;
        // The cache is process-local and has no transactional write log.
        // Never repeat an admitted invalidation after an ambiguous commit.
        let active = authorize(&req, &store, self.key.owner, &self.scope).await?;
        if !Arc::ptr_eq(&active, &app)
            || !deployment_methods(&req, &store).await.contains(&"FlushObjectDataCache")
            || cluster_v5::local_node_name(&app)? != self.node
            || lock.is_lock_lost()
        {
            return Err(unavailable());
        }
        let cache = app.object_data_cache();
        self.scope.invalidate(&cache).await;
        let entries = if !cache.is_disabled() && can_see_entries(&req, &app, self.key.owner).await {
            Some(cache.stats().entries)
        } else {
            None
        };
        receipt.finish(entries);
        receipt.save(&store, &lock, Some(revision)).await?;
        let active = authorize(&req, &store, self.key.owner, &self.scope).await?;
        receipt.response(&req, &active).await
    }
}

#[async_trait::async_trait]
impl Operation for FlushObjectDataCacheV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        if req.uri().query().is_some() {
            return Err(invalid());
        }
        let (app, credential) = cluster_v5::authenticate(&req).await?;
        let store = app.object_store();
        if !deployment_methods(&req, &store).await.contains(&"FlushObjectDataCache") {
            return Err(unavailable());
        }
        let flush = read_limited_json_body::<Request>(&mut req, 16 * 1024).await?.prepare(
            store.id,
            credential_digest(&credential),
            cluster_v5::local_node_name(&app)?,
        )?;
        authorize(&req, &store, flush.key.owner, &flush.scope).await?;
        let operation = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), flush.key.lock(), move |lock| flush.apply(req, store, lock))
                .await
                .map_err(|_| unavailable())?
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &operation)
    }
}
