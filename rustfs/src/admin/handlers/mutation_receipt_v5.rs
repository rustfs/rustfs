// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Durable request IDs for synchronous bucket mutations. The caller must
//! authorize the requested change before looking up a receipt, and apply
//! current read permissions to any replayed projection.

use super::artifact_v5::root_key;
use super::operation_claims_v5::{TERMINAL_RETENTION, caller_digest, write_bounded_operation_record};
use super::upload_v5::{request_id, request_id_reused};
use crate::admin::operation::AdminRequest;
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_utils::{base64_decode_url_safe_no_pad, base64_encode_url_safe_no_pad};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;
use zeroize::Zeroizing;

// Allow for the response projection, encryption and base64 framing. Keep
// this separate from the much smaller operation-admission limit.
const MAX_BYTES: usize = 8 * 1024 * 1024;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

pub(super) struct Request(Option<Key>);

struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
    binding: [u8; 32],
    fallback: Option<Zeroizing<Vec<u8>>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    binding: [u8; 32],
    attempt: Uuid,
    result: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    awaiting_publication: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    binding: [u8; 32],
    finished: OffsetDateTime,
    value: Value,
}

// Only a completed, durably versioned IAM edit can reach this state. It
// must never be treated as a successful reply by an ordinary receipt reader.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    binding: [u8; 32],
    attempt: Uuid,
    revision: IamCacheRevision,
    value: Value,
}

pub(super) enum IamReplay {
    Complete(Value),
    Awaiting(Permit, IamCacheRevision, Value),
}

/// A pending object claim can only be completed from independent, exact
/// publication evidence. It never grants a second admission to write.
pub(super) enum ObjectReplay {
    Complete(Value),
    Verify(Permit),
}

pub(super) enum Admission {
    Replay(Value),
    Fresh(Permit),
}

pub(super) struct Permit(Option<Box<Pending>>);

struct Pending {
    store: Arc<ECStore>,
    path: String,
    revision: String,
    row: Record,
    key: Zeroizing<Vec<u8>>,
}

impl Request {
    pub(super) fn new(req: &AdminRequest, method: &'static str, raw: Option<&str>, input: &impl Serialize) -> S3Result<Self> {
        Self::for_owner(req, method, raw, input, || caller_digest(req))
    }

    pub(super) fn for_owner(
        req: &AdminRequest,
        method: &'static str,
        raw: Option<&str>,
        input: &impl Serialize,
        owner: impl FnOnce() -> S3Result<[u8; 32]>,
    ) -> S3Result<Self> {
        let Some(id) = request_id(raw)? else { return Ok(Self(None)) };
        let owner = owner()?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let deployment = app.object_store().id;
        let bytes = Zeroizing::new(serde_json::to_vec(&(deployment, owner, id, method, input)).map_err(|_| unavailable())?);
        Ok(Self(Some(Key {
            deployment,
            owner,
            id,
            binding: Sha256::digest(bytes.as_slice()).into(),
            fallback: root_key(&app).map(Zeroizing::new),
        })))
    }

    pub(super) async fn lookup(&self, store: &Arc<ECStore>) -> S3Result<Option<Value>> {
        let Some(key) = &self.0 else { return Ok(None) };
        let path = key.path(store)?;
        let Some((row, _)) = read(store, &path).await? else { return Ok(None) };
        key.replay(row).await.map(Some)
    }

    pub(super) async fn lookup_object(&self, store: &Arc<ECStore>) -> S3Result<Option<ObjectReplay>> {
        let key = self.0.as_ref().ok_or_else(unavailable)?;
        let path = key.path(store)?;
        let Some((row, revision)) = read(store, &path).await? else { return Ok(None) };
        if row.binding != key.binding {
            return Err(request_id_reused());
        }
        if row.result.is_some() || row.awaiting_publication.is_some() {
            return key.replay(row).await.map(|result| Some(ObjectReplay::Complete(result)));
        }
        let pending = Pending {
            store: store.clone(),
            path,
            revision,
            row,
            key: key.encryption_key()?,
        };
        Ok(Some(ObjectReplay::Verify(Permit(Some(Box::new(pending))))))
    }

    pub(super) async fn lookup_iam(&self, store: &Arc<ECStore>) -> S3Result<Option<IamReplay>> {
        let Some(key) = &self.0 else { return Ok(None) };
        let path = key.path(store)?;
        let Some((row, revision)) = read(store, &path).await? else { return Ok(None) };
        if row.binding != key.binding {
            return Err(request_id_reused());
        }
        let Some(sealed) = &row.awaiting_publication else {
            return key.replay(row).await.map(|value| Some(IamReplay::Complete(value)));
        };
        let saved: Publication = open_record(sealed, key.fallback.clone()).await?;
        if saved.binding != key.binding || saved.attempt != row.attempt || !saved.value.is_object() {
            return Err(unavailable());
        }
        let pending = Pending {
            store: store.clone(),
            path,
            revision,
            row,
            key: key.encryption_key()?,
        };
        Ok(Some(IamReplay::Awaiting(Permit(Some(Box::new(pending))), saved.revision, saved.value)))
    }

    /// Call only after preflight. A pending claim is never retried as a
    /// fresh mutation: the response may have been lost after the commit.
    pub(super) async fn begin(self, store: &Arc<ECStore>) -> S3Result<Admission> {
        let Some(key) = self.0 else { return Ok(Admission::Fresh(Permit(None))) };
        let path = key.path(store)?;
        let secret = key.encryption_key()?;
        let row = Record {
            version: 1,
            binding: key.binding,
            attempt: Uuid::new_v4(),
            result: None,
            awaiting_publication: None,
        };
        let options = HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        };
        let created = write_bounded_operation_record(store.clone(), &path, &row, options, MAX_BYTES)
            .await
            .is_ok();
        let (saved, revision) = read(store, &path).await?.ok_or_else(unavailable)?;
        if !created || row.attempt != saved.attempt || saved.result.is_some() || saved.binding != key.binding {
            return key.replay(saved).await.map(Admission::Replay);
        }
        Ok(Admission::Fresh(Permit(Some(Box::new(Pending {
            store: store.clone(),
            path,
            revision,
            row,
            key: secret,
        })))))
    }
}

impl Key {
    fn encryption_key(&self) -> S3Result<Zeroizing<Vec<u8>>> {
        rustfs_iam::keyring::encrypt_key()
            .map(Zeroizing::new)
            .or_else(|| self.fallback.clone())
            .ok_or_else(unavailable)
    }

    fn path(&self, store: &ECStore) -> S3Result<String> {
        if self.deployment.is_nil() || self.deployment != store.id {
            return Err(unavailable());
        }
        Ok(format!(
            "admin-v5/mutation-receipts/{}/{}/{}.json",
            self.deployment,
            faster_hex::hex_string(&self.owner),
            self.id
        ))
    }

    async fn replay(&self, row: Record) -> S3Result<Value> {
        if row.binding != self.binding {
            return Err(request_id_reused());
        }
        let sealed = row.result.ok_or_else(unavailable)?;
        let response: Response = open_record(&sealed, self.fallback.clone()).await?;
        if response.binding != self.binding || !response.value.is_object() {
            return Err(unavailable());
        }
        if OffsetDateTime::now_utc() - response.finished >= TERMINAL_RETENTION {
            return Err(request_id_reused());
        }
        Ok(response.value)
    }
}

async fn read(store: &Arc<ECStore>, path: &str) -> S3Result<Option<(Record, String)>> {
    let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store.clone(),
        path,
        &StorageObjectOptions::default(),
        MAX_BYTES,
    )
    .await
    {
        Ok(record) => record,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let row: Record = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
    if row.version != 1 || row.attempt.is_nil() || (row.result.is_some() && row.awaiting_publication.is_some()) {
        return Err(unavailable());
    }
    let revision = info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?;
    Ok(Some((row, revision)))
}

impl Permit {
    pub(super) fn object_attempt(&self) -> S3Result<Uuid> {
        self.0.as_ref().map(|pending| pending.row.attempt).ok_or_else(unavailable)
    }

    /// Checkpoint the committed generation before asking peers to refresh.
    /// A retry must confirm that exact generation, never execute a second edit.
    pub(super) async fn stage_iam(&mut self, revision: IamCacheRevision, value: &Value) -> S3Result<()> {
        let Some(pending) = &mut self.0 else { return Ok(()) };
        if !value.is_object() || pending.row.result.is_some() || pending.row.awaiting_publication.is_some() {
            return Err(unavailable());
        }
        let publication = Publication {
            binding: pending.row.binding,
            attempt: pending.row.attempt,
            revision,
            value: value.clone(),
        };
        pending.row.awaiting_publication = Some(seal_record(pending.key.clone(), publication).await?);
        let conditions = HTTPPreconditions {
            if_match: Some(pending.revision.clone()),
            ..Default::default()
        };
        write_bounded_operation_record(pending.store.clone(), &pending.path, &pending.row, conditions, MAX_BYTES)
            .await
            .map_err(|_| unavailable())?;
        let (saved, tag) = read(&pending.store, &pending.path).await?.ok_or_else(unavailable)?;
        if saved.attempt != pending.row.attempt
            || saved.binding != pending.row.binding
            || saved.awaiting_publication != pending.row.awaiting_publication
        {
            return Err(unavailable());
        }
        pending.revision = tag;
        Ok(())
    }

    pub(super) async fn finish(self, value: &Value) -> S3Result<()> {
        let Some(pending) = self.0 else { return Ok(()) };
        if !value.is_object() {
            return Err(unavailable());
        }
        let Pending {
            store,
            path,
            revision,
            mut row,
            key,
        } = *pending;
        let response = Response {
            binding: row.binding,
            finished: OffsetDateTime::now_utc(),
            value: value.clone(),
        };
        row.awaiting_publication = None;
        row.result = Some(seal_record(key, response).await?);
        let options = HTTPPreconditions {
            if_match: Some(revision),
            ..Default::default()
        };
        write_bounded_operation_record(store, &path, &row, options, MAX_BYTES)
            .await
            .map_err(|_| unavailable())
    }
}

pub(super) async fn seal_record(key: Zeroizing<Vec<u8>>, record: impl Serialize + Send + 'static) -> S3Result<String> {
    let sealed = tokio::task::spawn_blocking(move || {
        let bytes = Zeroizing::new(serde_json::to_vec(&record).ok()?);
        rustfs_crypto::encrypt_stream_io(&key, &bytes).ok()
    })
    .await
    .map_err(|_| unavailable())?
    .ok_or_else(unavailable)?;
    Ok(base64_encode_url_safe_no_pad(&sealed))
}

pub(super) async fn open_record<T: serde::de::DeserializeOwned + Send + 'static>(
    sealed: &str,
    fallback: Option<Zeroizing<Vec<u8>>>,
) -> S3Result<T> {
    let ciphertext = base64_decode_url_safe_no_pad(sealed.as_bytes()).map_err(|_| unavailable())?;
    let keys: Vec<_> = rustfs_iam::keyring::decrypt_keys()
        .into_iter()
        .map(Zeroizing::new)
        .chain(fallback)
        .collect();
    tokio::task::spawn_blocking(move || {
        let bytes = keys
            .iter()
            .find_map(|key| rustfs_crypto::decrypt_stream_io(key, &ciphertext).ok())?;
        serde_json::from_slice::<T>(&Zeroizing::new(bytes)).ok()
    })
    .await
    .map_err(|_| unavailable())?
    .ok_or_else(unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use serde_json::json;

    fn request(store: &ECStore, owner: u8, id: Uuid, binding: u8) -> Request {
        Request(Some(Key {
            deployment: store.id,
            owner: [owner; 32],
            id,
            binding: [binding; 32],
            fallback: Some(Zeroizing::new(b"local-storage-fixture".to_vec())),
        }))
    }

    #[tokio::test]
    async fn concurrent_admission_is_exclusive_and_replay_never_repeats_an_unknown_effect() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let id = Uuid::new_v4();
        let same = || request(&store, 1, id, 2);
        let path = same().0.unwrap().path(&store).unwrap();
        assert!(same().lookup(&store).await.unwrap().is_none());
        let (a, b) = tokio::join!(same().begin(&store), same().begin(&store));
        let permit = match (a, b) {
            (Ok(Admission::Fresh(p)), Err(_)) | (Err(_), Ok(Admission::Fresh(p))) => p,
            _ => panic!("expected exactly one admitted mutation"),
        };
        assert!(same().lookup(&store).await.is_err());
        assert!(same().begin(&store).await.is_err());
        let changed = request(&store, 1, id, 4);
        assert_eq!(changed.lookup(&store).await.unwrap_err().code().as_str(), "RequestIdReused");
        assert!(request(&store, 3, id, 2).lookup(&store).await.unwrap().is_none());
        let result = json!({"value":"isolated-readback"});
        permit.finish(&result).await.unwrap();
        let (row, _) = read(&store, &path).await.unwrap().unwrap();
        assert!(!serde_json::to_string(&row).unwrap().contains("isolated-readback"));
        assert_eq!(same().lookup(&store).await.unwrap(), Some(result.clone()));
        assert!(matches!(same().begin(&store).await.unwrap(), Admission::Replay(value) if value==result));
        assert_eq!(changed.lookup(&store).await.unwrap_err().code().as_str(), "RequestIdReused");
        let mut rebound = row;
        rebound.binding = [4; 32];
        assert!(changed.0.unwrap().replay(rebound).await.is_err());
    }

    #[tokio::test]
    async fn object_recovery_can_confirm_only_the_original_attempt_and_cannot_reopen_it() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let id = Uuid::new_v4();
        let same = || request(&store, 1, id, 7);
        let Admission::Fresh(owner) = same().begin(&store).await.expect("admit once") else {
            panic!("new claim")
        };
        let Some(ObjectReplay::Verify(pending)) = same().lookup_object(&store).await.expect("pending claim") else {
            panic!("recover existing claim")
        };
        assert_eq!(
            owner.object_attempt().expect("owner attempt"),
            pending.object_attempt().expect("recovery attempt")
        );
        assert!(request(&store, 1, id, 8).lookup_object(&store).await.is_err());
        assert!(same().begin(&store).await.is_err());
        let result = json!({"versionId":"stable"});
        pending.finish(&result).await.expect("confirmed write");
        assert!(owner.finish(&json!({"versionId":"stale"})).await.is_err());
        assert!(matches!(same().lookup_object(&store).await, Ok(Some(ObjectReplay::Complete(value))) if value == result));
    }

    #[tokio::test]
    async fn pending_iam_publication_replays_only_the_confirmed_revision_and_never_reopens_an_edit() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let id = Uuid::new_v4();
        let same = || request(&store, 1, id, 2);
        let path = same().0.unwrap().path(&store).unwrap();
        let revision = IamCacheRevision::UserAccess {
            principal: [4; 16],
            mapping: Some([5; 16]),
        };
        let value = json!({"accessEtag": "confirmed-generation"});
        let Admission::Fresh(mut permit) = same().begin(&store).await.unwrap() else {
            panic!("fresh mutation expected")
        };
        assert!(same().lookup_iam(&store).await.is_err());
        permit.stage_iam(revision, &value).await.unwrap();
        drop(permit);

        let (row, _) = read(&store, &path).await.unwrap().unwrap();
        assert!(row.result.is_none());
        assert!(!serde_json::to_string(&row).unwrap().contains("confirmed-generation"));
        assert!(same().lookup(&store).await.is_err());
        assert!(same().begin(&store).await.is_err());
        assert!(request(&store, 1, id, 9).lookup_iam(&store).await.is_err());
        assert!(request(&store, 2, id, 2).lookup_iam(&store).await.unwrap().is_none());

        let Some(IamReplay::Awaiting(permit, expected, response)) = same().lookup_iam(&store).await.unwrap() else {
            panic!("a peer acknowledgement is still required")
        };
        assert_eq!(expected, revision);
        assert_eq!(response, value);
        let Some(IamReplay::Awaiting(late, ..)) = same().lookup_iam(&store).await.unwrap() else {
            panic!("restarting the reader must not change a pending acknowledgement")
        };
        permit.finish(&response).await.unwrap();
        assert!(late.finish(&json!({"accessEtag":"stale"})).await.is_err());
        assert!(matches!(same().lookup_iam(&store).await.unwrap(), Some(IamReplay::Complete(saved)) if saved == value));
        assert_eq!(same().lookup(&store).await.unwrap(), Some(value));
    }

    #[tokio::test]
    async fn omitted_request_id_never_reads_or_writes_a_receipt() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let ignored = Request(None);
        assert!(ignored.lookup(&store).await.unwrap().is_none());
        let Admission::Fresh(permit) = ignored.begin(&store).await.unwrap() else {
            panic!("unexpected replay");
        };
        assert!(permit.0.is_none());
        permit.finish(&json!({})).await.unwrap();
    }
}
