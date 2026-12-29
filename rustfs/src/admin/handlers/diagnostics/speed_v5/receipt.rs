// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::{
    operation_claims_v5::{MAX_RECORD_BYTES, TERMINAL_RETENTION, caller_digest, list_operation_ids, write_operation_record},
    upload_v5::canonical_id,
};
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use rustfs_s3_types::s3_error;
use serde_json::json;
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

const PREFIX: &str = "speed-test-";

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/speed-test/{deployment}/{}/", faster_hex::hex_string(owner))
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
}

impl Key {
    pub(super) fn derive(deployment: Uuid, owner: [u8; 32], request: Uuid) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.speed-test.v1\0");
        hash.update(deployment.as_bytes());
        hash.update(owner);
        hash.update(request.as_bytes());
        let mut seed = [0; 16];
        seed.copy_from_slice(&hash.finalize()[..16]);
        Self {
            deployment,
            owner,
            id: uuid::Builder::from_random_bytes(seed).into_uuid(),
        }
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) async fn authorize(self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        let (app, credential) = cluster_v5::authorize_with_credentials(req, AdminAction::HealthInfoAdminAction).await?;
        if self.owner != credential_digest(&credential) {
            return Err(s3_error!(AccessDenied));
        }
        if self.deployment.is_nil()
            || store.id != self.deployment
            || !Arc::ptr_eq(store, &app.object_store())
            || !object_store_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(store, &live))
        {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        if self.deployment.is_nil() || self.deployment != store.id {
            return Err(unavailable());
        }
        let (raw, metadata) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(record) => record,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let row: Receipt = serde_json::from_slice(&raw).map_err(|_| unavailable())?;
        row.validate(self)?;
        let etag = metadata.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?;
        Ok(Some((row, etag)))
    }

    pub(super) async fn existing(self, store: &Arc<ECStore>, plan: &Plan) -> S3Result<Option<Value>> {
        self.read(store).await?.map(|(row, _)| row.replay(plan)).transpose()
    }
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    version: u8,
    key: Key,
    plan: Plan,
    created: OffsetDateTime,
    finished: Option<OffsetDateTime>,
    sample: Option<Sample>,
}

impl Receipt {
    pub(super) fn new(key: Key, plan: Plan) -> Self {
        Self {
            version: 1,
            key,
            plan,
            created: OffsetDateTime::now_utc(),
            finished: None,
            sample: None,
        }
    }

    fn validate(&self, expected: Key) -> S3Result<()> {
        if self.version != 1
            || self.key != expected
            || !self.plan.valid()
            || self.sample.as_ref().is_some_and(|s| {
                self.finished.is_none()
                    || s.nanos == 0
                    || s.nanos > self.plan.nanos
                    || (self.plan.kind == Kind::Net && s.bytes_per_second.is_none())
            })
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, sample: Option<Sample>) {
        self.finished = Some(OffsetDateTime::now_utc());
        self.sample = sample;
    }

    pub(super) async fn save(
        &self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: Option<String>,
    ) -> S3Result<String> {
        self.validate(self.key)?;
        if guard.is_lock_lost()
            || self.finished.is_some() != revision.is_some()
            || store.id != self.key.deployment
            || store.id.is_nil()
        {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".into()),
            if_match: revision,
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.key.path(), self, conditions)
            .await
            .map_err(|_| unavailable())?;
        let (stored, etag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if stored != *self || guard.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(etag)
    }

    fn replay(&self, plan: &Plan) -> S3Result<Value> {
        if self.plan != *plan {
            return Err(request_id_reused());
        }
        self.render()
    }

    pub(super) fn render(&self) -> S3Result<Value> {
        self.render_at(OffsetDateTime::now_utc())
    }

    fn render_at(&self, now: OffsetDateTime) -> S3Result<Value> {
        let state = match self.finished {
            Some(_) if self.sample.is_some() => "SUCCEEDED",
            Some(_) => "FAILED",
            // In-flight probe bytes cannot be inferred after a crash. Never
            // rerun an admitted probe to fill in a missing outcome.
            None if now - self.created > time::Duration::minutes(1) => "UNKNOWN",
            None => "RUNNING",
        };
        let id = self.key.id;
        let mut result = json!({
            "name":format!("operations/{PREFIX}{id}"),"done":self.finished.is_some(),
            "metadata":{"state":state,"target":"speedTests","cancelable":false,"resultsAvailable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?}
        });
        if let Some(finished) = self.finished {
            result["metadata"]["updateTime"] = json!(finished.format(&Rfc3339).map_err(|_| unavailable())?);
            if let Some(sample) = &self.sample {
                result["response"] = json!({
                    "name":format!("speedTests/{id}"), "kind":self.plan.kind,
                    "duration":format!("{}.{:09}s",sample.nanos / 1_000_000_000,sample.nanos % 1_000_000_000)
                });
                if let Some(rate) = sample.bytes_per_second {
                    result["response"]["bytesPerSecond"] = json!(rate.to_string());
                }
            } else {
                result["error"] = json!({"code":14,"message":"Speed measurement unavailable.","details":[]});
            }
        }
        Ok(result)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix(PREFIX).and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key {
        deployment: store.id,
        owner: caller_digest(req)?,
        id,
    };
    let Some((row, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|cutoff| row.created > cutoff)
        || row
            .finished
            .is_some_and(|finished| OffsetDateTime::now_utc() - finished >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    key.authorize(req, store).await?;
    row.render().map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let path = prefix(store.id, owner);
    list_operation_ids(store, path, after, continuation).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
        init_bucket_metadata_sys,
        test_support::{isolated_store_over_temp_disks, open_store_over_temp_disks},
    };

    fn plan() -> Plan {
        Plan {
            kind: Kind::Net,
            nanos: 2_000_000_000,
            target: Some("peer-2".into()),
        }
    }

    #[test]
    fn speed_test_pending_and_failed_receipts_never_report_success() {
        let key = Key::derive(Uuid::new_v4(), [1; 32], Uuid::new_v4());
        let mut row = Receipt::new(key, plan());
        let expired = row.render_at(row.created + time::Duration::minutes(2)).unwrap();
        assert_eq!(expired["metadata"]["state"], "UNKNOWN");
        assert_eq!(expired["done"], false);
        assert!(expired.get("response").is_none());
        assert!(expired.get("error").is_none());
        row.finish(None);
        let failed = row.render().unwrap();
        assert_eq!(failed["metadata"]["state"], "FAILED");
        assert_eq!(failed["error"]["code"], 14);
        assert_eq!(failed["done"], true);
        assert!(failed.get("response").is_none());
        row.finish(Some(Sample {
            nanos: 1,
            bytes_per_second: None,
        }));
        assert!(row.validate(key).is_err());
        row.plan = Plan {
            kind: Kind::Drive,
            target: None,
            ..plan()
        };
        row.validate(key).unwrap();
        assert!(row.render().unwrap()["response"].get("bytesPerSecond").is_none());
        row.finish(Some(Sample {
            nanos: row.plan.nanos + 1,
            bytes_per_second: None,
        }));
        assert!(row.validate(key).is_err());
    }

    #[tokio::test]
    async fn speed_test_preserves_admission_on_disk_and_replays_original_measurement_after_reopen() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let request = Uuid::new_v4();
        let key = Key::derive(store.id, [2; 32], request);
        assert_ne!(key.id, Key::derive(store.id, [3; 32], request).id);
        assert_ne!(key.id, Key::derive(Uuid::new_v4(), key.owner, request).id);
        let original = store.clone();
        let operation = with_config_object_write_lock(store, format!("{}:test", key.path()), move |lock| async move {
            let mut row = Receipt::new(key, plan());
            let revision = row.save(&original, &lock, None).await.unwrap();
            assert!(row.save(&original, &lock, None).await.is_err());
            let pending = key.existing(&original, &plan()).await.unwrap().unwrap();
            assert_eq!(pending["metadata"]["state"], "RUNNING");
            assert_eq!(pending["done"], false);
            row.finish(Sample::network(512, Duration::from_millis(500)));
            row.save(&original, &lock, Some(revision.clone())).await.unwrap();
            let result = row.render().unwrap();
            row.finish(None);
            assert!(row.save(&original, &lock, Some(revision)).await.is_err());
            result
        })
        .await
        .unwrap();
        assert_eq!(
            operation["response"],
            json!({
                "name":format!("speedTests/{}",key.id),"kind":"NET","duration":"0.500000000s","bytesPerSecond":"1024"
            })
        );
        assert!(!operation.to_string().contains("peer-2"));
        let reopened = open_store_over_temp_disks(&dirs).await;
        init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
        assert_eq!(key.existing(&reopened, &plan()).await.unwrap().unwrap(), operation);
        assert!(key.existing(&reopened, &Plan { target: None, ..plan() }).await.is_err());
        assert!(key.existing(&reopened, &Plan { nanos: 1, ..plan() }).await.is_err());
        assert!(Key { owner: [3; 32], ..key }.read(&reopened).await.unwrap().is_none());
        assert_eq!(list_ids(reopened, &key.owner, None, None).await.unwrap().0, vec![key.id]);
    }
}
