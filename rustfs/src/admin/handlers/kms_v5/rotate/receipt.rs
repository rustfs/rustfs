// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use rustfs_s3_types::s3_error;

// The raw key ID can occupy 2048 bytes before JSON escaping. Never persist
// provider credentials, key material, tags, descriptions or error details.
const MAX_BYTES: usize = 8192;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Attempt {
    pub(super) deployment: Uuid,
    pub(super) owner: [u8; 32],
    pub(super) id: Uuid,
}

impl Attempt {
    fn path(self) -> String {
        format!(
            "admin-v5/operations/rotate-kms-key/{}/{}/{}.json",
            self.deployment,
            faster_hex::hex_string(&self.owner),
            self.id
        )
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Record, String)>> {
        if self.deployment.is_nil() || store.id != self.deployment {
            return Err(unavailable());
        }
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_BYTES,
        )
        .await
        {
            Ok(response) => response,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let row: Record = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        row.validate(self)?;
        let etag = info.etag.filter(|v| !v.is_empty()).ok_or_else(unavailable)?;
        Ok(Some((row, etag)))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Outcome {
    Committed([u8; 32]),
    Conflict,
    Missing,
    Denied,
    Rejected,
    Invalid,
    Unknown,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    pub(super) attempt: Attempt,
    pub(super) key_id: String,
    pub(super) expected: [u8; 32],
    created: OffsetDateTime,
    result: Option<(OffsetDateTime, Outcome)>,
}

impl Record {
    pub(super) fn new(attempt: Attempt, key_id: String, expected: [u8; 32]) -> Self {
        Self {
            version: 1,
            attempt,
            key_id,
            expected,
            created: OffsetDateTime::now_utc(),
            result: None,
        }
    }

    pub(super) fn validate(&self, attempt: Attempt) -> S3Result<()> {
        if self.version != 1
            || self.attempt != attempt
            || !valid_id(&self.key_id)
            || matches!(self.result,Some((_,Outcome::Committed(next))) if next==self.expected)
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) fn matches(&self, other: &Self) -> S3Result<()> {
        self.validate(other.attempt)?;
        if self.key_id != other.key_id || self.expected != other.expected {
            return Err(request_id_reused());
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, outcome: Outcome) {
        self.result = Some((OffsetDateTime::now_utc(), outcome));
    }

    pub(super) fn expired(&self) -> bool {
        self.result
            .is_some_and(|(time, result)| result != Outcome::Unknown && OffsetDateTime::now_utc() - time >= TERMINAL_RETENTION)
    }

    pub(super) async fn persist(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard, etag: Option<String>) -> S3Result<String> {
        self.validate(self.attempt)?;
        if self.attempt.deployment.is_nil()
            || self.attempt.deployment != store.id
            || lock.is_lock_lost()
            || etag.is_some() != self.result.is_some()
        {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: etag.is_none().then(|| "*".to_owned()),
            if_match: etag,
            ..Default::default()
        };
        write_bounded_operation_record(store.clone(), &self.attempt.path(), self, conditions, MAX_BYTES)
            .await
            .map_err(|_| unavailable())?;
        let (saved, version) = self.attempt.read(store).await?.ok_or_else(unavailable)?;
        if saved != *self || lock.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(version)
    }

    pub(super) fn reply(&self) -> S3Result<Value> {
        match self.result.map(|(_, outcome)| outcome) {
            Some(Outcome::Conflict) => Err(etag_mismatch()),
            Some(Outcome::Missing) => Err(s3_error!(NoSuchKey)),
            Some(Outcome::Denied) => Err(s3_error!(AccessDenied)),
            Some(Outcome::Rejected) => Err(s3_error!(PreconditionFailed)),
            Some(Outcome::Invalid) => Err(s3_error!(InvalidArgument)),
            _ => self.operation(),
        }
    }

    pub(super) fn operation(&self) -> S3Result<Value> {
        let target = format!("kmsKeys/{}", encode_id(&self.key_id));
        let mut operation = json!({
            "name":format!("operations/rotate-kms-key-{}",self.attempt.id),
            "done":false,
            "metadata":{"target":target,"state":"UNKNOWN","resultsAvailable":false,"cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?}
        });
        let Some((updated, outcome)) = self.result else {
            if OffsetDateTime::now_utc() - self.created < Duration::minutes(15) {
                operation["metadata"]["state"] = json!("RUNNING");
            }
            return Ok(operation);
        };
        operation["metadata"]["updateTime"] = json!(updated.format(&Rfc3339).map_err(|_| unavailable())?);
        let code = match outcome {
            Outcome::Unknown => return Ok(operation),
            Outcome::Committed(revision) => {
                operation["done"] = json!(true);
                operation["metadata"]["state"] = json!("SUCCEEDED");
                operation["response"] = json!({"name":target,"state":"ENABLED","etag":revision_etag(&revision)});
                return Ok(operation);
            }
            Outcome::Conflict => 10,
            Outcome::Missing => 5,
            Outcome::Denied => 7,
            Outcome::Rejected => 9,
            Outcome::Invalid => 3,
        };
        operation["done"] = json!(true);
        operation["metadata"]["state"] = json!("FAILED");
        operation["error"] = json!({"code":code,"message":"Key rotation was rejected","details":[]});
        Ok(operation)
    }
}
