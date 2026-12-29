// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    MAX_RECORD_BYTES, TERMINAL_RETENTION, list_operation_ids, write_operation_record,
};
use crate::storage::storage_api::{contract::object::HTTPPreconditions, ecstore_config::com};
use base64_simd::URL_SAFE_NO_PAD;
use time::format_description::well_known::Rfc3339;

#[derive(Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    pub(super) deployment: Uuid,
    #[serde(with = "digest")]
    pub(super) owner: [u8; 32],
    pub(super) id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/{METHOD}/{deployment}/{}/", faster_hex::hex_string(owner))
}

impl Key {
    pub(super) fn new(req: &AdminRequest, store: &ECStore, id: Uuid) -> S3Result<Self> {
        if store.id.is_nil() {
            return Err(unavailable());
        }
        Ok(Self {
            deployment: store.id,
            owner: caller_digest(req)?,
            id,
        })
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(values) => values,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let row: Receipt = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        row.validate(self)?;
        Ok(Some((row, info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum State {
    Pending,
    Publishing,
    Aborting,
    Copied,
    Deleting,
    Complete,
    Retained,
    Conflict,
    Failed,
    Unconfirmed,
    DeleteUnconfirmed,
}

impl State {
    fn terminal(self) -> bool {
        !matches!(self, Self::Pending | Self::Publishing | Self::Aborting | Self::Copied | Self::Deleting)
    }
}

// Bound JSON expansion for two 1 KiB keys containing quotes or control bytes.
// This serialization is only used in the internal 4 KiB operation record.
mod digest {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(digest: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode_to_string(digest))
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<[u8; 32], D::Error> {
        URL_SAFE_NO_PAD
            .decode_to_vec(String::deserialize(decoder)?.as_bytes())
            .map_err(serde::de::Error::custom)?
            .try_into()
            .map_err(|_| serde::de::Error::custom("incorrect digest length"))
    }
}

mod stored_plan {
    use super::*;

    // Preserve legacy records byte-for-byte. Only the new bound form needs
    // compact fields to keep two maximal keys and all conditions below 4 KiB.
    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    enum Stored {
        Bound(
            (String, String, Option<String>),
            (String, String),
            Mode,
            Option<String>,
            Option<String>,
            Option<String>,
        ),
        Legacy(Plan),
    }

    pub(super) fn serialize<S: serde::Serializer>(plan: &Plan, serializer: S) -> Result<S::Ok, S::Error> {
        let mut encoded = plan.clone();
        encoded.source.object = URL_SAFE_NO_PAD.encode_to_string(&plan.source.object);
        encoded.destination.object = URL_SAFE_NO_PAD.encode_to_string(&plan.destination.object);
        if encoded.source_revision.is_none() && encoded.destination_bucket_etag.is_none() {
            return encoded.serialize(serializer);
        }
        Stored::Bound(
            (encoded.source.bucket, encoded.source.object, encoded.source.version_id),
            (encoded.destination.bucket, encoded.destination.object),
            encoded.mode,
            encoded
                .expected_source_content_etag
                .map(|tag| URL_SAFE_NO_PAD.encode_to_string(tag)),
            encoded.source_revision,
            encoded.destination_bucket_etag,
        )
        .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Plan, D::Error> {
        let mut plan = match Stored::deserialize(decoder)? {
            Stored::Legacy(plan) => plan,
            Stored::Bound(
                (bucket, object, version_id),
                (target_bucket, target),
                mode,
                etag,
                source_revision,
                destination_bucket_etag,
            ) => Plan {
                source: ObjectRef {
                    bucket,
                    object,
                    version_id,
                },
                destination: ObjectRef {
                    bucket: target_bucket,
                    object: target,
                    version_id: None,
                },
                mode,
                expected_source_content_etag: etag
                    .map(|value| -> Result<String, D::Error> {
                        let bytes = URL_SAFE_NO_PAD
                            .decode_to_vec(value.as_bytes())
                            .map_err(serde::de::Error::custom)?;
                        String::from_utf8(bytes).map_err(serde::de::Error::custom)
                    })
                    .transpose()?,
                source_revision,
                destination_bucket_etag,
            },
        };
        for item in [&mut plan.source, &mut plan.destination] {
            let bytes = URL_SAFE_NO_PAD
                .decode_to_vec(item.object.as_bytes())
                .map_err(serde::de::Error::custom)?;
            item.object = String::from_utf8(bytes).map_err(serde::de::Error::custom)?;
        }
        Ok(plan)
    }
}

#[derive(Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    pub(super) version: u8,
    pub(super) key: Key,
    #[serde(with = "stored_plan")]
    pub(super) plan: Plan,
    pub(super) size: u64,
    pub(super) source_bucket: Uuid,
    pub(super) destination_bucket: Uuid,
    #[serde(with = "digest")]
    pub(super) source_revision: [u8; 32],
    pub(super) destination_version: Option<String>,
    pub(super) destination_body: Option<Uuid>,
    pub(super) upload_id: Option<String>,
    pub(super) state: State,
    pub(super) created: OffsetDateTime,
    pub(super) finished: Option<OffsetDateTime>,
}

impl Receipt {
    pub(super) fn validate(&self, key: Key) -> S3Result<()> {
        if self.key != key
            || self.version != 1
            || self.source_bucket.is_nil()
            || self.destination_bucket.is_nil()
            || self.state.terminal() != self.finished.is_some()
            || self.plan.validate().is_err()
            || self
                .upload_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || self.size <= SINGLE_COPY_LIMIT)
            || (self.plan.mode != Mode::Move
                && matches!(self.state, State::Copied | State::Deleting | State::Retained | State::DeleteUnconfirmed))
            || self.destination_body.is_some_and(|id| id.is_nil())
            || self.destination_version.as_ref().is_some_and(|id| {
                id != "null" && !Uuid::parse_str(id).is_ok_and(|parsed| !parsed.is_nil() && parsed.to_string() == *id)
            })
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn save(
        &self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: Option<String>,
    ) -> S3Result<String> {
        self.validate(self.key)?;
        if guard.is_lock_lost() || store.id != self.key.deployment {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.key.path(), self, conditions)
            .await
            .map_err(|_| unavailable())?;
        let (written, etag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if written != *self || guard.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(etag)
    }

    pub(super) async fn mark_publishing(
        &mut self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: &mut String,
    ) -> S3Result<()> {
        self.state = State::Publishing;
        *revision = self.save(store, guard, Some(revision.clone())).await?;
        Ok(())
    }

    pub(super) async fn finish(
        &mut self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: String,
        state: State,
    ) -> S3Result<()> {
        self.state = state;
        self.finished = Some(OffsetDateTime::now_utc());
        self.save(store, guard, Some(revision)).await?;
        Ok(())
    }

    pub(super) fn render(&self) -> S3Result<Value> {
        let status = match self.state {
            State::Pending => "PENDING",
            State::Publishing | State::Aborting | State::Copied | State::Deleting => "RUNNING",
            State::Complete => "SUCCEEDED",
            State::Retained | State::DeleteUnconfirmed => "PARTIAL",
            State::Failed | State::Conflict | State::Unconfirmed => "FAILED",
        };
        let mut op = json!({
            "name":format!("operations/{METHOD}-{}", self.key.id), "done":self.state.terminal(),
            "metadata":{
                "target":format!("buckets/{}", self.plan.destination.bucket),
                "state":status, "resultsAvailable":false, "cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_| unavailable())?,
                "updateTime":self.finished.unwrap_or(self.created).format(&Rfc3339).map_err(|_| unavailable())?,
            }
        });
        if !self.state.terminal() {
            return Ok(op);
        }
        if matches!(self.state, State::Failed | State::Conflict | State::Unconfirmed) {
            let (code, message) = match self.state {
                State::Conflict => (9, "The source or destination condition changed."),
                State::Unconfirmed => (2, "Could not confirm copy publication. The source was not deleted."),
                _ => (13, "The object could not be copied."),
            };
            op["error"] = json!({"code":code, "message":message, "details":[]});
            return Ok(op);
        }
        let mut destination = self.plan.destination.clone();
        destination.version_id.clone_from(&self.destination_version);
        let mut steps = vec![json!({"step":"COPY", "state":"SUCCEEDED"})];
        let state = match (self.plan.mode, self.state) {
            (Mode::Copy, _) => "COPIED",
            (Mode::Move, State::Complete) => {
                steps.push(json!({"step":"DELETE_SOURCE","state":"SUCCEEDED"}));
                "MOVED"
            }
            _ => {
                let reason = if self.state == State::DeleteUnconfirmed {
                    "DELETE_UNCONFIRMED"
                } else {
                    "SOURCE_RETAINED"
                };
                steps.push(json!({"step":"DELETE_SOURCE","state":"FAILED","reason":reason,"retryable":false}));
                if self.state == State::DeleteUnconfirmed {
                    "COPIED_DELETE_UNCONFIRMED"
                } else {
                    "COPIED_SOURCE_RETAINED"
                }
            }
        };
        op["response"] = json!({
            "@type":"type.googleapis.com/rustfs.admin.v5.TransferResult",
            "state":state, "source":self.plan.source, "destination":destination, "steps":steps
        });
        Ok(op)
    }
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key::new(req, store, id)?;
    let Some((row, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|time| row.created > time)
        || row
            .finished
            .is_some_and(|time| OffsetDateTime::now_utc() - time >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    let copy = row.plan.authorize(req).await?;
    if row.check_generation(&copy).is_err() {
        return Ok(None);
    }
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
