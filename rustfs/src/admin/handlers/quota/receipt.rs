// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Durable admission and acknowledgements for conditional quota writes.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, BucketQuota, BucketQuotaSnapshot, QuotaMetadataReloadStatus, QuotaView,
    authorize_admin_envelope_with_context_and_scope, quota_response,
};
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, caller_digest, write_operation_record};
use crate::admin::handlers::upload_v5::request_id_reused;
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com,
    ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard,
};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) struct Key(String);

impl Key {
    pub(super) fn new(req: &AdminRequest, cluster: Uuid, id: Uuid, update: bool) -> S3Result<Self> {
        if cluster.is_nil() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let caller = faster_hex::hex_string(&caller_digest(req)?);
        let method = if update { "update" } else { "clear" };
        Ok(Self(format!("admin-v5/operations/bucket-quota/{cluster}/{method}/{caller}/{id}.json")))
    }

    pub(super) fn attempt_path(&self) -> String {
        format!("{}:attempt", self.0)
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Saved {
    config: BucketQuota,
    revision: OffsetDateTime,
    used_bytes: Option<u64>,
    reload: QuotaMetadataReloadStatus,
}

impl Saved {
    pub(super) fn new(snapshot: &BucketQuotaSnapshot, reload: QuotaMetadataReloadStatus) -> Self {
        Self {
            config: snapshot.config.clone(),
            revision: snapshot.quota_revision,
            used_bytes: snapshot.used_bytes,
            reload,
        }
    }

    pub(super) async fn respond(&self, req: &AdminRequest, bucket: &str, incarnation: Uuid) -> S3Result<AdminResponse> {
        // The original writer may no longer have permission to read measurements.
        let can_read = authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            QuotaView::Full.actions(bucket),
            AdminResourceScope::bucket(bucket),
        )
        .await
        .is_ok();
        let snapshot = BucketQuotaSnapshot {
            config: self.config.clone(),
            bucket_incarnation: incarnation,
            quota_revision: self.revision,
            used_bytes: self.used_bytes.filter(|_| can_read),
            reserved_bytes: None,
        };
        quota_response(bucket, &snapshot, self.reload)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    binding: [u8; 32],
    marker: Uuid,
    saved: Option<Saved>,
}

pub(super) struct Claim {
    key: Key,
    record: Record,
    revision: Option<String>,
}

impl Claim {
    pub(super) async fn lookup(
        store: &Arc<ECStore>,
        key: Key,
        bucket: &str,
        incarnation: Uuid,
        etag: &str,
        update: Option<(u64, Option<u32>)>,
    ) -> S3Result<Self> {
        let normalized =
            serde_json::to_vec(&(&key.0, bucket, incarnation, etag, update)).map_err(|_| s3_error!(InternalError))?;
        let binding: [u8; 32] = Sha256::digest(normalized).into();
        let mut claim = Self {
            key,
            record: Record {
                version: 1,
                binding,
                marker: Uuid::new_v4(),
                saved: None,
            },
            revision: None,
        };
        claim.load(store).await?;
        Ok(claim)
    }

    async fn load(&mut self, store: &Arc<ECStore>) -> S3Result<()> {
        let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.key.0,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(found) => found,
            Err(StorageError::ConfigNotFound) => return Ok(()),
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        };
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| s3_error!(ServiceUnavailable))?;
        if record.version != 1 || record.marker.is_nil() {
            return Err(s3_error!(ServiceUnavailable));
        }
        if record.binding != self.record.binding {
            return Err(request_id_reused());
        }
        self.revision = Some(
            info.etag
                .filter(|etag| !etag.is_empty())
                .ok_or_else(|| s3_error!(ServiceUnavailable))?,
        );
        self.record = record;
        Ok(())
    }

    pub(super) fn marker(&self) -> Uuid {
        self.record.marker
    }

    pub(super) fn saved(&self) -> Option<&Saved> {
        self.record.saved.as_ref()
    }

    pub(super) fn admitted(&self) -> bool {
        self.revision.is_some()
    }

    pub(super) async fn admit(&mut self, store: &Arc<ECStore>, guard: &WriteCommitGuard) -> S3Result<()> {
        if guard.is_lock_lost() {
            return Err(s3_error!(ServiceUnavailable));
        }
        if self.admitted() {
            return Ok(());
        }
        let preconditions = HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.key.0, &self.record, preconditions)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let marker = self.marker();
        self.load(store).await?;
        if !self.admitted() || self.marker() != marker || self.saved().is_some() {
            return Err(s3_error!(ServiceUnavailable));
        }
        Ok(())
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>, saved: &Saved, guard: &WriteCommitGuard) -> S3Result<()> {
        if guard.is_lock_lost() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let preconditions = HTTPPreconditions {
            if_match: Some(self.revision.ok_or_else(|| s3_error!(ServiceUnavailable))?),
            ..Default::default()
        };
        self.record.saved = Some(saved.clone());
        write_operation_record(store.clone(), &self.key.0, &self.record, preconditions)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))
    }
}
