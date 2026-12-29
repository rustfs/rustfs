// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read replication diagnostics under the original IAM actions. Resource names
//! and continuations must not survive a bucket replacement or target rebind.

use super::{
    ARN, AdminAction, AdminRequest, AdminResourceScope, AdminResponse, BucketMetadata, BucketTargetType, Operation, Params,
    S3Error, S3ErrorCode, S3Result, StatusCode,
};
use crate::admin::auth::authorize_authenticated_admin_envelope_with_context_and_scope;
use crate::admin::handlers::bucket_settings_v5::authenticate_settings_request;
use crate::admin::handlers::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query, valid_id};
use crate::admin::storage_api::bucket::{metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

mod diff;
mod failures;
mod legacy;
mod metrics;
#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) use diff::CreateReplicationDiffV5Handler;
pub(in crate::admin::handlers) use legacy::repair as legacy_repair;

pub(crate) struct GetReplicationMetricsV5Handler;
pub(crate) struct ListReplicationFailuresV5Handler;
pub(crate) struct GetLegacyReplicaMetadataV5Handler;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn bucket_id(raw: &str) -> S3Result<&str> {
    let id = raw.strip_prefix("buckets/").unwrap_or(raw);
    check_valid_bucket_name_strict(id).map_err(|_| invalid())?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(id) {
        return Err(s3_error!(NoSuchBucket));
    }
    Ok(id)
}

fn valid_target(raw: &str) -> bool {
    valid_id(raw)
        && raw
            .parse::<ARN>()
            .is_ok_and(|arn| arn.arn_type == BucketTargetType::ReplicationService && !arn.id.is_empty() && !arn.bucket.is_empty())
}

#[derive(Serialize, Debug, PartialEq, Eq)]
struct Selection {
    bucket: Option<String>,
    target: Option<String>,
}

impl Selection {
    fn parse(bucket: Option<&str>, target: Option<&str>) -> S3Result<Self> {
        let mut bucket = bucket.map(bucket_id).transpose()?.map(str::to_owned);
        let target = if let Some(value) = target {
            let arn = if let Some(name) = value.strip_prefix("buckets/") {
                let (id, arn) = name.split_once("/replicationTargets/").ok_or_else(invalid)?;
                if id.contains('/') || bucket_id(id)? != id || bucket.as_deref().is_some_and(|bucket| bucket != id) {
                    return Err(invalid());
                }
                bucket = Some(id.to_owned());
                arn
            } else {
                value
            };
            if !valid_target(arn) {
                return Err(invalid());
            }
            Some(arn.to_owned())
        } else {
            None
        };
        Ok(Self { bucket, target })
    }
}

struct Reader<'a> {
    req: &'a AdminRequest,
    store: Arc<ECStore>,
    action: AdminAction,
}

impl<'a> Reader<'a> {
    async fn new(req: &'a mut AdminRequest, action: AdminAction, bucket: Option<&str>, prefix: &str) -> S3Result<Self> {
        if !req.body_is_known_empty() {
            return Err(invalid());
        }
        let store = authenticate_settings_request(req).await?;
        let reader = Self { req, store, action };
        reader.authorize(bucket.unwrap_or_default(), prefix).await?;
        if reader.store.id.is_nil() {
            return Err(unavailable());
        }
        Ok(reader)
    }
    async fn authorize(&self, bucket: &str, key: &str) -> S3Result<()> {
        let info = self.req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            self.req.envelope(),
            cred,
            info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
            vec![Action::AdminAction(self.action)],
            AdminResourceScope::bucket_object(bucket, key),
        )
        .await
    }
    async fn visible(&self, bucket: &str, key: &str) -> S3Result<bool> {
        match self.authorize(bucket, key).await {
            Ok(()) => Ok(true),
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => Ok(false),
            Err(error) => Err(error),
        }
    }
    async fn snapshot(&self, bucket: &str) -> S3Result<BucketSettingsSnapshot> {
        BucketSettingsSnapshot::read(self.store.clone(), bucket)
            .await
            .map_err(|_| unavailable())
            .map(BucketSettingsSnapshot::with_replication_configs)
    }
    async fn recheck(&self, bucket: &str, expected: &Stamp) -> S3Result<()> {
        let snapshot = self.snapshot(bucket).await?;
        if snapshot.metadata().map(Stamp::new).as_ref() != Some(expected) {
            return Err(s3_error!(PreconditionFailed, "Replication configuration changed during the read"));
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct Stamp {
    incarnation: Uuid,
    configuration: [u8; 32],
}

impl Stamp {
    fn new(row: &BucketMetadata) -> Self {
        let mut hash = Sha256::new();
        hash.update(row.replication_config_updated_at.unix_timestamp_nanos().to_be_bytes());
        hash.update(Sha256::digest(&row.replication_config_xml));
        hash.update(row.bucket_targets_config_updated_at.unix_timestamp_nanos().to_be_bytes());
        hash.update(Sha256::digest(&row.bucket_targets_config_json));
        Self {
            incarnation: row.bucket_incarnation_id,
            configuration: hash.finalize().into(),
        }
    }
}

fn configured(snapshot: &BucketSettingsSnapshot, required: bool) -> S3Result<Option<&BucketMetadata>> {
    let Some(row) = snapshot.metadata() else {
        return if required { Err(s3_error!(NoSuchBucket)) } else { Ok(None) };
    };
    if row.replication_config_xml.is_empty() {
        return if required { Err(s3_error!(NoSuchResource)) } else { Ok(None) };
    }
    if row.replication_config.as_ref().is_none_or(|config| config.rules.is_empty())
        || (!row.bucket_targets_config_json.is_empty() && row.bucket_target_config.is_none())
    {
        return Err(unavailable());
    }
    Ok(Some(row))
}
