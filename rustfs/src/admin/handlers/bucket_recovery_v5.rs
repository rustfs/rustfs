// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Explicit orphan recovery. The storage operation checks the exact generation
//! and absence of all physical volumes under the bucket namespace locks.

use super::admin_v5::{deployment_methods, read_json_body};
use super::bucket_settings_v5::present_value;
use super::operation_claims_v5::{MAX_RECORD_BYTES, credential_digest, write_operation_record};
use super::upload_v5::{request_id, request_id_reused};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::utils::owned_json_response;
use crate::site_replication::{site_replication_inactive_on, with_site_replication_bucket_mutation_lock};
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com,
    ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct RecoverOrphanedBucketV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Recovery {
    expected_incarnation_id: Uuid,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

impl Recovery {
    fn id(&self) -> S3Result<Option<Uuid>> {
        if self.expected_incarnation_id.is_nil() {
            return Err(s3_error!(InvalidArgument, "expectedIncarnationId must be non-nil"));
        }
        request_id(self.request_id.as_deref())
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RecoveredBucket {
    bucket: String,
    retired_incarnation_id: Uuid,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

async fn authorize(req: &AdminRequest, bucket: &str) -> S3Result<[u8; 32]> {
    let caller = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::RecoverOrphanedBucketAction)],
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    Ok(credential_digest(&caller))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    target: RecoveredBucket,
    completed: bool,
}

impl Record {
    fn path(deployment: Uuid, caller: &[u8; 32], id: Uuid) -> String {
        format!(
            "admin-v5/operations/recover-orphaned-bucket/{deployment}/{}/{id}.json",
            faster_hex::hex_string(caller)
        )
    }

    fn replay(&self, bytes: &[u8]) -> S3Result<bool> {
        let saved: Self = serde_json::from_slice(bytes).map_err(|_| unavailable())?;
        if saved.version != self.version || saved.target.retired_incarnation_id.is_nil() {
            return Err(unavailable());
        }
        if saved.target != self.target {
            return Err(request_id_reused());
        }
        Ok(saved.completed)
    }

    async fn execute(&self, store: &ECStore) -> S3Result<()> {
        store
            .recover_orphaned_bucket(&self.target.bucket, self.target.retired_incarnation_id)
            .await
            .map_err(|error| S3Error::from(crate::error::ApiError::from(error)))
    }

    async fn commit(mut self, store: &Arc<ECStore>, path: &str, lock: &WriteCommitGuard) -> S3Result<RecoveredBucket> {
        let current = com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await;
        let (bytes, info) = match current {
            Ok(record) => record,
            Err(StorageError::ConfigNotFound) if !lock.is_lock_lost() => {
                let create = HTTPPreconditions {
                    if_none_match: Some("*".into()),
                    ..Default::default()
                };
                write_operation_record(store.clone(), path, &self, create)
                    .await
                    .map_err(|_| unavailable())?;
                com::read_config_limited_preserve_empty_with_metadata_opts(
                    store.clone(),
                    path,
                    &StorageObjectOptions::default(),
                    MAX_RECORD_BYTES,
                )
                .await
                .map_err(|_| unavailable())?
            }
            Err(_) => return Err(unavailable()),
        };
        if self.replay(&bytes)? {
            return Ok(self.target);
        }
        let revision = info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?;
        if lock.is_lock_lost() {
            return Err(unavailable());
        }
        // Resume an interrupted attempt through the original retirement path:
        // a committed retirement can still require idempotent metadata cleanup.
        self.execute(store).await?;
        if lock.is_lock_lost() {
            return Err(unavailable());
        }
        let replace = HTTPPreconditions {
            if_match: Some(revision),
            ..Default::default()
        };
        self.completed = true;
        write_operation_record(store.clone(), path, &self, replace)
            .await
            .map_err(|_| unavailable())?;
        Ok(self.target)
    }
}

#[async_trait::async_trait]
impl Operation for RecoverOrphanedBucketV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidArgument))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidArgument))?;
        let owner = authorize(&req, bucket).await?;
        let input: Recovery = read_json_body(&mut req).await?;
        let id = input.id()?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&"RecoverOrphanedBucket") {
            return Err(unavailable());
        }
        let record = Record {
            version: 1,
            target: RecoveredBucket {
                bucket: bucket.to_owned(),
                retired_incarnation_id: input.expected_incarnation_id,
            },
            completed: false,
        };
        // The site admission lock excludes an overlapping site registration.
        // The per-request lock below additionally excludes reuse across buckets.
        let saved = with_site_replication_bucket_mutation_lock(store.clone(), bucket, move || async move {
            if !site_replication_inactive_on(store.clone()).await? {
                return Err(s3_error!(OperationAborted, "orphaned bucket recovery requires inactive site replication"));
            }
            if let Some(id) = id {
                let path = Record::path(store.id, &owner, id);
                with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |guard| async move {
                    if authorize(&req, &record.target.bucket).await? != owner {
                        return Err(s3_error!(AccessDenied));
                    }
                    record.commit(&store, &path, &guard).await
                })
                .await
                .map_err(|_| unavailable())?
            } else {
                if authorize(&req, &record.target.bucket).await? != owner {
                    return Err(s3_error!(AccessDenied));
                }
                record.execute(&store).await?;
                Ok(record.target)
            }
        })
        .await??;
        owned_json_response(StatusCode::OK, &saved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::{
        contract::bucket::{BucketOperations as _, MakeBucketOptions},
        ecstore_bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks},
    };
    use proptest::prelude::*;
    use serde_json::json;

    #[test]
    fn recovery_requires_a_non_nil_incarnation_and_canonical_request_id() {
        let generation = Uuid::new_v4();
        let id = Uuid::new_v4();
        let input: Recovery =
            serde_json::from_value(json!({"expectedIncarnationId":generation,"requestId":id})).expect("request");
        assert_eq!(input.id().expect("valid request"), Some(id));
        for invalid in [
            json!({}),
            json!({"expectedIncarnationId":Uuid::nil()}),
            json!({"expectedIncarnationId":generation,"requestId":Uuid::nil()}),
            json!({"expectedIncarnationId":generation,"requestId":null}),
            json!({"expectedIncarnationId":generation,"force":true}),
        ] {
            assert!(
                serde_json::from_value::<Recovery>(invalid)
                    .ok()
                    .and_then(|input| input.id().ok())
                    .is_none()
            );
        }
        let result = RecoveredBucket {
            bucket: "demo".into(),
            retired_incarnation_id: generation,
        };
        assert_eq!(
            serde_json::to_value(result).expect("response"),
            json!({"bucket":"demo","retiredIncarnationId":generation})
        );
    }

    proptest! {
        #[test]
        fn arbitrary_recovery_generations_and_receipt_bytes_fail_closed(raw in ".{0,65}", data in prop::collection::vec(any::<u8>(),0..160)) {
            let decoded = serde_json::from_value::<Recovery>(json!({"expectedIncarnationId": raw}));
            if let Ok(request) = decoded && request.id().is_ok() {
                prop_assert_eq!(Uuid::parse_str(&raw).ok(), Some(request.expected_incarnation_id));
                prop_assert!(!request.expected_incarnation_id.is_nil());
            }
            let record = Record {version:1,target:RecoveredBucket {bucket:"orphan".into(),retired_incarnation_id:Uuid::new_v4()},completed:false};
            prop_assert!(record.replay(&data).is_err());
        }
    }

    #[tokio::test]
    async fn only_an_exact_orphan_can_be_retired_and_a_receipt_never_retires_its_replacement() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "metadata-orphan";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create");
        let generation = store.bucket_incarnation_id_from_disk(bucket).await.expect("incarnation");
        let id = Uuid::new_v4();
        let path = Record::path(store.id, &[1; 32], id);
        assert_ne!(path, Record::path(store.id, &[2; 32], id));
        let submit = |expected| {
            let path = path.clone();
            let store = store.clone();
            let record = Record {
                version: 1,
                target: RecoveredBucket {
                    bucket: bucket.to_owned(),
                    retired_incarnation_id: expected,
                },
                completed: false,
            };
            with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |guard| async move {
                record.commit(&store, &path, &guard).await
            })
        };
        assert!(submit(generation).await.expect("attempt").is_err());
        for dir in &dirs {
            std::fs::remove_dir(dir.path().join(bucket)).expect("remove only the empty test volume");
        }
        assert!(matches!(submit(Uuid::new_v4()).await.expect("rebind"), Err(error) if error.code().as_str()=="RequestIdReused"));
        let retired = submit(generation).await.expect("attempt").expect("recover");
        assert_eq!(retired.retired_incarnation_id, generation);
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("replace");
        let replacement = store.bucket_incarnation_id_from_disk(bucket).await.expect("replacement");
        assert_ne!(replacement, generation);
        assert!(
            submit(generation)
                .await
                .expect("attempt")
                .is_ok_and(|replay| replay == retired)
        );
        assert_eq!(store.bucket_incarnation_id_from_disk(bucket).await.expect("intact"), replacement);
    }
}
