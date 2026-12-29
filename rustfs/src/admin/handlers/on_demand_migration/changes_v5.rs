// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Migration edits and backfill admission share the legacy checkpoint lease.
//! Remote validation runs before acquiring that lease. A bucket metadata
//! transaction then rechecks the configuration and replication inputs.

use super::*;
use crate::admin::handlers::admin_v5::{etag_mismatch, read_json_body, read_json_body_with_validated_query, valid_etag};
use crate::admin::handlers::operation_claims_v5::{caller_digest, credential_digest};
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::handlers::upload_v5::{canonical_id, request_id_reused};
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use crate::admin::utils::owned_json_response;
use crate::on_demand_migration::host::OdmStorageError;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use input::{Query, Reset, Start, Update};
use receipt::{Key, Method as Mutation, Outcome, Record};
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

mod input;
mod receipt;
#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) use receipt::{get, list_ids, visible};

pub(in crate::admin::handlers) struct UpdateBucketMigrationV5Handler;
pub(in crate::admin::handlers) struct ResetBucketMigrationV5Handler;
pub(in crate::admin::handlers) struct StartBucketBackfillV5Handler;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn not_ready() -> S3Error {
    custom_error("OnDemandMigrationNotReady", StatusCode::CONFLICT, "Migration is not enabled".to_owned())
}

fn job_error(error: BackfillError) -> S3Error {
    match error {
        BackfillError::Conflict(_) | BackfillError::AlreadyRunning { .. } | BackfillError::LeaseBusy(_) => {
            custom_error(ERR_CODE_BACKFILL_RUNNING, StatusCode::CONFLICT, "Backfill lease unavailable".to_owned())
        }
        BackfillError::Storage(OdmStorageError::BucketNotFound(_) | OdmStorageError::PreconditionFailed) => etag_mismatch(),
        BackfillError::Unavailable(_) | BackfillError::NotConfigured(_) => not_ready(),
        _ => unavailable(),
    }
}

fn reserved_etag(row: &BucketMetadata, revision: OffsetDateTime, bytes: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(format!("buckets/{}/migration", row.name));
    hash.update(row.bucket_incarnation_id.as_bytes());
    hash.update(revision.unix_timestamp_nanos().to_be_bytes());
    hash.update(bytes);
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

fn config_etag(row: &BucketMetadata) -> String {
    reserved_etag(row, row.on_demand_migration_config_updated_at, &row.on_demand_migration_config_json)
}

pub(super) fn status_etag(row: &BucketMetadata, checkpoint: Option<&BackfillCheckpoint>, enabled: bool) -> String {
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.migration.status\0");
    hash.update(config_etag(row));
    hash.update([u8::from(enabled)]);
    if let Some(job) = checkpoint.filter(|job| {
        row.on_demand_migration_config()
            .is_some_and(|(_, time)| time == job.config_updated_at)
    }) {
        hash.update(job.job_id.as_bytes());
        hash.update(job.state.as_str());
        hash.update(job.updated_at.unix_timestamp_nanos().to_be_bytes());
    }
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

pub(super) fn configuration(
    row: &BucketMetadata,
    current: Option<&OnDemandMigrationConfig>,
    revision: OffsetDateTime,
    tag: &str,
) -> S3Result<Value> {
    let mut result = json!({
        "name": format!("buckets/{}/migration", row.name),
        "bucketIncarnationId": row.bucket_incarnation_id,
        "etag":tag,
        "enabled":current.is_some_and(|config| config.enabled),
        "configured":current.is_some(),
        "credentialsConfigured":current.is_some_and(input::configured),
        "updatedAt":current.map(|_|format_updated_at(revision)).transpose()?,
        "config": current.map(public_migration_config).transpose()?,
    });
    if let Some(config) = current {
        let source = &config.source;
        result["source"] = json!({
            "provider":source.provider.as_str().to_ascii_uppercase(),
            "bucket":source.bucket,
            "region":source.region,
            "pathStyle": match source.path_style { PathStyle::Auto=>"AUTO", PathStyle::Path=>"PATH", PathStyle::Virtual=>"VIRTUAL" },
            "options":{"skipTlsVerify":source.tls.skip_verify}
        });
        if let Some(endpoint) = &source.endpoint {
            result["source"]["endpoint"] = json!(endpoint);
        }
        if let Some(azure) = &source.azure {
            result["source"]["options"]["account"] = json!(azure.account);
        }
        if let Some(cert) = &source.tls.ca_cert_pem {
            result["source"]["options"]["caCertPem"] = json!(cert);
        }
        result["filter"] = json!(config.filter);
        result["policy"] = json!(config.policy);
    }
    Ok(result)
}

pub(super) fn current_configuration(row: &BucketMetadata, current: Option<&OnDemandMigrationConfig>) -> S3Result<Value> {
    configuration(row, current, row.on_demand_migration_config_updated_at, &config_etag(row))
}

fn config(row: &BucketMetadata) -> S3Result<Option<OnDemandMigrationConfig>> {
    row.on_demand_migration_config()
        .map(|(data, _)| OnDemandMigrationConfig::from_json(data).map_err(|_| unavailable()))
        .transpose()
}

async fn authorize(req: &AdminRequest, bucket: &str) -> S3Result<[u8; 32]> {
    let cred = authorize_migration(req, AdminAction::SetBucketOnDemandMigrationAction, bucket).await?;
    Ok(credential_digest(&cred))
}

fn request_id(raw: Option<&str>) -> S3Result<Option<Uuid>> {
    raw.map(|raw| canonical_id(raw).ok_or_else(|| s3_error!(InvalidArgument, "requestId must be a canonical UUIDv4")))
        .transpose()
}

fn digest(body: &impl Serialize) -> S3Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(body).map_err(|_| unavailable())?).into())
}

enum Change {
    Update(Box<Update>, bool),
    Reset(Reset),
    Start(Start),
}

struct Attempt {
    key: Key,
    bucket: String,
    digest: [u8; 32],
    owner: [u8; 32],
    retain: bool,
}

impl Attempt {
    async fn run(
        self,
        req: AdminRequest,
        store: Arc<ECStore>,
        change: Change,
        guard: WriteCommitGuard,
    ) -> S3Result<AdminResponse> {
        let Self {
            key,
            bucket,
            digest,
            owner,
            retain,
        } = self;
        if guard.is_lock_lost() || authorize(&req, &bucket).await? != owner {
            return Err(unavailable());
        }
        let snapshot = BucketSettingsSnapshot::read(store.clone(), &bucket)
            .await
            .map_err(|_| unavailable())?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let is_start = matches!(change, Change::Start(_));
        let status = if is_start { StatusCode::ACCEPTED } else { StatusCode::OK };
        if retain && let Some((record, tag)) = key.read(&store).await? {
            record.check(&bucket, row.bucket_incarnation_id, digest)?;
            return owned_json_response(status, &record.replay(&store, tag, row).await?);
        }
        if !matches!(change, Change::Reset(_)) {
            if !module_enabled() {
                return Err(not_ready());
            }
            license_gate(app_context_from_envelope(req.envelope()).as_deref())?;
        }
        let runner = global_backfill_runner().ok_or_else(unavailable)?;
        let etag = config_etag(row);
        let (proposed, validate_only) = match change {
            Change::Update(input, validate_only) => {
                if input.etag != etag {
                    return Err(etag_mismatch());
                }
                if runner
                    .status(&bucket)
                    .await
                    .map_err(job_error)?
                    .is_some_and(|job| job.state.is_active())
                {
                    return Err(job_error(BackfillError::Conflict(bucket)));
                }
                let proposed = input.apply(config(row)?)?;
                validate_config(&bucket, &proposed).await?;
                probe_source(&bucket, &proposed).await?;
                (Some(proposed), validate_only)
            }
            Change::Reset(input) => {
                if input.etag != etag {
                    return Err(etag_mismatch());
                }
                (None, false)
            }
            Change::Start(input) => {
                let request = input.request()?;
                let lease = runner.admit_change(&bucket).await.map_err(job_error)?;
                if input.etag != status_etag(row, lease.checkpoint(), module_enabled()) {
                    return Err(etag_mismatch());
                }
                let config = config(row)?.filter(|config| config.enabled).ok_or_else(not_ready)?;
                let runtime = OnDemandMigrationSys::get()
                    .state(&bucket)
                    .and_then(|state| state.filter_incarnation(row.bucket_incarnation_id))
                    .filter(|state| state.config() == &config && state.client().is_ok())
                    .ok_or_else(unavailable)?;
                if authorize(&req, &bucket).await? != owner {
                    return Err(s3_error!(AccessDenied));
                }
                let run_id = Uuid::new_v4();
                let record = Record::new(key, digest, row, Outcome::Backfill { run_id, terminal: None });
                let tag = record.admit(&store, &guard).await?;
                let result = lease
                    .start(runtime, row.on_demand_migration_config_updated_at, run_id, request)
                    .await;
                let checkpoint = match result {
                    Ok(job) => job,
                    Err(
                        error @ (BackfillError::Storage(OdmStorageError::BucketNotFound(_) | OdmStorageError::PreconditionFailed)
                        | BackfillError::Conflict(_)),
                    ) => {
                        record.finish(&store, tag, true).await?;
                        return Err(job_error(error));
                    }
                    Err(_) => return Err(unavailable()),
                };
                return owned_json_response(status, &record.render(Some(&checkpoint))?);
            }
        };

        // Never hold a lease across a remote source probe. Recheck authority,
        // identity, target constraints and the exact revision before committing.
        let _lease = runner.admit_change(&bucket).await.map_err(job_error)?;
        if authorize(&req, &bucket).await? != owner {
            return Err(s3_error!(AccessDenied));
        }
        let current = BucketSettingsSnapshot::read(store.clone(), &bucket)
            .await
            .map_err(|_| unavailable())?;
        let fresh = current.metadata().ok_or_else(etag_mismatch)?;
        if config_etag(fresh) != etag
            || fresh.bucket_targets_config_updated_at != row.bucket_targets_config_updated_at
            || fresh.bucket_targets_config_json != row.bucket_targets_config_json
        {
            return Err(etag_mismatch());
        }
        if validate_only {
            return owned_json_response(status, &current_configuration(row, proposed.as_ref())?);
        }
        let bytes = proposed
            .as_ref()
            .map(OnDemandMigrationConfig::to_json)
            .transpose()
            .map_err(|_| unavailable())?
            .unwrap_or_default();
        let revision = OffsetDateTime::now_utc().max(
            row.on_demand_migration_config_updated_at
                .checked_add(time::Duration::nanoseconds(1))
                .ok_or_else(unavailable)?,
        );
        let after = reserved_etag(row, revision, &bytes);
        let response = if proposed.is_some() {
            configuration(row, proposed.as_ref(), revision, &after)?
        } else {
            json!({})
        };
        let claim = if retain {
            let record = Record::new(
                key,
                digest,
                row,
                Outcome::Configuration {
                    after,
                    response: response.clone(),
                },
            );
            let tag = record.admit(&store, &guard).await?;
            Some((record, tag))
        } else {
            None
        };
        match snapshot.replace_migration_config(bytes, revision, Some(&guard)).await {
            Ok(()) => {
                notify_peers_reload(app_context_from_envelope(req.envelope()), bucket, "change on-demand migration config");
                if let Some((record, tag)) = claim {
                    record.finish(&store, tag, false).await?;
                }
                owned_json_response(status, &response)
            }
            Err(StorageError::BucketNotFound(_) | StorageError::PreconditionFailed) if !guard.is_lock_lost() => {
                if let Some((record, tag)) = claim {
                    record.finish(&store, tag, true).await?;
                }
                Err(etag_mismatch())
            }
            Err(_) => Err(unavailable()),
        }
    }
}

async fn submit(mut req: AdminRequest, params: Params<'_, '_>, method: Mutation) -> S3Result<AdminResponse> {
    let bucket = bucket_from_params(&params)?;
    let owner = authorize(&req, &bucket).await?;
    check_valid_bucket_name_strict(&bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket) {
        return Err(s3_error!(NoSuchBucket));
    }
    let (change, tag, id, digest) = match method {
        Mutation::Update => {
            let query: Query = parse_query(req.uri().query())?;
            let body: Update = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
            body.validate(&bucket, &query.update_mask)?;
            if query.validate_only && query.request_id.is_some() {
                return Err(s3_error!(InvalidArgument, "validateOnly does not reserve a requestId"));
            }
            let id = request_id(query.request_id.as_deref())?;
            let digest = digest(&body)?;
            let tag = body.etag.clone();
            (Change::Update(Box::new(body), query.validate_only), tag, id, digest)
        }
        Mutation::Reset => {
            let body: Reset = read_json_body(&mut req).await?;
            let id = request_id(body.request_id.as_deref())?;
            let digest = digest(&body)?;
            let tag = body.etag.clone();
            (Change::Reset(body), tag, id, digest)
        }
        Mutation::Start => {
            let body: Start = read_json_body(&mut req).await?;
            let id = request_id(body.request_id.as_deref())?;
            let digest = digest(&body)?;
            let tag = body.etag.clone();
            (Change::Start(body), tag, id, digest)
        }
    };
    if !valid_etag(&tag) {
        return Err(s3_error!(InvalidArgument));
    }
    let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let key = Key::new(&store, owner, method, id.unwrap_or_else(Uuid::new_v4))?;
    let attempt = Attempt {
        key,
        bucket,
        digest,
        owner,
        retain: id.is_some() || method == Mutation::Start,
    };
    with_config_object_write_lock(store.clone(), key.lock(), move |guard| attempt.run(req, store, change, guard))
        .await
        .map_err(|_| unavailable())?
}

#[async_trait::async_trait]
impl Operation for UpdateBucketMigrationV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, Mutation::Update).await
    }
}

#[async_trait::async_trait]
impl Operation for ResetBucketMigrationV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, Mutation::Reset).await
    }
}

#[async_trait::async_trait]
impl Operation for StartBucketBackfillV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, params, Mutation::Start).await
    }
}
