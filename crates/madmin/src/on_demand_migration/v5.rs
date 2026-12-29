// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{
    ON_DEMAND_MIGRATION_CONFIG_VERSION, OnDemandMigrationBackfillRequest, OnDemandMigrationBackfillState,
    OnDemandMigrationConfig, OnDemandMigrationSkipExisting, OnDemandMigrationSource, OnDemandMigrationSourceError,
};
use crate::client::{
    AdminClient, AdminClientError, percent_encode_path_segment,
    v5::{count, invalid_resource, uuid_v4, valid_digest_etag, valid_generation},
};
use http::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketMigration {
    pub name: String,
    pub bucket_incarnation_id: String,
    pub etag: String,
    pub configured: bool,
    pub enabled: bool,
    pub credentials_configured: bool,
    pub updated_at: Option<String>,
    pub config: Option<OnDemandMigrationConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketMigrationStatus {
    pub name: String,
    pub bucket_incarnation_id: String,
    pub etag: String,
    pub configured: bool,
    pub enabled: bool,
    pub module_enabled: bool,
    pub provider: Option<String>,
    pub endpoint_host: Option<String>,
    pub breaker: Option<Value>,
    pub counters: Option<Value>,
    pub last_source_error: Option<OnDemandMigrationSourceError>,
    #[serde(deserialize_with = "count")]
    pub inflight_pulls: u64,
    #[serde(deserialize_with = "count")]
    pub queue_depth: u64,
    pub updated_at: Option<String>,
    pub backfill: Option<MigrationBackfillJob>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationBackfillJob {
    pub run_id: String,
    pub state: OnDemandMigrationBackfillState,
    pub prefix: Option<String>,
    pub dry_run: bool,
    #[serde(deserialize_with = "count")]
    pub listed: u64,
    #[serde(deserialize_with = "count")]
    pub enqueued: u64,
    #[serde(deserialize_with = "count")]
    pub pulled: u64,
    #[serde(deserialize_with = "count")]
    pub skipped_existing: u64,
    #[serde(deserialize_with = "count")]
    pub failed: u64,
    #[serde(deserialize_with = "count")]
    pub bytes: u64,
    pub started_at: String,
    pub updated_at: String,
    pub last_error: Option<OnDemandMigrationSourceError>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketBackfill {
    pub name: String,
    pub bucket_incarnation_id: String,
    pub job: MigrationBackfillJob,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackfillMetadata {
    pub state: String,
    pub target: String,
    pub run_id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BackfillOperation {
    pub name: String,
    pub done: bool,
    pub metadata: BackfillMetadata,
    pub response: Option<BucketBackfill>,
    pub error: Option<Value>,
}

fn invalid() -> AdminClientError {
    AdminClientError::InvalidEndpoint("invalid bucket migration input".into())
}

fn resource(bucket: &str, suffix: &str) -> Result<String, AdminClientError> {
    if bucket.trim().is_empty()
        || matches!(bucket, "." | "..")
        || bucket.contains(['/', '\\'])
        || bucket.chars().any(char::is_control)
    {
        return Err(invalid());
    }
    Ok(format!("buckets/{}/{suffix}", percent_encode_path_segment(bucket)))
}

fn check_config(bucket: &str, value: BucketMigration) -> Result<BucketMigration, AdminClientError> {
    if value.name != format!("buckets/{bucket}/migration")
        || !valid_generation(&value.bucket_incarnation_id)
        || !valid_digest_etag(&value.etag)
        || value.configured != value.config.is_some()
        || value.config.as_ref().is_some_and(|cfg| {
            cfg.source.credentials.is_some()
                || cfg.source.gcs.is_some()
                || cfg
                    .source
                    .azure
                    .as_ref()
                    .is_some_and(|a| a.account_key.is_some() || a.sas_token.is_some())
        })
    {
        return Err(invalid_resource());
    }
    Ok(value)
}

fn update(config: &OnDemandMigrationConfig) -> Result<Value, AdminClientError> {
    if config.version != ON_DEMAND_MIGRATION_CONFIG_VERSION {
        return Err(invalid());
    }
    let src = &config.source;
    let mut options = json!({"skipTlsVerify":src.tls.skip_verify,"caCertPem":src.tls.ca_cert_pem});
    let mut secrets = Vec::new();
    if let Some(c) = &src.credentials {
        secrets.push(json!({"accessKey":c.access_key,"secretKey":c.secret_key,"sessionToken":c.session_token}));
    }
    if let Some(c) = &src.azure {
        options["account"] = json!(c.account);
        if let Some(key) = &c.account_key {
            secrets.push(json!({"accountKey":key}));
        }
        if let Some(token) = &c.sas_token {
            secrets.push(json!({"sasToken":token}));
        }
    }
    if let Some(c) = &src.gcs {
        secrets.push(json!({"serviceAccountJson":c.service_account_json}));
    }
    if secrets.len() > 1 {
        return Err(invalid());
    }
    let provider = json!(src.provider).as_str().ok_or_else(invalid)?.to_ascii_uppercase();
    let style = json!(src.path_style).as_str().ok_or_else(invalid)?.to_ascii_uppercase();
    let region = if src.region.trim().is_empty() {
        "us-east-1"
    } else {
        src.region.as_str()
    };
    let mut body = json!({"enabled":config.enabled,"filter":config.filter,"policy":config.policy,
        "source":{"provider":provider,"bucket":src.bucket,"endpoint":src.endpoint,"region":region,"pathStyle":style,"options":options}});
    // A redacted read must not clear a configured credential on write-back.
    if let Some(secret) = secrets.pop() {
        body["credentials"] = secret;
    }
    Ok(body)
}

impl BackfillOperation {
    fn checked(self, bucket: &str, name: &str) -> Result<Self, AdminClientError> {
        if self.name != name
            || self.metadata.target != format!("buckets/{bucket}/backfill")
            || !uuid_v4(&self.metadata.run_id)
            || self.done != (self.response.is_some() || self.error.is_some())
            || (self.response.is_some() && self.error.is_some())
            || self.response.as_ref().is_some_and(|r| {
                r.name != self.metadata.target
                    || r.job.run_id != self.metadata.run_id
                    || !valid_generation(&r.bucket_incarnation_id)
            })
        {
            return Err(invalid_resource());
        }
        Ok(self)
    }
}

fn normalized_non_secret_source(source: &OnDemandMigrationSource) -> OnDemandMigrationSource {
    let mut normalized = source.clone();
    if normalized.region.trim().is_empty() {
        normalized.region = "us-east-1".to_owned();
    }
    normalized.credentials = None;
    normalized.gcs = None;
    if let Some(azure) = &mut normalized.azure {
        azure.account_key = None;
        azure.sas_token = None;
    }
    normalized
}

impl AdminClient {
    /// Replace source settings against the observed revision. A dry run has no receipt.
    /// Missing credentials preserve existing secrets for an unchanged source, and explicitly
    /// clear them when replacing a credentialed source with an anonymous one.
    pub async fn set_on_demand_migration(
        &self,
        bucket: &str,
        config: &OnDemandMigrationConfig,
        dry_run: bool,
    ) -> Result<BucketMigration, AdminClientError> {
        let mut body = update(config)?;
        let prior = self.get_on_demand_migration(bucket).await?;
        body["name"] = json!(prior.name);
        body["etag"] = json!(prior.etag);
        let mut mask = "enabled,source,filter,policy".to_owned();
        if body.get("credentials").is_none()
            && prior.credentials_configured
            && prior.config.as_ref().is_none_or(|existing| {
                normalized_non_secret_source(&existing.source) != normalized_non_secret_source(&config.source)
            })
        {
            body["credentials"] = Value::Null;
        }
        if body.get("credentials").is_some() {
            mask.push_str(",credentials");
        }
        let mut query = vec![("updateMask", mask)];
        if dry_run {
            query.push(("validateOnly", "true".into()));
        } else {
            query.push(("requestId", Uuid::new_v4().to_string()));
        }
        let result: BucketMigration = self
            .write_v5(Method::PATCH, &resource(bucket, "migration")?, &query, &body)
            .await?;
        if prior.bucket_incarnation_id != result.bucket_incarnation_id {
            return Err(invalid_resource());
        }
        check_config(bucket, result)
    }

    pub async fn get_on_demand_migration(&self, bucket: &str) -> Result<BucketMigration, AdminClientError> {
        check_config(bucket, self.get_json(&format!("/v5/{}", resource(bucket, "migration")?)).await?)
    }

    /// Reset only the configuration observed by this call.
    pub async fn delete_on_demand_migration(&self, bucket: &str) -> Result<(), AdminClientError> {
        let current = self.get_on_demand_migration(bucket).await?;
        let value: Value = self
            .post_v5(
                &resource(bucket, "migration:reset")?,
                &[],
                &json!({"etag":current.etag,"requestId":Uuid::new_v4().to_string()}),
            )
            .await?;
        if value != json!({}) {
            return Err(invalid_resource());
        }
        Ok(())
    }

    pub async fn on_demand_migration_status(&self, bucket: &str) -> Result<BucketMigrationStatus, AdminClientError> {
        let status: BucketMigrationStatus = self
            .get_json(&format!("/v5/{}", resource(bucket, "migrationStatus")?))
            .await?;
        if status.name != format!("buckets/{bucket}/migrationStatus")
            || !valid_generation(&status.bucket_incarnation_id)
            || !valid_digest_etag(&status.etag)
        {
            return Err(invalid_resource());
        }
        Ok(status)
    }

    /// Start once using the status revision. Poll the operation until done.
    pub async fn start_on_demand_migration_backfill(
        &self,
        bucket: &str,
        request: &OnDemandMigrationBackfillRequest,
    ) -> Result<BackfillOperation, AdminClientError> {
        let status = self.on_demand_migration_status(bucket).await?;
        self.start_bucket_backfill_v5(bucket, request, &status.etag, &Uuid::new_v4().to_string())
            .await
    }

    /// Use a previously observed status ETag and request ID to recover a lost reply.
    pub async fn start_bucket_backfill_v5(
        &self,
        bucket: &str,
        request: &OnDemandMigrationBackfillRequest,
        etag: &str,
        id: &str,
    ) -> Result<BackfillOperation, AdminClientError> {
        if !valid_digest_etag(etag) || !uuid_v4(id) {
            return Err(invalid());
        }
        let mut body = json!({"etag":etag,"requestId":id,"dryRun":request.dry_run,"skipExisting":request.skip_existing!=Some(OnDemandMigrationSkipExisting::EtagOrSize)});
        if let Some(prefix) = &request.prefix {
            body["prefix"] = json!(prefix);
        }
        let result: BackfillOperation = self.post_v5(&resource(bucket, "backfill:start")?, &[], &body).await?;
        result.checked(bucket, &format!("operations/start-bucket-backfill-{id}"))
    }

    pub async fn get_backfill_operation_v5(&self, bucket: &str, name: &str) -> Result<BackfillOperation, AdminClientError> {
        if !name.strip_prefix("operations/start-bucket-backfill-").is_some_and(uuid_v4) {
            return Err(invalid());
        }
        let result: BackfillOperation = self.get_json(&format!("/v5/{name}")).await?;
        result.checked(bucket, name)
    }

    /// Cancel only the currently observed run. A concurrent replacement is never retried.
    pub async fn cancel_on_demand_migration_backfill(&self, bucket: &str) -> Result<BucketBackfill, AdminClientError> {
        let current = self.on_demand_migration_backfill(bucket).await?;
        let result: BucketBackfill = self
            .post_v5(
                &resource(bucket, "backfill:cancel")?,
                &[],
                &json!({"runId":current.job.run_id,"requestId":Uuid::new_v4().to_string()}),
            )
            .await?;
        if result.name != current.name
            || result.bucket_incarnation_id != current.bucket_incarnation_id
            || result.job.run_id != current.job.run_id
        {
            return Err(invalid_resource());
        }
        Ok(result)
    }

    pub async fn on_demand_migration_backfill(&self, bucket: &str) -> Result<BucketBackfill, AdminClientError> {
        let result: BucketBackfill = self.get_json(&format!("/v5/{}", resource(bucket, "backfill")?)).await?;
        if result.name != format!("buckets/{bucket}/backfill")
            || !valid_generation(&result.bucket_incarnation_id)
            || !uuid_v4(&result.job.run_id)
        {
            return Err(invalid_resource());
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
