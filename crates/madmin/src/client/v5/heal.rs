// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{AdminClient, AdminClientError, Finding, Progress, invalid_resource, valid_generation};
use crate::client::{HealOpts, HealScanMode};
use serde::Deserialize;
use serde_json::{Value, json};

/// A v5 job has its own name and generation. A v3 client token stays on v3.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealJob {
    pub name: String,
    pub bucket: Option<String>,
    pub prefix: Option<String>,
    pub progress: Progress,
    pub etag: String,
    /// Absent on a progress-only query. An empty page is an observed result.
    pub items: Option<Vec<Finding>>,
    pub next_page_token: Option<String>,
}

/// The server's acknowledgement of a control request.
#[derive(Debug, Clone, Deserialize)]
pub struct Receipt {
    pub accepted: bool,
    pub state: Option<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

fn uuid_v4(value: &str) -> bool {
    valid_generation(value) && value.as_bytes()[14] == b'4' && matches!(value.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
}

fn job_name(value: &str) -> bool {
    value.strip_prefix("healJobs/").is_some_and(uuid_v4)
}

fn job_etag(value: &str) -> bool {
    value
        .strip_prefix('"')
        .and_then(|tag| tag.strip_suffix('"'))
        .is_some_and(|tag| tag.len() == 64 && tag.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn valid_target(bucket: Option<&str>, prefix: Option<&str>) -> bool {
    bucket.is_none_or(|name| (3..=63).contains(&name.len()) && !name.contains(['/', '\\', '\0']))
        && prefix.is_none_or(|key| {
            bucket.is_some()
                && !key.is_empty()
                && key.len() <= 1024
                && !key.contains('\0')
                && !key.contains("//")
                && !key.split('/').any(|part| matches!(part, "." | ".."))
        })
}

fn invalid_input() -> AdminClientError {
    AdminClientError::InvalidEndpoint("invalid v5 heal job selector or control".into())
}

impl HealJob {
    fn checked(self) -> Result<Self, AdminClientError> {
        if !job_name(&self.name)
            || !job_etag(&self.etag)
            || self.progress.state.is_empty()
            || !valid_target(self.bucket.as_deref(), self.prefix.as_deref())
            || self
                .next_page_token
                .as_ref()
                .is_some_and(|token| token.is_empty() || token.len() > 16 * 1024 || self.items.is_none())
        {
            return Err(invalid_resource());
        }
        Ok(self)
    }
}

fn create_body(
    bucket: Option<&str>,
    prefix: Option<&str>,
    options: &HealOpts,
    force_start: bool,
) -> Result<Value, AdminClientError> {
    if !valid_target(bucket, prefix) || options.no_lock || options.pool.is_some() != options.set.is_some() {
        return Err(invalid_input());
    }
    // V3 serializes absent selectors as null and the default scan mode as
    // zero. V5 uses omission for both and requires the original literal key.
    let mut settings = serde_json::to_value(options).map_err(|_| invalid_input())?;
    let fields = settings.as_object_mut().ok_or_else(invalid_input)?;
    if options.pool.is_none() {
        fields.remove("pool");
        fields.remove("set");
    }
    if options.scan_mode == HealScanMode::Unknown {
        fields.remove("scanMode");
    }
    let mut input = json!({"options": settings, "forceStart": force_start});
    if let Some(bucket) = bucket {
        input["bucket"] = json!(bucket);
    }
    if let Some(prefix) = prefix {
        input["prefix"] = json!(prefix);
    }
    Ok(input)
}

impl AdminClient {
    /// Start a new v5 job after capability discovery. Omitting the bucket selects
    /// the cluster. Use the same request ID and input to recover a lost reply.
    pub async fn create_heal_job_v5(
        &self,
        bucket: Option<&str>,
        prefix: Option<&str>,
        options: &HealOpts,
        force_start: bool,
        request_id: Option<&str>,
    ) -> Result<HealJob, AdminClientError> {
        let input = create_body(bucket, prefix, options, force_start)?;
        let mut query = Vec::new();
        if let Some(id) = request_id {
            if !uuid_v4(id) {
                return Err(invalid_input());
            }
            query.push(("requestId", id.to_owned()));
        }
        let job = self.post_v5::<HealJob>("healJobs", &query, &input).await?.checked()?;
        if job.bucket.as_deref() != bucket || job.prefix.as_deref() != prefix {
            return Err(invalid_resource());
        }
        Ok(job)
    }

    /// Read an existing full healJobs/{id} name. Omit both page arguments for
    /// progress alone, or pass back the opaque page token to continue findings.
    pub async fn get_heal_job_v5(
        &self,
        name: &str,
        page_size: Option<u32>,
        page_token: Option<&str>,
    ) -> Result<HealJob, AdminClientError> {
        if !job_name(name) || page_token.is_some_and(|token| token.is_empty() || token.len() > 16 * 1024) {
            return Err(invalid_input());
        }
        let mut query = Vec::new();
        if let Some(size) = page_size {
            query.push(("pageSize", size.to_string()));
        }
        if let Some(token) = page_token {
            query.push(("pageToken", token.to_owned()));
        }
        let url = self.v5_url(name, &query)?;
        let request = self.sign_and_build(http::Method::GET, url, Vec::new(), None).await?;
        let job = self.execute::<HealJob>(request).await?.checked()?;
        if job.name != name || (!query.is_empty() && job.items.is_none()) {
            return Err(invalid_resource());
        }
        Ok(job)
    }

    /// Cancel only the generation identified by the returned job name and etag.
    /// No path-based cancellation or automatic retry is attempted.
    pub async fn cancel_heal_job_v5(
        &self,
        name: &str,
        etag: &str,
        request_id: Option<&str>,
    ) -> Result<Receipt, AdminClientError> {
        if !job_name(name) || !job_etag(etag) || request_id.is_some_and(|id| !uuid_v4(id)) {
            return Err(invalid_input());
        }
        let mut input = json!({"etag":etag});
        if let Some(id) = request_id {
            input["requestId"] = json!(id);
        }
        self.post_v5(&format!("{name}:cancel"), &[], &input).await
    }
}

#[cfg(test)]
mod tests;
