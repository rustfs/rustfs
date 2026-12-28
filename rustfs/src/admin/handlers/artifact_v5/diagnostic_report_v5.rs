// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A diagnostic export is a bounded snapshot of the local node's redacted
//! health findings. Only the encrypted report publication admits an operation.
use super::*;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, valid_etag},
    cluster_v5::local_node_generation,
    health_report_v5::{self, HealthReport},
    operation_claims_v5::list_operation_ids,
};
use http::Method;
use rustfs_s3_types::s3_error;
use std::time::Duration as StdDuration;

mod cleanup;
pub(crate) use cleanup::start_diagnostic_cleanup;
#[cfg(test)]
pub(in crate::admin::handlers) use cleanup::sweep_uploads;

pub(in crate::admin::handlers) struct CreateDiagnosticReportV5Handler;

const KIND: Purpose = Purpose::DiagnosticReport;
const MAX_DURATION_NS: u64 = 5_000_000_000;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Section {
    Storage,
    Memory,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    sections: Vec<String>,
    #[serde(default, deserialize_with = "provided_duration")]
    duration: Option<u64>,
}

fn provided_duration<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    let raw = String::deserialize(de)?;
    duration_ns(&raw)
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("expected a positive duration up to 5s"))
}

fn duration_ns(raw: &str) -> Option<u64> {
    let body = raw.strip_suffix('s')?;
    let (seconds, fraction) = match body.split_once('.') {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (body, ""),
    };
    if seconds.len() != 1
        || !seconds.as_bytes()[0].is_ascii_digit()
        || fraction.len() > 9
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let mut value = seconds.parse::<u64>().ok()?;
    for digit in fraction.bytes().chain(std::iter::repeat(b'0')).take(9) {
        value = value * 10 + u64::from(digit - b'0');
    }
    (1..=MAX_DURATION_NS).contains(&value).then_some(value)
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) deployment: Uuid,
    node: String,
    generation: String,
    sections: Vec<Section>,
    duration_ns: Option<u64>,
}

impl Binding {
    fn new(input: Input, deployment: Uuid, (node, generation): (String, String)) -> S3Result<Self> {
        if !(1..=2).contains(&input.sections.len()) {
            return Err(s3_error!(InvalidArgument));
        }
        let mut sections = Vec::with_capacity(input.sections.len());
        for section in input.sections {
            sections.push(match section.as_str() {
                "STORAGE" => Section::Storage,
                "MEMORY" => Section::Memory,
                _ => return Err(s3_error!(InvalidArgument)),
            });
        }
        sections.sort_unstable();
        let binding = Self {
            deployment,
            node,
            generation,
            sections,
            duration_ns: input.duration,
        };
        if !binding.valid() {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(binding)
    }

    pub(super) fn valid(&self) -> bool {
        !self.deployment.is_nil()
            && self.node.strip_prefix("nodes/").is_some_and(valid_digest)
            && valid_etag(&self.generation)
            && !self.sections.is_empty()
            && self.sections.len() <= 2
            && self.sections.windows(2).all(|pair| pair[0] < pair[1])
            && self.duration_ns.is_none_or(|ns| (1..=MAX_DURATION_NS).contains(&ns))
    }

    pub(super) fn same_request(&self, other: &Self) -> bool {
        // Retrying through a different node returns the original captured
        // node and generation. Neither is a caller-selected request field.
        self.deployment == other.deployment && self.sections == other.sections && self.duration_ns == other.duration_ns
    }

    pub(super) fn check_node(&self, app: &AppContext) -> S3Result<()> {
        let (node, generation) = local_node_generation(app)?;
        if self.deployment != app.object_store().id || node != self.node || generation != self.generation {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn sample(&self, caller: &Caller) -> S3Result<Sample> {
        let report = health_report_v5::sample(
            &caller.store,
            self.sections.contains(&Section::Storage),
            self.sections.contains(&Section::Memory),
        )
        .await?;
        Ok(Sample {
            time: OffsetDateTime::now_utc(),
            report,
        })
    }
}

fn valid_digest(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Serialize)]
struct Sample {
    #[serde(with = "time::serde::rfc3339")]
    time: OffsetDateTime,
    report: HealthReport,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    node: &'a str,
    node_etag: &'a str,
    sections: &'a [Section],
    samples: Vec<Sample>,
}

#[async_trait::async_trait]
impl Operation for CreateDiagnosticReportV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        let caller = Caller::authenticate(&mut req, KIND).await?;
        if !deployment_methods(&req, &caller.store)
            .await
            .contains(&"CreateDiagnosticReport")
        {
            return Err(unavailable());
        }
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?
            .map_or_else(Uuid::new_v4, |request| operation_id(caller.store.id, &caller.owner, request));
        let input: Input = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        let app = caller.app(&req)?;
        let binding = Binding::new(input, caller.store.id, local_node_generation(&app)?)?;
        let source = Source::DiagnosticReport { report: binding };
        if let Some(operation) = existing(&caller, &mut req, id, &source).await? {
            return Ok(operation);
        }
        let Source::DiagnosticReport { report } = &source else { return Err(unavailable()) };
        let mut samples = vec![report.sample(&caller).await?];
        if let Some(ns) = report.duration_ns {
            tokio::time::sleep(StdDuration::from_nanos(ns)).await;
            caller.reauthorize(&mut req, &source).await?;
            report.check_node(&app)?;
            samples.push(report.sample(&caller).await?);
        }
        report.check_node(&app)?;
        let body = serde_json::to_vec(&Report {
            node: &report.node,
            node_etag: &report.generation,
            sections: &report.sections,
            samples,
        })
        .map_err(|_| unavailable())?;
        publish(&caller, &mut req, id, source, body).await
    }
}

fn operation_id(deployment: Uuid, owner: &str, request: Uuid) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.CreateDiagnosticReport.v1\0");
    hash.update(deployment.as_bytes());
    hash.update(owner.as_bytes());
    hash.update(request.as_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash.finalize()[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

pub(super) fn prefix(deployment: Uuid) -> String {
    format!("admin-v5/media/diagnostic-reports/{deployment}/")
}

pub(super) fn path(deployment: Uuid, owner: &str, id: Uuid) -> String {
    format!("{}{owner}/{id}.json", prefix(deployment))
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let root = format!("{}{}/", prefix(store.id), faster_hex::hex_string(owner));
    list_operation_ids(store, root, after, continuation).await
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    visible_export(req, store, id, admitted_by, KIND).await
}

pub(super) async fn visible_export(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
    purpose: Purpose,
) -> S3Result<Option<Value>> {
    let caller = Caller::authorize(req, store.clone(), purpose).await?;
    let row = match caller.read(id).await {
        Ok(Some(row)) => row,
        Ok(None) => return Ok(None),
        Err(err) if err.code().as_str() == "NoSuchKey" => return Ok(None),
        Err(err) => return Err(err),
    };
    if row.retired || admitted_by.is_some_and(|limit| row.created > limit) || row.expiration()? <= OffsetDateTime::now_utc() {
        return Ok(None);
    }
    row.source.authorize_buckets(req, store).await?;
    row.operation_value(id).map(Some)
}

#[cfg(test)]
mod tests;
