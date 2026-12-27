// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Export a bounded version scan. A capped scan can have no pending rows and
//! still be incomplete, so coverage travels inside the encrypted JSON artifact.
use super::super::{REPLICATION_DIFF_MAX_SCAN, REPLICATION_DIFF_PAGE_SIZE};
use super::*;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, read_json_body_with_validated_query},
    artifact_v5::DiffExport,
    bucket_settings_v5::present_value,
    upload_v5::request_id,
};
use crate::admin::storage_api::contract::list::ListOperations as _;
use crate::admin::storage_api::replication::ReplicationStatusType;
use rustfs_s3_types::s3_error;
use time::format_description::well_known::Rfc3339;

pub(crate) struct CreateReplicationDiffV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    bucket: String,
    #[serde(default, deserialize_with = "present_value")]
    prefix: Option<String>,
}

impl Selection {
    fn validate(self) -> S3Result<(String, String)> {
        let bucket = bucket_id(&self.bucket)?.to_owned();
        let prefix = self.prefix.unwrap_or_default();
        if prefix.len() > 1024 || prefix.contains('\0') {
            return Err(invalid());
        }
        Ok((bucket, prefix))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    object: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
    size_bytes: String,
    delete_marker: bool,
    replication_status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_modified: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report<'a> {
    bucket: &'a str,
    prefix: &'a str,
    scanned_versions: String,
    truncated: bool,
    entries: Vec<Entry>,
}

fn reached_limit(scanned: usize, more: bool) -> S3Result<Option<bool>> {
    match scanned.cmp(&REPLICATION_DIFF_MAX_SCAN) {
        std::cmp::Ordering::Greater => Err(unavailable()),
        std::cmp::Ordering::Equal => Ok(Some(more)),
        std::cmp::Ordering::Less => Ok((!more).then_some(false)),
    }
}

async fn scan(reader: &Reader<'_>, bucket: &str, prefix: &str) -> S3Result<Vec<u8>> {
    let snapshot = reader.snapshot(bucket).await?;
    let row = configured(&snapshot, true)?.ok_or_else(unavailable)?;
    if row.engine_config().is_some() {
        return Err(s3_error!(AccessDenied));
    }
    let stamp = Stamp::new(row);
    let mut marker = None;
    let mut version_marker = None;
    let mut entries = Vec::new();
    let mut scanned = 0usize;
    let truncated = loop {
        let listing = reader
            .store
            .clone()
            .list_object_versions(bucket, prefix, marker.clone(), version_marker.clone(), None, REPLICATION_DIFF_PAGE_SIZE)
            .await
            .map_err(|_| unavailable())?;
        scanned = scanned.checked_add(listing.objects.len()).ok_or_else(unavailable)?;
        let finished = reached_limit(scanned, listing.is_truncated)?;
        for object in &listing.objects {
            if !object.name.starts_with(prefix) {
                return Err(unavailable());
            }
            // A partial authorization must not expose either a name or the
            // coverage count of a hidden version.
            reader.authorize(bucket, &object.name).await?;
            if matches!(object.replication_status, ReplicationStatusType::Pending | ReplicationStatusType::Failed) {
                entries.push(Entry {
                    object: object.name.clone(),
                    version_id: object
                        .version_id
                        .map(|id| if id.is_nil() { "null".into() } else { id.to_string() }),
                    size_bytes: u64::try_from(object.size).map_err(|_| unavailable())?.to_string(),
                    delete_marker: object.delete_marker,
                    replication_status: object.replication_status.as_str(),
                    last_modified: object
                        .mod_time
                        .map(|t| t.format(&Rfc3339))
                        .transpose()
                        .map_err(|_| unavailable())?,
                });
            }
        }
        if let Some(partial) = finished {
            break partial;
        }
        if listing.objects.is_empty()
            || listing.next_marker.is_none()
            || (listing.next_marker == marker && listing.next_version_idmarker == version_marker)
        {
            return Err(unavailable());
        }
        marker = listing.next_marker;
        version_marker = listing.next_version_idmarker;
    };
    reader.recheck(bucket, &stamp).await?;
    serde_json::to_vec(&Report {
        bucket,
        prefix,
        scanned_versions: scanned.to_string(),
        truncated,
        entries,
    })
    .map_err(|_| unavailable())
}

#[async_trait::async_trait]
impl Operation for CreateReplicationDiffV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: Query = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let selection: Selection = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        let (bucket, prefix) = selection.validate()?;
        let export = DiffExport::new(&mut req, id, &bucket, &prefix).await?;
        if let Some(operation) = export.existing(&mut req).await? {
            return Ok(operation);
        }
        let reader = Reader::new(&mut req, AdminAction::ReplicationDiff, Some(&bucket), &prefix).await?;
        if !deployment_methods(reader.req, &reader.store)
            .await
            .contains(&"CreateReplicationDiff")
        {
            return Err(unavailable());
        }
        let body = scan(&reader, &bucket, &prefix).await?;
        export.publish(&mut req, body).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn diff_reports_the_exact_boundary_even_for_an_empty_pending_set() {
        assert_eq!(reached_limit(0, false).unwrap(), Some(false));
        assert_eq!(reached_limit(REPLICATION_DIFF_MAX_SCAN - 1, true).unwrap(), None);
        assert_eq!(reached_limit(REPLICATION_DIFF_MAX_SCAN, false).unwrap(), Some(false));
        assert_eq!(reached_limit(REPLICATION_DIFF_MAX_SCAN, true).unwrap(), Some(true));
        assert!(reached_limit(REPLICATION_DIFF_MAX_SCAN + 1, true).is_err());
        let report = Report {
            bucket: "alpha",
            prefix: "some +%2F/",
            scanned_versions: REPLICATION_DIFF_MAX_SCAN.to_string(),
            truncated: true,
            entries: Vec::new(),
        };
        let wire = serde_json::to_value(&report).unwrap();
        assert_eq!(wire["truncated"], true);
        assert_eq!(wire["scannedVersions"], "10000");
        assert_eq!(wire["entries"], json!([]));
        assert_eq!(wire["prefix"], "some +%2F/");
    }

    #[test]
    fn diff_preserves_literal_prefixes_and_rejects_ambiguous_selectors() {
        let input: Selection = serde_json::from_value(json!({"bucket":"buckets/alpha","prefix":"汉字+%2F: test"})).unwrap();
        assert_eq!(input.validate().unwrap(), ("alpha".into(), "汉字+%2F: test".into()));
        for invalid in [
            json!({"bucket":"*"}),
            json!({"bucket":"alpha","prefix":null}),
            json!({"bucket":"alpha","prefix":"\0"}),
            json!({"bucket":"alpha","limit":1}),
        ] {
            assert!(serde_json::from_value::<Selection>(invalid).map_or(true, |input| input.validate().is_err()));
        }
    }

    proptest! {
        #[test]
        fn prefix_limit_uses_utf8_bytes(count in 300usize..400) {
            let prefix="字".repeat(count);
            let input=Selection{bucket:"alpha".into(),prefix:Some(prefix.clone())};
            prop_assert_eq!(input.validate().is_ok(),prefix.len()<=1024);
        }
    }
}
