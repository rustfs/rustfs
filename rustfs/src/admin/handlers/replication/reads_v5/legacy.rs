// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

pub(in crate::admin::handlers) mod repair;

use super::super::{REPLICATION_DIFF_MAX_SCAN, REPLICATION_DIFF_PAGE_SIZE};
use super::*;
use crate::admin::storage_api::bucket::AdminReplicationConfigExt as _;
use crate::admin::storage_api::contract::list::ListOperations as _;
use crate::admin::storage_api::object::StorageObjectOptions;
use crate::admin::storage_api::replication::{ReplicationStatusType, inspect_legacy_replica_metadata_with_site_admin};
use rustfs_s3_types::s3_error;
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    bucket: String,
    #[serde(default)]
    prefix: String,
}

fn parse(raw: Option<&str>) -> S3Result<Query> {
    let mut query: Query = parse_query(raw)?;
    query.bucket = bucket_id(&query.bucket)?.to_owned();
    if query.prefix.len() > 1024 || query.prefix.contains('\0') {
        return Err(invalid());
    }
    Ok(query)
}

type Candidates = BTreeSet<[u8; 32]>;

struct Candidate {
    key: String,
    version: Uuid,
    arn: String,
    approval: [u8; 32],
}

fn digest(value: &impl Serialize) -> S3Result<[u8; 32]> {
    let encoded = serde_json::to_vec(value).map_err(|_| unavailable())?;
    Ok(Sha256::digest(encoded).into())
}

fn revision(deployment: Uuid, query: &Query, stamp: &Stamp, candidates: &Candidates) -> S3Result<String> {
    let hash = digest(&(deployment, &query.bucket, &query.prefix, stamp, candidates))?;
    Ok(format!("\"{}\"", faster_hex::hex_string(&hash)))
}

async fn inspect(
    reader: &Reader<'_>,
    row: &BucketMetadata,
    key: &str,
    version: Uuid,
    candidates: &mut Candidates,
    mut selected: Option<&mut Vec<Candidate>>,
) -> S3Result<()> {
    let config = row.replication_config.as_ref().ok_or_else(unavailable)?;
    let options = StorageObjectOptions {
        version_id: Some(version.to_string()),
        expected_bucket_incarnation_id: Some(row.bucket_incarnation_id),
        ..Default::default()
    };
    let source = reader
        .store
        .get_object_info_for_delete(&row.name, key, &options)
        .await
        .map_err(|_| unavailable())?;
    if source.version_id != Some(version) || source.delete_marker {
        return Err(unavailable());
    }
    if source.is_dir
        || source
            .version_purge_status_internal
            .as_deref()
            .is_some_and(|status| !status.is_empty())
    {
        return Ok(());
    }
    for arn in config.filter_metadata_target_arns(key, source.user_tags.as_str(), version) {
        if !matches!(
            source.target_replication_status(&arn),
            ReplicationStatusType::Completed | ReplicationStatusType::CompletedLegacy
        ) {
            continue;
        }
        // Passing neither a resolver nor external evidence selects only the
        // original v3 inspection path, never an administrative repair call.
        let report =
            inspect_legacy_replica_metadata_with_site_admin(reader.store.clone(), &row.name, key, version, &arn, None, None)
                .await
                .map_err(|_| unavailable())?;
        if report.tag_repair_candidate().ok_or_else(unavailable)? {
            let tag_revision = source.tag_revision(row.bucket_incarnation_id).ok_or_else(unavailable)?;
            let approval = digest(&(key, version, &arn, tag_revision, &report))?;
            if candidates.insert(approval)
                && let Some(selected) = selected.as_deref_mut()
            {
                if selected.len() >= REPLICATION_DIFF_MAX_SCAN {
                    return Err(s3_error!(InvalidArgument, "Too many repair candidates. Specify a narrower prefix."));
                }
                selected.push(Candidate {
                    key: key.to_owned(),
                    version,
                    arn,
                    approval,
                });
            }
        }
    }
    Ok(())
}

async fn preview(
    reader: &Reader<'_>,
    query: &Query,
    row: &BucketMetadata,
    mut selected: Option<&mut Vec<Candidate>>,
) -> S3Result<Candidates> {
    let mut candidates = Candidates::new();
    let mut marker = None;
    let mut version_marker = None;
    let mut scanned = 0usize;
    loop {
        let listing = reader
            .store
            .clone()
            .list_object_versions(
                &query.bucket,
                &query.prefix,
                marker.clone(),
                version_marker.clone(),
                None,
                REPLICATION_DIFF_PAGE_SIZE,
            )
            .await
            .map_err(|_| unavailable())?;
        scanned = scanned.checked_add(listing.objects.len()).ok_or_else(unavailable)?;
        if scanned > REPLICATION_DIFF_MAX_SCAN || (listing.is_truncated && scanned == REPLICATION_DIFF_MAX_SCAN) {
            return Err(s3_error!(
                InvalidArgument,
                "The preview exceeds the replication scan limit. Specify a narrower prefix."
            ));
        }
        for entry in &listing.objects {
            if !entry.name.starts_with(&query.prefix) {
                return Err(unavailable());
            }
            let Some(version) = entry.version_id.filter(|version| !version.is_nil()) else { continue };
            if entry.delete_marker || entry.is_dir || !reader.visible(&query.bucket, &entry.name).await? {
                continue;
            }
            inspect(reader, row, &entry.name, version, &mut candidates, selected.as_deref_mut()).await?;
        }
        if !listing.is_truncated {
            break;
        }
        if listing.objects.is_empty()
            || listing.next_marker.is_none()
            || (listing.next_marker == marker && listing.next_version_idmarker == version_marker)
        {
            return Err(unavailable());
        }
        marker = listing.next_marker;
        version_marker = listing.next_version_idmarker;
    }
    Ok(candidates)
}

#[async_trait::async_trait]
impl Operation for GetLegacyReplicaMetadataV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = parse(req.uri().query())?;
        let reader = Reader::new(&mut req, AdminAction::ReplicationDiff, Some(&query.bucket), &query.prefix).await?;
        let snapshot = reader.snapshot(&query.bucket).await?;
        let row = configured(&snapshot, true)?.ok_or_else(unavailable)?;
        if row.engine_config().is_some() {
            return Err(s3_error!(AccessDenied));
        }
        let stamp = Stamp::new(row);
        let candidates = preview(&reader, &query, row, None).await?;
        reader.recheck(&query.bucket, &stamp).await?;
        let etag = revision(reader.store.id, &query, &stamp, &candidates)?;
        // A preview is read-only. Bind its selection and digest to the caller
        // and deployment without persisting a plan or exposing any object keys.
        let plan_id =
            PageScope::new(reader.req, "GetLegacyReplicaMetadata", &())?.encode(&(&query.bucket, &query.prefix, &etag))?;
        owned_json_response(
            StatusCode::OK,
            &json!({"name":"legacyReplicaMetadata","planId":plan_id,"etag":etag,"count":candidates.len().to_string()}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn preview_requires_a_bucket_and_decodes_the_prefix_once() {
        let query = parse(Some("bucket=buckets%2Fsource&prefix=exact%2B%2F%252F%20%E4%B8%AD")).unwrap();
        assert_eq!(query.bucket, "source");
        assert_eq!(query.prefix, "exact+/%2F 中");
        for raw in [
            "prefix=x",
            "bucket=",
            "bucket=source&prefix=%00",
            "bucket=source&prefix=a&prefix=b",
            "bucket=source&apply=true",
        ] {
            assert!(parse(Some(raw)).is_err(), "{raw}");
        }
        let boundary = "中".repeat(341);
        assert!(parse(Some(&format!("bucket=source&prefix={boundary}a"))).is_ok());
        assert!(parse(Some(&format!("bucket=source&prefix={boundary}ab"))).is_err());
    }

    #[test]
    fn preview_revision_is_bound_to_deployment_bucket_prefix_and_exact_matches() {
        let mut query = parse(Some("bucket=source&prefix=one%2F")).unwrap();
        let mut stamp = Stamp {
            incarnation: Uuid::new_v4(),
            configuration: [0; 32],
        };
        let deployment = Uuid::new_v4();
        let mut rows = Candidates::from([[0; 32], [1; 32]]);
        let etag = revision(deployment, &query, &stamp, &rows).unwrap();
        assert_ne!(etag, revision(Uuid::new_v4(), &query, &stamp, &rows).unwrap());
        rows.remove(&[0; 32]);
        rows.insert([2; 32]);
        assert_ne!(etag, revision(deployment, &query, &stamp, &rows).unwrap());
        rows.remove(&[2; 32]);
        rows.insert([0; 32]);
        assert_eq!(etag, revision(deployment, &query, &stamp, &rows).unwrap());
        query.prefix = "two/".into();
        assert_ne!(etag, revision(deployment, &query, &stamp, &rows).unwrap());
        query.prefix = "one/".into();
        stamp.incarnation = Uuid::new_v4();
        assert_ne!(etag, revision(deployment, &query, &stamp, &rows).unwrap());
    }

    proptest! {
        #[test]
        fn invalid_escape_in_a_prefix_is_never_lossily_decoded(raw in "[A-Za-z0-9]{0,64}"){
            let query=format!("bucket=source&prefix={raw}%FF");
            prop_assert!(parse(Some(&query)).is_err());
        }
    }
}
