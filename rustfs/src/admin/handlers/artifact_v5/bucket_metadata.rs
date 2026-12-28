// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Export one disk snapshot per selected bucket. Never serialize raw target
//! JSON, internal receipt markers or an unreadable configuration as a default.

use super::*;
use crate::admin::handlers::bucket_meta::imported_configs_to_persist;
use crate::admin::storage_api::bucket::{
    metadata::{
        BUCKET_LIFECYCLE_CONFIG, BUCKET_NOTIFICATION_CONFIG, BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE,
        BUCKET_REPLICATION_CONFIG, BUCKET_SSECONFIG, BUCKET_TAGGING_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG,
        BucketMetadata, OBJECT_LOCK_CONFIG,
    },
    utils::{check_valid_bucket_name_strict, serialize},
};
use rustfs_config::{MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE, MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE};
use rustfs_gateway_types::persistence::PersistedVersioningConfiguration;
use rustfs_s3_types::s3_error;
use std::{
    collections::HashSet,
    io::{Cursor, Write},
};
use zip::{ZipWriter, write::SimpleFileOptions};

pub(in crate::admin::handlers) struct CreateBucketMetadataExportV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    buckets: Vec<String>,
}

impl Selection {
    fn validate(&self) -> S3Result<()> {
        let mut seen = HashSet::new();
        if !(1..=source::MAX_BUCKETS).contains(&self.buckets.len())
            || self.buckets.iter().any(|name| {
                check_valid_bucket_name_strict(name).is_err()
                    || BucketMetadata::is_canonical_vector_storage_bucket_id(name)
                    || !seen.insert(name)
            })
        {
            return Err(s3_error!(InvalidArgument, "select distinct ordinary buckets"));
        }
        Ok(())
    }
}

/// The disk decoder already validated each raw XML member. A missing parsed
/// value for a nonempty member means that the backup cannot be restored.
fn restorable(row: &BucketMetadata, config: &str, raw: Vec<u8>) -> S3Result<Vec<u8>> {
    let encoded = match config {
        BUCKET_POLICY_CONFIG => serde_json::to_vec(row.policy_config.as_ref().ok_or_else(unavailable)?),
        BUCKET_QUOTA_CONFIG_FILE => serde_json::to_vec(row.quota_config.as_ref().ok_or_else(unavailable)?),
        BUCKET_TARGETS_FILE => serde_json::to_vec(
            &row.bucket_target_config
                .as_ref()
                .ok_or_else(unavailable)?
                .redacted_credentials(),
        ),
        BUCKET_NOTIFICATION_CONFIG if row.notification_config.is_some() => return Ok(raw),
        BUCKET_LIFECYCLE_CONFIG if row.lifecycle_config.is_some() => return Ok(raw),
        BUCKET_SSECONFIG if row.sse_config.is_some() => return Ok(raw),
        BUCKET_TAGGING_CONFIG if row.tagging_config.is_some() => return Ok(raw),
        BUCKET_VERSIONING_CONFIG if row.versioning_config.is_some() => return Ok(raw),
        OBJECT_LOCK_CONFIG if row.object_lock_config.is_some() => return Ok(raw),
        BUCKET_REPLICATION_CONFIG if row.replication_config.is_some() => return Ok(raw),
        _ => return Err(unavailable()),
    };
    encoded.map_err(|_| unavailable())
}

#[derive(Default)]
struct Archive {
    members: Vec<(String, Vec<u8>)>,
    expanded: u64,
}

impl Archive {
    fn add(&mut self, row: &BucketMetadata) -> S3Result<()> {
        let files = imported_configs_to_persist(row);
        if row.versioning_config_xml.is_empty() {
            // The legacy exporter emits the default versioning document too,
            // so a newly created bucket still has a restorable entry.
            let default = PersistedVersioningConfiguration::default();
            if row.versioning_config.as_ref().is_some_and(|v| *v != default) {
                return Err(unavailable());
            }
            let bytes = serialize(&default).map_err(|_| unavailable())?;
            self.append(&row.name, BUCKET_VERSIONING_CONFIG, bytes)?;
        }
        for (file, raw) in files {
            self.append(&row.name, file, restorable(row, file, raw)?)?;
        }
        Ok(())
    }

    fn append(&mut self, bucket: &str, file: &str, bytes: Vec<u8>) -> S3Result<()> {
        let size = bytes.len() as u64;
        self.expanded = self.expanded.saturating_add(size);
        if self.expanded > MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE || size > MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE {
            return Err(s3_error!(EntityTooLarge, "bucket metadata exceeds the import budget"));
        }
        self.members.push((format!("{bucket}/{file}"), bytes));
        Ok(())
    }

    fn finish(self) -> S3Result<Vec<u8>> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        for (name, data) in self.members {
            writer
                .start_file(name, SimpleFileOptions::default())
                .map_err(|_| unavailable())?;
            writer.write_all(&data).map_err(|_| unavailable())?;
        }
        Ok(writer.finish().map_err(|_| unavailable())?.into_inner())
    }
}

#[async_trait::async_trait]
impl Operation for CreateBucketMetadataExportV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = Caller::authenticate(&mut req, Purpose::BucketMetadata).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let selection: Selection = read_json_body_with_validated_query(&mut req, 128 * 1024).await?;
        selection.validate()?;
        for bucket in &selection.buckets {
            Purpose::BucketMetadata.authorize(&req, bucket).await?;
        }
        if let Some(saved) = caller.read(id).await? {
            caller.reauthorize(&mut req, &saved.source).await?;
            let Source::BucketMetadata { buckets } = &saved.source else {
                return Err(unavailable());
            };
            if !buckets.iter().map(|(name, _)| name).eq(selection.buckets.iter()) {
                return Err(request_id_reused());
            }
            return saved.operation(id);
        }
        let mut archive = Archive::default();
        let mut buckets = Vec::with_capacity(selection.buckets.len());
        for bucket in selection.buckets {
            let row = caller
                .store
                .get_bucket_metadata_from_disk(&bucket)
                .await
                .map_err(|error| match error {
                    StorageError::ConfigNotFound | StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
                    _ => unavailable(),
                })?;
            if row.name != bucket || row.bucket_incarnation_id.is_nil() {
                return Err(unavailable());
            }
            buckets.push((bucket, row.bucket_incarnation_id));
            archive.add(&row)?;
        }
        let zip = tokio::task::spawn_blocking(move || archive.finish())
            .await
            .map_err(|_| unavailable())??;
        publish(&caller, &mut req, id, Source::BucketMetadata { buckets }, zip).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::io::Read;

    #[test]
    fn metadata_selection_is_an_explicit_unique_bounded_set() {
        for invalid in [
            json!([]),
            json!(["alpha", "alpha"]),
            json!(["*"]),
            json!(["rustfs-v-0123456789abcdef0123456789abcdef"]),
        ] {
            let input: Selection = serde_json::from_value(json!({"buckets":invalid})).expect("selection");
            assert!(input.validate().is_err());
        }
        let mut input = Selection {
            buckets: (0..source::MAX_BUCKETS).map(|n| format!("b{n:062}")).collect(),
        };
        input.validate().expect("maximum");
        input.buckets.push("extra".into());
        assert!(input.validate().is_err());
    }

    #[test]
    fn metadata_archive_uses_original_xml_and_never_contains_target_secrets() {
        let mut row = BucketMetadata::new("archive-source");
        row.bucket_targets_config_json = serde_json::to_vec(&json!({"targets":[{
            "credentials":{"accessKey":"public-id","secretKey":"private-fixture","session_token":"token-fixture"}
        }]}))
        .expect("fixture");
        row.bucket_target_config = Some(serde_json::from_slice(&row.bucket_targets_config_json).expect("targets"));
        let tags = br#"<Tagging><TagSet><Tag><Key>stage</Key><Value>dev</Value></Tag></TagSet></Tagging>"#;
        row.tagging_config_xml = tags.to_vec();
        assert!(Archive::default().add(&row).is_err(), "undecodable configuration must fail the export");
        row.tagging_config = Some(crate::admin::storage_api::bucket::utils::deserialize(tags).expect("tags"));
        let mut archive = Archive::default();
        archive.add(&row).expect("selected entries");
        let mut zip = zip::ZipArchive::new(Cursor::new(archive.finish().expect("ZIP"))).expect("read ZIP");
        let mut value = String::new();
        zip.by_name(&format!("archive-source/{BUCKET_TARGETS_FILE}"))
            .expect("targets")
            .read_to_string(&mut value)
            .expect("target JSON");
        assert!(value.contains("public-id"));
        assert!(!value.contains("private-fixture") && !value.contains("token-fixture"));
        let mut xml = Vec::new();
        zip.by_name(&format!("archive-source/{BUCKET_TAGGING_CONFIG}"))
            .expect("tags")
            .read_to_end(&mut xml)
            .expect("XML");
        assert_eq!(xml, tags);
        assert!(zip.by_name(&format!("archive-source/{BUCKET_VERSIONING_CONFIG}")).is_ok());
    }

    #[test]
    fn metadata_archive_never_exceeds_the_importers_member_or_total_budget() {
        let mut archive = Archive::default();
        assert!(
            archive
                .append("alpha", "file", vec![0; MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE as usize + 1])
                .is_err()
        );
        archive.expanded = MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE;
        assert!(archive.append("bravo", "file", vec![1]).is_err());
        assert!(archive.members.is_empty());
    }

    proptest! {
        #[test]
        fn metadata_archive_rejects_invalid_selectors_and_unrecognized_fields(name in "target[/ *?][a-z]+",field in "x[a-z]{0,12}") {
            let invalid=Selection {buckets:vec![name]};
            prop_assert!(invalid.validate().is_err());
            let mut input=json!({"buckets":["alpha"]});
            input[field]=json!(true);
            prop_assert!(serde_json::from_value::<Selection>(input).is_err());
        }
    }
}
