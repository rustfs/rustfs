// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::harness::{DistCluster, DistLayout, TestResult, enable_versioning, get_object_bytes, put_object, unique_bucket};
use crate::common::init_logging;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};

#[tokio::test]
async fn four_node_explicit_delete_marker_batch_is_immediately_visible() -> TestResult {
    init_logging();
    let dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("explicit-marker-batch");
    crate::delete_objects_versioning_test::assert_explicit_marker_batch_cleanup(&dist.clients()?, &bucket).await
}

#[tokio::test]
async fn four_node_four_drive_versioning_put_list_get_delete_marker() -> TestResult {
    init_logging();
    let dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("version");
    dist.create_bucket(&bucket).await?;
    let writer = dist.client(0)?;
    let reader = dist.client(3)?;
    enable_versioning(&writer, &bucket).await?;

    let key = "versioned.txt";
    let v1_id = writer
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(b"v1".to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("v1 PUT omitted version ID")?
        .to_string();
    let v2_id = writer
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(b"v2".to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("v2 PUT omitted version ID")?
        .to_string();

    let versions = reader.list_object_versions().bucket(&bucket).prefix(key).send().await?;
    let matching_versions: Vec<_> = versions
        .versions()
        .iter()
        .filter(|version| version.key() == Some(key))
        .collect();
    assert_eq!(matching_versions.len(), 2, "fresh key must have exactly two versions: {versions:?}");
    assert!(versions.delete_markers().is_empty(), "fresh key unexpectedly has a delete marker");
    assert!(
        matching_versions
            .iter()
            .any(|version| version.version_id() == Some(v1_id.as_str()) && version.is_latest() != Some(true)),
        "v1 was not the historical version: {versions:?}"
    );
    assert!(
        matching_versions
            .iter()
            .any(|version| version.version_id() == Some(v2_id.as_str()) && version.is_latest() == Some(true)),
        "v2 was not the latest version: {versions:?}"
    );

    let latest = get_object_bytes(&reader, &bucket, key).await?;
    assert_eq!(latest, b"v2");

    let older = reader.get_object().bucket(&bucket).key(key).version_id(&v1_id).send().await?;
    let older_body = older.body.collect().await?.into_bytes();
    assert_eq!(older_body.as_ref(), b"v1");

    let deleted = writer.delete_object().bucket(&bucket).key(key).send().await?;
    assert_eq!(deleted.delete_marker(), Some(true));
    let marker_id = deleted.version_id().ok_or("DeleteObject omitted delete-marker version ID")?;
    let after_delete = reader.list_object_versions().bucket(&bucket).prefix(key).send().await?;
    let matching_markers: Vec<_> = after_delete
        .delete_markers()
        .iter()
        .filter(|marker| marker.key() == Some(key))
        .collect();
    assert_eq!(
        matching_markers.len(),
        1,
        "delete marker missing or duplicated after current-version delete: {after_delete:?}"
    );
    assert!(
        matching_markers[0].version_id() == Some(marker_id) && matching_markers[0].is_latest() == Some(true),
        "DeleteObject response and ListObjectVersions disagree about the marker: {after_delete:?}"
    );

    let latest_after_delete = reader.get_object().bucket(&bucket).key(key).send().await;
    match latest_after_delete {
        Ok(_) => return Err("current version should be a delete marker".into()),
        Err(error)
            if error
                .as_service_error()
                .and_then(ProvideErrorMetadata::code)
                .is_some_and(|code| code == "NoSuchKey" || code == "NotFound") => {}
        Err(error) => return Err(error.into()),
    }

    let restored = reader.get_object().bucket(&bucket).key(key).version_id(&v1_id).send().await?;
    let restored_body = restored.body.collect().await?.into_bytes();
    assert_eq!(restored_body.as_ref(), b"v1");

    writer
        .delete_object()
        .bucket(&bucket)
        .key(key)
        .version_id(marker_id)
        .send()
        .await?;
    assert_eq!(get_object_bytes(&reader, &bucket, key).await?, b"v2");
    Ok(())
}

#[tokio::test]
async fn four_node_versioning_suspension_keeps_one_null_version_and_history() -> TestResult {
    init_logging();
    let dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("suspend");
    dist.create_bucket(&bucket).await?;
    let writer = dist.client(0)?;
    let reader = dist.client(3)?;
    enable_versioning(&writer, &bucket).await?;

    let key = "suspended.txt";
    let original = writer
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(b"enabled-history".to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("enabled PUT omitted version ID")?
        .to_string();
    writer
        .put_bucket_versioning()
        .bucket(&bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Suspended)
                .build(),
        )
        .send()
        .await?;

    put_object(&writer, &bucket, key, b"null-one".to_vec()).await?;
    put_object(&writer, &bucket, key, b"null-two".to_vec()).await?;
    assert_eq!(get_object_bytes(&reader, &bucket, key).await?, b"null-two");

    let versions = reader.list_object_versions().bucket(&bucket).prefix(key).send().await?;
    let matching: Vec<_> = versions
        .versions()
        .iter()
        .filter(|version| version.key() == Some(key))
        .collect();
    assert!(matching.iter().any(|version| version.version_id() == Some(original.as_str())));
    let null_version_count = matching
        .iter()
        .filter(|version| {
            matches!(
                version.version_id(),
                None | Some("") | Some("null") | Some("00000000-0000-0000-0000-000000000000")
            )
        })
        .count();
    assert_eq!(null_version_count, 1, "suspended overwrites must keep one null version: {versions:?}");

    let historical = reader
        .get_object()
        .bucket(&bucket)
        .key(key)
        .version_id(&original)
        .send()
        .await?;
    assert_eq!(historical.body.collect().await?.into_bytes().as_ref(), b"enabled-history");
    Ok(())
}

#[tokio::test]
async fn four_node_versioned_tagged_get_preserves_tagging_count_after_cluster_restart() -> TestResult {
    init_logging();
    let mut dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("version-tag-restart");
    dist.create_bucket(&bucket).await?;
    let writer = dist.client(0)?;
    enable_versioning(&writer, &bucket).await?;

    let key = "tagged/report.bin";
    let v1_body = b"version-1-tagged-payload";
    let v2_body = b"version-2-tagged-payload";

    let v1_id = writer
        .put_object()
        .bucket(&bucket)
        .key(key)
        .tagging("env=prod&tier=gold")
        .body(v1_body.to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("tagged v1 PUT omitted version ID")?
        .to_string();

    let v2_id = writer
        .put_object()
        .bucket(&bucket)
        .key(key)
        .tagging("env=staging")
        .body(v2_body.to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("tagged v2 PUT omitted version ID")?
        .to_string();

    // Verify pre-restart tagging counts on a peer node.
    let peer = dist.client(3)?;
    let pre_v1 = peer.get_object().bucket(&bucket).key(key).version_id(&v1_id).send().await?;
    assert_eq!(pre_v1.tag_count(), Some(2), "pre-restart v1 GET must report tag_count=2");
    assert_eq!(pre_v1.body.collect().await?.into_bytes().as_ref(), v1_body);

    let pre_v2 = peer.get_object().bucket(&bucket).key(key).version_id(&v2_id).send().await?;
    assert_eq!(pre_v2.tag_count(), Some(1), "pre-restart v2 GET must report tag_count=1");
    assert_eq!(pre_v2.body.collect().await?.into_bytes().as_ref(), v2_body);

    // Full graceful cluster restart clears every node's in-memory caches.
    dist.restart_current_binary_gracefully().await?;

    // Every node endpoint must preserve exact x-amz-tagging-count on versioned GET/HEAD after restart.
    for (node_idx, client) in dist.clients()?.iter().enumerate() {
        let get_v1 = client.get_object().bucket(&bucket).key(key).version_id(&v1_id).send().await?;
        assert_eq!(
            get_v1.tag_count(),
            Some(2),
            "node {node_idx}: post-restart versioned GET v1 must preserve tag_count=2"
        );
        assert_eq!(get_v1.body.collect().await?.into_bytes().as_ref(), v1_body);

        let head_v1 = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .version_id(&v1_id)
            .send()
            .await?;
        assert_eq!(
            head_v1.tag_count(),
            Some(2),
            "node {node_idx}: post-restart versioned HEAD v1 must preserve tag_count=2"
        );

        let get_v2 = client.get_object().bucket(&bucket).key(key).version_id(&v2_id).send().await?;
        assert_eq!(
            get_v2.tag_count(),
            Some(1),
            "node {node_idx}: post-restart versioned GET v2 must preserve tag_count=1"
        );
        assert_eq!(get_v2.body.collect().await?.into_bytes().as_ref(), v2_body);

        let head_v2 = client
            .head_object()
            .bucket(&bucket)
            .key(key)
            .version_id(&v2_id)
            .send()
            .await?;
        assert_eq!(
            head_v2.tag_count(),
            Some(1),
            "node {node_idx}: post-restart versioned HEAD v2 must preserve tag_count=1"
        );

        let latest = client.get_object().bucket(&bucket).key(key).send().await?;
        assert_eq!(
            latest.tag_count(),
            Some(1),
            "node {node_idx}: post-restart latest GET must preserve tag_count=1"
        );
        assert_eq!(latest.version_id(), Some(v2_id.as_str()));
        assert_eq!(latest.body.collect().await?.into_bytes().as_ref(), v2_body);

        let tags_v1 = client
            .get_object_tagging()
            .bucket(&bucket)
            .key(key)
            .version_id(&v1_id)
            .send()
            .await?;
        let mut pairs_v1: Vec<_> = tags_v1
            .tag_set()
            .iter()
            .map(|t| (t.key().to_string(), t.value().to_string()))
            .collect();
        pairs_v1.sort();
        assert_eq!(
            pairs_v1,
            vec![
                ("env".to_string(), "prod".to_string()),
                ("tier".to_string(), "gold".to_string()),
            ],
            "node {node_idx}: post-restart GetObjectTagging v1 mismatch"
        );
    }

    Ok(())
}

#[tokio::test]
async fn four_node_s3c_1307_bulk_delete_128_keys_deadline_suspended_null_and_restart_inventory() -> TestResult {
    use aws_sdk_s3::Client;
    use aws_sdk_s3::config::retry::RetryConfig;
    use aws_sdk_s3::types::{Delete, ObjectIdentifier};
    use futures::stream::{self, StreamExt, TryStreamExt};
    use std::collections::BTreeSet;
    use std::time::Duration;
    use tokio::time::timeout;

    fn mixed_batch_keys(prefix: &str, count: usize) -> Vec<String> {
        (0..count)
            .map(|i| match i % 5 {
                0 => format!("{prefix}/lower-{i:03}.txt"),
                1 => format!("{prefix}/UPPER/Case-{i:03}.BIN"),
                2 => format!("{prefix}/utf8/日本語-données-{i:03}.dat"),
                3 => format!("{prefix}/Dir-{i:03}/"),
                _ => format!("{prefix}/Space Key + ({i:03}).txt"),
            })
            .collect()
    }

    async fn list_all_current_keys(client: &Client, bucket: &str) -> TestResult<Vec<String>> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut req = client.list_objects_v2().bucket(bucket);
            if let Some(ref cont) = token {
                req = req.continuation_token(cont);
            }
            let page = req.send().await?;
            for obj in page.contents() {
                if let Some(key) = obj.key() {
                    keys.push(key.to_string());
                }
            }
            if page.is_truncated().unwrap_or(false) {
                token = page.next_continuation_token().map(str::to_string);
            } else {
                break;
            }
        }
        keys.sort();
        Ok(keys)
    }

    #[derive(Debug, Eq, PartialEq, Ord, PartialOrd)]
    struct VersionEntry {
        key: String,
        version_id: String,
        is_latest: bool,
        is_delete_marker: bool,
    }

    async fn list_all_versions_inventory(client: &Client, bucket: &str) -> TestResult<Vec<VersionEntry>> {
        let mut entries = Vec::new();
        let mut key_marker: Option<String> = None;
        let mut version_id_marker: Option<String> = None;
        loop {
            let mut req = client.list_object_versions().bucket(bucket);
            if let Some(ref km) = key_marker {
                req = req.key_marker(km);
            }
            if let Some(ref vm) = version_id_marker {
                req = req.version_id_marker(vm);
            }
            let page = req.send().await?;
            for v in page.versions() {
                entries.push(VersionEntry {
                    key: v.key().unwrap_or_default().to_string(),
                    version_id: v.version_id().unwrap_or("null").to_string(),
                    is_latest: v.is_latest().unwrap_or(false),
                    is_delete_marker: false,
                });
            }
            for m in page.delete_markers() {
                entries.push(VersionEntry {
                    key: m.key().unwrap_or_default().to_string(),
                    version_id: m.version_id().unwrap_or("null").to_string(),
                    is_latest: m.is_latest().unwrap_or(false),
                    is_delete_marker: true,
                });
            }
            if page.is_truncated().unwrap_or(false) {
                key_marker = page.next_key_marker().map(str::to_string);
                version_id_marker = page.next_version_id_marker().map(str::to_string);
            } else {
                break;
            }
        }
        entries.sort();
        Ok(entries)
    }

    init_logging();
    let mut dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("s3c1307-bulk");
    dist.create_bucket(&bucket).await?;
    let writer = dist.client(0)?;
    enable_versioning(&writer, &bucket).await?;

    // Seed a survivor object outside every deleted batch so inventory checks verify live objects too.
    let survivor_key = "Survivor/日本語-keep.txt";
    let survivor_body = b"must-survive-all-bulk-deletes-and-restart".to_vec();
    put_object(&writer, &bucket, survivor_key, survivor_body.clone()).await?;

    let deadline = Duration::from_secs(10);

    // 1. 32-key & 128-key S3C-1307 bulk delete batches mixing ASCII, UPPERCASE, UTF-8, spaces, and `dir/`.
    for (batch_prefix, count) in [("batch32", 32usize), ("batch128", 128usize)] {
        let keys = mixed_batch_keys(batch_prefix, count);
        stream::iter(keys.iter().cloned().enumerate())
            .map(|(idx, key)| {
                let client = writer.clone();
                let bucket = bucket.clone();
                async move {
                    let body = if key.ends_with('/') {
                        Vec::new()
                    } else {
                        format!("payload-{batch_prefix}-{idx}").into_bytes()
                    };
                    client.put_object().bucket(&bucket).key(&key).body(body.into()).send().await?;
                    Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;

        let objects: Vec<ObjectIdentifier> = keys
            .iter()
            .map(|k| ObjectIdentifier::builder().key(k).build())
            .collect::<Result<Vec<_>, _>>()?;
        let deleter = Client::from_conf(
            dist.client(1)?
                .config()
                .to_builder()
                .retry_config(RetryConfig::standard().with_max_attempts(1))
                .build(),
        );
        let resp = timeout(
            deadline,
            deleter
                .delete_objects()
                .bucket(&bucket)
                .delete(Delete::builder().set_objects(Some(objects)).build()?)
                .send(),
        )
        .await
        .map_err(|_| format!("S3C-1307 {count}-key DeleteObjects exceeded {deadline:?} deadline"))??;

        assert!(
            resp.errors().is_empty(),
            "{batch_prefix}: DeleteObjects returned unexpected errors: {:?}",
            resp.errors()
        );
        assert_eq!(resp.deleted().len(), count, "{batch_prefix}: every requested key must report Deleted");
        for deleted in resp.deleted() {
            let key = deleted.key().ok_or("Deleted entry missing key")?;
            if key.ends_with('/') {
                assert_eq!(
                    deleted.delete_marker(),
                    None,
                    "{batch_prefix}: dir/ key {key} must purge synthetic null without delete marker"
                );
                assert_eq!(deleted.version_id(), None);
            } else {
                assert_eq!(
                    deleted.delete_marker(),
                    Some(true),
                    "{batch_prefix}: regular key {key} must create a delete marker"
                );
                let marker_id = deleted
                    .delete_marker_version_id()
                    .ok_or("regular key missing delete_marker_version_id")?;
                assert!(
                    !uuid::Uuid::parse_str(marker_id)?.is_nil(),
                    "{batch_prefix}: enabled versioning must assign a non-nil UUID marker"
                );
            }
        }
    }

    // 2. 16x repeated hot-key versionless bulk delete + explicit v1 removal reconciled across all 4 endpoints.
    let hotkey = "HotKey/日本語/Repeated-16x.bin";
    let hot_v1 = writer
        .put_object()
        .bucket(&bucket)
        .key(hotkey)
        .body(b"hotkey-version-1".to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("hot_v1 omitted version_id")?
        .to_string();
    let hot_v2 = writer
        .put_object()
        .bucket(&bucket)
        .key(hotkey)
        .body(b"hotkey-version-2".to_vec().into())
        .send()
        .await?
        .version_id()
        .ok_or("hot_v2 omitted version_id")?
        .to_string();

    let mut hot_batch = Vec::with_capacity(17);
    for _ in 0..16 {
        hot_batch.push(ObjectIdentifier::builder().key(hotkey).build()?);
    }
    hot_batch.push(ObjectIdentifier::builder().key(hotkey).version_id(&hot_v1).build()?);

    let hot_resp = timeout(
        deadline,
        dist.client(2)?
            .delete_objects()
            .bucket(&bucket)
            .delete(Delete::builder().set_objects(Some(hot_batch)).build()?)
            .send(),
    )
    .await
    .map_err(|_| "16x hot-key DeleteObjects exceeded deadline")??;
    assert!(
        hot_resp.errors().is_empty(),
        "16x hot-key bulk delete returned errors: {:?}",
        hot_resp.errors()
    );
    assert_eq!(hot_resp.deleted().len(), 17);

    let mut marker_ids = BTreeSet::new();
    let mut versionless_count = 0usize;
    let mut explicit_v1_count = 0usize;
    for entry in hot_resp.deleted() {
        assert_eq!(entry.key(), Some(hotkey));
        if entry.version_id() == Some(hot_v1.as_str()) {
            explicit_v1_count += 1;
        } else {
            versionless_count += 1;
            assert_eq!(entry.delete_marker(), Some(true));
            let mid = entry
                .delete_marker_version_id()
                .ok_or("versionless hot-key row omitted delete_marker_version_id")?;
            assert!(!uuid::Uuid::parse_str(mid)?.is_nil());
            marker_ids.insert(mid.to_string());
        }
    }
    assert_eq!(versionless_count, 16);
    assert_eq!(explicit_v1_count, 1);
    assert_eq!(
        marker_ids.len(),
        1,
        "all 16 repeated versionless hot-key slots must echo one single committed marker ID, got: {marker_ids:?}"
    );
    let canonical_marker_id = marker_ids.into_iter().next().expect("single marker id");

    for (node_idx, client) in dist.clients()?.iter().enumerate() {
        let listed = client.list_object_versions().bucket(&bucket).prefix(hotkey).send().await?;
        let markers: Vec<_> = listed.delete_markers().iter().filter(|m| m.key() == Some(hotkey)).collect();
        assert_eq!(
            markers.len(),
            1,
            "node {node_idx}: 16x repeated hot-key bulk delete must persist exactly 1 delete marker: {listed:?}"
        );
        assert_eq!(markers[0].version_id(), Some(canonical_marker_id.as_str()));
        assert_eq!(markers[0].is_latest(), Some(true));

        let live_versions: Vec<_> = listed.versions().iter().filter(|v| v.key() == Some(hotkey)).collect();
        assert_eq!(
            live_versions.len(),
            1,
            "node {node_idx}: v1 must be purged and only v2 must survive: {listed:?}"
        );
        assert_eq!(live_versions[0].version_id(), Some(hot_v2.as_str()));
        assert_eq!(live_versions[0].is_latest(), Some(false));

        let v2_read = client
            .get_object()
            .bucket(&bucket)
            .key(hotkey)
            .version_id(&hot_v2)
            .send()
            .await?;
        assert_eq!(v2_read.body.collect().await?.into_bytes().as_ref(), b"hotkey-version-2");
    }

    // 3. Suspended versioning: older null delete marker replacement without duplicating null entries.
    writer
        .put_bucket_versioning()
        .bucket(&bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Suspended)
                .build(),
        )
        .send()
        .await?;

    let suspended_key = "Suspended/Null-Replace.txt";
    put_object(&writer, &bucket, suspended_key, b"suspended-null-data".to_vec()).await?;
    let first_null_del = writer.delete_object().bucket(&bucket).key(suspended_key).send().await?;
    assert_eq!(first_null_del.delete_marker(), Some(true));
    assert_eq!(first_null_del.version_id(), Some("null"));

    let suspended_batch = vec![
        ObjectIdentifier::builder().key(suspended_key).build()?,
        ObjectIdentifier::builder().key(suspended_key).build()?,
    ];
    let suspended_resp = timeout(
        deadline,
        dist.client(3)?
            .delete_objects()
            .bucket(&bucket)
            .delete(Delete::builder().set_objects(Some(suspended_batch)).build()?)
            .send(),
    )
    .await
    .map_err(|_| "Suspended null-marker bulk delete exceeded deadline")??;
    assert!(
        suspended_resp.errors().is_empty(),
        "Suspended bulk delete returned errors: {:?}",
        suspended_resp.errors()
    );
    assert_eq!(suspended_resp.deleted().len(), 2);
    for entry in suspended_resp.deleted() {
        assert_eq!(entry.delete_marker(), Some(true));
        assert_eq!(entry.delete_marker_version_id(), Some("null"));
    }

    for (node_idx, client) in dist.clients()?.iter().enumerate() {
        let listed = client
            .list_object_versions()
            .bucket(&bucket)
            .prefix(suspended_key)
            .send()
            .await?;
        let markers: Vec<_> = listed
            .delete_markers()
            .iter()
            .filter(|m| m.key() == Some(suspended_key))
            .collect();
        assert_eq!(
            markers.len(),
            1,
            "node {node_idx}: Suspended bulk delete must replace older null marker with exactly 1 null marker: {listed:?}"
        );
        assert_eq!(markers[0].version_id(), Some("null"));
        assert_eq!(markers[0].is_latest(), Some(true));
        assert!(
            !listed.versions().iter().any(|v| v.key() == Some(suspended_key)),
            "node {node_idx}: Suspended null data version must stay absent: {listed:?}"
        );
    }

    // 4. Full cluster restart + cross-node inventory equality across all 4 endpoints.
    dist.restart_current_binary_gracefully().await?;

    let clients = dist.clients()?;
    let baseline_current = list_all_current_keys(&clients[0], &bucket).await?;
    let baseline_versions = list_all_versions_inventory(&clients[0], &bucket).await?;
    assert_eq!(
        baseline_current,
        vec![survivor_key.to_string()],
        "only the untouched survivor key must remain visible in current ListObjectsV2"
    );

    for (node_idx, client) in clients.iter().enumerate() {
        let current = list_all_current_keys(client, &bucket).await?;
        let versions = list_all_versions_inventory(client, &bucket).await?;
        assert_eq!(
            current, baseline_current,
            "node {node_idx}: post-restart ListObjectsV2 inventory diverged from node 0"
        );
        assert_eq!(
            versions, baseline_versions,
            "node {node_idx}: post-restart ListObjectVersions inventory diverged from node 0"
        );
        assert_eq!(get_object_bytes(client, &bucket, survivor_key).await?, survivor_body);
        let v2_post = client
            .get_object()
            .bucket(&bucket)
            .key(hotkey)
            .version_id(&hot_v2)
            .send()
            .await?;
        assert_eq!(v2_post.body.collect().await?.into_bytes().as_ref(), b"hotkey-version-2");
    }

    Ok(())
}
