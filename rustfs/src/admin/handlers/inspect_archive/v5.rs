// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Restrict the existing encrypted archive format to the selected generations.
// Never summarize or hash a whole xl.meta file for a version-scoped request.

use super::*;
use crate::storage::storage_api::ECStore;
use rustfs_s3_types::s3_error;
use time::OffsetDateTime;
use uuid::Uuid;

pub(in crate::admin) fn dependency_disabled(disabled: &[String]) -> bool {
    disabled.iter().any(|name| {
        matches!(
            name.as_str(),
            "CreateUpload" | "WriteUpload" | "GetUpload" | "DeleteUpload" | "GetOperation" | "GetArtifact" | "DownloadArtifact"
        )
    })
}

pub(in crate::admin::handlers) struct Selection {
    pub bucket: String,
    pub object: String,
    pub version: Option<Uuid>,
    pub data_dir: Option<Uuid>,
    pub modified: OffsetDateTime,
}

fn unavailable() -> rustfs_s3_types::S3Error {
    s3_error!(ServiceUnavailable, "selected inspection metadata unavailable")
}

fn selected_metadata(index: usize, bytes: &[u8], selected: &Selection) -> Option<DriveMetadataArtifact> {
    if bytes.len() > MAX_METADATA_BYTES_PER_DRIVE {
        return None;
    }
    let mut parsed = FileMeta::load(bytes).ok()?;
    parsed.versions.retain(|item| {
        matches!(item.header.version_type, VersionType::Object | VersionType::Legacy)
            && item.header.version_id.filter(|id| !id.is_nil()) == selected.version
            && item.header.mod_time == Some(selected.modified)
    });
    let [version] = parsed.versions.as_slice() else { return None };
    let decoded = version.parse_version_meta().ok()?;
    if decoded.get_version_id().filter(|id| !id.is_nil()) != selected.version
        || decoded.get_mod_time() != Some(selected.modified)
        || decoded.get_data_dir().filter(|id| !id.is_nil()) != selected.data_dir
        || decoded.version_type != version.header.version_type
    {
        return None;
    }
    let format = FileMeta::read_format_versions(bytes)
        .ok()
        .map(|(major, minor, header_version, metadata_version)| XlFormatSummary {
            major,
            minor,
            header_version,
            metadata_version,
        });
    Some(summarize_versions(index, version.meta.len(), sha256_hex(&version.meta), format, &parsed))
}

async fn collect(store: &ECStore, selection: Selection) -> S3Result<Vec<DriveMetadataArtifact>> {
    let context = store.weak_instance_ctx().upgrade().ok_or_else(unavailable)?;
    let disks = context.local_disk_inventory().await;
    let selected = std::sync::Arc::new(selection);
    let mut artifacts: Vec<_> = futures::stream::iter(disks.into_iter().enumerate())
        .map(|(index, disk)| {
            let selected = selected.clone();
            async move {
                let Some(disk) = disk else { return unavailable_artifact(index, "metadata_unavailable") };
                let Ok(raw) = disk.read_xl(&selected.bucket, &selected.object, false).await else {
                    return unavailable_artifact(index, "metadata_unavailable");
                };
                tokio::task::spawn_blocking(move || selected_metadata(index, &raw.buf, &selected))
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| unavailable_artifact(index, "metadata_unavailable"))
            }
        })
        .buffer_unordered(DRIVE_READ_CONCURRENCY)
        .collect()
        .await;
    if !artifacts.iter().any(|row| row.status == "ok") {
        return Err(unavailable());
    }
    artifacts.sort_by_key(|row| row.drive_index);
    Ok(artifacts)
}

async fn write_targets(writer: tokio::io::DuplexStream, mut targets: Vec<Vec<DriveMetadataArtifact>>) -> io::Result<()> {
    if targets.len() == 1 {
        return write_tar_archive(writer, targets.remove(0)).await;
    }
    let paths: Vec<String> = targets
        .iter()
        .enumerate()
        .flat_map(|(index, drives)| {
            drives
                .iter()
                .map(move |drive| format!("targets/{index:04}/drives/{:04}.json", drive.drive_index))
        })
        .collect();
    let manifest = serde_json::json!({
        "archive_version":INSPECT_ARCHIVE_VERSION, "drive_count":targets.first().map_or(0,Vec::len),
        "target_count":targets.len(),"artifact_paths":paths,"target_identifiers_included":false,
        "raw_object_data_included":false,"raw_metadata_included":false,
    });
    let mut archive = tokio_tar::Builder::new(writer);
    append_json_entry(&mut archive, "manifest.json", &manifest).await?;
    for (path, artifact) in paths.iter().zip(targets.into_iter().flatten()) {
        append_json_entry(&mut archive, path, &artifact).await?;
    }
    archive.finish().await
}

async fn encode(targets: Vec<Vec<DriveMetadataArtifact>>, key: PublicKey, deadline: tokio::time::Instant) -> io::Result<Vec<u8>> {
    let (reader, writer) = tokio::io::duplex(ARCHIVE_CHUNK_SIZE);
    let (tx, mut rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
    let (completion, result) = oneshot::channel();
    let producer = async move {
        completion
            .send(write_targets(writer, targets).await)
            .map_err(|_| io::Error::other("inspection stream closed"))
    };
    let stream = encrypt_archive_stream(reader, result, key, deadline, tx);
    let collector = async move {
        let mut body = Vec::new();
        while let Some(frame) = rx.recv().await {
            let frame = frame.map_err(io::Error::other)?;
            if body.len().saturating_add(frame.len()) > INSPECT_ARCHIVE_MAX_BYTES {
                return Err(io::Error::other("inspection archive too large"));
            }
            body.extend_from_slice(&frame);
        }
        Ok(body)
    };
    // Publish only after the original authenticated final record was emitted.
    let (_, _, body) = tokio::try_join!(producer, stream, collector)?;
    Ok(body)
}

pub(in crate::admin::handlers) async fn build(
    store: &ECStore,
    selections: Vec<Selection>,
    key: &[u8],
    deadline: tokio::time::Instant,
) -> S3Result<Vec<u8>> {
    let key = parse_public_key(std::str::from_utf8(key).map_err(|_| s3_error!(InvalidArgument))?)?;
    let mut targets = Vec::with_capacity(selections.len());
    for selected in selections {
        targets.push(collect(store, selected).await?);
    }
    encode(targets, key, deadline).await.map_err(|_| unavailable())
}

#[cfg(test)]
mod tests {
    use super::super::tests::{decode_hex_fixture, decrypt_stream, test_keypair};
    use super::*;

    fn versioned() -> Vec<u8> {
        decode_hex_fixture(include_str!(
            "../../../../../crates/filemeta/tests/fixtures/minio/object_versioned_txt.xlmeta.hex"
        ))
    }

    fn selection(bytes: &[u8]) -> Selection {
        let parsed = FileMeta::load(bytes).expect("versioned fixture");
        assert!(parsed.versions.len() > 1);
        let item = parsed
            .versions
            .iter()
            .find(|entry| entry.header.version_type == VersionType::Object)
            .unwrap();
        Selection {
            bucket: "diagnostic-private-bucket".into(),
            object: "private-key-name".into(),
            version: item.header.version_id.filter(|id| !id.is_nil()),
            modified: item.header.mod_time.unwrap(),
            data_dir: item.parse_version_meta().unwrap().get_data_dir().filter(|id| !id.is_nil()),
        }
    }

    #[test]
    fn inspection_archive_never_hashes_another_version_or_the_whole_metadata_file() {
        let bytes = versioned();
        let mut selected = selection(&bytes);
        let result = selected_metadata(0, &bytes, &selected).unwrap();
        assert_eq!(result.version_count, Some(1));
        assert_eq!(result.object_versions, Some(1));
        assert_eq!(result.delete_markers, Some(0));
        assert!(result.metadata_bytes.unwrap() < bytes.len());
        assert_ne!(result.metadata_sha256, Some(sha256_hex(&bytes)));
        let data = selected.data_dir;
        selected.data_dir = Some(Uuid::new_v4());
        assert!(selected_metadata(0, &bytes, &selected).is_none());
        selected.data_dir = data;
        selected.version = Some(Uuid::new_v4());
        assert!(selected_metadata(0, &bytes, &selected).is_none());
        assert!(selected_metadata(0, b"broken", &selected).is_none());
    }

    #[tokio::test]
    async fn inspection_archive_uses_authenticated_v4_framing_and_only_ordinal_paths() {
        let bytes = versioned();
        let selected = selection(&bytes);
        let result = selected_metadata(0, &bytes, &selected).unwrap();
        let (private, public, _) = test_keypair();
        let encrypted = encode(
            vec![vec![result.clone()], vec![result]],
            public,
            tokio::time::Instant::now() + INSPECT_ARCHIVE_MAX_DURATION,
        )
        .await
        .unwrap();
        assert!(encrypted.starts_with(FORMAT_MAGIC));
        let bytes = decrypt_stream(&private, &encrypted).unwrap();
        let tar = String::from_utf8_lossy(&bytes);
        assert!(tar.contains("targets/0000/drives/0000.json") && tar.contains("targets/0001/drives/0000.json"));
        assert!(!tar.contains(&selected.bucket) && !tar.contains(&selected.object) && !tar.contains("PRIVATE KEY"));
        assert!(!tar.contains("xl.meta") && !tar.contains(&selected.version.unwrap().to_string()));
        assert!(decrypt_stream(&private, &encrypted[..encrypted.len() - 1]).is_err());
    }
}
