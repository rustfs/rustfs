// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The transport adds no key format. It contains the Local export's original
//! manifest, followed by its sealed payloads in manifest order, without ZIP
//! compression or arbitrary filesystem entries.

use super::{MAX_ARCHIVE_BYTES, invalid, unavailable, validated_bundle_name};
use rustfs_kms::backup::{ArtifactDescriptor, ArtifactKind, BackupManifest, ContentDigest, LOCAL_BUNDLE_MANIFEST_FILE};
use rustfs_s3_types::{S3Result, s3_error};
use std::{
    fs::{self, File},
    io::{Cursor, Read, Write},
    path::{Component, Path},
};
use tempfile::TempDir;
use zip::{CompressionMethod, ZipArchive, ZipWriter, write::SimpleFileOptions};

const MAX_MEMBERS: usize = 4096;
const MAX_MANIFEST: usize = 4 * 1024 * 1024;

pub(super) struct Bundle {
    pub directory: TempDir,
    pub manifest: BackupManifest,
}

fn allowed_member(path: &str, kind: &ArtifactKind) -> bool {
    match kind {
        ArtifactKind::KmsConfig => path == "artifacts/kms-config.json.enc",
        ArtifactKind::MasterKeySalt => path == "artifacts/master-key.salt.enc",
        ArtifactKind::KeyMaterial => path
            .strip_prefix("artifacts/keys/")
            .and_then(|file| file.strip_suffix(".key.enc"))
            .is_some_and(|key| {
                !key.is_empty()
                    && !matches!(key, "." | "..")
                    && !key.contains(['/', '\\', '\0', ':'])
                    && matches!(Path::new(key).components().next(), Some(Component::Normal(_)))
            }),
        _ => false,
    }
}

fn manifest(bytes: &[u8]) -> S3Result<BackupManifest> {
    if bytes.len() > MAX_MANIFEST {
        return Err(invalid());
    }
    let manifest = BackupManifest::decode(bytes).map_err(|_| invalid())?;
    validated_bundle_name(&manifest.backup_id).map_err(|_| invalid())?;
    if manifest.artifacts.len() >= MAX_MEMBERS {
        return Err(invalid());
    }
    let mut remaining = MAX_ARCHIVE_BYTES as u64 - bytes.len() as u64;
    for entry in &manifest.artifacts {
        if !allowed_member(&entry.path, &entry.kind) || entry.len == 0 {
            return Err(invalid());
        }
        remaining = remaining.checked_sub(entry.len).ok_or_else(invalid)?;
    }
    Ok(manifest)
}

fn verify(entry: &ArtifactDescriptor, data: &[u8]) -> S3Result<()> {
    if data.len() as u64 != entry.len || ContentDigest::sha256_of(data) != entry.encrypted_digest {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn encode(path: &Path) -> S3Result<Vec<u8>> {
    let raw = fs::read(path.join(LOCAL_BUNDLE_MANIFEST_FILE)).map_err(|_| unavailable())?;
    let manifest = manifest(&raw)?;
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    writer
        .start_file(LOCAL_BUNDLE_MANIFEST_FILE, options)
        .map_err(|_| unavailable())?;
    writer.write_all(&raw).map_err(|_| unavailable())?;
    for entry in &manifest.artifacts {
        let data = fs::read(path.join(&entry.path)).map_err(|_| unavailable())?;
        verify(entry, &data)?;
        writer.start_file(&entry.path, options).map_err(|_| unavailable())?;
        writer.write_all(&data).map_err(|_| unavailable())?;
    }
    let archive = writer.finish().map_err(|_| unavailable())?.into_inner();
    if archive.len() > MAX_ARCHIVE_BYTES {
        return Err(s3_error!(EntityTooLarge));
    }
    Ok(archive)
}

fn read_member(archive: &mut ZipArchive<Cursor<&[u8]>>, index: usize, name: &str, limit: u64) -> S3Result<Vec<u8>> {
    // Inspect the raw entry before opening any decoder. Never join an
    // upload-controlled ZIP name onto the staging path.
    let entry = archive.by_index_raw(index).map_err(|_| invalid())?;
    if entry.name_raw() != name.as_bytes()
        || !entry.is_file()
        || entry.is_symlink()
        || entry.encrypted()
        || entry.compression() != CompressionMethod::Stored
        || entry.compressed_size() != entry.size()
        || entry.size() > limit
    {
        return Err(invalid());
    }
    drop(entry);
    let mut data = Vec::new();
    archive
        .by_index(index)
        .map_err(|_| invalid())?
        .take(limit + 1)
        .read_to_end(&mut data)
        .map_err(|_| invalid())?;
    if data.len() as u64 > limit {
        return Err(invalid());
    }
    Ok(data)
}

fn write_new(path: &Path, bytes: &[u8]) -> S3Result<()> {
    File::create_new(path)
        .map_err(|_| invalid())?
        .write_all(bytes)
        .map_err(|_| unavailable())
}

// The producer emits a single-disk ZIP32 without a comment. Bound the
// central directory before the ZIP reader allocates its entry index.
fn member_count(bytes: &[u8]) -> S3Result<usize> {
    let end = bytes.last_chunk::<22>().ok_or_else(invalid)?;
    let count = u16::from_le_bytes([end[10], end[11]]) as usize;
    let size = u32::from_le_bytes([end[12], end[13], end[14], end[15]]) as usize;
    let offset = u32::from_le_bytes([end[16], end[17], end[18], end[19]]) as usize;
    if &end[..8] != b"PK\x05\x06\0\0\0\0"
        || end[8..10] != end[10..12]
        || end[20..] != [0, 0]
        || !(2..=MAX_MEMBERS).contains(&count)
        || size > MAX_MANIFEST
        || offset.checked_add(size) != Some(bytes.len() - end.len())
    {
        return Err(invalid());
    }
    Ok(count)
}

pub(super) fn decode(bytes: &[u8]) -> S3Result<Bundle> {
    if bytes.len() > MAX_ARCHIVE_BYTES {
        return Err(invalid());
    }
    let count = member_count(bytes)?;
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|_| invalid())?;
    if archive.len() != count
        || archive.offset() != 0
        || archive.has_duplicate_names()
        || archive.has_overlapping_entries().map_err(|_| invalid())?
    {
        return Err(invalid());
    }
    let raw = read_member(&mut archive, 0, LOCAL_BUNDLE_MANIFEST_FILE, MAX_MANIFEST as u64)?;
    let manifest = manifest(&raw)?;
    if archive.len() != manifest.artifacts.len() + 1 {
        return Err(invalid());
    }
    let directory = tempfile::tempdir().map_err(|_| unavailable())?;
    fs::create_dir_all(directory.path().join("artifacts/keys")).map_err(|_| unavailable())?;
    write_new(&directory.path().join(LOCAL_BUNDLE_MANIFEST_FILE), &raw)?;
    for (index, entry) in manifest.artifacts.iter().enumerate() {
        let data = read_member(&mut archive, index + 1, &entry.path, entry.len)?;
        verify(entry, &data)?;
        write_new(&directory.path().join(&entry.path), &data)?;
    }
    Ok(Bundle { directory, manifest })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn kms_archive_only_stages_the_original_local_sealed_members() {
        for key in ["", ".", "..", "../other", "a/b", "a\\b", "a\0b", "C:other"] {
            assert!(!allowed_member(&format!("artifacts/keys/{key}.key.enc"), &ArtifactKind::KeyMaterial));
        }
        assert!(allowed_member("artifacts/keys/b%2F +.key.enc", &ArtifactKind::KeyMaterial));
        assert!(!allowed_member("artifacts/kms-config.json.enc", &ArtifactKind::KeyMaterial));
        assert!(!allowed_member("artifacts/keys/b.key.enc", &ArtifactKind::KeyMetadata));
        for method in [CompressionMethod::Stored, CompressionMethod::Deflated] {
            let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
            writer
                .start_file("manifest.json", SimpleFileOptions::default().compression_method(method))
                .expect("ZIP");
            writer.write_all(b"{}").expect("write");
            let bytes = writer.finish().expect("ZIP").into_inner();
            let mut archive = ZipArchive::new(Cursor::new(bytes.as_slice())).expect("open");
            assert!(read_member(&mut archive, 0, "manifest.json", 1).is_err());
            assert!(read_member(&mut archive, 0, "other", 2).is_err());
            assert_eq!(
                read_member(&mut archive, 0, "manifest.json", 2).is_ok(),
                method == CompressionMethod::Stored
            );
            assert!(decode(&bytes).is_err());
        }
    }

    proptest! {
        #[test]
        fn kms_archive_malformed_input_cannot_supply_member_paths(
            bytes in proptest::collection::vec(any::<u8>(), 0..1024), key in ".{0,96}"
        ) {
            prop_assert!(decode(&bytes).is_err());
            let name = format!("artifacts/keys/{key}.key.enc");
            if allowed_member(&name,&ArtifactKind::KeyMaterial) {
                prop_assert_eq!(Path::new(&name).components().count(), 3);
                prop_assert!(!key.contains(['/', '\\', '\0', ':']));
            }
        }
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use crate::admin::handlers::kms_backup::{
        KmsBackupRequest, KmsRestoreAbortRequest, KmsRestoreRequest, RestoreConflictPolicy, execute_backup, execute_restore,
        execute_restore_abort, restore_request_for,
        tests::{backup_context, local_config, manager_with_keys},
    };
    use rustfs_kms::backup::{dry_run_local_restore, local_restore::attempt};
    use uuid::Uuid;

    #[tokio::test]
    async fn kms_archive_round_trips_native_ciphertext_and_serializes_both_legacy_writers() {
        let root = tempfile::tempdir().expect("backup");
        let source = tempfile::tempdir().expect("source");
        let target = tempfile::tempdir().expect("target");
        let config = local_config(source.path().into());
        let manager = manager_with_keys(&config, &["alpha", "beta"]).await;
        let source_context = backup_context(root.path().into(), config);
        let backup = execute_backup(
            &manager,
            &source_context,
            &KmsBackupRequest {
                backup_id: Some("original".into()),
            },
        )
        .await
        .expect("backup");
        let encoded = encode(&root.path().join("original")).expect("archive");
        let archive = decode(&encoded).expect("open");
        assert_eq!(archive.manifest.manifest_digest.hex, backup.manifest_digest);
        assert_eq!(archive.manifest.artifacts.len(), 3);
        let mut replaced = encoded.clone();
        let sealed = fs::read(root.path().join("original/artifacts/keys/alpha.key.enc")).expect("ciphertext");
        let position = replaced
            .windows(sealed.len())
            .position(|window| window == sealed)
            .expect("sealed payload");
        replaced[position] ^= 1;
        assert!(decode(&replaced).is_err());
        let context = backup_context(root.path().into(), local_config(target.path().into()));
        let request = restore_request_for(
            &context,
            archive.directory.path().into(),
            Some(backup.snapshot_generation),
            RestoreConflictPolicy::RestoreIntoEmptyTarget,
        )
        .expect("request");
        let guard = context.service_manager.admin_write().await;
        let legacy = KmsRestoreRequest {
            bundle: "original".into(),
            observed_generation: Some(backup.snapshot_generation),
            confirm_backup_id: "original".into(),
            confirm_conflict_policy: RestoreConflictPolicy::RestoreIntoEmptyTarget,
        };
        let abort = KmsRestoreAbortRequest {
            confirm_target_key_dir: target.path().display().to_string(),
        };
        let mut legacy_restore = execute_restore(&context, &legacy);
        let mut legacy_abort = execute_restore_abort(&context, &abort);
        assert!(futures::poll!(legacy_restore.as_mut()).is_pending());
        assert!(futures::poll!(legacy_abort.as_mut()).is_pending());
        let report = dry_run_local_restore(&context.environment.kek, &request)
            .await
            .expect("preview");
        assert!(report.restore_permitted());
        assert!(attempt::empty_target(target.path()).await.expect("no writes"));
        let id = Uuid::new_v4();
        attempt::start(&context.environment.kek, &request, id).await.expect("apply");
        drop(guard);
        assert!(legacy_restore.await.is_err(), "legacy restore must see the completed target");
        assert!(legacy_abort.await.is_err(), "completed restore is no longer abortable");
        for key in ["alpha.key", "beta.key"] {
            assert_eq!(
                fs::read(target.path().join(key)).expect("restored"),
                fs::read(source.path().join(key)).expect("original")
            );
        }
    }
}
