// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::types::{DeleteKeyRequest, EncryptionAlgorithm, KeyState};
use std::future::{Ready, ready};
use std::io::Cursor;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn restart_keeps_the_configuration_and_requires_a_running_publication() {
    let (_dir, owner) = local().await;
    let mut guard = owner.admin_write().await;
    let before = guard.admin_snapshot(false);
    guard.restart().await.expect("restart running service");
    let after = guard.admin_snapshot(false);
    assert_ne!(before.revision, after.revision);
    assert_eq!(before.config_revision, after.config_revision);
    guard.stop().await.expect("stop service");
    assert!(guard.restart().await.is_err());
    assert!(guard.admin_snapshot(false).service.is_none());
}

fn no_persistence(_: KmsConfig, _: Uuid) -> Ready<Result<()>> {
    panic!("an invalid or unchanged key must not be persisted");
}

async fn local() -> (TempDir, KmsServiceManager) {
    let dir = TempDir::new().expect("create local key directory");
    let config = KmsConfig::local(dir.path().to_owned())
        .with_insecure_development_defaults()
        .with_cache(true)
        .with_default_key("original".to_owned());
    let owner = KmsServiceManager::new();
    owner.configure(config).await.expect("configure local backend");
    owner.start().await.expect("start local backend");
    create(&mut owner.admin_write().await, "original", KeyUsage::EncryptDecrypt).await;
    (dir, owner)
}

async fn create(guard: &mut KmsAdminWriteGuard<'_>, key: &str, usage: KeyUsage) {
    let created = guard
        .create_key_with_context(
            CreateKeyRequest {
                key_name: Some(key.to_owned()),
                key_usage: usage.clone(),
                ..Default::default()
            },
            &OperationContext::internal(),
        )
        .await
        .expect("create a named local key");
    assert_eq!(created.key_id, key);
    assert_eq!(created.key_metadata.key_usage, usage);
}

#[tokio::test]
async fn default_change_persists_only_the_reference_before_publishing_and_sse_follows_it() {
    let (_dir, owner) = local().await;
    let mut guard = owner.admin_write().await;
    let before = guard.admin_snapshot(true);
    let original = before.service.expect("running service");
    let original_config = owner.get_config().await.expect("running config");
    let previous = owner.get_service_version().await;
    create(&mut guard, "next", KeyUsage::EncryptDecrypt).await;
    assert_eq!(guard.admin_snapshot(false).config_revision, before.config_revision);
    assert_eq!(owner.get_service_version().await, previous);

    let failed = guard
        .set_default_key_with_persistence("next", |_, _| async { Err(KmsError::io_error("failed write")) })
        .await;
    assert!(matches!(failed, Err(KmsError::IoError { .. })));
    let unchanged = owner.admin_snapshot(false);
    assert_eq!(unchanged.revision, before.revision);
    assert_eq!(unchanged.config_revision, before.config_revision);
    assert!(Arc::ptr_eq(&original, &unchanged.service.expect("unchanged service")));
    assert_eq!(owner.get_service_version().await, previous);

    let mut stored = None;
    let revision = guard
        .set_default_key_with_persistence("next", |config, revision| {
            let live = owner.admin_snapshot(false);
            assert_eq!(live.config_revision, before.config_revision);
            assert!(Arc::ptr_eq(&original, &live.service.expect("old service during persistence")));
            stored = Some((config, revision));
            ready(Ok(()))
        })
        .await
        .expect("publish only after persistence");
    let (config, saved_revision) = stored.expect("the new default must be persisted");
    let expected = original_config.with_default_key("next".into());
    let saved = serde_json::to_vec(&config).expect("serialize stored configuration");
    assert!(saved == serde_json::to_vec(&expected).expect("serialize expected configuration"));
    assert_ne!(revision, before.config_revision);
    assert_eq!(saved_revision, revision);
    let published = guard.admin_snapshot(true);
    assert_eq!(published.config_revision, revision);
    assert_ne!(published.revision, before.revision);
    assert_eq!(published.configuration.expect("summary").default_key_id.as_deref(), Some("next"));
    assert_eq!(original.get_default_key_id().map(String::as_str), Some("original"));
    assert_ne!(owner.get_service_version().await, previous);
    let current = published.service.expect("replacement service");
    let encrypted = current
        .encrypt_object("bucket", "object", Cursor::new(b"data"), &EncryptionAlgorithm::Aes256, None, None)
        .await
        .expect("SSE uses the published default");
    assert_eq!(encrypted.metadata.key_id, "next");
    drop(guard);
    owner.stop().await.expect("release the original service");

    let restarted = KmsServiceManager::new();
    restarted.configure(config).await.expect("restore persisted configuration");
    restarted.start().await.expect("restart on the same key directory");
    let service = restarted.get_encryption_service().await.expect("new service");
    assert_eq!(service.get_default_key_id().map(String::as_str), Some("next"));
    let mut reader = service
        .decrypt_object("bucket", "object", encrypted.ciphertext, &encrypted.metadata, None)
        .await
        .expect("decrypt after restart");
    let mut data = Vec::new();
    reader.read_to_end(&mut data).await.expect("read plaintext");
    assert_eq!(data, b"data");
}

#[tokio::test]
async fn default_change_rechecks_cached_keys_even_for_the_same_id() {
    let (_dir, owner) = local().await;
    let mut guard = owner.admin_write().await;
    let before = guard.admin_snapshot(false);
    let version = owner.get_service_version().await;
    let same = guard
        .set_default_key_with_persistence("original", no_persistence)
        .await
        .expect("same valid key is a no-op");
    assert_eq!(same, before.config_revision);
    assert_eq!(owner.get_service_version().await, version);
    create(&mut guard, "pending", KeyUsage::EncryptDecrypt).await;
    let manager = owner.get_manager().await.expect("current manager");
    let backend = manager.backend();
    backend.disable_key("original").await.expect("disable outside the cache");
    backend
        .delete_key(DeleteKeyRequest {
            key_id: "pending".into(),
            ..Default::default()
        })
        .await
        .expect("schedule deletion outside the cache");
    for key_id in ["original", "pending"] {
        let cached = manager
            .describe_key(DescribeKeyRequest { key_id: key_id.into() })
            .await
            .expect("read the cached description");
        assert_eq!(cached.key_metadata.key_state, KeyState::Enabled);
        let rejected = guard.set_default_key_with_persistence(key_id, no_persistence).await;
        assert!(matches!(rejected, Err(KmsError::InvalidOperation { .. })));
    }
    assert!(matches!(
        guard.set_default_key_with_persistence("missing", no_persistence).await,
        Err(KmsError::KeyNotFound { .. })
    ));
    assert!(matches!(
        guard
            .set_default_key_with_persistence(crate::probe::PROBE_KEY_ID, no_persistence)
            .await,
        Err(KmsError::InvalidOperation { .. })
    ));
    assert_eq!(guard.admin_snapshot(false).revision, before.revision);
    assert_eq!(owner.get_service_version().await, version);
}

#[tokio::test]
async fn local_signing_key_keeps_its_usage_after_restart_and_cannot_be_the_default() {
    let (_dir, owner) = local().await;
    create(&mut owner.admin_write().await, "signing", KeyUsage::SignVerify).await;
    owner.restart().await.expect("forget the metadata cache");
    let mut guard = owner.admin_write().await;
    let before = guard.admin_snapshot(false);
    let signing = before
        .service
        .expect("running")
        .describe_key(DescribeKeyRequest {
            key_id: "signing".into(),
        })
        .await
        .expect("read persisted usage");
    assert_eq!(signing.key_metadata.key_usage, KeyUsage::SignVerify);
    assert!(matches!(
        guard.set_default_key_with_persistence("signing", no_persistence).await,
        Err(KmsError::InvalidOperation { .. })
    ));
    assert_eq!(guard.admin_snapshot(false).config_revision, before.config_revision);
}

#[tokio::test]
async fn queued_lifecycle_writes_see_the_new_revision_and_stopped_service() {
    let (_dir, owner) = local().await;
    let mut first = owner.admin_write().await;
    let stale = first.admin_snapshot(false).config_revision;
    let second = owner.admin_write();
    tokio::pin!(second);
    tokio::select! {
        biased;
        _ = &mut second => panic!("another writer passed the lifecycle guard"),
        () = tokio::task::yield_now() => {}
    }
    create(&mut first, "next", KeyUsage::EncryptDecrypt).await;
    let current = first
        .set_default_key_with_persistence("next", |_, _| ready(Ok(())))
        .await
        .expect("persist the winning default");
    drop(first);
    let locked = second.await;
    assert_eq!(locked.admin_snapshot(false).config_revision, current);
    assert_ne!(current, stale);
    let stop = owner.stop();
    tokio::pin!(stop);
    tokio::select! {
        biased;
        _ = &mut stop => panic!("stop passed the lifecycle guard"),
        () = tokio::task::yield_now() => {}
    }
    drop(locked);
    stop.await.expect("stop after the guard is dropped");
    let mut stopped = owner.admin_write().await;
    assert!(matches!(
        stopped
            .create_key_with_context(CreateKeyRequest::default(), &OperationContext::internal())
            .await,
        Err(KmsError::ConfigurationError { .. })
    ));
    assert!(matches!(
        stopped.set_default_key_with_persistence("next", no_persistence).await,
        Err(KmsError::ConfigurationError { .. })
    ));
}

async fn described(owner: &KmsServiceManager) -> KeyMetadata {
    owner
        .get_manager()
        .await
        .expect("active manager")
        .describe_key(DescribeKeyRequest {
            key_id: "original".to_owned(),
        })
        .await
        .expect("describe original")
        .key_metadata
}

#[tokio::test]
async fn local_metadata_checks_the_persisted_key_instead_of_a_cached_description() {
    let (_dir, owner) = local().await;
    let manager = owner.get_manager().await.expect("active manager");
    let cached = described(&owner).await.revision().expect("cached revision");
    let backend = manager.backend();
    let from_disk = backend
        .describe_key(DescribeKeyRequest {
            key_id: "original".into(),
        })
        .await
        .expect("disk record");
    assert_eq!(cached, from_disk.key_metadata.revision().expect("disk revision"));

    // An older writer can complete after a caller observes the cached key.
    backend
        .tag_key("original", &[("existing".into(), "preserved".into())].into())
        .await
        .expect("legacy edit");
    let mut guard = owner.admin_write().await;
    let rejected = guard
        .update_local_key_metadata("original", &cached, KeyMetadataEdit::Description(Some("stale")))
        .await
        .expect("compare");
    assert!(rejected.is_none());
    let current = described(&owner).await;
    assert_eq!(current.tags["existing"], "preserved");
    assert_ne!(current.description.as_deref(), Some("stale"));
    let revision = current.revision().expect("current revision");
    for edit in [
        KeyMetadataEdit::AddTags(&[("name".into(), "another".into())].into()),
        KeyMetadataEdit::RemoveTags(&["name".into()]),
    ] {
        assert!(guard.update_local_key_metadata("original", &revision, edit).await.is_err());
    }
    assert_eq!(described(&owner).await.revision().expect("unchanged"), revision);
}

#[tokio::test]
async fn local_metadata_concurrent_replacements_have_one_winner_and_keep_ciphertext_readable() {
    let (_dir, owner) = local().await;
    let service = owner.get_encryption_service().await.expect("running service");
    let encrypted = service
        .encrypt_object("bucket", "object", Cursor::new(b"before"), &EncryptionAlgorithm::Aes256, None, None)
        .await
        .expect("encrypt before metadata edits");
    let revision = described(&owner).await.revision().expect("initial revision");
    let change = async |label: &'static str| {
        owner
            .admin_write()
            .await
            .update_local_key_metadata("original", &revision, KeyMetadataEdit::Description(Some(label)))
            .await
            .expect("conditional update")
    };
    let (first, second) = tokio::join!(change("first"), change("second"));
    assert_ne!(first.is_some(), second.is_some());
    let winner = first.or(second).expect("one winner");
    let updated = winner.revision().expect("winning revision");
    assert_ne!(revision, updated);
    let mut guard = owner.admin_write().await;
    let tags = [
        ("untouched".to_owned(), "retained".to_owned()),
        ("change".to_owned(), "added".to_owned()),
    ]
    .into();
    let tagged = guard
        .update_local_key_metadata("original", &updated, KeyMetadataEdit::AddTags(&tags))
        .await
        .expect("tag key")
        .expect("matched revision");
    let tag_revision = tagged.revision().expect("tagged revision");
    assert_ne!(updated, tag_revision);
    assert_eq!(described(&owner).await.revision().expect("visible revision"), tag_revision);
    let removed = guard
        .update_local_key_metadata("original", &tag_revision, KeyMetadataEdit::RemoveTags(&["change".to_owned()]))
        .await
        .expect("untag key")
        .expect("matched");
    assert_eq!(removed.tags["untouched"], "retained");
    assert!(!removed.tags.contains_key("change"));
    assert_eq!(removed.description, winner.description);
    let final_revision = removed.revision().expect("final revision");
    assert_ne!(final_revision, tag_revision);
    drop(guard);
    owner.stop().await.expect("stop");
    owner.start().await.expect("restart");
    assert_eq!(described(&owner).await.revision().expect("reloaded"), final_revision);
    let active = owner.get_encryption_service().await.expect("restarted");
    let mut reader = active
        .decrypt_object("bucket", "object", encrypted.ciphertext, &encrypted.metadata, None)
        .await
        .expect("old material retained");
    let mut data = Vec::new();
    reader.read_to_end(&mut data).await.expect("read original plaintext");
    assert_eq!(data, b"before");
}

#[tokio::test]
async fn local_key_state_edits_preserve_old_ciphertext_and_invalidate_the_description_cache() {
    let (_dir, owner) = local().await;
    let context = OperationContext::internal();
    let service = owner.get_encryption_service().await.expect("running service");
    let encrypted = service
        .encrypt_object("bucket", "object", Cursor::new(b"before"), &EncryptionAlgorithm::Aes256, None, None)
        .await
        .expect("encrypt before disable");
    let enabled = described(&owner).await.revision().expect("initial revision");
    let mut guard = owner.admin_write().await;
    let disabled = guard
        .update_local_key_state("original", &enabled, KeyStateEdit::Disable, &context)
        .await
        .expect("disable key")
        .expect("matched revision");
    assert_eq!(disabled.key_state, KeyState::Disabled);
    assert_eq!(described(&owner).await.key_state, KeyState::Disabled);
    assert!(
        guard
            .update_local_key_state("original", &enabled, KeyStateEdit::Enable, &context)
            .await
            .expect("compare against disabled key")
            .is_none()
    );
    let revision = disabled.revision().expect("disabled revision");
    assert_ne!(enabled, revision);
    assert_eq!(
        guard
            .update_local_key_state("original", &revision, KeyStateEdit::Disable, &context)
            .await
            .expect("repeated disable")
            .expect("matched")
            .revision()
            .expect("unchanged"),
        revision
    );
    drop(guard);
    drop(service);
    owner.stop().await.expect("stop");
    owner.start().await.expect("restart");
    assert_eq!(described(&owner).await.revision().expect("reloaded"), revision);
    let service = owner.get_encryption_service().await.expect("restarted");
    let mut reader = service
        .decrypt_object("bucket", "object", encrypted.ciphertext, &encrypted.metadata, None)
        .await
        .expect("disabled key still opens old data");
    let mut data = Vec::new();
    reader.read_to_end(&mut data).await.expect("read plaintext");
    assert_eq!(data, b"before");
    assert!(
        service
            .encrypt_object("bucket", "next", Cursor::new(b"after"), &EncryptionAlgorithm::Aes256, None, None)
            .await
            .is_err()
    );
    let mut guard = owner.admin_write().await;
    let active = guard
        .update_local_key_state("original", &revision, KeyStateEdit::Enable, &context)
        .await
        .expect("enable key")
        .expect("matched revision");
    assert_eq!(active.key_state, KeyState::Enabled);
    assert_eq!(described(&owner).await.key_state, KeyState::Enabled);
    service
        .encrypt_object("bucket", "next", Cursor::new(b"after"), &EncryptionAlgorithm::Aes256, None, None)
        .await
        .expect("new data accepted after enabling");
}

#[tokio::test]
async fn conditional_key_state_uses_the_legacy_disk_gate_and_preserves_pending_deletion() {
    let (_dir, owner) = local().await;
    let context = OperationContext::internal();
    let before = described(&owner).await.revision().expect("revision");
    let mut guard = owner.admin_write().await;
    let manager = owner.get_manager().await.expect("active manager");
    let backend = manager.backend();
    backend.disable_key("original").await.expect("legacy disable");
    assert!(
        guard
            .update_local_key_state("original", &before, KeyStateEdit::Enable, &context)
            .await
            .expect("revision conflict")
            .is_none()
    );
    assert_eq!(described(&owner).await.key_state, KeyState::Disabled);
    assert!(matches!(
        guard
            .update_local_key_state(crate::probe::PROBE_KEY_ID, &before, KeyStateEdit::Disable, &context)
            .await,
        Err(KmsError::InvalidOperation { .. })
    ));
    create(&mut guard, "pending", KeyUsage::EncryptDecrypt).await;
    backend
        .delete_key(DeleteKeyRequest {
            key_id: "pending".into(),
            ..Default::default()
        })
        .await
        .expect("schedule deletion");
    let pending = backend
        .describe_key(DescribeKeyRequest {
            key_id: "pending".into(),
        })
        .await
        .expect("pending key")
        .key_metadata;
    assert_eq!(pending.key_state, KeyState::PendingDeletion);
    let expected = pending.revision().expect("revision");
    for edit in [KeyStateEdit::Disable, KeyStateEdit::Enable] {
        let result = guard.update_local_key_state("pending", &expected, edit, &context).await;
        assert!(matches!(result, Err(KmsError::InvalidOperation { .. })));
    }
}

#[tokio::test]
async fn conditional_local_deletion_validates_the_window_and_only_cancels_the_matching_plan() {
    let (_dir, owner) = local().await;
    let context = OperationContext::internal();
    let initial = described(&owner).await.revision().expect("initial");
    let mut guard = owner.admin_write().await;
    for days in [0, 6, 31, u32::MAX] {
        assert!(
            guard
                .update_local_key_state("original", &initial, KeyStateEdit::ScheduleDeletion(days), &context)
                .await
                .is_err()
        );
    }
    assert!(
        guard
            .update_local_key_state(crate::probe::PROBE_KEY_ID, &initial, KeyStateEdit::ScheduleDeletion(7), &context)
            .await
            .is_err()
    );
    assert!(
        guard
            .update_local_key_state("original", &initial, KeyStateEdit::CancelDeletion, &context)
            .await
            .is_err()
    );
    assert_eq!(described(&owner).await.revision().expect("unchanged"), initial);

    let first = guard
        .update_local_key_state("original", &initial, KeyStateEdit::ScheduleDeletion(7), &context)
        .await
        .expect("shortest window")
        .expect("revision");
    assert_eq!(first.key_state, KeyState::PendingDeletion);
    assert!(first.deletion_date.is_some());
    let first_revision = first.revision().expect("plan revision");
    assert_ne!(first_revision, initial);
    assert!(matches!(
        guard
            .update_local_key_state("original", &first_revision, KeyStateEdit::ScheduleDeletion(7), &context)
            .await,
        Err(KmsError::InvalidOperation { .. })
    ));
    drop(guard);
    owner.restart().await.expect("restart with pending deletion");
    assert_eq!(described(&owner).await.revision().expect("preserved plan"), first_revision);
    let manager = owner.get_manager().await.expect("active manager");
    manager
        .cancel_key_deletion(crate::CancelKeyDeletionRequest {
            key_id: "original".into(),
        })
        .await
        .expect("legacy cancel");
    let second = manager
        .delete_key(DeleteKeyRequest {
            key_id: "original".into(),
            pending_window_in_days: Some(30),
            ..Default::default()
        })
        .await
        .expect("legacy schedule");
    let second_revision = second.key_metadata.revision().expect("replacement revision");
    assert_ne!(second_revision, first_revision);
    let mut guard = owner.admin_write().await;
    assert!(
        guard
            .update_local_key_state("original", &first_revision, KeyStateEdit::CancelDeletion, &context)
            .await
            .expect("stale cancellation")
            .is_none()
    );
    assert_eq!(described(&owner).await.revision().expect("replacement intact"), second_revision);
    let restored = guard
        .update_local_key_state("original", &second_revision, KeyStateEdit::CancelDeletion, &context)
        .await
        .expect("cancel exact plan")
        .expect("revision");
    assert_eq!(restored.key_state, KeyState::Enabled);
    assert!(restored.deletion_date.is_none());
    assert_eq!(described(&owner).await.revision().expect("restored revision"), initial);
}

#[tokio::test]
async fn conditional_service_controls_keep_inflight_readers_and_reject_a_bad_reload() {
    let (_dir, owner) = local().await;
    let mut guard = owner.admin_write().await;
    let initial = guard.admin_snapshot(false);
    let svc = initial.service.expect("initial service");
    let sealed = svc
        .encrypt_object("bucket", "item", Cursor::new(b"original bytes"), &EncryptionAlgorithm::Aes256, None, None)
        .await
        .expect("prepare object");
    let mut inflight = svc
        .decrypt_object("bucket", "item", sealed.ciphertext, &sealed.metadata, None)
        .await
        .expect("open reader");
    assert!(guard.start().await.is_err(), "start is never a forced restart");
    let invalid = tempfile::NamedTempFile::new().expect("unusable key directory");
    let candidate = KmsConfig::local(invalid.path().join("keys")).with_insecure_development_defaults();
    assert!(guard.reload(candidate).await.is_err());
    let unchanged = guard.admin_snapshot(false);
    assert_eq!(unchanged.revision, initial.revision);
    assert_eq!(unchanged.config_revision, initial.config_revision);
    assert!(Arc::ptr_eq(&svc, &unchanged.service.expect("preserved service")));

    guard.stop().await.expect("stop");
    let stopped = guard.admin_snapshot(false);
    assert!(stopped.service.is_none());
    assert_eq!(stopped.status, KmsServiceStatus::Configured);
    assert_ne!(stopped.revision, initial.revision);
    assert_eq!(stopped.config_revision, initial.config_revision);
    assert!(guard.stop().await.is_err());
    assert!(guard.clear_cache(None).await.is_err());
    assert_eq!(guard.admin_snapshot(false).revision, stopped.revision);
    let mut raw = Vec::new();
    inflight.read_to_end(&mut raw).await.expect("retained reader");
    assert_eq!(raw, b"original bytes");

    guard.start().await.expect("start after stop");
    let restarted = guard.admin_snapshot(false);
    assert_eq!(restarted.config_revision, initial.config_revision);
    assert_ne!(restarted.revision, stopped.revision);
    assert!(!Arc::ptr_eq(&svc, &restarted.service.expect("fresh service")));
    let candidate = owner.get_config().await.expect("configuration").with_cache(false);
    guard.reload(candidate).await.expect("adopt new config");
    let changed = guard.admin_snapshot(false);
    assert_eq!(changed.status, KmsServiceStatus::Running);
    assert!(!changed.cache_enabled);
    assert_ne!(changed.revision, restarted.revision);
    assert_ne!(changed.config_revision, restarted.config_revision);
}

#[tokio::test]
async fn conditional_service_cache_clear_is_scoped_and_does_not_delete_keys() {
    let (_dir, owner) = local().await;
    let mut guard = owner.admin_write().await;
    let before = guard.admin_snapshot(false);
    create(&mut guard, "another", KeyUsage::EncryptDecrypt).await;
    let manager = owner.get_manager().await.expect("running");
    guard.clear_cache(None).await.expect("reset");
    let read = |id: &str| manager.describe_key(DescribeKeyRequest { key_id: id.to_owned() });
    for key in ["original", "another"] {
        read(key).await.expect("populate cache");
    }
    let stats = manager.cache_stats().await.expect("cache");
    assert_eq!(stats.entries, 2);
    guard.clear_cache(Some("original")).await.expect("scoped clear");
    assert_eq!(manager.cache_stats().await.expect("cache").entries, 1);
    read("another").await.expect("unaffected key");
    assert_eq!(manager.cache_stats().await.expect("cache").hits, stats.hits + 1);
    read("original").await.expect("evicted key still exists");
    assert_eq!(manager.cache_stats().await.expect("cache").misses, stats.misses + 1);
    guard.clear_cache(None).await.expect("full clear");
    assert_eq!(manager.cache_stats().await.expect("cache").entries, 0);
    for key in ["original", "another"] {
        read(key).await.expect("keys survive a full clear");
    }
    assert_eq!(guard.admin_snapshot(false).revision, before.revision);
}
