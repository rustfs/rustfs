// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::types::{DeleteKeyRequest, EncryptionAlgorithm, KeyState};
use std::future::{Ready, ready};
use std::io::Cursor;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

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
