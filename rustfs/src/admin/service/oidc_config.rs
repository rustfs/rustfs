// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::admin::runtime_sources::{
    current_app_context, current_object_store_handle_for_context, current_server_config_for_context,
};
use crate::admin::service::config_transaction::{
    ConfigConvergence, ConfigMutationFailure, ConfigTransactionError, ServerConfigTransactionClient,
};
use crate::admin::storage_api::config::read_admin_config_without_migrate;
use crate::admin::storage_api::error::Error as StorageError;
use rustfs_config::oidc::IDENTITY_OPENID_SUB_SYS;
use rustfs_config::server_config::Config as ServerConfig;
use rustfs_iam::oidc::{
    OidcConfigError, OidcConfigSnapshot, OidcProviderConfigInput, OidcProviderValidationInput, OidcProviderValidationResult,
    SourcedOidcProviderConfig, build_upsert_provider_config, build_validation_provider_config, delete_persisted_provider_config,
    load_oidc_config_snapshot, persisted_provider_secret, upsert_persisted_provider_config, validate_mutable_provider_id,
    validate_oidc_provider_config_with_extra_root_ca, validate_unique_provider_issuers,
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum OidcAdminConfigError {
    #[error("storage layer not initialized")]
    StorageUnavailable,
    #[error("failed to load server config: {0}")]
    Load(#[source] StorageError),
    #[error("validation failed: {0}")]
    Validation(String),
    #[error("OIDC config update task {0}")]
    Task(&'static str),
    #[error(transparent)]
    Config(#[from] OidcConfigError),
    #[error("{0}")]
    Mutation(#[from] ConfigTransactionError),
}

type Result<T> = std::result::Result<T, OidcAdminConfigError>;

pub(crate) struct OidcConfigList {
    pub snapshot: OidcConfigSnapshot,
    pub restart_required: bool,
}

pub(crate) fn ensure_mutable_provider_id(provider_id: &str) -> Result<()> {
    validate_mutable_provider_id(provider_id)?;
    Ok(())
}

fn oidc_config_store() -> Result<std::sync::Arc<crate::admin::storage_api::runtime::ECStore>> {
    let context = current_app_context();
    current_object_store_handle_for_context(context.as_deref()).ok_or(OidcAdminConfigError::StorageUnavailable)
}

async fn load_server_config_from_store() -> Result<ServerConfig> {
    let store = oidc_config_store()?;
    read_admin_config_without_migrate(store)
        .await
        .map_err(OidcAdminConfigError::Load)
}

fn restart_required_from_active_config(config: &ServerConfig, active_config: Option<&ServerConfig>) -> bool {
    load_oidc_config_snapshot(Some(config)) != load_oidc_config_snapshot(active_config)
}

pub(crate) async fn list_config_for_context(app: &crate::admin::runtime_sources::AppContext) -> Result<OidcConfigList> {
    let config = read_admin_config_without_migrate(app.object_store())
        .await
        .map_err(OidcAdminConfigError::Load)?;
    let active_config = app.server_config().get();
    Ok(OidcConfigList {
        snapshot: load_oidc_config_snapshot(Some(&config)),
        restart_required: restart_required_from_active_config(&config, active_config.as_ref()),
    })
}

pub(crate) async fn list_config() -> Result<OidcConfigList> {
    let config = load_server_config_from_store().await?;
    let context = current_app_context();
    let active_config = current_server_config_for_context(context.as_deref());
    Ok(OidcConfigList {
        snapshot: load_oidc_config_snapshot(Some(&config)),
        restart_required: restart_required_from_active_config(&config, active_config.as_ref()),
    })
}

async fn update_server_config<F>(modifier: F) -> Result<()>
where
    F: FnOnce(&mut ServerConfig) -> Result<()> + Send + 'static,
{
    // Preserve the service's StorageUnavailable error before entering the
    // shared config transaction path. OIDC providers are loaded at startup,
    // so persist the change and its history restore point without publishing
    // a runtime snapshot or signaling peers.
    let store = oidc_config_store()?;
    let context = current_app_context();
    let client = ServerConfigTransactionClient::new(store, context);
    tokio::spawn(async move {
        match client
            .update_server_config_with_history(IDENTITY_OPENID_SUB_SYS, ConfigConvergence::PersistOnly, modifier)
            .await
        {
            Ok(_) => Ok(()),
            Err(ConfigMutationFailure::Modifier(error)) => Err(error),
            Err(ConfigMutationFailure::Transaction(error)) => Err(OidcAdminConfigError::Mutation(error)),
        }
    })
    .await
    .map_err(|error| OidcAdminConfigError::Task(if error.is_cancelled() { "cancelled" } else { "panicked" }))?
}

pub(crate) async fn upsert_config(provider_id: String, input: OidcProviderConfigInput) -> Result<()> {
    ensure_mutable_provider_id(&provider_id)?;
    update_server_config(move |config| {
        let existing_secret = persisted_provider_secret(config, &provider_id);
        let provider = build_upsert_provider_config(&provider_id, input, existing_secret)?;
        upsert_persisted_provider_config(config, &provider);
        let snapshot = load_oidc_config_snapshot(Some(config));
        validate_unique_provider_issuers(snapshot.providers())?;
        Ok(())
    })
    .await
}

pub(crate) async fn delete_config(provider_id: String) -> Result<()> {
    ensure_mutable_provider_id(&provider_id)?;
    update_server_config(move |config| {
        delete_persisted_provider_config(config, &provider_id)?;
        Ok(())
    })
    .await
}

pub(crate) async fn validate_config(input: OidcProviderValidationInput) -> Result<OidcProviderValidationResult> {
    let provider = build_validation_provider_config(input)?;
    let persisted_config = load_server_config_from_store().await?;
    let mut providers = load_oidc_config_snapshot(Some(&persisted_config)).into_providers();
    providers.retain(|existing| existing.config.id != provider.id);
    providers.push(SourcedOidcProviderConfig {
        config: provider.clone(),
        source: rustfs_iam::oidc::OidcProviderConfigSource::Persisted,
    });
    validate_unique_provider_issuers(&providers)?;
    let extra_root_ca = crate::startup_auth::current_oidc_extra_root_ca_material()
        .await
        .map_err(OidcAdminConfigError::Validation)?;
    validate_oidc_provider_config_with_extra_root_ca(&provider, extra_root_ca.root_ca_pem.as_deref())
        .await
        .map_err(OidcAdminConfigError::Validation)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestIamInterface;

    impl crate::admin::runtime_sources::IamInterface for TestIamInterface {
        fn handle(&self) -> std::sync::Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
            unreachable!("OIDC config history test does not resolve IAM")
        }

        fn is_ready(&self) -> bool {
            false
        }
    }

    struct TestKmsInterface {
        manager: std::sync::Arc<rustfs_kms::KmsServiceManager>,
    }

    impl crate::admin::runtime_sources::KmsInterface for TestKmsInterface {
        fn handle(&self) -> std::sync::Arc<rustfs_kms::KmsServiceManager> {
            self.manager.clone()
        }
    }

    struct TestServerConfigInterface {
        snapshot: std::sync::Arc<std::sync::Mutex<Option<ServerConfig>>>,
        set_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl crate::admin::runtime_sources::ServerConfigInterface for TestServerConfigInterface {
        fn get(&self) -> Option<ServerConfig> {
            self.snapshot.lock().expect("server config snapshot lock").clone()
        }

        fn set(&self, config: ServerConfig) {
            self.set_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            *self.snapshot.lock().expect("server config snapshot lock") = Some(config);
        }
    }

    struct TestStorageClassInterface;

    impl crate::admin::runtime_sources::StorageClassInterface for TestStorageClassInterface {
        fn set(&self, _config: crate::admin::storage_api::config::storageclass::Config) {}
    }

    struct TestNotificationSystemInterface(std::sync::Arc<crate::admin::storage_api::runtime_sources::NotificationSys>);

    impl crate::admin::runtime_sources::NotificationSystemInterface for TestNotificationSystemInterface {
        fn handle(&self) -> Option<std::sync::Arc<crate::admin::storage_api::runtime_sources::NotificationSys>> {
            Some(self.0.clone())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn oidc_config_mutations_record_config_history_restore_points() {
        use crate::admin::handlers::config_admin::decode_config_history_snapshot;
        use crate::admin::runtime_sources::AppContext;
        use crate::admin::storage_api::config::{
            RUSTFS_META_BUCKET, init_admin_config_defaults, read_admin_config, save_admin_server_config,
        };
        use crate::admin::storage_api::contract::list::ListOperations as _;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("oidc_history")
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await;
        init_admin_config_defaults();
        let baseline = ServerConfig::new();
        save_admin_server_config(env.ecstore.clone(), &baseline)
            .await
            .expect("persist baseline server config");

        let server_snapshot = Arc::new(std::sync::Mutex::new(Some(baseline.clone())));
        let server_set_calls = Arc::new(AtomicUsize::new(0));
        let mut notification_system = crate::admin::storage_api::runtime_sources::NotificationSys::new(
            crate::storage_api::cluster::EndpointServerPools::default(),
        )
        .await;
        notification_system.peer_clients.push(None);
        let context = Arc::new(
            AppContext::new(
                env.ecstore.clone(),
                Arc::new(TestIamInterface),
                Arc::new(TestKmsInterface {
                    manager: Arc::new(rustfs_kms::KmsServiceManager::new()),
                }),
            )
            .with_test_runtime_config_interfaces(
                Arc::new(TestServerConfigInterface {
                    snapshot: server_snapshot.clone(),
                    set_calls: server_set_calls.clone(),
                }),
                Arc::new(TestStorageClassInterface),
            )
            .with_test_notification_system_interface(Arc::new(TestNotificationSystemInterface(Arc::new(notification_system)))),
        );

        temp_env::async_with_vars(
            [
                (rustfs_iam::keyring::ENV_IAM_MASTER_KEY, Some("oidc-history-test-master-key")),
                (rustfs_iam::keyring::ENV_IAM_MASTER_KEY_OLD_KEYS, None::<&str>),
            ],
            crate::runtime_sources::with_test_global_app_context(context.clone(), async {
                assert!(!list_config().await.expect("list baseline config").restart_required);

                upsert_config(
                    "default".to_string(),
                    OidcProviderConfigInput {
                        config_url: "https://example.com/.well-known/openid-configuration".to_string(),
                        client_id: "console".to_string(),
                        client_secret: Some("secret-default".to_string()),
                        redirect_uri: Some("https://console.example.com/rustfs/admin/v3/oidc/callback/default".to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("default OIDC upsert should commit through the config transaction");
                upsert_config(
                    "team".to_string(),
                    OidcProviderConfigInput {
                        config_url: "https://team.example.com/.well-known/openid-configuration".to_string(),
                        client_id: "team-client".to_string(),
                        client_secret: Some("secret-team".to_string()),
                        redirect_uri: Some("https://console.example.com/rustfs/admin/v3/oidc/callback/team".to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("named OIDC upsert should commit through the config transaction");

                let persisted = read_admin_config_without_migrate(env.ecstore.clone())
                    .await
                    .expect("read persisted server config");
                let expected_snapshot = load_oidc_config_snapshot(Some(&persisted));
                assert_eq!(expected_snapshot.providers().len(), 2, "both OIDC providers must persist");
                let default_provider = expected_snapshot
                    .providers()
                    .iter()
                    .find(|provider| provider.config.id == "default")
                    .expect("default provider must persist");
                assert!(default_provider.config.enabled, "default provider must persist enabled");
                assert_eq!(default_provider.config.client_secret.as_deref(), Some("secret-default"));
                let team_provider = expected_snapshot
                    .providers()
                    .iter()
                    .find(|provider| provider.config.id == "team")
                    .expect("named provider must persist");
                assert!(team_provider.config.enabled, "named provider must persist enabled");
                assert_eq!(team_provider.config.client_secret.as_deref(), Some("secret-team"));
                assert!(
                    list_config().await.expect("list config after upserts").restart_required,
                    "persisting OIDC changes must continue reporting restart_required until restart"
                );
                assert_eq!(
                    server_set_calls.load(Ordering::SeqCst),
                    0,
                    "OIDC persistence must not overwrite the active runtime server config snapshot"
                );
                assert_eq!(*server_snapshot.lock().expect("server config snapshot lock"), Some(baseline.clone()));

                let listed = env
                    .ecstore
                    .clone()
                    .list_objects_v2(RUSTFS_META_BUCKET, "config/history/", None, None, 1000, false, None, false)
                    .await
                    .expect("list config history");
                assert!(listed.objects.len() >= 2, "each OIDC upsert must leave a config history restore point");

                delete_config("default".to_string())
                    .await
                    .expect("OIDC delete should commit through the config transaction");
                let persisted = read_admin_config_without_migrate(env.ecstore.clone())
                    .await
                    .expect("read persisted server config after delete");
                let remaining_snapshot = load_oidc_config_snapshot(Some(&persisted));
                assert!(
                    remaining_snapshot
                        .providers()
                        .iter()
                        .all(|provider| provider.config.id != "default"),
                    "OIDC delete must remove the default provider"
                );
                assert!(
                    remaining_snapshot
                        .providers()
                        .iter()
                        .any(|provider| provider.config.id == "team"),
                    "OIDC delete must keep the named provider"
                );
                let listed = env
                    .ecstore
                    .clone()
                    .list_objects_v2(RUSTFS_META_BUCKET, "config/history/", None, None, 1000, false, None, false)
                    .await
                    .expect("list config history after delete");
                assert!(listed.objects.len() >= 3, "OIDC delete must also leave a config history restore point");

                let mut restored_both_providers = false;
                for object in listed.objects.iter().filter(|object| !object.is_dir) {
                    let history = read_admin_config(env.ecstore.clone(), &object.name)
                        .await
                        .expect("read config history restore point");
                    let restored = decode_config_history_snapshot(&history)
                        .expect("OIDC config history restore point must pass restore validation");
                    if load_oidc_config_snapshot(Some(&restored)) == expected_snapshot {
                        restored_both_providers = true;
                    }
                }
                assert!(
                    restored_both_providers,
                    "a recorded OIDC history restore point must round-trip enabled default and named providers with secrets"
                );
            }),
        )
        .await;
    }

    #[test]
    fn restart_required_detects_persisted_changes() {
        let active_config = ServerConfig::new();
        let mut persisted_config = ServerConfig::new();
        let provider = build_upsert_provider_config(
            "default",
            OidcProviderConfigInput {
                config_url: "https://example.com/.well-known/openid-configuration".to_string(),
                client_id: "console".to_string(),
                client_secret: Some("secret".to_string()),
                ..Default::default()
            },
            None,
        )
        .expect("provider config should be valid");
        upsert_persisted_provider_config(&mut persisted_config, &provider);

        assert!(restart_required_from_active_config(&persisted_config, Some(&active_config)));
        assert!(!restart_required_from_active_config(&persisted_config, Some(&persisted_config)));
    }
}
