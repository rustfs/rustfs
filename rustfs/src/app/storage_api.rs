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

//! App-local boundary for storage-layer helper APIs used by S3 use cases.

use futures::future::BoxFuture;
use rustfs_storage_api as storage_contracts;

#[cfg(test)]
#[allow(non_snake_case)]
pub(crate) fn EndpointServerPools(
    pools: Vec<crate::storage::storage_api::PoolEndpoints>,
) -> crate::storage::storage_api::EndpointServerPools {
    crate::storage::storage_api::EndpointServerPools::from(pools)
}

/// Streaming body types the request-body adapters implement against.
pub(crate) mod request_body {
    pub(crate) use rustfs_s3_types::StdError;
}

pub(crate) mod diagnostic {
    pub(crate) use crate::storage::storage_api::ecstore_diagnostic::DELETE_TIMING_TARGET;
    #[cfg(feature = "diagnostic-read-version-caller")]
    pub(crate) use crate::storage::storage_api::ecstore_diagnostic::{
        ReadVersionContextBoundary, ReadVersionEntrySource, with_captured_read_version_context, with_read_version_spawn_context,
    };
    #[cfg(all(test, feature = "diagnostic-read-version-caller"))]
    pub(crate) use crate::storage::storage_api::ecstore_diagnostic::{
        current_read_version_entry_source, with_read_version_entry,
    };
}

pub(crate) mod admin {
    pub(crate) fn get_server_info(
        get_pools: bool,
        include_inventory: bool,
    ) -> super::BoxFuture<'static, (rustfs_madmin::InfoMessage, Option<rustfs_madmin::ClusterInventory>)> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_admin::get_server_info_with_inventory(get_pools, include_inventory).await
        })
    }
}

pub(crate) mod capacity {
    pub(crate) type DecommissionUnresolvedEntry = crate::storage::storage_api::ecstore_capacity::DecommissionUnresolvedEntry;
    pub(crate) type PoolAdminDiagnostic = crate::storage::storage_api::ecstore_capacity::PoolAdminDiagnostic;
    #[cfg(test)]
    pub(crate) type PoolAvailability = crate::storage::storage_api::ecstore_capacity::PoolAvailability;
    #[cfg(test)]
    pub(crate) type PoolCapacityStatus = crate::storage::storage_api::ecstore_capacity::PoolCapacityStatus;
    #[cfg(test)]
    pub(crate) type PoolDiagnosticStatus = crate::storage::storage_api::ecstore_capacity::PoolDiagnosticStatus;
    pub(crate) type PoolDecommissionInfo = crate::storage::storage_api::ecstore_capacity::PoolDecommissionInfo;
    pub(crate) type PoolMeta = crate::storage::storage_api::ecstore_capacity::PoolMeta;
    pub(crate) type PoolStatus = crate::storage::storage_api::ecstore_capacity::PoolStatus;
    pub(crate) type RebalStatus = crate::storage::storage_api::ecstore_rebalance::RebalStatus;
    pub(crate) type RebalanceMeta = crate::storage::storage_api::ecstore_rebalance::RebalanceMeta;
}

pub(crate) mod data_usage {
    use std::sync::Arc;

    pub(crate) use crate::storage::storage_api::ecstore_data_usage::quota_object_size;

    #[cfg(test)]
    pub(crate) fn apply_bucket_usage_memory_overlay<'a>(
        data_usage_info: &'a mut rustfs_data_usage::DataUsageInfo,
    ) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::apply_bucket_usage_memory_overlay(data_usage_info).await;
        })
    }

    pub(crate) fn load_admin_data_usage_with_memory_overlay(
        store: Arc<crate::storage::storage_api::ECStore>,
    ) -> super::BoxFuture<'static, Result<rustfs_data_usage::DataUsageInfo, crate::storage::storage_api::StorageError>> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::load_admin_data_usage_with_memory_overlay(store).await
        })
    }

    pub(crate) use crate::storage::storage_api::ecstore_data_usage::{BucketUsagePendingReason, BucketUsageStatus};

    pub(crate) fn load_bucket_usage_certification_from_backend_cached<'a>(
        store: Arc<crate::storage::storage_api::ECStore>,
        bucket: &'a str,
        incarnation: uuid::Uuid,
    ) -> super::BoxFuture<'a, Result<BucketUsageStatus, crate::storage::storage_api::StorageError>> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::load_bucket_usage_certification_from_backend_cached(
                store,
                bucket,
                incarnation,
            )
            .await
        })
    }

    #[cfg(test)]
    pub(crate) fn load_data_usage_from_backend_cached(
        store: Arc<crate::storage::storage_api::ECStore>,
    ) -> super::BoxFuture<'static, Result<rustfs_data_usage::DataUsageInfo, crate::storage::storage_api::StorageError>> {
        Box::pin(async move { crate::storage::storage_api::ecstore_data_usage::load_data_usage_from_backend_cached(store).await })
    }

    // Test-only observables for the rustfs/backlog#1306 revert detector.
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_data_usage::{
        compute_bucket_usage, live_bucket_usage_computations, seed_bucket_usage_memory_for_test, store_data_usage_in_backend,
    };

    #[cfg(test)]
    pub(crate) fn get_bucket_usage_memory<'a>(bucket: &'a str) -> super::BoxFuture<'a, Option<u64>> {
        Box::pin(async move { crate::storage::storage_api::ecstore_data_usage::get_bucket_usage_memory(bucket).await })
    }

    pub(crate) fn record_bucket_object_delete_memory<'a>(
        bucket: &'a str,
        deleted_size: u64,
        removed_current_object: bool,
    ) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::record_bucket_object_delete_memory(
                bucket,
                deleted_size,
                removed_current_object,
            )
            .await;
        })
    }

    pub(crate) fn record_bucket_delete_marker_memory<'a>(bucket: &'a str) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::record_bucket_delete_marker_memory(bucket).await;
        })
    }

    pub(crate) fn record_bucket_object_version_write_memory<'a>(
        bucket: &'a str,
        previous_current_size: Option<u64>,
        new_size: u64,
    ) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::record_bucket_object_version_write_memory(
                bucket,
                previous_current_size,
                new_size,
            )
            .await;
        })
    }

    pub(crate) fn record_bucket_object_write_memory<'a>(
        bucket: &'a str,
        previous_current_size: Option<u64>,
        new_size: u64,
    ) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::record_bucket_object_write_memory(
                bucket,
                previous_current_size,
                new_size,
            )
            .await;
        })
    }

    pub(crate) fn record_bucket_object_write_unknown_previous_memory<'a>(
        bucket: &'a str,
        new_size: u64,
        creates_new_version: bool,
    ) -> super::BoxFuture<'a, ()> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_data_usage::record_bucket_object_write_unknown_previous_memory(
                bucket,
                new_size,
                creates_new_version,
            )
            .await;
        })
    }
}

pub(crate) mod runtime {
    use std::{collections::HashMap, sync::Arc};

    pub(crate) type BucketBandwidthMonitor = crate::storage::storage_api::BucketBandwidthMonitor;
    pub(crate) type DailyAllTierStats = crate::storage::storage_api::DailyAllTierStats;
    pub(crate) type DynReplicationPool = crate::storage::storage_api::DynReplicationPool;
    pub(crate) type ExpiryState = crate::storage::storage_api::ExpiryState;
    pub(crate) type NotificationSys = crate::storage::storage_api::NotificationSys;
    pub(crate) type ObjectStoreResolver = crate::storage::storage_api::ObjectStoreResolver;
    pub(crate) type ReplicationStats = crate::storage::storage_api::ReplicationStats;
    pub(crate) type ScannerMetricsReport = rustfs_scanner_metrics::metrics::ScannerMetricsReport;
    pub(crate) type StorageClassConfig = crate::storage::storage_api::ecstore_config::storageclass::Config;
    pub(crate) type TierConfigMgr = crate::storage::storage_api::TierConfigMgr;
    pub(crate) type TransitionState = crate::storage::storage_api::TransitionState;

    // Shared MockWarmBackend + register_mock_tier helper (rustfs/backlog#1148 ilm-6).
    // The mock (and the tier types it used to need) now live in ecstore behind
    // the `test-util` feature.
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_tier::test_util::{MockWarmBackend, MockWarmOp, register_mock_tier};

    pub(crate) fn set_global_storage_class(cfg: StorageClassConfig) {
        crate::storage::storage_api::ecstore_config::set_global_storage_class(cfg);
    }

    pub(crate) fn get_global_endpoints_opt() -> Option<crate::storage::storage_api::EndpointServerPools> {
        crate::storage::storage_api::get_global_endpoints_opt()
    }

    pub(crate) fn get_global_deployment_id() -> Option<String> {
        crate::storage::storage_api::get_global_deployment_id()
    }

    pub(crate) fn get_global_lock_client() -> Option<Arc<dyn rustfs_lock::client::LockClient>> {
        crate::storage::storage_api::get_global_lock_client()
    }

    pub(crate) fn get_global_lock_clients() -> Option<Arc<HashMap<String, Arc<dyn rustfs_lock::client::LockClient>>>> {
        crate::storage::storage_api::get_global_lock_clients()
    }

    pub(crate) fn get_global_region() -> Option<rustfs_s3_types::Region> {
        crate::storage::storage_api::get_global_region()
    }

    pub(crate) fn global_rustfs_port() -> u16 {
        crate::storage::storage_api::global_rustfs_port()
    }

    pub(crate) fn get_global_tier_config_mgr() -> Arc<tokio::sync::RwLock<TierConfigMgr>> {
        crate::storage::storage_api::get_global_tier_config_mgr()
    }

    pub(crate) fn get_global_expiry_state() -> Arc<tokio::sync::RwLock<ExpiryState>> {
        crate::storage::storage_api::get_global_expiry_state()
    }

    pub(crate) fn get_global_transition_state() -> Arc<TransitionState> {
        crate::storage::storage_api::get_global_transition_state()
    }

    pub(crate) fn set_object_store_resolver(resolver: Arc<ObjectStoreResolver>) -> bool {
        crate::storage::storage_api::set_object_store_resolver(resolver)
    }

    pub(crate) fn get_global_notification_sys() -> Option<std::sync::Arc<NotificationSys>> {
        crate::storage::storage_api::get_global_notification_sys()
    }

    pub(crate) fn get_global_bucket_monitor() -> Option<Arc<BucketBandwidthMonitor>> {
        crate::storage::storage_api::get_global_bucket_monitor()
    }

    pub(crate) fn get_global_replication_pool() -> Option<Arc<DynReplicationPool>> {
        crate::storage::storage_api::get_global_replication_pool()
    }

    pub(crate) fn get_global_replication_stats() -> Option<Arc<ReplicationStats>> {
        crate::storage::storage_api::get_global_replication_stats()
    }

    pub(crate) fn get_global_boot_time() -> Option<std::time::SystemTime> {
        crate::storage::storage_api::get_global_boot_time()
    }

    pub(crate) fn collect_scanner_metrics_report() -> super::BoxFuture<'static, ScannerMetricsReport> {
        Box::pin(async move { rustfs_scanner_metrics::metrics::global_metrics().report().await })
    }

    #[cfg(test)]
    pub(crate) fn init_local_disks(
        endpoint_pools: crate::storage::storage_api::EndpointServerPools,
    ) -> super::BoxFuture<'static, Result<(), crate::storage::storage_api::StorageError>> {
        Box::pin(async move { crate::storage::storage_api::init_local_disks(endpoint_pools).await })
    }

    #[cfg(test)]
    pub(crate) fn new_instance_ctx() -> Arc<crate::storage::storage_api::InstanceContext> {
        crate::storage::storage_api::new_instance_ctx()
    }

    #[cfg(test)]
    pub(crate) fn init_local_disks_with_instance_ctx<'a>(
        instance_ctx: &'a Arc<crate::storage::storage_api::InstanceContext>,
        endpoint_pools: crate::storage::storage_api::EndpointServerPools,
    ) -> super::BoxFuture<'a, Result<(), crate::storage::storage_api::StorageError>> {
        Box::pin(
            async move { crate::storage::storage_api::init_local_disks_with_instance_ctx(instance_ctx, endpoint_pools).await },
        )
    }
}

pub(crate) mod runtime_sources {
    #[cfg(test)]
    pub(crate) type TierConfigMgr = super::runtime::TierConfigMgr;
}

pub(crate) mod access {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::access_consumer::PostObjectRequestMarker;
    pub(crate) use crate::storage::storage_api::access_consumer::ReqInfo;
    pub(crate) use crate::storage::storage_api::access_consumer::requested_bucket_force_delete;
    pub(crate) use crate::storage::storage_api::access_consumer::{
        AuthorizationRequest, CopySourceObject, RequestedObjectLegalHold, RequestedObjectLockRetention,
        TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess, TableDataPlaneListCursorPosition,
        TableDataPlanePublicationGuards, apply_bucket_generation_guard, apply_copy_source_bucket_generation_guard,
        authorize_copy_object_tags, authorize_missing_object_disclosure, authorize_request, bucket_config_mutation_incarnation,
        delete_object_authorize_action, has_bypass_governance_header, load_bucket_generation_from_store,
        log_list_buckets_iam_explicit_deny, log_list_buckets_iam_implicit_deny, odm_read_generation,
        prepare_list_buckets_iam_authorization, prepare_odm_read_generation, recursive_force_delete_has_authenticated_caller,
        replication_request_authorized, req_info_mut, req_info_ref, retained_table_data_plane_publication_guards,
        set_requested_object_lock_retain_until, versioned_read_action, versioned_tagging_action,
    };
}

pub(crate) mod bucket {
    pub(crate) use crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::{
        RestoreOutputLocation, RestoreRequest, RestoreS3Location, RestoreTag, RestoreTagging,
    };
    use std::sync::Arc;

    pub(crate) mod etag {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::etag::bucket_uses_xxh3_etag;
    }

    pub(crate) mod lockless_cache {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::lockless_cache::is_lockless_cache_bucket;
    }

    pub(crate) trait ObjectLockConfigExt {
        fn enabled(&self) -> bool;
    }

    impl ObjectLockConfigExt for rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
        fn enabled(&self) -> bool {
            <rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as crate::storage::storage_api::ecstore_bucket::object_lock::ObjectLockApi>::enabled(self)
        }
    }

    pub(crate) trait VersioningConfigExt {
        fn enabled(&self) -> bool;
        fn suspended(&self) -> bool;
    }

    impl VersioningConfigExt for rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
        fn enabled(&self) -> bool {
            <rustfs_gateway_types::persistence::PersistedVersioningConfiguration as crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi>::enabled(
                self,
            )
        }

        fn suspended(&self) -> bool {
            <rustfs_gateway_types::persistence::PersistedVersioningConfiguration as crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi>::suspended(self)
        }
    }

    pub(crate) fn predict_lifecycle_expiration<'a>(
        lifecycle: &'a rustfs_gateway_types::persistence::PersistedLifecycleConfiguration,
        obj: &'a lifecycle::lifecycle::ObjectOpts,
    ) -> super::BoxFuture<'a, lifecycle::lifecycle::Event> {
        Box::pin(async move {
            crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::Lifecycle::predict_expiration(lifecycle, obj).await
        })
    }

    pub(crate) fn validate_restore_request(
        request: &RestoreRequest,
        api: Arc<crate::storage::storage_api::ECStore>,
    ) -> std::io::Result<()> {
        <RestoreRequest as crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::RestoreRequestOps>::validate(
            request, api,
        )
    }

    #[cfg(test)]
    mod restore_conversion_tests {
        use super::{RestoreOutputLocation, RestoreRequest, RestoreS3Location, RestoreTag, RestoreTagging};
        use rustfs_gateway_types::dto;

        #[test]
        fn restore_request_conversion_preserves_legacy_output_values() {
            let converted = RestoreRequest {
                type_: Some("SELECT".to_owned()),
                select_parameters: Some(dto::SelectParameters {
                    expression: "SELECT _1 FROM S3Object".to_owned(),
                    expression_type: dto::ExpressionType::custom("future/expression"),
                    input_serialization: dto::InputSerialization {
                        csv: Some(dto::CsvInput {
                            allow_quoted_record_delimiter: Some(true),
                            comments: Some("comment".to_owned()),
                            field_delimiter: Some("|".to_owned()),
                            file_header_info: Some(dto::FileHeaderInfo::custom("future/header")),
                            quote_character: Some("'".to_owned()),
                            quote_escape_character: Some("\\".to_owned()),
                            record_delimiter: Some("\r\n".to_owned()),
                        }),
                        compression_type: Some(dto::CompressionType::custom("future/compression")),
                        json: None,
                        parquet: Some(dto::ParquetInput {}),
                    },
                    output_serialization: dto::OutputSerialization {
                        csv: Some(dto::CsvOutput {
                            field_delimiter: Some(";".to_owned()),
                            quote_character: Some("\"".to_owned()),
                            quote_escape_character: Some("\\".to_owned()),
                            quote_fields: Some(dto::QuoteFields::custom("future/quote-fields")),
                            record_delimiter: Some("\n".to_owned()),
                        }),
                        json: None,
                    },
                }),
                output_location: Some(RestoreOutputLocation {
                    s3: Some(RestoreS3Location {
                        access_control_list: Some(vec![dto::Grant {
                            grantee: Some(dto::Grantee {
                                display_name: Some("Display Name".to_owned()),
                                email_address: Some("user@example.com".to_owned()),
                                id: Some("grantee-id".to_owned()),
                                r#type: Some(dto::Type::custom("future/grantee")),
                                uri: Some("urn:example:grantee".to_owned()),
                            }),
                            permission: Some(dto::Permission::custom("future/permission")),
                        }]),
                        bucket_name: "a/b".to_owned(),
                        canned_acl: Some(dto::CannedAcl::custom("future/canned-acl")),
                        encryption: Some(dto::Encryption {
                            encryption_type: dto::EncryptionType::custom("future/encryption"),
                            kms_context: Some("kms-context".to_owned()),
                            kms_key_id: Some("kms-key-id".to_owned()),
                        }),
                        prefix: String::new(),
                        storage_class: Some(dto::StorageClass::custom("future/storage-class")),
                        tagging: Some(RestoreTagging {
                            tag_set: vec![
                                RestoreTag { key: None, value: None },
                                RestoreTag {
                                    key: None,
                                    value: Some("value".to_owned()),
                                },
                                RestoreTag {
                                    key: Some(String::new()),
                                    value: None,
                                },
                                RestoreTag {
                                    key: Some("key".to_owned()),
                                    value: Some(String::new()),
                                },
                                RestoreTag {
                                    key: Some("key".to_owned()),
                                    value: Some(String::new()),
                                },
                            ],
                        }),
                        user_metadata: Some(vec![
                            dto::MetadataEntry {
                                name: None,
                                value: Some("value".to_owned()),
                            },
                            dto::MetadataEntry {
                                name: Some(String::new()),
                                value: None,
                            },
                        ]),
                    }),
                }),
                ..Default::default()
            };

            assert_eq!(converted.type_.as_deref(), Some("SELECT"));

            let select = converted.select_parameters.expect("select parameters should be preserved");
            assert_eq!(select.expression, "SELECT _1 FROM S3Object");
            assert_eq!(select.expression_type.as_str(), "future/expression");
            let csv_input = select.input_serialization.csv.expect("CSV input should be preserved");
            assert_eq!(
                (
                    csv_input.allow_quoted_record_delimiter,
                    csv_input.comments.as_deref(),
                    csv_input.field_delimiter.as_deref(),
                    csv_input.file_header_info.as_ref().map(|value| value.as_str()),
                    csv_input.quote_character.as_deref(),
                    csv_input.quote_escape_character.as_deref(),
                    csv_input.record_delimiter.as_deref(),
                ),
                (
                    Some(true),
                    Some("comment"),
                    Some("|"),
                    Some("future/header"),
                    Some("'"),
                    Some("\\"),
                    Some("\r\n")
                )
            );
            assert_eq!(
                select
                    .input_serialization
                    .compression_type
                    .as_ref()
                    .map(|value| value.as_str()),
                Some("future/compression")
            );
            assert!(select.input_serialization.parquet.is_some());

            let csv_output = select.output_serialization.csv.expect("CSV output should be preserved");
            assert_eq!(
                (
                    csv_output.field_delimiter.as_deref(),
                    csv_output.quote_character.as_deref(),
                    csv_output.quote_escape_character.as_deref(),
                    csv_output.quote_fields.as_ref().map(|value| value.as_str()),
                    csv_output.record_delimiter.as_deref(),
                ),
                (Some(";"), Some("\""), Some("\\"), Some("future/quote-fields"), Some("\n"))
            );

            let s3 = converted
                .output_location
                .and_then(|output| output.s3)
                .expect("S3 output location should be preserved");
            assert_eq!((s3.bucket_name.as_str(), s3.prefix.as_str()), ("a/b", ""));
            let grants = s3.access_control_list.expect("ACL grants should be preserved");
            assert_eq!(grants.len(), 1);
            let grant = &grants[0];
            assert_eq!(grant.permission.as_ref().map(|value| value.as_str()), Some("future/permission"));
            let grantee = grant.grantee.as_ref().expect("grantee should be preserved");
            assert_eq!(
                (
                    grantee.display_name.as_deref(),
                    grantee.email_address.as_deref(),
                    grantee.id.as_deref(),
                    grantee.r#type.as_ref().map(|value| value.as_str()),
                    grantee.uri.as_deref(),
                ),
                (
                    Some("Display Name"),
                    Some("user@example.com"),
                    Some("grantee-id"),
                    Some("future/grantee"),
                    Some("urn:example:grantee"),
                )
            );
            assert_eq!(s3.canned_acl.as_ref().map(|value| value.as_str()), Some("future/canned-acl"));
            let encryption = s3.encryption.expect("encryption should be preserved");
            assert_eq!(
                (
                    encryption.encryption_type.as_str(),
                    encryption.kms_context.as_deref(),
                    encryption.kms_key_id.as_deref(),
                ),
                ("future/encryption", Some("kms-context"), Some("kms-key-id"))
            );
            assert_eq!(s3.storage_class.as_ref().map(|value| value.as_str()), Some("future/storage-class"));
            assert_eq!(
                s3.tagging.map(|tagging| tagging
                    .tag_set
                    .into_iter()
                    .map(|tag| (tag.key, tag.value))
                    .collect::<Vec<_>>()),
                Some(vec![
                    (None, None),
                    (None, Some("value".to_owned())),
                    (Some(String::new()), None),
                    (Some("key".to_owned()), Some(String::new())),
                    (Some("key".to_owned()), Some(String::new())),
                ])
            );
            assert_eq!(
                s3.user_metadata
                    .map(|entries| entries.into_iter().map(|entry| (entry.name, entry.value)).collect::<Vec<_>>()),
                Some(vec![(None, Some("value".to_owned())), (Some(String::new()), None)])
            );
        }

        #[test]
        fn restore_request_conversion_preserves_presence_and_raw_enums() {
            for (raw, days) in [
                (None, None),
                (Some(""), Some(i32::MIN)),
                (Some("future/Value"), Some(i32::MAX)),
                (Some("\0"), Some(-1)),
            ] {
                let converted = RestoreRequest {
                    days,
                    description: raw.map(|_| String::new()),
                    type_: raw.map(str::to_owned),
                    tier: raw.map(dto::Tier::custom),
                    glacier_job_parameters: raw.map(|value| dto::GlacierJobParameters {
                        tier: dto::Tier::custom(value),
                    }),
                    select_parameters: raw.map(|value| dto::SelectParameters {
                        expression: value.to_owned(),
                        expression_type: dto::ExpressionType::custom(value),
                        input_serialization: dto::InputSerialization {
                            csv: None,
                            compression_type: Some(dto::CompressionType::custom(value)),
                            json: Some(dto::JsonInput {
                                r#type: Some(dto::Type::custom(value)),
                            }),
                            parquet: None,
                        },
                        output_serialization: dto::OutputSerialization {
                            csv: None,
                            json: Some(dto::JsonOutput {
                                record_delimiter: Some(String::new()),
                            }),
                        },
                    }),
                    output_location: raw.map(|_| RestoreOutputLocation { s3: None }),
                };

                let expected_enum = raw.map(|value| if value == "\0" { "" } else { value });
                assert_eq!(
                    (
                        converted.days,
                        converted.description,
                        converted.type_,
                        converted.tier.as_ref().map(dto::Tier::as_str),
                        converted
                            .glacier_job_parameters
                            .as_ref()
                            .map(|parameters| parameters.tier.as_str()),
                        converted.select_parameters.as_ref().map(|parameters| (
                            parameters.expression.as_str(),
                            parameters.expression_type.as_str(),
                            parameters
                                .input_serialization
                                .compression_type
                                .as_ref()
                                .map(dto::CompressionType::as_str),
                            parameters
                                .input_serialization
                                .json
                                .as_ref()
                                .map(|json| json.r#type.as_ref().map(dto::Type::as_str)),
                            parameters
                                .output_serialization
                                .json
                                .as_ref()
                                .map(|json| json.record_delimiter.as_deref()),
                        )),
                        converted.output_location.map(|output| output.s3.is_none()),
                    ),
                    (
                        days,
                        raw.map(|_| String::new()),
                        raw.map(str::to_owned),
                        expected_enum,
                        expected_enum,
                        raw.zip(expected_enum).map(|(value, enum_value)| (
                            value,
                            enum_value,
                            Some(enum_value),
                            Some(Some(enum_value)),
                            Some(Some("")),
                        )),
                        raw.map(|_| true),
                    )
                );
            }
        }

        #[test]
        fn restore_request_conversion_distinguishes_absent_and_empty_containers() {
            let outputs = [
                None,
                Some(RestoreOutputLocation { s3: None }),
                Some(RestoreOutputLocation {
                    s3: Some(RestoreS3Location::default()),
                }),
                Some(RestoreOutputLocation {
                    s3: Some(RestoreS3Location {
                        access_control_list: Some(Vec::new()),
                        user_metadata: Some(Vec::new()),
                        tagging: Some(RestoreTagging { tag_set: Vec::new() }),
                        ..Default::default()
                    }),
                }),
            ];

            let converted = outputs
                .into_iter()
                .map(|output_location| {
                    RestoreRequest {
                        output_location,
                        ..Default::default()
                    }
                    .output_location
                    .map(|output| {
                        output.s3.map(|location| {
                            (
                                location.access_control_list.map(|grants| grants.len()),
                                location.user_metadata.map(|entries| entries.len()),
                                location.tagging.map(|tagging| tagging.tag_set.len()),
                            )
                        })
                    })
                })
                .collect::<Vec<_>>();

            assert_eq!(
                converted,
                vec![
                    None,
                    Some(None),
                    Some(Some((None, None, None))),
                    Some(Some((Some(0), Some(0), Some(0))))
                ]
            );
        }
    }

    pub(crate) mod lifecycle {
        pub(crate) mod bucket_lifecycle_audit {
            pub(crate) type LcEventSrc =
                crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_audit::LcEventSrc;
        }

        pub(crate) mod bucket_lifecycle_ops {
            use std::sync::Arc;

            use super::bucket_lifecycle_audit::LcEventSrc;

            #[cfg(test)]
            pub(crate) fn init_background_expiry(
                api: Arc<crate::storage::storage_api::ECStore>,
            ) -> super::super::super::BoxFuture<'static, ()> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::init_background_expiry(api)
                        .await;
                })
            }

            pub(crate) fn enqueue_expiry_for_existing_objects<'a>(
                api: Arc<crate::storage::storage_api::ECStore>,
                bucket: &'a str,
            ) -> super::super::super::BoxFuture<'a, Result<(), crate::storage::storage_api::StorageError>> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::enqueue_expiry_for_existing_objects(
                        api, bucket,
                    )
                    .await
                })
            }

            pub(crate) fn enqueue_transition_for_existing_objects<'a>(
                api: Arc<crate::storage::storage_api::ECStore>,
                bucket: &'a str,
            ) -> super::super::super::BoxFuture<'a, Result<(), crate::storage::storage_api::StorageError>> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::enqueue_transition_for_existing_objects(
                        api, bucket,
                    )
                    .await
                })
            }

            pub(crate) fn run_stale_multipart_upload_cleanup_once(
                api: Arc<crate::storage::storage_api::ECStore>,
            ) -> super::super::super::BoxFuture<'static, usize> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::run_stale_multipart_upload_cleanup_once(
                        api,
                    )
                    .await
                })
            }

            pub(crate) fn enqueue_transition_immediate<'a>(
                oi: &'a crate::storage::storage_api::StorageObjectInfo,
                src: LcEventSrc,
                incarnation: Option<uuid::Uuid>,
            ) -> super::super::super::BoxFuture<'a, ()> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::enqueue_transition_immediate(
                        oi,
                        src,
                        incarnation,
                    )
                    .await;
                })
            }

            pub(crate) fn post_restore_opts<'a>(
                version_id: &'a str,
                bucket: &'a str,
                object: &'a str,
            ) -> super::super::super::BoxFuture<
                'a,
                Result<crate::storage::storage_api::StorageObjectOptions, crate::storage::storage_api::StorageError>,
            > {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::post_restore_opts(
                        version_id, bucket, object,
                    )
                    .await
                })
            }

            pub(crate) fn validate_transition_tier<'a>(
                lc: &'a rustfs_gateway_types::persistence::PersistedLifecycleConfiguration,
            ) -> super::super::super::BoxFuture<'a, Result<(), std::io::Error>> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::lifecycle::bucket_lifecycle_ops::validate_transition_tier(lc)
                        .await
                })
            }

            pub(crate) fn validate_lifecycle_config<'a>(
                lc: &'a rustfs_gateway_types::persistence::PersistedLifecycleConfiguration,
                lock_config: &'a rustfs_gateway_types::persistence::PersistedObjectLockConfiguration,
            ) -> super::super::super::BoxFuture<'a, Result<(), std::io::Error>> {
                Box::pin(async move {
                    use crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::Lifecycle as _;

                    lc.validate(lock_config).await
                })
            }

            /// The `std::io::ErrorKind` [`validate_lifecycle_config`] uses for a
            /// lifecycle document that violates the published schema shape, which
            /// the S3 boundary answers with `MalformedXML` (backlog#2201).
            pub(crate) const LIFECYCLE_MALFORMED_XML_ERROR_KIND: std::io::ErrorKind =
                crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::LIFECYCLE_MALFORMED_XML_ERROR_KIND;
        }

        pub(crate) mod lifecycle_contract {
            #[cfg(test)]
            pub(crate) type IlmAction = crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::IlmAction;
            pub(crate) type Event = crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::Event;
            pub(crate) type ObjectOpts = crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::ObjectOpts;
            pub(crate) type TransitionOptions =
                crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::TransitionOptions;

            pub(crate) const TRANSITION_COMPLETE: &str =
                crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::TRANSITION_COMPLETE;
            #[cfg(test)]
            pub(crate) const TRANSITION_PENDING: &str =
                crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::TRANSITION_PENDING;
            pub(crate) fn object_opts_from_object_info(obj_info: &crate::storage::storage_api::StorageObjectInfo) -> ObjectOpts {
                crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::object_opts_from_object_info(obj_info)
            }
            pub(crate) fn expected_expiry_time(mod_time: time::OffsetDateTime, days: i32) -> time::OffsetDateTime {
                crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::expected_expiry_time(mod_time, days)
            }
        }
        pub(crate) use lifecycle_contract as lifecycle;
    }

    pub(crate) mod metadata {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::{MAX_BUCKET_TAGS, validate_tag_set_entries};
        pub(crate) use crate::storage::storage_api::{
            BUCKET_ACCELERATE_CONFIG, BUCKET_LOGGING_CONFIG, BUCKET_REQUEST_PAYMENT_CONFIG, BUCKET_WEBSITE_CONFIG,
        };
        pub(crate) const BUCKET_CORS_CONFIG: &str = crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_CORS_CONFIG;
        pub(crate) const BUCKET_LIFECYCLE_CONFIG: &str =
            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_LIFECYCLE_CONFIG;
        pub(crate) const BUCKET_NOTIFICATION_CONFIG: &str =
            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_NOTIFICATION_CONFIG;
        pub(crate) const BUCKET_POLICY_CONFIG: &str = crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
        pub(crate) const BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG: &str =
            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG;
        pub(crate) const BUCKET_REPLICATION_CONFIG: &str =
            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_REPLICATION_CONFIG;
        pub(crate) const BUCKET_SSECONFIG: &str = crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_SSECONFIG;
        pub(crate) const BUCKET_TARGETS_FILE: &str = crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_TARGETS_FILE;
        pub(crate) const BUCKET_VERSIONING_CONFIG: &str =
            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_VERSIONING_CONFIG;
        pub(crate) const OBJECT_LOCK_CONFIG: &str = crate::storage::storage_api::ecstore_bucket::metadata::OBJECT_LOCK_CONFIG;
    }

    pub(crate) mod metadata_sys {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
            BucketSettingsSnapshot, get_accelerate_config, get_logging_config, get_request_payment_config, get_website_config,
        };
        pub(crate) use crate::storage::storage_api::update_versioned_bucket_replication;
        use std::sync::Arc;

        use rustfs_gateway_types::cors_tagging::{PersistedCorsConfiguration, PersistedTagging};
        use rustfs_gateway_types::persistence::{
            PersistedBucketEncryptionConfiguration, PersistedLifecycleConfiguration, PersistedNotificationConfiguration,
            PersistedObjectLockConfiguration, PersistedPublicAccessBlockConfiguration,
        };
        use rustfs_policy::policy::BucketPolicy;
        use time::OffsetDateTime;
        use tokio::sync::RwLock;

        use super::target::BucketTargets;

        pub(crate) type BucketMetadataSys = crate::storage::storage_api::ecstore_bucket::metadata_sys::BucketMetadataSys;
        pub(crate) type ObjectLockConfigState = crate::storage::storage_api::ecstore_bucket::metadata_sys::ObjectLockConfigState;

        #[cfg(test)]
        pub(crate) fn init_bucket_metadata_sys(
            api: Arc<crate::storage::storage_api::ECStore>,
            buckets: Vec<String>,
        ) -> super::super::BoxFuture<'static, ()> {
            Box::pin(async move {
                crate::storage::storage_api::ecstore_bucket::metadata_sys::init_bucket_metadata_sys(api, buckets).await;
            })
        }

        pub(crate) fn delete<'a>(
            bucket: &'a str,
            config_file: &'a str,
        ) -> super::super::BoxFuture<'a, Result<OffsetDateTime, crate::storage::storage_api::StorageError>> {
            Box::pin(async move { crate::storage::storage_api::delete_bucket_metadata_config(bucket, config_file).await })
        }

        pub(crate) fn delete_if_incarnation<'a>(
            bucket: &'a str,
            config_file: &'a str,
            expected_incarnation_id: uuid::Uuid,
        ) -> super::super::BoxFuture<'a, Result<OffsetDateTime, crate::storage::storage_api::StorageError>> {
            Box::pin(async move {
                crate::storage::storage_api::delete_bucket_metadata_config_if_incarnation(
                    bucket,
                    config_file,
                    Some(expected_incarnation_id),
                )
                .await
            })
        }

        pub(crate) fn get_bucket_policy<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<'a, Result<(BucketPolicy, OffsetDateTime), crate::storage::storage_api::StorageError>>
        {
            Box::pin(async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_bucket_policy(bucket).await })
        }

        pub(crate) fn get_bucket_policy_raw<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<'a, Result<(String, OffsetDateTime), crate::storage::storage_api::StorageError>> {
            Box::pin(
                async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_bucket_policy_raw(bucket).await },
            )
        }

        pub(crate) fn get_bucket_targets_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<'a, Result<BucketTargets, crate::storage::storage_api::StorageError>> {
            Box::pin(
                async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_bucket_targets_config(bucket).await },
            )
        }

        pub(crate) fn get_cors_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<(PersistedCorsConfiguration, OffsetDateTime), crate::storage::storage_api::StorageError>,
        > {
            Box::pin(async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_cors_config(bucket).await })
        }

        pub(crate) fn get_global_bucket_metadata_sys() -> Option<Arc<RwLock<BucketMetadataSys>>> {
            crate::storage::storage_api::ecstore_bucket::metadata_sys::get_global_bucket_metadata_sys()
        }

        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
            HourlyLifecycleConfiguration, get_expiration_lifecycle_configs,
        };

        pub(crate) fn get_lifecycle_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<(PersistedLifecycleConfiguration, OffsetDateTime), crate::storage::storage_api::StorageError>,
        > {
            Box::pin(async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_lifecycle_config(bucket).await })
        }

        pub(crate) fn get_notification_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<Option<PersistedNotificationConfiguration>, crate::storage::storage_api::StorageError>,
        > {
            Box::pin(
                async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_notification_config(bucket).await },
            )
        }

        pub(crate) fn get_object_lock_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<(PersistedObjectLockConfiguration, OffsetDateTime), crate::storage::storage_api::StorageError>,
        > {
            Box::pin(
                async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_object_lock_config(bucket).await },
            )
        }

        pub(crate) fn get_public_access_block_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<(PersistedPublicAccessBlockConfiguration, OffsetDateTime), crate::storage::storage_api::StorageError>,
        > {
            Box::pin(async move {
                crate::storage::storage_api::ecstore_bucket::metadata_sys::get_public_access_block_config(bucket).await
            })
        }

        pub(crate) fn get_replication_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<
                (rustfs_gateway_types::persistence::PersistedReplicationConfiguration, OffsetDateTime),
                crate::storage::storage_api::StorageError,
            >,
        > {
            Box::pin(
                async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_replication_config(bucket).await },
            )
        }

        pub(crate) fn get_sse_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<
            'a,
            Result<(PersistedBucketEncryptionConfiguration, OffsetDateTime), crate::storage::storage_api::StorageError>,
        > {
            Box::pin(async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_sse_config(bucket).await })
        }

        pub(crate) fn get_tagging_config<'a>(
            bucket: &'a str,
        ) -> super::super::BoxFuture<'a, Result<(PersistedTagging, OffsetDateTime), crate::storage::storage_api::StorageError>>
        {
            Box::pin(
                async move { crate::storage::storage_api::ecstore_bucket::metadata_sys::get_s3_tagging_config(bucket).await },
            )
        }

        pub(crate) fn update_s3_tagging_config<'a>(
            bucket: &'a str,
            tagging: Option<PersistedTagging>,
            expected_incarnation_id: Option<uuid::Uuid>,
        ) -> super::super::BoxFuture<'a, Result<OffsetDateTime, crate::storage::storage_api::StorageError>> {
            Box::pin(async move {
                crate::storage::storage_api::ecstore_bucket::metadata_sys::update_s3_tagging_config(
                    bucket,
                    tagging,
                    expected_incarnation_id,
                )
                .await
            })
        }

        pub(crate) fn update<'a>(
            bucket: &'a str,
            config_file: &'a str,
            data: Vec<u8>,
        ) -> super::super::BoxFuture<'a, Result<OffsetDateTime, crate::storage::storage_api::StorageError>> {
            Box::pin(async move { crate::storage::storage_api::update_bucket_metadata_config(bucket, config_file, data).await })
        }

        pub(crate) fn update_if_incarnation<'a>(
            bucket: &'a str,
            config_file: &'a str,
            data: Vec<u8>,
            expected_incarnation_id: uuid::Uuid,
        ) -> super::super::BoxFuture<'a, Result<OffsetDateTime, crate::storage::storage_api::StorageError>> {
            Box::pin(async move {
                crate::storage::storage_api::update_bucket_metadata_config_if_incarnation(
                    bucket,
                    config_file,
                    data,
                    Some(expected_incarnation_id),
                )
                .await
            })
        }
    }

    pub(crate) mod object_lock {
        pub(crate) mod types {
            pub(crate) use crate::storage::storage_api::ecstore_bucket::object_lock::types::{LegalHoldStatus, RetentionMode};
        }

        pub(crate) mod objectlock {
            pub(crate) fn get_object_legalhold_meta(
                meta: &std::collections::HashMap<String, String>,
            ) -> crate::storage::storage_api::ecstore_bucket::object_lock::types::ObjectLegalHold {
                crate::storage::storage_api::ecstore_bucket::object_lock::objectlock::get_object_legalhold_meta(meta)
            }

            pub(crate) fn get_object_retention_meta(
                meta: &std::collections::HashMap<String, String>,
            ) -> crate::storage::storage_api::ecstore_bucket::object_lock::types::ObjectRetention {
                crate::storage::storage_api::ecstore_bucket::object_lock::objectlock::get_object_retention_meta(meta)
            }
        }

        pub(crate) mod objectlock_sys {
            pub(crate) fn check_object_lock_for_deletion<'a>(
                bucket: &'a str,
                obj_info: &'a crate::storage::storage_api::ObjectInfo,
                bypass_governance: bool,
            ) -> super::super::super::BoxFuture<'a, Option<crate::storage::storage_api::ObjectLockBlockReason>> {
                Box::pin(async move {
                    crate::storage::storage_api::ecstore_bucket::object_lock::objectlock_sys::check_object_lock_for_deletion(
                        bucket,
                        obj_info,
                        bypass_governance,
                    )
                    .await
                })
            }

            pub(crate) fn is_retention_active(
                mode: crate::storage::storage_api::ecstore_bucket::object_lock::types::RetentionMode,
                retain_until_date: Option<time::OffsetDateTime>,
            ) -> bool {
                crate::storage::storage_api::ecstore_bucket::object_lock::objectlock_sys::is_retention_active(
                    mode,
                    retain_until_date,
                )
            }

            pub(crate) fn replication_write_may_pass_worm_gate(
                state: &crate::storage::storage_api::ecstore_bucket::metadata_sys::ObjectLockConfigState,
                obj_info: &crate::storage::storage_api::ObjectInfo,
                opts: &crate::storage::storage_api::StorageObjectOptions,
            ) -> Result<bool, crate::storage::storage_api::StorageError> {
                crate::storage::storage_api::ecstore_bucket::object_lock::objectlock_sys::replication_write_may_pass_worm_gate(
                    state, obj_info, opts,
                )
            }
        }
    }

    pub(crate) mod policy_sys {
        pub(crate) type PolicySys = crate::storage::storage_api::ecstore_bucket::policy_sys::PolicySys;
    }

    pub(crate) mod quota {
        pub(crate) mod checker {
            pub(crate) type QuotaChecker = crate::storage::storage_api::ecstore_bucket::quota::checker::QuotaChecker;
        }

        pub(crate) type BucketQuota = crate::storage::storage_api::ecstore_bucket::quota::BucketQuota;
        pub(crate) type QuotaType = crate::storage::storage_api::ecstore_bucket::quota::QuotaType;
        pub(crate) type QuotaOperation = crate::storage::storage_api::ecstore_bucket::quota::QuotaOperation;
        pub(crate) type QuotaCheckResult = crate::storage::storage_api::ecstore_bucket::quota::QuotaCheckResult;
        pub(crate) type QuotaError = crate::storage::storage_api::ecstore_bucket::quota::QuotaError;
    }

    pub(crate) mod replication {
        use std::collections::HashMap;
        use std::collections::HashSet;
        use std::sync::Arc;
        use uuid::Uuid;

        use crate::storage::storage_api::ecstore_bucket::replication as replication_contracts;

        pub(crate) use replication_contracts::{OperatorRuleContract, merge_user_replication_config};

        type ReplicationObjectBridge = crate::storage::storage_api::ecstore_bucket::replication::ReplicationObjectBridge;
        pub(crate) type DeleteReplicationConfigSnapshot =
            crate::storage::storage_api::ecstore_bucket::replication::DeleteReplicationConfigSnapshot;
        pub(crate) type ReplicateDecision = replication_contracts::ReplicateDecision;
        pub(crate) type ReplicationState = replication_contracts::ReplicationState;
        pub(crate) type ReplicationStatusType = replication_contracts::ReplicationStatusType;
        pub(crate) type ReplicationTargetValidationError = replication_contracts::ReplicationTargetValidationError;
        pub(crate) type VersionPurgeStatusType = replication_contracts::VersionPurgeStatusType;
        pub(crate) const REPLICATE_INCOMING_DELETE: &str = replication_contracts::REPLICATE_INCOMING_DELETE;
        #[cfg(test)]
        pub(crate) use replication_contracts::replication_statuses_map;

        /// Remote replication-target client used by the read-proxy path.
        pub(crate) type ProxyTargetClient = crate::storage::storage_api::ecstore_bucket::bucket_target_sys::TargetClient;

        /// Proxy-request metric recorder (get/head/tagging totals + failures).
        pub(crate) use crate::storage::storage_api::record_replication_proxy;

        /// Replication targets eligible to serve a proxied GET/HEAD/Tagging of
        /// an object not present locally (MinIO `getProxyTargets`; empty when
        /// the request was itself proxied, versioning is suspended, or no
        /// replication rule matches). backlog#1675 P1-5.
        pub(crate) fn get_read_proxy_targets<'a>(
            bucket: &'a str,
            object: &'a str,
            opts: &'a crate::storage::storage_api::StorageObjectOptions,
        ) -> super::super::BoxFuture<'a, Vec<Arc<ProxyTargetClient>>> {
            Box::pin(async move { replication_contracts::get_proxy_targets(bucket, object, opts).await })
        }

        pub(crate) fn persist_force_delete_intent(
            store: Arc<crate::storage::storage_api::ECStore>,
            bucket: String,
            object: String,
            target_arns: Vec<String>,
            generation: time::OffsetDateTime,
        ) -> super::super::BoxFuture<'static, crate::storage::storage_api::Result<Uuid>> {
            Box::pin(async move {
                let operation_id = Uuid::new_v4();
                crate::storage::storage_api::persist_force_delete_intent(
                    store,
                    replication_contracts::MrfReplicateEntry {
                        bucket,
                        object,
                        version_id: None,
                        retry_count: 0,
                        size: 0,
                        op: replication_contracts::MrfOpKind::Delete,
                        force_delete: true,
                        delete_marker_version_id: None,
                        delete_marker: false,
                        delete_marker_mtime: None,
                        target_delete_marker_version_ids: Default::default(),
                        target_delete_marker_version_ids_corrupt: false,
                        target_arns,
                        force_delete_id: Some(operation_id),
                        force_delete_generation: Some(i64::try_from(generation.unix_timestamp_nanos()).unwrap_or(i64::MAX)),
                        force_delete_local_commit: false,
                        pending_replication_status_writeback: None,
                        carried_target_statuses: Default::default(),
                        carried_target_version_ledger: Default::default(),
                        carried_resync_stamps: Default::default(),
                        carried_expired_retention_rejections: Default::default(),
                        carried_expected_target_statuses: Default::default(),
                        carried_expected_resync_stamps: Default::default(),
                        carried_expected_target_version_ledger: Default::default(),
                        carried_expected_expired_retention_rejections: Default::default(),
                        carried_replication_generation: None,
                    },
                )
                .await
                .map(|_| operation_id)
            })
        }

        pub(crate) fn commit_force_delete_intent(
            store: Arc<crate::storage::storage_api::ECStore>,
            operation_id: Uuid,
        ) -> super::super::BoxFuture<'static, crate::storage::storage_api::Result<()>> {
            Box::pin(async move { crate::storage::storage_api::commit_force_delete_intent(store, operation_id).await })
        }

        /// Test-only counter of `must_replicate_object` invocations.
        ///
        /// Used by white-box regression tests to assert that a single PUT
        /// computes the replication decision exactly once (see
        /// https://github.com/rustfs/backlog/issues/1320). A revert that
        /// re-introduces a second computation makes the count observe 2 and
        /// fails the test.
        #[cfg(test)]
        pub(crate) static MUST_REPLICATE_OBJECT_CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        #[cfg(test)]
        pub(crate) static DELETE_CONFIG_SNAPSHOT_LOADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        #[cfg(test)]
        static SCHEDULED_REPLICATION_DELETES: std::sync::Mutex<Vec<crate::storage::storage_api::StorageDeletedObject>> =
            std::sync::Mutex::new(Vec::new());

        #[cfg(test)]
        pub(crate) fn take_scheduled_replication_deletes() -> Vec<crate::storage::storage_api::StorageDeletedObject> {
            std::mem::take(
                &mut *SCHEDULED_REPLICATION_DELETES
                    .lock()
                    .expect("scheduled replication delete lock should not be poisoned"),
            )
        }

        pub(crate) fn load_delete_config_snapshot<'a>(
            store: &'a crate::storage::storage_api::ECStore,
            bucket: &'a str,
        ) -> super::super::BoxFuture<'a, Result<DeleteReplicationConfigSnapshot, crate::storage::storage_api::StorageError>>
        {
            Box::pin(async move {
                #[cfg(test)]
                DELETE_CONFIG_SNAPSHOT_LOADS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                ReplicationObjectBridge::delete_request_config(store, bucket).await
            })
        }

        pub(crate) fn has_active_delete_rule(snapshot: &DeleteReplicationConfigSnapshot, object: &str) -> bool {
            ReplicationObjectBridge::has_active_delete_rule(snapshot, object)
        }

        pub(crate) fn force_delete_target_set(
            snapshot: &DeleteReplicationConfigSnapshot,
            prefix: &str,
        ) -> Option<(Vec<String>, time::OffsetDateTime)> {
            ReplicationObjectBridge::force_delete_target_set(snapshot, prefix)
        }

        pub(crate) fn delete_replication_version_id(
            replication_source: &crate::storage::storage_api::StorageObjectInfo,
            deleted_delete_marker_version: bool,
        ) -> Option<Uuid> {
            replication_contracts::delete_replication_version_id(
                replication_source.delete_marker,
                replication_source.version_id,
                deleted_delete_marker_version,
            )
        }

        pub(crate) fn must_replicate_object<'a>(
            bucket: &'a str,
            object: &'a str,
            user_defined: &'a HashMap<String, String>,
            user_tags: String,
            status: ReplicationStatusType,
            replication_request: bool,
        ) -> super::super::BoxFuture<'a, ReplicateDecision> {
            must_replicate_with_type(
                bucket,
                object,
                user_defined,
                user_tags,
                status,
                replication_request,
                replication_contracts::ReplicationType::Object,
            )
        }

        pub(crate) fn must_replicate_metadata<'a>(
            bucket: &'a str,
            object: &'a str,
            user_defined: &'a HashMap<String, String>,
            user_tags: String,
            status: ReplicationStatusType,
            replication_request: bool,
        ) -> super::super::BoxFuture<'a, ReplicateDecision> {
            must_replicate_with_type(
                bucket,
                object,
                user_defined,
                user_tags,
                status,
                replication_request,
                replication_contracts::ReplicationType::Metadata,
            )
        }

        fn must_replicate_with_type<'a>(
            bucket: &'a str,
            object: &'a str,
            user_defined: &'a HashMap<String, String>,
            user_tags: String,
            status: ReplicationStatusType,
            replication_request: bool,
            op_type: replication_contracts::ReplicationType,
        ) -> super::super::BoxFuture<'a, ReplicateDecision> {
            Box::pin(async move {
                #[cfg(test)]
                MUST_REPLICATE_OBJECT_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let mopts = ReplicationObjectBridge::must_replicate_options(
                    user_defined,
                    user_tags,
                    status,
                    op_type,
                    replication_request,
                );
                ReplicationObjectBridge::must_replicate(bucket, object, mopts).await
            })
        }

        pub(crate) fn schedule_object_replication(
            oi: crate::storage::storage_api::StorageObjectInfo,
            store: Arc<crate::storage::storage_api::ECStore>,
            dsc: ReplicateDecision,
            notification_bucket_incarnation: Option<Uuid>,
        ) -> super::super::BoxFuture<'static, ()> {
            Box::pin(async move {
                ReplicationObjectBridge::schedule_object(
                    oi,
                    store,
                    dsc,
                    replication_contracts::ReplicationType::Object,
                    notification_bucket_incarnation,
                )
                .await;
            })
        }

        pub(crate) fn schedule_metadata_replication(
            oi: crate::storage::storage_api::StorageObjectInfo,
            store: Arc<crate::storage::storage_api::ECStore>,
            dsc: ReplicateDecision,
            notification_bucket_incarnation: Option<Uuid>,
        ) -> super::super::BoxFuture<'static, ()> {
            Box::pin(async move {
                ReplicationObjectBridge::schedule_object(
                    oi,
                    store,
                    dsc,
                    replication_contracts::ReplicationType::Metadata,
                    notification_bucket_incarnation,
                )
                .await;
            })
        }

        pub(crate) fn schedule_replication_delete(
            delete_object: crate::storage::storage_api::StorageDeletedObject,
            bucket: String,
            event_type: String,
            notification_bucket_incarnation: Option<Uuid>,
        ) -> super::super::BoxFuture<'static, ()> {
            Box::pin(async move {
                #[cfg(test)]
                SCHEDULED_REPLICATION_DELETES
                    .lock()
                    .expect("scheduled replication delete lock should not be poisoned")
                    .push(delete_object.clone());
                ReplicationObjectBridge::schedule_storage_delete(
                    delete_object,
                    bucket,
                    event_type,
                    notification_bucket_incarnation,
                )
                .await;
            })
        }

        pub(crate) fn schedule_replication_deletes(
            delete_objects: Vec<crate::storage::storage_api::StorageDeletedObject>,
            bucket: String,
            event_type: String,
            notification_bucket_incarnation: Option<Uuid>,
        ) -> super::super::BoxFuture<'static, ()> {
            Box::pin(async move {
                #[cfg(test)]
                SCHEDULED_REPLICATION_DELETES
                    .lock()
                    .expect("scheduled replication delete lock should not be poisoned")
                    .extend(delete_objects.iter().cloned());
                ReplicationObjectBridge::schedule_storage_deletes(
                    delete_objects,
                    bucket,
                    event_type,
                    notification_bucket_incarnation,
                )
                .await;
            })
        }

        pub(crate) fn set_deleted_object_replication_state(
            delete_object: &mut crate::storage::storage_api::StorageDeletedObject,
            state: &replication_contracts::ReplicationState,
        ) {
            delete_object.replication_state = Some(replication_contracts::replication_state_to_filemeta(state));
        }

        pub(crate) fn deleted_object_has_pending_replication_delete(
            deleted_object: &crate::storage::storage_api::StorageDeletedObject,
        ) -> bool {
            deleted_object.delete_marker_replication_status()
                == replication_contracts::replication_status_to_filemeta(ReplicationStatusType::Pending)
                || deleted_object.version_purge_status()
                    == replication_contracts::version_purge_status_to_filemeta(VersionPurgeStatusType::Pending)
        }

        pub(crate) fn delete_replication_state_from_config(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
            obj_info: &crate::storage::storage_api::StorageObjectInfo,
            version_id: Option<Uuid>,
            replica: bool,
        ) -> Option<replication_contracts::ReplicationState> {
            let source = replication_contracts::ReplicationDeleteStateSource {
                name: obj_info.name.clone(),
                user_tags: (*obj_info.user_tags).clone(),
                version_id,
                delete_marker: obj_info.delete_marker,
                replica,
            };
            replication_contracts::delete_replication_state_from_config(config, &source)
        }

        /// Replication state for forwarding a replica delete (an inbound
        /// replication request) to this site's own targets.
        ///
        /// Operator rules with ReplicaModifications keep forwarding, so chained
        /// replication A -> B -> C propagates deletes (rustfs#2609). Derived
        /// site-replication rules never do: site replication is a full mesh
        /// where the origin delivers, and MRF-retries, every delete to each
        /// peer itself. Forwarding along a `site-repl-<deploymentId>` rule only
        /// echoes the delete back to the origin, where it removes the origin's
        /// pending-purge version before its own delivery state is written back,
        /// and duplicates it to every other peer (rustfs#9121). MinIO never
        /// re-replicates a replication request at all.
        ///
        /// Rule ids and target ARN shapes are not reserved: an ordinary bucket
        /// target ARN also carries a target id, so an operator rule can match
        /// the derived shape. Only a rule naming a current remote peer in
        /// `site_peer_deployment_ids` is skipped; with site replication
        /// disabled the set is empty and every rule forwards.
        pub(crate) fn replica_delete_fanout_state_from_config(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
            obj_info: &crate::storage::storage_api::StorageObjectInfo,
            version_id: Option<Uuid>,
            site_peer_deployment_ids: &HashSet<String>,
        ) -> Option<replication_contracts::ReplicationState> {
            let is_site_peer_rule = |rule: &rustfs_gateway_types::persistence::PersistedReplicationRule| {
                replication_contracts::site_replication_rule_deployment_id(rule)
                    .is_some_and(|deployment_id| site_peer_deployment_ids.contains(deployment_id))
            };
            if !config.rules.iter().any(is_site_peer_rule) {
                return delete_replication_state_from_config(config, obj_info, version_id, true);
            }

            let mut operator_config = config.clone();
            operator_config.rules.retain(|rule| !is_site_peer_rule(rule));
            delete_replication_state_from_config(&operator_config, obj_info, version_id, true)
        }

        /// Whether `config` has a rule with the derived site-replication shape,
        /// so the replica-delete fan-out needs the current peer set.
        pub(crate) fn has_site_replication_shaped_rule(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
        ) -> bool {
            config
                .rules
                .iter()
                .any(|rule| replication_contracts::site_replication_rule_deployment_id(rule).is_some())
        }

        pub(crate) fn replication_target_arns(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
        ) -> HashSet<String> {
            replication_contracts::replication_target_arns(config)
        }

        pub(crate) fn should_remove_replication_target(
            target_arn: &str,
            is_replication_service: bool,
            target_arns: &HashSet<String>,
        ) -> bool {
            replication_contracts::should_remove_replication_target(target_arn, is_replication_service, target_arns)
        }

        pub(crate) fn should_schedule_delete_replication(
            opts: &crate::storage::storage_api::StorageObjectOptions,
            replication_source: &crate::storage::storage_api::StorageObjectInfo,
            deleted_delete_marker_version: bool,
            version_id_requested: bool,
        ) -> bool {
            replication_contracts::should_schedule_delete_replication(replication_contracts::ReplicationDeleteScheduleInput {
                replication_request: opts.replication_request,
                version_id_requested,
                source_delete_marker: replication_source.delete_marker,
                source_replication_status: &replication_source.replication_status,
                source_version_purge_status: &replication_source.version_purge_status,
                deleted_delete_marker_version,
            })
        }

        pub(crate) fn should_use_existing_delete_replication_info(
            opts: &crate::storage::storage_api::StorageObjectOptions,
            version_id_requested: bool,
        ) -> bool {
            replication_contracts::should_use_existing_delete_replication_info(version_id_requested, opts.delete_marker)
        }

        pub(crate) fn validate_replication_config_target_arns<'a>(
            configured_arns: impl Iterator<Item = &'a str>,
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
        ) -> Result<(), ReplicationTargetValidationError> {
            replication_contracts::validate_replication_config_target_arns(configured_arns, config)
        }

        pub(crate) fn unsupported_replication_config_field(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
        ) -> Option<&'static str> {
            replication_contracts::unsupported_replication_config_field(config)
        }

        pub(crate) fn invalid_replication_config_status_field(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
        ) -> Option<&'static str> {
            replication_contracts::invalid_replication_config_status_field(config)
        }

        pub(crate) type ReplicationConfigStructureError = replication_contracts::ReplicationConfigStructureError;

        pub(crate) fn validate_replication_config_structure(
            config: &rustfs_gateway_types::persistence::PersistedReplicationConfiguration,
        ) -> Result<(), ReplicationConfigStructureError> {
            replication_contracts::validate_replication_config_structure(config)
        }
    }

    pub(crate) mod tagging {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::tagging::decode_tags;
    }

    pub(crate) mod target {
        #[cfg(test)]
        pub(crate) type BucketTarget = crate::storage::storage_api::ecstore_bucket::target::BucketTarget;
        pub(crate) type BucketTargetType = crate::storage::storage_api::ecstore_bucket::target::BucketTargetType;
        pub(crate) type BucketTargets = crate::storage::storage_api::ecstore_bucket::target::BucketTargets;
    }

    pub(crate) mod utils {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::utils::{BucketConfigXml, serialize};
    }

    pub(crate) mod versioning_sys {
        pub(crate) type BucketVersioningSys = crate::storage::storage_api::ecstore_bucket::versioning_sys::BucketVersioningSys;
    }
}

pub(crate) mod concurrency {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::concurrency_consumer::SNOWBALL_MEMBER_COMMIT_LIMIT;
    pub(crate) use crate::storage::storage_api::concurrency_consumer::{
        ConcurrencyManager, CopyInLockReconcile, CopyPrelockAdmission, DiskReadAdmission, ForegroundWriteAdmission,
        ForegroundWriteRejectionReason, GetObjectGuard, IoQueueStatus, IoStrategy, PutObjectGuard, SNOWBALL_STAGING_BYTES_LIMIT,
        get_concurrency_aware_buffer_size, get_concurrency_manager,
    };
}

pub(crate) mod compression {
    pub(crate) use crate::storage::storage_api::ecstore_compression::DISK_COMPRESSION_EXCLUDED_CONTENT_TYPES;
    pub(crate) use crate::storage::storage_api::ecstore_compression::{
        MIN_DISK_COMPRESSIBLE_SIZE, is_disk_compressible, is_multipart_disk_compression_enabled,
    };
}

pub(crate) mod deadlock_detector {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::deadlock_detector_consumer::RequestHangDetectionPolicy;
    pub(crate) use crate::storage::storage_api::deadlock_detector_consumer::{DeadlockDetector, get_deadlock_detector};
}

pub(crate) mod error {
    pub(crate) use crate::storage::storage_api::{
        StorageError, is_err_bucket_not_found, is_err_object_not_found, is_err_version_not_found,
    };

    pub(crate) type Error = StorageError;
}

pub(crate) mod head_prefix {
    pub(crate) use crate::storage::storage_api::head_prefix_consumer::{
        head_prefix_not_found_message, probe_prefix_has_children,
    };
}

pub(crate) mod helper {
    pub(crate) use crate::storage::storage_api::helper_consumer::{
        DetachedMutationOwnerGuard, OperationHelper, build_owned_event_resp_elements, run_owned_mutation,
        spawn_background_with_context, spawn_delivery_with_context, spawn_detached_mutation_owner,
    };
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::helper_consumer::{
        MutationCompletionProbe, capture_mutation_event_for_test, pause_committed_mutation_for_test,
    };
}

pub(crate) mod io {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::{DecryptReader, EncryptReader, HardLimitReader, boxed_reader};
    pub(crate) use crate::storage::storage_api::{
        DynReader, EtagAlgorithm, HashReader, WriteEncryption, WritePlan, compression_metadata_value, wrap_reader,
    };
}

pub(crate) mod options {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::options_consumer::{VERSIONING_CONFIG_LOOKUPS, filter_object_metadata};
    pub(crate) use crate::storage::storage_api::options_consumer::{
        collect_object_metadata_btree, copy_dst_opts_with_replication_authorization, copy_src_opts, del_opts_with_versioning,
        extract_metadata, extract_metadata_from_mime, extract_metadata_from_mime_with_object_name,
        get_complete_multipart_upload_opts_with_replication_authorization, get_content_sha256_with_query, get_opts,
        has_replication_retention_update, namespace_reserved_user_metadata, normalize_content_encoding_for_storage,
        preserve_unclassified_user_metadata, put_opts_with_bucket_metadata, put_opts_with_replication_authorization,
        validate_archive_content_encoding,
    };
}

pub(crate) mod request_context {
    pub(crate) use crate::storage::storage_api::request_context_consumer::{RequestContext, spawn_traced, spawn_traced_join};
}

pub(crate) mod sse {
    pub(crate) use crate::storage::storage_api::sse_consumer::{
        DecryptionRequest, EncryptionRequest, PrepareEncryptionRequest, SseKmsPrincipal, apply_bucket_default_lock_retention,
        authorize_sse_kms_multipart_write, authorize_sse_kms_object_read, classify_sse_read_response,
        extract_server_side_encryption_from_headers, get_buffer_size_opt_in, load_bucket_object_lock_config_state,
        project_sse_read_response_headers, resolve_bucket_object_lock_config_state, sse_decryption, sse_encryption,
        sse_prepare_encryption, validate_bucket_object_lock_enabled_state,
    };
    pub(crate) use crate::storage::storage_api::sse_consumer::{
        EncryptionKeyKind, EncryptionMaterialExt, SseKmsPrincipalExt, bucket_default_write_sse, build_ssec_read_headers,
        encryption_material_to_metadata, extract_ssec_params_from_headers, extract_ssekms_context_from_headers,
        map_get_object_reader_error, mark_encrypted_multipart_metadata, multipart_completion_authorization,
        requested_sse_kms_key_id, stored_ssec_metadata,
    };
    pub(crate) use crate::storage::storage_api::sse_consumer::{
        KmsKeyAuthorizer, ManagedSseRuntime, managed_read_encryption_resolver, sse_error,
    };
}

pub(crate) mod set_disk {
    pub(crate) use crate::storage::storage_api::{
        get_lock_acquire_timeout, get_object_disk_read_timeout, is_valid_storage_class,
    };
}

pub(crate) mod storage_class {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_config::storageclass::{RRS, STANDARD_IA};
    pub(crate) use crate::storage::storage_api::ecstore_config::storageclass::{STANDARD, effective_class};
}

pub(crate) mod timeout_wrapper {
    pub(crate) use crate::storage::storage_api::timeout_wrapper_consumer::{GetObjectTimeoutPolicy, RequestTimeoutWrapper};
}

pub(crate) mod s3_api {
    pub(crate) mod bucket {
        pub(crate) use crate::storage::storage_api::s3_api_consumer::bucket::{
            ListObjectVersionsParams, ListObjectsV2Params, encode_list_objects_v2_continuation_token,
            parse_list_object_versions_params, parse_list_objects_v2_params,
        };
        pub(crate) use crate::storage::storage_api::s3_api_consumer::common::rustfs_owner;
        pub(crate) use crate::storage::storage_api::s3_api_consumer::common::{RUSTFS_OWNER_DISPLAY_NAME, RUSTFS_OWNER_ID};
    }

    pub(crate) mod multipart {
        pub(crate) use crate::storage::storage_api::s3_api_consumer::multipart::{
            ListMultipartUploadsParams, parse_list_multipart_uploads_params, parse_list_parts_params,
            parse_list_parts_params_with_aws_bounds, parse_upload_part_number,
        };
    }

    pub(crate) mod tagging {
        pub(crate) use crate::storage::storage_api::s3_api_consumer::tagging::{
            parse_copy_object_tags, resolve_copy_object_tags,
        };
    }
}

pub(crate) mod admin_usecase {
    pub(crate) mod contract {
        pub(crate) mod bucket {
            pub(crate) use super::super::super::storage_contracts::{BucketOperations, BucketOptions};
        }

        pub(crate) use super::super::storage_contracts::StorageAdminApi;
    }

    pub(crate) use super::{admin, capacity, data_usage};
    pub(crate) use crate::storage::storage_api::{ECStore, EndpointServerPools, StorageError};
}

pub(crate) mod managed {
    pub(crate) use crate::storage::storage_api::managed::{
        AccountNamespaceId, BUCKET_TAGGING_CONFIG, BucketHandle, BucketIdentityError, BucketIncarnation,
        BucketIncarnationFenceGuard, BucketKind, BucketMetadata, BucketPublicName, ConfigState, ManagedBucketConfigMutation,
        ManagedBucketPrecheckError, ManagedBucketRetirementOutcome, ManagedObjectAccess, ManagedObjectOperation, StorageBucketId,
        acquire_bucket_incarnation_fence, get_bucket_metadata, load_vector_bucket_metadata_for_recovery,
        make_reserved_vector_bucket, mutate_managed_bucket_config_with_precheck, recover_managed_bucket_cleanup,
        recover_retired_managed_bucket_cleanup, retire_managed_bucket_with_precheck, validate_bucket_incarnation_fence,
    };
    pub(crate) use crate::storage::storage_api::managed::{BUCKET_VECTOR_STORAGE_PREFIX, is_vector_pagination_session};
    pub(crate) use crate::storage::storage_api::managed::{DeleteAccounting, HealOpts};
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::managed::{ManagedTableId, make_managed_bucket};
}

pub(crate) mod vector_usecase {
    pub(crate) use super::access::ReqInfo;
    pub(crate) use super::bucket::utils::serialize;
    pub(crate) use super::helper::{OperationHelper, run_owned_mutation};
    #[cfg(test)]
    pub(crate) use super::request_context::RequestContext;
    #[cfg(test)]
    pub(crate) use super::storage_contracts::NamespaceLocking;
    pub(crate) use crate::storage::storage_api::StorageError;
}

pub(crate) mod bucket_usecase {
    pub(crate) mod contract {
        pub(crate) mod bucket {
            #[cfg(test)]
            pub(crate) use super::super::super::storage_contracts::DeleteBucketOptions;
            pub(crate) use super::super::super::storage_contracts::{
                BucketOperations, BucketOptions, MakeBucketOptions, NamespaceLocking,
            };
        }

        pub(crate) mod list {
            pub(crate) use super::super::super::storage_contracts::{ListObjectVersionsInfo, ListObjectsV2Info, ListOperations};
        }

        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::ObjectOperations;
        }
    }

    pub(crate) use super::{access, bucket, error, helper, request_context, s3_api, sse};
    pub(crate) use crate::storage::storage_api::{
        ECStore, StorageObjectInfo, StorageObjectOptions, get_lock_acquire_timeout, get_validated_store,
        validate_list_object_unordered_with_delimiter, validate_website_configuration,
    };
}

pub(crate) mod express_usecase {
    pub(crate) mod contract {
        pub(crate) mod bucket {
            pub(crate) use super::super::super::storage_contracts::{BucketOperations, BucketOptions};
        }

        pub(crate) mod http {
            pub(crate) use super::super::super::storage_contracts::HTTPPreconditions;
        }

        pub(crate) mod namespace {
            pub(crate) use super::super::super::storage_contracts::NamespaceLocking;
        }

        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::{ObjectIO, ObjectOperations};
        }

        pub(crate) mod range {
            pub(crate) use super::super::super::storage_contracts::HTTPRangeSpec;
        }
    }

    pub(crate) use super::bucket::metadata_sys;
    pub(crate) use super::bucket::versioning_sys::BucketVersioningSys;
    pub(crate) use super::capacity::PoolMeta;
    #[cfg(test)]
    pub(crate) use super::capacity::{PoolDecommissionInfo, PoolStatus};
    pub(crate) use super::error::{StorageError, is_err_bucket_not_found, is_err_object_not_found, is_err_version_not_found};
    pub(crate) use super::options::get_opts;
    pub(crate) use super::runtime::NotificationSys;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::utils::check_valid_bucket_name_strict;
    pub(crate) use crate::storage::storage_api::ecstore_object::WriteCompletion;
    pub(crate) use crate::storage::storage_api::ecstore_storage::DirectoryPublication;
    pub(crate) use crate::storage::storage_api::{
        ECStore, GetObjectReader, RUSTFS_META_BUCKET, StorageObjectOptions, StoragePutObjReader,
    };
}

pub(crate) mod object_usecase {
    pub(crate) fn head_cors_headers<'a>(
        bucket: &'a str,
        method: &'a http::Method,
        headers: &'a http::HeaderMap,
    ) -> super::BoxFuture<'a, Option<http::HeaderMap>> {
        Box::pin(async move {
            crate::storage_api::server::layer::apply_cors_headers(
                bucket,
                method,
                &crate::server::cors::CorsRequest::from_headers(headers),
            )
            .await
        })
    }
    pub(crate) use super::storage_contracts::object::DeleteObjectCondition;
    pub(crate) use crate::storage::storage_api::ecstore_object::{WriteCommitGuard, WriteCompletion};

    pub(crate) mod object_cache {
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_object::GetObjectBodySource;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_object::lookup_get_object_body_cache_hook;
        pub(crate) use crate::storage::storage_api::ecstore_object::{
            GetObjectBodyCacheHookLookup, GetObjectReadCondition, GetObjectReadMetadata, get_object_body_cache_plaintext_len,
            with_get_object_read_condition,
        };
        pub(crate) use crate::storage::storage_api::{evaluate_read_preconditions, has_read_preconditions};
    }

    /// Process-wide runtime facts the object use case reads (cuObject S3-over-RDMA addressing).
    /// ECStore surface of the S3-over-RDMA object transport.
    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    pub(crate) use crate::storage::storage_api::ecstore_rdma as rdma;

    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    pub(crate) mod runtime {
        pub(crate) use super::super::runtime::get_global_endpoints_opt;
        #[cfg(not(feature = "nixl"))]
        pub(crate) use super::super::runtime::global_rustfs_port;
    }

    pub(crate) mod contract {
        pub(crate) mod http {
            pub(crate) use super::super::super::storage_contracts::HTTPPreconditions;
        }

        pub(crate) mod namespace {
            pub(crate) use super::super::super::storage_contracts::NamespaceLocking;
        }

        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::{ListOperations, ObjectIO, ObjectOperations};
        }

        pub(crate) mod range {
            pub(crate) use super::super::super::storage_contracts::{HTTPRangeSpec, PartSlice};
        }
    }

    pub(crate) use super::{
        access, bucket, compression, concurrency, data_usage, deadlock_detector, error, head_prefix, helper, io, options,
        request_context, s3_api, set_disk, sse, storage_class, timeout_wrapper,
    };
    pub(crate) use crate::storage::storage_api::{
        CurrentObjectSnapshot, DEFAULT_EC_BLOCK_SIZE, EC_BLOCK_SIZE_HINT_INTERNAL_SUFFIX, EC_BLOCK_SIZE_HINT_METADATA_KEY,
        EC_BLOCK_SIZE_HINT_REASON_HEADER, EC_BLOCK_SIZE_HINT_STATUS_HEADER, EC_BLOCK_SIZE_RESPONSE_HEADER, ECStore,
        EcBlockSizeHintOutcome, GetObjectReader, OldCurrentSize, RFC1123, StorageDeletedObject, StorageObjectInfo,
        StorageObjectLockDeleteOptions, StorageObjectOptions, StorageObjectToDelete, StoragePutObjReader, check_preconditions,
        check_preconditions_with_etag, parse_object_lock_legal_hold_native, parse_object_lock_retention_native,
        parse_part_number_i32_to_usize, remove_object_lock_metadata_for_copy, resolve_ec_block_size_hint,
        strip_managed_encryption_metadata, validate_bucket_exists, validate_new_object_key, validate_object_key,
        validate_sse_headers_for_read, validate_sse_headers_for_write, validate_ssec_for_read,
    };
    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    pub(crate) use crate::storage::storage_api::{
        StorageGetObjectSink, StorageGetObjectSinkSegments, StorageGetObjectSinkWriter,
    };
}

pub(crate) mod object_meta_usecase {
    pub(crate) mod contract {
        pub(crate) use super::super::storage_contracts::object::ObjectLockRetentionOptions;
        pub(crate) use super::super::storage_contracts::{BucketOperations, BucketOptions, ObjectOperations};
    }

    pub(crate) use crate::storage::storage_api::check_retention_for_modification;

    pub(crate) use crate::storage::storage_api::ecfs_consumer::object_lock::{
        load_bucket_object_lock_config_state, validate_bucket_object_lock_enabled, validate_bucket_object_lock_enabled_for_read,
        validate_bucket_object_lock_enabled_state,
    };
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::validate_tag_set_entries;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::tagging::{
        decode_tags as decode_stored_tags, encode_tags as encode_stored_tags,
    };
    pub(crate) use crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi;
    pub(crate) use crate::storage::storage_api::ecstore_disk::with_background_resource_unit;
    pub(crate) use crate::storage::storage_api::parse_object_version_id;
    pub(crate) use crate::storage::storage_api::rpc_consumer::http_service::with_rpc_background_request;
}

pub(crate) mod multipart_usecase {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::access_consumer::authorize_get_part;
    pub(crate) use crate::storage::storage_api::access_consumer::{authorize_get_part_active, authorize_get_part_version};

    pub(crate) mod contract {
        #[cfg(test)]
        pub(crate) mod http {
            pub(crate) use super::super::super::storage_contracts::HTTPPreconditions;
        }

        pub(crate) mod multipart {
            pub(crate) use super::super::super::storage_contracts::multipart::ListPartsOwner;
            pub(crate) use super::super::super::storage_contracts::{
                CompletePart, ListMultipartsInfo, ListPartsInfo, MultipartInfo, MultipartOperations, MultipartUploadResult,
            };
            pub(crate) use super::super::super::storage_contracts::{MultipartAbortAuthorization, MultipartOwner};
            pub(crate) use crate::storage::storage_api::s3_api_consumer::multipart::contract::multipart::MAX_MULTIPART_PART_NUMBER;
        }

        pub(crate) mod object {
            #[cfg(test)]
            pub(crate) use super::super::super::storage_contracts::ObjectIO;
            pub(crate) use super::super::super::storage_contracts::ObjectOperations;
        }

        pub(crate) mod range {
            pub(crate) use super::super::super::storage_contracts::HTTPRangeSpec;
        }
    }

    #[cfg(test)]
    pub(crate) use super::request_context;
    pub(crate) use super::{
        access, bucket, compression, data_usage, error, helper, io, options, s3_api, set_disk, sse, storage_class,
    };
    pub(crate) use crate::storage::storage_api::{
        ActiveMultipartPart, CompletedMultipartObject, DEFAULT_EC_BLOCK_SIZE, EC_BLOCK_SIZE_HINT_INTERNAL_SUFFIX,
        EC_BLOCK_SIZE_HINT_METADATA_KEY, EC_BLOCK_SIZE_HINT_REASON_HEADER, EC_BLOCK_SIZE_HINT_STATUS_HEADER,
        EC_BLOCK_SIZE_RESPONSE_HEADER, ECStore, EcBlockSizeHintOutcome, GetObjectReader, StorageObjectInfo, StorageObjectOptions,
        StoragePutObjReader, resolve_ec_block_size_hint, validate_bucket_exists, validate_new_object_key, validate_object_key,
        validate_sse_headers_for_read, validate_ssec_for_read,
    };
}

pub(crate) mod select_object {
    pub(crate) use super::{options, request_context, sse};
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::StorageError;
    pub(crate) use crate::storage::storage_api::{
        StoragePrepareSelectObjectSnapshotError, StorageSelectObjectSnapshot, bind_select_bucket_key_reader, get_validated_store,
        validate_sse_headers_for_read, validate_ssec_for_read,
    };
}

/// The storage items the owned/legacy authorization parity tests drive.
#[cfg(test)]
pub(crate) mod owned_parity {
    pub(crate) use crate::storage::storage_api::owned_parity_consumer::{
        AuthorizationRequest, DenialAuditor, DenialRateLimiter, DenialScope, PostObjectPolicyHeaders, PostObjectRequestMarker,
        ReqInfo, RequestContext, RequestedCopySource, RequestedObjectLegalHold, RequestedObjectLockRetainUntil,
        RequestedObjectLockRetention, RequestedObjectTags, SUPPRESSED_DENIALS_TAG, authorization_denial_entry_for_view,
        authorize_bucket_config_mutation, authorize_create_bucket, authorize_delete_bucket, authorize_object_request,
        authorize_replication_only_put_headers, authorize_staged_multipart_part, authorize_write_etag_condition,
        bucket_config_mutation_incarnation, parity_test_support, replication_request_authorized,
    };
    pub(crate) use crate::storage::storage_api::owned_parity_consumer::{
        authorize_delete_object_tagging, authorize_put_object_acl, authorize_put_object_tagging,
    };
}

pub(crate) mod context {
    #[cfg(test)]
    pub(crate) use super::EndpointServerPools;
    pub(crate) use super::bucket;
    pub(crate) use super::helper::OperationHelper;
    pub(crate) use super::runtime;
    pub(crate) use crate::storage::storage_api::access_consumer::{
        AuditRequestView, AuthorizationRequest, DenialAuditor, DenialScope, authorize_request_core,
    };
    pub(crate) use crate::storage::storage_api::access_consumer::{
        BucketConfigMutationSnapshot, BucketGenerationGuard, CopySourceBucketGenerationGuard, MultipartSseConditions,
        MultipartSseOperation, MultipartStagingOperation, ObjectTagConditions, OdmReadGenerationGuard,
        PendingDeleteBucketGenerationGuard, PostObjectPolicyHeaders, PostObjectRequestMarker, ReqInfo, RequestedCopySource,
        RequestedObjectLegalHold, RequestedObjectLockRetainUntil, RequestedObjectLockRetention, RequestedObjectTags,
        StagedMultipartPartAuthorization, TableDataPlaneListAccess, TableDataPlanePublicationGuards,
    };
    pub(crate) use crate::storage::storage_api::request_context_consumer::RequestContext;
    #[cfg(feature = "internode-transport")]
    pub(crate) use crate::storage::storage_api::rpc_consumer::InstalledControlService;
    pub(crate) use crate::storage::storage_api::{BootstrapLocalTarget, ECStore, EndpointServerPools, InstanceContext};
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::{Endpoint, Endpoints, PoolEndpoints};
}

pub(crate) mod table_usecase {
    pub(crate) mod contract {
        pub(crate) mod bucket {
            pub(crate) use super::super::super::storage_contracts::{
                BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions,
            };
        }

        #[cfg(test)]
        pub(crate) mod namespace {
            pub(crate) use super::super::super::storage_contracts::NamespaceLocking;
        }
    }

    pub(crate) use super::access::ReqInfo;
    pub(crate) use super::error::StorageError;
    pub(crate) use super::request_context::RequestContext;
    pub(crate) use crate::storage::storage_api::ECStore;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::table_catalog_path_hash;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::utils::check_valid_bucket_name_strict;
    pub(crate) use crate::storage::storage_api::ecstore_object::WriteCommitGuard;
}

#[cfg(test)]
pub(crate) mod test {
    pub(crate) use super::EndpointServerPools;
    pub(crate) use crate::storage::storage_api::RUSTFS_META_BUCKET;
    pub(crate) mod contract {
        pub(crate) mod bucket {
            pub(crate) use super::super::super::storage_contracts::{
                BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions,
            };
        }

        pub(crate) mod heal {
            pub(crate) use super::super::super::storage_contracts::HealOperations;
        }

        pub(crate) mod list {
            pub(crate) use super::super::super::storage_contracts::ListOperations;
        }

        pub(crate) mod multipart {
            pub(crate) use super::super::super::storage_contracts::MultipartOperations;
        }

        pub(crate) mod namespace {
            pub(crate) use super::super::super::storage_contracts::NamespaceLocking;
        }

        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::{ObjectIO, ObjectOperations};
        }
    }

    pub(crate) use super::access::ReqInfo;
    pub(crate) use super::options::VERSIONING_CONFIG_LOOKUPS;
    #[cfg(not(windows))]
    pub(crate) use crate::storage::storage_api::all_local_disk_path;
    #[cfg(not(windows))]
    pub(crate) use crate::storage::storage_api::ecstore_disk::RUSTFS_META_MULTIPART_BUCKET;
    pub(crate) use crate::storage::storage_api::test_consumer::authorize_head_object;
    pub(crate) use crate::storage::storage_api::{
        LocalPublicationPause, LocalPublicationStage, ReadOptions, StorageDiskRpcExt, find_local_disk_by_ref,
    };
    pub(crate) mod sse {
        pub(crate) use crate::storage::storage_api::ecstore_object::{EncryptionResolutionError, EncryptionResolutionErrorKind};
        pub(crate) use crate::storage::storage_api::test_consumer::sse::{
            KmsKeyAuthorizer, LocalSseDekProvider, RecordingKmsKeyAuthorizer, SseDekProvider, SseError, TestAuthorizationHooks,
            kms_sse_dek_provider_for_test, reset_sse_dek_provider, set_sse_dek_provider_for_test, sse_kms_object_metadata,
        };
    }
    pub(crate) use super::{bucket, runtime};
    pub(crate) mod data_usage {
        pub(crate) use super::super::data_usage::*;
    }
    pub(crate) use crate::storage::storage_api::bootstrap_instance_ctx;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::install_all_v6_fleet_capability_proof;
    pub(crate) use crate::storage::storage_api::test_consumer::{
        DeleteAfterObjectLockSnapshotBarrier, get_global_bucket_metadata_sys, set_bucket_metadata,
    };
    pub(crate) use crate::storage::storage_api::{
        ECStore, Endpoint, Endpoints, InstanceContext, PoolEndpoints, StorageObjectInfo, StorageObjectOptions,
        StoragePutObjReader,
    };
    pub(crate) mod set_disk {
        pub(crate) use crate::storage::storage_api::ecstore_set_disk::{
            ConditionalReadBenchmarkMetadataGuard, MultipartCommitBarrier, MultipartCommitPause, PutObjectCommitBarrier,
            PutObjectCommitPause, fail_next_quota_ledger_save_for_test, initialize_quota_ledger_for_test,
            retry_quota_reconciliation_for_test,
        };
    }

    pub(crate) mod quota_observation {
        use std::sync::Arc;

        pub(crate) use super::super::error::is_err_object_not_found;

        pub(crate) type IdentityReadGuard =
            crate::storage::storage_api::ecstore_bucket::metadata_sys::ScannerBucketIncarnationReadGuard;
        pub(crate) use crate::storage::storage_api::{ECStore, StorageError};

        pub(crate) fn identity_read_guard<'a>(
            bucket: &'a str,
            incarnation: uuid::Uuid,
            instance_id: uuid::Uuid,
        ) -> super::super::BoxFuture<'a, Result<IdentityReadGuard, StorageError>> {
            Box::pin(async move {
                crate::storage::storage_api::ecstore_bucket::metadata_sys::acquire_scanner_bucket_incarnation_read_fence(
                    bucket,
                    incarnation,
                    instance_id,
                )
                .await
            })
        }

        pub(crate) fn persisted_bucket_metadata<'a>(
            store: &'a ECStore,
            bucket: &'a str,
        ) -> super::super::BoxFuture<'a, Result<Arc<super::super::managed::BucketMetadata>, StorageError>> {
            Box::pin(async move { store.get_bucket_metadata_from_disk(bucket).await })
        }

        pub(crate) fn lock_timeout() -> std::time::Duration {
            crate::storage::storage_api::get_lock_acquire_timeout()
        }
    }

    pub(crate) mod metadata_sys {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::ConfigWriteLockProbe;
    }
}
