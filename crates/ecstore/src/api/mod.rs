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

//! Explicit ECStore public facades for outer crate compatibility boundaries.

pub mod diagnostic {
    /// Shared trace target for request, lock-window and drive timing diagnostics.
    pub const DELETE_TIMING_TARGET: &str = "rustfs_ecstore::delete_timing";

    #[cfg(feature = "diagnostic-read-version-caller")]
    pub use crate::cluster::rpc::runtime_sources::{
        current_read_version_entry_source, observe_read_version_context_boundary, with_captured_read_version_context,
        with_read_version_entry, with_read_version_spawn_context,
    };
    #[cfg(feature = "diagnostic-local-batch")]
    pub use crate::diagnostics::batch_read_diagnostics::{current_request_id, in_request_context, request_context};
    #[cfg(feature = "diagnostic-read-version-caller")]
    pub use rustfs_io_metrics::internode_metrics::{ReadVersionContextBoundary, ReadVersionEntrySource};
}

pub mod admin {
    pub use crate::diagnostics::admin_server_info::{
        get_local_server_property, get_online_offline_disks_stats, get_server_info, get_server_info_with_inventory,
    };
    pub use crate::store::{HistoricalMarkerHealReport, HistoricalMarkerHealRequest, HistoricalMarkerHealTransaction};
}

pub mod bitrot {
    pub use crate::io_support::bitrot::{create_bitrot_reader, create_bitrot_writer};
}

pub mod bucket {
    pub use crate::store::{BucketIncarnationFenceGuard, ManagedBucketRetirementOutcome};
    pub mod bandwidth {
        pub mod monitor {
            pub use crate::bucket::bandwidth::monitor::{BandwidthDetails, Monitor};
        }
    }

    pub mod bucket_target_sys {
        pub use crate::bucket::bucket_target_sys::{
            AdvancedPutOptions, BucketTargetError, BucketTargetSys, PutObjectOptions, RemoveObjectOptions, S3ClientError,
            SsecPassthroughCapability, TargetClient, VersionIdentityCapability, append_version_id_query,
            resolve_delete_api_version_id,
        };
    }

    pub mod lifecycle {
        pub mod legacy_transition_state_reconcile {
            pub use crate::bucket::lifecycle::legacy_transition_state_reconcile::{
                LegacyTransitionStateCopyRepresentation, LegacyTransitionStateMetadataAlias, LegacyTransitionStateReconcileError,
                LegacyTransitionStateReconcileOutcome, LegacyTransitionStateReconcileReadiness,
                LegacyTransitionStateReconcileRequest, LegacyTransitionStateReconcileResponse,
                LegacyTransitionStateReconcileSelector, LegacyTransitionStateSetRepresentation, LegacyTransitionStateSource,
                LegacyTransitionStateTarget,
            };
        }

        pub mod bucket_lifecycle_audit {
            pub use crate::bucket::lifecycle::bucket_lifecycle_audit::LcEventSrc;
        }

        pub mod bucket_lifecycle_ops {
            pub use rustfs_lifecycle::{RestoreOutputLocation, RestoreRequest, RestoreS3Location, RestoreTag, RestoreTagging};

            pub use crate::bucket::lifecycle::bucket_lifecycle_ops::{
                ExpiryState, LifecycleOps, ManualTransitionCancelCheck, ManualTransitionProgressSink,
                ManualTransitionQueueSnapshot, ManualTransitionRunExecution, ManualTransitionRunOptions,
                ManualTransitionRunReport, RestoreRequestOps, TransitionState, TransitionedObject, apply_expiry_rule,
                apply_transition_rule, apply_transition_rule_with_incarnation, enqueue_expiry_for_existing_objects,
                enqueue_transition_for_existing_objects, enqueue_transition_for_existing_objects_scoped,
                enqueue_transition_for_existing_objects_scoped_with_cancel, enqueue_transition_immediate,
                expire_transitioned_object, get_global_expiry_state, get_global_transition_state, init_background_expiry,
                lifecycle_version_delete_target, manual_transition_queue_snapshot, post_restore_opts,
                run_stale_multipart_upload_cleanup_once, validate_transition_tier,
            };
        }

        pub mod manual_transition_job {
            pub use crate::bucket::lifecycle::manual_transition_job::{
                ManualTransitionJobRecord, ManualTransitionJobState, ManualTransitionScopeAdmission,
                ManualTransitionScopeAdmissionClaim, claim_manual_transition_scope_admission,
                delete_manual_transition_scope_admission_if_current, load_manual_transition_job_record,
                load_manual_transition_job_record_with_etag, load_manual_transition_scope_admission,
                manual_transition_job_lease_expired, manual_transition_scope_admission_lease_expired,
                manual_transition_scope_key, persist_manual_transition_job_progress,
                persist_manual_transition_job_progress_if_owned, renew_manual_transition_job_lease,
                renew_manual_transition_job_lease_if_owned, request_manual_transition_job_cancel,
                save_manual_transition_job_record, save_manual_transition_job_record_if_current,
                save_manual_transition_scope_admission_if_absent, update_manual_transition_job_record,
            };
        }

        pub mod recovery_control {
            pub use crate::bucket::lifecycle::recovery_control::{
                IlmRecoveryClassification, IlmRecoveryControlPage, IlmRecoveryControlView, IlmRecoveryProtocol,
                inspect_recovery_control, list_recovery_controls,
            };
        }

        pub mod recovery_disposition {
            pub use crate::bucket::lifecycle::recovery_disposition::{
                IlmRecoveryDispositionExecutionOutcome, IlmRecoveryDispositionReasonCode, IlmRecoveryDispositionState,
                dry_run_recovery_disposition, execute_recovery_disposition,
            };
        }

        pub mod recovery_export {
            pub use crate::bucket::lifecycle::recovery_export::{
                IlmRecoveryExportCreated, IlmRecoveryExportObservation, create_recovery_export,
                inspect_recovery_export_observation, load_recovery_export,
            };
        }

        pub mod transition_transaction {
            pub use crate::bucket::lifecycle::transition_transaction::{
                TransitionOperatorDeleteResult, TransitionOperatorError, TransitionOperatorProbe, TransitionOperatorStatus,
                TransitionReconcileStep, TransitionRecoveryRetryResult, TransitionRecoveryRetryStatus,
                delete_transition_candidate_for_operator, finalize_missing_transition_transaction_for_operator,
                inspect_transition_recovery_retry_for_operator, inspect_transition_transaction_for_operator,
                reconcile_transition_transaction_if_current, retry_transition_recovery_for_operator,
            };
            #[cfg(feature = "test-util")]
            pub use crate::bucket::lifecycle::transition_transaction::{
                TransitionTransactionRecoveryStats, recover_transition_transaction_records,
                recover_transition_transaction_records_at,
            };
        }

        pub mod evaluator {
            pub use crate::bucket::lifecycle::evaluator::Evaluator;
        }

        #[allow(clippy::module_inception)]
        pub mod lifecycle {
            pub use crate::bucket::lifecycle::lifecycle::{
                Event, ExpirationOptions, IlmAction, LIFECYCLE_MALFORMED_XML_ERROR_KIND, Lifecycle, LifecycleCalculate,
                ObjectOpts, RuleValidate, TRANSITION_COMPLETE, TRANSITION_PENDING, TransitionOptions, expected_expiry_time,
                format_lifecycle_date, object_opts_from_object_info, parse_lifecycle_date,
            };
        }

        pub mod rule {
            pub use crate::bucket::lifecycle::rule::{Filter, NoncurrentVersionTransitionOps, TransitionOps};
        }

        pub mod tier_free_version_recovery {
            pub use crate::bucket::lifecycle::tier_free_version_recovery::{
                TierCleanupRetryReport, TierCleanupRetryStatus, retry_tier_free_version_cleanup,
            };
        }

        pub mod tier_delete_journal {
            #[cfg(feature = "test-util")]
            pub use crate::bucket::lifecycle::tier_delete_journal::recover_tier_delete_journal_entries;
            pub use crate::bucket::lifecycle::tier_delete_journal::{
                persist_tier_delete_journal_entry, record_tier_delete_journal_backend_identity,
            };

            #[cfg(feature = "test-util")]
            pub mod test_util {
                /// Model a single-node, all-v6 fleet after its capability probe has completed.
                ///
                /// Call this only once while constructing an isolated test store, before any
                /// tier-delete journal permit or background worker can be active.
                pub fn install_all_v6_fleet_capability_proof() {
                    crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
                }
            }
        }

        pub mod tier_last_day_stats {
            pub use crate::bucket::lifecycle::tier_last_day_stats::{DailyAllTierStats, LastDayTierStats, TierDailyStatsWire};
        }

        pub mod tier_sweeper {
            pub use crate::bucket::lifecycle::tier_sweeper::{
                Jentry, transitioned_delete_journal_entry, transitioned_force_delete_journal_entry,
            };
        }
    }

    pub mod metadata {
        pub use crate::bucket::metadata::{
            BUCKET_ACCELERATE_CONFIG, BUCKET_CORS_CONFIG, BUCKET_LIFECYCLE_CONFIG, BUCKET_LOGGING_CONFIG,
            BUCKET_NOTIFICATION_CONFIG, BUCKET_POLICY_CONFIG, BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG, BUCKET_QUOTA_CONFIG_FILE,
            BUCKET_REPLICATION_CONFIG, BUCKET_REQUEST_PAYMENT_CONFIG, BUCKET_SSECONFIG, BUCKET_TABLE_CATALOG_META_PREFIX,
            BUCKET_TABLE_CATALOG_TABLE_BUCKETS_PREFIX, BUCKET_TABLE_CONFIG, BUCKET_TABLE_RESERVED_PREFIX, BUCKET_TAGGING_CONFIG,
            BUCKET_TARGETS_FILE, BUCKET_VECTOR_STORAGE_PREFIX, BUCKET_VERSIONING_CONFIG, BUCKET_WEBSITE_CONFIG, BucketMetadata,
            ConfigState, OBJECT_LOCK_CONFIG, UnreadableBucketConfig, is_unreadable_config_error, is_vector_pagination_session,
            load_bucket_metadata, load_vector_bucket_metadata_for_recovery, table_catalog_path_hash, unreadable_config_refusal,
        };
        pub use crate::bucket::metadata::{
            BUCKET_DURABILITY_CONFIG, BUCKET_ENGINE_CONFIG, BUCKET_ETAG_CONFIG, BUCKET_ON_DEMAND_MIGRATION_CONFIG,
            MAX_SWIFT_METADATA_COUNT, MAX_SWIFT_METADATA_VALUE_SIZE, SWIFT_ACCOUNT_META_TAG_PREFIX,
            SWIFT_CONTAINER_META_TAG_PREFIX, SWIFT_TAGGING_MARKER,
        };
        pub use crate::bucket::metadata::{MAX_BUCKET_TAGS, is_swift_bucket_metadata_tag_key, validate_tag_set_entries};
    }

    pub mod config_parse_mode {
        pub use crate::bucket::config_parse_mode::{
            BucketConfigParseMode, bucket_config_parse_mode, validate_bucket_config_parse_mode_env,
        };
    }

    pub mod durability {
        pub use crate::bucket::durability::{
            BUCKET_DURABILITY_MODE_FILE_SYNC, BUCKET_DURABILITY_MODE_NONE, BUCKET_DURABILITY_MODE_RELAXED,
            BUCKET_DURABILITY_MODE_STRICT, BucketDurabilityConfig,
        };
    }

    pub mod etag {
        pub use crate::bucket::etag::{
            BUCKET_ETAG_ALGORITHM_MD5, BUCKET_ETAG_ALGORITHM_XXH3, BucketEtagConfig, bucket_uses_xxh3_etag,
        };
    }

    pub mod lockless_cache {
        pub use crate::bucket::lockless_cache::is_lockless_cache_bucket;
    }

    pub mod metadata_sys {
        pub use crate::bucket::metadata_sys::{BucketSettingsSnapshot, ReplicationRuleCommit, ReplicationRuleRequest};
        pub use rustfs_lifecycle::{
            HourlyLifecycleConfiguration, HourlyLifecycleFilter, HourlyLifecycleRule, HourlyLifecycleStatus, HourlyLifecycleTag,
            HourlyLifecycleUpdate,
        };

        pub use crate::bucket::metadata_sys::{
            BucketConfigPublishHook, BucketEngineSnapshot, BucketListingSnapshot, BucketMetadataMutationGuard, BucketMetadataSys,
            MAX_HOURLY_LIFECYCLE_CONFIG_BYTES, ObjectLockConfigState, ScannerBucketIncarnationReadGuard,
            acquire_bucket_metadata_transaction_lock, acquire_bucket_metadata_transaction_lock_for_incarnation,
            acquire_scanner_bucket_incarnation_fence, acquire_scanner_bucket_incarnation_read_fence,
            capture_bucket_metadata_incarnation, delete, delete_if_incarnation, delete_if_incarnation_at,
            delete_under_transaction_lock, find_object_lock_config_state, get, get_accelerate_config,
            get_authoritative_tagging_config, get_bucket_policy, get_bucket_policy_raw, get_bucket_targets_config,
            get_config_from_disk, get_cors_config, get_durability_config, get_etag_config, get_expiration_lifecycle_configs,
            get_global_bucket_metadata_sys, get_hourly_lifecycle_config, get_lifecycle_config, get_logging_config,
            get_notification_config, get_object_lock_config, get_object_lock_config_state, get_on_demand_migration_config,
            get_on_demand_migration_config_in, get_public_access_block_config, get_quota_config, get_replication_config,
            get_request_payment_config, get_s3_tagging_config, get_sse_config, get_tagging_config, get_versioning_config,
            get_website_config, init_bucket_metadata_sys, list_bucket_targets, read_hourly_lifecycle_config,
            read_scoped_engine_snapshot, read_scoped_listing_snapshot, register_bucket_config_subscriber, reload_bucket_metadata,
            remove_bucket_metadata, remove_bucket_metadata_if_absent, replace_hourly_lifecycle_config, set_bucket_metadata,
            update, update_bucket_targets_under_transaction_lock, update_config_with, update_if_incarnation,
            update_if_incarnation_at, update_quota_if_incarnation, update_quota_if_incarnation_at, update_s3_tagging_config,
            update_under_transaction_lock, update_under_transaction_lock_at, update_versioned_bucket_replication,
        };
        #[cfg(feature = "test-util")]
        pub use crate::bucket::metadata_sys::{ConfigWriteLockProbe, test_support};
    }

    pub mod migration {
        pub use crate::bucket::migration::{
            LegacyBlobDecryptFn, LegacyIamBlobDecryptFn, migration_startup_error, try_migrate_bucket_metadata,
            try_migrate_bucket_metadata_for_buckets, try_migrate_iam_config,
        };
    }

    pub mod object_lock {
        pub use crate::bucket::object_lock::ObjectLockApi;

        pub mod types {
            pub use crate::bucket::object_lock::types::{
                DefaultRetention, LegalHoldStatus, ObjectLegalHold, ObjectRetention, RetentionMode,
            };
        }

        pub mod objectlock {
            pub use crate::bucket::object_lock::objectlock::{get_object_legalhold_meta, get_object_retention_meta};
        }

        pub mod objectlock_sys {
            pub use crate::bucket::object_lock::objectlock_sys::{
                BucketObjectLockSys, ObjectLockBlockReason, add_years, check_object_lock_for_deletion,
                check_retention_for_modification, is_retention_active, replication_write_may_pass_worm_gate,
            };
        }
    }

    pub mod policy_sys {
        pub use crate::bucket::policy_sys::PolicySys;
    }

    pub mod quota {
        pub use crate::bucket::quota::{
            BucketQuota, QUOTA_RESERVATION_PROTOCOL_V1, QUOTA_RESERVATION_PROTOCOL_V2, QuotaCheckResult, QuotaError,
            QuotaMigrationSkipReason, QuotaOperation, QuotaProtocolMigration, QuotaType,
        };

        pub mod checker {
            pub use crate::bucket::quota::checker::{BucketQuotaSnapshot, QuotaChecker, record_reservation_protocol_migration};
        }
    }

    pub mod remote_s3_client {
        pub use crate::bucket::remote_s3_client::{
            PathStyle, RemoteCredentials, RemoteS3ClientError, RemoteS3EndpointSpec, RemoteS3RetryPolicy,
            build_remote_endpoint_dns_resolver, build_remote_s3_client, build_remote_s3_config, validate_remote_endpoint,
            validate_target_ca_pem,
        };
    }

    pub mod sealed_credentials {
        pub use crate::bucket::sealed_credentials::{
            CredentialSealer, SEALED_CREDENTIAL_VERSION, SealScope, SealedCredential, SealedCredentialError,
            SealedCredentialStore, credential_sealer, install_credential_sealer, seal_secret, unseal_secret,
        };
    }

    pub mod replication {
        pub use crate::bucket::replication::replication_pool::{
            DurableMrfBacklogSummary, DurableMrfBucketBacklog, DurableMrfTargetBacklog, MrfBacklogObservabilitySummary,
            MrfBucketBacklogObservability, durable_mrf_backlog_summary_snapshot, durable_mrf_target_backlog_snapshot,
            mrf_backlog_observability_snapshot,
        };
        pub use crate::bucket::replication::{
            AUDITED_REPLICA_REPAIR_PATH, AuditedReplicaRepairKind, LegacyChecksumReceipt, LegacyReplicaRepairEvidence,
            LegacyReplicaVersionSnapshot, REPLICA_REPAIR_DEPLOYMENT_HEADER, REPLICA_REPAIR_EVIDENCE_SHA256,
            REPLICA_REPAIR_GUARDED_DIGEST_HEADER, REPLICA_TAG_REPAIR_PATH, ReplicaMetadataReport, ReplicaTagRepairRequest,
            SiteReplicaRepairEndpoint, SiteReplicaRepairEndpointResolver, inspect_legacy_replica_metadata,
            inspect_legacy_replica_metadata_with_site_admin, repair_previewed_replica_tags,
        };
        pub use crate::bucket::replication::{
            BucketReplicationResyncStatus, BucketReplicationStat, BucketReplicationStats, BucketStats,
            DeleteReplicationConfigSnapshot, DeletedObjectReplicationInfo, DurableMrfBacklog, DynReplicationPool, InQueueMetric,
            MrfOpKind, MrfReplicateEntry, MustReplicateOptions, ObjectOpts, OperatorRuleContract,
            REMOTE_TARGET_CAPABILITY_CONTRACT_VERSION, REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS,
            REMOTE_TARGET_UNSUPPORTED_FIELDS, REMOTE_TARGET_WRITABLE_FIELDS, REPLICATE_INCOMING_DELETE,
            REPLICATION_CAPABILITY_CONTRACT_VERSION, REPLICATION_READ_ONLY_HISTORICAL_FIELDS, REPLICATION_WRITABLE_FIELDS,
            ReplicateDecision, ReplicateObjectInfo, ReplicationBatchAdmission, ReplicationConfig,
            ReplicationConfigStructureError, ReplicationConfigurationExt, ReplicationDeleteScheduleInput,
            ReplicationDeleteStateSource, ReplicationHealQueueResult, ReplicationObjectBridge, ReplicationObjectIO,
            ReplicationOperation, ReplicationPoolTrait, ReplicationPriority, ReplicationQueueAdmission, ReplicationScannerBridge,
            ReplicationState, ReplicationStats, ReplicationStatusType, ReplicationStorage, ReplicationTargetValidationError,
            ReplicationType, ResyncOpts, ResyncStatusType, RuntimeReplicationTargetBacklog, ScannerDirtyUsageMutationObserver,
            ScannerDirtyUsageMutationSource, TargetReplicationResyncStatus, VersionPurgeStatusType, XferStats,
            assign_site_replication_rule_priorities, commit_force_delete_intent, complete_force_delete_intent,
            delete_replication_state_from_config, delete_replication_version_id, effective_role_target_arn,
            get_global_replication_pool, get_global_replication_stats, get_proxy_targets, init_background_replication,
            invalid_replication_config_status_field, is_site_replication_role, is_site_replication_rule, legacy_role_target_arn,
            merge_incoming_replication_config, merge_user_replication_config, persist_force_delete_intent,
            read_durable_mrf_backlog, replication_state_to_filemeta, replication_status_to_filemeta, replication_statuses_map,
            replication_target_arn_deployment_id, replication_target_arns, resync_start_conflict_id,
            set_scanner_dirty_usage_mutation_observer, should_remove_replication_target, should_schedule_delete_replication,
            should_use_existing_delete_replication_info, should_use_existing_delete_replication_source,
            site_replication_rule_deployment_id, unsupported_replication_config_field, validate_replication_config_structure,
            validate_replication_config_target_arns, version_purge_status_to_filemeta,
        };
    }

    pub mod tagging {
        pub use crate::bucket::tagging::{decode_tags, decode_tags_to_map, encode_tags};
    }

    pub mod target {
        pub use crate::bucket::target::{
            ARN, BucketTarget, BucketTargetType, BucketTargets, Credentials, LatencyStat, ReplicaRepairEndpoint,
            duration_from_secs_or_nanos,
        };
    }

    pub mod utils {
        pub use crate::bucket::utils::{
            BucketConfigXml, BucketConfigXmlError, check_bucket_and_object_names, check_list_objs_args, check_object_args,
            check_object_name_for_length_and_slash, check_valid_bucket_name_strict, deserialize, has_bad_path_component,
            has_xml_invalid_control_characters, is_meta_bucketname, is_valid_object_prefix, serialize,
        };
    }

    pub mod versioning {
        pub use crate::bucket::versioning::VersioningApi;
    }

    pub mod versioning_sys {
        pub use crate::bucket::versioning_sys::BucketVersioningSys;
    }
}

pub mod cache {
    pub use crate::cache_value::metacache_set::{ListPathRawOptions, list_path_raw};
}

pub mod capacity {
    pub use crate::core::pools::{
        DecommissionUnresolvedEntry, PoolAdminDiagnostic, PoolAvailability, PoolCapacityStatus, PoolDecommissionInfo,
        PoolDiagnosticStatus, PoolMeta, PoolStatus, get_total_usable_capacity, get_total_usable_capacity_free,
        is_pool_activation_fleet_proof_error, is_pool_activation_lock_timeout, is_retryable_pool_activation_error,
        path2_bucket_object, path2_bucket_object_with_base_path,
    };
    pub use crate::store::utils::is_reserved_or_invalid_bucket;
}

pub mod object_api_utils {
    pub use crate::object_api::object_api_utils::{ObjReaderFn, PutObjReader, get_raw_etag, new_getobjectreader};
}

pub mod cluster {
    pub use crate::cluster::{
        ACTIVATABLE_V1_MASK, BootstrapOrigin, CAP_KMS_ENVELOPE_AAD_READ_V1, CAP_KMS_ENVELOPE_AAD_WRITE_V1,
        CAP_MULTIPART_SEGMENT_NONCE_READ_V1, CAP_MULTIPART_SEGMENT_NONCE_WRITE_V1, CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT,
        CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK, CAP_POLICY_KMS_ENFORCE_SSE_KEY_POLICY, CAP_RPC_BODY_DIGEST_SIGN_V1,
        CAP_RPC_BODY_DIGEST_STRICT_V1, CAP_SHARD_INTEGRITY_READ_REPAIR_V1, CAP_SHARD_INTEGRITY_WRITE_V1,
        CLUSTER_CAPABILITIES_META_PATH, CLUSTER_CAPABILITIES_SCHEMA_VERSION, CapabilityActivationTrigger, CapabilityBits,
        CapabilityHistoryEntry, ClusterCapabilityManifest, ClusterControlPlane, ClusterControlPlaneSnapshot,
        ClusterDriveMembership, ClusterEndpointType, ClusterLocalNodeStorage, ClusterLocalNodeStorageSnapshot,
        ClusterMembershipSnapshot, ClusterNodeMembership, ClusterPeerHealth, ClusterPeerHealthSnapshot, ClusterPoolState,
        ClusterPoolStateSnapshot, ClusterRpcBoundarySnapshot, ClusterRpcChannelSnapshot, ClusterRpcPlane, ClusterRpcTransport,
        FRESH_DEFAULT_ACTIVATED_MASK, FleetCapabilityError, FleetCapabilityRuntime, KNOWN_V1_MASK, LOCAL_SUPPORTED_READER_MASK,
        PERSISTENT_FORMAT_WRITE_MASK, TriStateOverride, fleet_capability_runtime, local_node_storage_snapshot_from_membership,
        membership_snapshot_from_endpoint_pools, peer_health_snapshot_from_membership, pool_state_snapshot_from_endpoint_pools,
        required_reader_floor_for_format_bits, resolve_effective, rpc_boundary_snapshot, topology_snapshot_from_endpoint_pools,
        topology_snapshot_from_endpoint_pools_with_capabilities,
    };
}

pub mod compression {
    pub use crate::io_support::compress::{
        DISK_COMPRESSION_EXCLUDED_CONTENT_TYPES, MIN_DISK_COMPRESSIBLE_SIZE, is_disk_compressible, is_disk_compression_enabled,
        is_multipart_disk_compression_enabled,
    };
}

pub mod config {
    pub mod com {
        /// Read bounded metadata under the caller's config object lock, preserving corrupt empty objects.
        ///
        /// # Errors
        /// Returns the storage error on read failure or corruption, including an oversized object.
        pub async fn read_config_limited_no_lock(
            api: std::sync::Arc<crate::store::ECStore>,
            file: &str,
            max_bytes: usize,
        ) -> crate::error::Result<Vec<u8>> {
            let opts = crate::object_api::ObjectOptions {
                no_lock: true,
                ..Default::default()
            };
            crate::config::com::read_config_limited_preserve_empty_with_metadata_opts(api, file, &opts, max_bytes)
                .await
                .map(|(bytes, _)| bytes)
        }

        /// Preserve empty existing objects so callers can distinguish corruption from absence.
        pub async fn read_config_preserve_empty_with_metadata_opts(
            api: std::sync::Arc<crate::store::ECStore>,
            file: &str,
            opts: &crate::object_api::ObjectOptions,
        ) -> crate::error::Result<(Vec<u8>, crate::object_api::ObjectInfo)> {
            crate::config::com::read_config_preserve_empty_with_metadata_opts(api, file, opts).await
        }

        /// Commit the exact configuration revision observed under this object's write guard.
        ///
        /// # Errors
        /// Rejects lost locks, conflicting writes, or a missing committed generation.
        pub async fn save_config_if_current_no_lock(
            api: std::sync::Arc<crate::store::ECStore>,
            file: &str,
            data: Vec<u8>,
            expected_etag: Option<String>,
            guard: &crate::object_api::WriteCommitGuard,
        ) -> crate::error::Result<uuid::Uuid> {
            use crate::error::Error;
            use crate::object_api::{ObjectOptions, WriteCompletion};
            use crate::storage_api_contracts::object::HTTPPreconditions;
            let condition = match expected_etag {
                Some(etag) if !etag.trim().is_empty() => HTTPPreconditions {
                    if_match: Some(etag),
                    ..Default::default()
                },
                Some(_) => return Err(Error::CorruptedFormat),
                None => HTTPPreconditions {
                    if_none_match: Some("*".to_owned()),
                    ..Default::default()
                },
            };
            let mut options = ObjectOptions {
                max_parity: true,
                write_completion: WriteCompletion::TailDrained,
                http_preconditions: Some(condition),
                ..Default::default()
            };
            options.add_write_commit_guard(guard);
            if guard.is_lock_lost() {
                return Err(Error::other("configuration write lock was lost"));
            }
            let written = crate::config::com::save_config_with_opts_and_metadata(api, file, data, &options).await?;
            if guard.is_lock_lost() {
                return Err(Error::other("configuration write lock was lost"));
            }
            written.data_dir.filter(|id| !id.is_nil()).ok_or(Error::CorruptedFormat)
        }

        /// Read a configuration record with a caller-supplied size limit, preserving empty records.
        ///
        /// # Errors
        /// Returns the underlying storage error if the record is missing, too large or unreadable.
        pub async fn read_config_limited_preserve_empty_with_metadata_opts(
            api: std::sync::Arc<crate::store::ECStore>,
            file: &str,
            opts: &crate::object_api::ObjectOptions,
            max_bytes: usize,
        ) -> crate::error::Result<(Vec<u8>, crate::object_api::ObjectInfo)> {
            crate::config::com::read_config_limited_preserve_empty_with_metadata_opts(api, file, opts, max_bytes).await
        }

        pub use crate::config::com::{
            COMMA_SEPARATED_LISTS, CONFIG_PREFIX, ENV_CONFIG_RECOVER_ON_CORRUPTION, PersistedServerConfig, STORAGE_CLASS_SUB_SYS,
            ServerConfigCorruptError, ServerConfigSaveResult, ServerConfigSnapshot, delete_config, delete_config_no_lock,
            is_server_config_corrupt_error, lookup_configs, read_config, read_config_no_lock, read_config_with_metadata,
            read_config_without_migrate, read_config_without_migrate_no_lock, read_existing_server_config_no_lock,
            read_optional_server_config, read_optional_server_config_with_generation, read_server_config_snapshot,
            read_server_config_with_generation, save_config, save_config_no_lock, save_config_with_opts,
            save_config_with_opts_quiet, save_server_config, save_server_config_no_lock, save_server_config_snapshot,
            save_server_config_snapshot_with_generation, server_config_path, try_migrate_server_config,
            with_config_object_read_lock, with_config_object_write_lock, with_server_config_read_lock,
            with_server_config_write_lock,
        };
    }

    pub mod storageclass {
        pub use crate::config::storageclass::{
            CAPABILITY_CONTRACT_VERSION, CLASS_RRS, CLASS_STANDARD, CLUSTER_ERASURE_POLICY_LOCK_FILE, ClusterErasurePolicyLock,
            Config, DEEP_ARCHIVE, DEFAULT_INLINE_BLOCK, DEFAULT_KVS, DEFAULT_RRS_PARITY, DEFAULT_RRS_STORAGE_CLASS,
            EXPRESS_ONEZONE, GLACIER, GLACIER_IR, INLINE_BLOCK, INLINE_BLOCK_ENV, INTELLIGENT_TIERING, LEGACY_LABEL_BEHAVIOR,
            MIN_PARITY_DRIVES, ONEZONE_IA, OPTIMIZE, OPTIMIZE_ENV, OUTPOSTS, RRS, RRS_ENV, SCHEME_PREFIX, SNOW, STANDARD,
            STANDARD_ENV, STANDARD_IA, SUPPORTED_WRITE_CLASSES, StorageClass, UNSUPPORTED_WRITE_ERROR, default_parity_count,
            effective_class, is_supported_write_class, lookup_config, lookup_config_for_pools, parse_storage_class,
            resolve_persisted_rrs_parity, resolve_persisted_standard_parity, validate_parity, validate_parity_inner,
        };
    }

    pub use crate::config::{
        RUSTFS_CONFIG_PREFIX, init, init_global_config_sys, set_global_storage_class, try_migrate_server_config,
    };
}

pub mod data_usage {
    #[cfg(feature = "test-util")]
    pub use crate::data_movement::SourceCleanupDeleteBarrier;
    #[cfg(feature = "test-util")]
    pub use crate::data_movement::scanner_backlog::test_util::NativeScannerPauseBacklogWriteFault;
    pub use crate::data_movement::scanner_backlog::{
        MAX_SCANNER_PAUSE_BACKLOG_BYTES, ScannerPauseBacklogRetirementError, ScannerPauseBacklogRetirementPlan,
        ScannerPauseBacklogRetirementPlanner, ScannerPauseBacklogRetirementReplica,
        register_scanner_pause_backlog_retirement_planner,
    };
    #[cfg(feature = "test-util")]
    pub use crate::data_usage::seed_bucket_usage_memory_for_test;
    pub use crate::data_usage::{AdminUsageSnapshot, ObservedBucketUsage, load_admin_usage_snapshot};
    pub use crate::data_usage::{
        BucketUsagePendingReason, BucketUsageStatus, BucketUsageUnavailableReason, DATA_USAGE_CACHE_NAME,
        PrefixUsageInvalidationHook, PutUsageReceipt, apply_bucket_usage_memory_overlay, compute_bucket_usage,
        init_compression_total_memory_from_backend, invalidate_admin_data_usage_snapshot_cache,
        invalidate_data_usage_snapshot_cache, live_bucket_usage_computations, load_admin_data_usage_from_backend_cached,
        load_admin_data_usage_with_memory_overlay, load_bucket_scan_progress_for_admin,
        load_bucket_scan_progress_for_admin_checked, load_bucket_usage_certification_from_backend_cached,
        load_bucket_usage_from_backend_cached, load_compression_total_from_memory, load_data_usage_from_backend,
        load_data_usage_from_backend_cached, quota_object_size, record_bucket_delete_marker_memory,
        record_bucket_object_delete_memory, record_bucket_object_version_write_memory, record_bucket_object_write_memory,
        record_bucket_object_write_unknown_previous_memory, record_compression_total_memory,
        refresh_bucket_usage_from_object_layer, refresh_versioned_bucket_usage_from_object_layer,
        register_prefix_usage_invalidation_hook, remove_bucket_usage_from_backend, replace_bucket_usage_memory_from_info,
        store_compression_total_in_backend, store_data_usage_in_backend, verified_account_bucket_usage,
    };
    pub use crate::data_usage::{get_bucket_usage_memory, lookup_degraded_bucket_usage_baseline};
}

pub mod disk {
    pub use crate::cluster::rpc::background_pipe::{BackgroundPipeReader, BackgroundPipeWriter, background_pipe};
    pub use crate::cluster::rpc::background_reader_stream::BackgroundReaderStream;
    pub use crate::disk::background_memory::BackgroundEncodeBuffer;
    pub use crate::disk::disk_store::get_object_disk_read_timeout;
    #[cfg(feature = "test-util")]
    pub use crate::disk::disk_store::wait_for_multipart_index_bootstrap;
    #[cfg(all(feature = "test-util", unix))]
    pub use crate::disk::local::committed_paths_for_test as delete_log_committed_paths_for_test;
    pub use crate::disk::local::{ReplacementExecutionLease, ScanGuard};
    #[cfg(feature = "test-util")]
    pub use crate::disk::local::{local_durability_modes, set_local_rename_data_fail_after_metadata_commit};
    pub use crate::disk::multipart_index::{
        MULTIPART_INDEX_RPC_MAX_BYTES, MULTIPART_INDEX_RPC_MAX_REQUEST_BYTES, MultipartIndexPage, MultipartIndexRpcReply,
        MultipartIndexRpcRequest,
    };
    pub use crate::disk::multipart_source::{
        MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION, MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartAbortCertificate,
        MultipartAbortProof, MultipartAbortProofKind, MultipartAbortRound, MultipartAbortV2Certificate, MultipartAbortV2Proof,
        MultipartAbortV2ProofKind, MultipartSourceOperation, MultipartSourcePhase, MultipartSourceRequest,
        MultipartSourceResponse, MultipartSourceSnapshot, MultipartSourceV2Inspection, MultipartSourceV2Operation,
        MultipartSourceV2Request, MultipartSourceV2Response, PublicationIdentity, SourceGeneration, SourceGeometry,
        SourceLineage, capture_source_condition, require_source_condition, strip_native_controls,
    };
    #[cfg(all(feature = "test-util", unix))]
    pub use crate::disk::os::set_local_dir_fsync_failure;
    #[cfg(feature = "test-util")]
    pub use crate::disk::os::{LocalPublicationPause, LocalPublicationStage};
    pub use crate::disk::{
        BATCH_READ_VERSION_MAX_ITEMS, BUCKET_META_PREFIX, BatchReadVersionItem, BatchReadVersionReq, BatchReadVersionResp,
        BoundedDeleteRecoveryDiscovery, BoundedDeleteRecoveryInspection, BoundedDeleteRecoverySettlement,
        BoundedDeleteRecoverySettlementReply, CheckPartsResp, ConditionalFileUpdate, CurrentDeleteGeneration,
        CurrentDeleteTransition, DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES, DELETE_RECOVERY_MAX_INSPECTION_ENTRIES,
        DELETE_RECOVERY_PROTOCOL_VERSION, DeleteOptions, DeleteRecoveryAction, DeleteRecoveryCursor, DeleteRecoveryDigest,
        DeleteRecoveryInspection, DeleteRecoveryPage, DeleteRecoveryRpcOperation, DeleteRecoveryRpcReply, DeleteRecoveryState,
        Disk, DiskAPI, DiskInfo, DiskInfoOptions, DiskLocation, DiskOption, DiskStore, FileInfoVersions, FileReader, FileWriter,
        GuardedDeleteVersionsPayload, GuardedFileInfoVersions, HEAL_REPLACEMENT_RECOVERY_DIR, HEALING_MARKER_PATH,
        NsScannerOpenRequest, OldCurrentSize, POOL_META_NATIVE_CAS_METADATA_SUFFIX, PartTransactionAction, PoolMetaNativeBackup,
        PoolMetaNativeInspection, PoolMetaNativeObject, PoolMetaNativeRecoveryRequest, PoolMetaNativeRecoveryResponse,
        QUOTA_MUTATION_FENCE_METADATA_SUFFIX, RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET,
        ReadMultipleReq, ReadMultipleResp, ReadOptions, RenameDataResp, STORAGE_FORMAT_FILE, SnapshotLeaseToken,
        UNCLEAN_SHUTDOWN_MARKER_PATH, UpdateMetadataOpts, VolumeInfo, WalkDirOptions, is_quota_mutation_fence_path, new_disk,
        validate_batch_read_version_item_count, validate_delete_volume, validate_format_control_path,
    };
    pub use crate::disk::{BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION, can_coalesce_file_writer_bytes, write_file_writer_bytes};
    pub use crate::disk::{
        BackgroundMemoryBudget, PhysicalDiskBinding, PhysicalDiskPlan, PhysicalDiskSample, PhysicalDiskSampler,
        PhysicalResourcePlan, RemoteBackgroundIo, with_background_resource_unit, with_remote_background_io,
    };
    pub use crate::disk::{OriginalOverwriteUndo, ReplacementMount};
    pub use crate::set_disk::read_budget::{
        INTERNODE_MMAP_READ_MAX_BYTES, InternodeReadHeadroomPermit, global_internode_in_flight_read_budget_used_bytes,
        try_reserve_internode_mmap_read_headroom,
    };
    pub use bytes::Bytes;
    pub use endpoint::Endpoint;
    pub use error::DiskError;
    pub use error_reduce::is_all_buckets_not_found;

    pub mod endpoint {
        pub use crate::layout::endpoint::{Endpoint, EndpointType};
    }

    pub mod error {
        pub use crate::disk::error::{DiskError, Error, FileAccessDeniedWithContext, Result};
    }

    pub mod error_reduce {
        pub use crate::disk::error_reduce::{
            BASE_IGNORED_ERRS, BUCKET_OP_IGNORED_ERRS, OBJECT_OP_IGNORED_ERRS, WriteQuorumFailureSummary,
            build_write_quorum_failure_summary, count_errs, count_retryable_failures, is_all_buckets_not_found, is_ignored_err,
            reduce_errs, reduce_quorum_errs, reduce_read_quorum_errs, reduce_write_quorum_errs,
        };
    }
}

pub mod error {
    pub use crate::error::{
        Error, PoolMetadataError, PoolMetadataFailure, Result, StorageError, classify_system_path_failure_reason,
        is_err_bucket_not_found, is_err_invalid_upload_id, is_err_object_not_found, is_err_version_not_found,
    };
}

pub mod erasure {
    pub use crate::erasure::coding::{
        BitrotReader, BitrotSelfTestError, BitrotWriter, BitrotWriterWrapper, CustomWriter, Erasure, ErasureConstructionError,
        ReedSolomonEncoder, bitrot_self_test, calc_shard_size, calc_shard_size_legacy,
    };
}

pub mod event {
    pub use crate::event::name::EventName;
    pub use crate::services::event_notification::{EventArgs, register_event_dispatch_hook, send_event};
}

pub mod global {
    pub use crate::runtime::global::{
        set_global_endpoints, set_global_region, set_global_rustfs_port, set_object_store_resolver, shutdown_background_services,
        update_erasure_type, wait_for_detached_mutations,
    };
}

pub mod runtime {
    pub use crate::runtime::global::current_ctx;
    #[cfg(any(test, feature = "test-util"))]
    pub use crate::runtime::global::set_object_store_resolver;
    pub use crate::runtime::instance::{InstanceContext, StagedLocalIdentitiesGuard, bootstrap_ctx};
    pub use crate::runtime::sources::{
        ScannerMaintenanceChangeHook, ScannerRecoveryWakeHook, boot_time, bucket_monitor, deployment_id, endpoint_pools,
        expiry_state_handle, first_cluster_node_is_local, global_lock_client, global_lock_clients, global_tier_config_mgr,
        local_disk_map_read, notify_scanner_maintenance_change, object_store_handle, region,
        register_scanner_maintenance_change_hook, register_scanner_recovery_wake_hook, rustfs_port, setup_is_dist_erasure,
        setup_is_erasure, setup_is_erasure_sd, transition_state_handle,
    };
    pub use crate::runtime::usage_watch::{
        SCANNER_USAGE_WATCH_COVERAGE_VERSION, SCANNER_USAGE_WATCH_LEASE_MS, ScannerUsageWatchKnown, ScannerUsageWatchObservation,
        ScannerUsageWatchRequest,
    };
}

pub mod layout {
    pub use crate::layout::disks_layout::DisksLayout;
    pub use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints, SetupType};
}

pub mod metrics {
    pub use crate::services::metrics_realtime::{CollectMetricsOpts, MetricType, collect_local_metrics};
}

pub mod notification {
    pub use crate::services::notification_sys::{
        ClusterTierDailyStats, CrossPoolFenceFleetProofToken, IlmRecoveryExportFleetProofToken,
        LegacyTransitionStateReconcileFleetProofToken, MrfLifecycleWriterFleetProofToken, NotificationPeerErr, NotificationSys,
        ScannerPublicationLeaseGrant, acquire_cross_pool_fence_fleet_proof, acquire_ilm_recovery_export_fleet_proof,
        acquire_legacy_transition_state_reconcile_fleet_proof, acquire_mrf_lifecycle_writer_fleet_proof,
        acquire_or_probe_cross_pool_fence_fleet_proof, configured_fleet_topology_fingerprint,
        cross_pool_fence_fleet_proof_matches, get_global_notification_sys, has_decommission_target_fence_fleet_proof,
        ilm_recovery_export_fleet_proof_matches, ilm_recovery_export_local_process_epoch,
        ilm_recovery_export_member_epochs_sha256, ilm_recovery_export_topology_generation,
        legacy_transition_state_reconcile_fleet_proof_matches, mrf_lifecycle_reader_local_process_epoch,
        mrf_lifecycle_writer_fleet_proof_current, mrf_lifecycle_writer_fleet_proof_matches, new_global_notification_sys,
        replace_global_notification_sys, replace_remote_version_state_probe_topology,
        scanner_peer_transport_error_message_is_retryable, start_remote_version_state_fleet_probe,
        trigger_fleet_capability_probe_refresh, with_mrf_lifecycle_writer_fleet_proof,
    };
    #[cfg(any(test, feature = "test-util"))]
    pub use crate::services::notification_sys::{
        rotate_cross_pool_fence_fleet_proof_for_test, without_cross_pool_fence_fleet_proof_for_test,
    };
}

pub mod integrity {
    pub use crate::services::integrity::{
        AuditPlan, IntegrityError, InventoryItem, InventoryPage, ItemRequest, ItemResult, ItemState, Job, JobControl, JobMode,
        JobRequest, JobState, MAX_ITEMS, Protection, Readiness, control_if_current, control_job, create_job, get_job, inventory,
        plan_audit, readiness, resume_job,
    };
}

pub mod object {
    pub use crate::erasure::codec::shard_buf::{
        ArenaBlock, RegisteredSlabArena, ShardArena, ShardBuf, install_shard_arena, shard_arena,
    };
    pub use crate::erasure::codec::shard_emit::ShardEmitter;
    pub use crate::object_api::{
        BLOCK_SIZE_V2, ClientEcBlockSizeHint, DEFAULT_EC_BLOCK_SIZE, EC_BLOCK_SIZE_CANDIDATES, EC_BLOCK_SIZE_HINT_INTERNAL_KEY,
        EC_BLOCK_SIZE_HINT_INTERNAL_SUFFIX, EC_BLOCK_SIZE_HINT_METADATA_KEY, EC_BLOCK_SIZE_HINT_REASON_HEADER,
        EC_BLOCK_SIZE_HINT_STATUS_HEADER, EC_BLOCK_SIZE_INFO_INTERNAL_KEY, EC_BLOCK_SIZE_INFO_INTERNAL_SUFFIX,
        EC_BLOCK_SIZE_RESPONSE_HEADER, EC_READ_QUANTUM_INFO_INTERNAL_KEY, EC_READ_QUANTUM_INFO_INTERNAL_SUFFIX,
        ERASURE_ALGORITHM, EcBlockSizeHintError, EcBlockSizeHintIgnoreReason, EcBlockSizeHintOutcome, EncryptionResolutionError,
        EncryptionResolutionErrorKind, GetObjectBodyCacheHook, GetObjectBodyCacheHookLookup, GetObjectBodySource,
        GetObjectReadCondition, GetObjectReadMetadata, GetObjectReader, GetObjectSink, GetObjectSinkSegmentFactory,
        GetObjectSinkSegments, GetObjectSinkStream, GetObjectSinkWriter, HourlyExpiryTarget as CurrentObjectSnapshot,
        NamespaceLockFence, ObjectEncryptionResolver, ObjectInfo, ObjectLockConfigSnapshot, ObjectMutationHook, ObjectOptions,
        PutObjReader, QuotaAdmission, RangedDecompressReader, ReadEncryptionMaterial, ReadEncryptionMode, ReadEncryptionRequest,
        ReplicaTagRepairCondition, ResolvedEcBlockSize, SCANNER_PUBLICATION_LEASE_FENCE_METADATA_KEY,
        ScannerPublicationCommitScope, ScannerPublicationCommitStartError, ScannerPublicationCommitState,
        ShardIntegrityWriteMode, StreamConsumer, SwiftExpirationTarget, WriteCommitGuard, WriteCompletion,
        get_object_body_cache_plaintext_len, is_supported_ec_block_size, lookup_get_object_body_cache_hook, notify_bucket_delete,
        parse_ec_block_size_hint, register_get_object_body_cache_hook, register_object_mutation_hook, resolve_ec_block_size_hint,
        take_ec_block_size_hint, unregister_get_object_body_cache_hook, unregister_object_mutation_hook,
        with_get_object_read_condition,
    };
    pub use crate::store::{
        ActiveMultipartPart, CompletedMultipartObject, PrepareSelectObjectSnapshotError, PreparedGetObjectReader,
        SelectObjectSnapshot, SelectObjectSnapshotReadError, SnapshotConsistencyError,
    };

    #[cfg(feature = "test-util")]
    pub mod test_util {
        pub use crate::store::DeleteAfterObjectLockSnapshotBarrier;
    }
}

pub mod rebalance {
    pub use crate::services::rebalance::{
        DiskStat, RebalSaveOpt, RebalStatus, RebalanceCleanupWarningEntry, RebalanceCleanupWarnings, RebalanceInfo,
        RebalanceMeta, RebalanceStats, RebalanceStopPropagationRecord, decode_rebalance_stop_propagation_record,
        encode_rebalance_stop_propagation_record,
    };

    #[cfg(feature = "test-util")]
    pub mod test_util {
        pub use crate::services::rebalance::PausedRebalanceEntryTestFixture;
        pub use crate::services::rebalance::test_store_with_persisted_rebalance_meta;
    }
}

pub mod rio {
    pub use crate::io_support::rio::{
        DecryptReader, DynReader, EncryptReader, EtagAlgorithm, HardLimitReader, HashReader, ReadStream, Reader, WriteEncryption,
        WritePlan, boxed_reader, compression_metadata_value, validate_compression_scheme, wrap_reader,
    };
}

pub mod rpc {
    pub use crate::cluster::rpc::{current_propagated_request_id, in_propagated_request_id, with_captured_request_id};
    #[cfg(all(feature = "test-util", feature = "internode-transport"))]
    pub mod test_util {
        /// Build a remote disk using a controlled transport and no health monitor.
        ///
        /// # Errors
        /// Returns the normal remote-disk construction error for the supplied endpoint.
        pub async fn remote_disk_with_transport(
            endpoint: &crate::layout::endpoint::Endpoint,
            transport: std::sync::Arc<dyn super::InternodeDataTransport>,
        ) -> crate::disk::error::Result<crate::disk::DiskStore> {
            let options = crate::disk::DiskOption {
                cleanup: false,
                health_check: false,
            };
            let disk = crate::cluster::rpc::remote_disk::RemoteDisk::new(endpoint, &options, transport).await?;
            Ok(std::sync::Arc::new(crate::disk::Disk::Remote(Box::new(disk))))
        }
    }

    #[cfg(feature = "internode-transport")]
    pub use crate::cluster::rpc::http_auth::ExternalStreamAuth;
    pub use crate::cluster::rpc::http_auth::with_rpc_background_request;
    #[cfg(feature = "internode-transport")]
    pub use crate::cluster::rpc::internode_data_transport::{
        InternodeDataTransport, InternodeDataTransportCapabilities, NsScannerCapabilityRequest, NsScannerStreamRequest,
        ReadStreamRequest, TcpHttpInternodeDataTransport, WalkDirStreamRequest, WriteStreamRequest,
    };
    /// Internode shard reads over NIXL: the receive-pool seam the binary fills
    /// and the wire names its serving handler shares with the transport.
    pub mod nixl {
        pub use crate::cluster::rpc::nixl_internode::{
            NIXL_AGENT_QUERY, NIXL_BUFFER_QUERY, NIXL_BUFFERS_QUERY, NIXL_BYTES_HEADER, NIXL_METADATA_HEADER,
            NIXL_METADATA_SHA256_QUERY, NIXL_NONCE_QUERY, NixlRecvBuffer, NixlRecvPool, READ_FILE_NIXL_PATH,
            WRITE_FILE_NIXL_PATH, install_nixl_recv_pool,
        };
    }
    pub use crate::cluster::rpc::{
        AuthenticatedChannel, AuthenticatedPeerCapabilityBitset, CanonicalSha256Sink, CapabilityBitsetAdvertisement,
        KMS_SIGNAL_SUBSYSTEM, LocalPeerS3Client, MAX_NETWORK_PROBE_BYTES, MAX_NETWORK_PROBE_DURATION, NetworkPeerProbeClient,
        NetworkPeerProbeError, NetworkPeerProbeMeasurement, NetworkPeerTarget, PEER_REST_POOL_RELOAD_OP,
        PEER_REST_POOL_RELOAD_PAYLOAD, PEER_REST_SCANNER_RESET_YIELD_OP, PEER_REST_SCANNER_RESET_YIELD_STORE_ID,
        PEER_REST_SCANNER_RESET_YIELD_TOKEN, PEER_REST_SCANNER_RESET_YIELD_TTL_MS, PEER_RESTDRY_RUN, PEER_RESTSIGNAL,
        PEER_RESTSUB_SYS, POOL_RELOAD_SIGNAL_SUBSYSTEM, PeerCapabilityBitsetObservation, PeerDriveAdmissionView,
        PeerFleetCapabilityObservation, PeerLiveEventsFilter, PeerRestClient, PeerS3Client, RPC_CAPABILITY_BITSET_HEADER,
        RPC_CAPABILITY_BITSET_PROOF_HEADER, RPC_CAPABILITY_BITSET_VERSION_V1, RpcReplayCacheAdmissionError, S3PeerSys,
        SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM, SERVICE_SIGNAL_REFRESH_CONFIG, SERVICE_SIGNAL_RELOAD_DYNAMIC, ScannerBucketListing,
        ScannerDirtyUsageAcknowledgement, ScannerPeerActivity, ScannerPeerDirtyUsageBucket, ScannerPeerDirtyUsageSnapshot,
        ScannerPublicationLease, ScannerScopedDirtyUsageAckEntry, StreamAuthMacTemplate, StreamAuthVersion,
        StreamResponseAuthDomain, StreamResponseAuthSealer, StreamResponseAuthVersion, TONIC_RPC_PREFIX, TonicInterceptor,
        build_put_file_auth_trailer, check_and_record_signed_rpc_nonce, check_and_record_signed_rpc_nonce_for_peer,
        decode_heal_bucket_rpc_options, encode_heal_bucket_rpc_options, encode_stream_auth_data_frame,
        encode_stream_auth_eof_frame, gen_signature_headers, gen_tonic_replay_scope_headers, gen_tonic_signature_headers,
        gen_tonic_signature_interceptor, hash_canonical_body, node_service_time_out_client, node_service_time_out_client_no_auth,
        normalize_tonic_rpc_audience, peer_observed_fleet_capability, rpc_auth_is_resource_exhausted, rpc_background_admission,
        set_tonic_canonical_body_digest, sign_ns_scanner_capability, sign_ns_scanner_capability_with_checkpoint_coverage,
        sign_ns_scanner_capability_with_durable_progress, sign_ns_scanner_capability_with_tier_registry_generation,
        sign_ns_scanner_capability_with_usage_capabilities, sign_ns_scanner_tier_registry_preflight_capability,
        sign_ns_scanner_usage_watch_capability, sign_put_file_capability, sign_tonic_rpc_response_proof,
        tonic_boot_epoch_challenge, tonic_boot_epoch_response_headers, tonic_boot_epoch_response_headers_with_capabilities,
        tonic_boot_epoch_response_headers_with_local_fleet_capabilities,
        tonic_boot_epoch_response_headers_with_msgpack_capability, tonic_msgpack_manifest_capability_requested,
        tonic_rpc_auth_failure_reason, verify_ns_scanner_capability, verify_ns_scanner_capability_with_checkpoint_coverage,
        verify_ns_scanner_capability_with_durable_progress, verify_ns_scanner_capability_with_tier_registry_generation,
        verify_ns_scanner_capability_with_usage_capabilities, verify_ns_scanner_tier_registry_preflight_capability,
        verify_ns_scanner_usage_watch_capability, verify_put_file_auth_trailer, verify_put_file_capability,
        verify_rename_stream_frame, verify_rpc_signature, verify_stream_auth_data_frame, verify_stream_auth_eof_frame,
        verify_tonic_boot_epoch_response, verify_tonic_canonical_body_digest, verify_tonic_canonical_body_sha256,
        verify_tonic_mutation_body_digest, verify_tonic_mutation_body_digest_reject_unsigned, verify_tonic_mutation_body_sha256,
        verify_tonic_peer_capability_bitset_for_authenticated_epoch, verify_tonic_peer_capability_bitset_response,
        verify_tonic_rpc_response_proof, verify_tonic_rpc_signature, verify_tonic_rpc_signature_with_bootstrap,
        verify_tonic_rpc_signature_with_bootstrap_and_peer,
    };
}

pub mod set_disk {
    pub use crate::set_disk::{DEFAULT_READ_BUFFER_SIZE, SetDisks, get_lock_acquire_timeout, is_valid_storage_class};

    /// Return the canonical object-metadata identity used for read-quorum grouping.
    pub fn file_info_quorum_hash(meta: &rustfs_filemeta::FileInfo) -> [u8; 32] {
        crate::set_disk::SetDisks::file_info_quorum_hash(meta)
    }

    #[cfg(feature = "test-util")]
    pub mod test_util {
        pub use crate::bucket::quota::reservation::{
            fail_next_quota_ledger_save_for_test, initialize_quota_ledger_for_test, retry_quota_reconciliation_for_test,
        };
        pub use crate::disk::OverwriteRollbackProof;
        pub use crate::set_disk::ConditionalReadBenchmarkMetadataGuard;
        pub use crate::set_disk::HEAL_READ_TIMEOUT;
        pub use crate::set_disk::{MultipartCommitBarrier, MultipartCommitPause, PutObjectCommitBarrier, PutObjectCommitPause};

        /// Keep a namespace commit pending until the returned owner is dropped.
        #[must_use]
        pub fn hold_namespace_commit(store: &crate::store::ECStore) -> impl Send + Sync {
            store.ctx.begin_namespace_commit()
        }

        /// Whether an ordinary namespace commit (a PUT rename fanout, including
        /// its post-ACK tail) is still pending on this instance. Test fixtures
        /// drain tails through this probe; the scanner's publication barrier no
        /// longer reports them.
        pub fn namespace_commits_pending(store: &crate::store::ECStore) -> bool {
            store.ctx.namespace_commits_pending()
        }
    }
}

pub mod store_list {
    pub use crate::store::list_objects::{ListPathOptions, max_keys_plus_one};
}

pub mod storage {
    pub use crate::core::pools::{HealLifecycleExpiryContext, POOL_META_NAME};
    pub use crate::disk::local::express::permit::DirectoryPublication;
    pub use crate::store::HealWalkVersion;
    pub use crate::store::delete_recovery_inventory::{
        DeleteResidueInventoryPage, DeleteResidueSource, DeleteResidueSourceStatus,
    };
    #[cfg(feature = "internode-transport")]
    pub use crate::store::external_rpc_disk;
    pub use crate::store::{
        BootstrapLocalTarget, CandidateDiskFormatState, CandidateDiskProbe, CandidateDiskProbeReport, DynamicECStoreHandle,
        ECStore, PoolGeometrySummary, SCANNER_PUBLICATION_LEASE_TTL_MS, ScannerDataMovementPauseStatus, TopologyDiff,
        TopologyReloadMode, TopologyReloadOutcome, TopologyTransitionKind, all_local_disk, all_local_disk_path,
        analyze_topology_transition, find_local_disk_by_ref, find_local_disk_by_ref_for_rpc,
        find_local_disk_by_ref_for_scanner_rpc, init_local_disks, init_local_disks_with_instance_ctx, init_lock_clients,
        prewarm_local_disk_id_map, prewarm_local_disk_id_map_with_instance_ctx, refresh_local_disks_for_topology_reload,
        refresh_lock_clients, stage_prefix_local_disks_preserving_rpc_map, summarize_endpoint_pools, summarize_pool_geometry,
    };
    pub use crate::store::{HealObjectAbsenceProof, HealObjectStorageResult};
}

pub mod tier {
    #[allow(clippy::module_inception)]
    pub mod tier {
        pub use crate::services::tier::tier::{
            ERR_TIER_BACKEND_IN_USE, ERR_TIER_BACKEND_NOT_EMPTY, ERR_TIER_INVALID_CONFIG, ERR_TIER_MISSING_CREDENTIALS,
            ERR_TIER_TYPE_UNSUPPORTED, TIER_CONFIG_FILE, TIER_CONFIG_FORMAT, TIER_CONFIG_V1, TIER_CONFIG_VERSION, TierConfigMgr,
            TierConfigUpdateError, is_err_config_not_found, try_migrate_tiering_config,
        };
    }

    pub mod tier_admin {
        pub use crate::services::tier::tier_admin::TierCreds;
    }

    pub mod tier_config {
        pub use crate::services::tier::tier_config::{
            ServicePrincipalAuth, TierAliyun, TierAzure, TierConfig, TierGCS, TierHuaweicloud, TierMinIO, TierR2, TierRustFS,
            TierS3, TierTencent, TierType, TierWasabi,
        };
    }

    pub mod tier_handlers {
        pub use crate::services::tier::tier_handlers::{
            ERR_TIER_ALREADY_EXISTS, ERR_TIER_BUCKET_NOT_FOUND, ERR_TIER_CONNECT_ERR, ERR_TIER_INVALID_CREDENTIALS,
            ERR_TIER_NAME_NOT_UPPERCASE, ERR_TIER_NOT_FOUND, ERR_TIER_PERM_ERR, ERR_TIER_RESERVED_NAME,
        };
    }

    pub mod tier_mutation_peer {
        pub use crate::services::tier::tier_mutation_peer::{
            MAX_TIER_MUTATION_PEER_COMMIT_ETAG_SIZE, TierMutationPeerError, TierMutationPeerOutcome, TierMutationPeerResult,
            TierMutationPeerState, handle_tier_mutation_peer_request,
        };
    }

    pub mod warm_backend {
        pub use crate::services::tier::warm_backend::{
            WarmBackend, WarmBackendGetOpts, WarmBackendImpl, build_transition_put_options, check_warm_backend, new_warm_backend,
        };
    }

    #[cfg(feature = "test-util")]
    pub mod test_util {
        pub use crate::services::tier::test_util::{
            FaultConfig, MockStoredObject, MockWarmBackend, MockWarmOp, TransitionCleanupStoreBarrier, TransitionMeta,
            assert_transition_meta_consistent, free_version_count, read_transition_meta, register_mock_tier,
            register_mock_tier_backend, wait_for_free_version_absence,
        };
    }
}

#[cfg(feature = "dst")]
pub mod dst {
    pub use crate::disk::dst_sim::{
        DstSimDisk, DstSimMultiPoolFixture, DstSimSetFixture, dst_object_options, make_dst_sim_ecstore, make_dst_sim_set_disks,
    };
    pub use crate::disk::format::{DistributionAlgoVersion, FormatBackend, FormatErasureV3, FormatErasureVersion, FormatV3};
    pub use crate::disk::{
        CHECK_PART_DISK_NOT_FOUND, CHECK_PART_FILE_CORRUPT, CHECK_PART_FILE_NOT_FOUND, CHECK_PART_SUCCESS, CHECK_PART_UNKNOWN,
        CHECK_PART_VOLUME_NOT_FOUND,
    };
    pub use crate::store::init_format::{load_format_erasure, save_format_file};
    pub use rustfs_dst_faults::buggify::Buggify;
    pub use rustfs_dst_faults::crash::{CrashPoint, CrashRegistry};
    pub use rustfs_dst_faults::probe::ProbeRegistry;
    pub use rustfs_dst_runtime::{
        clock::{Clock, SimClock, SimInstant},
        disk::{CrashSemantics, DiskError as SimDiskError, DiskFaultConfig, DiskIo, SimDiskIo},
        network::{LinkFaultProfile, SimNetwork},
        rng::{RngSource, SimRng},
    };
    pub use rustfs_heal_contracts::heal_channel::{DriveState, HealOpts, HealScanMode};
}
