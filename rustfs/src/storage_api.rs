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

//! Root-local domain boundaries for storage owner APIs used by RustFS outer
//! runtime modules.

use rustfs_storage_api as storage_contracts;

pub(crate) use crate::storage::storage_api::set_build_commit_id;

pub(crate) mod object_metadata {
    pub(crate) use crate::storage::storage_api::options_consumer::response_user_metadata_value;
}

pub(crate) mod capacity {
    pub(crate) use crate::storage::storage_api::ecstore_capacity::{
        is_pool_activation_fleet_proof_error, is_pool_activation_lock_timeout, is_retryable_pool_activation_error,
    };

    pub(crate) mod service {
        pub(crate) use crate::storage::storage_api::{all_local_disk, disk_drive_path, disk_endpoint};
    }
}

/// Offline bucket-metadata inspection (`rustfs inspect bucket-meta`,
/// backlog#1733): read-only shard verification and reconstruction without a
/// running store.
pub(crate) mod inspect {
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata as bucket_metadata;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::utils::check_valid_bucket_name_strict;
    pub(crate) use crate::storage::storage_api::ecstore_erasure::{BitrotReader, Erasure};
    pub(crate) use crate::storage::storage_api::ecstore_set_disk::file_info_quorum_hash;
}

pub(crate) mod cluster {
    pub(crate) mod network_probe {
        pub(crate) use crate::storage::storage_api::ecstore_rpc::{NetworkPeerProbeClient, NetworkPeerProbeError};
    }

    pub(crate) mod contract {
        pub(crate) mod capability {
            #[cfg(test)]
            pub(crate) use super::super::super::storage_contracts::CapabilityState;
            pub(crate) use super::super::super::storage_contracts::{
                CapabilitySnapshotError, CapabilityStatus, MemorySamplingState, PlatformSupport, UserspaceProfilingCapability,
            };
        }

        pub(crate) mod observability {
            pub(crate) use super::super::super::storage_contracts::{ObservabilitySnapshot, ObservabilitySnapshotProvider};
        }

        pub(crate) mod topology {
            pub(crate) use super::super::super::storage_contracts::{
                DiskCapabilities, TopologyCapabilities, TopologySnapshot, TopologySnapshotProvider,
            };
        }
    }

    pub(crate) use crate::storage::storage_api::{EndpointServerPools, topology_snapshot_from_endpoint_pools_with_capabilities};

    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::{Endpoint, Endpoints, PoolEndpoints};

    pub(crate) mod control_plane {
        pub(crate) use crate::storage::storage_api::ecstore_cluster::{
            ClusterControlPlane, ClusterControlPlaneSnapshot, ClusterLocalNodeStorageSnapshot, ClusterMembershipSnapshot,
            ClusterPeerHealthSnapshot, ClusterPoolStateSnapshot, ClusterRpcBoundarySnapshot,
        };
    }
}

#[cfg(test)]
pub(crate) use crate::storage::storage_api::auth_test;

#[cfg(test)]
pub(crate) mod config_test {
    pub(crate) use crate::storage::storage_api::DisksLayout;
}

pub(crate) mod error {
    pub(crate) use crate::storage::storage_api::concurrency_consumer::ForegroundWriteRejectionReason;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_disk::error::Error as DiskError;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_disk::error_reduce::{
        OBJECT_OP_IGNORED_ERRS, reduce_read_quorum_errs, reduce_write_quorum_errs,
    };
    pub(crate) mod contract {
        pub(crate) use super::super::storage_contracts::error::StorageErrorCode;

        pub(crate) mod range {
            pub(crate) use super::super::super::storage_contracts::HTTPRangeError;
        }
    }

    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::UnreadableBucketConfig;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::{
        is_unreadable_config_error, unreadable_config_refusal,
    };
    pub(crate) use crate::storage::storage_api::ecstore_error::PoolMetadataError;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_error::PoolMetadataFailure;
    pub(crate) use crate::storage::storage_api::{QuotaError, StorageError};
}

pub(crate) mod license {
    pub(crate) use crate::storage::storage_api::{
        ECStore, StorageError, ecstore_config::com::read_config_limited_no_lock, save_config_no_lock, supports_revisioned_writes,
        with_config_object_read_lock, with_config_object_write_lock,
    };
}

pub(crate) mod kms {
    pub(crate) mod contract {
        pub(crate) mod bucket {
            pub(crate) use super::super::super::storage_contracts::{BucketOperations, BucketOptions};
        }

        pub(crate) mod list {
            pub(crate) use super::super::super::storage_contracts::ListOperations;
        }

        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::ObjectOperations;
        }
    }

    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
        isolated_store_over_temp_disks, open_store_over_temp_disks,
    };
    pub(crate) use crate::storage::storage_api::{ECStore, InstanceContext, StorageError};
    pub(crate) type StorageObjectOptions = crate::storage::storage_api::StorageObjectOptions;
    pub(crate) use crate::storage::storage_api::{
        BucketKeyRewrapCache, ObjectDekRewrapOutcome, rewrap_object_encryption_metadata,
    };

    /// Bucket SSE configuration for the KMS deletion reference gate;
    /// `Err(StorageError::ConfigNotFound)` when the bucket has none.
    pub(crate) async fn get_bucket_sse_config(
        bucket: &str,
    ) -> Result<rustfs_gateway_types::persistence::PersistedBucketEncryptionConfiguration, StorageError> {
        crate::storage::storage_api::ecstore_bucket::metadata_sys::get_sse_config(bucket)
            .await
            .map(|(config, _)| config)
    }
}

pub(crate) mod protocols {
    pub(crate) mod client {
        pub(crate) use crate::storage::storage_api::access_consumer::access_owned::listing_multipart::authorize_list_objects_v2;
        pub(crate) use crate::storage::storage_api::access_consumer::{MultipartStagingOperation, ReqInfo, authorize_request};
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::contract::bucket::{BucketOperations, MakeBucketOptions};
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::contract::object::ObjectIO;
        pub(crate) use crate::storage::storage_api::request_context_consumer::RequestContext;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::{StorageObjectOptions, StoragePutObjReader};
        #[cfg(test)]
        pub(crate) use rustfs_gateway_types::dto::ListObjectsV2Input;
        #[cfg(all(test, any(feature = "webdav", feature = "sftp")))]
        pub(crate) use rustfs_s3_types::S3ErrorCode;

        /// WebDAV quota reporting surface (`session_capacity_view`): bucket
        /// quota config, cached usage, and the console's erasure-aware usable
        /// capacity, all read from caches/snapshots only.
        #[cfg(feature = "webdav")]
        pub(crate) mod capacity {
            pub(crate) use super::super::super::storage_contracts::StorageAdminApi;
            pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::get_quota_config;
            pub(crate) use crate::storage::storage_api::ecstore_capacity::{
                get_total_usable_capacity, get_total_usable_capacity_free,
            };
            pub(crate) use crate::storage::storage_api::ecstore_data_usage::{
                get_bucket_usage_memory, lookup_degraded_bucket_usage_baseline,
            };
            pub(crate) use crate::storage::storage_api::ecstore_error::{Error as BucketConfigError, is_err_bucket_not_found};
        }
    }
}

pub(crate) mod server {
    pub(crate) mod directory_copy {
        pub(crate) use crate::storage::storage_api::contract::multipart::MultipartOperations;
        pub(crate) use crate::storage::storage_api::sse_consumer::{SseKmsPrincipal, SseKmsPrincipalExt};
        pub(crate) use crate::storage::storage_api::{StorageError, StorageObjectOptions};
    }

    #[cfg(test)]
    pub(crate) mod gateway_stack {
        pub(crate) use crate::storage::storage_api::contract::multipart::PartInfo;
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::get_object_lock_config;
    }

    pub(crate) mod event {
        pub(crate) mod contract {
            #[cfg(test)]
            pub(crate) mod lifecycle {
                pub(crate) use super::super::super::super::storage_contracts::TransitionedObject;
            }
        }

        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_event::send_event;
        pub(crate) use crate::storage::storage_api::helper_consumer::spawn_delivery;
        pub(crate) use crate::storage::storage_api::{
            EventArgs, StorageObjectInfo, read_existing_server_config_no_lock, register_event_dispatch_hook,
            with_server_config_read_lock,
        };
    }

    pub(crate) mod http {
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_cluster::{
            CapabilityBits, FleetCapabilityRuntime, fleet_capability_runtime,
        };
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_disk::{
            DiskAPI, DiskOption, new_disk, with_background_resource_unit,
        };
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_rpc::{
            AuthenticatedPeerCapabilityBitset, CapabilityBitsetAdvertisement, PeerCapabilityBitsetObservation,
            RPC_CAPABILITY_BITSET_HEADER, RPC_CAPABILITY_BITSET_PROOF_HEADER, RPC_CAPABILITY_BITSET_VERSION_V1,
            RpcReplayCacheAdmissionError,
        };
        pub(crate) use crate::storage::storage_api::ecstore_rpc::{
            TonicInterceptor, gen_tonic_signature_interceptor, node_service_time_out_client,
        };
        pub(crate) use crate::storage::storage_api::{
            RemoteBackgroundIo, ServerContextSlot, TONIC_RPC_PREFIX, normalize_tonic_rpc_audience,
            rpc_auth_is_resource_exhausted, rpc_background_admission, tonic_boot_epoch_challenge,
            tonic_boot_epoch_response_headers_with_local_fleet_capabilities, tonic_msgpack_manifest_capability_requested,
            tonic_rpc_auth_failure_reason, verify_tonic_rpc_signature_with_bootstrap_and_peer, with_remote_background_io,
        };

        pub(crate) fn try_current_local_node_name() -> Option<String> {
            crate::storage::storage_api::try_current_local_node_name()
        }

        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::{
            Endpoint, EndpointServerPools, Endpoints, PeerRestClient, PoolEndpoints, ScannerScopedDirtyUsageAckEntry,
            find_local_disk_by_ref, gen_signature_headers, gen_tonic_replay_scope_headers, gen_tonic_signature_headers,
            get_global_lock_client, get_global_lock_clients, init_local_disks, init_lock_clients,
            tonic_boot_epoch_response_headers, tonic_boot_epoch_response_headers_with_capabilities,
            verify_tonic_boot_epoch_response, verify_tonic_peer_capability_bitset_response,
        };

        pub(crate) mod request_context {
            pub(crate) use crate::storage::storage_api::request_context_consumer::RequestContext;
        }

        /// The access-phase functions the gateway stack shares with the legacy access hooks.
        pub(crate) mod access {
            /// The per-batch authorization shapes, one module per migration batch.
            pub(crate) use crate::storage::storage_api::access_consumer::access_owned;
            pub(crate) use crate::storage::storage_api::access_consumer::{
                AccessMarkers, ReqInfo, VerifiedSignature, admit_operation, authorize_bucket_config_mutation,
                authorize_bucket_request, authorize_bucket_tag_deletion, authorize_object_request, resolve_req_info,
            };
            pub(crate) use crate::storage::storage_api::access_consumer::{
                AuthorizationRequest, BucketConfigMutationSnapshot, BucketGenerationGuard, CopySourceBucketGenerationGuard,
                DenialAuditor, MultipartSseConditions, MultipartSseOperation, ObjectTagConditions, OdmReadGenerationGuard,
                PendingDeleteBucketGenerationGuard, PostObjectPolicyHeaders, RequestedCopySource, RequestedObjectLegalHold,
                RequestedObjectLockRetainUntil, RequestedObjectLockRetention, RequestedObjectTags, TableDataPlaneListAccess,
                TableDataPlanePublicationGuards, authorize_replication_only_put_headers, authorize_request,
                authorize_staged_multipart_part, authorize_write_etag_condition, destination_version_id,
                has_write_offset_bytes_header, load_bucket_generation, missing_req_info_error,
                set_requested_object_lock_retain_until, table_data_plane_content_mutation, versioned_acl_action,
                versioned_read_action, versioned_tagging_action,
            };
            pub(crate) use crate::storage::storage_api::ecstore_bucket::replication::REPLICA_REPAIR_DEPLOYMENT_HEADER;

            #[cfg(test)]
            pub(crate) mod test_support {
                pub(crate) use crate::storage::storage_api::access_consumer::{AuthorizationRequest, ReqInfo};
                pub(crate) use crate::storage::storage_api::contract::bucket::{
                    BucketOperations, DeleteBucketOptions, MakeBucketOptions,
                };
                pub(crate) use crate::storage::storage_api::contract::multipart::{CompletePart, MultipartOperations};
                pub(crate) use crate::storage::storage_api::contract::object::{ObjectIO, ObjectOperations};
                pub(crate) use crate::storage::storage_api::{
                    StorageObjectOptions as ObjectOptions, StoragePutObjReader, get_bucket_metadata, is_err_object_not_found,
                    set_bucket_metadata,
                };
            }
        }

        pub(crate) mod rpc {
            pub(crate) use crate::storage::storage_api::rpc_consumer::InternodeRpcService;
        }

        pub(crate) mod tonic_service {
            pub(crate) use crate::storage::storage_api::tonic_service_consumer::RenameStreamPeer;
            #[cfg(test)]
            pub(crate) use crate::storage::storage_api::tonic_service_consumer::make_scanner_control_server;
            #[cfg(test)]
            pub(crate) use crate::storage::storage_api::tonic_service_consumer::make_server;
            #[cfg(test)]
            pub(crate) use crate::storage::storage_api::tonic_service_consumer::{
                heal_topology_fingerprint, make_heal_control_server_for_source,
            };
            pub(crate) use crate::storage::storage_api::tonic_service_consumer::{
                make_heal_control_server_with_cache, make_scanner_control_server_for_slot, make_server_for_slot,
                make_tier_mutation_control_server_for_slot,
            };
        }
    }

    pub(crate) mod layer {
        pub(crate) use crate::storage::storage_api::apply_cors_headers;

        #[cfg(feature = "diagnostic-local-batch")]
        pub(crate) mod batch_diagnostic {
            #[cfg(test)]
            pub(crate) use crate::storage::storage_api::ecstore_diagnostic::current_request_id;
            pub(crate) use crate::storage::storage_api::ecstore_diagnostic::{in_request_context, request_context};
        }

        pub(crate) mod request_context {
            pub(crate) use crate::storage::storage_api::request_context_consumer::{
                RequestContext, extract_request_id_from_headers, in_propagated_request_id,
            };
        }
    }

    pub(crate) mod module_switch {
        pub(crate) use crate::storage::storage_api::ecstore_config::com::{
            read_config_preserve_empty_with_metadata_opts, save_config_if_current_no_lock,
        };
        pub(crate) use crate::storage::storage_api::{
            Error, StorageObjectOptions as ObjectOptions, read_config, read_config_no_lock, save_config_no_lock,
            with_config_object_read_lock, with_config_object_write_lock,
        };
    }

    pub(crate) mod readiness {
        pub(crate) mod contract {
            pub(crate) mod admin {
                pub(crate) use super::super::super::super::storage_contracts::{DiskSetSelector, StorageAdminApi};
            }
        }

        pub(crate) use crate::storage::storage_api::ecstore_disk::DiskStore;
        pub(crate) use crate::storage::storage_api::ecstore_notification::{
            acquire_cross_pool_fence_fleet_proof, acquire_or_probe_cross_pool_fence_fleet_proof,
            trigger_fleet_capability_probe_refresh,
        };
        pub(crate) use crate::storage::storage_api::ecstore_rpc::PeerDriveAdmissionView;
        pub(crate) use crate::storage::storage_api::{
            Endpoint, EndpointServerPools, PeerRestClient, get_global_notification_sys, is_dist_erasure,
        };

        pub(crate) fn disk_endpoint_snapshot(disk: &DiskStore) -> Endpoint {
            crate::storage::storage_api::ecstore_disk::DiskAPI::endpoint(disk.as_ref())
        }

        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_disk::{DiskOption, new_disk};
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::{Endpoints, PoolEndpoints};
    }

    pub(crate) mod runtime_sources {
        pub(crate) use crate::storage::storage_api::ECStore;
    }
}

/// Storage surface of the connect diagnostics module
/// (`crate::connect::diagnostics`): disk info and admin API primitives used
/// by the health-check observation path.
pub(crate) mod connect {
    pub(crate) mod contract {
        pub(crate) mod admin {
            pub(crate) use super::super::super::storage_contracts::{DiskSetSelector, StorageAdminApi};
        }
    }

    pub(crate) use crate::storage::storage_api::{DiskInfoOptions, StorageDiskRpcExt};
}

/// Storage surface of the site-replication service module
/// (`crate::site_replication`, backlog#1840): bucket metadata, bucket
/// targets, replication-config primitives, and the config-object lock
/// helpers its state transaction runs on.
pub(crate) mod site_replication {
    pub(crate) use super::storage_contracts::{BucketOperations, BucketOptions, NamespaceLocking};
    pub(crate) use crate::storage::storage_api::ecstore_bucket::bucket_target_sys::BucketTargetSys;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::lifecycle::lifecycle::{
        format_lifecycle_date, parse_lifecycle_date,
    };
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::{
        BUCKET_REPLICATION_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG, BucketMetadata,
    };
    pub(crate) use crate::storage::storage_api::ecstore_config::com::read_config_preserve_empty_with_metadata_opts;
    pub(crate) use crate::storage::storage_api::ecstore_object::WriteCommitGuard;

    pub(crate) use crate::storage::storage_api::ecstore_bucket::replication::OperatorRuleContract;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::target::{
        BucketTarget, BucketTargetType, BucketTargets, Credentials, LatencyStat, ReplicaRepairEndpoint,
    };
    pub(crate) use crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_config::com::save_config;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::{Endpoint, Endpoints, PoolEndpoints};

    pub(crate) use crate::storage::storage_api::{
        ECStore, EndpointServerPools, StorageError, StorageObjectOptions, delete_config_no_lock, is_err_bucket_not_found,
        lock_bucket_targets_metadata, read_config, read_config_no_lock, save_config_no_lock, with_config_object_read_lock,
        with_config_object_write_lock,
    };
    pub(crate) use crate::storage::storage_api::{RUSTFS_META_BUCKET, get_lock_acquire_timeout};

    pub(crate) mod metadata_sys {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
            BucketMetadataMutationGuard, acquire_bucket_metadata_transaction_lock_for_incarnation,
            capture_bucket_metadata_incarnation, get, get_replication_config, get_versioning_config, list_bucket_targets,
            update_if_incarnation, update_under_transaction_lock,
        };
    }
}

pub(crate) mod startup {
    pub(crate) mod heal_control {
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::heal_control_startup_consumer::heal_topology_fingerprint;
        pub(crate) use crate::storage::storage_api::heal_control_startup_consumer::initialize_heal_topology_fingerprint;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::start_remote_version_state_fleet_probe;
    }

    pub(crate) mod background {
        #[cfg(any(target_os = "linux", test))]
        pub(crate) use crate::storage::storage_api::BackgroundMemoryBudget;
        pub(crate) use crate::storage::storage_api::{
            BitrotSelfTestError, ECStore, bitrot_self_test, set_workload_admission_snapshot_provider,
        };
        #[cfg(any(target_os = "linux", all(test, unix)))]
        pub(crate) use crate::storage::storage_api::{PhysicalDiskSample, PhysicalDiskSampler};
    }

    pub(crate) mod bucket_metadata {
        pub(crate) mod contract {
            pub(crate) mod bucket {
                pub(crate) use super::super::super::super::storage_contracts::{BucketOperations, BucketOptions};
            }
        }

        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_bucket::{
            metadata::BUCKET_TARGETS_FILE,
            metadata_sys::update as update_bucket_metadata_config,
            replication::{ResyncOpts, ResyncStatusType},
            target::{BucketTarget, BucketTargets},
        };
        pub(crate) use crate::storage::storage_api::{
            ECStore, Error, Result, get_global_replication_pool, init_background_replication, init_bucket_metadata_sys,
            reconcile_bucket_resync_target_intents_partial, try_migrate_bucket_metadata, try_migrate_iam_config,
        };
    }

    pub(crate) mod deadlock {
        pub(crate) use crate::storage::storage_api::deadlock_detector_consumer::get_deadlock_detector;
    }

    pub(crate) mod fs_guard {
        pub(crate) use crate::storage::storage_api::EndpointServerPools;
    }

    pub(crate) mod iam {
        pub(crate) use crate::storage::storage_api::ECStore;
    }

    pub(crate) mod init {
        pub(crate) use crate::storage::storage_api::ecstore_bucket::config_parse_mode::validate_bucket_config_parse_mode_env;
        pub(crate) use crate::storage::storage_api::{
            get_bucket_notification_config, process_lambda_configurations, process_queue_configurations,
            process_topic_configurations,
        };

        pub(crate) mod concurrency {
            pub(crate) use crate::storage::storage_api::concurrency_consumer::get_concurrency_manager;
        }
    }

    pub(crate) mod lifecycle {
        pub(crate) use crate::storage::storage_api::ECStore;
    }

    pub(crate) mod sse {
        pub(crate) use crate::storage::storage_api::sse_consumer::init_sse_startup;
    }

    pub(crate) mod notification {
        pub(crate) use crate::storage::storage_api::{EndpointServerPools, Result, new_global_notification_sys};

        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::Error;
    }

    pub(crate) mod runtime_sources {
        pub(crate) use crate::storage::storage_api::{InstanceContext, set_global_rustfs_port};
    }

    pub(crate) mod services {
        pub(crate) use super::super::storage_contracts::StorageAdminApi;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::StorageError;
        #[cfg(all(test, unix))]
        pub(crate) use crate::storage::storage_api::access_consumer::ReqInfo;
        #[cfg(all(test, unix))]
        pub(crate) use crate::storage::storage_api::contract::bucket::MakeBucketOptions;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::contract::bucket::{BucketOperations, DeleteBucketOptions};
        pub(crate) use crate::storage::storage_api::ecstore_data_usage::load_data_usage_from_backend;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::managed::ManagedObjectAccess;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::managed::ManagedObjectOperation;
        #[cfg(all(test, unix))]
        pub(crate) use crate::storage::storage_api::managed::{
            AccountNamespaceId, BucketHandle, BucketKind, BucketPublicName, ManagedTableId, make_managed_bucket,
        };
        #[cfg(all(test, unix))]
        pub(crate) use crate::storage::storage_api::request_context_consumer::RequestContext;
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::test_consumer::sse::{
            RecordingKmsKeyAuthorizer, TestAuthorizationHooks, kms_sse_dek_provider_for_test, set_sse_dek_provider_for_test,
        };
        pub(crate) use crate::storage::storage_api::{ECStore, EndpointServerPools, ServerContextSlot};
    }

    pub(crate) mod shutdown {
        pub(crate) use crate::storage::storage_api::helper_consumer::drain_background_deliveries;
        pub(crate) use crate::storage::storage_api::scanner_journal_consumer::flush_durable_dirty_usage_journal_on_shutdown;
        pub(crate) use crate::storage::storage_api::{
            mark_get_metadata_read_version_coalescing_service_ready, shutdown_background_monitors, shutdown_background_services,
            store_compression_total_in_backend, wait_for_detached_mutations,
        };
    }

    pub(crate) mod storage {
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::ecstore_config::storageclass::{
            INLINE_BLOCK_ENV, OPTIMIZE_ENV, RRS_ENV, STANDARD_ENV,
        };
        pub(crate) use crate::storage::storage_api::ecstore_storage::DynamicECStoreHandle;
        #[cfg(all(feature = "nixl", target_os = "linux"))]
        pub(crate) use crate::storage::storage_api::rpc_consumer::nixl_server;
        #[cfg(feature = "internode-transport")]
        pub(crate) use crate::storage::storage_api::rpc_consumer::{
            ExternalControlService, InstalledControlService, InternodeDataTransport, PeerControlClient,
        };
        pub(crate) use crate::storage::storage_api::{
            ECStore, EndpointServerPools, InstanceContext, bootstrap_instance_ctx, global_config_init_error_is_deterministic,
            init_compression_total_memory_from_backend, init_ecstore_config, init_global_config_sys,
            init_local_disks_with_instance_ctx, init_lock_clients, init_scanner_dirty_usage_journal, new_instance_ctx,
            prewarm_local_disk_id_map_with_instance_ctx, refresh_lock_clients, stage_prefix_local_disks_preserving_rpc_map,
            try_migrate_server_config,
        };
    }
}

pub(crate) mod workload {
    pub(crate) mod admission {
        pub(crate) use crate::storage::storage_api::{bucket_metadata_runtime_initialized, replication_queue_current_count};
    }

    pub(crate) mod concurrency {
        #[cfg(test)]
        pub(crate) use crate::storage::storage_api::concurrency_consumer::ConcurrencyManager;
        pub(crate) use crate::storage::storage_api::concurrency_consumer::get_concurrency_manager;
    }
}

pub(crate) mod vector {
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::managed::{
        AccountNamespaceId, BucketIncarnation, BucketPublicName, StorageBucketId,
    };
    pub(crate) use crate::storage::storage_api::managed::{
        BucketHandle, BucketIncarnationFenceGuard, BucketKind, ManagedObjectAccess, ManagedObjectOperation, ManagedTableId,
    };
}

pub(crate) mod table {
    #[cfg(test)]
    pub(crate) mod managed {
        pub(crate) use crate::storage::storage_api::managed::{
            AccountNamespaceId, BucketHandle, BucketIncarnation, BucketIncarnationFenceGuard, BucketKind, BucketPublicName,
            ManagedBucketStorage, ManagedTableId, StorageBucketId,
        };
    }

    #[cfg(test)]
    pub(crate) mod contract {
        pub(crate) mod object {
            pub(crate) use super::super::super::storage_contracts::ObjectIO;
        }
    }

    pub(crate) use crate::storage::storage_api::get_bucket_metadata;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::{
        RUSTFS_META_BUCKET, StorageError, StorageObjectOptions, StorageObjectToDelete, StoragePutObjReader,
        get_lock_acquire_timeout,
    };

    #[cfg(test)]
    pub(crate) mod test_support {
        pub(crate) use crate::storage::storage_api::contract::bucket::{BucketOperations, MakeBucketOptions};
        pub(crate) use crate::storage::storage_api::managed::HealOpts;
    }
}

pub(crate) mod pool_reload {
    pub(crate) use super::storage_contracts::NamespaceLocking;
    pub(crate) use crate::storage::storage_api::ecstore_config::com::read_config_limited_preserve_empty_with_metadata_opts;
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_config::com::save_config;
    pub(crate) use crate::storage::storage_api::ecstore_config::storageclass;
    pub(crate) use crate::storage::storage_api::ecstore_layout::{EndpointServerPools, SetupType};
    pub(crate) use crate::storage::storage_api::ecstore_notification::{
        NotificationSys, has_decommission_target_fence_fleet_proof, trigger_fleet_capability_probe_refresh,
    };
    pub(crate) use crate::storage::storage_api::ecstore_object::WriteCommitGuard;
    pub(crate) use crate::storage::storage_api::ecstore_rebalance::{RebalStatus, RebalanceMeta};
    #[cfg(test)]
    pub(crate) use crate::storage::storage_api::ecstore_rebalance::{
        RebalanceInfo, RebalanceStats, test_util::test_store_with_persisted_rebalance_meta,
    };
    pub(crate) use crate::storage::storage_api::ecstore_rpc::PeerRestClient;
    pub(crate) use crate::storage::storage_api::ecstore_runtime::current_ctx;
    pub(crate) use crate::storage::storage_api::ecstore_storage::{
        CandidateDiskFormatState, CandidateDiskProbeReport, ECStore, PoolGeometrySummary, TopologyDiff, TopologyReloadMode,
        TopologyTransitionKind, analyze_topology_transition, summarize_endpoint_pools,
    };
    pub(crate) use crate::storage::storage_api::heal_control_startup_consumer::compute_heal_topology_fingerprint;
    pub(crate) use crate::storage::storage_api::{
        RUSTFS_META_BUCKET, StorageError, StorageObjectOptions, get_global_notification_sys, get_lock_acquire_timeout,
        save_config_no_lock, with_config_object_write_lock,
    };
}

pub(crate) mod bucket_engine {
    pub(crate) use crate::storage::storage_api::ECStore;
    pub(crate) use crate::storage::storage_api::contract::list::ListOperations;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::{BUCKET_ENGINE_CONFIG, BucketMetadata};
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
        capture_bucket_metadata_incarnation, get as get_bucket_metadata, register_bucket_config_subscriber, update_if_incarnation,
    };
    pub(crate) use crate::storage::storage_api::{
        StorageError, get_bucket_sse_config, get_global_endpoints_opt, get_global_notification_sys,
    };
}

pub(crate) mod on_demand_migration {
    pub(crate) use crate::storage::storage_api::ECStore;
    pub(crate) use crate::storage::storage_api::StorageObjectOptions as ObjectOptions;
    pub(crate) use crate::storage::storage_api::contract::{
        namespace::NamespaceLocking, object::HTTPPreconditions, object::ObjectOperations, range::HTTPRangeSpec,
    };
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG;
    pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
        BucketSettingsSnapshot, get_on_demand_migration_config, get_on_demand_migration_config_in,
        register_bucket_config_subscriber,
    };
    pub(crate) use crate::storage::storage_api::ecstore_bucket::remote_s3_client;
    pub(crate) use crate::storage::storage_api::ecstore_config::com::{read_config_with_metadata, save_config_with_opts};
    pub(crate) use crate::storage::storage_api::ecstore_disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
    pub(crate) use crate::storage::storage_api::ecstore_error::Error as StorageError;
    pub(crate) use crate::storage::storage_api::ecstore_object::WriteCompletion;
    pub(crate) use crate::storage::storage_api::ecstore_set_disk::get_lock_acquire_timeout;
    pub(crate) use crate::storage::storage_api::ecstore_storage::DynamicECStoreHandle;

    #[cfg(test)]
    pub(crate) mod test_support {
        pub(crate) use crate::storage::storage_api::contract::bucket::{BUCKET_LIFECYCLE_LOCK_OBJECT, BucketOperations};
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata::{
            BUCKET_ON_DEMAND_MIGRATION_CONFIG, BucketMetadata,
        };
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        pub(crate) use crate::storage::storage_api::ecstore_bucket::metadata_sys::{BucketMetadataSys, init_bucket_metadata_sys};
        pub(crate) use crate::storage::storage_api::ecstore_set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
    }
}
