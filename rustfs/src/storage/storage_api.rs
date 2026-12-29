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

//! Storage owner-local boundary for ECStore facade and storage contract symbols.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::future::BoxFuture;
use rand::RngExt as _;
#[cfg(any(target_os = "linux", test))]
pub(crate) use rustfs_ecstore::api::disk::BackgroundMemoryBudget;
#[cfg(any(target_os = "linux", all(test, unix)))]
pub(crate) use rustfs_ecstore::api::disk::{PhysicalDiskSample, PhysicalDiskSampler};
pub(crate) use rustfs_ecstore::set_build_commit_id;
use rustfs_storage_api as storage_contracts;

pub(crate) mod ecstore_integrity {
    pub(crate) use rustfs_ecstore::api::integrity::{
        AuditPlan, IntegrityError, InventoryPage, ItemState, Job, JobControl, JobMode, JobRequest, JobState, MAX_ITEMS,
        Protection, Readiness, control_if_current, control_job, create_job, get_job, inventory, plan_audit, readiness,
        resume_job,
    };
}

pub(crate) mod ecstore_diagnostic {
    pub(crate) use rustfs_ecstore::api::diagnostic::DELETE_TIMING_TARGET;
    #[cfg(all(test, feature = "diagnostic-local-batch"))]
    pub(crate) use rustfs_ecstore::api::diagnostic::current_request_id;
    #[cfg(feature = "diagnostic-read-version-caller")]
    pub(crate) use rustfs_ecstore::api::diagnostic::{
        ReadVersionContextBoundary, ReadVersionEntrySource, with_captured_read_version_context, with_read_version_spawn_context,
    };
    #[cfg(all(test, feature = "diagnostic-read-version-caller"))]
    pub(crate) use rustfs_ecstore::api::diagnostic::{current_read_version_entry_source, with_read_version_entry};
    #[cfg(feature = "diagnostic-local-batch")]
    pub(crate) use rustfs_ecstore::api::diagnostic::{in_request_context, request_context};
}
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

const BUCKET_TARGETS_METADATA_LOCK_SHARDS: usize = 256;
const BUCKET_RESYNC_LOCK_RETRY_BASE_MS: u64 = 100;
const BUCKET_RESYNC_LOCK_RETRY_MAX_MS: u64 = 2_000;
const EVENT_REPLICATION_RESYNC_INTENT_ORPHANED: &str = "replication_resync_intent_orphaned";
const EVENT_REPLICATION_RESYNC_STARTUP_LOCK_RECOVERED: &str = "replication_resync_startup_lock_recovered";
const EVENT_REPLICATION_RESYNC_STARTUP_LOCK_RETRY: &str = "replication_resync_startup_lock_retry";
const LOG_COMPONENT_STORAGE: &str = "storage";
const LOG_SUBSYSTEM_REPLICATION: &str = "replication";
static BUCKET_TARGETS_METADATA_LOCKS: LazyLock<Vec<Arc<Mutex<()>>>> = LazyLock::new(|| {
    (0..BUCKET_TARGETS_METADATA_LOCK_SHARDS)
        .map(|_| Arc::new(Mutex::new(())))
        .collect()
});

pub(crate) fn lock_bucket_targets_metadata(bucket: &str) -> BoxFuture<'static, OwnedMutexGuard<()>> {
    let lock = BUCKET_TARGETS_METADATA_LOCKS[bucket_targets_metadata_lock_shard(bucket)].clone();
    Box::pin(async move { lock.lock_owned().await })
}

fn bucket_targets_metadata_lock_shard(bucket: &str) -> usize {
    let mut hasher = DefaultHasher::new();
    bucket.hash(&mut hasher);
    hasher.finish() as usize % BUCKET_TARGETS_METADATA_LOCK_SHARDS
}

pub(crate) mod contract {
    pub(crate) mod admin {
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::DiskSetSelector;
        pub(crate) use super::super::storage_contracts::StorageAdminApi;
    }

    pub(crate) mod bucket {
        pub(crate) use super::super::storage_contracts::{
            BUCKET_LIFECYCLE_LOCK_OBJECT, BucketInfo, BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions,
        };
    }

    pub(crate) mod namespace {
        pub(crate) use super::super::storage_contracts::NamespaceLocking;
    }

    pub(crate) mod list {
        pub(crate) use super::super::storage_contracts::ListOperations;
    }

    pub(crate) mod multipart {
        pub(crate) use super::super::storage_contracts::{MultipartCompletionAuthorization, MultipartOperations};
        pub(crate) const MAX_MULTIPART_PART_NUMBER: i32 = 10000;
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::{CompletePart, PartInfo};
    }

    pub(crate) mod object {
        pub(crate) use super::super::storage_contracts::{
            DeletedObject, HTTPPreconditions, ObjectIO, ObjectLockDeleteOptions, ObjectOperations, ObjectToDelete,
        };
    }

    pub(crate) mod range {
        pub(crate) use super::super::storage_contracts::HTTPRangeSpec;
    }

    pub(crate) mod topology {
        pub(crate) use super::super::storage_contracts::{DiskCapabilities, TopologyCapabilities, TopologySnapshot};
    }
}

pub(crate) use rustfs_ecstore::api::object::CurrentObjectSnapshot;
pub(crate) type StorageDeletedObject = contract::object::DeletedObject;
pub(crate) type StorageObjectInfo = super::ObjectInfo;
pub(crate) type StorageObjectLockDeleteOptions = contract::object::ObjectLockDeleteOptions;
pub(crate) type StorageObjectOptions = super::ObjectOptions;
#[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
pub(crate) type StorageGetObjectSink = ecstore_object::GetObjectSink;
#[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
pub(crate) type StorageGetObjectSinkSegments = ecstore_object::GetObjectSinkSegments;
#[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
pub(crate) type StorageGetObjectSinkWriter = ecstore_object::GetObjectSinkWriter;
pub(crate) type StoragePrepareSelectObjectSnapshotError = ecstore_object::PrepareSelectObjectSnapshotError;
pub(crate) type StorageSelectObjectSnapshot = ecstore_object::SelectObjectSnapshot;
pub(crate) type StorageObjectToDelete = contract::object::ObjectToDelete;
pub(crate) type StoragePutObjReader = super::PutObjReader;
pub(crate) use super::s3_support::{
    RFC1123, apply_bucket_default_lock_retention, apply_cors_headers, check_preconditions, check_preconditions_with_etag,
    evaluate_read_preconditions, get_buffer_size_opt_in, get_validated_store, has_read_preconditions,
    load_bucket_object_lock_config_state, parse_object_lock_legal_hold_native, parse_object_lock_retention_native,
    parse_object_version_id, parse_part_number_i32_to_usize, process_lambda_configurations, process_queue_configurations,
    process_topic_configurations, remove_object_lock_metadata_for_copy, validate_bucket_exists,
    validate_bucket_object_lock_enabled_state, validate_list_object_unordered_with_delimiter, validate_new_object_key,
    validate_object_key,
};
pub(crate) use super::sse::{
    BucketKeyRewrapCache, DecryptionRequest, EncryptionRequest, ObjectDekRewrapOutcome, PrepareEncryptionRequest,
    SseKmsPrincipal, authorize_sse_kms_multipart_write, authorize_sse_kms_object_read, bind_select_bucket_key_reader,
    classify_sse_read_response, extract_server_side_encryption_from_headers, project_sse_read_response_headers,
    rewrap_object_encryption_metadata, sse_decryption, sse_encryption, sse_prepare_encryption, strip_managed_encryption_metadata,
    validate_sse_headers_for_read, validate_sse_headers_for_write, validate_ssec_for_read,
};

pub(crate) mod access_consumer {
    pub(crate) use super::super::access_owned;
    pub(crate) use super::super::access_owned::bucket_core::requested_bucket_force_delete;
    #[cfg(test)]
    pub(crate) use super::super::access_owned::listing_multipart::authorize_get_part;
    pub(crate) use super::super::access_owned::listing_multipart::{authorize_get_part_active, authorize_get_part_version};
    pub(crate) use super::super::access_owned::object_commit::CopySourceObject;
    pub(crate) use super::super::access_owned::object_commit::authorize_copy_object_tags;
    pub(crate) use super::super::access_owned::object_read::authorize_get_object;
    pub(crate) use super::super::authorization::{AccessMarkers, VerifiedSignature, admit_operation, resolve_req_info};
    pub(crate) use super::super::authorization::{
        AuthorizationRequest, has_bypass_governance_header, recursive_force_delete_has_authenticated_caller,
        replication_request_authorized, req_info_mut, req_info_ref, set_requested_object_lock_retain_until,
    };
    pub(crate) use super::super::authorization::{
        BucketConfigMutationSnapshot, BucketGenerationGuard, CopySourceBucketGenerationGuard, OdmReadGenerationGuard,
        PendingDeleteBucketGenerationGuard, apply_bucket_generation_guard, apply_copy_source_bucket_generation_guard,
        bucket_config_mutation_incarnation, load_bucket_generation_from_store, odm_read_generation, prepare_odm_read_generation,
        retained_table_data_plane_publication_guards,
    };
    pub(crate) use super::super::authorization::{MultipartSseConditions, ObjectTagConditions};
    pub(crate) use super::super::authorization::{
        TABLE_DATA_PLANE_LIST_CURSOR_PREFIX, TableDataPlaneListAccess, TableDataPlaneListCursorPosition,
        TableDataPlanePublicationGuards,
    };
    pub(crate) use super::super::authorization::{
        authorize_bucket_config_mutation, authorize_bucket_request, authorize_bucket_tag_deletion, authorize_object_request,
    };
    pub(crate) use super::super::authorization::{
        authorize_missing_object_disclosure, authorize_request, authorize_request_core, log_list_buckets_iam_explicit_deny,
        log_list_buckets_iam_implicit_deny, prepare_list_buckets_iam_authorization,
    };
    pub(crate) use super::super::authorization::{
        authorize_replication_only_put_headers, authorize_staged_multipart_part, authorize_write_etag_condition,
        has_write_offset_bytes_header, load_bucket_generation, missing_req_info_error, table_data_plane_content_mutation,
    };
    pub(crate) use super::super::authorization_actions::{
        delete_object_authorize_action, versioned_acl_action, versioned_read_action, versioned_tagging_action,
    };
    pub(crate) use super::super::denial_audit::DenialAuditor;
    pub(crate) use super::super::helper::{AuditRequestView, DenialScope};
    pub(crate) use super::super::options::destination_version_id;
    pub(crate) use super::super::req_info::ReqInfo;
    pub(crate) use super::super::request_markers::StagedMultipartPartAuthorization;
    pub(crate) use super::super::request_markers::{
        MultipartSseOperation, MultipartStagingOperation, PostObjectPolicyHeaders, PostObjectRequestMarker, RequestedCopySource,
        RequestedObjectLegalHold, RequestedObjectLockRetainUntil, RequestedObjectLockRetention, RequestedObjectTags,
    };
    pub(crate) use super::ecstore_bucket::utils::check_object_args;
}

#[cfg(test)]
pub(crate) mod auth_test {
    pub(crate) use super::super::authorization::tests::fixture::request;
    pub(crate) use super::super::authorization::{
        AuthorizationRequest, authorization_conditions, authorize_bucket_request, authorize_object_request, request_authz_facts,
    };
    pub(crate) use super::super::request_markers::{PostObjectPolicyHeaders, PostObjectRequestMarker};
    pub(crate) use super::contract::bucket::{BucketOperations, MakeBucketOptions};
    pub(crate) use super::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
    pub(crate) use super::runtime_sources_consumer::ServerContextSlot;
}

#[cfg(test)]
pub(crate) mod owned_parity_consumer {
    pub(crate) use super::super::access_owned::bucket_core::{authorize_create_bucket, authorize_delete_bucket};
    pub(crate) use super::super::access_owned::object_meta::{
        authorize_delete_object_tagging, authorize_put_object_acl, authorize_put_object_tagging,
    };
    pub(crate) use super::super::authorization::bucket_config_mutation_incarnation;
    pub(crate) use super::super::authorization::parity_test_support;
    pub(crate) use super::super::authorization::{AuthorizationRequest, replication_request_authorized};
    pub(crate) use super::super::authorization::{
        authorize_bucket_config_mutation, authorize_object_request, authorize_replication_only_put_headers,
        authorize_staged_multipart_part, authorize_write_etag_condition,
    };
    pub(crate) use super::super::denial_audit::{DenialAuditor, DenialRateLimiter, SUPPRESSED_DENIALS_TAG};
    pub(crate) use super::super::helper::{DenialScope, authorization_denial_entry_for_view};
    pub(crate) use super::super::req_info::ReqInfo;
    pub(crate) use super::super::request_context::RequestContext;
    pub(crate) use super::super::request_markers::{
        PostObjectPolicyHeaders, PostObjectRequestMarker, RequestedCopySource, RequestedObjectLegalHold,
        RequestedObjectLockRetainUntil, RequestedObjectLockRetention, RequestedObjectTags,
    };
}

pub(crate) mod concurrency_consumer {
    #[cfg(test)]
    pub(crate) use super::super::concurrency::SNOWBALL_MEMBER_COMMIT_LIMIT;
    pub(crate) use super::super::concurrency::{
        ConcurrencyManager, CopyInLockReconcile, CopyPrelockAdmission, DiskReadAdmission, ForegroundWriteAdmission,
        ForegroundWriteRejectionReason, GetObjectGuard, IoQueueStatus, IoStrategy, PutObjectGuard, SNOWBALL_STAGING_BYTES_LIMIT,
        get_concurrency_aware_buffer_size, get_concurrency_manager,
    };
}

pub(crate) mod deadlock_detector_consumer {
    #[cfg(test)]
    pub(crate) use super::super::deadlock_detector::RequestHangDetectionPolicy;
    pub(crate) use super::super::deadlock_detector::{DeadlockDetector, get_deadlock_detector};
}

pub(crate) mod ecfs_consumer {
    pub(crate) mod contract {
        pub(crate) mod multipart {
            pub(crate) use super::super::super::contract::multipart::MultipartOperations;
        }
        pub(crate) mod object {
            pub(crate) use super::super::super::contract::object::ObjectOperations;
        }
    }

    pub(crate) mod object_lock {
        pub(crate) use super::super::super::{
            load_bucket_object_lock_config_state, validate_bucket_object_lock_enabled,
            validate_bucket_object_lock_enabled_for_read, validate_bucket_object_lock_enabled_state,
        };
    }

    pub(crate) type StorageObjectOptions = super::StorageObjectOptions;
}

pub(crate) mod s3_support_consumer {
    pub(crate) mod contract {
        pub(crate) mod multipart {
            pub(crate) use super::super::super::contract::multipart::MAX_MULTIPART_PART_NUMBER;
        }
    }

    pub(crate) type StorageObjectInfo = super::StorageObjectInfo;
}

pub(crate) mod head_prefix_consumer {
    pub(crate) use super::super::head_prefix::{head_prefix_not_found_message, probe_prefix_has_children};

    pub(crate) mod contract {
        pub(crate) mod list {
            pub(crate) use super::super::super::contract::list::ListOperations;
        }
    }
}

pub(crate) mod helper_consumer {
    pub(crate) use super::super::helper::{
        DetachedMutationOwnerGuard, OperationHelper, build_owned_event_resp_elements, drain_background_deliveries,
        run_owned_mutation, spawn_background_with_context, spawn_delivery, spawn_delivery_with_context,
        spawn_detached_mutation_owner,
    };
    #[cfg(test)]
    pub(crate) use super::super::helper::{
        MutationCompletionProbe, capture_mutation_event_for_test, pause_committed_mutation_for_test,
    };

    pub(crate) type StorageObjectInfo = super::StorageObjectInfo;
}

pub(crate) mod options_consumer {
    #[cfg(test)]
    pub(crate) use super::super::options::{VERSIONING_CONFIG_LOOKUPS, filter_object_metadata};
    pub(crate) use super::super::options::{
        collect_object_metadata_btree, copy_dst_opts_with_replication_authorization, copy_src_opts, del_opts_with_versioning,
        extract_metadata, extract_metadata_from_mime, extract_metadata_from_mime_with_object_name,
        get_complete_multipart_upload_opts_with_replication_authorization, get_content_sha256_with_query, get_opts,
        has_replication_retention_update, namespace_reserved_user_metadata, normalize_content_encoding_for_storage,
        preserve_unclassified_user_metadata, put_opts_with_bucket_metadata, put_opts_with_replication_authorization,
        validate_archive_content_encoding,
    };
    pub(crate) use rustfs_ecstore::api::rio::validate_compression_scheme;

    pub(crate) mod contract {
        pub(crate) mod object {
            pub(crate) use super::super::super::contract::object::HTTPPreconditions;
        }

        pub(crate) mod range {
            pub(crate) use super::super::super::contract::range::HTTPRangeSpec;
        }
    }

    pub(crate) type StorageObjectOptions = super::StorageObjectOptions;
}

pub(crate) mod request_context_consumer {
    pub(crate) use super::super::request_context::{
        RequestContext, extract_request_id_from_headers, spawn_traced, spawn_traced_join,
    };
    pub(crate) use rustfs_ecstore::api::rpc::in_propagated_request_id;
}

pub(crate) mod rpc_consumer {
    pub(crate) use super::super::rpc::InternodeRpcService;
    #[cfg(feature = "internode-transport")]
    pub(crate) use super::super::rpc::external_transport::{
        ExternalControlService, InstalledControlService, InternodeDataTransport, PeerControlClient,
    };
    #[cfg(all(feature = "nixl", target_os = "linux"))]
    pub(crate) use super::super::rpc::nixl_read::nixl_server;

    pub(crate) mod http_service {
        #[cfg(test)]
        pub(crate) use super::super::Endpoint;
        #[cfg(test)]
        pub(crate) use super::super::ecstore_disk::DiskAPI;
        #[cfg(test)]
        pub(crate) use rustfs_ecstore::api::disk::{BackgroundEncodeBuffer, DiskOption, new_disk};
        pub(crate) use rustfs_ecstore::api::disk::{
            BackgroundPipeWriter, BackgroundReaderStream, background_pipe, can_coalesce_file_writer_bytes,
            write_file_writer_bytes,
        };
        pub(crate) use rustfs_ecstore::api::rpc::with_rpc_background_request;
        pub(crate) const DEFAULT_READ_BUFFER_SIZE: usize = super::super::DEFAULT_READ_BUFFER_SIZE;
        #[cfg(test)]
        pub(crate) use super::super::ecstore_disk::{
            INTERNODE_MMAP_READ_MAX_BYTES, global_internode_in_flight_read_budget_used_bytes,
        };
        pub(crate) use super::super::ecstore_disk::{InternodeReadHeadroomPermit, try_reserve_internode_mmap_read_headroom};
        #[cfg(test)]
        pub(crate) use super::super::ecstore_rpc::{
            StreamAuthMacTemplate, verify_stream_auth_data_frame, verify_stream_auth_eof_frame,
        };
        pub(crate) use super::super::ecstore_rpc::{
            StreamAuthVersion, StreamResponseAuthDomain, StreamResponseAuthSealer, StreamResponseAuthVersion,
        };
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::{
            NS_SCANNER_BODY_SHA256_QUERY, NS_SCANNER_CAPABILITY_CHALLENGE_QUERY, NS_SCANNER_CYCLE_QUERY,
            NS_SCANNER_LEADER_EPOCH_QUERY, NS_SCANNER_REQUEST_ID_QUERY, NS_SCANNER_SERVER_EPOCH_QUERY,
            NS_SCANNER_SESSION_ID_QUERY, NS_SCANNER_SESSION_SEQUENCE_QUERY, NS_SCANNER_TIER_REGISTRY_GENERATION_QUERY,
            PUT_FILE_CAPABILITY_CHALLENGE_QUERY, PUT_FILE_CAPABILITY_QUERY, STREAM_RESPONSE_DATA_HEADER_LEN,
            STREAM_RESPONSE_EOF_FRAME_LEN, WALK_DIR_BODY_SHA256_QUERY,
        };
        pub(crate) use super::super::storage_contracts::{
            NS_SCANNER_PROTOCOL_VERSION, NsScannerCapabilityResponse, PUT_FILE_AUTH_TRAILER_LEN, PUT_FILE_AUTH_V1,
            PUT_FILE_CAPABILITY_VERSION, PutFileCapabilityResponse, STREAM_RESPONSE_AUTH_ACCEPT_HEADER,
            STREAM_RESPONSE_AUTH_HEADER, STREAM_RESPONSE_AUTH_V1, STREAM_RESPONSE_AUTH_V2, STREAM_RESPONSE_FRAME_MAX_PAYLOAD,
            WALK_DIR_STREAM_COMPLETION_V1,
        };
        #[cfg(test)]
        pub(crate) use super::super::storage_contracts::{STREAM_RESPONSE_AUTH_NONCE_QUERY, STREAM_RESPONSE_AUTH_QUERY};
        pub(crate) use super::super::{
            DeleteOptions, DiskStore, RemoteBackgroundIo, StorageDiskRpcExt, WalkDirOptions,
            check_and_record_signed_rpc_nonce_for_peer, find_local_disk_by_ref_for_rpc, find_local_disk_by_ref_for_scanner_rpc,
            rpc_background_admission, sign_ns_scanner_capability_with_usage_capabilities,
            sign_ns_scanner_tier_registry_preflight_capability, sign_ns_scanner_usage_watch_capability, sign_put_file_capability,
            verify_put_file_auth_trailer, verify_rpc_signature, with_remote_background_io,
        };
    }

    /// Server side of internode NIXL chunk reads (`nixl` feature).
    #[cfg(all(feature = "nixl", target_os = "linux"))]
    pub(crate) mod nixl_read {
        pub(crate) use super::super::check_and_record_signed_rpc_nonce;
        pub(crate) use super::super::ecstore_disk::DiskAPI;
        pub(crate) use super::super::find_local_disk_by_ref_for_rpc;
        pub(crate) use rustfs_ecstore::api::disk::Disk;
        pub(crate) use rustfs_ecstore::api::rpc::nixl::{
            NIXL_BYTES_HEADER, NIXL_METADATA_HEADER, READ_FILE_NIXL_PATH, WRITE_FILE_NIXL_PATH,
        };
    }

    pub(crate) mod node_service {
        pub(crate) use super::super::ecstore_rpc::decode_heal_bucket_rpc_options;
        pub(crate) use super::super::ecstore_rpc::{
            PEER_REST_POOL_RELOAD_OP, PEER_REST_POOL_RELOAD_PAYLOAD, PEER_REST_SCANNER_RESET_YIELD_OP,
            PEER_REST_SCANNER_RESET_YIELD_STORE_ID, PEER_REST_SCANNER_RESET_YIELD_TOKEN, PEER_REST_SCANNER_RESET_YIELD_TTL_MS,
            POOL_RELOAD_SIGNAL_SUBSYSTEM, SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM,
        };
        pub(crate) use super::super::storage_contracts::{
            SCANNER_ACTIVITY_LEGACY_PROTOCOL_VERSION, SCANNER_ACTIVITY_PREVIOUS_PROTOCOL_VERSION,
            SCANNER_ACTIVITY_V6_PROTOCOL_VERSION, SCANNER_ACTIVITY_V7_PROTOCOL_VERSION,
        };
        pub(crate) use super::super::{
            BatchReadVersionReq, BatchReadVersionResp, CollectMetricsOpts, ConditionalFileUpdate, DeleteOptions, DiskError,
            DiskInfoOptions, DiskStore, ECStore, Error, FileInfoVersions, GuardedDeleteVersionsPayload, KMS_SIGNAL_SUBSYSTEM,
            LocalPeerS3Client, MetricType, PEER_RESTDRY_RUN, PEER_RESTSIGNAL, PEER_RESTSUB_SYS, ReadMultipleReq,
            ReadMultipleResp, ReadOptions, RemoteBackgroundIo, SCANNER_PUBLICATION_LEASE_TTL_MS, SERVICE_SIGNAL_REFRESH_CONFIG,
            SERVICE_SIGNAL_RELOAD_DYNAMIC, StorageDiskRpcExt, StoragePeerS3ClientExt, TierDailyStatsWire, UpdateMetadataOpts,
            all_local_disk_path, collect_local_metrics, find_local_disk_by_ref_for_rpc, get_global_transition_state,
            get_local_server_property, reload_bucket_metadata, reload_transition_tier_config, remove_bucket_metadata_if_absent,
            validate_batch_read_version_item_count, with_remote_background_io,
        };
        pub(crate) type StorageResult<T> = super::super::Result<T>;

        #[cfg(test)]
        pub(crate) use super::super::find_local_disk_by_ref;
        #[cfg(test)]
        pub(crate) type HealBucketInfo = super::super::contract::bucket::BucketInfo;

        pub(crate) const STORAGE_CLASS_SUB_SYS: &str = super::super::STORAGE_CLASS_SUB_SYS;

        pub(crate) mod contract {
            pub(crate) mod admin {
                pub(crate) use super::super::super::super::contract::admin::StorageAdminApi;
            }

            pub(crate) mod bucket {
                #[cfg(test)]
                pub(crate) use super::super::super::super::contract::bucket::BucketInfo;
                pub(crate) use super::super::super::super::contract::bucket::{
                    BucketOptions, DeleteBucketOptions, MakeBucketOptions,
                };
            }
        }
    }
}

pub(crate) mod runtime_sources_consumer {
    pub(crate) type ECStore = super::ECStore;
    pub(crate) type EndpointServerPools = super::EndpointServerPools;
    pub(crate) type HealTopologyFingerprintCache = crate::storage::runtime_sources::HealTopologyFingerprintCache;
    pub(crate) type ServerContextSlot = super::ServerContextSlot;
    pub(crate) use crate::storage::runtime_sources;
    #[cfg(test)]
    pub(crate) use crate::storage::runtime_sources::{AppContext, IamInterface, KmsInterface};
}

pub(crate) mod heal_control_startup_consumer {
    #[cfg(test)]
    pub(crate) use crate::storage::rpc::node_service::heal::heal_topology_fingerprint;
    pub(crate) use crate::storage::rpc::node_service::{compute_heal_topology_fingerprint, initialize_heal_topology_fingerprint};
}

pub(crate) mod s3_api_consumer {
    pub(crate) mod bucket {
        pub(crate) use super::super::super::s3_api::bucket::{
            ListObjectVersionsParams, ListObjectsV2Params, encode_list_objects_v2_continuation_token,
            parse_list_object_versions_params, parse_list_objects_v2_params,
        };
    }

    pub(crate) mod common {
        pub(crate) use super::super::super::s3_api::common::rustfs_owner;
        pub(crate) use super::super::super::s3_api::common::{RUSTFS_OWNER_DISPLAY_NAME, RUSTFS_OWNER_ID};
    }

    pub(crate) mod multipart {
        pub(crate) use super::super::super::s3_api::multipart::{
            ListMultipartUploadsParams, parse_list_multipart_uploads_params, parse_list_parts_params,
            parse_list_parts_params_with_aws_bounds, parse_upload_part_number,
        };

        pub(crate) mod contract {
            pub(crate) mod multipart {
                pub(crate) use super::super::super::super::contract::multipart::MAX_MULTIPART_PART_NUMBER;
            }
        }
    }

    pub(crate) mod tagging {
        pub(crate) use super::super::super::s3_api::tagging::{parse_copy_object_tags, resolve_copy_object_tags};
    }
}

pub(crate) mod sse_consumer {
    pub(crate) use super::super::s3_support::resolve_bucket_object_lock_config_state;
    pub(crate) use super::super::sse::{
        EncryptionKeyKind, EncryptionMaterialExt, SseKmsPrincipalExt, bucket_default_write_sse, build_ssec_read_headers,
        encryption_material_to_metadata, extract_ssec_params_from_headers, extract_ssekms_context_from_headers, init_sse_startup,
        map_get_object_reader_error, mark_encrypted_multipart_metadata, multipart_completion_authorization,
        requested_sse_kms_key_id, stored_ssec_metadata,
    };
    pub(crate) use super::super::sse::{KmsKeyAuthorizer, ManagedSseRuntime, managed_read_encryption_resolver, sse_error};
    pub(crate) use super::{
        DecryptionRequest, EncryptionRequest, PrepareEncryptionRequest, SseKmsPrincipal, apply_bucket_default_lock_retention,
        authorize_sse_kms_multipart_write, authorize_sse_kms_object_read, classify_sse_read_response,
        extract_server_side_encryption_from_headers, get_buffer_size_opt_in, load_bucket_object_lock_config_state,
        project_sse_read_response_headers, sse_decryption, sse_encryption, sse_prepare_encryption,
        validate_bucket_object_lock_enabled_state,
    };
}

pub(crate) mod timeout_wrapper_consumer {
    pub(crate) use super::super::timeout_wrapper::{GetObjectTimeoutPolicy, RequestTimeoutWrapper};
}

pub(crate) mod tonic_service_consumer {
    #[cfg(test)]
    pub(crate) use super::super::tonic_service::make_scanner_control_server;
    #[cfg(test)]
    pub(crate) use super::super::tonic_service::make_server;
    #[cfg(test)]
    pub(crate) use super::super::tonic_service::{heal_topology_fingerprint, make_heal_control_server_for_source};
    pub(crate) use super::super::tonic_service::{
        make_heal_control_server_with_cache, make_scanner_control_server_for_slot, make_server_for_slot,
        make_tier_mutation_control_server_for_slot,
    };
}

#[cfg(test)]
pub(crate) mod test_consumer {
    pub(crate) use super::super::access_owned::object_read::authorize_head_object;
    pub(crate) use rustfs_ecstore::api::object::test_util::DeleteAfterObjectLockSnapshotBarrier;
    pub(crate) mod sse {
        pub(crate) use super::super::super::sse::{
            KmsKeyAuthorizer, LocalSseDekProvider, RecordingKmsKeyAuthorizer, SseDekProvider, TestAuthorizationHooks,
            kms_sse_dek_provider_for_test, reset_sse_dek_provider, set_sse_dek_provider_for_test, sse_kms_object_metadata,
        };
        pub(crate) use rustfs_sse::SseError;
    }
    pub(crate) use super::super::{
        apply_cors_headers, apply_default_lock_retention_metadata, check_preconditions, check_preconditions_with_etag,
        decode_tags_to_map, get_adaptive_buffer_size_with_profile, get_buffer_size_opt_in, matches_origin_pattern, parse_etag,
        process_lambda_configurations, process_queue_configurations, process_topic_configurations,
        remove_object_lock_metadata_for_copy, remove_object_lock_retention_metadata, validate_bucket_object_lock_enabled,
        validate_list_object_unordered_with_delimiter,
    };
    pub(crate) use super::{
        BucketMetadata, DEFAULT_READ_BUFFER_SIZE, bucket_metadata_sys_initialized, get_global_bucket_metadata_sys,
        set_bucket_metadata,
    };
    pub(crate) type StorageObjectInfo = super::StorageObjectInfo;
}

pub(crate) mod ecstore_admin {
    pub(crate) use rustfs_ecstore::api::admin::{
        HistoricalMarkerHealRequest, get_local_server_property, get_online_offline_disks_stats, get_server_info_with_inventory,
    };
}

pub(crate) mod ecstore_bucket {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::bucket::lifecycle::tier_delete_journal::test_util::install_all_v6_fleet_capability_proof;
    pub(crate) use rustfs_ecstore::api::bucket::{
        BucketIncarnationFenceGuard, ManagedBucketRetirementOutcome, bandwidth, bucket_target_sys, durability, etag, lifecycle,
        lockless_cache, metadata, metadata_sys, migration, object_lock, policy_sys, remote_s3_client, replication, tagging,
        target, utils,
    };
    pub(crate) use rustfs_ecstore::api::bucket::{config_parse_mode, quota, versioning, versioning_sys};
}

pub(crate) mod ecstore_capacity {
    pub(crate) use rustfs_ecstore::api::capacity::{
        DecommissionUnresolvedEntry, PoolAdminDiagnostic, PoolDecommissionInfo, PoolMeta, PoolStatus, get_total_usable_capacity,
        get_total_usable_capacity_free, is_pool_activation_fleet_proof_error, is_pool_activation_lock_timeout,
        is_reserved_or_invalid_bucket, is_retryable_pool_activation_error,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::capacity::{PoolAvailability, PoolCapacityStatus, PoolDiagnosticStatus};
}

pub(crate) mod ecstore_client {
    pub(crate) use rustfs_s3_client::admin_handler_utils;
}

pub(crate) mod ecstore_compression {
    pub(crate) use rustfs_ecstore::api::compression::DISK_COMPRESSION_EXCLUDED_CONTENT_TYPES;
    pub(crate) use rustfs_ecstore::api::compression::{
        MIN_DISK_COMPRESSIBLE_SIZE, is_disk_compressible, is_multipart_disk_compression_enabled,
    };
}

pub(crate) mod ecstore_cluster {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::cluster::{CapabilityBits, FleetCapabilityRuntime, fleet_capability_runtime};
    pub(crate) use rustfs_ecstore::api::cluster::{
        ClusterControlPlane, ClusterControlPlaneSnapshot, ClusterDriveMembership, ClusterEndpointType, ClusterLocalNodeStorage,
        ClusterLocalNodeStorageSnapshot, ClusterMembershipSnapshot, ClusterNodeMembership, ClusterPeerHealth,
        ClusterPeerHealthSnapshot, ClusterPoolState, ClusterPoolStateSnapshot, ClusterRpcBoundarySnapshot,
        ClusterRpcChannelSnapshot, ClusterRpcPlane, ClusterRpcTransport, topology_snapshot_from_endpoint_pools_with_capabilities,
    };
}

pub(crate) mod ecstore_config {
    pub(crate) use rustfs_ecstore::api::config::{
        com, init, init_global_config_sys, set_global_storage_class, storageclass, try_migrate_server_config,
    };
}

pub(crate) mod ecstore_data_usage {
    pub(crate) use rustfs_ecstore::api::data_usage::{
        AdminUsageSnapshot, BucketUsagePendingReason, BucketUsageStatus, ObservedBucketUsage, get_bucket_usage_memory,
        init_compression_total_memory_from_backend, load_admin_data_usage_from_backend_cached,
        load_admin_data_usage_with_memory_overlay, load_admin_usage_snapshot, load_bucket_scan_progress_for_admin,
        load_bucket_scan_progress_for_admin_checked, load_bucket_usage_certification_from_backend_cached,
        load_data_usage_from_backend, lookup_degraded_bucket_usage_baseline, quota_object_size,
        record_bucket_delete_marker_memory, record_bucket_object_delete_memory, record_bucket_object_version_write_memory,
        record_bucket_object_write_memory, record_bucket_object_write_unknown_previous_memory,
        store_compression_total_in_backend, verified_account_bucket_usage,
    };
    // Test-only observables for the rustfs/backlog#1306 revert detector.
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::data_usage::{
        apply_bucket_usage_memory_overlay, compute_bucket_usage, live_bucket_usage_computations,
        load_data_usage_from_backend_cached, seed_bucket_usage_memory_for_test, store_data_usage_in_backend,
    };
}

#[allow(unused_imports)]
pub(crate) mod ecstore_disk {
    pub(crate) use rustfs_ecstore::api::disk::{
        BUCKET_META_PREFIX, BatchReadVersionReq, BatchReadVersionResp, BoundedDeleteRecoveryDiscovery,
        BoundedDeleteRecoveryInspection, BoundedDeleteRecoverySettlement, BoundedDeleteRecoverySettlementReply, CheckPartsResp,
        ConditionalFileUpdate, DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES, DELETE_RECOVERY_MAX_INSPECTION_ENTRIES,
        DELETE_RECOVERY_PROTOCOL_VERSION, DeleteOptions, DeleteRecoveryAction, DeleteRecoveryCursor, DeleteRecoveryDigest,
        DeleteRecoveryInspection, DeleteRecoveryPage, DeleteRecoveryRpcOperation, DeleteRecoveryRpcReply, DiskAPI, DiskInfo,
        DiskInfoOptions, DiskStore, FileInfoVersions, FileReader, FileWriter, GuardedDeleteVersionsPayload,
        GuardedFileInfoVersions, MULTIPART_SOURCE_ABORT_V2_PROTOCOL_VERSION, MULTIPART_SOURCE_PROTOCOL_VERSION,
        MultipartSourceOperation, MultipartSourceRequest, MultipartSourceResponse, MultipartSourceV2Operation,
        MultipartSourceV2Request, MultipartSourceV2Response, OldCurrentSize, POOL_META_NATIVE_CAS_METADATA_SUFFIX,
        PartTransactionAction, PoolMetaNativeRecoveryRequest, PoolMetaNativeRecoveryResponse,
        QUOTA_MUTATION_FENCE_METADATA_SUFFIX, RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET,
        ReadMultipleReq, ReadMultipleResp, ReadOptions, RemoteBackgroundIo, RenameDataResp, SnapshotLeaseToken,
        UpdateMetadataOpts, VolumeInfo, WalkDirOptions, get_object_disk_read_timeout, is_quota_mutation_fence_path,
        require_source_condition, validate_batch_read_version_item_count, validate_delete_volume, validate_format_control_path,
        with_background_resource_unit, with_remote_background_io,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::disk::{
        CurrentDeleteGeneration, DiskOption, capture_source_condition, new_disk, strip_native_controls,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::disk::{
        INTERNODE_MMAP_READ_MAX_BYTES, global_internode_in_flight_read_budget_used_bytes,
    };
    pub(crate) use rustfs_ecstore::api::disk::{InternodeReadHeadroomPermit, try_reserve_internode_mmap_read_headroom};
    pub(crate) use rustfs_ecstore::api::disk::{
        MULTIPART_INDEX_RPC_MAX_BYTES, MULTIPART_INDEX_RPC_MAX_REQUEST_BYTES, MultipartIndexPage, MultipartIndexRpcReply,
        MultipartIndexRpcRequest,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::disk::{OriginalOverwriteUndo, wait_for_multipart_index_bootstrap};
    pub(crate) use rustfs_ecstore::api::disk::{endpoint, error, error_reduce};
}

pub(crate) mod ecstore_error {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::error::PoolMetadataFailure;
    pub(crate) use rustfs_ecstore::api::error::{
        Error, PoolMetadataError, Result, StorageError, is_err_bucket_not_found, is_err_object_not_found,
        is_err_version_not_found,
    };
}

pub(crate) mod ecstore_event {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::event::send_event;
    pub(crate) use rustfs_ecstore::api::event::{EventArgs, register_event_dispatch_hook};
}

pub(crate) mod ecstore_global {
    pub(crate) use rustfs_ecstore::api::global::{
        set_global_rustfs_port, set_object_store_resolver, shutdown_background_services, wait_for_detached_mutations,
    };
}

pub(crate) mod ecstore_runtime {
    pub(crate) use rustfs_ecstore::api::runtime::{
        InstanceContext, ScannerUsageWatchRequest, boot_time, bootstrap_ctx, bucket_monitor, current_ctx, deployment_id,
        endpoint_pools, global_lock_client, global_lock_clients, global_tier_config_mgr, region, rustfs_port,
        setup_is_dist_erasure,
    };
}

#[allow(unused_imports)]
pub(crate) mod ecstore_layout {
    pub(crate) use rustfs_ecstore::api::layout::{DisksLayout, EndpointServerPools, Endpoints, PoolEndpoints, SetupType};
}

pub(crate) mod ecstore_metrics {
    pub(crate) use rustfs_ecstore::api::metrics::{CollectMetricsOpts, MetricType, collect_local_metrics};
}

#[allow(unused_imports)]
pub(crate) mod ecstore_notification {
    pub(crate) use rustfs_ecstore::api::notification::{
        ClusterTierDailyStats, CrossPoolFenceFleetProofToken, NotificationPeerErr, NotificationSys,
        acquire_cross_pool_fence_fleet_proof, acquire_legacy_transition_state_reconcile_fleet_proof,
        acquire_or_probe_cross_pool_fence_fleet_proof, configured_fleet_topology_fingerprint,
        cross_pool_fence_fleet_proof_matches, get_global_notification_sys, has_decommission_target_fence_fleet_proof,
        ilm_recovery_export_local_process_epoch, mrf_lifecycle_reader_local_process_epoch, new_global_notification_sys,
        replace_remote_version_state_probe_topology, start_remote_version_state_fleet_probe,
        trigger_fleet_capability_probe_refresh,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::notification::{
        rotate_cross_pool_fence_fleet_proof_for_test, without_cross_pool_fence_fleet_proof_for_test,
    };
}

#[allow(unused_imports)]
pub(crate) mod ecstore_rebalance {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::rebalance::test_util;
    pub(crate) use rustfs_ecstore::api::rebalance::{
        DiskStat, RebalSaveOpt, RebalStatus, RebalanceCleanupWarningEntry, RebalanceCleanupWarnings, RebalanceInfo,
        RebalanceMeta, RebalanceStats, RebalanceStopPropagationRecord, decode_rebalance_stop_propagation_record,
        encode_rebalance_stop_propagation_record,
    };
}

pub(crate) mod ecstore_rio {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::rio::{DecryptReader, EncryptReader, HardLimitReader, Reader, boxed_reader};
    pub(crate) use rustfs_ecstore::api::rio::{
        DynReader, EtagAlgorithm, HashReader, ReadStream, WriteEncryption, WritePlan, compression_metadata_value, wrap_reader,
    };
}

/// ECStore surface of the S3-over-RDMA object transport (`cuobject`/`nixl` features).
#[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
pub(crate) mod ecstore_rdma {
    pub(crate) use rustfs_ecstore::api::object::{RegisteredSlabArena, ShardBuf, ShardEmitter, install_shard_arena};
    #[cfg(feature = "nixl")]
    pub(crate) use rustfs_ecstore::api::rpc::nixl::{NixlRecvBuffer, NixlRecvPool, install_nixl_recv_pool};
}

#[cfg(feature = "internode-transport")]
pub(crate) mod ecstore_internode {
    pub use ecstore_rpc::{
        ExternalStreamAuth, InternodeDataTransport, InternodeDataTransportCapabilities, NsScannerCapabilityRequest,
        NsScannerStreamRequest, ReadStreamRequest, TcpHttpInternodeDataTransport, WalkDirStreamRequest, WriteStreamRequest,
    };
    use rustfs_ecstore::api::rpc as ecstore_rpc;
    pub(crate) use rustfs_ecstore::api::storage::external_rpc_disk;
    pub type TransportError = super::DiskError;
    pub type FileReader = super::FileReader;
    pub type FileWriter = super::FileWriter;
    pub type NsScannerCapabilityResponse = super::storage_contracts::NsScannerCapabilityResponse;
}

pub(crate) mod ecstore_rpc {
    #[cfg(any(feature = "internode-transport", all(feature = "nixl", target_os = "linux")))]
    pub(crate) use rustfs_ecstore::api::rpc::check_and_record_signed_rpc_nonce;
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::rpc::{
        AuthenticatedPeerCapabilityBitset, CapabilityBitsetAdvertisement, PeerCapabilityBitsetObservation,
        RPC_CAPABILITY_BITSET_HEADER, RPC_CAPABILITY_BITSET_PROOF_HEADER, RPC_CAPABILITY_BITSET_VERSION_V1,
        RpcReplayCacheAdmissionError, ScannerScopedDirtyUsageAckEntry, StreamAuthMacTemplate, build_put_file_auth_trailer,
        gen_signature_headers, gen_tonic_replay_scope_headers, gen_tonic_signature_headers, set_tonic_canonical_body_digest,
        tonic_boot_epoch_response_headers, tonic_boot_epoch_response_headers_with_capabilities,
        verify_ns_scanner_capability_with_usage_capabilities, verify_put_file_capability, verify_stream_auth_data_frame,
        verify_stream_auth_eof_frame, verify_tonic_boot_epoch_response, verify_tonic_peer_capability_bitset_response,
    };
    pub(crate) use rustfs_ecstore::api::rpc::{
        CanonicalSha256Sink, KMS_SIGNAL_SUBSYSTEM, LocalPeerS3Client, MAX_NETWORK_PROBE_BYTES, MAX_NETWORK_PROBE_DURATION,
        NetworkPeerProbeClient, NetworkPeerProbeError, PEER_REST_POOL_RELOAD_OP, PEER_REST_POOL_RELOAD_PAYLOAD,
        PEER_REST_SCANNER_RESET_YIELD_OP, PEER_REST_SCANNER_RESET_YIELD_STORE_ID, PEER_REST_SCANNER_RESET_YIELD_TOKEN,
        PEER_REST_SCANNER_RESET_YIELD_TTL_MS, PEER_RESTDRY_RUN, PEER_RESTSIGNAL, PEER_RESTSUB_SYS, POOL_RELOAD_SIGNAL_SUBSYSTEM,
        PeerDriveAdmissionView, PeerLiveEventsFilter, PeerRestClient, PeerS3Client, SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM,
        SERVICE_SIGNAL_REFRESH_CONFIG, SERVICE_SIGNAL_RELOAD_DYNAMIC, StreamAuthVersion, StreamResponseAuthDomain,
        StreamResponseAuthSealer, StreamResponseAuthVersion, TONIC_RPC_PREFIX, check_and_record_signed_rpc_nonce_for_peer,
        decode_heal_bucket_rpc_options, hash_canonical_body, normalize_tonic_rpc_audience, rpc_auth_is_resource_exhausted,
        rpc_background_admission, sign_ns_scanner_capability_with_usage_capabilities,
        sign_ns_scanner_tier_registry_preflight_capability, sign_ns_scanner_usage_watch_capability, sign_put_file_capability,
        sign_tonic_rpc_response_proof, tonic_boot_epoch_challenge,
        tonic_boot_epoch_response_headers_with_local_fleet_capabilities, tonic_msgpack_manifest_capability_requested,
        tonic_rpc_auth_failure_reason, verify_put_file_auth_trailer, verify_rpc_signature, verify_tonic_canonical_body_digest,
        verify_tonic_canonical_body_sha256, verify_tonic_mutation_body_digest, verify_tonic_mutation_body_digest_reject_unsigned,
        verify_tonic_mutation_body_sha256, verify_tonic_rpc_response_proof, verify_tonic_rpc_signature_with_bootstrap_and_peer,
    };
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::rpc::{
        verify_ns_scanner_capability_with_checkpoint_coverage, verify_ns_scanner_tier_registry_preflight_capability,
    };
}

pub(crate) mod ecstore_object {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::object::GetObjectBodySource;
    pub(crate) use rustfs_ecstore::api::object::{
        ActiveMultipartPart, CompletedMultipartObject, DEFAULT_EC_BLOCK_SIZE, EC_BLOCK_SIZE_HINT_INTERNAL_SUFFIX,
        EC_BLOCK_SIZE_HINT_METADATA_KEY, EC_BLOCK_SIZE_HINT_REASON_HEADER, EC_BLOCK_SIZE_HINT_STATUS_HEADER,
        EC_BLOCK_SIZE_RESPONSE_HEADER, EcBlockSizeHintOutcome, EncryptionResolutionError, EncryptionResolutionErrorKind,
        GetObjectBodyCacheHook, GetObjectBodyCacheHookLookup, GetObjectReadCondition, GetObjectReadMetadata,
        ObjectEncryptionResolver, ObjectMutationHook, PrepareSelectObjectSnapshotError, PreparedGetObjectReader,
        ReadEncryptionMaterial, ReadEncryptionMode, ReadEncryptionRequest, ReplicaTagRepairCondition, SelectObjectSnapshot,
        WriteCommitGuard, WriteCompletion, get_object_body_cache_plaintext_len, lookup_get_object_body_cache_hook,
        register_get_object_body_cache_hook, register_object_mutation_hook, resolve_ec_block_size_hint,
        unregister_get_object_body_cache_hook, unregister_object_mutation_hook, with_get_object_read_condition,
    };
    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    pub(crate) use rustfs_ecstore::api::object::{GetObjectSink, GetObjectSinkSegments, GetObjectSinkWriter};
}

pub(crate) use ecstore_object::{
    ActiveMultipartPart, CompletedMultipartObject, DEFAULT_EC_BLOCK_SIZE, EC_BLOCK_SIZE_HINT_INTERNAL_SUFFIX,
    EC_BLOCK_SIZE_HINT_METADATA_KEY, EC_BLOCK_SIZE_HINT_REASON_HEADER, EC_BLOCK_SIZE_HINT_STATUS_HEADER,
    EC_BLOCK_SIZE_RESPONSE_HEADER, EcBlockSizeHintOutcome, resolve_ec_block_size_hint,
};

#[cfg(all(test, feature = "m-compatible"))]
pub(crate) mod ecstore_test_support {
    pub(crate) use rustfs_ecstore::api::bitrot::create_bitrot_reader;
    pub(crate) use rustfs_ecstore::api::disk::{DiskAPI, DiskOption, endpoint::Endpoint, new_disk};
    pub(crate) use rustfs_ecstore::api::erasure::Erasure;
    pub(crate) use rustfs_ecstore::api::object::{GetObjectReader, ObjectInfo, ObjectOptions};
}

pub(crate) mod ecstore_set_disk {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::set_disk::test_util::{
        ConditionalReadBenchmarkMetadataGuard, MultipartCommitBarrier, MultipartCommitPause, PutObjectCommitBarrier,
        PutObjectCommitPause, fail_next_quota_ledger_save_for_test, initialize_quota_ledger_for_test,
        retry_quota_reconciliation_for_test,
    };
    pub(crate) use rustfs_ecstore::api::set_disk::{
        DEFAULT_READ_BUFFER_SIZE, file_info_quorum_hash, get_lock_acquire_timeout, is_valid_storage_class,
    };
}

/// Offline erasure primitives for `rustfs inspect bucket-meta` (backlog#1733):
/// shard bitrot verification and reconstruction without a running store.
pub(crate) mod ecstore_erasure {
    pub(crate) use rustfs_ecstore::api::erasure::{BitrotReader, Erasure};
}

/// Startup bitrot algorithm self-test (rustfs/backlog#1873), re-exported for
/// the root facade's background-startup section.
pub(crate) use rustfs_ecstore::api::erasure::{BitrotSelfTestError, bitrot_self_test};

pub(crate) mod ecstore_storage {
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::storage::init_local_disks;
    pub(crate) use rustfs_ecstore::api::storage::{
        BootstrapLocalTarget, CandidateDiskFormatState, CandidateDiskProbeReport, DirectoryPublication, DynamicECStoreHandle,
        ECStore, PoolGeometrySummary, SCANNER_PUBLICATION_LEASE_TTL_MS, ScannerDataMovementPauseStatus, TopologyDiff,
        TopologyReloadMode, TopologyTransitionKind, all_local_disk, all_local_disk_path, analyze_topology_transition,
        find_local_disk_by_ref, find_local_disk_by_ref_for_rpc, find_local_disk_by_ref_for_scanner_rpc,
        init_local_disks_with_instance_ctx, init_lock_clients, prewarm_local_disk_id_map_with_instance_ctx, refresh_lock_clients,
        stage_prefix_local_disks_preserving_rpc_map, summarize_endpoint_pools,
    };
}

pub(crate) mod ecstore_tier {
    pub(crate) use rustfs_ecstore::api::tier::tier::{TierConfigMgr, TierConfigUpdateError};
    pub(crate) use rustfs_ecstore::api::tier::{tier, tier_admin, tier_config, tier_handlers, tier_mutation_peer};
    // Shared lifecycle/tier test utilities behind ecstore's `test-util` feature
    // (rustfs/backlog#1148 ilm-6). Only linked into test builds.
    #[cfg(test)]
    pub(crate) use rustfs_ecstore::api::tier::test_util;
}

pub(crate) const BUCKET_ACCELERATE_CONFIG: &str = ecstore_bucket::metadata::BUCKET_ACCELERATE_CONFIG;
pub(crate) const BUCKET_LOGGING_CONFIG: &str = ecstore_bucket::metadata::BUCKET_LOGGING_CONFIG;
pub(crate) const BUCKET_REQUEST_PAYMENT_CONFIG: &str = ecstore_bucket::metadata::BUCKET_REQUEST_PAYMENT_CONFIG;
pub(crate) const BUCKET_WEBSITE_CONFIG: &str = ecstore_bucket::metadata::BUCKET_WEBSITE_CONFIG;
pub(crate) const DEFAULT_READ_BUFFER_SIZE: usize = ecstore_set_disk::DEFAULT_READ_BUFFER_SIZE;
pub(crate) const PEER_RESTDRY_RUN: &str = ecstore_rpc::PEER_RESTDRY_RUN;
pub(crate) const PEER_RESTSIGNAL: &str = ecstore_rpc::PEER_RESTSIGNAL;
pub(crate) const PEER_RESTSUB_SYS: &str = ecstore_rpc::PEER_RESTSUB_SYS;
pub(crate) const KMS_SIGNAL_SUBSYSTEM: &str = ecstore_rpc::KMS_SIGNAL_SUBSYSTEM;
pub(crate) const SERVICE_SIGNAL_REFRESH_CONFIG: u64 = ecstore_rpc::SERVICE_SIGNAL_REFRESH_CONFIG;
pub(crate) const SERVICE_SIGNAL_RELOAD_DYNAMIC: u64 = ecstore_rpc::SERVICE_SIGNAL_RELOAD_DYNAMIC;
pub(crate) const RUSTFS_META_BUCKET: &str = ecstore_disk::RUSTFS_META_BUCKET;
pub(crate) const SCANNER_PUBLICATION_LEASE_TTL_MS: u64 = ecstore_storage::SCANNER_PUBLICATION_LEASE_TTL_MS;
pub(crate) const TONIC_RPC_PREFIX: &str = ecstore_rpc::TONIC_RPC_PREFIX;

pub(crate) fn normalize_tonic_rpc_audience(value: &str) -> std::io::Result<String> {
    ecstore_rpc::normalize_tonic_rpc_audience(value)
}

pub(crate) fn try_current_local_node_name() -> Option<String> {
    crate::storage::runtime_sources::try_current_local_node_name()
}

pub(crate) use ecstore_disk::{RemoteBackgroundIo, with_remote_background_io};
#[cfg(test)]
pub(crate) use ecstore_rpc::gen_signature_headers;
pub(crate) use ecstore_rpc::rpc_background_admission;
pub(crate) use ecstore_rpc::sign_tonic_rpc_response_proof;
pub(crate) use ecstore_rpc::verify_tonic_rpc_response_proof;
#[cfg(test)]
pub(crate) use ecstore_rpc::{gen_tonic_replay_scope_headers, gen_tonic_signature_headers, verify_tonic_boot_epoch_response};

pub(crate) const STORAGE_CLASS_SUB_SYS: &str = ecstore_config::com::STORAGE_CLASS_SUB_SYS;

pub(crate) type BucketMetadata = ecstore_bucket::metadata::BucketMetadata;
#[cfg(test)]
pub(crate) type BucketMetadataSys = ecstore_bucket::metadata_sys::BucketMetadataSys;
pub(crate) type BucketVersioningSys = ecstore_bucket::versioning_sys::BucketVersioningSys;
pub(crate) type BucketBandwidthMonitor = ecstore_bucket::bandwidth::monitor::Monitor;
pub(crate) type CheckPartsResp = ecstore_disk::CheckPartsResp;
pub(crate) type CollectMetricsOpts = ecstore_metrics::CollectMetricsOpts;
pub(crate) type DailyAllTierStats = ecstore_bucket::lifecycle::tier_last_day_stats::DailyAllTierStats;
pub(crate) type TierDailyStatsWire = ecstore_bucket::lifecycle::tier_last_day_stats::TierDailyStatsWire;
pub(crate) type DeleteOptions = ecstore_disk::DeleteOptions;
pub(crate) type DiskError = ecstore_disk::error::DiskError;
pub(crate) type DiskInfo = ecstore_disk::DiskInfo;
pub(crate) type DiskInfoOptions = ecstore_disk::DiskInfoOptions;
pub(crate) type DiskResult<T> = ecstore_disk::error::Result<T>;
pub(crate) type DiskStore = ecstore_disk::DiskStore;
#[cfg(test)]
pub(crate) type DisksLayout = ecstore_layout::DisksLayout;
type EcstoreDynReplicationPool = ecstore_bucket::replication::DynReplicationPool;
type EcstoreReplicationStats = ecstore_bucket::replication::ReplicationStats;
pub(crate) type DynReplicationPool = StorageReplicationPoolHandle;
pub(crate) type DynReader = ecstore_rio::DynReader;
pub(crate) type ECStore = ecstore_storage::ECStore;
pub(crate) type BootstrapLocalTarget = ecstore_storage::BootstrapLocalTarget;
#[cfg(test)]
pub(crate) use rustfs_ecstore::api::disk::{LocalPublicationPause, LocalPublicationStage};
pub(crate) type Endpoint = ecstore_disk::endpoint::Endpoint;
#[cfg(test)]
pub(crate) type Endpoints = ecstore_layout::Endpoints;
pub(crate) type EndpointServerPools = ecstore_layout::EndpointServerPools;
pub(crate) type EventArgs = ecstore_event::EventArgs;
pub(crate) type ExpiryState = ecstore_bucket::lifecycle::bucket_lifecycle_ops::ExpiryState;
pub(crate) type FileInfoVersions = ecstore_disk::FileInfoVersions;
pub(crate) type GuardedFileInfoVersions = ecstore_disk::GuardedFileInfoVersions;
pub(crate) type GuardedDeleteVersionsPayload = ecstore_disk::GuardedDeleteVersionsPayload;
pub(crate) type FileReader = ecstore_disk::FileReader;
pub(crate) type FileWriter = ecstore_disk::FileWriter;
pub(crate) type SnapshotLeaseToken = ecstore_disk::SnapshotLeaseToken;
pub(crate) type HashReader = ecstore_rio::HashReader;
pub(crate) type EtagAlgorithm = ecstore_rio::EtagAlgorithm;
pub(crate) type InstanceContext = ecstore_runtime::InstanceContext;
pub(crate) type ServerContextSlot = crate::storage::runtime_sources::ServerContextSlot;
pub(crate) type LocalPeerS3Client = ecstore_rpc::LocalPeerS3Client;
pub(crate) type PeerRestClient = ecstore_rpc::PeerRestClient;
#[cfg(test)]
pub(crate) type ScannerScopedDirtyUsageAckEntry = ecstore_rpc::ScannerScopedDirtyUsageAckEntry;
pub(crate) type MetricType = ecstore_metrics::MetricType;
pub(crate) type ObjectPartInfo = rustfs_filemeta::ObjectPartInfo;
pub(crate) type ObjectLockBlockReason = ecstore_bucket::object_lock::objectlock_sys::ObjectLockBlockReason;
pub(crate) type ObjectStoreResolver = dyn Fn() -> Option<Arc<ECStore>> + Send + Sync + 'static;
#[cfg(test)]
pub(crate) type PoolEndpoints = ecstore_layout::PoolEndpoints;
pub(crate) type PolicySys = ecstore_bucket::policy_sys::PolicySys;
pub(crate) type WorkloadAdmissionSnapshotProviderRef = rustfs_ecstore::WorkloadAdmissionSnapshotProviderRef;
pub(crate) type QuotaError = ecstore_bucket::quota::QuotaError;
pub(crate) type RawFileInfo = rustfs_filemeta::RawFileInfo;
pub(crate) type BatchReadVersionReq = ecstore_disk::BatchReadVersionReq;
pub(crate) type BatchReadVersionResp = ecstore_disk::BatchReadVersionResp;
pub(crate) type ConditionalFileUpdate = ecstore_disk::ConditionalFileUpdate;
pub(crate) type ReadMultipleReq = ecstore_disk::ReadMultipleReq;
pub(crate) type ReadMultipleResp = ecstore_disk::ReadMultipleResp;
pub(crate) type ReadOptions = ecstore_disk::ReadOptions;
pub(crate) type OldCurrentSize = ecstore_disk::OldCurrentSize;
pub(crate) type BoundedDeleteRecoveryDiscovery = ecstore_disk::BoundedDeleteRecoveryDiscovery;
pub(crate) type BoundedDeleteRecoveryInspection = ecstore_disk::BoundedDeleteRecoveryInspection;
pub(crate) type BoundedDeleteRecoverySettlement = ecstore_disk::BoundedDeleteRecoverySettlement;
pub(crate) type BoundedDeleteRecoverySettlementReply = ecstore_disk::BoundedDeleteRecoverySettlementReply;
pub(crate) type DeleteRecoveryCursor = ecstore_disk::DeleteRecoveryCursor;
pub(crate) type DeleteRecoveryPage = ecstore_disk::DeleteRecoveryPage;
pub(crate) type DeleteRecoveryInspection = ecstore_disk::DeleteRecoveryInspection;
pub(crate) type DeleteRecoveryDigest = ecstore_disk::DeleteRecoveryDigest;
pub(crate) type DeleteRecoveryAction = ecstore_disk::DeleteRecoveryAction;
pub(crate) type DeleteRecoveryRpcOperation = ecstore_disk::DeleteRecoveryRpcOperation;
pub(crate) type DeleteRecoveryRpcReply = ecstore_disk::DeleteRecoveryRpcReply;
pub(crate) use rustfs_ecstore::api::disk::BOUNDED_DELETE_PREPARE_PROTOCOL_VERSION;
pub(crate) const DELETE_RECOVERY_PROTOCOL_VERSION: u32 = ecstore_disk::DELETE_RECOVERY_PROTOCOL_VERSION;
pub(crate) type PartTransactionAction = ecstore_disk::PartTransactionAction;
pub(crate) type RenameDataResp = ecstore_disk::RenameDataResp;
pub(crate) type ReplicationStatusType = ecstore_bucket::replication::ReplicationStatusType;
pub(crate) type ReplicationStats = StorageReplicationStatsHandle;
pub(crate) type StorageError = ecstore_error::StorageError;
pub(crate) type TierConfigMgr = ecstore_tier::TierConfigMgr;
pub(crate) type TierConfigUpdateError = ecstore_tier::TierConfigUpdateError;
pub(crate) use ecstore_disk::validate_batch_read_version_item_count;
pub(crate) type TransitionState = ecstore_bucket::lifecycle::bucket_lifecycle_ops::TransitionState;
pub(crate) type Error = ecstore_error::Error;
pub(crate) type Result<T> = ecstore_error::Result<T>;
pub(crate) type UpdateMetadataOpts = ecstore_disk::UpdateMetadataOpts;
pub(crate) type VolumeInfo = ecstore_disk::VolumeInfo;
pub(crate) type WalkDirOptions = ecstore_disk::WalkDirOptions;
pub(crate) type WriteEncryption = ecstore_rio::WriteEncryption;
pub(crate) type WritePlan = ecstore_rio::WritePlan;
#[cfg(test)]
pub(crate) type DecryptReader<R> = ecstore_rio::DecryptReader<R>;
#[cfg(test)]
pub(crate) type EncryptReader<R> = ecstore_rio::EncryptReader<R>;
#[cfg(test)]
pub(crate) type HardLimitReader<R> = ecstore_rio::HardLimitReader<R>;
pub(crate) type NotificationSys = ecstore_notification::NotificationSys;

#[derive(Debug, Clone)]
pub(crate) struct StorageReplicationPoolHandle {
    inner: Arc<EcstoreDynReplicationPool>,
}

impl StorageReplicationPoolHandle {
    fn new(inner: Arc<EcstoreDynReplicationPool>) -> Arc<Self> {
        Arc::new(Self { inner })
    }

    pub(crate) fn active_workers(&self) -> i32 {
        self.inner.active_workers()
    }

    pub(crate) fn active_mrf_workers(&self) -> i32 {
        self.inner.active_mrf_workers()
    }

    pub(crate) fn active_lrg_workers(&self) -> i32 {
        self.inner.active_lrg_workers()
    }

    pub(crate) fn get_bucket_resync_status<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, Result<ecstore_bucket::replication::BucketReplicationResyncStatus>> {
        Box::pin(async move { self.inner.get_bucket_resync_status(bucket).await })
    }

    pub(crate) fn read_durable_bucket_resync_status<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, Result<ecstore_bucket::replication::BucketReplicationResyncStatus>> {
        Box::pin(async move { self.inner.read_durable_bucket_resync_status(bucket).await })
    }

    pub(crate) fn read_batch_result<'a>(
        &'a self,
        opts: &'a ecstore_bucket::replication::ResyncOpts,
    ) -> BoxFuture<'a, Result<ecstore_bucket::replication::BucketReplicationResyncStatus>> {
        Box::pin(async move { self.inner.read_batch_result(opts).await })
    }

    pub(crate) fn cancel_bucket_resync_run(
        &self,
        opts: ecstore_bucket::replication::ResyncOpts,
        started: time::OffsetDateTime,
    ) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move { self.inner.clone().cancel_bucket_resync_run(opts, started).await })
    }

    pub(crate) fn cancel_bucket_resync<'a>(&'a self, opts: ecstore_bucket::replication::ResyncOpts) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.inner.clone().cancel_bucket_resync(opts).await })
    }

    pub(crate) fn cancel_bucket_resync_for_removed_target<'a>(
        &'a self,
        bucket: &'a str,
        arn: &'a str,
    ) -> BoxFuture<'a, Result<Option<ecstore_bucket::replication::ResyncOpts>>> {
        Box::pin(async move { self.inner.clone().cancel_bucket_resync_for_removed_target(bucket, arn).await })
    }

    pub(crate) fn admit_bucket_resync<'a>(
        &'a self,
        opts: ecstore_bucket::replication::ResyncOpts,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { self.inner.clone().admit_bucket_resync(opts).await })
    }

    pub(crate) fn activate_bucket_resync<'a>(
        &'a self,
        opts: ecstore_bucket::replication::ResyncOpts,
        recovering: bool,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.inner.clone().activate_bucket_resync(opts, recovering).await })
    }

    pub(crate) fn init_resync(self: Arc<Self>, ctx: CancellationToken, buckets: Vec<String>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move { self.inner.clone().init_resync(ctx, buckets).await })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct StorageReplicationStatsHandle {
    inner: Arc<EcstoreReplicationStats>,
}

impl StorageReplicationStatsHandle {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(EcstoreReplicationStats::new()),
        }
    }

    fn from_ecstore(inner: Arc<EcstoreReplicationStats>) -> Arc<Self> {
        Arc::new(Self { inner })
    }

    pub(crate) fn get_latest_replication_stats<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, ecstore_bucket::replication::BucketStats> {
        Box::pin(async move { self.inner.get_latest_replication_stats(bucket).await })
    }

    pub(crate) fn aggregate_bucket_replication_stats<'a>(
        &'a self,
        bucket: &'a str,
        stats: Vec<ecstore_bucket::replication::BucketStats>,
        expected_node_count: u32,
    ) -> BoxFuture<'a, ecstore_bucket::replication::BucketStats> {
        Box::pin(async move {
            self.inner
                .aggregate_bucket_replication_stats(bucket, stats, expected_node_count)
                .await
        })
    }

    pub(crate) fn site_metrics_snapshot<'a>(&'a self) -> BoxFuture<'a, ReplicationSiteMetricsSnapshot> {
        Box::pin(async move {
            let metrics = self.inner.get_sr_metrics_for_node().await;
            // Aggregate under the read lock rather than through `get_all`: that
            // clones every bucket's stats, and `FailStats.recent` is bounded only
            // by the one-hour window, so an unreachable target under load - the
            // very case an operator polls this for - makes the copy large. The
            // windows come from the live samples; the serialized `last_minute` /
            // `last_hour` snapshots are stamped onto per-bucket clones elsewhere
            // and stay zero in this node-local cache.
            let (
                failed_count,
                failed_bytes,
                failed_last_minute_count,
                failed_last_minute_bytes,
                failed_last_hour_count,
                failed_last_hour_bytes,
            ) = {
                let cache = self.inner.cache.read().await;
                cache.values().flat_map(|bucket| bucket.stats.values()).fold(
                    (0i64, 0i64, 0i64, 0i64, 0i64, 0i64),
                    |totals, stat| {
                        let (minute, hour) = stat
                            .fail_stats
                            .recent_windows(Duration::from_secs(60), Duration::from_secs(3600));
                        (
                            totals.0.saturating_add(stat.fail_stats.count),
                            totals.1.saturating_add(stat.fail_stats.size),
                            totals.2.saturating_add(minute.count),
                            totals.3.saturating_add(minute.size),
                            totals.4.saturating_add(hour.count),
                            totals.5.saturating_add(hour.size),
                        )
                    },
                )
            };
            ReplicationSiteMetricsSnapshot {
                uptime: metrics.uptime,
                queued_curr_count: metrics.queued.curr.count,
                queued_curr_bytes: metrics.queued.curr.bytes,
                queued_avg_count: metrics.queued.avg.count,
                queued_avg_bytes: metrics.queued.avg.bytes,
                queued_max_count: metrics.queued.max.count,
                queued_max_bytes: metrics.queued.max.bytes,
                active_workers_curr: metrics.active_workers.curr,
                active_workers_avg: metrics.active_workers.avg,
                active_workers_max: metrics.active_workers.max,
                proxy_get_total: metrics.proxied.get_total,
                proxy_head_total: metrics.proxied.head_total,
                proxy_get_failed: metrics.proxied.get_failed,
                proxy_head_failed: metrics.proxied.head_failed,
                proxy_put_tag_total: metrics.proxied.put_tag_total,
                proxy_put_tag_failed: metrics.proxied.put_tag_failed,
                proxy_get_tag_total: metrics.proxied.get_tag_total,
                proxy_get_tag_failed: metrics.proxied.get_tag_failed,
                proxy_delete_tag_total: metrics.proxied.delete_tag_total,
                proxy_delete_tag_failed: metrics.proxied.delete_tag_failed,
                replica_size: metrics.replica_size,
                replica_count: metrics.replica_count,
                failed_count,
                failed_bytes,
                failed_last_minute_count,
                failed_last_minute_bytes,
                failed_last_hour_count,
                failed_last_hour_bytes,
            }
        })
    }

    fn queue_current_count(&self) -> Option<i64> {
        self.inner
            .q_cache
            .try_lock()
            .ok()
            .map(|cache| cache.sr_queue_stats.curr.get_current_count())
    }

    fn record_proxy<'a>(&'a self, bucket: &'a str, api: &'a str, is_err: bool) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.inner.inc_proxy(bucket, api, is_err).await;
        })
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ReplicationSiteMetricsSnapshot {
    pub(crate) uptime: i64,
    pub(crate) queued_curr_count: i64,
    pub(crate) queued_curr_bytes: i64,
    pub(crate) queued_avg_count: i64,
    pub(crate) queued_avg_bytes: i64,
    pub(crate) queued_max_count: i64,
    pub(crate) queued_max_bytes: i64,
    pub(crate) active_workers_curr: i32,
    pub(crate) active_workers_avg: f64,
    pub(crate) active_workers_max: i32,
    pub(crate) proxy_get_total: i64,
    pub(crate) proxy_head_total: i64,
    pub(crate) proxy_get_failed: i64,
    pub(crate) proxy_head_failed: i64,
    pub(crate) proxy_put_tag_total: i64,
    pub(crate) proxy_put_tag_failed: i64,
    pub(crate) proxy_get_tag_total: i64,
    pub(crate) proxy_get_tag_failed: i64,
    pub(crate) proxy_delete_tag_total: i64,
    pub(crate) proxy_delete_tag_failed: i64,
    pub(crate) replica_size: i64,
    pub(crate) replica_count: i64,
    pub(crate) failed_count: i64,
    pub(crate) failed_bytes: i64,
    pub(crate) failed_last_minute_count: i64,
    pub(crate) failed_last_minute_bytes: i64,
    pub(crate) failed_last_hour_count: i64,
    pub(crate) failed_last_hour_bytes: i64,
}

pub(crate) fn get_local_server_property() -> BoxFuture<'static, rustfs_madmin::ServerProperties> {
    Box::pin(async move { ecstore_admin::get_local_server_property().await })
}

/// Bridge an ECStore committed replication-path mutation into the scanner's
/// dirty-usage tracking.
///
/// A replication status writeback changes only replication state on an
/// existing version. It is status class: it must not count as namespace
/// activity, or every scanner cycle is `Superseded` for as long as replication
/// runs (#8375). The scanner's own queued replication heals write back through
/// the same path and are covered by the same rule. Tier-expiration cleanup
/// removes data and stays on the namespace path.
pub(crate) fn record_committed_replication_mutation(
    bucket: &str,
    object: &str,
    source: ecstore_bucket::replication::ScannerDirtyUsageMutationSource,
) {
    match source {
        ecstore_bucket::replication::ScannerDirtyUsageMutationSource::Replication => {
            rustfs_scanner::record_status_class_mutation(
                bucket,
                object,
                rustfs_scanner::SegmentInvalidationProducerIdentity::Replication,
            );
        }
        ecstore_bucket::replication::ScannerDirtyUsageMutationSource::TierExpiration => {
            rustfs_scanner::record_dirty_usage_object_from_producer(
                bucket,
                object,
                rustfs_scanner::SegmentInvalidationProducerIdentity::TierExpiration,
            );
        }
    }
}

pub(crate) fn init_scanner_dirty_usage_journal(store: Arc<ECStore>) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let durable_dirty_usage_journal = super::scanner_dirty_journal::start_durable_dirty_usage_journal(store).await;
        let mutation_journal = durable_dirty_usage_journal.clone();
        rustfs_scanner::set_scanner_dirty_usage_mutation_observer(Some(Arc::new(move |bucket, object, producer| {
            mutation_journal.record_committed_mutation(bucket, object, producer);
        })));
        ecstore_bucket::replication::set_scanner_dirty_usage_mutation_observer(Some(Arc::new(
            record_committed_replication_mutation,
        )));
        rustfs_scanner::set_scanner_dirty_usage_clear_observer(Some(Arc::new(move |cleared| {
            durable_dirty_usage_journal.clear_confirmed_buckets(cleared);
        })));
    })
}

pub(crate) fn init_background_replication(store: Arc<ECStore>) -> BoxFuture<'static, ()> {
    ecstore_bucket::replication::init_background_replication(Arc::new(store.dynamic_handle()))
}

/// Reconcile accepted (pending/started) resync intents into the bucket's
/// target metadata. Returns whether `targets` changed.
///
/// An intent whose target ARN is no longer configured is an orphan: the
/// remote target was removed after the resync was admitted, or the record
/// predates the atomic-admission contract. Nothing can be reconciled for it,
/// so it is skipped here and left to the resync routine, which marks it
/// `ResyncFailed` through `resolve_resync_target`. Failing startup on it
/// would keep the whole server down over one stale replication record.
fn apply_active_resync_intents(
    bucket: &str,
    targets: &mut ecstore_bucket::target::BucketTargets,
    status: &ecstore_bucket::replication::BucketReplicationResyncStatus,
) -> bool {
    let mut changed = false;
    for (arn, intent) in &status.targets_map {
        if !matches!(
            intent.resync_status,
            ecstore_bucket::replication::ResyncStatusType::ResyncPending
                | ecstore_bucket::replication::ResyncStatusType::ResyncStarted
        ) {
            continue;
        }
        let Some(target) = targets.targets.iter_mut().find(|target| target.arn == *arn) else {
            tracing::warn!(
                event = EVENT_REPLICATION_RESYNC_INTENT_ORPHANED,
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                result = "skipped",
                bucket,
                arn = %arn,
                resync_status = ?intent.resync_status,
                "accepted replication resync target is no longer configured; skipping startup reconcile"
            );
            continue;
        };
        if target.reset_id != intent.resync_id || target.reset_before_date != intent.resync_before_date {
            target.reset_id = intent.resync_id.clone();
            target.reset_before_date = intent.resync_before_date;
            changed = true;
        }
    }
    changed
}

fn bucket_resync_transaction_lock_retry_reason(error: &Error) -> Option<&'static str> {
    match error {
        Error::Lock(rustfs_lock::LockError::Timeout { .. }) => Some("timeout"),
        Error::Lock(rustfs_lock::LockError::Network { .. }) => Some("network"),
        Error::Lock(rustfs_lock::LockError::InsufficientNodes { .. }) => Some("insufficient_nodes"),
        Error::Lock(rustfs_lock::LockError::QuorumNotReached { .. }) => Some("quorum_not_reached"),
        _ => None,
    }
}

fn bucket_resync_transaction_lock_retry_ceiling_ms(attempt: u32) -> u64 {
    let shift = attempt.saturating_sub(1).min(5);
    BUCKET_RESYNC_LOCK_RETRY_BASE_MS
        .saturating_mul(1_u64 << shift)
        .min(BUCKET_RESYNC_LOCK_RETRY_MAX_MS)
}

fn bucket_resync_transaction_lock_retry_delay(attempt: u32) -> std::time::Duration {
    let ceiling_ms = bucket_resync_transaction_lock_retry_ceiling_ms(attempt);
    std::time::Duration::from_millis(rand::rng().random_range(0..=ceiling_ms))
}

fn retry_bucket_resync_transaction_lock<'a, T, F, Fut>(
    bucket: &'a str,
    shutdown: &'a CancellationToken,
    mut acquire: F,
) -> BoxFuture<'a, Result<T>>
where
    F: FnMut() -> Fut + Send + 'a,
    Fut: std::future::Future<Output = Result<T>> + Send + 'a,
    T: Send + 'a,
{
    Box::pin(async move {
        let mut attempt = 0_u32;
        loop {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(Error::OperationCanceled),
                result = acquire() => result,
            };
            match result {
                Ok(guard) => {
                    if attempt > 0 {
                        metrics::counter!("rustfs_replication_resync_startup_lock_recovered_total").increment(1);
                        tracing::info!(
                            event = EVENT_REPLICATION_RESYNC_STARTUP_LOCK_RECOVERED,
                            component = LOG_COMPONENT_STORAGE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            result = "acquired",
                            bucket,
                            attempts = attempt,
                            "startup resync reconcile acquired the bucket metadata transaction lock after retry"
                        );
                    }
                    return Ok(guard);
                }
                Err(error) => {
                    let Some(reason) = bucket_resync_transaction_lock_retry_reason(&error) else {
                        return Err(error);
                    };
                    attempt = attempt.saturating_add(1);
                    let retry_delay = bucket_resync_transaction_lock_retry_delay(attempt);
                    metrics::counter!("rustfs_replication_resync_startup_lock_retry_total", "reason" => reason).increment(1);
                    tracing::warn!(
                        event = EVENT_REPLICATION_RESYNC_STARTUP_LOCK_RETRY,
                        component = LOG_COMPONENT_STORAGE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        state = "retrying",
                        bucket,
                        attempt,
                        reason,
                        retry_delay_ms = retry_delay.as_millis() as u64,
                        error = %error,
                        "startup resync reconcile is retrying a transient bucket metadata transaction lock failure"
                    );
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => return Err(Error::OperationCanceled),
                        _ = tokio::time::sleep(retry_delay) => {}
                    }
                }
            }
        }
    })
}

fn acquire_bucket_resync_transaction_lock<'a>(
    bucket: &'a str,
    shutdown: &'a CancellationToken,
) -> BoxFuture<'a, Result<ecstore_bucket::metadata_sys::BucketMetadataMutationGuard>> {
    Box::pin(async move {
        retry_bucket_resync_transaction_lock(bucket, shutdown, || {
            ecstore_bucket::metadata_sys::acquire_bucket_metadata_transaction_lock(bucket)
        })
        .await
    })
}

fn is_benign_missing_bucket_resync_error(error: &Error) -> bool {
    matches!(
        error,
        Error::BucketNotFound(_)
            | Error::VolumeNotFound
            | Error::ConfigNotFound
            | Error::FileNotFound
            | Error::ObjectNotFound(_, _)
            | Error::FileVersionNotFound
    )
}

fn is_permanent_bucket_resync_reconcile_error(error: &Error) -> bool {
    match error {
        Error::CorruptedFormat
        | Error::CorruptedBackend
        | Error::FileCorrupt
        | Error::BucketNameInvalid(_)
        | Error::InvalidArgument(_, _, _) => true,
        Error::Io(io_err) => matches!(
            io_err.kind(),
            std::io::ErrorKind::InvalidData | std::io::ErrorKind::InvalidInput | std::io::ErrorKind::UnexpectedEof
        ),
        _ => false,
    }
}

async fn reconcile_single_bucket_resync_target_intents(
    pool: &Arc<ecstore_bucket::replication::DynReplicationPool>,
    bucket: &str,
    shutdown: &CancellationToken,
) -> Result<()> {
    let status = match pool.read_durable_bucket_resync_status(bucket).await {
        Ok(status) => status,
        Err(err) if is_benign_missing_bucket_resync_error(&err) => return Ok(()),
        Err(err) => return Err(err),
    };
    if status.targets_map.is_empty() {
        return Ok(());
    }
    let transaction_guard = acquire_bucket_resync_transaction_lock(bucket, shutdown).await?;
    let status = match pool.read_durable_bucket_resync_status(bucket).await {
        Ok(status) => status,
        Err(err) if is_benign_missing_bucket_resync_error(&err) => return Ok(()),
        Err(err) => return Err(err),
    };
    if status.targets_map.is_empty() {
        return Ok(());
    }
    let metadata = match ecstore_bucket::metadata_sys::get_config_from_disk(bucket).await {
        Ok(metadata) => metadata,
        Err(err) if is_benign_missing_bucket_resync_error(&err) => return Ok(()),
        Err(err) => return Err(err),
    };
    let mut targets = if metadata.bucket_targets_config_json.is_empty() {
        ecstore_bucket::target::BucketTargets::default()
    } else {
        serde_json::from_slice(&metadata.bucket_targets_config_json)
            .map_err(|err| Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, err)))?
    };
    if !apply_active_resync_intents(bucket, &mut targets, &status) {
        return Ok(());
    }
    let encoded =
        serde_json::to_vec(&targets).map_err(|err| Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, err)))?;
    ecstore_bucket::metadata_sys::update_bucket_targets_under_transaction_lock(&transaction_guard, bucket, encoded).await?;
    Ok(())
}

pub(crate) type BucketResyncReconcilePartial = (Vec<String>, Vec<(String, Error)>);

/// Reconcile active resync target intents across all `buckets`, isolating per-bucket
/// errors so one transiently failing bucket never aborts healthy buckets, while
/// logging and dropping permanently corrupt bucket metadata so retries remain bounded.
/// Returns `(reconciled_buckets, retryable_failed_buckets)`.
pub(crate) fn reconcile_bucket_resync_target_intents_partial<'a>(
    buckets: &'a [String],
    shutdown: &'a CancellationToken,
) -> BoxFuture<'a, Result<BucketResyncReconcilePartial>> {
    Box::pin(async move {
        let Some(pool) = ecstore_bucket::replication::get_global_replication_pool() else {
            return Err(Error::other("replication pool is not initialized"));
        };

        let mut reconciled = Vec::with_capacity(buckets.len());
        let mut failed = Vec::new();
        for bucket in buckets {
            if shutdown.is_cancelled() {
                return Err(Error::OperationCanceled);
            }
            match reconcile_single_bucket_resync_target_intents(&pool, bucket, shutdown).await {
                Ok(()) => reconciled.push(bucket.clone()),
                Err(Error::OperationCanceled) => return Err(Error::OperationCanceled),
                Err(err) if is_permanent_bucket_resync_reconcile_error(&err) => {
                    tracing::error!(
                        bucket,
                        error = %err,
                        "Skipping permanent bucket resync target intent reconciliation failure; operator repair required"
                    );
                }
                Err(err) => failed.push((bucket.clone(), err)),
            }
        }

        Ok((reconciled, failed))
    })
}

#[allow(dead_code)]
pub(crate) fn reconcile_bucket_resync_target_intents<'a>(
    buckets: &'a [String],
    shutdown: &'a CancellationToken,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let (_, failed) = reconcile_bucket_resync_target_intents_partial(buckets, shutdown).await?;
        if let Some((_, first_err)) = failed.into_iter().next() {
            return Err(first_err);
        }
        Ok(())
    })
}

pub(crate) fn all_local_disk() -> BoxFuture<'static, Vec<DiskStore>> {
    Box::pin(async move { ecstore_storage::all_local_disk().await })
}

pub(crate) fn get_bucket_notification_config<'a>(
    bucket: &'a str,
) -> BoxFuture<'a, Result<Option<rustfs_gateway_types::persistence::PersistedNotificationConfiguration>>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::get_notification_config(bucket).await })
}

pub(crate) fn init_bucket_metadata_sys(api: Arc<ECStore>, buckets: Vec<String>) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        ecstore_bucket::metadata_sys::init_bucket_metadata_sys(api, buckets).await;
    })
}

pub(crate) fn bucket_metadata_runtime_initialized() -> bool {
    ecstore_bucket::metadata_sys::get_global_bucket_metadata_sys().is_some()
}

pub(crate) fn disk_drive_path(disk: &DiskStore) -> String {
    ecstore_disk::DiskAPI::to_string(disk.as_ref())
}

pub(crate) fn disk_endpoint(disk: &DiskStore) -> String {
    ecstore_disk::DiskAPI::endpoint(disk.as_ref()).to_string()
}

pub(crate) fn get_global_replication_pool() -> Option<Arc<DynReplicationPool>> {
    ecstore_bucket::replication::get_global_replication_pool().map(StorageReplicationPoolHandle::new)
}

pub(crate) fn get_global_replication_stats() -> Option<Arc<ReplicationStats>> {
    ecstore_bucket::replication::get_global_replication_stats().map(StorageReplicationStatsHandle::from_ecstore)
}

pub(crate) fn get_global_boot_time() -> Option<std::time::SystemTime> {
    ecstore_runtime::boot_time()
}

pub(crate) fn get_global_expiry_state() -> Arc<tokio::sync::RwLock<ExpiryState>> {
    ecstore_bucket::lifecycle::bucket_lifecycle_ops::get_global_expiry_state()
}

pub(crate) fn get_global_transition_state() -> Arc<TransitionState> {
    ecstore_bucket::lifecycle::bucket_lifecycle_ops::get_global_transition_state()
}

pub(crate) fn try_migrate_bucket_metadata<'a>(store: Arc<ECStore>, buckets: &'a [String]) -> BoxFuture<'a, std::io::Result<()>> {
    Box::pin(async move {
        ecstore_bucket::migration::try_migrate_bucket_metadata_for_buckets(store, buckets)
            .await
            .map_err(ecstore_bucket::migration::migration_startup_error)
    })
}

pub(crate) fn try_migrate_iam_config(store: Arc<ECStore>) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        let decrypt_fn: ecstore_bucket::migration::LegacyIamBlobDecryptFn = Arc::new(decrypt_legacy_iam_blob);
        ecstore_bucket::migration::try_migrate_iam_config(store, Some(decrypt_fn))
            .await
            .map_err(ecstore_bucket::migration::migration_startup_error)
    })
}

/// Recover the plaintext of an IAM record a MinIO server encrypted at rest, so
/// the migration normalizes it instead of rejecting it as incompatible.
///
/// MinIO has two at-rest forms. Without a KMS, identity and service-account
/// files are encrypted with a key derived from the root credentials; the IAM
/// crate reads that form, and returns plaintext records unchanged. With a KMS
/// configured, every `config/iam/*` object — `format.json` included — is
/// encrypted under a KMS data key bound to `path`, which only a build with the
/// MinIO read path can open, and only for MinIO's builtin static-secret KMS.
fn decrypt_legacy_iam_blob(path: &str, data: &[u8]) -> Option<Vec<u8>> {
    rustfs_iam::try_decrypt_iam_blob(data).or_else(|| crate::storage::sse::decrypt_minio_kms_iam_config(data, path))
}

pub(crate) fn init_ecstore_config() {
    ecstore_config::init();
}

pub(crate) fn init_global_config_sys(store: Arc<ECStore>) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_config::init_global_config_sys(store).await })
}

/// Returns true when an `init_global_config_sys` failure is deterministic
/// (corrupt persisted server config with the recovery fallback disabled, or
/// an immutable erasure stripe-width/EC policy violation), so retrying it
/// cannot succeed and startup should fail fast.
pub(crate) fn global_config_init_error_is_deterministic(err: &Error) -> bool {
    ecstore_config::com::is_server_config_corrupt_error(err) || matches!(err, Error::InvalidArgument(..))
}

pub(crate) fn init_local_disks_with_instance_ctx<'a>(
    instance_ctx: &'a Arc<InstanceContext>,
    endpoint_pools: EndpointServerPools,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move { ecstore_storage::init_local_disks_with_instance_ctx(instance_ctx, endpoint_pools).await })
}

/// Test-only legacy entry: registers disks into the ambient (process-default)
/// context, matching what pre-#1052 production startup did.
#[cfg(test)]
pub(crate) fn init_local_disks(endpoint_pools: EndpointServerPools) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_storage::init_local_disks(endpoint_pools).await })
}

/// The process-level bootstrap instance context that single-instance startup
/// threads through the storage foundation (Phase 5 follow-up, backlog#1052).
pub(crate) fn bootstrap_instance_ctx() -> Arc<InstanceContext> {
    let context = ecstore_runtime::bootstrap_ctx();
    configure_object_encryption_resolver(&context);
    context
}

/// Construct a fresh per-server instance context (backlog#1052 S5): a second
/// embedded server owns its own erasure/region/endpoint/deployment id cells.
pub(crate) fn new_instance_ctx() -> Arc<InstanceContext> {
    let context = Arc::new(InstanceContext::new());
    configure_object_encryption_resolver(&context);
    context
}

fn configure_object_encryption_resolver(context: &InstanceContext) {
    let _ = context.set_object_encryption_resolver(Arc::new(super::sse::SseObjectEncryptionResolver));
}

pub(crate) fn init_lock_clients(endpoint_pools: EndpointServerPools) {
    ecstore_storage::init_lock_clients(endpoint_pools);
}

pub(crate) fn refresh_lock_clients(endpoint_pools: EndpointServerPools) {
    ecstore_storage::refresh_lock_clients(endpoint_pools);
}

pub(crate) async fn stage_prefix_local_disks_preserving_rpc_map(
    instance_ctx: &Arc<InstanceContext>,
    prefix_pools: EndpointServerPools,
) -> Result<()> {
    ecstore_storage::stage_prefix_local_disks_preserving_rpc_map(instance_ctx, prefix_pools).await
}

pub(crate) fn new_global_notification_sys(endpoint_pools: EndpointServerPools) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_notification::new_global_notification_sys(endpoint_pools).await })
}

pub(crate) fn start_remote_version_state_fleet_probe(topology_fingerprint: String) {
    ecstore_notification::start_remote_version_state_fleet_probe(topology_fingerprint);
}

pub(crate) fn ilm_recovery_export_local_process_epoch() -> uuid::Uuid {
    ecstore_notification::ilm_recovery_export_local_process_epoch()
}

pub(crate) fn mrf_lifecycle_reader_local_process_epoch() -> uuid::Uuid {
    ecstore_notification::mrf_lifecycle_reader_local_process_epoch()
}

pub(crate) fn read_config<'a>(api: Arc<ECStore>, file: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
    Box::pin(async move { ecstore_config::com::read_config(api, file).await })
}

pub(crate) fn read_config_no_lock<'a>(api: Arc<ECStore>, file: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
    Box::pin(async move { ecstore_config::com::read_config_no_lock(api, file).await })
}

pub(crate) fn read_server_config_with_generation(
    api: Arc<ECStore>,
) -> BoxFuture<'static, Result<(rustfs_config::server_config::Config, Option<uuid::Uuid>)>> {
    Box::pin(async move { ecstore_config::com::read_server_config_with_generation(api).await })
}

pub(crate) fn read_existing_server_config_no_lock(
    api: Arc<ECStore>,
) -> BoxFuture<'static, Result<rustfs_config::server_config::Config>> {
    Box::pin(async move { ecstore_config::com::read_existing_server_config_no_lock(api).await })
}

pub(crate) fn prewarm_local_disk_id_map_with_instance_ctx<'a>(instance_ctx: &'a Arc<InstanceContext>) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        ecstore_storage::prewarm_local_disk_id_map_with_instance_ctx(instance_ctx).await;
    })
}

pub(crate) fn replication_queue_current_count() -> Option<i64> {
    get_global_replication_stats().and_then(|stats| stats.queue_current_count())
}

pub(crate) fn save_config_no_lock<'a>(
    api: Arc<ECStore>,
    file: &'a str,
    data: Vec<u8>,
    guard: &'a ecstore_object::WriteCommitGuard,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move { ecstore_config::com::save_config_no_lock(api, file, data, guard).await })
}

pub(crate) fn delete_config_no_lock<'a>(api: Arc<ECStore>, file: &'a str) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move { ecstore_config::com::delete_config_no_lock(api, file).await })
}

pub(crate) fn with_config_object_write_lock<F, Fut, T>(
    api: Arc<ECStore>,
    object: String,
    operation: F,
) -> BoxFuture<'static, Result<T>>
where
    F: FnOnce(ecstore_object::WriteCommitGuard) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    Box::pin(async move { ecstore_config::com::with_config_object_write_lock(api, object, operation).await })
}

pub(crate) fn with_config_object_read_lock<F, Fut, T>(
    api: Arc<ECStore>,
    object: String,
    operation: F,
) -> BoxFuture<'static, Result<T>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    Box::pin(async move { ecstore_config::com::with_config_object_read_lock(api, object, operation).await })
}

pub(crate) fn with_server_config_read_lock<F, Fut, T>(api: Arc<ECStore>, operation: F) -> BoxFuture<'static, Result<T>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    Box::pin(async move { ecstore_config::com::with_server_config_read_lock(api, operation).await })
}

pub(crate) fn shutdown_background_services() {
    ecstore_global::shutdown_background_services();
}

pub(crate) fn wait_for_detached_mutations(timeout: std::time::Duration) -> BoxFuture<'static, bool> {
    Box::pin(async move {
        let deadline = tokio::time::Instant::now() + timeout;
        if !super::helper::drain_detached_mutation_owners(timeout).await {
            return false;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        ecstore_global::wait_for_detached_mutations(remaining).await
    })
}

pub(crate) fn shutdown_background_monitors() {
    rustfs_ecstore::shutdown_background_monitors();
}

pub(crate) fn mark_get_metadata_read_version_coalescing_service_ready() {
    rustfs_ecstore::mark_get_metadata_read_version_coalescing_service_ready();
}

pub(crate) fn set_global_rustfs_port(value: u16) {
    ecstore_global::set_global_rustfs_port(value);
}

pub(crate) fn try_migrate_server_config(store: Arc<ECStore>) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        // MinIO encrypts the server config at rest with a key derived from the root
        // credentials. Inject the IAM crate's decryption (same key sources as IAM
        // config) so an encrypted legacy config is decrypted before decoding instead
        // of being skipped as "incompatible".
        let decrypt_fn: ecstore_bucket::migration::LegacyBlobDecryptFn =
            Arc::new(|data: &[u8]| rustfs_iam::try_decrypt_iam_blob(data));
        ecstore_config::try_migrate_server_config(store, Some(decrypt_fn)).await;
    })
}

pub(crate) trait StorageDiskRpcExt {
    async fn list_multipart_index_roots(
        &self,
        bucket: &str,
        marker: Option<&str>,
    ) -> DiskResult<ecstore_disk::MultipartIndexPage>;

    async fn supports_guarded_delete_versions(&self) -> DiskResult<()>;
    async fn delete_versions_guarded_recoverable(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>>;
    async fn disk_info(&self, opts: &DiskInfoOptions) -> DiskResult<DiskInfo>;
    async fn delete_volume(&self, volume: &str, force_delete: bool) -> DiskResult<()>;
    async fn read_multiple(&self, req: ReadMultipleReq) -> DiskResult<Vec<ReadMultipleResp>>;
    async fn batch_read_version(&self, req: BatchReadVersionReq) -> DiskResult<Vec<BatchReadVersionResp>>;
    async fn delete_versions(&self, volume: &str, versions: Vec<FileInfoVersions>, opts: DeleteOptions)
    -> Vec<Option<DiskError>>;
    async fn delete_version(
        &self,
        volume: &str,
        path: &str,
        file_info: rustfs_filemeta::FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> DiskResult<()>;
    async fn read_xl(&self, volume: &str, path: &str, read_data: bool) -> DiskResult<RawFileInfo>;
    async fn read_version(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> DiskResult<rustfs_filemeta::FileInfo>;
    async fn write_metadata(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        file_info: rustfs_filemeta::FileInfo,
    ) -> DiskResult<()>;
    async fn update_metadata(
        &self,
        volume: &str,
        path: &str,
        file_info: rustfs_filemeta::FileInfo,
        opts: &UpdateMetadataOpts,
    ) -> DiskResult<()>;
    async fn read_metadata(&self, volume: &str, path: &str) -> DiskResult<bytes::Bytes>;
    async fn delete_paths(&self, volume: &str, paths: &[String]) -> DiskResult<()>;
    async fn acquire_snapshot_lease(&self, volume: &str, path: &str) -> DiskResult<SnapshotLeaseToken>;
    async fn release_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> DiskResult<()>;
    async fn renew_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> DiskResult<SnapshotLeaseToken>;
    async fn stat_volume(&self, volume: &str) -> DiskResult<VolumeInfo>;
    async fn list_volumes(&self) -> DiskResult<Vec<VolumeInfo>>;
    async fn make_volume(&self, volume: &str) -> DiskResult<()>;
    async fn make_volumes(&self, volume: Vec<&str>) -> DiskResult<()>;
    async fn list_dir(&self, origvolume: &str, volume: &str, dir_path: &str, count: i32) -> DiskResult<Vec<String>>;
    async fn read_file(&self, volume: &str, path: &str) -> DiskResult<FileReader>;
    async fn read_file_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> DiskResult<FileReader>;
    async fn read_file_mmap_copy(&self, volume: &str, path: &str, offset: usize, length: usize) -> DiskResult<bytes::Bytes>;
    async fn rename_file(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> DiskResult<()>;
    async fn rename_file_durable(
        &self,
        _src_volume: &str,
        _src_path: &str,
        _dst_volume: &str,
        _dst_path: &str,
    ) -> DiskResult<()> {
        Err(DiskError::MethodNotAllowed)
    }
    async fn rename_part(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: bytes::Bytes,
    ) -> DiskResult<()>;
    async fn prepare_part_transaction(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: bytes::Bytes,
    ) -> DiskResult<()>;
    async fn delete_version_recoverable(
        &self,
        volume: &str,
        object: &str,
        file_info: rustfs_filemeta::FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> DiskResult<()>;
    async fn delete_versions_recoverable(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>>;
    async fn has_delete_transaction_evidence(&self, volume: &str, object: &str) -> DiskResult<bool>;
    async fn discover_delete_transactions_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> DiskResult<BoundedDeleteRecoveryDiscovery>;
    async fn inspect_delete_transaction_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        max_entries: u32,
    ) -> DiskResult<BoundedDeleteRecoveryInspection>;
    async fn settle_delete_transaction_bounded(
        &self,
        volume: &str,
        request: BoundedDeleteRecoverySettlement,
    ) -> DiskResult<BoundedDeleteRecoverySettlementReply>;
    async fn discover_delete_transactions(
        &self,
        volume: &str,
        object: Option<&str>,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> DiskResult<DeleteRecoveryPage>;
    async fn inspect_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
    ) -> DiskResult<DeleteRecoveryInspection>;
    async fn settle_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        expected_fingerprint: DeleteRecoveryDigest,
        action: DeleteRecoveryAction,
    ) -> DiskResult<DeleteRecoveryInspection>;
    async fn settle_part_transaction(&self, volume: &str, path: &str, action: PartTransactionAction) -> DiskResult<()>;
    async fn delete(&self, volume: &str, path: &str, options: DeleteOptions) -> DiskResult<()>;
    async fn verify_file(&self, volume: &str, path: &str, file_info: &rustfs_filemeta::FileInfo) -> DiskResult<CheckPartsResp>;
    async fn check_parts(&self, volume: &str, path: &str, file_info: &rustfs_filemeta::FileInfo) -> DiskResult<CheckPartsResp>;
    async fn read_parts(&self, bucket: &str, paths: &[String]) -> DiskResult<Vec<ObjectPartInfo>>;
    async fn walk_dir<W: tokio::io::AsyncWrite + Unpin + Send>(&self, opts: WalkDirOptions, wr: &mut W) -> DiskResult<()>;
    async fn write_all(&self, volume: &str, path: &str, data: bytes::Bytes) -> DiskResult<()>;
    async fn compare_and_update_file(
        &self,
        volume: &str,
        path: &str,
        expected: Option<bytes::Bytes>,
        replacement: Option<bytes::Bytes>,
    ) -> DiskResult<ConditionalFileUpdate>;
    async fn read_all(&self, volume: &str, path: &str) -> DiskResult<bytes::Bytes>;
    async fn append_file(&self, volume: &str, path: &str) -> DiskResult<FileWriter>;
    async fn create_file(&self, origvolume: &str, volume: &str, path: &str, file_size: i64) -> DiskResult<FileWriter>;
}

impl<T> StorageDiskRpcExt for T
where
    T: ecstore_disk::DiskAPI,
{
    async fn list_multipart_index_roots(
        &self,
        bucket: &str,
        marker: Option<&str>,
    ) -> DiskResult<ecstore_disk::MultipartIndexPage> {
        ecstore_disk::DiskAPI::list_multipart_index_roots(self, bucket, marker).await
    }
    async fn supports_guarded_delete_versions(&self) -> DiskResult<()> {
        ecstore_disk::DiskAPI::supports_guarded_delete_versions(self).await
    }
    async fn delete_versions_guarded_recoverable(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        ecstore_disk::DiskAPI::delete_versions_guarded_recoverable(self, volume, versions, opts).await
    }
    async fn disk_info(&self, opts: &DiskInfoOptions) -> DiskResult<DiskInfo> {
        ecstore_disk::DiskAPI::disk_info(self, opts).await
    }

    async fn delete_volume(&self, volume: &str, force_delete: bool) -> DiskResult<()> {
        ecstore_disk::DiskAPI::delete_volume(self, volume, force_delete).await
    }

    async fn read_multiple(&self, req: ReadMultipleReq) -> DiskResult<Vec<ReadMultipleResp>> {
        ecstore_disk::DiskAPI::read_multiple(self, req).await
    }

    async fn batch_read_version(&self, req: BatchReadVersionReq) -> DiskResult<Vec<BatchReadVersionResp>> {
        ecstore_disk::DiskAPI::batch_read_version(self, req).await
    }

    async fn delete_versions(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        ecstore_disk::DiskAPI::delete_versions(self, volume, versions, opts).await
    }

    async fn delete_version(
        &self,
        volume: &str,
        path: &str,
        file_info: rustfs_filemeta::FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> DiskResult<()> {
        ecstore_disk::DiskAPI::delete_version(self, volume, path, file_info, force_del_marker, opts).await
    }

    async fn read_xl(&self, volume: &str, path: &str, read_data: bool) -> DiskResult<RawFileInfo> {
        ecstore_disk::DiskAPI::read_xl(self, volume, path, read_data).await
    }

    async fn read_version(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> DiskResult<rustfs_filemeta::FileInfo> {
        ecstore_disk::DiskAPI::read_version(self, org_volume, volume, path, version_id, opts).await
    }

    async fn write_metadata(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        file_info: rustfs_filemeta::FileInfo,
    ) -> DiskResult<()> {
        ecstore_disk::DiskAPI::write_metadata(self, org_volume, volume, path, file_info).await
    }

    async fn update_metadata(
        &self,
        volume: &str,
        path: &str,
        file_info: rustfs_filemeta::FileInfo,
        opts: &UpdateMetadataOpts,
    ) -> DiskResult<()> {
        ecstore_disk::DiskAPI::update_metadata(self, volume, path, file_info, opts).await
    }

    async fn read_metadata(&self, volume: &str, path: &str) -> DiskResult<bytes::Bytes> {
        ecstore_disk::DiskAPI::read_metadata(self, volume, path).await
    }

    async fn delete_paths(&self, volume: &str, paths: &[String]) -> DiskResult<()> {
        ecstore_disk::DiskAPI::delete_paths(self, volume, paths).await
    }

    async fn acquire_snapshot_lease(&self, volume: &str, path: &str) -> DiskResult<SnapshotLeaseToken> {
        ecstore_disk::DiskAPI::acquire_snapshot_lease(self, volume, path).await
    }

    async fn release_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> DiskResult<()> {
        ecstore_disk::DiskAPI::release_snapshot_lease(self, volume, path, token).await
    }

    async fn renew_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> DiskResult<SnapshotLeaseToken> {
        ecstore_disk::DiskAPI::renew_snapshot_lease(self, volume, path, token).await
    }

    async fn stat_volume(&self, volume: &str) -> DiskResult<VolumeInfo> {
        ecstore_disk::DiskAPI::stat_volume(self, volume).await
    }

    async fn list_volumes(&self) -> DiskResult<Vec<VolumeInfo>> {
        ecstore_disk::DiskAPI::list_volumes(self).await
    }

    async fn make_volume(&self, volume: &str) -> DiskResult<()> {
        ecstore_disk::DiskAPI::make_volume(self, volume).await
    }

    async fn make_volumes(&self, volume: Vec<&str>) -> DiskResult<()> {
        ecstore_disk::DiskAPI::make_volumes(self, volume).await
    }

    async fn list_dir(&self, origvolume: &str, volume: &str, dir_path: &str, count: i32) -> DiskResult<Vec<String>> {
        ecstore_disk::DiskAPI::list_dir(self, origvolume, volume, dir_path, count).await
    }

    async fn read_file(&self, volume: &str, path: &str) -> DiskResult<FileReader> {
        ecstore_disk::DiskAPI::read_file(self, volume, path).await
    }

    async fn read_file_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> DiskResult<FileReader> {
        ecstore_disk::DiskAPI::read_file_stream(self, volume, path, offset, length).await
    }

    async fn read_file_mmap_copy(&self, volume: &str, path: &str, offset: usize, length: usize) -> DiskResult<bytes::Bytes> {
        ecstore_disk::DiskAPI::read_file_mmap_copy(self, volume, path, offset, length).await
    }

    async fn rename_file(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> DiskResult<()> {
        ecstore_disk::DiskAPI::rename_file(self, src_volume, src_path, dst_volume, dst_path).await
    }

    async fn rename_file_durable(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> DiskResult<()> {
        ecstore_disk::DiskAPI::rename_file_durable(self, src_volume, src_path, dst_volume, dst_path).await
    }

    async fn rename_part(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: bytes::Bytes,
    ) -> DiskResult<()> {
        ecstore_disk::DiskAPI::rename_part(self, src_volume, src_path, dst_volume, dst_path, meta).await
    }

    async fn prepare_part_transaction(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: bytes::Bytes,
    ) -> DiskResult<()> {
        ecstore_disk::DiskAPI::prepare_part_transaction(self, src_volume, src_path, dst_volume, dst_path, meta).await
    }

    async fn delete_version_recoverable(
        &self,
        volume: &str,
        object: &str,
        file_info: rustfs_filemeta::FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> DiskResult<()> {
        ecstore_disk::DiskAPI::delete_version_recoverable(self, volume, object, file_info, force_del_marker, opts).await
    }
    async fn delete_versions_recoverable(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        ecstore_disk::DiskAPI::delete_versions_recoverable(self, volume, versions, opts).await
    }

    async fn has_delete_transaction_evidence(&self, volume: &str, object: &str) -> DiskResult<bool> {
        ecstore_disk::DiskAPI::has_delete_transaction_evidence(self, volume, object).await
    }

    async fn discover_delete_transactions_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> DiskResult<BoundedDeleteRecoveryDiscovery> {
        ecstore_disk::DiskAPI::discover_delete_transactions_bounded(self, volume, object, max_entries).await
    }
    async fn inspect_delete_transaction_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        max_entries: u32,
    ) -> DiskResult<BoundedDeleteRecoveryInspection> {
        ecstore_disk::DiskAPI::inspect_delete_transaction_bounded(self, volume, object, transaction, max_entries).await
    }
    async fn settle_delete_transaction_bounded(
        &self,
        volume: &str,
        request: BoundedDeleteRecoverySettlement,
    ) -> DiskResult<BoundedDeleteRecoverySettlementReply> {
        ecstore_disk::DiskAPI::settle_delete_transaction_bounded(self, volume, request, None).await
    }
    async fn discover_delete_transactions(
        &self,
        volume: &str,
        object: Option<&str>,
        cursor: Option<DeleteRecoveryCursor>,
        limit: u32,
    ) -> DiskResult<DeleteRecoveryPage> {
        ecstore_disk::DiskAPI::discover_delete_transactions(self, volume, object, cursor, limit).await
    }
    async fn inspect_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
    ) -> DiskResult<DeleteRecoveryInspection> {
        ecstore_disk::DiskAPI::inspect_delete_transaction(self, volume, object, transaction).await
    }
    async fn settle_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        expected_fingerprint: DeleteRecoveryDigest,
        action: DeleteRecoveryAction,
    ) -> DiskResult<DeleteRecoveryInspection> {
        ecstore_disk::DiskAPI::settle_delete_transaction(self, volume, object, transaction, expected_fingerprint, action).await
    }

    async fn settle_part_transaction(&self, volume: &str, path: &str, action: PartTransactionAction) -> DiskResult<()> {
        ecstore_disk::DiskAPI::settle_part_transaction(self, volume, path, action).await
    }

    async fn delete(&self, volume: &str, path: &str, options: DeleteOptions) -> DiskResult<()> {
        ecstore_disk::DiskAPI::delete(self, volume, path, options).await
    }

    async fn verify_file(&self, volume: &str, path: &str, file_info: &rustfs_filemeta::FileInfo) -> DiskResult<CheckPartsResp> {
        ecstore_disk::DiskAPI::verify_file(self, volume, path, file_info).await
    }

    async fn check_parts(&self, volume: &str, path: &str, file_info: &rustfs_filemeta::FileInfo) -> DiskResult<CheckPartsResp> {
        ecstore_disk::DiskAPI::check_parts(self, volume, path, file_info).await
    }

    async fn read_parts(&self, bucket: &str, paths: &[String]) -> DiskResult<Vec<ObjectPartInfo>> {
        ecstore_disk::DiskAPI::read_parts(self, bucket, paths).await
    }

    async fn walk_dir<W: tokio::io::AsyncWrite + Unpin + Send>(&self, opts: WalkDirOptions, wr: &mut W) -> DiskResult<()> {
        ecstore_disk::DiskAPI::walk_dir(self, opts, wr).await
    }

    async fn write_all(&self, volume: &str, path: &str, data: bytes::Bytes) -> DiskResult<()> {
        ecstore_disk::DiskAPI::write_all(self, volume, path, data).await
    }

    async fn compare_and_update_file(
        &self,
        volume: &str,
        path: &str,
        expected: Option<bytes::Bytes>,
        replacement: Option<bytes::Bytes>,
    ) -> DiskResult<ConditionalFileUpdate> {
        ecstore_disk::DiskAPI::compare_and_update_file(self, volume, path, expected, replacement).await
    }

    async fn read_all(&self, volume: &str, path: &str) -> DiskResult<bytes::Bytes> {
        ecstore_disk::DiskAPI::read_all(self, volume, path).await
    }

    async fn append_file(&self, volume: &str, path: &str) -> DiskResult<FileWriter> {
        ecstore_disk::DiskAPI::append_file(self, volume, path).await
    }

    async fn create_file(&self, origvolume: &str, volume: &str, path: &str, file_size: i64) -> DiskResult<FileWriter> {
        ecstore_disk::DiskAPI::create_file(self, origvolume, volume, path, file_size).await
    }
}

pub(crate) trait StoragePeerS3ClientExt {
    async fn heal_bucket_with_fence(
        &self,
        bucket: &str,
        opts: &rustfs_heal_contracts::heal_channel::HealOpts,
        fenced_pools: &[usize],
    ) -> DiskResult<rustfs_madmin::heal_commands::HealResultItem>;
    async fn make_bucket(&self, bucket: &str, opts: &contract::bucket::MakeBucketOptions) -> DiskResult<()>;
    async fn list_bucket(&self, opts: &contract::bucket::BucketOptions) -> DiskResult<Vec<contract::bucket::BucketInfo>>;
    async fn delete_bucket(&self, bucket: &str, opts: &contract::bucket::DeleteBucketOptions) -> DiskResult<()>;
    async fn get_bucket_info(
        &self,
        bucket: &str,
        opts: &contract::bucket::BucketOptions,
    ) -> DiskResult<contract::bucket::BucketInfo>;
}

impl StoragePeerS3ClientExt for LocalPeerS3Client {
    async fn heal_bucket_with_fence(
        &self,
        bucket: &str,
        opts: &rustfs_heal_contracts::heal_channel::HealOpts,
        fenced_pools: &[usize],
    ) -> DiskResult<rustfs_madmin::heal_commands::HealResultItem> {
        ecstore_rpc::PeerS3Client::heal_bucket_with_fence(self, bucket, opts, fenced_pools).await
    }

    async fn make_bucket(&self, bucket: &str, opts: &contract::bucket::MakeBucketOptions) -> DiskResult<()> {
        ecstore_rpc::PeerS3Client::make_bucket(self, bucket, opts).await
    }

    async fn list_bucket(&self, opts: &contract::bucket::BucketOptions) -> DiskResult<Vec<contract::bucket::BucketInfo>> {
        ecstore_rpc::PeerS3Client::list_bucket(self, opts).await
    }

    async fn delete_bucket(&self, bucket: &str, opts: &contract::bucket::DeleteBucketOptions) -> DiskResult<()> {
        ecstore_rpc::PeerS3Client::delete_bucket(self, bucket, opts).await
    }

    async fn get_bucket_info(
        &self,
        bucket: &str,
        opts: &contract::bucket::BucketOptions,
    ) -> DiskResult<contract::bucket::BucketInfo> {
        ecstore_rpc::PeerS3Client::get_bucket_info(self, bucket, opts).await
    }
}

#[cfg(test)]
pub(crate) fn bucket_metadata_sys_initialized() -> bool {
    ecstore_bucket::metadata_sys::get_global_bucket_metadata_sys().is_some()
}

#[cfg(test)]
pub(crate) fn get_global_bucket_metadata_sys() -> Option<Arc<tokio::sync::RwLock<BucketMetadataSys>>> {
    ecstore_bucket::metadata_sys::get_global_bucket_metadata_sys()
}

pub(crate) fn delete_bucket_metadata_config<'a>(
    bucket: &'a str,
    config_file: &'a str,
) -> BoxFuture<'a, Result<time::OffsetDateTime>> {
    delete_bucket_metadata_config_if_incarnation(bucket, config_file, None)
}

pub(crate) fn delete_bucket_metadata_config_if_incarnation<'a>(
    bucket: &'a str,
    config_file: &'a str,
    expected_incarnation_id: Option<uuid::Uuid>,
) -> BoxFuture<'a, Result<time::OffsetDateTime>> {
    Box::pin(async move {
        let updated_at = match expected_incarnation_id {
            Some(incarnation_id) => {
                ecstore_bucket::metadata_sys::delete_if_incarnation(bucket, config_file, incarnation_id).await?
            }
            None => ecstore_bucket::metadata_sys::delete(bucket, config_file).await?,
        };
        record_scanner_maintenance_config_change(bucket, config_file);
        Ok(updated_at)
    })
}

pub(crate) fn get_bucket_metadata<'a>(bucket: &'a str) -> BoxFuture<'a, Result<Arc<BucketMetadata>>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::get(bucket).await })
}

pub(crate) mod managed {
    pub(crate) use super::BucketMetadata;
    pub(crate) use super::ecstore_bucket::metadata::{BUCKET_TAGGING_CONFIG, ConfigState};
    pub(crate) use super::ecstore_bucket::metadata::{
        BUCKET_VECTOR_STORAGE_PREFIX, is_vector_pagination_session, load_vector_bucket_metadata_for_recovery,
    };
    pub(crate) use super::storage_contracts::DeleteAccounting;
    use super::storage_contracts::MakeBucketOptions;
    pub(crate) use super::storage_contracts::bucket::{
        AccountNamespaceId, BucketHandle, BucketIncarnation, BucketKind, BucketPublicName, ManagedTableId, StorageBucketId,
    };
    pub(crate) use super::storage_contracts::bucket::{
        BucketIdentityError, ManagedBucketConfigMutation, ManagedBucketPrecheckError, ManagedObjectAccess, ManagedObjectOperation,
    };
    use super::{Arc, ECStore, Result, StorageError, ecstore_bucket};
    pub(crate) use rustfs_heal_contracts::heal_channel::HealOpts;

    pub(crate) type BucketIncarnationFenceGuard = ecstore_bucket::BucketIncarnationFenceGuard;
    pub(crate) type ManagedBucketRetirementOutcome = ecstore_bucket::ManagedBucketRetirementOutcome;
    #[cfg(test)]
    pub(crate) use rustfs_table_catalog::ManagedBucketStorage;

    pub(crate) fn get_bucket_metadata<'a>(
        store: &'a ECStore,
        bucket: &'a str,
    ) -> super::BoxFuture<'a, Result<Arc<BucketMetadata>>> {
        Box::pin(async move { store.get_bucket_metadata_from_disk(bucket).await })
    }

    pub(crate) fn acquire_bucket_incarnation_fence<'a>(
        store: &'a ECStore,
        bucket: &'a str,
        expected: uuid::Uuid,
    ) -> super::BoxFuture<'a, Result<BucketIncarnationFenceGuard>> {
        Box::pin(async move { store.acquire_bucket_incarnation_fence(bucket, expected).await })
    }

    pub(crate) fn validate_bucket_incarnation_fence(
        store: &ECStore,
        guard: &BucketIncarnationFenceGuard,
        bucket: &str,
    ) -> Result<()> {
        store.validate_bucket_incarnation_fence(guard, bucket)
    }

    pub(crate) fn make_reserved_vector_bucket<'a>(
        store: &'a ECStore,
        identity: &'a BucketHandle,
        encryption_config_xml: &'a [u8],
        tagging_config_xml: &'a [u8],
        precheck: super::BoxFuture<'a, Result<()>>,
    ) -> super::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            store
                .make_managed_bucket_with_precheck(
                    identity,
                    encryption_config_xml,
                    tagging_config_xml,
                    &MakeBucketOptions::default(),
                    precheck,
                )
                .await
        })
    }

    pub(crate) fn recover_managed_bucket_cleanup<'a>(
        store: &'a ECStore,
        identity: &'a BucketHandle,
        abort_creation: bool,
        authorize: super::BoxFuture<'a, Result<bool>>,
        finalize: super::BoxFuture<'a, Result<()>>,
    ) -> super::BoxFuture<'a, Result<bool>> {
        store.recover_managed_bucket_cleanup(identity, abort_creation, authorize, finalize)
    }

    pub(crate) fn recover_retired_managed_bucket_cleanup<'a, V, VFut, C, CFut, Fin, FinFut>(
        store: &'a ECStore,
        identity: &'a BucketHandle,
        verify_committed_unbind: V,
        prepare_catalog: C,
        finalize: Fin,
    ) -> super::BoxFuture<'a, Result<ManagedBucketRetirementOutcome>>
    where
        V: FnOnce(Arc<BucketIncarnationFenceGuard>) -> VFut + Send + 'a,
        VFut: std::future::Future<Output = Result<bool>> + Send + 'a,
        C: FnOnce(Arc<BucketIncarnationFenceGuard>) -> CFut + Send + 'a,
        CFut: std::future::Future<Output = Result<()>> + Send + 'a,
        Fin: FnOnce() -> FinFut + Send + 'a,
        FinFut: std::future::Future<Output = Result<()>> + Send + 'a,
    {
        store.recover_retired_managed_bucket_cleanup(identity, verify_committed_unbind, prepare_catalog, finalize)
    }

    pub(crate) fn retire_managed_bucket_with_precheck<'a, P, PFut, F, Fut, E>(
        store: &'a Arc<ECStore>,
        identity: &'a BucketHandle,
        precheck: P,
        commit_unbind: F,
    ) -> super::BoxFuture<'a, core::result::Result<(), ManagedBucketPrecheckError<E, StorageError>>>
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: std::future::Future<Output = core::result::Result<(), E>> + Send + 'a,
        E: Send + 'a,
        F: FnOnce(Arc<BucketIncarnationFenceGuard>) -> Fut + Send + 'a,
        Fut: std::future::Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            store
                .retire_managed_bucket_with_precheck(identity, precheck, commit_unbind)
                .await
        })
    }

    #[cfg(test)]
    pub(crate) fn make_managed_bucket<'a>(
        store: &'a ECStore,
        identity: &'a BucketHandle,
        encryption_config_xml: &'a [u8],
        tagging_config_xml: &'a [u8],
        opts: &'a MakeBucketOptions,
    ) -> super::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            store
                .make_managed_bucket(identity, encryption_config_xml, tagging_config_xml, opts)
                .await
        })
    }

    pub(crate) fn mutate_managed_bucket_config_with_precheck<'a, P, PFut, E>(
        store: &'a ECStore,
        identity: &'a BucketHandle,
        mutation: ManagedBucketConfigMutation,
        precheck: P,
    ) -> super::BoxFuture<'a, core::result::Result<time::OffsetDateTime, ManagedBucketPrecheckError<E, StorageError>>>
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: std::future::Future<Output = core::result::Result<(), E>> + Send + 'a,
        E: Send + 'a,
    {
        Box::pin(async move {
            store
                .mutate_managed_bucket_config_with_precheck(identity, mutation, precheck)
                .await
        })
    }
}

pub(crate) fn get_bucket_cors_config<'a>(
    bucket: &'a str,
) -> BoxFuture<'a, Result<(rustfs_gateway_types::cors_tagging::PersistedCorsConfiguration, time::OffsetDateTime)>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::get_cors_config(bucket).await })
}

pub(crate) fn persist_force_delete_intent(
    api: Arc<ECStore>,
    entry: ecstore_bucket::replication::MrfReplicateEntry,
) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_bucket::replication::persist_force_delete_intent(api, entry).await })
}

pub(crate) fn commit_force_delete_intent(api: Arc<ECStore>, operation_id: uuid::Uuid) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_bucket::replication::commit_force_delete_intent(api, operation_id).await })
}

pub(crate) fn complete_force_delete_intent(api: Arc<ECStore>, operation_id: uuid::Uuid) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_bucket::replication::complete_force_delete_intent(api, operation_id).await })
}

pub(crate) fn get_bucket_sse_config<'a>(
    bucket: &'a str,
) -> BoxFuture<
    'a,
    Result<(
        rustfs_gateway_types::persistence::PersistedBucketEncryptionConfiguration,
        time::OffsetDateTime,
    )>,
> {
    Box::pin(async move { ecstore_bucket::metadata_sys::get_sse_config(bucket).await })
}

pub(crate) fn get_bucket_website_config_for_store<'a>(
    store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, Result<rustfs_gateway_types::persistence::PersistedWebsiteConfiguration>> {
    Box::pin(async move {
        let metadata = store.get_bucket_metadata(bucket).await?;
        match ecstore_bucket::metadata::ConfigState::of(&metadata.website_config_xml, &metadata.website_config)
            .require(bucket, ecstore_bucket::metadata::BUCKET_WEBSITE_CONFIG)?
        {
            Some(config) => Ok(config.clone()),
            None => Err(StorageError::ConfigNotFound),
        }
    })
}

pub(crate) fn validate_website_configuration(
    config: &rustfs_gateway_types::persistence::PersistedWebsiteConfiguration,
) -> rustfs_s3_types::S3Result<()> {
    if config.redirect_all_requests_to.is_some()
        && (config.index_document.is_some() || config.error_document.is_some() || config.routing_rules.is_some())
    {
        return Err(website_config_error(
            "RedirectAllRequestsTo cannot be combined with other website settings",
        ));
    }
    if config.redirect_all_requests_to.is_none() && config.index_document.is_none() {
        return Err(website_config_error(
            "IndexDocument is required unless RedirectAllRequestsTo is configured",
        ));
    }
    if let Some(index) = &config.index_document
        && (index.suffix.is_empty() || index.suffix.contains('/'))
    {
        return Err(website_config_error("IndexDocument suffix must be a single nonempty name"));
    }
    if let Some(error) = &config.error_document
        && error.key.is_empty()
    {
        return Err(website_config_error("ErrorDocument key cannot be empty"));
    }
    if let Some(rules) = &config.routing_rules {
        if rules.len() > 50 {
            return Err(website_config_error("RoutingRules cannot contain more than 50 rules"));
        }
        if rules.is_empty() {
            return Err(website_config_error("RoutingRules cannot be empty"));
        }
        for rule in rules {
            if let Some(condition) = &rule.condition
                && condition.key_prefix_equals.is_none()
                && condition.http_error_code_returned_equals.is_none()
            {
                return Err(website_config_error("RoutingRule Condition cannot be empty"));
            }
            if rule.redirect.host_name.is_none()
                && rule.redirect.protocol.is_none()
                && rule.redirect.replace_key_prefix_with.is_none()
                && rule.redirect.replace_key_with.is_none()
                && rule.redirect.http_redirect_code.is_none()
            {
                return Err(website_config_error("RoutingRule Redirect cannot be empty"));
            }
            if rule.redirect.replace_key_prefix_with.is_some() && rule.redirect.replace_key_with.is_some() {
                return Err(website_config_error("RoutingRule redirect key replacements are mutually exclusive"));
            }
            if let Some(protocol) = rule.redirect.protocol.as_deref()
                && !matches!(protocol, "http" | "https")
            {
                return Err(website_config_error("RoutingRule protocol must be http or https"));
            }
            if let Some(code) = rule.redirect.http_redirect_code.as_deref()
                && !matches!(code, "301" | "302" | "303" | "307" | "308")
            {
                return Err(website_config_error("RoutingRule redirect code is invalid"));
            }
            if let Some(host) = rule.redirect.host_name.as_deref() {
                validate_website_redirect_host(host)?;
            }
            if let Some(code) = rule
                .condition
                .as_ref()
                .and_then(|condition| condition.http_error_code_returned_equals.as_deref())
                && (code.parse::<u16>().ok().is_none_or(|value| !(400..=599).contains(&value)))
            {
                return Err(website_config_error("RoutingRule error code is invalid"));
            }
        }
    }
    if let Some(redirect) = &config.redirect_all_requests_to {
        validate_website_redirect_host(&redirect.host_name)?;
        if let Some(protocol) = redirect.protocol.as_deref()
            && !matches!(protocol, "http" | "https")
        {
            return Err(website_config_error("RedirectAllRequestsTo protocol must be http or https"));
        }
    }
    Ok(())
}

fn validate_website_redirect_host(host: &str) -> rustfs_s3_types::S3Result<()> {
    let url =
        url::Url::parse(&format!("http://{host}/")).map_err(|_| website_config_error("website redirect host is invalid"))?;
    if url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(website_config_error("website redirect host is invalid"));
    }
    Ok(())
}

fn website_config_error(message: &'static str) -> rustfs_s3_types::S3Error {
    rustfs_s3_types::S3Error::with_message(rustfs_s3_types::S3ErrorCode::MalformedXML, message)
}

#[cfg(test)]
pub(crate) fn set_bucket_metadata(bucket: String, bm: BucketMetadata) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::set_bucket_metadata(bucket, bm).await })
}

pub(crate) fn reload_bucket_metadata<'a>(api: Arc<ECStore>, bucket: &'a str) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::reload_bucket_metadata(api, bucket).await })
}

pub(crate) fn remove_bucket_metadata_if_absent<'a>(api: Arc<ECStore>, bucket: &'a str) -> BoxFuture<'a, Result<bool>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::remove_bucket_metadata_if_absent(api, bucket).await })
}

pub(crate) fn update_bucket_metadata_config<'a>(
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
) -> BoxFuture<'a, Result<time::OffsetDateTime>> {
    update_bucket_metadata_config_if_incarnation(bucket, config_file, data, None)
}

pub(crate) fn update_bucket_metadata_config_if_incarnation<'a>(
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Option<uuid::Uuid>,
) -> BoxFuture<'a, Result<time::OffsetDateTime>> {
    Box::pin(async move {
        let updated_at = match expected_incarnation_id {
            Some(incarnation_id) => {
                ecstore_bucket::metadata_sys::update_if_incarnation(bucket, config_file, data, incarnation_id).await?
            }
            None => ecstore_bucket::metadata_sys::update(bucket, config_file, data).await?,
        };
        record_scanner_maintenance_config_change(bucket, config_file);
        Ok(updated_at)
    })
}

pub(crate) async fn update_versioned_bucket_replication(
    bucket: &str,
    data: Vec<u8>,
    expected_incarnation: Option<uuid::Uuid>,
) -> Result<time::OffsetDateTime> {
    let updated = ecstore_bucket::metadata_sys::update_versioned_bucket_replication(bucket, data, expected_incarnation).await?;
    record_scanner_maintenance_config_change(bucket, ecstore_bucket::metadata::BUCKET_REPLICATION_CONFIG);
    Ok(updated)
}

pub(crate) fn acquire_bucket_metadata_transaction_lock<'a>(
    bucket: &'a str,
) -> BoxFuture<'a, Result<ecstore_bucket::metadata_sys::BucketMetadataMutationGuard>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::acquire_bucket_metadata_transaction_lock(bucket).await })
}

pub(crate) fn acquire_scanner_bucket_incarnation_fence<'a>(
    bucket: &'a str,
    incarnation: uuid::Uuid,
    owner_id: uuid::Uuid,
) -> BoxFuture<'a, Result<ecstore_bucket::metadata_sys::BucketMetadataMutationGuard>> {
    Box::pin(async move {
        ecstore_bucket::metadata_sys::acquire_scanner_bucket_incarnation_fence(bucket, incarnation, owner_id).await
    })
}

pub(crate) fn acquire_scanner_bucket_incarnation_read_fence<'a>(
    bucket: &'a str,
    incarnation: uuid::Uuid,
    owner_id: uuid::Uuid,
) -> BoxFuture<'a, Result<ecstore_bucket::metadata_sys::ScannerBucketIncarnationReadGuard>> {
    Box::pin(async move {
        ecstore_bucket::metadata_sys::acquire_scanner_bucket_incarnation_read_fence(bucket, incarnation, owner_id).await
    })
}

pub(crate) fn update_bucket_targets_under_transaction_lock<'a>(
    guard: &'a ecstore_bucket::metadata_sys::BucketMetadataMutationGuard,
    bucket: &'a str,
    data: Vec<u8>,
) -> BoxFuture<'a, Result<time::OffsetDateTime>> {
    Box::pin(async move { ecstore_bucket::metadata_sys::update_bucket_targets_under_transaction_lock(guard, bucket, data).await })
}

fn record_scanner_maintenance_config_change(bucket: &str, config_file: &str) {
    if scanner_maintenance_config_file(config_file) {
        rustfs_scanner::record_scanner_maintenance_change(bucket);
    }
}

fn scanner_maintenance_config_file(config_file: &str) -> bool {
    matches!(
        config_file,
        ecstore_bucket::metadata::BUCKET_LIFECYCLE_CONFIG | ecstore_bucket::metadata::BUCKET_REPLICATION_CONFIG
    )
}

pub(crate) fn add_object_lock_years(dt: time::OffsetDateTime, years: i32) -> time::OffsetDateTime {
    ecstore_bucket::object_lock::objectlock_sys::add_years(dt, years)
}

pub(crate) fn check_retention_for_modification(
    object_lock_config_state: &ecstore_bucket::metadata_sys::ObjectLockConfigState,
    obj_info: &ObjectInfo,
    new_mode: Option<&str>,
    new_retain_until: Option<time::OffsetDateTime>,
    bypass_governance: bool,
) -> Result<Option<ObjectLockBlockReason>> {
    // The gate compares the requested mode literally against the canonical
    // persisted mode, so only the exact canonical spelling maps to a typed
    // mode; anything else stays `None` and is judged as a mode change.
    let new_mode = new_mode.and_then(ecstore_bucket::object_lock::types::RetentionMode::parse_exact);
    ecstore_bucket::object_lock::objectlock_sys::check_retention_for_modification(
        object_lock_config_state,
        obj_info,
        new_mode,
        new_retain_until,
        bypass_governance,
    )
}

pub(crate) fn record_replication_proxy<'a>(bucket: &'a str, api: &'a str, is_err: bool) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if let Some(stats) = get_global_replication_stats() {
            stats.record_proxy(bucket, api, is_err).await;
        }
    })
}

pub(crate) fn decode_tags_to_map(tags: &str) -> std::collections::HashMap<String, String> {
    ecstore_bucket::tagging::decode_tags_to_map(tags)
}

pub(crate) fn is_err_bucket_not_found(err: &Error) -> bool {
    ecstore_error::is_err_bucket_not_found(err)
}

pub(crate) fn is_err_object_not_found(err: &Error) -> bool {
    ecstore_error::is_err_object_not_found(err)
}

pub(crate) fn is_err_version_not_found(err: &Error) -> bool {
    ecstore_error::is_err_version_not_found(err)
}

pub(crate) fn get_global_lock_client() -> Option<Arc<dyn rustfs_lock::client::LockClient>> {
    ecstore_runtime::global_lock_client()
}

pub(crate) fn get_global_lock_clients() -> Option<Arc<std::collections::HashMap<String, Arc<dyn rustfs_lock::client::LockClient>>>>
{
    ecstore_runtime::global_lock_clients()
}

pub(crate) fn get_global_bucket_monitor() -> Option<Arc<BucketBandwidthMonitor>> {
    ecstore_runtime::bucket_monitor()
}

pub(crate) fn get_global_endpoints_opt() -> Option<EndpointServerPools> {
    ecstore_runtime::endpoint_pools()
}

pub(crate) fn get_global_deployment_id() -> Option<String> {
    ecstore_runtime::deployment_id()
}

pub(crate) fn get_global_region() -> Option<rustfs_s3_types::Region> {
    ecstore_runtime::region()
}

pub(crate) fn global_rustfs_port() -> u16 {
    ecstore_runtime::rustfs_port()
}

pub(crate) fn get_global_tier_config_mgr() -> Arc<tokio::sync::RwLock<TierConfigMgr>> {
    ecstore_runtime::global_tier_config_mgr()
}

pub(crate) fn set_object_store_resolver(resolver: Arc<ObjectStoreResolver>) -> bool {
    ecstore_global::set_object_store_resolver(resolver)
}

pub(crate) fn set_workload_admission_snapshot_provider(
    provider: WorkloadAdmissionSnapshotProviderRef,
) -> std::result::Result<(), WorkloadAdmissionSnapshotProviderRef> {
    rustfs_ecstore::set_workload_admission_snapshot_provider(provider)
}

pub(crate) fn get_global_notification_sys() -> Option<Arc<NotificationSys>> {
    ecstore_notification::get_global_notification_sys()
}

pub(crate) fn is_dist_erasure() -> BoxFuture<'static, bool> {
    Box::pin(async move { ecstore_runtime::setup_is_dist_erasure().await })
}

pub(crate) fn collect_local_metrics<'a>(
    types: MetricType,
    opts: &'a CollectMetricsOpts,
) -> BoxFuture<'a, rustfs_madmin::metrics::RealtimeMetrics> {
    Box::pin(async move { ecstore_metrics::collect_local_metrics(types, opts).await })
}

pub(crate) fn verify_rpc_signature(url: &str, method: &http::Method, headers: &http::HeaderMap) -> std::io::Result<()> {
    ecstore_rpc::verify_rpc_signature(url, method, headers)
}

#[cfg(any(feature = "internode-transport", all(feature = "nixl", target_os = "linux")))]
pub(crate) fn check_and_record_signed_rpc_nonce(
    headers: &http::HeaderMap,
    nonce: uuid::Uuid,
    rpc_path: &str,
    operation: &'static str,
    backend: &'static str,
) -> std::io::Result<()> {
    ecstore_rpc::check_and_record_signed_rpc_nonce(headers, nonce, rpc_path, operation, backend)
}

pub(crate) fn check_and_record_signed_rpc_nonce_for_peer(
    headers: &http::HeaderMap,
    nonce: uuid::Uuid,
    rpc_path: &str,
    operation: &'static str,
    backend: &'static str,
    peer: Option<std::net::IpAddr>,
) -> std::io::Result<()> {
    ecstore_rpc::check_and_record_signed_rpc_nonce_for_peer(headers, nonce, rpc_path, operation, backend, peer)
}

pub(crate) fn verify_put_file_auth_trailer(
    url: &str,
    method: &http::Method,
    nonce: uuid::Uuid,
    trailer: &[u8],
) -> std::io::Result<String> {
    ecstore_rpc::verify_put_file_auth_trailer(url, method, nonce, trailer)
}

pub(crate) fn sign_ns_scanner_tier_registry_preflight_capability(
    challenge: uuid::Uuid,
    server_epoch: uuid::Uuid,
) -> std::io::Result<Vec<u8>> {
    ecstore_rpc::sign_ns_scanner_tier_registry_preflight_capability(challenge, server_epoch)
}

pub(crate) fn sign_ns_scanner_usage_watch_capability(
    challenge: uuid::Uuid,
    server_epoch: uuid::Uuid,
) -> std::io::Result<Vec<u8>> {
    ecstore_rpc::sign_ns_scanner_usage_watch_capability(challenge, server_epoch)
}

pub(crate) fn sign_ns_scanner_capability_with_usage_capabilities(
    challenge: uuid::Uuid,
    server_epoch: uuid::Uuid,
    supports_tier_registry_generation: bool,
    supports_checkpoint_coverage: bool,
    supports_durable_progress: bool,
    supports_complete_observation: bool,
) -> std::io::Result<Vec<u8>> {
    ecstore_rpc::sign_ns_scanner_capability_with_usage_capabilities(
        challenge,
        server_epoch,
        supports_tier_registry_generation,
        supports_checkpoint_coverage,
        supports_durable_progress,
        supports_complete_observation,
    )
}

pub(crate) fn sign_put_file_capability(
    challenge: uuid::Uuid,
    server_epoch: uuid::Uuid,
    version: u16,
) -> std::io::Result<Vec<u8>> {
    ecstore_rpc::sign_put_file_capability(challenge, server_epoch, version)
}

pub(crate) fn verify_tonic_rpc_signature_with_bootstrap_and_peer(
    audience: &str,
    path: &str,
    headers: &http::HeaderMap,
    allow_replay_scope_bootstrap: bool,
    peer: Option<std::net::IpAddr>,
) -> std::io::Result<()> {
    ecstore_rpc::verify_tonic_rpc_signature_with_bootstrap_and_peer(audience, path, headers, allow_replay_scope_bootstrap, peer)
}

pub(crate) fn rpc_auth_is_resource_exhausted(error: &std::io::Error) -> bool {
    ecstore_rpc::rpc_auth_is_resource_exhausted(error)
}

pub(crate) fn tonic_rpc_auth_failure_reason(error: &std::io::Error) -> &'static str {
    ecstore_rpc::tonic_rpc_auth_failure_reason(error)
}

pub(crate) fn tonic_boot_epoch_challenge(headers: &http::HeaderMap) -> std::io::Result<Option<uuid::Uuid>> {
    ecstore_rpc::tonic_boot_epoch_challenge(headers)
}

#[cfg(test)]
pub(crate) fn tonic_boot_epoch_response_headers(audience: &str, challenge: uuid::Uuid) -> std::io::Result<http::HeaderMap> {
    ecstore_rpc::tonic_boot_epoch_response_headers(audience, challenge)
}

pub(crate) fn tonic_boot_epoch_response_headers_with_local_fleet_capabilities(
    audience: &str,
    challenge: uuid::Uuid,
    include_msgpack_manifest: bool,
) -> std::io::Result<http::HeaderMap> {
    ecstore_rpc::tonic_boot_epoch_response_headers_with_local_fleet_capabilities(audience, challenge, include_msgpack_manifest)
}

#[cfg(test)]
pub(crate) fn tonic_boot_epoch_response_headers_with_capabilities(
    audience: &str,
    challenge: uuid::Uuid,
    include_msgpack_manifest: bool,
    capability_bitset: Option<ecstore_rpc::CapabilityBitsetAdvertisement<'_>>,
) -> std::io::Result<http::HeaderMap> {
    ecstore_rpc::tonic_boot_epoch_response_headers_with_capabilities(
        audience,
        challenge,
        include_msgpack_manifest,
        capability_bitset,
    )
}

#[cfg(test)]
pub(crate) fn verify_tonic_peer_capability_bitset_response(
    audience: &str,
    challenge: uuid::Uuid,
    expected_topology_fingerprint: &str,
    headers: &http::HeaderMap,
) -> std::io::Result<ecstore_rpc::PeerCapabilityBitsetObservation> {
    ecstore_rpc::verify_tonic_peer_capability_bitset_response(audience, challenge, expected_topology_fingerprint, headers)
}

pub(crate) fn tonic_msgpack_manifest_capability_requested(headers: &http::HeaderMap) -> bool {
    ecstore_rpc::tonic_msgpack_manifest_capability_requested(headers)
}

pub(crate) fn verify_tonic_canonical_body_digest<T>(request: &tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    ecstore_rpc::verify_tonic_canonical_body_digest(request, canonical_body)
}

pub(crate) fn verify_tonic_canonical_body_sha256<T>(request: &tonic::Request<T>, sha256: [u8; 32]) -> std::io::Result<()> {
    ecstore_rpc::verify_tonic_canonical_body_sha256(request, sha256)
}

pub(crate) fn verify_tonic_mutation_body_digest<T>(request: &tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    ecstore_rpc::verify_tonic_mutation_body_digest(request, canonical_body)
}

pub(crate) fn verify_tonic_mutation_body_sha256<T>(request: &tonic::Request<T>, sha256: [u8; 32]) -> std::io::Result<()> {
    ecstore_rpc::verify_tonic_mutation_body_sha256(request, sha256)
}

pub(crate) fn hash_canonical_body<F>(write: F) -> std::result::Result<[u8; 32], std::num::TryFromIntError>
where
    F: FnOnce(&mut ecstore_rpc::CanonicalSha256Sink) -> std::result::Result<(), std::num::TryFromIntError>,
{
    ecstore_rpc::hash_canonical_body(write)
}

pub(crate) fn verify_tonic_mutation_body_digest_reject_unsigned<T>(
    request: &tonic::Request<T>,
    canonical_body: &[u8],
) -> std::io::Result<()> {
    ecstore_rpc::verify_tonic_mutation_body_digest_reject_unsigned(request, canonical_body)
}

#[cfg(test)]
pub(crate) fn set_tonic_canonical_body_digest<T>(request: &mut tonic::Request<T>, canonical_body: &[u8]) -> std::io::Result<()> {
    ecstore_rpc::set_tonic_canonical_body_digest(request, canonical_body)
}

pub(crate) fn get_lock_acquire_timeout() -> std::time::Duration {
    ecstore_set_disk::get_lock_acquire_timeout()
}

pub(crate) fn get_object_disk_read_timeout() -> std::time::Duration {
    ecstore_disk::get_object_disk_read_timeout()
}

#[cfg(test)]
pub(crate) fn boxed_reader<R>(reader: R) -> DynReader
where
    R: ecstore_rio::Reader + 'static,
{
    ecstore_rio::boxed_reader(reader)
}

pub(crate) fn compression_metadata_value(algorithm: rustfs_utils::CompressionAlgorithm) -> String {
    ecstore_rio::compression_metadata_value(algorithm)
}

pub(crate) fn wrap_reader<R>(reader: R) -> DynReader
where
    R: ecstore_rio::ReadStream + 'static,
{
    ecstore_rio::wrap_reader(reader)
}

pub(crate) fn is_valid_storage_class(storage_class: &str) -> bool {
    ecstore_set_disk::is_valid_storage_class(storage_class)
}

pub(crate) fn register_event_dispatch_hook<F>(hook: F) -> bool
where
    F: Fn(EventArgs) + Send + Sync + 'static,
{
    ecstore_event::register_event_dispatch_hook(hook)
}

pub(crate) fn topology_snapshot_from_endpoint_pools_with_capabilities(
    endpoint_pools: &EndpointServerPools,
    capabilities: contract::topology::TopologyCapabilities,
    disk_capabilities: contract::topology::DiskCapabilities,
) -> contract::topology::TopologySnapshot {
    ecstore_cluster::topology_snapshot_from_endpoint_pools_with_capabilities(endpoint_pools, capabilities, disk_capabilities)
}

pub(crate) fn reload_transition_tier_config(api: Arc<ECStore>) -> BoxFuture<'static, std::io::Result<()>> {
    Box::pin(async move {
        let handle = api.tier_config_mgr();
        TierConfigMgr::reload_handle(&handle, api).await
    })
}

pub(crate) fn all_local_disk_path() -> BoxFuture<'static, Vec<String>> {
    Box::pin(async move { ecstore_storage::all_local_disk_path().await })
}

pub(crate) use ecstore_storage::find_local_disk_by_ref;

pub(crate) fn find_local_disk_by_ref_for_rpc<'a>(
    disk_ref: &'a str,
) -> BoxFuture<'a, std::result::Result<Option<DiskStore>, DiskError>> {
    Box::pin(async move { ecstore_storage::find_local_disk_by_ref_for_rpc(disk_ref).await })
}

pub(crate) fn find_local_disk_by_ref_for_scanner_rpc<'a>(
    disk_ref: &'a str,
) -> BoxFuture<'a, std::result::Result<Option<DiskStore>, DiskError>> {
    Box::pin(async move { ecstore_storage::find_local_disk_by_ref_for_scanner_rpc(disk_ref).await })
}

pub(crate) type GetObjectReader = <ECStore as contract::object::ObjectIO>::GetObjectReader;
pub(crate) type ObjectInfo = <ECStore as contract::object::ObjectOperations>::ObjectInfo;
pub(crate) type ObjectOptions = <ECStore as contract::object::ObjectOperations>::ObjectOptions;
pub(crate) type PutObjReader = <ECStore as contract::object::ObjectIO>::PutObjectReader;

pub(crate) fn store_compression_total_in_backend() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        ecstore_data_usage::store_compression_total_in_backend().await;
    })
}

pub(crate) fn init_compression_total_memory_from_backend(store: Arc<ECStore>) -> BoxFuture<'static, ()> {
    Box::pin(async move { ecstore_data_usage::init_compression_total_memory_from_backend(store).await })
}

#[cfg(test)]
#[path = "storage_api_test.rs"]
mod bucket_config_compat_tests;

#[cfg(test)]
mod tests {
    use super::{
        BUCKET_RESYNC_LOCK_RETRY_MAX_MS, StorageReplicationStatsHandle, apply_active_resync_intents,
        bucket_resync_transaction_lock_retry_ceiling_ms, bucket_resync_transaction_lock_retry_delay,
        bucket_resync_transaction_lock_retry_reason, bucket_targets_metadata_lock_shard, ecstore_bucket,
        lock_bucket_targets_metadata, new_instance_ctx, retry_bucket_resync_transaction_lock, scanner_maintenance_config_file,
    };
    use std::time::Duration;

    #[test]
    #[serial_test::serial]
    fn replication_status_writebacks_are_status_class_and_tier_expiration_is_namespace() {
        use ecstore_bucket::replication::ScannerDirtyUsageMutationSource;
        let bucket = format!("status-class-{}", uuid::Uuid::new_v4().simple());
        let before = rustfs_scanner::scanner_dirty_usage_state();

        super::record_committed_replication_mutation(&bucket, "2026/object", ScannerDirtyUsageMutationSource::Replication);
        let after_replication = rustfs_scanner::scanner_dirty_usage_state();
        assert_eq!(
            after_replication.generation, before.generation,
            "a replication status writeback must not advance the scanner dirty-usage generation"
        );
        assert!(
            rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket).is_none(),
            "a replication status writeback must not mark the bucket dirty"
        );

        super::record_committed_replication_mutation(&bucket, "2026/object", ScannerDirtyUsageMutationSource::TierExpiration);
        let after_expiry = rustfs_scanner::scanner_dirty_usage_state();
        assert!(
            after_expiry.generation > before.generation,
            "tier expiration removes data and must stay on the namespace path"
        );
        assert!(rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket).is_some());
        rustfs_scanner::clear_dirty_usage_bucket(&bucket);
    }

    #[tokio::test]
    async fn site_metrics_snapshot_includes_live_failure_windows() {
        let stats = StorageReplicationStatsHandle::new();
        let mut target = ecstore_bucket::replication::BucketReplicationStat::default();
        target.fail_stats.add_size(2048, None::<&std::io::Error>);
        let mut bucket = ecstore_bucket::replication::BucketReplicationStats::new();
        bucket.stats.insert("arn:replication::remote:photos".to_string(), target);
        stats.inner.cache.write().await.insert("photos".to_string(), bucket);

        let snapshot = stats.site_metrics_snapshot().await;

        assert_eq!(snapshot.failed_count, 1);
        assert_eq!(snapshot.failed_bytes, 2048);
        assert_eq!(snapshot.failed_last_minute_count, 1);
        assert_eq!(snapshot.failed_last_minute_bytes, 2048);
        assert_eq!(snapshot.failed_last_hour_count, 1);
        assert_eq!(snapshot.failed_last_hour_bytes, 2048);
    }

    #[tokio::test]
    async fn bucket_target_metadata_locks_serialize_only_matching_shards() {
        let bucket = "bucket-target-lock";
        let other = (0..1000)
            .map(|index| format!("other-bucket-{index}"))
            .find(|candidate| bucket_targets_metadata_lock_shard(candidate) != bucket_targets_metadata_lock_shard(bucket))
            .expect("find bucket on another lock shard");

        let guard = lock_bucket_targets_metadata(bucket).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), lock_bucket_targets_metadata(bucket))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), lock_bucket_targets_metadata(&other))
                .await
                .is_ok()
        );
        drop(guard);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), lock_bucket_targets_metadata(bucket))
                .await
                .is_ok()
        );
    }

    #[test]
    fn startup_resync_retries_only_transient_transaction_lock_errors() {
        let timeout = super::Error::Lock(rustfs_lock::LockError::timeout("bucket", Duration::from_secs(5)));
        assert_eq!(bucket_resync_transaction_lock_retry_reason(&timeout), Some("timeout"));

        let network = super::Error::Lock(rustfs_lock::LockError::network(
            "unreachable",
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "unreachable"),
        ));
        assert_eq!(bucket_resync_transaction_lock_retry_reason(&network), Some("network"));
        assert_eq!(
            bucket_resync_transaction_lock_retry_reason(&super::Error::Lock(rustfs_lock::LockError::QuorumNotReached {
                required: 3,
                achieved: 2,
            },)),
            Some("quorum_not_reached")
        );
        assert_eq!(bucket_resync_transaction_lock_retry_reason(&super::Error::DiskNotFound), None);
    }

    #[test]
    fn startup_resync_transaction_lock_backoff_is_capped() {
        assert_eq!(bucket_resync_transaction_lock_retry_ceiling_ms(1), 100);
        assert_eq!(bucket_resync_transaction_lock_retry_ceiling_ms(2), 200);
        assert_eq!(bucket_resync_transaction_lock_retry_ceiling_ms(3), 400);
        assert_eq!(bucket_resync_transaction_lock_retry_ceiling_ms(8), BUCKET_RESYNC_LOCK_RETRY_MAX_MS);
        assert_eq!(bucket_resync_transaction_lock_retry_ceiling_ms(u32::MAX), BUCKET_RESYNC_LOCK_RETRY_MAX_MS);
        assert!(bucket_resync_transaction_lock_retry_delay(8) <= Duration::from_millis(BUCKET_RESYNC_LOCK_RETRY_MAX_MS));
    }

    #[tokio::test]
    async fn startup_resync_retries_a_transaction_lock_timeout() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let mut attempts = 0;
        let guard = retry_bucket_resync_transaction_lock("bucket", &shutdown, || {
            attempts += 1;
            std::future::ready(if attempts == 1 {
                Err(super::Error::Lock(rustfs_lock::LockError::timeout("bucket", Duration::from_secs(5))))
            } else {
                Ok("guard")
            })
        })
        .await
        .expect("startup reconcile must retry a transaction lock timeout");

        assert_eq!(guard, "guard");
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn startup_resync_lock_wait_honors_shutdown() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();

        let error =
            match retry_bucket_resync_transaction_lock("bucket", &shutdown, std::future::pending::<super::Result<()>>).await {
                Ok(_) => panic!("cancelled startup must not acquire a transaction lock"),
                Err(error) => error,
            };
        assert!(matches!(error, super::Error::OperationCanceled));
    }

    #[test]
    fn fresh_instance_context_installs_object_encryption_resolver() {
        assert!(new_instance_ctx().object_encryption_resolver().is_some());
    }

    #[test]
    fn bootstrap_instance_context_installs_object_encryption_resolver() {
        assert!(super::bootstrap_instance_ctx().object_encryption_resolver().is_some());
    }

    #[test]
    fn scanner_maintenance_config_only_includes_scanner_owned_work() {
        assert!(scanner_maintenance_config_file(ecstore_bucket::metadata::BUCKET_LIFECYCLE_CONFIG));
        assert!(scanner_maintenance_config_file(ecstore_bucket::metadata::BUCKET_REPLICATION_CONFIG));
        assert!(!scanner_maintenance_config_file(ecstore_bucket::metadata::BUCKET_POLICY_CONFIG));
    }

    #[test]
    fn restart_reconcile_repairs_accepted_id_without_losing_other_target() {
        let mut targets = ecstore_bucket::target::BucketTargets {
            targets: vec![
                ecstore_bucket::target::BucketTarget {
                    arn: "arn:accepted".to_string(),
                    reset_id: "orphan-id".to_string(),
                    ..Default::default()
                },
                ecstore_bucket::target::BucketTarget {
                    arn: "arn:other".to_string(),
                    reset_id: "concurrent-id".to_string(),
                    ..Default::default()
                },
            ],
        };
        let mut status = ecstore_bucket::replication::BucketReplicationResyncStatus::new();
        status.targets_map.insert(
            "arn:accepted".to_string(),
            ecstore_bucket::replication::TargetReplicationResyncStatus {
                resync_id: "durable-id".to_string(),
                resync_before_date: Some(time::OffsetDateTime::UNIX_EPOCH),
                resync_status: ecstore_bucket::replication::ResyncStatusType::ResyncPending,
                ..Default::default()
            },
        );

        assert!(apply_active_resync_intents("bucket-a", &mut targets, &status));
        assert_eq!(targets.targets[0].reset_id, "durable-id");
        assert_eq!(targets.targets[1].reset_id, "concurrent-id");
    }

    /// A pending/started intent whose target was removed (or predates the
    /// atomic-admission contract) must not abort startup; it is skipped and
    /// the remaining intents still reconcile.
    #[test]
    fn restart_reconcile_skips_orphaned_intent_without_failing_startup() {
        let mut targets = ecstore_bucket::target::BucketTargets {
            targets: vec![ecstore_bucket::target::BucketTarget {
                arn: "arn:minio:replication::depl-1:configured".to_string(),
                ..Default::default()
            }],
        };
        let mut status = ecstore_bucket::replication::BucketReplicationResyncStatus::new();
        for (arn, resync_status) in [
            (
                "arn:rustfs:replication::2ae1d6316a2f17d8:removed",
                ecstore_bucket::replication::ResyncStatusType::ResyncStarted,
            ),
            (
                "arn:minio:replication::depl-1:configured",
                ecstore_bucket::replication::ResyncStatusType::ResyncPending,
            ),
        ] {
            status.targets_map.insert(
                arn.to_string(),
                ecstore_bucket::replication::TargetReplicationResyncStatus {
                    resync_id: "durable-id".to_string(),
                    resync_status,
                    ..Default::default()
                },
            );
        }

        assert!(apply_active_resync_intents("bucket-a", &mut targets, &status));
        assert_eq!(targets.targets.len(), 1, "orphaned intent must not materialize a target");
        assert_eq!(targets.targets[0].reset_id, "durable-id");

        let mut only_orphan = ecstore_bucket::replication::BucketReplicationResyncStatus::new();
        only_orphan.targets_map.insert(
            "arn:rustfs:replication::2ae1d6316a2f17d8:removed".to_string(),
            ecstore_bucket::replication::TargetReplicationResyncStatus {
                resync_id: "durable-id".to_string(),
                resync_status: ecstore_bucket::replication::ResyncStatusType::ResyncStarted,
                ..Default::default()
            },
        );
        assert!(!apply_active_resync_intents("bucket-a", &mut targets, &only_orphan));
    }
}

#[cfg(test)]
mod legacy_iam_blob_tests {
    use super::decrypt_legacy_iam_blob;

    /// `config/iam/format.json` exactly as a MinIO server started with
    /// `MINIO_KMS_SECRET_KEY=compat-key:<the key below>` wrote it, reassembled
    /// from the drives of a 4-drive erasure set.
    const MINIO_KMS_IAM_FORMAT_BLOB_HEX: &str = "01c10000007b226b65796964223a22636f6d7061742d6b6579222c226b6d736b6579223a22645a334538415a4d3148566c336148346e33706e74646c6f57366c4d536c66725465546a7070504d786f464e30454e32443373504e4a6c5371623678764c6e4c58384c516f715673723857624654625748537339576a71774a4339643569374157334d3241513d3d222c22616c676f726974686d223a2243686143686132302d506f6c7931333035222c226e6f6e6365223a224d586d54506668593950553d227d88ec07cab8d47f3d2df4055a77f3ed11c6c0e126236afcbfefcd80a0e5";

    /// Base64 of `SHA-256("minio-compat-harness-static-kms-key")`.
    const MINIO_KMS_SECRET_KEY_B64: &str = "Hv4qNy3f80ZMbV3zdfJDR4067OC1JUf2T/a8ZAS+CaY=";

    const FORMAT_PATH: &str = "config/iam/format.json";

    fn minio_kms_iam_format_blob() -> Vec<u8> {
        hex_simd::decode_to_vec(MINIO_KMS_IAM_FORMAT_BLOB_HEX).expect("fixture is valid hex")
    }

    #[test]
    fn plaintext_iam_records_pass_through_unchanged() {
        let plaintext = br#"{"version":1}"#;
        assert_eq!(decrypt_legacy_iam_blob(FORMAT_PATH, plaintext).as_deref(), Some(plaintext.as_slice()));
    }

    /// The record that kept an m-compatible build from starting on a MinIO drive set
    /// whose server had a KMS configured: MinIO encrypts even `format.json`.
    #[cfg(feature = "m-compatible")]
    #[test]
    fn minio_kms_encrypted_iam_record_decrypts_under_the_shared_master_key_and_its_path() {
        let blob = minio_kms_iam_format_blob();

        temp_env::with_var("RUSTFS_SSE_S3_MASTER_KEY", Some(MINIO_KMS_SECRET_KEY_B64), || {
            assert_eq!(
                decrypt_legacy_iam_blob(FORMAT_PATH, &blob).as_deref(),
                Some(br#"{"version":1}"#.as_slice())
            );
            assert_eq!(
                decrypt_legacy_iam_blob("config/iam/users/alice/identity.json", &blob),
                None,
                "a record is bound to the path it is stored under"
            );
        });
        temp_env::with_var("RUSTFS_SSE_S3_MASTER_KEY", None::<&str>, || {
            assert_eq!(decrypt_legacy_iam_blob(FORMAT_PATH, &blob), None, "no shared master key, no plaintext");
        });
    }

    /// Without the MinIO read path there is no reader for MinIO's builtin-KMS
    /// formats: the record stays undecrypted and the migration reports it.
    #[cfg(not(feature = "m-compatible"))]
    #[test]
    fn minio_kms_encrypted_iam_record_stays_sealed_without_the_minio_read_path() {
        let blob = minio_kms_iam_format_blob();

        temp_env::with_var("RUSTFS_SSE_S3_MASTER_KEY", Some(MINIO_KMS_SECRET_KEY_B64), || {
            assert_eq!(decrypt_legacy_iam_blob(FORMAT_PATH, &blob), None);
        });
    }
}
