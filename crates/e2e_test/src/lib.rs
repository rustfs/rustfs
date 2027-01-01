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

mod access_request_validation_test;

#[cfg(test)]
mod storage_metric_ownership_test;

mod reliant;
mod storage_api;

// Common utilities for all E2E tests
#[cfg(test)]
pub mod common;

// In-process fault-injection primitives (disk offline/replacement, shard corruption)
#[cfg(test)]
pub mod chaos;

// Programmable S3 target for replication failure-path tests (backlog#1147 repl-8)
// and on-demand-migration source scenarios (backlog#2151).
#[cfg(test)]
pub mod fake_s3_target;

// Differential (rustfs/backlog#2740): two processes, the binary under test against
// itself or a released reference binary, the same SDK script for every S3 operation,
// compared on status, error code, allowlisted headers and typed body fields.
#[cfg(test)]
mod dual_stack_differential;

#[cfg(test)]
mod persistence_parity;

// On-demand migration (backlog#2147): shared two-server environment, admin
// wrappers, and the harness self-test (backlog#2151). Behavior scenarios are
// added by later ODM tasks.
#[cfg(test)]
pub mod on_demand_migration;

// Socket-level network fault-injection proxy for black-box cluster tests
// (backlog#1325 network fault-injection block): latency / blackhole / one-way
// partition on the wire between nodes. Serves #1312/#1319 (lock-plane one-way
// partition, accept-then-blackhole peer) and #1327 (cross-process replay/tamper
// seam); cluster-harness wiring is a follow-up (rustfs#4937).
#[cfg(test)]
pub mod fault_proxy;

#[cfg(test)]
mod rpc_fault_proxy;

// Reliability tests built on the fault-injection harness
#[cfg(test)]
mod reliability_disk_fault_test;

// Privileged Linux-only 3x4 replacement rebuild proof for rustfs#5869/#1791.
#[cfg(all(test, target_os = "linux"))]
mod replacement_privileged_e2e_test;

// dist-13 (backlog#1150/#1155): e2e regression net proving a large-object
// degraded EC read never returns a silently truncated body (rustfs#4594/#4560/#4585).
#[cfg(test)]
mod degraded_read_eof_regression_test;

// rustfs#4784: a mid-stream GET failure must be reportable from the source
// server's log alone — naming the object, at the default log level.
#[cfg(test)]
mod get_stream_failure_observability_test;

// backlog#1183: GET codec-streaming fast path must be byte/header identical to
// the legacy duplex path before its rollout gates can be flipped on by default.
#[cfg(test)]
mod get_codec_streaming_compat_test;

#[cfg(test)]
mod version_id_regression_test;

#[cfg(test)]
mod select_request_root_alias_test;

// Pinned previous-release -> current-build on-disk compatibility.
#[cfg(test)]
mod upgrade_compatibility_test;

// Receiver-side replication LWW (rustfs/backlog#1953): stale inbound
// replication metadata must not overwrite a newer local category state.
#[cfg(test)]
mod replication_lww_receiver_test;

// Outbound target matrix: every object shape against every remote-target
// failure mode the fake target models (SOP:
// docs/postmortems/2026-09-03-replication-checksum-default-regression.md).
#[cfg(test)]
mod replication_target_matrix_test;

// Data usage regression tests
#[cfg(test)]
mod data_usage_test;

#[cfg(test)]
mod scanner_wide_directory_test;

// KMS-specific test modules
#[cfg(test)]
mod kms;

// Regression test for issue #1797
#[cfg(test)]
mod list_objects_duplicates_test;

// Quota tests
#[cfg(test)]
mod quota_test;

// Harness regression tests: console port isolation + fail-fast startup
#[cfg(test)]
mod server_startup_failfast_test;

#[cfg(test)]
mod bucket_policy_check_test;

// Security boundary tests: DoS limits, SSRF prevention, concurrent-write integrity
#[cfg(test)]
mod security_boundary_test;

// Cross-process replay/tamper acceptance for the internode NodeService v2 RPC
// signature (backlog#1327): method-path transplant, nonce replay, body tampering
// and the two strict rollout flips, all against a real spawned server.
#[cfg(test)]
mod internode_rpc_signature_e2e_test;

// Opt-in per-client S3 API rate limiting (backlog#1191)
#[cfg(test)]
mod api_rate_limit_test;

// Opt-in global connection cap on the main listener (backlog#1191 follow-up)
#[cfg(test)]
mod connection_cap_test;

// Admin authorization gate: non-admin denial + root-credential lifecycle (backlog#1151 sec-4)
#[cfg(test)]
mod admin_auth_test;

/// IAM / bucket / STS session policy with `s3:ExistingObjectTag` conditions (E2E).
#[cfg(test)]
mod existing_object_tag_policy_test;

/// IAM / bucket / STS session policy with `s3:if-none-match` / `s3:if-match` conditions (E2E).
#[cfg(test)]
mod conditional_write_policy_test;

/// Managed SSE conditions on multipart initiation and later parts (E2E, `rustfs/rustfs#10519`).
#[cfg(test)]
mod multipart_sse_policy_conditions_test;

#[cfg(test)]
mod sts_query_compat_test;

// Regression tests for Issue #2036: anonymous access with PublicAccessBlock
#[cfg(test)]
mod anonymous_access_test;

// Special characters in path test modules
#[cfg(test)]
mod special_chars_test;

// Leading/duplicate slash key normalization tests (Issue #2427)
#[cfg(test)]
mod leading_slash_key_test;

// Content-Encoding header preservation test
#[cfg(test)]
mod content_encoding_test;

#[cfg(test)]
mod archive_download_integrity_test;

// ListObjectsV2 pagination test (Issue #1596)
#[cfg(test)]
mod list_objects_v2_pagination_test;

// Signed wire coverage for max-keys above the page ceiling (gateway#1718 pin).
#[cfg(test)]
mod signed_list_objects_max_keys_test;

// Regression test for Issue #3107: mc mirror small-bucket listing must not time out.
#[cfg(test)]
mod mc_mirror_small_bucket_test;

// Policy variables tests
#[cfg(test)]
mod policy;

#[cfg(test)]
mod compression_test;

// Regression test for Issue #1878: DeleteMarkers not visible immediately after delete_objects
#[cfg(test)]
mod delete_objects_versioning_test;

#[cfg(test)]
mod conditional_delete_objects_test;

#[cfg(test)]
mod delete_authorization_test;

#[cfg(test)]
mod table_location_authorization_test;

// Table-bucket LIST isolation (ListObjectsV2, ListObjectVersions, ListMultipartUploads)
// and opaque cursor-attack regression suite (rustfs/backlog#2675).
#[cfg(test)]
mod table_list_isolation_test;

// OIDC AssumeRoleWithWebIdentity E2E matrix (rustfs/backlog#2724).
#[cfg(test)]
mod oidc_web_identity_e2e_test;

// OIDC browser login (authorization code flow) through the Console listener.
#[cfg(test)]
mod oidc_browser_login_e2e_test;

// Authentication/authorization failure audit delivery E2E suite (rustfs/backlog#1151 sec-15).
#[cfg(test)]
mod auth_failure_audit_test;

// Regression test for signed DELETE Object?versionId requests without Content-Length.
#[cfg(test)]
mod delete_object_no_content_length_test;

// Regression test for signed empty PutObject requests without Content-Length.
#[cfg(test)]
mod put_object_no_content_length_test;

// Delete-marker visibility baseline for data-movement migration proof.
#[cfg(test)]
mod delete_marker_migration_semantics_test;

// Regression test for Issue #2252: ListObjectVersions misses newest version after put -> delete -> put
#[cfg(test)]
mod list_object_versions_regression_test;

// versions&metadata=true extension regression test
#[cfg(test)]
mod list_object_versions_metadata_extension_test;

// list-type=2&metadata=true extension regression test
#[cfg(test)]
mod list_objects_v2_metadata_extension_test;

#[cfg(test)]
mod protocols;

// Object Lock tests
#[cfg(test)]
mod object_lock;

#[cfg(test)]
mod cluster_concurrency_test;

// Multi-drive (drivesPerNode) and 2-pool cluster harness smoke tests
#[cfg(test)]
mod cluster_multidrive_pool_test;

// backlog#1433: real 4-node EC boundary gate for inline storage and GET paths.
#[cfg(test)]
mod inline_fast_path_cluster_test;

// backlog#2207: two-node gate for the cluster-authoritative tier stats contract.
#[cfg(test)]
mod tier_stats_cluster_test;

// PutObject / MultipartUpload with checksum (Content-MD5, x-amz-checksum-*)
#[cfg(test)]
mod checksum_upload_test;

// GetObject with partNumber reporting x-amz-mp-parts-count
#[cfg(test)]
mod get_object_parts_count_test;

// Group deletion tests
#[cfg(test)]
mod group_delete_test;

#[cfg(test)]
mod head_object_range_test;

#[cfg(test)]
mod head_object_consistency_test;

#[cfg(test)]
mod heal_erasure_disk_rebuild_test;

#[cfg(test)]
mod copy_object_metadata_test;

#[cfg(test)]
mod copy_object_tagging_test;

#[cfg(test)]
mod copy_object_version_restore_test;

#[cfg(test)]
mod copy_object_checksum_test;

#[cfg(test)]
mod multipart_copy_readiness_test;

#[cfg(test)]
mod ssec_copy_test;

#[cfg(test)]
mod multipart_storage_class_test;

#[cfg(test)]
mod multipart_upload_id_test;

#[cfg(test)]
mod storage_class_capability_test;

// S3 dummy-compat bucket API tests
#[cfg(test)]
mod bucket_logging_test;
#[cfg(test)]
mod website_hosting_test;

// Multipart control API auth regression tests
#[cfg(test)]
mod multipart_auth_test;

// Negative presigned-URL (query-string SigV4) regression suite (backlog#1151
// sec-2): expired, tampered signature, wrong secret, tampered target.
#[cfg(test)]
mod presigned_negative_test;

// Negative header-SigV4 regression suite (backlog#1151 sec-1): tampered
// signature, wrong secret, skewed date, malformed Authorization.
#[cfg(test)]
mod negative_sigv4_test;

// Dual-stack signature admission matrix and historical GHSA regressions (backlog#2781 T3.10).
#[cfg(test)]
mod sec_signature_matrix_test;

#[cfg(test)]
mod stale_multipart_cleanup_cluster_test;

// Object lambda end-to-end regression tests
#[cfg(test)]
mod object_lambda_test;

// S3 event-notification webhook delivery end-to-end (backlog#1154 peri-1):
// configure webhook target -> PutBucketNotificationConfiguration -> object
// operation -> event delivered, plus filter negatives and store-queue redelivery.
#[cfg(test)]
mod notification_webhook_test;

// TLS certificate hot-reload live-listener e2e (backlog#1154 peri-5): swap
// certificates without a restart, existing sessions survive, bad material is
// fail-safe (old certificate keeps serving, failure is logged).
#[cfg(test)]
mod tls_hot_reload_test;

// Console listener over-the-wire smoke (backlog#1154 peri-4): public console
// endpoints answer without credentials or leaks, the SPA prefix never falls
// through to the S3 API, and the protected surface stays authenticated.
#[cfg(test)]
mod console_smoke_test;

// Admin IAM management CRUD e2e (backlog#1154 peri-2): user / canned-policy /
// service-account lifecycle over signed HTTP with data-plane effect assertions,
// plus non-admin 403 probes per endpoint (sec-4 pattern).
#[cfg(test)]
mod admin_iam_crud_test;
mod admin_mfa_test;

#[cfg(test)]
mod admin_pools_test;

// Replication extension end-to-end regression tests
#[cfg(test)]
mod replication_extension_test;

#[cfg(test)]
mod snowball_auto_extract_test;

#[cfg(test)]
mod namespace_lock_quorum_test;

#[cfg(test)]
mod admin_timeout_regression_test;

#[cfg(test)]
mod overwrite_cleanup_regression_test;

// Regression test for backlog#601: `GET //` ListBuckets browser compatibility.
#[cfg(test)]
mod list_buckets_double_slash_test;

// Regression coverage for bucket-scoped ListBuckets authorization fallback.
#[cfg(test)]
mod list_buckets_auth_test;

// ListBuckets visibility follows IAM authorization, not bucket policy.
#[cfg(test)]
mod list_buckets_iam_filter_test;

// Regression test for backlog#629(b): region-aware CreateBucket SigV4.
#[cfg(test)]
mod create_bucket_region_test;

// Regression coverage for backlog#618 item 8: copy-source invalid-date header.
#[cfg(test)]
mod copy_source_invalid_date_test;

// P0 regression: event notification startup race (rustfs#5387, #5681, #5401, #5183, #5115, #4796)
#[cfg(test)]
mod notification_startup_regression_test;

// P0 regression: lifecycle/ILM object expiration (rustfs#5407, #5167, #4963, #5615, #4879)
#[cfg(test)]
mod lifecycle_regression_test;

// P0 regression: delete operations consistency (rustfs#5375, #5349, #5339, #5029, #4978, #760)
#[cfg(test)]
mod delete_regression_test;

// P1 regression: listing/metacache completeness (rustfs#5166, #5156, #5051, #4810, #4648, #3191)
#[cfg(test)]
mod listing_regression_test;

// Cluster regression: objects committed at degraded write quorum must stay
// listable while a different drive is offline (CI run 33478999853).
#[cfg(test)]
mod degraded_listing_availability_test;

// P1 regression: bucket statistics accuracy (rustfs#5615, #5008, #5116, #5055, #3898, #1012)
#[cfg(test)]
mod bucket_stats_regression_test;

// P1 regression: distributed startup/quorum (rustfs#5416, #2945, #2794, #2601, #4040, #5655)
#[cfg(test)]
mod distributed_startup_regression_test;

// 4-node / 4-disk distributed Actions suite (S3, lock, versioning, replication,
// quota, observability, expand/decommission/rebalance, site replication, chaos).
#[cfg(test)]
mod distributed;

// P1 regression: tier/ILM transition (rustfs#5218, #5130, #5011, #4826, #5024)
#[cfg(test)]
mod tier_transition_regression_test;

// OTLP collector fault isolation and secret-redaction regressions (rustfs/backlog#2679).
#[cfg(test)]
mod observability_export_failure_test;

// Ephyra-discovered batch lock duplicate-key self-deadlock regression & 128-way stress (BUG-NEW-1).
#[cfg(test)]
mod fast_lock_batch_regression_test;

// Ephyra-discovered OTLP sub-second explicit histogram bucket verification (BUG-NEW-3).
#[cfg(test)]
mod otel_histogram_buckets_test;

// Ephyra-methodology seeded stateful S3 reference-model oracle & boundary suite.
#[cfg(test)]
mod ephyra_s3_stateful_model_test;

// AWS S3 Express One Zone (Directory Buckets) & S3 Control E2E suite.
#[cfg(test)]
mod s3_express_test;

// Ephyra v2 stateful differential, metamorphic (1-pool vs 2-pool, Pool 1 online
// vs offline anti-resurrection), and deterministic RPC/lock budget suite.
#[cfg(test)]
mod ephyra_v2_metamorphic_budget_test;

// Real-binary E2E regression tests for startup/transition transient-error latch recovery.
#[cfg(test)]
mod startup_latch_recovery_e2e_test;

pub mod tls_gen;
