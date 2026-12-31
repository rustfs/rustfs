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

pub(crate) mod background_monitor;
pub(crate) mod background_pipe;
pub(crate) mod background_reader_stream;
pub(crate) mod client;
pub(crate) mod context_propagation;
pub(crate) mod http_auth;
pub(crate) mod internode_data_transport;
mod network_probe;
pub(crate) mod nixl_internode;
pub(crate) mod peer_rest_client;
pub(crate) mod peer_s3_client;
pub(crate) mod read_version_stream;
pub(crate) mod remote_disk;
pub(crate) mod remote_locker;
pub(crate) mod rename_stream;
pub(crate) mod runtime_sources;

pub use background_monitor::shutdown_background_monitors;
pub(crate) use background_monitor::spawn_background_monitor;
pub use client::{
    AuthenticatedChannel, PeerFleetCapabilityObservation, TonicInterceptor, gen_tonic_signature_interceptor,
    node_service_time_out_client, node_service_time_out_client_no_auth, peer_observed_fleet_capability,
};
pub use context_propagation::{current_propagated_request_id, in_propagated_request_id, with_captured_request_id};
// Re-exported through `api::rpc`; not every item is consumed inside this crate.
#[allow(unused_imports)]
pub use http_auth::{
    AuthenticatedPeerCapabilityBitset, CanonicalSha256Sink, CapabilityBitsetAdvertisement, PeerCapabilityBitsetObservation,
    RPC_BACKGROUND_ADMISSION_HEADER, RPC_CAPABILITY_BITSET_HEADER, RPC_CAPABILITY_BITSET_PROOF_HEADER,
    RPC_CAPABILITY_BITSET_VERSION_V1, RpcReplayCacheAdmissionError, StreamAuthMacTemplate, StreamAuthVersion,
    StreamResponseAuthDomain, StreamResponseAuthSealer, StreamResponseAuthVersion, TONIC_RPC_PREFIX, build_auth_headers,
    build_put_file_auth_trailer, check_and_record_signed_rpc_nonce, check_and_record_signed_rpc_nonce_for_peer,
    encode_stream_auth_data_frame, encode_stream_auth_eof_frame, gen_signature_headers, gen_tonic_replay_scope_headers,
    gen_tonic_signature_headers, hash_canonical_body, normalize_tonic_rpc_audience, rpc_auth_is_resource_exhausted,
    rpc_background_admission, set_tonic_canonical_body_digest, set_tonic_canonical_body_sha256, set_tonic_mutation_body_digest,
    set_tonic_rolling_canonical_body_digest, set_tonic_rolling_canonical_body_sha256, set_tonic_rolling_mutation_body_digest,
    sign_ns_scanner_capability, sign_ns_scanner_capability_with_checkpoint_coverage,
    sign_ns_scanner_capability_with_durable_progress, sign_ns_scanner_capability_with_tier_registry_generation,
    sign_ns_scanner_capability_with_usage_capabilities, sign_ns_scanner_tier_registry_preflight_capability,
    sign_ns_scanner_usage_watch_capability, sign_put_file_capability, sign_tonic_rpc_response_proof, tonic_boot_epoch_challenge,
    tonic_boot_epoch_response_headers, tonic_boot_epoch_response_headers_with_capabilities,
    tonic_boot_epoch_response_headers_with_local_fleet_capabilities, tonic_boot_epoch_response_headers_with_msgpack_capability,
    tonic_msgpack_manifest_capability_requested, tonic_rpc_auth_failure_reason, verify_ns_scanner_capability,
    verify_ns_scanner_capability_with_checkpoint_coverage, verify_ns_scanner_capability_with_durable_progress,
    verify_ns_scanner_capability_with_tier_registry_generation, verify_ns_scanner_capability_with_usage_capabilities,
    verify_ns_scanner_tier_registry_preflight_capability, verify_ns_scanner_usage_watch_capability, verify_put_file_auth_trailer,
    verify_put_file_capability, verify_rename_stream_frame, verify_rpc_signature, verify_stream_auth_data_frame,
    verify_stream_auth_eof_frame, verify_tonic_boot_epoch_response, verify_tonic_canonical_body_digest,
    verify_tonic_canonical_body_sha256, verify_tonic_mutation_body_digest, verify_tonic_mutation_body_digest_reject_unsigned,
    verify_tonic_mutation_body_sha256, verify_tonic_peer_capability_bitset_for_authenticated_epoch,
    verify_tonic_peer_capability_bitset_response, verify_tonic_rpc_response_proof, verify_tonic_rpc_signature,
    verify_tonic_rpc_signature_with_bootstrap, verify_tonic_rpc_signature_with_bootstrap_and_peer,
};
#[cfg(test)]
pub(crate) use internode_data_transport::TcpHttpInternodeDataTransport;
pub use internode_data_transport::build_internode_data_transport_from_env;
pub use network_probe::{
    MAX_NETWORK_PROBE_BYTES, MAX_NETWORK_PROBE_DURATION, NetworkPeerProbeClient, NetworkPeerProbeError,
    NetworkPeerProbeMeasurement, NetworkPeerTarget,
};
pub(crate) use peer_rest_client::TierConfigReloadOutcome;
pub use peer_rest_client::{
    KMS_SIGNAL_SUBSYSTEM, PEER_REST_POOL_RELOAD_OP, PEER_REST_POOL_RELOAD_PAYLOAD, PEER_REST_SCANNER_RESET_YIELD_OP,
    PEER_REST_SCANNER_RESET_YIELD_STORE_ID, PEER_REST_SCANNER_RESET_YIELD_TOKEN, PEER_REST_SCANNER_RESET_YIELD_TTL_MS,
    PEER_RESTDRY_RUN, PEER_RESTSIGNAL, PEER_RESTSUB_SYS, POOL_RELOAD_SIGNAL_SUBSYSTEM, PeerDriveAdmissionView,
    PeerLiveEventsFilter, PeerRestClient, SCANNER_RESET_YIELD_SIGNAL_SUBSYSTEM, SERVICE_SIGNAL_REFRESH_CONFIG,
    SERVICE_SIGNAL_RELOAD_DYNAMIC, ScannerDirtyUsageAcknowledgement, ScannerPeerActivity, ScannerPeerDirtyUsageBucket,
    ScannerPeerDirtyUsageSnapshot, ScannerPublicationLease, ScannerScopedDirtyUsageAckEntry,
};
pub(crate) use peer_s3_client::heal_bucket_local_on_disks;
pub use peer_s3_client::{
    LocalPeerS3Client, PeerS3Client, S3PeerSys, ScannerBucketListing, ScannerSetBucketListing, decode_heal_bucket_rpc_options,
    encode_heal_bucket_rpc_options,
};
pub use remote_disk::RemoteDisk;
pub use remote_locker::RemoteClient;
