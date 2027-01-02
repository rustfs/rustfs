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

// Nested async futures overflow the default query depth on rustc 1.99.
#![recursion_limit = "256"]

/// Scope-based hotpath measurement for `#[async_trait]` methods, where
/// `#[hotpath::measure]` would only time the boxed-future construction.
/// The guard records wall time from this statement until the enclosing
/// (desugared) async block completes, including early returns via `?`.
#[cfg(feature = "hotpath")]
#[macro_export]
macro_rules! hp_guard {
    ($label:expr) => {
        let _hotpath_scope_guard = ::hotpath::functions::build_measurement_guard_sync($label, false);
    };
}

#[cfg(not(feature = "hotpath"))]
#[macro_export]
macro_rules! hp_guard {
    ($label:expr) => {};
}

pub mod api;
mod bucket;
mod cache_value;
mod cluster;
mod config;
mod core;
mod crash_inject;
mod data_movement;
mod data_usage;
mod diagnostics;
pub use diagnostics::admin_server_info::set_build_commit_id;
mod disk;
mod erasure;
mod error;
mod io_support;
pub(crate) mod layout;
mod multipart_listing;
mod object_api;
mod runtime;
mod services;
mod set_disk;
mod storage_api_contracts;
mod store;

pub use disk::{
    spawn_blocking_with_resource_ownership, with_background_disk_io, with_background_resource_set, with_background_resource_unit,
};
pub use store::PoolMetaWriteGateStatus;

// pub mod checksum;
mod event;

use rustfs_concurrency::WorkloadAdmissionSnapshotProvider;
use std::sync::Arc;

pub type WorkloadAdmissionSnapshotProviderRef = Arc<dyn WorkloadAdmissionSnapshotProvider + Send + Sync>;

pub fn set_workload_admission_snapshot_provider(
    provider: WorkloadAdmissionSnapshotProviderRef,
) -> std::result::Result<(), WorkloadAdmissionSnapshotProviderRef> {
    runtime::sources::set_workload_admission_snapshot_provider(provider)
}

/// Request shutdown of all long-lived peer/disk background monitor tasks.
///
/// Call this during graceful shutdown, *before* the Tokio runtime is dropped, so
/// each monitor future (and the `tracing::Span` it holds) is dropped while the
/// runtime and tracing subscriber are still alive. This avoids the
/// thread-local-storage `on_close` panic that can otherwise abort the process
/// during worker-thread teardown (issue #4264). Idempotent and cheap.
pub fn shutdown_background_monitors() {
    cluster::rpc::shutdown_background_monitors();
}

/// Publish that the process is ready to serve user-object GET traffic.
///
/// Experimental metadata coalescing is allowed to run only after this point so
/// startup and internal metadata reads keep the original per-disk path.
pub fn mark_get_metadata_read_version_coalescing_service_ready() {
    runtime::global::mark_get_metadata_read_version_coalescing_service_ready();
}

#[cfg(feature = "fuzzing")]
pub mod fuzz_exports {
    pub use crate::cluster::fleet_capabilities::{
        BootstrapOrigin, CLUSTER_CAPABILITIES_SCHEMA_VERSION, CapabilityActivationTrigger, CapabilityBits,
        CapabilityHistoryEntry, ClusterCapabilityManifest, FleetCapabilityError, FleetCapabilityRuntime, TriStateOverride,
        required_reader_floor_for_format_bits, resolve_effective,
    };
    pub use crate::cluster::rpc::http_auth::clock_fuzz::fuzz_rpc_replay_clock;
    pub use crate::cluster::rpc::http_auth::{
        AuthenticatedPeerCapabilityBitset, CapabilityBitsetAdvertisement, PeerCapabilityBitsetObservation,
        RPC_CAPABILITY_BITSET_HEADER, RPC_CAPABILITY_BITSET_PROOF_HEADER, RPC_CAPABILITY_BITSET_VERSION_V1,
        fuzz_generate_capability_bitset_headers, fuzz_parse_capability_bitset_header, fuzz_verify_capability_bitset_headers,
    };
    #[cfg(unix)]
    pub fn fuzz_configured_mount_root(
        configured: &std::path::Path,
        canonical: &std::path::Path,
        roots: &std::ffi::OsStr,
    ) -> Option<std::path::PathBuf> {
        crate::disk::local::configured_mount_root(configured, canonical, std::env::split_paths(roots))
    }

    pub use crate::disk::DeleteOptions;
    pub use crate::layout::endpoints::{
        alternate_http_scheme_pool_cmd_line, pool_cmd_lines_match_modulo_http_scheme, url_endpoints_match_modulo_http_scheme,
    };

    /// Exercise the delete log segment and record decoders.
    pub fn fuzz_delete_log_record(data: &[u8]) {
        crate::disk::local::fuzz_decode_delete_log(data);
    }

    pub use crate::erasure::coding::{BitrotReader, BitrotWriter, ShardChunkRead, ShardSource, bitrot_verify};

    /// Read a whole object through the GET codec-streaming reader. The reader
    /// pairs a verifying `ParallelReader` with `ErasureDecodeReader` in the
    /// chosen decode engine and in-flight mode, as the production GET path
    /// does, without its deferred-parity, read-cost, and repair wiring.
    ///
    /// # Errors
    ///
    /// Returns the first error from reading, verifying, or reconstructing the
    /// shards, for example when fewer shards than the read quorum remain.
    pub async fn fuzz_read_object_with_codec_streaming<R>(
        readers: Vec<Option<BitrotReader<R>>>,
        erasure: crate::erasure::coding::Erasure,
        total_length: usize,
        rustfs_engine: bool,
        single_inflight: bool,
        part_digest: Option<[u8; 16]>,
        output: &mut Vec<u8>,
    ) -> std::io::Result<usize>
    where
        R: ShardSource + 'static,
    {
        use crate::diagnostics::get::GET_OBJECT_PATH_CODEC_STREAMING;
        use crate::erasure::codec::bridge::CodecStreamingDecodeEngine;
        use crate::erasure::coding::decode::ParallelReader;
        use crate::erasure::coding::decode_reader::{ErasureDecodeReader, SyncErasureDecodeReader};
        use tokio::io::AsyncReadExt;

        let source = ParallelReader::new_with_metrics_path_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            total_length,
            Some(GET_OBJECT_PATH_CODEC_STREAMING),
        );
        let engine = if rustfs_engine {
            CodecStreamingDecodeEngine::rustfs(&erasure)?
        } else {
            CodecStreamingDecodeEngine::legacy(erasure)
        };
        let reader = if single_inflight {
            ErasureDecodeReader::new_single_inflight_with_metrics_path(
                source,
                engine,
                total_length,
                GET_OBJECT_PATH_CODEC_STREAMING,
            )?
        } else {
            ErasureDecodeReader::new_with_metrics_path(source, engine, total_length, GET_OBJECT_PATH_CODEC_STREAMING)?
        }
        .with_part_digest(part_digest);
        if single_inflight {
            let mut reader = reader;
            reader.read_to_end(output).await
        } else {
            SyncErasureDecodeReader::new_with_metrics_path(reader, GET_OBJECT_PATH_CODEC_STREAMING)
                .read_to_end(output)
                .await
        }
    }

    pub use crate::set_disk::{
        fuzz_evaluate_list_parts_quorum, fuzz_historical_delete_backup, fuzz_object_quorum_from_meta,
        multipart_object_checksum_record,
    };
    pub use crate::store::list_objects::{
        FuzzParsedObjectMarker, fuzz_encode_listing_scan_marker, fuzz_escape_list_marker, fuzz_parse_object_marker,
    };
    pub use rustfs_gateway_core::{CodecError, DocumentReading, MetaView, OperationCodec, RequestBody, TargetKind};
    pub use rustfs_gateway_http::{Limits, WireRequest};
    pub use rustfs_gateway_types::{ErrorCode, cors_tagging, dto, persistence};

    /// Encode [`DeleteOptions`] as named-map MessagePack matching the remote-disk wire codec.
    pub fn encode_delete_options_msgpack(opts: &DeleteOptions) -> std::result::Result<Vec<u8>, String> {
        rmp_serde::to_vec_named(opts).map_err(|err| err.to_string())
    }

    /// Decode [`DeleteOptions`] from untrusted MessagePack bytes without panicking.
    pub fn decode_delete_options_msgpack(bytes: &[u8]) -> std::result::Result<DeleteOptions, String> {
        rmp_serde::from_slice(bytes).map_err(|err| err.to_string())
    }
}

#[cfg(test)]
mod rio_tests {
    #[test]
    fn uses_expected_rio_backend() {
        let expected = if cfg!(feature = "m-compatible") {
            "rio-v2"
        } else {
            "legacy-rio"
        };
        assert_eq!(crate::io_support::rio::backend_name(), expected);
    }
}

#[cfg(test)]
pub(crate) mod ecstore_validation_blackbox;

#[cfg(test)]
pub(crate) mod test_metrics;

#[cfg(test)]
pub(crate) mod test_tracing;
