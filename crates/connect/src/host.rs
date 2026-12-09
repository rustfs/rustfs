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

//! Host boundary connecting `rustfs-connect` to server runtime capabilities.
//!
//! `rustfs-connect` has no dependency on the storage engine (`rustfs-ecstore`)
//! or the server binary (`rustfs`). Every server-provided capability — runtime
//! health disk inspection, internode peer probing, local drive scratch root
//! discovery, erasure/bitrot inspection primitives, and compiled server
//! feature reporting — arrives through [`ConnectHost`].

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use futures::future::BoxFuture;
use rustfs_filemeta::FileInfo;
use rustfs_utils::HashAlgorithm;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::diagnostics::{HealthError, HealthSourceObservation, NetworkPeerHarness, NetworkPerformanceError};

/// Error returned by server-provided erasure codec setup or reconstruction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("inspect erasure operation failed")]
pub struct InspectErasureError;

/// Server-provided erasure codec primitives used by local `inspect.object@1`.
pub trait InspectErasureCodec: Send + Sync {
    fn block_size(&self) -> usize;
    fn shard_size(&self) -> usize;
    fn shard_file_offset(&self, start_offset: usize, length: usize, total_length: usize) -> usize;
    fn decode_data(&self, shards: &mut [Option<Vec<u8>>]) -> Result<(), InspectErasureError>;
}

/// Failure modes returned by [`ConnectHost::read_bitrot_frames`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InspectBitrotReadError {
    Invalid,
    Limit,
    Cancelled,
}

/// Runtime network peer probe client bound to the server's active topology.
pub trait RuntimeNetworkPeerClient: Send + Sync {
    fn aliases(&self) -> Vec<String>;
    fn into_paced_harness(
        self: Box<Self>,
        started: Instant,
        duration: Duration,
    ) -> Result<Box<dyn NetworkPeerHarness>, NetworkPerformanceError>;
}

/// Port implemented by the `rustfs` binary to supply runtime storage and
/// server build capabilities to `rustfs-connect`.
pub trait ConnectHost: Send + Sync {
    /// Collect live disk-probe health observations from the running store.
    fn collect_health_observation<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<HealthSourceObservation, HealthError>>;

    /// Build a runtime network peer probe client from the current endpoint pools.
    fn runtime_network_peer_client(&self) -> Option<Box<dyn RuntimeNetworkPeerClient>>;

    /// Return the filesystem path of the first local storage endpoint, if any.
    fn runtime_local_drive_path(&self) -> Option<PathBuf>;

    /// Validate a bucket name using strict server rules.
    fn is_valid_bucket_name_strict(&self, bucket: &str) -> bool;

    /// Compute the quorum metadata identity hash for an object shard's [`FileInfo`].
    fn file_info_quorum_hash(&self, file_info: &FileInfo) -> [u8; 32];

    /// Construct an erasure codec for local shard inspection and reconstruction.
    fn create_inspect_erasure(
        &self,
        data_blocks: usize,
        parity_blocks: usize,
        block_size: usize,
        uses_legacy_checksum: bool,
    ) -> Result<Box<dyn InspectErasureCodec>, InspectErasureError>;

    /// Decode and verify streaming bitrot frames for a local shard.
    fn read_bitrot_frames(
        &self,
        source: Vec<u8>,
        frame_size: usize,
        algorithm: HashAlgorithm,
        expected: usize,
        blocks: usize,
        check_bounds: &mut dyn FnMut() -> Result<(), InspectBitrotReadError>,
    ) -> Result<Vec<u8>, InspectBitrotReadError>;

    /// Return the sorted/known list of compiled-in Cargo features for diagnostic provenance.
    fn enabled_build_features(&self) -> Vec<String>;
}

struct FallbackConnectHost;

static FALLBACK_HOST: FallbackConnectHost = FallbackConnectHost;
static CONNECT_HOST: OnceLock<&'static dyn ConnectHost> = OnceLock::new();

impl ConnectHost for FallbackConnectHost {
    fn collect_health_observation<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<HealthSourceObservation, HealthError>> {
        Box::pin(async { Err(HealthError::SourceUnavailable) })
    }

    fn runtime_network_peer_client(&self) -> Option<Box<dyn RuntimeNetworkPeerClient>> {
        None
    }

    fn runtime_local_drive_path(&self) -> Option<PathBuf> {
        None
    }

    fn is_valid_bucket_name_strict(&self, _bucket: &str) -> bool {
        false
    }

    fn file_info_quorum_hash(&self, _file_info: &FileInfo) -> [u8; 32] {
        [0u8; 32]
    }

    fn create_inspect_erasure(
        &self,
        _data_blocks: usize,
        _parity_blocks: usize,
        _block_size: usize,
        _uses_legacy_checksum: bool,
    ) -> Result<Box<dyn InspectErasureCodec>, InspectErasureError> {
        Err(InspectErasureError)
    }

    fn read_bitrot_frames(
        &self,
        _source: Vec<u8>,
        _frame_size: usize,
        _algorithm: HashAlgorithm,
        _expected: usize,
        _blocks: usize,
        _check_bounds: &mut dyn FnMut() -> Result<(), InspectBitrotReadError>,
    ) -> Result<Vec<u8>, InspectBitrotReadError> {
        Err(InspectBitrotReadError::Invalid)
    }

    fn enabled_build_features(&self) -> Vec<String> {
        let mut features = Vec::new();
        for (enabled, name) in [
            (cfg!(feature = "connect-e2e-short-credentials"), "connect-e2e-short-credentials"),
            (cfg!(feature = "offline-enrollment-e2e-root"), "offline-enrollment-e2e-root"),
            (cfg!(feature = "pyroscope"), "pyroscope"),
        ] {
            if enabled {
                features.push(name.to_owned());
            }
        }
        features
    }
}

/// Install the process-wide [`ConnectHost`] implementation.
///
/// Subsequent calls are idempotent no-ops.
pub fn install_connect_host(host: &'static dyn ConnectHost) {
    let _ = CONNECT_HOST.set(host);
}

/// Access the active [`ConnectHost`], falling back to a safe disconnected stub
/// when running outside the `rustfs` server binary.
pub(crate) fn connect_host() -> &'static dyn ConnectHost {
    CONNECT_HOST.get().copied().unwrap_or(&FALLBACK_HOST)
}
