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

// #730: cluster/RPC migration leaves transport capabilities staged for upcoming owners.

mod control_plane;
pub(crate) mod fleet_capabilities;
pub(crate) mod rpc;

pub use control_plane::{
    ClusterControlPlane, ClusterControlPlaneSnapshot, ClusterDriveMembership, ClusterEndpointType, ClusterLocalNodeStorage,
    ClusterLocalNodeStorageSnapshot, ClusterMembershipSnapshot, ClusterNodeMembership, ClusterPeerHealth,
    ClusterPeerHealthSnapshot, ClusterPoolState, ClusterPoolStateSnapshot, ClusterRpcBoundarySnapshot, ClusterRpcChannelSnapshot,
    ClusterRpcPlane, ClusterRpcTransport, local_node_storage_snapshot_from_membership, membership_snapshot_from_endpoint_pools,
    peer_health_snapshot_from_membership, pool_state_snapshot_from_endpoint_pools, rpc_boundary_snapshot,
    topology_snapshot_from_endpoint_pools, topology_snapshot_from_endpoint_pools_with_capabilities,
};
pub use fleet_capabilities::{
    ACTIVATABLE_V1_MASK, BootstrapOrigin, CAP_KMS_ENVELOPE_AAD_READ_V1, CAP_KMS_ENVELOPE_AAD_WRITE_V1,
    CAP_MULTIPART_SEGMENT_NONCE_READ_V1, CAP_MULTIPART_SEGMENT_NONCE_WRITE_V1, CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT,
    CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK, CAP_POLICY_KMS_ENFORCE_SSE_KEY_POLICY, CAP_RPC_BODY_DIGEST_SIGN_V1,
    CAP_RPC_BODY_DIGEST_STRICT_V1, CAP_SHARD_INTEGRITY_READ_REPAIR_V1, CAP_SHARD_INTEGRITY_WRITE_V1,
    CLUSTER_CAPABILITIES_META_PATH, CLUSTER_CAPABILITIES_SCHEMA_VERSION, CapabilityActivationTrigger, CapabilityBits,
    CapabilityHistoryEntry, ClusterCapabilityManifest, FRESH_DEFAULT_ACTIVATED_MASK, FleetCapabilityError,
    FleetCapabilityRuntime, KNOWN_V1_MASK, LOCAL_SUPPORTED_READER_MASK, PERSISTENT_FORMAT_WRITE_MASK, TriStateOverride,
    fleet_capability_runtime, required_reader_floor_for_format_bits, resolve_effective,
};
